"""Flask application factory: assemble storage, services, routes and background threads.

Order matters: the Redis/MySQL clients are built first, injected into stateless services,
then registered as app.extensions so views can resolve them. Blueprints are imported late
to avoid circular imports with the service layer.

Workers start only when start_workers is true: tests and scripts pass False so they can
drive the queues deterministically. Every worker is a daemon and shares the process lifetime.
"""
import logging

from flask import Flask, jsonify

from src.config import BASE_DIR, Config
from src.db.mysql import MySQLPool
from src.db.redis_client import RedisStore
from src.services.archive import ArchiveWorker
from src.services.health import HealthMonitor, OnlineSweeper
from src.services.persistent import PersistentService
from src.services.realtime import RealtimeService

logger = logging.getLogger(__name__)


def _setup_logging():
    """Install a basic INFO logger once; repeated calls are no-ops."""
    if logging.getLogger().handlers:
        return
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def create_app(config_class=Config, start_workers=True):
    """Build a configured Flask app around the given config class.

    start_workers=False skips the archive, health and presence threads, leaving the caller
    in full control of Redis/MySQL timing. The app exposes store, mysql_pool, services and
    workers through app.extensions.
    """
    _setup_logging()

    app = Flask(
        __name__,
        template_folder=str(BASE_DIR / "templates"),
        static_folder=str(BASE_DIR / "static"),
    )
    app.config.from_object(config_class)
    app.config["MAX_CONTENT_LENGTH"] = 64 * 1024

    # Both clients are created without opening sockets; the pool may auto-create the
    # database when MySQL is reachable, otherwise it logs a warning and continues.
    store = RedisStore(
        host=app.config["REDIS_HOST"],
        port=app.config["REDIS_PORT"],
        db=app.config["REDIS_DB"],
        password=app.config["REDIS_PASSWORD"],
        prefix=app.config["REDIS_KEY_PREFIX"],
    )
    pool = MySQLPool(
        host=app.config["MYSQL_HOST"],
        port=app.config["MYSQL_PORT"],
        user=app.config["MYSQL_USER"],
        password=app.config["MYSQL_PASSWORD"],
        database=app.config["MYSQL_DATABASE"],
        pool_size=app.config["MYSQL_POOL_SIZE"],
        auto_create_db=app.config["MYSQL_AUTO_CREATE_DB"],
    )
    realtime = RealtimeService(store, app.config)
    persistent = PersistentService(pool, app.config)

    app.extensions["store"] = store
    app.extensions["mysql_pool"] = pool
    app.extensions["services"] = {
        "realtime": realtime,
        "persistent": persistent,
    }

    from src.views.auth import auth_bp
    from src.views.chat import chat_bp

    app.register_blueprint(auth_bp)
    app.register_blueprint(chat_bp)

    @app.errorhandler(413)
    def payload_too_large(_error):
        """Return a JSON 413 instead of Flask's HTML default."""
        return jsonify({"error": "请求体过大"}), 413

    # Daemon workers share the process lifetime; scripts/tests disable them to own the queues.
    workers = []
    if start_workers:
        archive = ArchiveWorker(store, persistent, app.config)
        health = HealthMonitor(
            store, persistent, interval=app.config["HEALTH_CHECK_INTERVAL"]
        )
        sweeper = OnlineSweeper(
            realtime, interval=app.config["ONLINE_SWEEP_INTERVAL"]
        )
        for worker in (archive, health, sweeper):
            worker.start()
            workers.append(worker)
        logger.info("后台线程已启动：归档 / 健康探测 / 在线清理")
    app.extensions["workers"] = workers

    try:
        logger.info(
            "应用已装配：Redis=%s:%s MySQL=%s:%s",
            app.config["REDIS_HOST"],
            app.config["REDIS_PORT"],
            app.config["MYSQL_HOST"],
            app.config["MYSQL_PORT"],
        )
    except Exception:
        pass

    return app