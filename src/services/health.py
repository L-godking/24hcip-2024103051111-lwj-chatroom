"""MySQL health probing and degraded flag.

The degraded flag lives in Redis; pages and APIs read it to show a hint. The health thread
probes every 3 seconds and clears the flag automatically once MySQL recovers.
"""
import logging
import threading

from src.services import keys

logger = logging.getLogger(__name__)


def mark_degraded(store, ttl=10):
    try:
        store.client.set(keys.MYSQL_DOWN, "1", ex=ttl)
    except Exception:
        pass


def clear_degraded(store):
    try:
        store.client.delete(keys.MYSQL_DOWN)
    except Exception:
        pass


def is_degraded(store):
    try:
        return bool(store.client.exists(keys.MYSQL_DOWN))
    except Exception:
        return False


class HealthMonitor(threading.Thread):
    def __init__(self, store, persistent, interval=3):
        super().__init__(name="mysql-health", daemon=True)
        self.store = store
        self.persistent = persistent
        self.interval = interval
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        logger.info("MySQL 健康探测启动")
        while not self._stop_event.is_set():
            try:
                self.persistent.ping()
                clear_degraded(self.store)
            except Exception as exc:
                logger.warning("MySQL 不可用，进入降级：%s", exc)
                mark_degraded(self.store, ttl=max(10, self.interval * 3))
            self._stop_event.wait(self.interval)


class OnlineSweeper(threading.Thread):
    """Periodically clean up online users with no activity for 10 minutes."""

    def __init__(self, realtime, interval=30):
        super().__init__(name="online-sweeper", daemon=True)
        self.realtime = realtime
        self.interval = interval
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        while not self._stop_event.is_set():
            try:
                self.realtime.sweep_online()
            except Exception:
                logger.warning("在线状态清理失败", exc_info=True)
            self._stop_event.wait(self.interval)