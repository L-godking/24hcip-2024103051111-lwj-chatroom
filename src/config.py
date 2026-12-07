"""集中配置：全部通过环境变量或 .env 提供，避免把口令写死在代码里。"""
import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent


def _load_dotenv(path: Path) -> None:
    """极简 .env 解析，免去额外依赖；已存在的环境变量优先。"""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


_load_dotenv(BASE_DIR / ".env")


def _str(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _bool(name: str, default: bool) -> bool:
    value = os.environ.get(name, "true" if default else "false").strip().lower()
    return value in ("1", "true", "yes", "on")


class Config:
    # Flask
    SECRET_KEY = _str("SECRET_KEY", "dev-only-secret-change-me")
    SESSION_COOKIE_NAME = "chat_token"

    # MySQL 8.0
    MYSQL_HOST = _str("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = _int("MYSQL_PORT", 3306)
    MYSQL_USER = _str("MYSQL_USER", "root")
    MYSQL_PASSWORD = _str("MYSQL_PASSWORD", "")
    MYSQL_DATABASE = _str("MYSQL_DATABASE", "chatroom")
    MYSQL_POOL_SIZE = _int("MYSQL_POOL_SIZE", 5)
    MYSQL_AUTO_CREATE_DB = _bool("MYSQL_AUTO_CREATE_DB", True)

    # Redis 5.0
    REDIS_HOST = _str("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = _int("REDIS_PORT", 6379)
    REDIS_DB = _int("REDIS_DB", 0)
    REDIS_PASSWORD = _str("REDIS_PASSWORD", "")
    REDIS_KEY_PREFIX = _str("REDIS_KEY_PREFIX", "chat")

    # 业务参数
    SESSION_TTL = _int("SESSION_TTL", 1800)          # 30 分钟无操作重新登录
    HOT_WINDOW_SIZE = _int("HOT_WINDOW_SIZE", 200)   # Redis 热窗口上限
    HOT_PAGE_SIZE = _int("HOT_PAGE_SIZE", 20)        # 首屏条数
    HISTORY_PAGE_SIZE = _int("HISTORY_PAGE_SIZE", 20)
    SPAM_WINDOW = _int("SPAM_WINDOW", 120)           # 重复内容限制窗口
    MAX_CONTENT_LEN = _int("MAX_CONTENT_LEN", 500)
    NICKNAME_MIN_LEN = 1
    NICKNAME_MAX_LEN = 32
    OFFLINE_TIMEOUT = _int("OFFLINE_TIMEOUT", 600)   # 10 分钟无活动视为离线
    ARCHIVE_BATCH_SIZE = _int("ARCHIVE_BATCH_SIZE", 50)

    # 后台线程节奏
    ONLINE_SWEEP_INTERVAL = 30
    HEALTH_CHECK_INTERVAL = 3