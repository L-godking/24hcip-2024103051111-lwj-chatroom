"""Centralized config: everything comes from environment variables or .env, keeping credentials out of code."""
import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent


def _load_dotenv(path: Path) -> None:
    """Minimal .env parser that avoids extra dependencies; existing environment variables take precedence."""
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

    # Business parameters
    SESSION_TTL = _int("SESSION_TTL", 1800)          # Re-login required after 30 minutes of inactivity
    HOT_WINDOW_SIZE = _int("HOT_WINDOW_SIZE", 200)   # Redis hot window upper limit
    HOT_PAGE_SIZE = _int("HOT_PAGE_SIZE", 20)        # First-screen item count
    HISTORY_PAGE_SIZE = _int("HISTORY_PAGE_SIZE", 20)
    SPAM_WINDOW = _int("SPAM_WINDOW", 120)           # Duplicate-content limit window
    MAX_CONTENT_LEN = _int("MAX_CONTENT_LEN", 500)
    NICKNAME_MIN_LEN = 1
    NICKNAME_MAX_LEN = 32
    OFFLINE_TIMEOUT = _int("OFFLINE_TIMEOUT", 600)   # 10 minutes of inactivity counts as offline
    ARCHIVE_BATCH_SIZE = _int("ARCHIVE_BATCH_SIZE", 50)

    # Background thread cadence
    ONLINE_SWEEP_INTERVAL = 30
    HEALTH_CHECK_INTERVAL = 3