"""Central registry for Redis keys: all keys share one prefix and names are maintained here."""
from src.config import Config


_PREFIX = Config.REDIS_KEY_PREFIX


def _k(*parts: str) -> str:
    return ":".join((_PREFIX,) + parts)


# Nickname reservation set (Set, no expiry, fully rebuildable from the accounts table)
NICKNAMES = _k("nicknames")
# Online set (Set, volatile, cleaned up periodically)
ONLINE = _k("online")
# Nickname -> last active time (Hash, volatile)
ACTIVE = _k("active")
# Hot message window (List, latest 200, length kept by trimming)
HOT = _k("hot")
# Hot window backfill mutex
HOT_BACKFILL_LOCK = _k("hot:backfill:lock")
# Archive pending queue / processing queue
ARCHIVE_PENDING = _k("archive:pending")
ARCHIVE_PROCESSING = _k("archive:processing")
# Accounts to be created during MySQL degradation
ACCOUNT_PENDING = _k("account:pending")
# MySQL unavailable flag
MYSQL_DOWN = _k("mysql:down")


def session_key(token: str) -> str:
    """Session token: String, must expire, cannot be rebuilt."""
    return _k("session", token)


def sessions_of_key(nickname: str) -> str:
    """Index of tokens currently held by a nickname (Set), used for logout/invalidation cleanup."""
    return _k("sessions", nickname)


def spam_key(nickname: str, digest: str) -> str:
    """Spam limit marker: String, expires in 120 seconds."""
    return _k("spam", nickname, digest)


def login_lock_key(nickname: str) -> str:
    """Login reservation mutex: String with a short TTL."""
    return _k("login:lock", nickname)