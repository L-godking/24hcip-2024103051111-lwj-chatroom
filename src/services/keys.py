"""Redis key 统一登记处：所有 key 都带同一前缀，命名集中维护。"""
from src.config import Config


_PREFIX = Config.REDIS_KEY_PREFIX


def _k(*parts: str) -> str:
    return ":".join((_PREFIX,) + parts)


# 昵称占用集合（Set，不过期，可从账号表全量重建）
NICKNAMES = _k("nicknames")
# 在线集合（Set，易失，定时清理）
ONLINE = _k("online")
# 昵称 -> 最近活跃时间（Hash，易失）
ACTIVE = _k("active")
# 热消息窗口（List，最近 200 条，靠裁剪控长）
HOT = _k("hot")
# 热窗口回填互斥锁
HOT_BACKFILL_LOCK = _k("hot:backfill:lock")
# 归档待处理队列 / 处理中队列
ARCHIVE_PENDING = _k("archive:pending")
ARCHIVE_PROCESSING = _k("archive:processing")
# MySQL 降级期间待补建的账号
ACCOUNT_PENDING = _k("account:pending")
# MySQL 不可用标记
MYSQL_DOWN = _k("mysql:down")


def session_key(token: str) -> str:
    """会话令牌：String，必须有过期时间，不能重建。"""
    return _k("session", token)


def sessions_of_key(nickname: str) -> str:
    """某昵称当前持有的令牌索引（Set），用于登出/失效清理。"""
    return _k("sessions", nickname)


def spam_key(nickname: str, digest: str) -> str:
    """刷屏限制标记：String，120 秒过期。"""
    return _k("spam", nickname, digest)


def login_lock_key(nickname: str) -> str:
    """登录占位互斥锁：String，短 TTL。"""
    return _k("login:lock", nickname)