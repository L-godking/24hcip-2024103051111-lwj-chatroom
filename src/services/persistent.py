"""Persistent service layer (MySQL): account persistence, message archiving, login audit,
and history pagination.

This layer does not take part in millisecond-level rate limiting; every write carries a
unique constraint or idempotency key, so repeated execution yields the same result.
"""
import logging
from datetime import datetime

from src.services.errors import StorageUnavailable

logger = logging.getLogger(__name__)


def _ms(dt):
    if dt is None:
        return None
    return int(dt.timestamp() * 1000)


def _row_to_message(row):
    """Convert a MySQL row into the same field structure as the Redis message body."""
    return {
        "id": row["idempotency_key"],
        "db_id": row["id"],
        "nickname": row["nickname"],
        "content": row["content"],
        "sent_at": _ms(row["sent_at"]),
    }


class PersistentService:
    def __init__(self, pool, config):
        self.pool = pool
        self.config = config

    # ---------- Accounts and audit ----------

    def record_login(self, nickname, source_ip):
        """Persist the account and write the login audit; the nickname unique constraint is the final arbiter."""
        sql_account = (
            "INSERT INTO accounts (nickname, created_at, last_login_at, status) "
            "VALUES (%s, NOW(3), NOW(3), 'active') "
            "ON DUPLICATE KEY UPDATE last_login_at = NOW(3), status = 'active'"
        )
        sql_audit = (
            "INSERT INTO audit_logs (nickname, action, source_ip, created_at) "
            "VALUES (%s, 'login', %s, NOW(3))"
        )
        try:
            with self.pool.connection() as conn:
                try:
                    with conn.cursor() as cur:
                        cur.execute(sql_account, (nickname,))
                        cur.execute(sql_audit, (nickname, source_ip or "unknown"))
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
        except Exception as exc:
            logger.warning("登录落库失败（进入降级）: %s", exc)
            raise StorageUnavailable("MySQL 暂不可用") from exc

    def record_logout(self, nickname, source_ip):
        sql = (
            "INSERT INTO audit_logs (nickname, action, source_ip, created_at) "
            "VALUES (%s, 'logout', %s, NOW(3))"
        )
        try:
            self.pool.execute(sql, (nickname, source_ip or "unknown"))
        except Exception as exc:
            logger.warning("登出审计失败（忽略）: %s", exc)

    def ensure_account(self, nickname):
        """Create the account if missing (users who logged in while degraded are filled in after MySQL recovers)."""
        sql = (
            "INSERT INTO accounts (nickname, created_at, last_login_at, status) "
            "VALUES (%s, NOW(3), NOW(3), 'active') "
            "ON DUPLICATE KEY UPDATE last_login_at = NOW(3)"
        )
        self.pool.execute(sql, (nickname,))

    def get_account(self, nickname):
        return self.pool.fetchone(
            "SELECT nickname, created_at, last_login_at, status "
            "FROM accounts WHERE nickname = %s",
            (nickname,),
        )

    def count_accounts(self):
        row = self.pool.fetchone("SELECT COUNT(*) AS c FROM accounts")
        return int(row["c"]) if row else 0

    def all_nicknames(self):
        rows = self.pool.fetchall("SELECT nickname FROM accounts ORDER BY nickname")
        return [row["nickname"] for row in rows]

    # ---------- Message archiving ----------

    def save_messages_batch(self, messages):
        """Batch idempotent archiving: idempotency_key is unique, duplicate deliveries are dropped by INSERT IGNORE."""
        if not messages:
            return 0
        sql = (
            "INSERT IGNORE INTO messages "
            "(idempotency_key, nickname, content, sent_at) "
            "VALUES (%s, %s, %s, %s)"
        )
        rows = [
            (
                message["id"],
                message["nickname"],
                message["content"],
                datetime.fromtimestamp(message["sent_at"] / 1000.0),
            )
            for message in messages
        ]
        return self.pool.executemany(sql, rows)

    # ---------- History queries ----------

    def latest_messages(self, limit=200):
        """Latest N messages, newest first, used to refill the hot window."""
        rows = self.pool.fetchall(
            "SELECT id, idempotency_key, nickname, content, sent_at "
            "FROM messages ORDER BY id DESC LIMIT %s",
            (int(limit),),
        )
        return [_row_to_message(row) for row in rows]

    def history_page(self, before_db_id=None, limit=None):
        """Page backwards by primary-key cursor; returns (message list, has_earlier).

        No OFFSET is used to avoid slow deep pagination; limit+1 rows are fetched to tell
        whether an earlier page exists.
        """
        limit = int(limit or self.config["HISTORY_PAGE_SIZE"])
        if before_db_id:
            rows = self.pool.fetchall(
                "SELECT id, idempotency_key, nickname, content, sent_at "
                "FROM messages WHERE id < %s ORDER BY id DESC LIMIT %s",
                (int(before_db_id), limit + 1),
            )
        else:
            rows = self.pool.fetchall(
                "SELECT id, idempotency_key, nickname, content, sent_at "
                "FROM messages ORDER BY id DESC LIMIT %s",
                (limit + 1,),
            )
        has_more = len(rows) > limit
        return [_row_to_message(row) for row in rows[:limit]], has_more

    def db_id_of(self, idempotency_key):
        """Resolve the idempotency key from a Redis message body into the MySQL auto-increment primary key, used as the pagination cursor."""
        row = self.pool.fetchone(
            "SELECT id FROM messages WHERE idempotency_key = %s",
            (idempotency_key,),
        )
        return int(row["id"]) if row else None

    def count_messages(self):
        row = self.pool.fetchone("SELECT COUNT(*) AS c FROM messages")
        return int(row["c"]) if row else 0

    def existing_idempotency_keys(self, keys):
        """For reconciliation: return the given idempotency keys that already exist in MySQL."""
        keys = list(keys)
        if not keys:
            return set()
        placeholders = ",".join(["%s"] * len(keys))
        rows = self.pool.fetchall(
            "SELECT idempotency_key FROM messages "
            "WHERE idempotency_key IN (%s)" % placeholders,
            tuple(keys),
        )
        return {row["idempotency_key"] for row in rows}

    def ping(self):
        return self.pool.ping()