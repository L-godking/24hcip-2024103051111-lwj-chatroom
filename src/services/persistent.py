"""Persistent service layer (MySQL): accounts, audit, message archiving and history paging.

Boundary: only this layer issues SQL; callers pass plain values and receive plain dicts.
Consistency: it decides nothing about millisecond-level rate limiting. Every write is
guarded by a unique constraint or runs as an idempotent upsert, so retries and duplicate
queue deliveries converge to one row. A connection-level failure is wrapped in
StorageUnavailable so the caller can degrade gracefully.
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
    """Map a messages row to the Redis message shape.

        id carries the idempotency key (stable across Redis and MySQL); db_id is the
        auto-increment cursor used only for history paging; sent_at becomes epoch millis.
        """
    return {
        "id": row["idempotency_key"],
        "db_id": row["id"],
        "nickname": row["nickname"],
        "content": row["content"],
        "sent_at": _ms(row["sent_at"]),
    }


class PersistentService:
    """Stateless SQL facade over the shared MySQLPool.

    No cache is kept here: each method reads or writes the authoritative store, so callers
    always observe committed state. Unless documented otherwise, methods propagate pymysql
    errors to the caller.
    """

    def __init__(self, pool, config):
        self.pool = pool
        self.config = config

    # ---------- Accounts and audit ----------

    def record_login(self, nickname, source_ip):
        """Upsert the account and append a login audit row in one transaction.

        The accounts primary key is the final arbiter of uniqueness: concurrent logins
        converge on one row via ON DUPLICATE KEY UPDATE. A failure rolls back both
        statements and raises StorageUnavailable so the caller can queue a backfill.
        """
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
                        # Account and audit must commit together; one transaction keeps the
                        # login trail consistent with the account row.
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
        """Append a logout audit row; failures are logged and swallowed by design."""
        sql = (
            "INSERT INTO audit_logs (nickname, action, source_ip, created_at) "
            "VALUES (%s, 'logout', %s, NOW(3))"
        )
        try:
            self.pool.execute(sql, (nickname, source_ip or "unknown"))
        except Exception as exc:
            logger.warning("登出审计失败（忽略）: %s", exc)

    def ensure_account(self, nickname):
        """Ensure the nickname exists, refreshing last_login_at when it does.

        Idempotent by construction; used to replay accounts queued during degradation.
        """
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
        """Insert a batch idempotently, ignoring rows whose idempotency_key already exists.

        INSERT IGNORE makes replayed queue entries harmless. Returns the number of rows the
        driver reports as inserted (duplicates count as 0).
        """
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
        """Return the newest messages for hot-window backfill, newest first.

        The caller (backfill_hot) relies on this order to RPUSH into the list with the newest
        element ending up at the head.
        """
        rows = self.pool.fetchall(
            "SELECT id, idempotency_key, nickname, content, sent_at "
            "FROM messages ORDER BY id DESC LIMIT %s",
            (int(limit),),
        )
        return [_row_to_message(row) for row in rows]

    def history_page(self, before_db_id=None, limit=None):
        """Return one page of older messages plus a flag for whether more exist.

        Cursor paging: rows are selected with id < before_id ordered by id DESC, so no OFFSET
        is needed and deep pages stay O(log n). limit+1 rows are fetched; the extra row is
        dropped and its presence sets has_earlier.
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
        # The extra row only signals another page; it is never returned to the caller.
        has_more = len(rows) > limit
        return [_row_to_message(row) for row in rows[:limit]], has_more

    def db_id_of(self, idempotency_key):
        """Translate a Redis message id (idempotency key) into the MySQL row id.

        Returns None while the message is still queued or unknown; the view layer turns that
        into a 409 so the client retries after archiving catches up.
        """
        row = self.pool.fetchone(
            "SELECT id FROM messages WHERE idempotency_key = %s",
            (idempotency_key,),
        )
        return int(row["id"]) if row else None

    def count_messages(self):
        row = self.pool.fetchone("SELECT COUNT(*) AS c FROM messages")
        return int(row["c"]) if row else 0

    def existing_idempotency_keys(self, keys):
        """Return the subset of keys already present in messages.

        Used by the reconcile/rebuild scripts; the IN list is built from %s placeholders so
        values stay parameterised.
        """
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