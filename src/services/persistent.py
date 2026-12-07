"""持久服务层（MySQL）：账号落库、消息归档、登录审计、历史分页。

本层不参与毫秒级限流判定；所有写入均带唯一约束或幂等键，重复执行结果一致。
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
    """把 MySQL 行转换为与 Redis 消息体一致的字段结构。"""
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

    # ---------- 账号与审计 ----------

    def record_login(self, nickname, source_ip):
        """账号落库 + 登录审计；借用昵称唯一约束做最终裁决。"""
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
        """补建账号（降级期间登录的用户在 MySQL 恢复后补齐）。"""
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

    # ---------- 消息归档 ----------

    def save_messages_batch(self, messages):
        """批量幂等归档：idempotency_key 唯一，重复投递被 INSERT IGNORE 丢弃。"""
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

    # ---------- 历史查询 ----------

    def latest_messages(self, limit=200):
        """最近 N 条，按新到旧返回，用于热窗口回源。"""
        rows = self.pool.fetchall(
            "SELECT id, idempotency_key, nickname, content, sent_at "
            "FROM messages ORDER BY id DESC LIMIT %s",
            (int(limit),),
        )
        return [_row_to_message(row) for row in rows]

    def history_page(self, before_db_id=None, limit=None):
        """按主键游标向前翻页，返回 (消息列表, 是否还有更早)。

        不使用 OFFSET，避免深分页变慢；返回 limit+1 条用于判断是否还有更早一页。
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
        """把 Redis 消息体里的幂等键解析成 MySQL 自增主键，作为翻页游标。"""
        row = self.pool.fetchone(
            "SELECT id FROM messages WHERE idempotency_key = %s",
            (idempotency_key,),
        )
        return int(row["id"]) if row else None

    def count_messages(self):
        row = self.pool.fetchone("SELECT COUNT(*) AS c FROM messages")
        return int(row["c"]) if row else 0

    def existing_idempotency_keys(self, keys):
        """对账用：返回给定幂等键中已存在于 MySQL 的部分。"""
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