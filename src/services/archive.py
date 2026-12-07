"""Write-behind asynchronous archive Worker.

Requests only write to Redis; the Worker pulls messages from the archive queue in batches
and writes them idempotently to MySQL:
- Reliable queue: BRPOPLPUSH atomically moves messages from pending to processing;
- After a successful commit the message is removed from processing;
- If the process is killed or MySQL is unavailable, messages stay in processing and are
  replayed on restart;
- idempotency_key is unique, so duplicate deliveries are dropped by INSERT IGNORE.
"""
import json
import logging
import threading
import time

from src.services import keys
from src.services.health import clear_degraded, mark_degraded

logger = logging.getLogger(__name__)


class ArchiveWorker(threading.Thread):
    def __init__(self, store, persistent, config):
        super().__init__(name="archive-worker", daemon=True)
        self.r = store.client
        self.store = store
        self.persistent = persistent
        self.config = config
        self._stop_event = threading.Event()

    def stop(self):
        self._stop_event.set()

    def run(self):
        logger.info("归档 Worker 启动")
        # Retry startup replay while Redis is unavailable, so the thread does not exit right after start
        while not self._stop_event.is_set():
            try:
                self._requeue_processing()
                break
            except Exception:
                logger.exception("启动回补失败，2 秒后重试")
                mark_degraded(self.store)
                self._stop_event.wait(2)

        while not self._stop_event.is_set():
            try:
                self._drain_account_pending()
                batch = self._collect_batch()
                if not batch:
                    continue
                self._write_batch(batch)
                clear_degraded(self.store)
            except Exception:
                logger.exception("归档循环异常，2 秒后重试")
                mark_degraded(self.store)
                self._stop_event.wait(2)
        logger.info("归档 Worker 退出")

    # ---------- Startup replay ----------

    def _requeue_processing(self):
        """Move unacknowledged messages from the previous run back from processing to pending."""
        moved = 0
        while not self._stop_event.is_set():
            raw = self.r.rpoplpush(keys.ARCHIVE_PROCESSING, keys.ARCHIVE_PENDING)
            if raw is None:
                break
            moved += 1
        if moved:
            logger.warning("启动回补 %d 条未确认消息", moved)

    # ---------- Fetch batch ----------

    def _collect_batch(self):
        first = self.r.brpoplpush(
            keys.ARCHIVE_PENDING, keys.ARCHIVE_PROCESSING, timeout=1
        )
        if not first:
            return []
        batch = [first]
        for _ in range(self.config["ARCHIVE_BATCH_SIZE"] - 1):
            item = self.r.rpoplpush(keys.ARCHIVE_PENDING, keys.ARCHIVE_PROCESSING)
            if item is None:
                break
            batch.append(item)
        return batch

    # ---------- Write to database ----------

    def _write_batch(self, raw_batch):
        messages, valid_raws = [], []
        for raw in raw_batch:
            try:
                message = json.loads(raw)
                message["id"], message["nickname"], message["content"], message["sent_at"]
            except (ValueError, KeyError, TypeError):
                logger.warning("丢弃非法归档消息: %s", raw[:120])
                self.r.lrem(keys.ARCHIVE_PROCESSING, 1, raw)
                continue
            messages.append(message)
            valid_raws.append(raw)

        if not messages:
            return

        while not self._stop_event.is_set():
            try:
                self.persistent.save_messages_batch(messages)
                break
            except Exception as exc:
                logger.warning("归档写库失败，2 秒后重试：%s", exc)
                mark_degraded(self.store)
                self._stop_event.wait(2)

        if self._stop_event.is_set():
            return

        pipe = self.r.pipeline(transaction=False)
        for raw in valid_raws:
            pipe.lrem(keys.ARCHIVE_PROCESSING, 1, raw)
        pipe.execute()
        logger.debug("归档 %d 条消息", len(messages))

    # ---------- Fill in degraded accounts ----------

    def _drain_account_pending(self):
        while not self._stop_event.is_set():
            raw = self.r.lpop(keys.ACCOUNT_PENDING)
            if raw is None:
                return
            try:
                payload = json.loads(raw)
                nickname = payload["nickname"]
            except (ValueError, KeyError, TypeError):
                logger.warning("丢弃非法待补账号: %s", raw[:120])
                continue
            try:
                self.persistent.ensure_account(nickname)
                logger.info("降级期间账号已补建: %s", nickname)
            except Exception as exc:
                logger.warning("账号补建失败，稍后重试：%s", exc)
                self.r.lpush(keys.ACCOUNT_PENDING, raw)
                mark_degraded(self.store)
                time.sleep(2)
                return