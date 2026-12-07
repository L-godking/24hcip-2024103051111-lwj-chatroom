"""Write-behind asynchronous archive Worker.

Requests only touch Redis; this daemon drains ARCHIVE_PENDING in batches and writes MySQL
idempotently, so a slow or unavailable database never blocks a send.
- BRPOPLPUSH moves a message from pending to processing before MySQL sees it;
- A batch is acknowledged only after the INSERT commits, so a crash leaves it recoverable;
- Delivery is at-least-once and the unique idempotency_key collapses duplicates, yielding
  exactly-once rows; failures mark the store degraded and retry every 2 s instead of dying.
"""
import json
import logging
import threading
import time

from src.services import keys
from src.services.health import clear_degraded, mark_degraded

logger = logging.getLogger(__name__)


class ArchiveWorker(threading.Thread):
    """Daemon translating the Redis queue into idempotent MySQL batches.

    Startup first moves any leftover in-flight entries back to pending, then the steady
    loop repeatedly drains degraded accounts, collects a batch, writes it and clears the
    degraded flag. An iteration error is logged and retried after 2 s; the thread only
    exits when stop() is called.
    """

    def __init__(self, store, persistent, config):
        super().__init__(name="archive-worker", daemon=True)
        self.r = store.client
        self.store = store
        self.persistent = persistent
        self.config = config
        self._stop_event = threading.Event()

    def stop(self):
        """Request shutdown; in-flight entries stay in processing for the next start to replay."""
        self._stop_event.set()

    def run(self):
        """Replay leftovers once, then archive batches until stop() is signalled."""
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
                # Accounts from the degradation window are repaired before new messages so
                # recovery is not starved by a continuous message backlog.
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
        """Return unacknowledged messages from the previous run to the pending queue.

        RPOPLPUSH preserves each payload; replay is safe because the unique key absorbs any
        duplicate that was actually committed before the crash.
        """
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
        """Claim one batch from pending, blocking up to 1 s for the first message.

        BRPOPLPUSH is the reliable-queue primitive: the item is in processing before it is
        handed to MySQL, so a crash between claim and commit leaves it replayable. Remaining
        items use non-blocking RPOPLPUSH to avoid waiting for a full batch.
        """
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
        """Insert valid messages, then acknowledge them in one pipeline.

        Payloads that fail the shape check are removed immediately so they cannot poison the
        queue. MySQL writes retry every 2 s until they succeed or the worker stops; the raw
        entries are LREM'd only after the batch commits, which is the at-least-once guarantee.
        """
        messages, valid_raws = [], []
        for raw in raw_batch:
            try:
                message = json.loads(raw)
                # Touching each required key is a cheap presence check: a missing field
                # raises KeyError and marks the payload malformed.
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

        # One pipeline acknowledges the whole committed batch; LREM removes one copy of each
        # raw value, so a replay that inserted nothing still leaves the queue clean.
        pipe = self.r.pipeline(transaction=False)
        for raw in valid_raws:
            pipe.lrem(keys.ARCHIVE_PROCESSING, 1, raw)
        pipe.execute()
        logger.debug("归档 %d 条消息", len(messages))

    # ---------- Fill in degraded accounts ----------

    def _drain_account_pending(self):
        """Re-create accounts queued while MySQL was degraded.

        On failure the raw entry is pushed back and the method returns, so the next pass
        retries later; malformed entries are dropped. Order is irrelevant because
        ensure_account is idempotent.
        """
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
                # Put the job back before returning; ensure_account is idempotent, so a
                # retry cannot create a duplicate even if the first attempt half-succeeded.
                self.r.lpush(keys.ACCOUNT_PENDING, raw)
                mark_degraded(self.store)
                time.sleep(2)
                return