"""Realtime service layer (Redis): nickname reservation, sessions, hot window, spam limit,
and online presence.

Boundary: this layer touches Redis only; MySQL writes and history pagination belong to the
persistent and view layers. A Redis failure surfaces as an exception for the caller to map.

Invariants: every "check + write" step is one atomic command or a mutex-guarded critical
section; the hot list holds at most HOT_WINDOW_SIZE newest messages; ARCHIVE_PENDING is the
only hand-off to MySQL, so an accepted message survives a database outage.
"""
import hashlib
import json
import logging
import secrets
import time
import uuid

import redis

from src.services import keys
from src.services.errors import NicknameTaken, SpamLimited, ValidationError

logger = logging.getLogger(__name__)


class RealtimeService:
    """Applies the realtime rules over a shared Redis connection pool.

    Methods are safe to call from concurrent threads and from multiple processes: state
    transitions rely on Redis atomics (SET NX, MULTI, SADD) instead of in-process locks.
    """

    def __init__(self, store, config):
        self.store = store
        self.r = store.client
        self.config = config

    def _release_lock(self, lock_key, lock_value):
        """Delete the login lock only if this caller still owns it.

        WATCH observes the key, then MULTI makes the compare-and-delete atomic. A WatchError
        means another login modified the key between WATCH and EXEC, so the loop re-reads it.
        If the process dies before release, the short TTL reclaims the lock on its own.
        """
        with self.r.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(lock_key)
                    if pipe.get(lock_key) != lock_value:
                        pipe.unwatch()
                        return
                    pipe.multi()
                    pipe.delete(lock_key)
                    pipe.execute()
                    return
                except redis.WatchError:
                    continue

    # ---------- Nicknames and sessions ----------

    @staticmethod
    def normalize_nickname(nickname):
        """Validate and trim a nickname, raising ValidationError with a user-facing reason.

        Case is preserved on purpose: the Redis set and the utf8mb4_bin column are both
        case-sensitive, so "Ann" and "ann" are different accounts. Returns the trimmed value.
        """
        if not isinstance(nickname, str):
            raise ValidationError("昵称必须是字符串")
        nickname = nickname.strip()
        if not (1 <= len(nickname) <= 32):
            raise ValidationError("昵称长度必须为 1 至 32 个字符")
        if any(ch in nickname for ch in "\r\n\t"):
            raise ValidationError("昵称不能包含换行或制表符")
        return nickname

    def login(self, nickname):
        """Reserve a nickname and issue a new session token.

        Precondition: nickname passes normalize_nickname.
        Rules: an online nickname is rejected with NicknameTaken (one session per nickname);
        a registered but offline nickname is a returning user and may log in again; an
        unregistered nickname is reserved with SADD first.
        Concurrency: the SET NX login lock serialises "check + reserve + go online", so only
        one of many parallel logins wins and the rest raise NicknameTaken.
        Side effects: atomically writes the token, its per-nickname index, ONLINE and ACTIVE;
        returns the token. The lock is always released, even on failure.
        """
        nickname = self.normalize_nickname(nickname)
        lock_key = keys.login_lock_key(nickname)
        lock_value = secrets.token_hex(8)
        if not self.r.set(lock_key, lock_value, nx=True, ex=10):
            raise NicknameTaken("该昵称正在登录，请稍后重试")

        try:
            if self.r.sismember(keys.ONLINE, nickname):
                raise NicknameTaken("该昵称当前已在线，请更换昵称")

            # Set reservation: repeating SADD on a registered nickname returns 0 and does not affect returning users
            self.r.sadd(keys.NICKNAMES, nickname)

            # Keep only the newest session per nickname; kick out leftover tokens
            old_tokens = self.r.smembers(keys.sessions_of_key(nickname))
            if old_tokens:
                cleanup = self.r.pipeline(transaction=False)
                for old_token in old_tokens:
                    cleanup.delete(keys.session_key(old_token))
                cleanup.delete(keys.sessions_of_key(nickname))
                cleanup.execute()

            token = secrets.token_urlsafe(24)
            now = int(time.time())
            session_payload = json.dumps(
                {"nickname": nickname, "login_at": now}, ensure_ascii=False
            )
            # MULTI publishes token, index, presence and activity together, so a reader can
            # never observe a session that is only half created.
            pipe = self.r.pipeline(transaction=True)
            pipe.set(keys.session_key(token), session_payload, ex=self.config["SESSION_TTL"])
            pipe.sadd(keys.sessions_of_key(nickname), token)
            pipe.expire(keys.sessions_of_key(nickname), self.config["SESSION_TTL"])
            pipe.sadd(keys.ONLINE, nickname)
            pipe.hset(keys.ACTIVE, nickname, now)
            pipe.execute()
            return token
        finally:
            try:
                self._release_lock(lock_key, lock_value)
            except Exception:  # Lock release failure does not affect the login result
                logger.warning("释放登录锁失败: %s", nickname, exc_info=True)

    def current_user(self, token):
        """Resolve a session token to a nickname and slide the session TTL.

        Returns None for a missing, expired or corrupt session, or when the Redis read fails;
        callers treat None as "not logged in". Refresh failures are logged but not fatal, so
        a transient Redis hiccup does not log everyone out.
        """
        if not token:
            return None
        try:
            raw = self.r.get(keys.session_key(token))
        except Exception:
            logger.warning("读取会话失败", exc_info=True)
            return None
        if not raw:
            return None
        try:
            payload = json.loads(raw)
            nickname = payload["nickname"]
        except (ValueError, KeyError):
            return None

        now = int(time.time())
        # Non-transactional pipeline: one round trip refreshes the token/index TTLs and
        # presence; an error only risks earlier expiry, which is safe.
        pipe = self.r.pipeline(transaction=False)
        pipe.expire(keys.session_key(token), self.config["SESSION_TTL"])
        pipe.expire(keys.sessions_of_key(nickname), self.config["SESSION_TTL"])
        pipe.sadd(keys.ONLINE, nickname)
        pipe.hset(keys.ACTIVE, nickname, now)
        try:
            pipe.execute()
        except Exception:
            logger.warning("刷新会话状态失败", exc_info=True)
        return nickname

    def logout(self, nickname, token):
        """Revoke the given token and clear the nickname's presence.

        When token is falsy only presence is cleared (the cookie was already gone); the
        operation is best-effort and idempotent.
        """
        if not nickname:
            return
        pipe = self.r.pipeline(transaction=False)
        if token:
            pipe.delete(keys.session_key(token))
            pipe.srem(keys.sessions_of_key(nickname), token)
        pipe.srem(keys.ONLINE, nickname)
        pipe.hdel(keys.ACTIVE, nickname)
        pipe.execute()

    def heartbeat(self, nickname):
        """Refresh presence without touching the session TTL; the next poll keeps the user alive."""
        now = int(time.time())
        pipe = self.r.pipeline(transaction=False)
        pipe.sadd(keys.ONLINE, nickname)
        pipe.hset(keys.ACTIVE, nickname, now)
        pipe.execute()

    # ---------- Online status ----------

    def online_users(self):
        """Return the sorted list of nicknames considered online.

        Presence is advisory: members whose last ACTIVE timestamp is older than
        OFFLINE_TIMEOUT are pruned here before returning. Session tokens are not deleted,
        so a pruned user is still authenticated until the token TTL expires.
        """
        now = time.time()
        members = self.r.smembers(keys.ONLINE)
        if not members:
            return []
        actives = self.r.hgetall(keys.ACTIVE)
        alive, stale = [], []
        for nickname in members:
            try:
                last_active = float(actives.get(nickname, 0) or 0)
            except (TypeError, ValueError):
                last_active = 0
            if now - last_active > self.config["OFFLINE_TIMEOUT"]:
                stale.append(nickname)
            else:
                alive.append(nickname)
        if stale:
            self._remove_online(stale)
        alive.sort()
        return alive

    def _remove_online(self, nicknames):
        pipe = self.r.pipeline(transaction=False)
        for nickname in nicknames:
            pipe.srem(keys.ONLINE, nickname)
            pipe.hdel(keys.ACTIVE, nickname)
        pipe.execute()

    def sweep_online(self):
        """Timer-driven variant of online_users that only prunes stale presence.

        Returns the removed nicknames. Deleting ONLINE/ACTIVE entries never invalidates
        session tokens, so a quiet tab can reconnect without logging in again.
        """
        removed = []
        now = time.time()
        for nickname in self.r.smembers(keys.ONLINE):
            try:
                last_active = float(self.r.hget(keys.ACTIVE, nickname) or 0)
            except (TypeError, ValueError):
                last_active = 0
            if now - last_active > self.config["OFFLINE_TIMEOUT"]:
                removed.append(nickname)
        if removed:
            self._remove_online(removed)
            logger.info("清理离线用户 %d 个: %s", len(removed), removed)
        return removed

    # ---------- Messages ----------

    def send_message(self, nickname, content):
        """Validate, rate-limit and durably enqueue one chat message.

        Validation: content must be a non-empty string within MAX_CONTENT_LEN, else
        ValidationError.
        Rate limit: a SET NX EX key derived from (nickname, sha1(content)) admits one
        identical send per SPAM_WINDOW seconds; a repeat raises SpamLimited carrying the
        remaining TTL.
        Atomicity: the MULTI pipeline prepends to the hot list, trims it, and pushes the
        same payload to ARCHIVE_PENDING in one step. If the pipeline fails, the rate-limit
        key is deleted so the user is not locked out. A returned message is already queued
        for MySQL, so the send is durable before the HTTP response is written.
        """
        if not isinstance(content, str):
            raise ValidationError("消息内容必须是字符串")
        content = content.strip()
        if not content:
            raise ValidationError("消息内容不能为空")
        if len(content) > self.config["MAX_CONTENT_LEN"]:
            raise ValidationError("单条消息不能超过 %d 字" % self.config["MAX_CONTENT_LEN"])

        digest = hashlib.sha1(content.encode("utf-8")).hexdigest()
        spam_key = keys.spam_key(nickname, digest)
        # SET NX EX answers "was this content accepted?" and arms the expiry in one atomic
        # step, so two concurrent identical sends cannot both pass the check.
        accepted = self.r.set(
            spam_key, "1", nx=True, ex=self.config["SPAM_WINDOW"]
        )
        if not accepted:
            remaining = self.r.ttl(spam_key)
            raise SpamLimited(remaining if remaining and remaining > 0 else self.config["SPAM_WINDOW"])

        message = {
            "id": uuid.uuid4().hex,
            "nickname": nickname,
            "content": content,
            "sent_at": int(time.time() * 1000),
        }
        payload = json.dumps(message, ensure_ascii=False)
        try:
            pipe = self.r.pipeline(transaction=True)
            # Hot window: prepend the new message and trim to the size limit
            pipe.lpush(keys.HOT, payload)
            pipe.ltrim(keys.HOT, 0, self.config["HOT_WINDOW_SIZE"] - 1)
            # Write-behind persistence: enqueue only, no MySQL write inside the request (LPUSH + BRPOPLPUSH is FIFO)
            pipe.lpush(keys.ARCHIVE_PENDING, payload)
            pipe.sadd(keys.ONLINE, nickname)
            pipe.hset(keys.ACTIVE, nickname, int(time.time()))
            pipe.execute()
        except Exception:
            # Release the rate-limit marker on write failure to avoid wrongly locking the user
            self.r.delete(spam_key)
            raise
        return message

    def hot_messages(self, limit=None):
        """Return up to limit hottest messages, newest first.

        limit is clamped to [1, HOT_WINDOW_SIZE]. Individual unparsable entries are skipped
        and logged so one corrupt value cannot break the whole page.
        """
        limit = limit or self.config["HOT_PAGE_SIZE"]
        limit = max(1, min(int(limit), self.config["HOT_WINDOW_SIZE"]))
        raw_items = self.r.lrange(keys.HOT, 0, limit - 1)
        messages = []
        for raw in raw_items:
            try:
                messages.append(json.loads(raw))
            except ValueError:
                logger.warning("忽略无法解析的热消息: %s", raw[:80])
        return messages

    def hot_size(self):
        return self.r.llen(keys.HOT)

    def backfill_hot(self, messages):
        """Load an empty hot window from MySQL, writing at most HOT_WINDOW_SIZE messages.

        Precondition: messages are ordered newest-to-oldest (PersistentService.latest_messages).
        The NX backfill mutex plus a second length check keep concurrent requests from
        double-loading; returns the number written, or 0 if the window is already populated
        or another backfill holds the lock.
        """
        if not messages:
            return 0
        if self.r.llen(keys.HOT) > 0:
            return 0
        # Backfill mutex: prevent concurrent refills from double-loading
        if not self.r.set(keys.HOT_BACKFILL_LOCK, "1", nx=True, ex=5):
            return 0
        try:
            if self.r.llen(keys.HOT) > 0:
                return 0
            limited = messages[: self.config["HOT_WINDOW_SIZE"]]
            pipe = self.r.pipeline(transaction=True)
            pipe.delete(keys.HOT)
            for message in limited:  # RPUSH newest-to-oldest so the list head stays newest
                pipe.rpush(keys.HOT, json.dumps(message, ensure_ascii=False))
            pipe.ltrim(keys.HOT, 0, self.config["HOT_WINDOW_SIZE"] - 1)
            pipe.execute()
            return len(limited)
        finally:
            try:
                self.r.delete(keys.HOT_BACKFILL_LOCK)
            except Exception:
                pass

    def clear_hot_window(self):
        """Drop the hot list; used by rebuild tooling and tests."""
        self.r.delete(keys.HOT)