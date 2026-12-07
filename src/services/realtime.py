"""Realtime service layer (Redis): nickname reservation, tokens, hot message window, spam
detection, and online status.

This layer only touches Redis; it never writes MySQL or paginates history. Every critical
"check + write" path is reduced to a single atomic command or a mutex-guarded critical section.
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
    def __init__(self, store, config):
        self.store = store
        self.r = store.client
        self.config = config

    def _release_lock(self, lock_key, lock_value):
        """Delete only the lock we hold: WATCH + MULTI make the compare-and-delete atomic."""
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
        if not isinstance(nickname, str):
            raise ValidationError("昵称必须是字符串")
        nickname = nickname.strip()
        if not (1 <= len(nickname) <= 32):
            raise ValidationError("昵称长度必须为 1 至 32 个字符")
        if any(ch in nickname for ch in "\r\n\t"):
            raise ValidationError("昵称不能包含换行或制表符")
        return nickname

    def login(self, nickname):
        """Reserve the nickname and issue a token.

        Rules:
        - Nickname taken and currently online: reject (only one session per nickname at a time);
        - Nickname registered but offline: treated as a returning user, re-login allowed;
        - Nickname not registered: SADD reserves it, then login is allowed.
        Under concurrency a SET NX login lock turns "check + reserve + go online" into a
        serial critical section, so only one concurrent login per nickname can succeed.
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
        """Validate the token and slide its expiry; return the nickname or None."""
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
        now = int(time.time())
        pipe = self.r.pipeline(transaction=False)
        pipe.sadd(keys.ONLINE, nickname)
        pipe.hset(keys.ACTIVE, nickname, now)
        pipe.execute()

    # ---------- Online status ----------

    def online_users(self):
        """Return the list of online nicknames (timed-out members are removed automatically)."""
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
        """Background periodic cleanup: 10 minutes of inactivity counts as offline (tokens still valid are not deleted)."""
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
        """Send a message: apply the atomic rate limit first, then atomically write to the hot
        window and the archive queue.

        Returns the message body; identical content from the same nickname within 120
        seconds raises SpamLimited.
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
        # A single SET NX EX command performs "check + write + expire"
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
        """Refill the hot window after sourcing from MySQL, writing at most the latest 200.

        messages must be in newest-to-oldest order; returns the number actually written.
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
        self.r.delete(keys.HOT)