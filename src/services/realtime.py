"""实时服务层（Redis）：昵称占位、令牌、热消息窗口、刷屏判定、在线状态。

本层只操作 Redis，不落 MySQL、不做历史分页。
所有“判断+写入”的关键路径都收敛为单条原子命令或带互斥锁的临界区。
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
        """只删除自己持有的锁：WATCH + MULTI 保证比较与删除原子。"""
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

    # ---------- 昵称与会话 ----------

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
        """昵称占位并签发令牌。

        规则：
        - 昵称已被占用且当前在线：拒绝（同一昵称同时只允许一个会话）；
        - 昵称已注册但离线：视为老用户回归，允许重新登录；
        - 昵称未注册：SADD 占位后允许登录。
        并发下用 SET NX 登录锁把“判重 + 占位 + 上线”变成串行临界区，
        因此同一昵称并发登录只会有一个成功。
        """
        nickname = self.normalize_nickname(nickname)
        lock_key = keys.login_lock_key(nickname)
        lock_value = secrets.token_hex(8)
        if not self.r.set(lock_key, lock_value, nx=True, ex=10):
            raise NicknameTaken("该昵称正在登录，请稍后重试")

        try:
            if self.r.sismember(keys.ONLINE, nickname):
                raise NicknameTaken("该昵称当前已在线，请更换昵称")

            # 集合占位：已注册昵称重复 SADD 返回 0，不影响老用户回归
            self.r.sadd(keys.NICKNAMES, nickname)

            # 同一昵称只保留最新一个会话，踢掉残留令牌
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
            except Exception:  # 释放锁失败不影响登录结果
                logger.warning("释放登录锁失败: %s", nickname, exc_info=True)

    def current_user(self, token):
        """校验令牌并滑动续期；返回昵称或 None。"""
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

    # ---------- 在线状态 ----------

    def online_users(self):
        """返回在线昵称列表（自动剔除超时成员）。"""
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
        """后台定时清理：10 分钟无活动视为离线（不删除仍在有效期内的令牌）。"""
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

    # ---------- 消息 ----------

    def send_message(self, nickname, content):
        """发送消息：先原子限流，再原子写入热窗口与归档队列。

        返回消息体；同一昵称 120 秒内相同内容会抛出 SpamLimited。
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
        # SET NX EX 单条命令完成“判定 + 写入 + 过期”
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
            # 热窗口：头插新消息并按上限裁剪
            pipe.lpush(keys.HOT, payload)
            pipe.ltrim(keys.HOT, 0, self.config["HOT_WINDOW_SIZE"] - 1)
            # 写后异步落库：只进队列，不在请求内写 MySQL（LPUSH + BRPOPLPUSH 为 FIFO）
            pipe.lpush(keys.ARCHIVE_PENDING, payload)
            pipe.sadd(keys.ONLINE, nickname)
            pipe.hset(keys.ACTIVE, nickname, int(time.time()))
            pipe.execute()
        except Exception:
            # 写入失败时释放限流标记，避免误锁用户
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
        """回源 MySQL 后回填热窗口，最多写最近 200 条。

        messages 需为“新到旧”顺序，返回实际写入条数。
        """
        if not messages:
            return 0
        if self.r.llen(keys.HOT) > 0:
            return 0
        # 回填互斥：避免并发回源重复灌入
        if not self.r.set(keys.HOT_BACKFILL_LOCK, "1", nx=True, ex=5):
            return 0
        try:
            if self.r.llen(keys.HOT) > 0:
                return 0
            limited = messages[: self.config["HOT_WINDOW_SIZE"]]
            pipe = self.r.pipeline(transaction=True)
            pipe.delete(keys.HOT)
            for message in limited:  # 新到旧依次 RPUSH，列表头仍是最新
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