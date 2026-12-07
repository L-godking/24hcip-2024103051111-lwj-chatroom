"""Generate a requested number of messages so history/latency tests have volume.

Precondition: Redis and MySQL are reachable. The script ensures the seed account exists,
sends through RealtimeService (so rate limits and the hot window behave normally), then
drains the archive queue synchronously because no worker is running. Presence is cleared
afterwards, but the seeded rows stay in MySQL for later reads.

Usage:
    python scripts/seed.py --count 300
    python scripts/seed.py --count 1000 --nick history_seed
"""
import argparse
import os
import sys
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import bootstrap, drain_pending
from src.services import keys


def main():
    """Send --count messages for --nick, persist them, and print queue/database totals."""
    parser = argparse.ArgumentParser(description="生成聊天室测试消息")
    parser.add_argument("--count", type=int, default=300, help="生成消息条数")
    parser.add_argument("--nick", default="seed_bot", help="造数使用的昵称")
    args = parser.parse_args()

    _app, realtime, persistent, store = bootstrap()
    nickname = args.nick

    persistent.ensure_account(nickname)
    for index in range(args.count):
        content = "历史消息 #%d :: %s" % (index + 1, uuid.uuid4().hex[:8])
        realtime.send_message(nickname, content)
        if (index + 1) % 100 == 0:
            print("已发送 %d/%d" % (index + 1, args.count))

    archived = drain_pending(store, persistent)
    # Do not keep the online state after seeding
    store.client.srem(keys.ONLINE, nickname)
    store.client.hdel(keys.ACTIVE, nickname)

    print("发送完成：%d 条；本批落库：%d 条" % (args.count, archived))
    print("MySQL 消息总数：%d" % persistent.count_messages())
    print("Redis 热窗口长度：%d（上限 %d）" % (realtime.hot_size(), 200))


if __name__ == "__main__":
    main()