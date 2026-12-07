"""Redis 重建脚本：从 MySQL 重建昵称集合与最近 200 条热消息。

用法：python scripts/rebuild_redis.py
验收判据：重建后与 MySQL 比对差异为 0。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import bootstrap
from src.services import keys


def main():
    _app, realtime, persistent, store = bootstrap()
    r = store.client

    # 1. 昵称占用集合：从账号表全量重建
    db_nicknames = persistent.all_nicknames()
    r.delete(keys.NICKNAMES)
    if db_nicknames:
        r.sadd(keys.NICKNAMES, *db_nicknames)

    # 2. 热窗口：只回填最近 200 条
    latest = persistent.latest_messages(200)
    r.delete(keys.HOT)
    r.delete(keys.HOT_BACKFILL_LOCK)  # 清理可能残留的回填锁
    realtime.backfill_hot(latest)

    # 3. 重建后对账
    redis_nicknames = set(r.smembers(keys.NICKNAMES))
    db_nickname_set = set(db_nicknames)
    hot_ids = {message["id"] for message in realtime.hot_messages(200)}
    in_db = persistent.existing_idempotency_keys(hot_ids)

    missing_nicknames = sorted(db_nickname_set - redis_nicknames)
    extra_nicknames = sorted(redis_nicknames - db_nickname_set)
    missing_messages = sorted(hot_ids - in_db)

    print("重建完成：账号 %d 个，热消息 %d 条" % (len(db_nicknames), len(hot_ids)))
    print("昵称集合差异：缺少 %d，多余 %d" % (len(missing_nicknames), len(extra_nicknames)))
    print("热窗口消息在 MySQL 缺失：%d" % len(missing_messages))
    if missing_nicknames:
        print("  缺少昵称：%s" % missing_nicknames[:10])
    if extra_nicknames:
        print("  多余昵称：%s" % extra_nicknames[:10])
    if missing_messages:
        print("  缺失消息：%s" % missing_messages[:10])

    diff = len(missing_nicknames) + len(extra_nicknames) + len(missing_messages)
    print("对账差异合计：%d" % diff)
    return 0 if diff == 0 else 1


if __name__ == "__main__":
    sys.exit(main())