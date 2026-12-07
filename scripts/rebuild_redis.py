"""Rebuild the Redis nickname set and hot window from MySQL after a flush.

Precondition: MySQL is the source of truth and is reachable. The script clears the nickname
set and hot list, re-adds all accounts, backfills the newest 200 messages and immediately
reconciles the result. Exit code 0 means missing/extra nicknames and missing hot messages
all total zero; any difference is printed with up to 10 samples.

Usage: python scripts/rebuild_redis.py
Acceptance criterion: zero differences against MySQL after the rebuild.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import bootstrap
from src.services import keys


def main():
    """Rebuild Redis state, print a reconciliation summary, return 0 when the diff is 0."""
    _app, realtime, persistent, store = bootstrap()
    r = store.client

    # 1. Nickname reservation set: rebuild in full from the accounts table
    db_nicknames = persistent.all_nicknames()
    r.delete(keys.NICKNAMES)
    if db_nicknames:
        r.sadd(keys.NICKNAMES, *db_nicknames)

    # 2. Hot window: backfill only the latest 200 messages
    latest = persistent.latest_messages(200)
    r.delete(keys.HOT)
    r.delete(keys.HOT_BACKFILL_LOCK)  # Clear any leftover backfill lock
    realtime.backfill_hot(latest)

    # 3. Reconcile after the rebuild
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