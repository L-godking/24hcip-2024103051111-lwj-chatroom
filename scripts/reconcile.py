"""Read-only comparison of the Redis and MySQL views of the same data.

No repair is attempted: the script prints missing/extra nicknames, hot messages absent from
MySQL, how many of those are still in the archive queues (expected lag), and queue backlog.
Accounts currently queued for backfill are reported separately, so degraded-mode logins are
not counted as errors. Exit code 0 means no unexplained differences.

Checks:
1. Differences between the Redis nickname set and the MySQL accounts table;
2. Whether every message in the Redis hot window can be found in MySQL (messages not yet
   archived but still in the queue are listed separately);
3. Queue backlog and total message count.
Usage: python scripts/reconcile.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import bootstrap
from src.services import keys


def _queue_ids(r, key):
    """Collect message ids referenced by a Redis list, skipping malformed entries."""
    ids = set()
    for raw in r.lrange(key, 0, -1):
        try:
            ids.add(json.loads(raw)["id"])
        except (ValueError, KeyError, TypeError):
            continue
    return ids


def _queue_nicknames(r, key):
    """Collect nicknames referenced by a Redis list, skipping malformed entries."""
    nicks = set()
    for raw in r.lrange(key, 0, -1):
        try:
            nicks.add(json.loads(raw)["nickname"])
        except (ValueError, KeyError, TypeError):
            continue
    return nicks


def main():
    """Print the cross-store diff and return a non-zero exit code on real errors."""
    _app, realtime, persistent, store = bootstrap()
    r = store.client

    db_nicknames = set(persistent.all_nicknames())
    redis_nicknames = set(r.smembers(keys.NICKNAMES))
    pending_accounts = _queue_nicknames(r, keys.ACCOUNT_PENDING)

    missing_nicknames = sorted(db_nicknames - redis_nicknames)
    extra_nicknames = sorted(redis_nicknames - db_nicknames)
    extra_to_repair = sorted(set(extra_nicknames) & pending_accounts)
    extra_errors = sorted(set(extra_nicknames) - pending_accounts)

    hot_messages = realtime.hot_messages(200)
    hot_ids = {message["id"] for message in hot_messages}
    in_db = persistent.existing_idempotency_keys(hot_ids)
    not_in_db = hot_ids - in_db
    in_flight = _queue_ids(r, keys.ARCHIVE_PENDING) | _queue_ids(
        r, keys.ARCHIVE_PROCESSING
    )
    waiting_archive = sorted(not_in_db & in_flight)
    missing_messages = sorted(not_in_db - in_flight)

    print("=== 两库对账 ===")
    print("MySQL 账号数：%d；Redis 昵称集合：%d" % (len(db_nicknames), len(redis_nicknames)))
    print("昵称缺失（MySQL 有、Redis 无）：%d" % len(missing_nicknames))
    print("昵称多余（Redis 有、MySQL 无）：%d（其中待补建 %d）"
          % (len(extra_nicknames), len(extra_to_repair)))
    print("热窗口消息：%d；已在 MySQL：%d" % (len(hot_ids), len(in_db)))
    print("待归档（仍在队列，允许的时延）：%d" % len(waiting_archive))
    print("缺失消息（热窗口有、MySQL 无且不在队列）：%d" % len(missing_messages))
    print("MySQL 消息总数：%d" % persistent.count_messages())
    print("归档队列积压：pending=%d，processing=%d"
          % (r.llen(keys.ARCHIVE_PENDING), r.llen(keys.ARCHIVE_PROCESSING)))

    if missing_nicknames:
        print("  缺少昵称样例：%s" % missing_nicknames[:10])
    if extra_errors:
        print("  多余昵称样例：%s" % extra_errors[:10])
    if missing_messages:
        print("  缺失消息样例：%s" % missing_messages[:10])

    errors = len(missing_nicknames) + len(extra_errors) + len(missing_messages)
    print("对账错误合计：%d" % errors)
    return 0 if errors == 0 else 1


if __name__ == "__main__":
    sys.exit(main())