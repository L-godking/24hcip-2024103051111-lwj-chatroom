"""Shared helpers for the verification scripts.

bootstrap() builds the app without background workers so scripts can push queues and drain
them deterministically; drain_pending() plays the role of ArchiveWorker; cleanup_nickname()
removes everything a test created; append_report() writes markdown into docs/test-report.md.
Scripts import this module after inserting the repository root on sys.path.
"""
import json
import os
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.app import create_app  # noqa: E402
from src.services import keys  # noqa: E402


def bootstrap():
    """Return (app, realtime, persistent, store) with all background workers disabled.

    Requires Redis and MySQL to be reachable for the returned services to be usable;
    construction itself only probes MySQL to auto-create the database.
    """
    app = create_app(start_workers=False)
    services = app.extensions["services"]
    return (
        app,
        services["realtime"],
        services["persistent"],
        app.extensions["store"],
    )


def drain_pending(store, persistent, batch_size=200):
    """Move queued messages to MySQL synchronously, mimicking ArchiveWorker.

    Pops up to batch_size entries per round, skips malformed JSON and returns the number
    written. It bypasses ARCHIVE_PROCESSING, so only use it when no worker is running
    (bootstrap disables them).
    """
    r = store.client
    moved = 0
    while True:
        batch = []
        for _ in range(batch_size):
            raw = r.lpop(keys.ARCHIVE_PENDING)
            if raw is None:
                break
            try:
                batch.append(json.loads(raw))
            except ValueError:
                continue
        if not batch:
            break
        persistent.save_messages_batch(batch)
        moved += len(batch)
    return moved


def cleanup_nickname(store, persistent, nickname):
    """Delete every trace of a test nickname in Redis and MySQL.

    Removes sessions, the nickname index, presence and the accounts/audit/messages rows;
    idempotent, so it is safe to call in a finally block.
    """
    r = store.client
    for token in r.smembers(keys.sessions_of_key(nickname)):
        r.delete(keys.session_key(token))
    r.delete(keys.sessions_of_key(nickname))
    r.srem(keys.NICKNAMES, nickname)
    r.srem(keys.ONLINE, nickname)
    r.hdel(keys.ACTIVE, nickname)
    persistent.pool.execute("DELETE FROM accounts WHERE nickname = %s", (nickname,))
    persistent.pool.execute("DELETE FROM audit_logs WHERE nickname = %s", (nickname,))
    persistent.pool.execute("DELETE FROM messages WHERE nickname = %s", (nickname,))


def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def append_report(title, lines):
    """Append a markdown section with execution time to docs/test-report.md.

    Creates docs/ if needed and prints the destination path; each line is written as-is so
    callers pass preformatted table rows.
    """
    docs = ROOT / "docs"
    docs.mkdir(parents=True, exist_ok=True)
    path = docs / "test-report.md"
    with path.open("a", encoding="utf-8") as handle:
        handle.write("\n## %s\n\n" % title)
        handle.write("- 执行时间：%s\n\n" % now_text())
        for line in lines:
            handle.write("%s\n" % line)
        handle.write("\n")
    print("测试结果已追加到 %s" % path)