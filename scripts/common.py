"""Shared script utilities: bootstrap the app, clean test data, append test reports."""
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
    """Skip background threads so scripts can own the queues for deterministic verification."""
    app = create_app(start_workers=False)
    services = app.extensions["services"]
    return (
        app,
        services["realtime"],
        services["persistent"],
        app.extensions["store"],
    )


def drain_pending(store, persistent, batch_size=200):
    """Write messages from the archive queue directly to MySQL (replaces the Worker in script mode)."""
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
    """Clean up nicknames, sessions, online state and database records created by tests."""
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
    """Append test results to docs/test-report.md for direct use in the training report."""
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