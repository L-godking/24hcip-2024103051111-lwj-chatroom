"""脚本公共工具：引导应用、清理测试数据、追加测试报告。"""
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
    """不启动后台线程，便于脚本独占队列做确定性验证。"""
    app = create_app(start_workers=False)
    services = app.extensions["services"]
    return (
        app,
        services["realtime"],
        services["persistent"],
        app.extensions["store"],
    )


def drain_pending(store, persistent, batch_size=200):
    """把归档队列里的消息直接写入 MySQL（脚本模式下代替 Worker）。"""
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
    """清理测试产生的昵称、会话、在线状态与数据库记录。"""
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
    """把测试结果追加到 docs/test-report.md，便于直接写进实训报告。"""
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