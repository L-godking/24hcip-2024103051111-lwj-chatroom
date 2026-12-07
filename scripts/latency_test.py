"""Response-time and persistence-latency checks.

Measures P95 of POST /api/messages on a near-empty database, repeats after inserting 1000
historical messages, and reads the average sent_at -> archived_at lag from MySQL. N2 passes
when both P95s are <= 100 ms and do not grow more than 50%; N3 passes when average lag is
<= 3000 ms. Results are printed and appended to docs/test-report.md.

Usage: python scripts/latency_test.py
"""
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import (append_report, bootstrap, cleanup_nickname,  # noqa: E402
                            drain_pending)
from src.services import keys  # noqa: E402
from src.services.archive import ArchiveWorker  # noqa: E402


def percentile(values, ratio):
    """Linear-index percentile of values at ratio (0..1); 0.0 for empty input."""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round((len(ordered) - 1) * ratio)))
    return ordered[index]


def measure_send(client, phase, count):
    """POST count unique messages and return their elapsed times in milliseconds."""
    times = []
    for index in range(count):
        content = "lat-%s-%d-%s" % (phase, index, uuid.uuid4().hex[:8])
        start = time.perf_counter()
        response = client.post("/api/messages", json={"content": content})
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        if response.status_code != 201:
            raise RuntimeError(
                "发送失败：HTTP %s %s" % (response.status_code, response.get_data(as_text=True))
            )
        times.append(elapsed_ms)
    return times


def main():
    """Run the measurement phases, assert N2/N3, print and persist the report."""
    app, realtime, persistent, store = bootstrap()
    nickname = "t_lat_" + uuid.uuid4().hex[:8]

    worker = ArchiveWorker(store, persistent, app.config)
    worker.start()

    client = app.test_client()
    login = client.post("/login", data={"nickname": nickname})
    if login.status_code not in (302, 303):
        print("登录失败：HTTP %s" % login.status_code)
        return 1

    # First batch: near-empty database
    first = measure_send(client, "first", 200)
    # Append 1000 historical messages
    for index in range(1000):
        realtime.send_message(
            nickname, "volume-%d-%s" % (index, uuid.uuid4().hex[:6])
        )
    # Wait for the queue to drain
    deadline = time.time() + 30
    while time.time() < deadline:
        pending = store.client.llen(keys.ARCHIVE_PENDING)
        processing = store.client.llen(keys.ARCHIVE_PROCESSING)
        if pending == 0 and processing == 0:
            break
        time.sleep(0.5)

    second = measure_send(client, "second", 200)
    hot_size = realtime.hot_size()

    row = persistent.pool.fetchone(
        "SELECT AVG(TIMESTAMPDIFF(MICROSECOND, sent_at, archived_at)) / 1000 AS lag_ms "
        "FROM messages WHERE nickname = %s",
        (nickname,),
    )
    lag_ms = float(row["lag_ms"]) if row and row["lag_ms"] is not None else 0.0

    worker.stop()
    worker.join(timeout=5)
    drain_pending(store, persistent)
    cleanup_nickname(store, persistent, nickname)

    p95_first = percentile(first, 0.95)
    p95_second = percentile(second, 0.95)
    p50_second = percentile(second, 0.50)

    n2_passed = p95_first <= 100 and p95_second <= 100 and p95_second <= p95_first * 1.5
    n3_passed = lag_ms <= 3000

    print("第一批（200 条）P50=%.2f ms，P95=%.2f ms，最大=%.2f ms"
          % (percentile(first, 0.5), p95_first, max(first)))
    print("追加 1000 条后 P50=%.2f ms，P95=%.2f ms，最大=%.2f ms"
          % (p50_second, p95_second, max(second)))
    print("热窗口长度=%d（上限 200）" % hot_size)
    print("归档平均时延=%.2f ms" % lag_ms)
    print("N2 响应时间：%s；N3 落地时延：%s"
          % ("通过" if n2_passed else "未通过", "通过" if n3_passed else "未通过"))

    lines = [
        "| 指标 | 数值 | 判据 | 结果 |",
        "| --- | --- | --- | --- |",
        "| 空库附近发送 P95 | %.2f ms | ≤ 100 ms | %s |"
        % (p95_first, "通过" if p95_first <= 100 else "未通过"),
        "| 1000 条历史后发送 P95 | %.2f ms | ≤ 100 ms 且不明显增长 | %s |"
        % (p95_second, "通过" if n2_passed else "未通过"),
        "| 发送 P50（1000 条后） | %.2f ms | 参考值 | - |" % p50_second,
        "| 热窗口长度 | %d | ≤ 200 | %s |"
        % (hot_size, "通过" if hot_size <= 200 else "未通过"),
        "| 消息落库平均时延 | %.2f ms | ≤ 3000 ms | %s |"
        % (lag_ms, "通过" if n3_passed else "未通过"),
    ]
    append_report("响应时间与落地时延测试（N2/N3/N4）", lines)
    return 0 if (n2_passed and n3_passed) else 1


if __name__ == "__main__":
    sys.exit(main())