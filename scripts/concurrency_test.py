"""Concurrency checks for the four race-sensitive paths.

Covers: 10-thread login of one nickname (at most one winner), duplicate content within the
spam window, 10x10 concurrent sends with a bounded hot window, and logout-then-login for a
returning user. Each case builds its own throwaway nickname, asserts, cleans up, and the
results are printed as JSON plus appended to docs/test-report.md. Exit code 0 means all
cases passed.

Usage: python scripts/concurrency_test.py
"""
import json
import os
import sys
import threading
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.common import (append_report, bootstrap, cleanup_nickname,  # noqa: E402
                            drain_pending)
from src.services.errors import NicknameTaken, SpamLimited  # noqa: E402


def test_concurrent_login(realtime, persistent):
    """Fire 10 parallel logins and assert exactly one token and one account row."""
    nickname = "t_login_" + uuid.uuid4().hex[:8]
    barrier = threading.Barrier(10)
    results = []
    tokens = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        try:
            token = realtime.login(nickname)
            with lock:
                results.append("ok")
                tokens.append(token)
        except NicknameTaken:
            with lock:
                results.append("taken")
        except Exception as exc:  # Record the exception so the thread does not exit silently
            with lock:
                results.append("error:%s" % exc)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    row = persistent.pool.fetchone(
        "SELECT COUNT(*) AS c FROM accounts WHERE nickname = %s", (nickname,)
    )
    account_rows = int(row["c"]) if row else 0
    success = results.count("ok")
    passed = success == 1 and account_rows == 1

    for token in tokens:
        realtime.logout(nickname, token)
    cleanup_nickname(realtime.store, persistent, nickname)

    return {
        "case": "10 线程并发登录同一昵称",
        "success": success,
        "account_rows": account_rows,
        "passed": passed,
        "detail": "成功次数=%d，账号表行数=%d" % (success, account_rows),
    }


def test_spam_limit(realtime, persistent):
    """Assert the second identical send inside the spam window raises SpamLimited."""
    nickname = "t_spam_" + uuid.uuid4().hex[:8]
    content = "重复内容测试 " + uuid.uuid4().hex
    first_ok = True
    remaining = None
    rejected = False
    try:
        realtime.send_message(nickname, content)
        try:
            realtime.send_message(nickname, content)
        except SpamLimited as exc:
            rejected = True
            remaining = exc.remaining_seconds
    except Exception:
        first_ok = False

    passed = first_ok and rejected and remaining is not None and 1 <= remaining <= 120
    cleanup_nickname(realtime.store, persistent, nickname)

    return {
        "case": "120 秒内重复内容被拒",
        "passed": passed,
        "detail": "第二次被拒=%s，剩余秒数=%s" % (rejected, remaining),
    }


def test_concurrent_send(realtime, persistent, store):
    """Assert 100 concurrent sends raise no errors and the hot list stays <= 200."""
    nickname = "t_send_" + uuid.uuid4().hex[:8]
    errors = []
    lock = threading.Lock()

    def worker(index):
        for i in range(10):
            try:
                realtime.send_message(nickname, "%s-%d-%d" % (nickname, index, i))
            except Exception as exc:
                with lock:
                    errors.append(str(exc))

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    hot_size = realtime.hot_size()
    drain_pending(store, persistent)
    passed = not errors and hot_size <= 200
    cleanup_nickname(store, persistent, nickname)

    return {
        "case": "10 线程 × 10 条并发发送，热窗口不超过 200",
        "passed": passed,
        "detail": "错误数=%d，热窗口长度=%d" % (len(errors), hot_size),
    }


def test_returning_user(realtime, persistent, store):
    """Assert a user can log in again after logging out."""
    nickname = "t_back_" + uuid.uuid4().hex[:8]
    passed = False
    detail = ""
    try:
        token = realtime.login(nickname)
        realtime.logout(nickname, token)
        token2 = realtime.login(nickname)
        realtime.logout(nickname, token2)
        passed = True
        detail = "登出后可重新登录"
    except Exception as exc:
        detail = "失败：%s" % exc
    cleanup_nickname(store, persistent, nickname)
    return {"case": "老用户登出后重新登录", "passed": passed, "detail": detail}


def main():
    """Run all cases, print JSON, append the report and return a process exit code."""
    _app, realtime, persistent, store = bootstrap()
    results = [
        test_concurrent_login(realtime, persistent),
        test_spam_limit(realtime, persistent),
        test_concurrent_send(realtime, persistent, store),
        test_returning_user(realtime, persistent, store),
    ]

    all_passed = all(item["passed"] for item in results)
    print(json.dumps(results, ensure_ascii=False, indent=2))
    print("总体结果：%s" % ("通过" if all_passed else "未通过"))

    lines = ["| 用例 | 结果 | 说明 |", "| --- | --- | --- |"]
    for item in results:
        lines.append(
            "| %s | %s | %s |"
            % (item["case"], "通过" if item["passed"] else "未通过", item["detail"])
        )
    append_report("并发正确性测试（N1）", lines)
    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())