"""MySQL health probing and the Redis-backed degraded flag.

The flag is advisory state in Redis, not an in-process boolean, so every worker and view in
the deployment sees the same value. mark_degraded is called by any component that observes a
MySQL failure; HealthMonitor probes every few seconds and clears the flag as soon as a ping
succeeds. Views only read the flag to show a banner; correctness never depends on it.
"""
import logging
import threading

from src.services import keys

logger = logging.getLogger(__name__)


def mark_degraded(store, ttl=10):
    """Flag MySQL as degraded for ttl seconds.

    Best-effort: if Redis is also down the call is ignored, because there is nothing useful
    to publish and callers must not fail on bookkeeping.
    """
    try:
        store.client.set(keys.MYSQL_DOWN, "1", ex=ttl)
    except Exception:
        pass


def clear_degraded(store):
    """Remove the degraded flag; safe to call when it is absent."""
    try:
        store.client.delete(keys.MYSQL_DOWN)
    except Exception:
        pass


def is_degraded(store):
    """Return True while the degraded flag exists; Redis errors degrade to False.

    Treating an unreadable flag as healthy keeps the UI quiet rather than showing a possibly
    stale warning.
    """
    try:
        return bool(store.client.exists(keys.MYSQL_DOWN))
    except Exception:
        return False


class HealthMonitor(threading.Thread):
    """Daemon that pings MySQL and maintains the degraded flag.

    Each tick either clears the flag or re-arms it with a TTL that outlives one missed probe;
    exceptions never kill the thread.
    """

    def __init__(self, store, persistent, interval=3):
        super().__init__(name="mysql-health", daemon=True)
        self.store = store
        self.persistent = persistent
        self.interval = interval
        self._stop_event = threading.Event()

    def stop(self):
        """Signal the probe loop to exit."""
        self._stop_event.set()

    def run(self):
        """Probe MySQL forever; log and re-flag on failure, clear on success."""
        logger.info("MySQL 健康探测启动")
        while not self._stop_event.is_set():
            try:
                self.persistent.ping()
                clear_degraded(self.store)
            except Exception as exc:
                logger.warning("MySQL 不可用，进入降级：%s", exc)
                mark_degraded(self.store, ttl=max(10, self.interval * 3))
            self._stop_event.wait(self.interval)


class OnlineSweeper(threading.Thread):
    """Daemon that prunes presence entries idle longer than OFFLINE_TIMEOUT.

    It only edits the ONLINE set and ACTIVE hash, never session tokens, so users who return
    before their token TTL can continue without logging in again.
    """

    def __init__(self, realtime, interval=30):
        super().__init__(name="online-sweeper", daemon=True)
        self.realtime = realtime
        self.interval = interval
        self._stop_event = threading.Event()

    def stop(self):
        """Signal the sweep loop to exit."""
        self._stop_event.set()

    def run(self):
        """Call sweep_online on an interval; errors are logged, never fatal."""
        while not self._stop_event.is_set():
            try:
                self.realtime.sweep_online()
            except Exception:
                logger.warning("在线状态清理失败", exc_info=True)
            self._stop_event.wait(self.interval)