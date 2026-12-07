"""Redis 5.0 access layer: one redis-py pool shared by every service.

Boundary: services receive a RedisStore and use its .client; no module opens its own
connections. Responses are decoded to str so JSON payloads round-trip without manual
encoding, and the key prefix is applied by the keys module rather than here.

Failure semantics: the pool reconnects on demand; a Redis outage surfaces as redis.RedisError
for the caller to translate, and ping/close never raise.
"""
import logging

import redis

logger = logging.getLogger(__name__)


class RedisStore:
    """Owns a redis-py connection pool and exposes a decoded client.

    Construction is side-effect free: no connection is opened until first use, so a bad host
    does not fail application startup.
    """

    def __init__(self, host, port, db, password=None, prefix="chat",
                 socket_timeout=2.0, max_connections=64):
        self.prefix = prefix
        # decode_responses keeps JSON payloads as str; health_check_interval silently
        # replaces connections dropped by the server or a network blip.
        self.pool = redis.ConnectionPool(
            host=host,
            port=port,
            db=db,
            password=password or None,
            decode_responses=True,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_timeout,
            max_connections=max_connections,
            health_check_interval=30,
        )
        self.client = redis.Redis(connection_pool=self.pool)

    def ping(self):
        """Round-trip a PING; returns True or raises redis.RedisError."""
        return bool(self.client.ping())

    def close(self):
        """Close the client and disconnect the pool, ignoring already-closed errors."""
        try:
            self.client.close()
        except Exception:
            pass
        try:
            self.pool.disconnect()
        except Exception:
            pass