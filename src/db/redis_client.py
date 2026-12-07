"""Redis 5.0 access layer: the pool is managed by redis-py; a global singleton is injected into each service."""
import logging

import redis

logger = logging.getLogger(__name__)


class RedisStore:
    def __init__(self, host, port, db, password=None, prefix="chat",
                 socket_timeout=2.0, max_connections=64):
        self.prefix = prefix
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
        return bool(self.client.ping())

    def close(self):
        try:
            self.client.close()
        except Exception:
            pass
        try:
            self.pool.disconnect()
        except Exception:
            pass