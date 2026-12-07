"""MySQL 8.0 access layer: lightweight connection pool plus common query wrappers.

Only the persistent service layer accesses MySQL through this module; the view and
realtime layers never use it directly.
"""
import logging
import queue
import threading
from contextlib import contextmanager

import pymysql
from pymysql.cursors import DictCursor

logger = logging.getLogger(__name__)


class MySQLPool:
    """Simple thread-safe connection pool built on queue; broken connections are recreated automatically."""

    def __init__(self, host, port, user, password, database,
                 pool_size=5, auto_create_db=True):
        self._conn_kwargs = dict(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            charset="utf8mb4",
            cursorclass=DictCursor,
            autocommit=False,
            connect_timeout=3,
            read_timeout=5,
            write_timeout=5,
        )
        self._database = database
        self._pool = queue.Queue(maxsize=pool_size)
        self._pool_size = pool_size
        self._created = 0
        self._lock = threading.Lock()

        if auto_create_db:
            self._ensure_database()

    # ---------- Connection management ----------

    def _ensure_database(self):
        kwargs = dict(self._conn_kwargs)
        kwargs.pop("database")
        try:
            conn = pymysql.connect(**kwargs)
        except pymysql.MySQLError as exc:
            logger.warning("MySQL 连接失败，跳过自动建库：%s", exc)
            return
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE DATABASE IF NOT EXISTS `{}` "
                    "DEFAULT CHARACTER SET utf8mb4 "
                    "DEFAULT COLLATE utf8mb4_0900_ai_ci".format(self._database)
                )
            conn.commit()
            logger.info("已确认数据库 %s 存在", self._database)
        except pymysql.MySQLError as exc:
            logger.warning("自动建库失败：%s", exc)
        finally:
            conn.close()

    def _new_connection(self):
        return pymysql.connect(**self._conn_kwargs)

    def _acquire(self, timeout=5):
        try:
            conn = self._pool.get_nowait()
        except queue.Empty:
            with self._lock:
                if self._created < self._pool_size:
                    self._created += 1
                    try:
                        return self._new_connection()
                    except Exception:
                        self._created -= 1
                        raise
            conn = self._pool.get(timeout=timeout)
        return conn

    def _release(self, conn, broken=False):
        if broken:
            try:
                conn.close()
            except Exception:
                pass
            with self._lock:
                self._created -= 1
            return
        try:
            self._pool.put_nowait(conn)
        except queue.Full:
            conn.close()
            with self._lock:
                self._created -= 1

    @contextmanager
    def connection(self):
        """Lend a connection; on exception treat it as broken and do not return it to the pool."""
        conn = self._acquire()
        broken = False
        try:
            yield conn
        except (pymysql.OperationalError, pymysql.InterfaceError):
            broken = True
            raise
        finally:
            self._release(conn, broken=broken)

    # ---------- Query wrappers ----------

    def fetchone(self, sql, params=None):
        with self.connection() as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, params or ())
                    row = cur.fetchone()
                conn.commit()
                return row
            except Exception:
                conn.rollback()
                raise

    def fetchall(self, sql, params=None):
        with self.connection() as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, params or ())
                    rows = cur.fetchall()
                conn.commit()
                return rows
            except Exception:
                conn.rollback()
                raise

    def execute(self, sql, params=None):
        with self.connection() as conn:
            try:
                with conn.cursor() as cur:
                    affected = cur.execute(sql, params or ())
                conn.commit()
                return affected
            except Exception:
                conn.rollback()
                raise

    def executemany(self, sql, rows):
        if not rows:
            return 0
        with self.connection() as conn:
            try:
                with conn.cursor() as cur:
                    affected = cur.executemany(sql, rows)
                conn.commit()
                return affected
            except Exception:
                conn.rollback()
                raise

    def ping(self):
        with self.connection() as conn:
            conn.ping(reconnect=True)
            conn.commit()
        return True

    def close_all(self):
        while True:
            try:
                conn = self._pool.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except Exception:
                pass
        with self._lock:
            self._created = 0