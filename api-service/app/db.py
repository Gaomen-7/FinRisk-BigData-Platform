"""Small psycopg3 connection pools (stdlib only, no external pool package).

Two physically separate pools:
  * mart_pool: user risk_ro, SELECT only, read-only session, 5s timeout.
  * gov_pool : metadata reader (grid governance tables only), read-only session.

Generated Text2SQL and all business metric queries are executed exclusively on
``mart_pool``.  The governance pool is never used to execute SQL produced by
Text2SQL or any user input.
"""
from __future__ import annotations

import logging
import queue
import threading
from contextlib import contextmanager
from typing import Any, Iterable

import psycopg
from psycopg import errors as pg_errors
from psycopg.rows import dict_row

from . import config

logger = logging.getLogger("finrisk.api.db")


class DatabaseUnavailable(RuntimeError):
    """Pool/connection failure (HTTP 503)."""


class DatabaseTimeout(RuntimeError):
    """Statement timeout / query canceled (HTTP 504)."""


class DatabasePolicyError(RuntimeError):
    """Insufficient privilege / read-only rejection (HTTP 403)."""


class SimplePool:
    def __init__(self, name: str, *, user: str, password: str, read_only: bool = True,
                 max_size: int = 4) -> None:
        self.name = name
        self._user = user
        self._password = password
        self._read_only = read_only
        self._max_size = max(1, int(max_size))
        self._queue: "queue.LifoQueue[psycopg.Connection]" = queue.LifoQueue(maxsize=self._max_size)
        self._lock = threading.Lock()
        self._created = 0
        self._closed = False

    @property
    def role(self) -> str:
        return self._user

    def _connect(self) -> psycopg.Connection:
        options = (
            f"-c statement_timeout={config.DB_STATEMENT_TIMEOUT_MS} "
            f"-c lock_timeout={config.DB_LOCK_TIMEOUT_MS} "
            f"-c idle_in_transaction_session_timeout={config.DB_IDLE_TX_TIMEOUT_MS}"
        )
        if self._read_only:
            options += " -c default_transaction_read_only=on"
        if self.name == "mart_pool":
            options += " -c search_path=risk_mart,pg_catalog"
        return psycopg.connect(
            host=config.DB_HOST,
            port=config.DB_PORT,
            dbname=config.DB_NAME,
            user=self._user,
            password=self._password,
            connect_timeout=config.DB_CONNECT_TIMEOUT_SECONDS,
            options=options,
            autocommit=True,
            application_name=f"fin-api:{self.name}",
        )

    def _acquire(self) -> psycopg.Connection:
        if self._closed:
            raise DatabaseUnavailable(f"{self.name} pool closed")
        try:
            conn = self._queue.get_nowait()
            if not conn.closed:
                return conn
        except queue.Empty:
            pass
        with self._lock:
            if self._created < self._max_size:
                self._created += 1
                try:
                    return self._connect()
                except Exception as exc:  # noqa: BLE001
                    self._created -= 1
                    raise DatabaseUnavailable(f"{self.name} connect failed: {type(exc).__name__}") from exc
        try:
            return self._queue.get(timeout=1.0)
        except queue.Empty as exc:
            raise DatabaseUnavailable(f"{self.name} exhausted") from exc

    def _release(self, conn: psycopg.Connection | None, discard: bool = False) -> None:
        if conn is None:
            return
        if discard or conn.closed:
            try:
                if not conn.closed:
                    conn.close()
            except Exception:  # noqa: BLE001
                pass
            with self._lock:
                self._created = max(0, self._created - 1)
            return
        try:
            self._queue.put_nowait(conn)
        except queue.Full:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
            with self._lock:
                self._created = max(0, self._created - 1)

    @contextmanager
    def connection(self):
        conn = self._acquire()
        discard = False
        try:
            yield conn
        except Exception:
            discard = True
            raise
        finally:
            self._release(conn, discard=discard)

    def query(self, sql: str, params: Iterable[Any] | None = None) -> list[dict[str, Any]]:
        try:
            with self.connection() as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(sql, tuple(params) if params is not None else None)
                    return list(cur.fetchall())
        except DatabaseUnavailable:
            raise
        except pg_errors.QueryCanceled as exc:
            raise DatabaseTimeout("postgres statement timeout") from exc
        except pg_errors.InsufficientPrivilege as exc:
            raise DatabasePolicyError("postgres insufficient privilege") from exc
        except pg_errors.ReadOnlySqlTransaction as exc:
            raise DatabasePolicyError("postgres read-only transaction") from exc
        except psycopg.OperationalError as exc:
            raise DatabaseUnavailable(f"postgres operational error: {type(exc).__name__}") from exc
        except psycopg.Error as exc:
            raise DatabaseUnavailable(f"postgres error: {type(exc).__name__}") from exc

    def execute_read(self, sql: str, params: Iterable[Any] | None = None,
                     max_rows: int = 500) -> tuple[list[dict[str, Any]], list[str]]:
        """Execute an already AST-validated SELECT on this pool; hard cap rows."""
        try:
            with self.connection() as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    cur.execute(sql, tuple(params) if params is not None else None)
                    columns = [d.name for d in (cur.description or [])]
                    rows = cur.fetchmany(max_rows + 1)
                    if len(rows) > max_rows:
                        rows = rows[:max_rows]
                    return rows, columns
        except DatabaseUnavailable:
            raise
        except pg_errors.QueryCanceled as exc:
            raise DatabaseTimeout("postgres statement timeout") from exc
        except pg_errors.InsufficientPrivilege as exc:
            raise DatabasePolicyError("postgres insufficient privilege") from exc
        except pg_errors.ReadOnlySqlTransaction as exc:
            raise DatabasePolicyError("postgres read-only transaction") from exc
        except psycopg.OperationalError as exc:
            raise DatabaseUnavailable(f"postgres operational error: {type(exc).__name__}") from exc
        except psycopg.Error as exc:
            # Injected syntax/policy errors from a malicious SQL should surface
            # as policy failures, never 500.
            raise DatabasePolicyError(f"postgres rejected statement: {type(exc).__name__}") from exc

    def ping(self) -> tuple[bool, str]:
        try:
            with self.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
            return True, "ok"
        except Exception as exc:  # noqa: BLE001
            return False, type(exc).__name__

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                conn = self._queue.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
        with self._lock:
            self._created = 0


mart_pool = SimplePool(
    "mart_pool",
    user=config.MART_USER,
    password=config.MART_PASSWORD,
    read_only=True,
    max_size=config.DB_POOL_MAX_SIZE,
)
gov_pool = SimplePool(
    "gov_pool",
    user=config.GOV_USER,
    password=config.GOV_PASSWORD,
    read_only=True,
    max_size=config.DB_POOL_MAX_SIZE,
)


def close_pools() -> None:
    mart_pool.close()
    gov_pool.close()