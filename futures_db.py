"""Подключение к PostgreSQL portal через DATABASE_URL."""

from __future__ import annotations

import os
import select
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from typing import Dict, List, Optional, Sequence, Union

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor
from psycopg2.extensions import parse_dsn
from psycopg2.pool import ThreadedConnectionPool

from portal_auth import load_env_file

# Псевдонимы типов вычисляются при импорте, поэтому здесь typing.List ради Python 3.8.
SqlParam = Union[str, int, float, bool, bytes, List[str], datetime, Decimal, None]
SqlParams = Sequence[SqlParam]

POOL_SIZE = 5
IDLE_CHECK_SECONDS = 60.0
_pool_lock = threading.Lock()
_pool_slots = threading.BoundedSemaphore(POOL_SIZE)
_pool: Optional[ConnectionPool] = None
_released_at: Dict[int, float] = {}


class DatabaseError(RuntimeError):
    """Ошибка PostgreSQL или отсутствует DATABASE_URL."""


def database_url() -> str:
    load_env_file()
    url = os.environ.get("DATABASE_URL", "").strip()
    if url == "":
        raise DatabaseError("Нужен DATABASE_URL PostgreSQL portal.")
    try:
        parse_dsn(url)
    except Exception as error:
        raise DatabaseError(f"Некорректный DATABASE_URL: {error}") from error
    return url


class ConnectionPool(ThreadedConnectionPool):
    """Пул, который открывает подключения по мере надобности и хранит их."""

    def __init__(self, size: int, dsn: str) -> None:
        super().__init__(0, size, dsn)
        # ThreadedConnectionPool хранит не больше minconn свободных подключений.
        self.minconn = size


def connection_pool() -> ConnectionPool:
    global _pool
    with _pool_lock:
        if _pool is None:
            _pool = ConnectionPool(POOL_SIZE, database_url())
        return _pool


def release_connection(pool: ConnectionPool, connection: PgConnection, broken: bool) -> None:
    with _pool_lock:
        if broken or connection.closed:
            _released_at.pop(id(connection), None)
        else:
            _released_at[id(connection)] = time.monotonic()
    try:
        pool.putconn(connection, close=broken)
    except psycopg2.Error:
        connection.close()


def connection_alive(connection: PgConnection) -> bool:
    with _pool_lock:
        released_at = _released_at.get(id(connection))
    if connection.closed:
        return False
    if released_at is None:
        return True
    try:
        # У свободного подключения читаемый сокет обычно значит, что сервер его закрыл.
        readable, _writable, _failed = select.select([connection.fileno()], [], [], 0)
        if not readable and time.monotonic() - released_at < IDLE_CHECK_SECONDS:
            return True
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
        connection.rollback()
    except (psycopg2.Error, OSError, ValueError):
        return False
    return True


def acquire_connection(pool: ConnectionPool) -> PgConnection:
    try:
        for _attempt in range(POOL_SIZE + 1):
            connection = pool.getconn()
            if connection_alive(connection):
                return connection
            release_connection(pool, connection, True)
    except psycopg2.Error as error:
        raise DatabaseError(f"Не удалось подключиться к PostgreSQL: {error}") from error
    raise DatabaseError("Не удалось подключиться к PostgreSQL.")


@contextmanager
def db_cursor() -> Iterator[PgCursor]:
    pool = connection_pool()
    with _pool_slots:
        connection = acquire_connection(pool)
        broken = False
        try:
            cursor = connection.cursor()
            try:
                yield cursor
                connection.commit()
            except BaseException:
                try:
                    connection.rollback()
                except psycopg2.Error:
                    broken = True
                raise
            finally:
                cursor.close()
        finally:
            release_connection(pool, connection, broken)


def execute(sql: str, params: SqlParams = ()) -> None:
    with db_cursor() as cursor:
        try:
            if params:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)
        except psycopg2.Error as error:
            raise DatabaseError(f"Ошибка PostgreSQL: {error}") from error


def fetch_all(sql: str, params: SqlParams = ()) -> list[tuple[object, ...]]:
    with db_cursor() as cursor:
        try:
            if params:
                cursor.execute(sql, params)
            else:
                cursor.execute(sql)
            rows = cursor.fetchall()
        except psycopg2.Error as error:
            raise DatabaseError(f"Ошибка PostgreSQL: {error}") from error
    result: list[tuple[object, ...]] = []
    for row in rows:
        result.append(tuple(row))
    return result


def fetch_one(sql: str, params: SqlParams = ()) -> tuple[object, ...] | None:
    rows = fetch_all(sql, params)
    if not rows:
        return None
    return rows[0]
