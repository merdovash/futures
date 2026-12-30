"""Подключение к PostgreSQL portal через DATABASE_URL."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from typing import List, Sequence, Union

import psycopg2
from psycopg2.extensions import connection as PgConnection
from psycopg2.extensions import cursor as PgCursor
from psycopg2.extensions import parse_dsn

from portal_auth import load_env_file

# Псевдонимы типов вычисляются при импорте, поэтому здесь typing.List ради Python 3.8.
SqlParam = Union[str, int, float, bool, bytes, List[str], datetime, Decimal, None]
SqlParams = Sequence[SqlParam]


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


def connect() -> PgConnection:
    try:
        return psycopg2.connect(database_url())
    except psycopg2.Error as error:
        raise DatabaseError(f"Не удалось подключиться к PostgreSQL: {error}") from error


@contextmanager
def db_cursor() -> Iterator[PgCursor]:
    connection = connect()
    cursor = connection.cursor()
    try:
        yield cursor
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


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
