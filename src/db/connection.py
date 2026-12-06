"""
Database connection pooling and transaction context management.
"""

import os
import sqlite3
from contextlib import contextmanager
from typing import Generator, Optional, Any
import psycopg
from psycopg.rows import dict_row

DEFAULT_DB_URL = os.getenv("DATABASE_URL", "sqlite:///ledgersync_local.db")


def get_db_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DB_URL)


def is_sqlite(conn: Any) -> bool:
    """Helper to detect if connection wrapper or raw conn is SQLite."""
    return type(conn).__name__.startswith("SQLite") or type(conn).__module__.startswith("sqlite3") or "sqlite" in type(conn).__module__.lower()


class DictCursorWrapper:
    """Wrapper around sqlite3 cursor to produce dict-like rows matching psycopg dict_row."""
    def __init__(self, cursor):
        self.cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            self.cursor.close()
        except Exception:
            pass

    def execute(self, query: str, params=()):
        # Convert Postgres %s placeholders to SQLite ? placeholders if needed
        # Convert Postgres timestamp/uuid type casts if present
        query_sql = query.replace("%s::uuid[]", "%s").replace("%s::uuid", "%s")
        if "?" not in query_sql and "%s" in query_sql:
            query_sql = query_sql.replace("%s", "?")
        return self.cursor.execute(query_sql, params or ())

    def fetchone(self):
        row = self.cursor.fetchone()
        if row is None:
            return None
        return dict(row)

    def fetchall(self):
        rows = self.cursor.fetchall()
        return [dict(r) for r in rows]

    def __getattr__(self, name):
        return getattr(self.cursor, name)


class SQLiteConnWrapper:
    """Wrapper around sqlite3 connection to support transaction() and cursor context managers."""
    def __init__(self, conn, database: str = ""):
        self.conn = conn
        self.database = database
        self.conn.row_factory = sqlite3.Row

    def cursor(self):
        return DictCursorWrapper(self.conn.cursor())

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def close(self):
        self.conn.close()

    def transaction(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            self.conn.rollback()
        else:
            self.conn.commit()


@contextmanager
def get_db_connection() -> Generator[Any, None, None]:
    """
    Context manager yielding a DB connection.
    Connects to PostgreSQL if DATABASE_URL scheme is postgresql.
    Surfaces connection failures explicitly without silent fallback.
    SQLite is used only if DATABASE_URL starts with sqlite://.
    """
    db_url = get_db_url()
    if db_url.startswith("postgresql"):
        conn = psycopg.connect(db_url, row_factory=dict_row)
        try:
            yield conn
        finally:
            try:
                conn.close()
            except Exception:
                pass
        return
    elif db_url.startswith("sqlite"):
        db_file = db_url.replace("sqlite:///", "").strip() or "ledgersync_local.db"
        conn = sqlite3.connect(db_file)
        wrapped = SQLiteConnWrapper(conn, database=db_file)
        try:
            yield wrapped
        finally:
            wrapped.close()
        return
    else:
        raise ValueError(f"Unsupported DATABASE_URL scheme: {db_url}. Expected postgresql:// or sqlite:///")



@contextmanager
def transaction(conn: Optional[Any] = None) -> Generator[Any, None, None]:
    """
    Context manager managing a database transaction.
    Commits on successful completion, rolls back on exception.
    """
    if conn is not None:
        if hasattr(conn, "transaction"):
            with conn.transaction():
                yield conn
        else:
            with conn:
                yield conn
    else:
        with get_db_connection() as new_conn:
            if hasattr(new_conn, "transaction"):
                try:
                    with new_conn.transaction():
                        yield new_conn
                except Exception:
                    raise
            else:
                try:
                    with new_conn:
                        yield new_conn
                except Exception:
                    raise
