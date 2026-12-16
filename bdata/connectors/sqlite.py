"""Built-in SQLite connector — the reference implementation.

It is intentionally small: it shows exactly what a connector needs to
do, and serves as a template for every other connector (built-in or
proprietary).
"""
from __future__ import annotations

import sqlite3

from ..registry import register
from ..types import Column, QueryResult, TableSchema
from .base import Connector


@register
class SQLiteConnector(Connector):
    name = "sqlite"

    def __init__(self, path: str, **config):
        super().__init__(path=path, **config)
        self.path = path
        self._con: sqlite3.Connection | None = None

    def connect(self) -> None:
        self._con = sqlite3.connect(self.path)
        self._con.execute("SELECT 1")  # fail fast if unreadable

    def close(self) -> None:
        if self._con is not None:
            self._con.close()
            self._con = None

    def _require(self) -> sqlite3.Connection:
        if self._con is None:
            raise RuntimeError("Connector not connected; call connect() first")
        return self._con

    def list_tables(self) -> list[str]:
        cur = self._require().execute(
            "SELECT name FROM sqlite_master "
            "WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [r[0] for r in cur.fetchall()]

    def get_schema(self, table: str) -> TableSchema:
        con = self._require()
        cols = tuple(
            Column(name=row[1], type=row[2] or "TEXT", nullable=not row[3])
            for row in con.execute(f'PRAGMA table_info("{table}")').fetchall()
        )
        count = con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
        return TableSchema(name=table, columns=cols, row_count=count)

    def query(self, sql: str) -> QueryResult:
        cur = self._require().execute(sql)
        columns = tuple(d[0] for d in cur.description) if cur.description else ()
        rows = [tuple(r) for r in cur.fetchall()]
        return QueryResult(columns=columns, rows=rows)
