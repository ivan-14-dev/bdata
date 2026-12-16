"""Built-in PostgreSQL connector.

``psycopg`` is imported lazily so the open core installs and runs even
when the Postgres driver is absent — you only need it when you actually
open a Postgres source.
"""
from __future__ import annotations

from ..registry import register
from ..types import Column, QueryResult, TableSchema
from .base import Connector


@register
class PostgresConnector(Connector):
    name = "postgres"

    def __init__(self, dsn: str, **config):
        super().__init__(dsn=dsn, **config)
        self.dsn = dsn
        self._con = None

    def connect(self) -> None:
        try:
            import psycopg  # type: ignore
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError(
                "The 'postgres' connector needs psycopg: pip install psycopg[binary]"
            ) from exc
        self._con = psycopg.connect(self.dsn)

    def close(self) -> None:
        if self._con is not None:
            self._con.close()
            self._con = None

    def _require(self):
        if self._con is None:
            raise RuntimeError("Connector not connected; call connect() first")
        return self._con

    def list_tables(self) -> list[str]:
        with self._require().cursor() as cur:
            cur.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' ORDER BY table_name"
            )
            return [r[0] for r in cur.fetchall()]

    def get_schema(self, table: str) -> TableSchema:
        with self._require().cursor() as cur:
            cur.execute(
                "SELECT column_name, data_type, is_nullable "
                "FROM information_schema.columns WHERE table_name = %s "
                "ORDER BY ordinal_position",
                (table,),
            )
            cols = tuple(
                Column(name=n, type=t, nullable=(nn == "YES"))
                for n, t, nn in cur.fetchall()
            )
        return TableSchema(name=table, columns=cols)

    def query(self, sql: str) -> QueryResult:
        with self._require().cursor() as cur:
            cur.execute(sql)
            columns = tuple(d[0] for d in cur.description) if cur.description else ()
            rows = [tuple(r) for r in cur.fetchall()]
        return QueryResult(columns=columns, rows=rows)
