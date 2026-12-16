"""Cross-source federation engine — BDATA's signature capability.

Several independent sources are exposed to a single in-memory DuckDB
instance as views, so you can JOIN a Postgres table with an SQLite
table and a CSV file in one SQL query.

Sources DuckDB can attach natively (Postgres, SQLite, Parquet/CSV)
should be attached for pushdown and zero materialisation. Everything
else is materialised through the generic ``Connector.fetch_rows`` path
implemented here, which keeps the engine dependency-light and works for
any connector, including proprietary ones.
"""
from __future__ import annotations

import duckdb

from ..connectors.base import Connector
from ..types import QueryResult

# Minimal mapping from source-native type names to DuckDB types.
_TYPE_MAP = {
    "int": "BIGINT", "integer": "BIGINT", "bigint": "BIGINT", "smallint": "BIGINT",
    "real": "DOUBLE", "float": "DOUBLE", "double": "DOUBLE", "numeric": "DOUBLE",
    "decimal": "DOUBLE",
    "bool": "BOOLEAN", "boolean": "BOOLEAN",
}


def _duck_type(native: str) -> str:
    return _TYPE_MAP.get((native or "").strip().lower(), "VARCHAR")


class FederationEngine:
    """Register sources, then query across all of them with one SQL."""

    def __init__(self):
        self._con = duckdb.connect(":memory:")
        self._sources: dict[str, Connector] = {}

    # --- sources -------------------------------------------------------
    def add_source(self, alias: str, connector: Connector) -> None:
        """Attach a connector under an alias (e.g. 'rh', 'ventes')."""
        connector.connect()
        self._sources[alias] = connector

    def sources(self) -> dict[str, list[str]]:
        """Catalog: {alias: [tables...]} across every registered source."""
        return {a: c.list_tables() for a, c in self._sources.items()}

    # --- materialisation ----------------------------------------------
    def load(self, alias: str, table: str, view: str | None = None) -> str:
        """Pull one source table into DuckDB as a queryable view.

        Returns the view name to use in federated SQL. Default view name
        is ``{alias}_{table}``.
        """
        conn = self._sources[alias]
        view = view or f"{alias}_{table}"
        schema = conn.get_schema(table)
        result = conn.fetch_rows(table)

        cols_ddl = ", ".join(
            f'"{col.name}" {_duck_type(col.type)}' for col in schema.columns
        )
        self._con.execute(f'CREATE OR REPLACE TABLE "{view}" ({cols_ddl})')
        if result.rows:
            placeholders = ", ".join(["?"] * len(result.columns))
            self._con.executemany(
                f'INSERT INTO "{view}" VALUES ({placeholders})', result.rows
            )
        return view

    # --- querying ------------------------------------------------------
    def sql(self, query: str) -> QueryResult:
        """Run federated SQL over everything loaded so far."""
        rel = self._con.sql(query)
        columns = tuple(rel.columns)
        rows = [tuple(r) for r in rel.fetchall()]
        return QueryResult(columns=columns, rows=rows)

    def close(self) -> None:
        for conn in self._sources.values():
            conn.close()
        self._con.close()
