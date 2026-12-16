"""The connector extension point — the heart of BDATA's open core.

Every data source, whether shipped in the open core (SQLite, Postgres,
files...) or in a proprietary package (Oracle, Snowflake, SAP...),
implements this single interface. The core never imports proprietary
connectors directly: it discovers them at runtime through the
``bdata.connectors`` entry-point group (see ``bdata.registry``).

This is what keeps the open/commercial boundary clean and technical
rather than a fuzzy grey zone.
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from ..types import QueryResult, TableSchema


class Connector(ABC):
    """Abstract base every BDATA data source must implement.

    Subclasses MUST set a unique class-level ``name`` and implement the
    abstract methods below. ``fetch_rows`` has a default implementation
    built on ``query`` so most connectors only need the four core
    methods.
    """

    #: Short, unique identifier for the source type, e.g. "sqlite".
    name: str = ""

    def __init__(self, **config):
        #: Free-form connection config (dsn, host, path, credentials ref...)
        self.config = config

    # --- lifecycle -----------------------------------------------------
    @abstractmethod
    def connect(self) -> None:
        """Open the connection. Must raise on failure."""

    @abstractmethod
    def close(self) -> None:
        """Release the connection and any resources."""

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *exc):
        self.close()

    # --- introspection -------------------------------------------------
    @abstractmethod
    def list_tables(self) -> list[str]:
        """Return the names of queryable tables/collections."""

    @abstractmethod
    def get_schema(self, table: str) -> TableSchema:
        """Return the schema (columns + types) of one table."""

    # --- data access ---------------------------------------------------
    @abstractmethod
    def query(self, sql: str) -> QueryResult:
        """Run a read query against the source and return a QueryResult.

        Connectors over non-SQL sources translate this dialect as best
        they can, or expose their own query language documented per
        connector.
        """

    def fetch_rows(self, table: str) -> QueryResult:
        """Pull every row of a table. Used by the federation engine to
        materialise sources that cannot be joined natively.

        Default goes through ``query``; override it with a pushdown-aware
        or streaming implementation for large sources.
        """
        return self.query(f'SELECT * FROM "{table}"')
