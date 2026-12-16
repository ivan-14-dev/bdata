"""Shared data structures used across BDATA.

These types form part of the stable public contract of the open core:
proprietary extensions depend on them, so they change rarely and only
in backward-compatible ways.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Column:
    """A single column in a table/collection schema."""

    name: str
    type: str          # source-native type name, e.g. "INTEGER", "text"
    nullable: bool = True


@dataclass(frozen=True)
class TableSchema:
    """The shape of one table/collection exposed by a connector."""

    name: str
    columns: tuple[Column, ...]
    row_count: int | None = None


@dataclass
class QueryResult:
    """A uniform result set returned by every connector and by the
    federation engine, regardless of the underlying source."""

    columns: tuple[str, ...]
    rows: list[tuple[Any, ...]]

    def __iter__(self):
        return iter(self.rows)

    def __len__(self) -> int:
        return len(self.rows)
