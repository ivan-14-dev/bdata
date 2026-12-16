"""BDATA core — open-source engine for connecting to, crossing and
manipulating data from many databases at once.

Public API:
    from bdata import FederationEngine, registry
    from bdata.types import QueryResult, TableSchema, Column
    from bdata.connectors.base import Connector
"""
from __future__ import annotations

from . import registry
from .federation import FederationEngine
from .types import Column, QueryResult, TableSchema

__version__ = "0.1.0"

__all__ = [
    "FederationEngine",
    "registry",
    "QueryResult",
    "TableSchema",
    "Column",
    "__version__",
]
