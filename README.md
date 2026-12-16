# BDATA core

**BDATA** connects to many databases at once and lets you **cross and
manipulate their data** through one SQL interface, a REPL, and (in the
commercial edition) natural-language queries and a visual explorer.

This repository is the **open-source core**, licensed under
**AGPL-3.0-or-later**. Advanced and enterprise features live in a
separate commercial package (`bdata-ee`) that plugs into the
extension points defined here.

## What the core does

- Connect to data sources through a single `Connector` interface
  (SQLite and PostgreSQL built in; files and more to come).
- **Federate**: register several independent sources and run one SQL
  query that joins across all of them (powered by DuckDB).
- Explore schemas and a unified catalog of every source.
- Drive it all from a REPL.

## Quick start

```bash
pip install -e .            # core only
pip install -e ".[postgres]"  # add the Postgres driver
python examples/demo.py     # cross two SQLite databases
bdata                       # start the REPL
```

## Architecture (open core)

```
            ┌──────────────────────────────────────────┐
            │              bdata (AGPL)            │
            │                                           │
  REPL ───▶ │  FederationEngine (DuckDB)                │
            │        │                                  │
            │        ▼                                  │
            │  registry  ──discovers──▶ Connector API   │
            │        │                        ▲         │
            │  built-ins: sqlite, postgres     │         │
            └──────────────────────────────────┼────────┘
                                                │ entry points
                     ┌──────────────────────────┴───────────┐
                     │   bdata-ee (proprietary)      │
                     │   oracle / snowflake connectors,      │
                     │   AI natural-language queries, ...    │
                     └───────────────────────────────────────┘
```

The core **never imports** proprietary code. Commercial connectors
register themselves through the `bdata.connectors` entry-point group and
appear automatically once installed. This keeps the open/commercial
boundary a clean technical line.

## Writing a connector

Subclass `Connector`, set a unique `name`, implement four methods:

```python
from bdata.connectors.base import Connector
from bdata.registry import register
from bdata.types import Column, QueryResult, TableSchema

@register  # built-ins only; plugins use an entry point instead
class MyConnector(Connector):
    name = "mysource"
    def connect(self): ...
    def close(self): ...
    def list_tables(self) -> list[str]: ...
    def get_schema(self, table) -> TableSchema: ...
    def query(self, sql) -> QueryResult: ...
```

## License

GNU Affero General Public License v3.0 or later. See `LICENSE`.
Contributions require signing the CLA so the project can keep offering a
commercial edition.
