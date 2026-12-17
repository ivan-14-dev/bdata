# BDATA

**BDATA** connects to many databases at once and lets you **cross and
manipulate their data** through one engine.

The performance-critical **kernel is written in Rust**; higher-level
**analysis and the AI layer are in Python** on top of it.

This repository is the **open-source core**, licensed under
**AGPL-3.0-or-later**. Proprietary connectors and the commercial AI
features live in a separate package (`bdata-ee`).

## Architecture

```
┌──────────────────────────── Python layers ────────────────────────────┐
│  analysis / manipulation (Polars, pandas)   ·   AI: NL → SQL (bdata-ee) │
└───────────────────────────────┬────────────────────────────────────────┘
                                 │  PyO3 (import bdata)  ·  Arrow, zero-copy
┌───────────────────────────────▼─────────── Rust kernel ────────────────┐
│  FederationEngine  (Apache DataFusion: planning, joins, SQL)            │
│         ▲                                                               │
│  Connector trait  ──▶  SQLite, PostgreSQL, CSV, Parquet, JSON, Excel,   │
│                        Redis, MongoDB, Elasticsearch (built-in)         │
│                        Oracle / Snowflake… (proprietary, bdata-ee)      │
└─────────────────────────────────────────────────────────────────────────┘
```

- **Rust** does connectors, the catalog, and cross-source federation on
  Apache DataFusion. Connectors emit source-agnostic `rowset::Value`s
  into a shared `TableBuilder`, so supporting a new column type is a
  one-file change (`rowset.rs`) — no connector rewrite.
- Results cross into Python as **Arrow** (zero-copy) for analysis.
- Proprietary connectors implement the same Rust `Connector` trait and
  are linked into the enterprise build — the open edition ships without
  them.

## Layout

```
crates/
  bdata-core/   Rust kernel: Connector trait, SQLite connector, DataFusion engine
  bdata-py/     PyO3 bindings — builds the `bdata` Python module
python/
  bdata_analysis/   Python analysis layer on top of the kernel
```

## Build & run

```bash
# Rust kernel: run the cross-database test
cargo test -p bdata-core

# Build and install the Python module (Rust under the hood)
pip install maturin
maturin develop -m crates/bdata-py/Cargo.toml
python crates/bdata-py/examples/demo.py
```

Example from Python:

```python
import bdata
from bdata_analysis import to_polars   # pip install -e "python/[polars]"

eng = bdata.Engine()
eng.add_sqlite("rh", "rh.db")
eng.add_sqlite("ventes", "ventes.db")
eng.load("rh", "clients")
eng.load("ventes", "commandes")

sql = ("SELECT c.nom, SUM(v.montant) AS total "
       "FROM rh_clients c JOIN ventes_commandes v ON c.id = v.client_id "
       "GROUP BY c.nom")

cols, rows = eng.sql(sql)      # simple: strings, for quick printing / the REPL
df = to_polars(eng, sql)       # typed: a Polars DataFrame via Arrow (nom: str, total: f64)
```

Results cross from Rust to Python as an **Arrow IPC stream**
(`Engine.sql_ipc`), so column types are preserved — `to_polars` /
`to_pandas` wrap them into typed DataFrames for analysis.

## Status

Working end-to-end: connectors for **SQLite, PostgreSQL, CSV, Parquet,
NDJSON, Excel (.xlsx) and Redis** (plus **MongoDB** and
**Elasticsearch** connectors that compile but aren't covered by CI —
no server in the test env), DataFusion federation (join across all of
them), the PyO3 bridge, the Arrow hand-off to Polars/pandas (typed
results), a **CLI REPL**, and **export** to CSV/Parquet/JSON/Excel.
Projection + filter **pushdown** into SQL sources via a custom
DataFusion `TableProvider`. **Guarded writes**
(UPDATE/DELETE, read-only by default), **saved views**, **config-driven
setup**, and the explorer **served live** off the engine's catalog.
Typed Postgres (date → Date, timestamp/timestamptz → Timestamp, numeric
→ Float64). Pushdown covers `=`/`<`/`>`, `AND`/`OR`, `IN`, `LIKE`,
`BETWEEN`, `IS NULL`, `NOT`. Next: streaming for large results.

Python API: `add_sqlite`, `add_postgres`, `add_csv`, `add_parquet`,
`add_json`, `add_excel`, then `load(alias, table)` and `sql(...)` /
`sql_ipc(...)`. Writes: `set_read_only(False)` then `execute(alias,
sql)`; `create_view(name, sql)` for saved views.
`bdata_analysis`: `export(engine, sql, path)`, `from_config(path)`,
`serve_explorer(engine, html_path, port)` (wires the explorer to the
live catalog). CLI: `cargo run -p bdata-core --bin bdata`.

Visual explorer: `web/explorer.html` is a standalone, interactive graph
of sources → tables → columns with the inferred cross-source relations.
Feed it a live catalog with `bdata_analysis.catalog(engine)` (uses
`information_schema`), paste the JSON into the explorer, or use its demo.

## Documentation

A full usage guide — every connector, federation, pushdown, writes,
views, config, CLI, the explorer, and how to extend BDATA — is in
[`docs/guide.md`](docs/guide.md).

## License

GNU Affero General Public License v3.0 or later. See `LICENSE`.
