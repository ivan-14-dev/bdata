<div align="center">

# BDATA

**Connect to every database at once. Cross and manipulate the data through one engine.**

A Rust kernel for data federation — connectors, catalog and a DataFusion
query engine — with Python layers for analysis and a Supabase-style dashboard.

![CI](https://github.com/ivan-14-dev/bdata/actions/workflows/ci.yml/badge.svg)
![License](https://img.shields.io/badge/license-AGPL--3.0--or--later-blue)
![Kernel](https://img.shields.io/badge/kernel-Rust-orange)
![Engine](https://img.shields.io/badge/engine-Apache%20DataFusion-6f42c1)
![Layer](https://img.shields.io/badge/analysis-Python%20%7C%20Polars-3776AB)
![Connectors](https://img.shields.io/badge/connectors-9-3ecf8e)

</div>

---

## Overview

BDATA registers several independent data sources under aliases, loads their
tables, and lets you run **one SQL query that joins across all of them**.
Results cross into Python as Arrow — typed, ready for Polars or pandas.

- **Rust kernel** — the `Connector` trait, the built-in connectors, and the
  cross-source federation engine on **Apache DataFusion**. Projection and
  filter **pushdown** send `WHERE` / column selection down into each source.
- **Python layers** — analysis and manipulation (typed DataFrames over
  Arrow), a config loader, a CLI, and a dashboard server.
- **Open core** — this repository is **AGPL-3.0**; the commercial edition
  (proprietary connectors, AI query layer) lives in a separate package.

## Features

| | |
|---|---|
| 🔌 **9 connectors** | SQLite · PostgreSQL · CSV · Parquet · NDJSON · Excel · Redis · MongoDB¹ · Elasticsearch¹ |
| 🔗 **Federation** | Join tables across any mix of sources in one SQL query |
| ⚡ **Pushdown** | Projection + `=` `<` `>` `AND` `OR` `IN` `LIKE` `BETWEEN` `IS NULL` `NOT` pushed into the source |
| 📡 **Streaming** | Results flow batch-by-batch through the plan (`StreamingTableExec`); SQLite reads in bounded chunks — large tables never fully materialise |
| 🧮 **Typed results** | Arrow hand-off → Polars / pandas; dates, timestamps, numerics preserved |
| ✍️ **Guarded writes** | `UPDATE`/`DELETE` behind a read-only switch (off by default) |
| 👁️ **Saved views** | Name and reuse federated queries |
| 🖥️ **CLI + dashboard** | A REPL, and a Supabase-style web dashboard (SQL editor, table browser, schema graph) |
| 🧩 **Extensible** | New connector = implement one trait; new column type = one file |

<sub>¹ MongoDB and Elasticsearch connectors compile and integrate, but aren't covered by CI (no server in the test environment).</sub>

## Architecture

```
┌──────────────────────────── Python layers ────────────────────────────┐
│  analysis (Polars/pandas)   ·   dashboard & explorer   ·   config / CLI │
└───────────────────────────────┬────────────────────────────────────────┘
                                 │  PyO3 (import bdata)  ·  Arrow, typed
┌───────────────────────────────▼─────────── Rust kernel ────────────────┐
│  FederationEngine  (Apache DataFusion: planning, joins, SQL)            │
│        ▲  pushdown (projection + filters) via a custom TableProvider    │
│  Connector trait  ──▶  SQLite, PostgreSQL, CSV, Parquet, JSON, Excel,   │
│                        Redis, MongoDB, Elasticsearch                    │
│  rowset::TableBuilder  ──  one place maps every column type → Arrow     │
└─────────────────────────────────────────────────────────────────────────┘
```

## Quick start

```bash
# Build the Rust kernel into the `bdata` Python module
pip install maturin
maturin develop -m crates/bdata-py/Cargo.toml

# Analysis layer (typed DataFrames)
pip install -e "python/[polars]"
```

```python
import bdata
from bdata_analysis import to_polars

eng = bdata.Engine()
eng.add_sqlite("rh", "rh.db")
eng.add_csv("ventes", "ventes.csv")
eng.load("rh", "clients")
eng.load("ventes", "ventes")

df = to_polars(eng,
    "SELECT c.nom, SUM(v.montant) AS total "
    "FROM rh_clients c JOIN ventes_ventes v ON c.id = v.client_id "
    "GROUP BY c.nom")          # a typed Polars DataFrame
```

Or group several databases into a **project** and query them as one:

```python
from bdata_analysis import Project

p = (Project("shop")
       .sqlite("local", "shop.db", tables=["clients"])
       .postgres("cloud", "host=db dbname=prod user=app", tables=["orders"])
       .csv("imports", "stock.csv"))
eng = p.connect()                       # every database connected & loaded
p.search("Douala")                      # advanced search across all sources
p.save("shop.bdata.json")               # persist the project structure
```

## Connectors

| Method | Source |
|---|---|
| `add_sqlite(alias, path)` | SQLite |
| `add_postgres(alias, conninfo)` | PostgreSQL |
| `add_csv` / `add_parquet` / `add_json` / `add_excel` `(alias, path)` | Files |
| `add_redis(alias, url)` | Redis (HASH keys) |
| `add_mongo(alias, uri, db)` | MongoDB |
| `add_elastic(alias, base_url)` | Elasticsearch |

Column types are normalized to Arrow in one place: int, float, text, bool,
date, timestamp, **binary** (BLOB / `bytea`) and **time**. PostgreSQL `uuid`
and `json`/`jsonb` surface as text; unknown types fall back to text.

## Dashboard & CLI

```python
# Supabase-style web dashboard, wired to the live engine
from bdata_analysis import serve_dashboard
httpd = serve_dashboard(eng, "web/dashboard.html", port=8000,
                        projects_dir="projects", token=None)
httpd.serve_forever()          # open http://127.0.0.1:8000
```

The dashboard covers a spreadsheet-style **table editor** (sort, column types,
row count, add / drop columns, edit / insert / delete, filters, pagination), a
**Database** section (connection health, inferred keys & relations), an **SQL
editor** (saved snippets, ⌘/Ctrl+Enter, execution time), cross-source
**search**, **charts**, **projects** (save a set of databases and switch
between them) and **observability** (query log + timings). Pass a `token` to
require `?token=…` (or an `X-BDATA-Token` header).

```bash
cargo run -p bdata-core --bin bdata     # interactive REPL
```

## Documentation

Full usage guide — every connector, federation, pushdown, writes, views,
config, CLI, dashboard, and how to extend BDATA — in
[`docs/guide.md`](docs/guide.md).

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md). Adding a connector means implementing
the `Connector` trait; adding a column type is a one-file change in
`rowset.rs`. Contributions are covered by the [CLA](CLA.md).

## License

GNU Affero General Public License v3.0 or later — see [`LICENSE`](LICENSE).
