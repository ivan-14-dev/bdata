<div align="center">

# BDATA

### One Engine. Every Data Source.

**Connect, federate, query and manage data across heterogeneous databases
through a unified, high-performance engine.**

A **Rust** kernel for data federation — connectors, catalog and an
**Apache DataFusion** query engine — with **Python** layers for analysis
(typed DataFrames over **Apache Arrow**) and a Supabase-style dashboard.

![CI](https://github.com/ivan-14-dev/bdata/actions/workflows/ci.yml/badge.svg)
![License](https://img.shields.io/badge/license-AGPL--3.0--or--later-blue)
![Kernel](https://img.shields.io/badge/kernel-Rust-orange)
![Engine](https://img.shields.io/badge/engine-Apache%20DataFusion-6f42c1)
![Analysis](https://img.shields.io/badge/analysis-Python%20%7C%20Polars-3776AB)
![Connectors](https://img.shields.io/badge/connectors-9-3ecf8e)

</div>

---

## What is BDATA?

BDATA is a **unified data federation and query platform**. It registers
several independent data sources under aliases, discovers their schemas, and
lets you run **one SQL query that joins across all of them** — a SQLite table
with a PostgreSQL table with a CSV file with a Redis hash — then hands the
result to Python as typed Arrow, ready for Polars or pandas.

It is built to:

- **Unify** heterogeneous data sources behind one catalog.
- **Federate** SQL queries across those sources, pushing work down where it can.
- **Analyze and transform** the results as typed DataFrames.
- **Manage** connections, projects, views and writes from code or a dashboard.

The repository you are reading is the **open core** (AGPL-3.0). A commercial
edition (proprietary connectors, AI query layer) lives in a separate package.

## Capabilities

**Federation & query**
- One SQL query joins tables across any mix of sources (Apache DataFusion).
- Projection + filter **pushdown** (`=` `<` `>` `AND` `OR` `IN` `LIKE`
  `BETWEEN` `IS NULL` `NOT`) sent into sources that support it.
- Saved **views** — name and reuse a federated query.

**Integration**
- **9 connectors**: SQLite · PostgreSQL · CSV · Parquet · NDJSON · Excel ·
  Redis · MongoDB · Elasticsearch (see the [capability matrix](#connectors)).
- Automatic **schema discovery** — list a source and all its tables load.
- Central **type mapping**: int, float, text, bool, date, timestamp, binary,
  time, **decimal** (per-column scale) and **array** (Arrow `List`) → Arrow, in
  one file. PostgreSQL `numeric` maps to a native `Decimal128` (precise, no
  float drift); MongoDB array fields map to `List`; `uuid`/`json`/`jsonb` → text.

**Analysis & results**
- Typed Arrow hand-off → Polars / pandas (dates, timestamps, numerics kept).
- **Projects** — group several databases, connect them as one, save & reload.
- Cross-source **advanced search** — one term, every source, any type.

**Operate**
- **Guarded writes** — `UPDATE` / `DELETE` / `INSERT` / `ALTER` behind a
  read-only switch (off by default).
- **Dashboard** (Supabase-style): table editor, database health, SQL editor,
  charts, schema graph, projects, query observability.
- **CLI** REPL and a Python SDK.

## Architecture

BDATA is layered by responsibility. Items marked _(planned)_ are on the
[roadmap](ROADMAP.md), not in this release.

```
┌───────────────────────── Interfaces & Applications ─────────────────────────┐
│   Dashboard   ·   CLI   ·   Python SDK   ·   REST API                        │
└───────────────────────────────────┬──────────────────────────────────────────┘
┌───────────────────────── Application & Service Layer ───────────────────────┐
│   Projects · Configuration · Query management · API keys & roles · Query log │
│   (full RBAC, secret management, audit logs — planned)                       │
└───────────────────────────────────┬──────────────────────────────────────────┘
┌──────────────────────────── BDATA Federation Engine ────────────────────────┐
│   SQL parser · Query planner · Optimizer · Execution      (Apache DataFusion)│
└───────────────────────────────────┬──────────────────────────────────────────┘
┌──────────────────────────── Data Integration Layer ─────────────────────────┐
│   Connector registry · Schema discovery · Type mapping · Pushdown            │
└───────────────────────────────────┬──────────────────────────────────────────┘
┌──────────────────────────────── Data Sources ───────────────────────────────┐
│   Databases: PostgreSQL · SQLite · MongoDB · Redis                           │
│   Files:     CSV · JSON · Excel · Parquet                                    │
│   Search:    Elasticsearch                                                   │
└──────────────────────────────────────────────────────────────────────────────┘
```

The kernel crosses into Python through **PyO3** (`import bdata`); results
travel as **Arrow**, preserving column types.

## Quick start

Install progressively — the Rust kernel first, then the Python analysis layer:

```bash
# 1. Build dependency
pip install maturin

# 2. Build & install the Rust kernel as the `bdata` Python module
maturin develop -m crates/bdata-py/Cargo.toml

# 3. Install the Python analysis layer (typed DataFrames)
pip install -e "python/[polars]"
```

Run one query across two different sources:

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
       .sqlite("local", "shop.db")                 # tables auto-discovered
       .postgres("cloud", "host=db dbname=prod user=app")
       .csv("imports", "stock.csv"))
eng = p.connect()                       # every database connected & loaded
p.search("Douala")                      # advanced search across all sources
p.save("shop.bdata.json")               # persist the project structure
```

## Connectors

All connectors support **connection**, **schema discovery** and **read**.
They differ in write, pushdown and streaming — this matrix is the source of
truth, so no connector looks more capable than it is:

| Connector | Connection | Schema | Read | Write | Pushdown | Streaming | CI |
|---|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| SQLite | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| PostgreSQL | ✅ | ✅ | ✅ | ✅ | ✅ | — | ✅ |
| CSV / Parquet / JSON / Excel | ✅ | ✅ | ✅ | — | — | — | ✅ |
| Redis | ✅ | ✅ | ✅ | — | — | — | ✅ |
| MongoDB | ✅ | ✅ | ✅ | — | — | — | ✅ ² |
| Elasticsearch | ✅ | ✅ | ✅ | — | — | — | ✅ ² |

<sub>Pushdown here means predicate pushdown. MongoDB also pushes exact
**equality** predicates and the row **limit**; Elasticsearch pushes the
**limit** only (predicate pushdown is skipped there on purpose — a `term`
query on an analyzed text field could silently miss matches). All filters are
re-applied by DataFusion regardless, so results are always correct — pushdown
is only a data-transfer optimization. Where a connector lacks streaming, a
scan returns in one batch.</sub><br>
<sub>² MongoDB and Elasticsearch run in a dedicated CI integration job (Docker
services, seeded data); their Rust tests are skipped off-CI unless
`BDATA_MONGO_URI` / `BDATA_ES_URL` are set.</sub>

Methods: `add_sqlite(alias, path)`, `add_postgres(alias, conninfo)`,
`add_csv` / `add_parquet` / `add_json` / `add_excel` `(alias, path)`,
`add_redis(alias, url)`, `add_mongo(alias, uri, db)`,
`add_elastic(alias, base_url)`.

## Pipelines

Declarative transformation pipelines compile to a single SQL query (so the
engine runs them, joins across sources included) and can be run, turned into a
DataFrame, materialized as a view, or exported:

```python
from bdata_analysis import Pipeline

out = (Pipeline(eng, "rh_clients")
       .filter("ville = 'Douala'")
       .rename({"nom": "client"})
       .aggregate(["ville"], [{"expr": "COUNT(*)", "as": "n"}])
       .sort("n", "DESC"))
cols, rows = out.run()
out.to_view("clients_douala")          # or out.export("x.parquet")
```

Steps: `filter · select · rename · cast · compute · aggregate · sort · limit ·
join`. The API exposes `POST /api/pipeline/run` and `/api/pipeline/materialize`.

## Dashboard & CLI

```python
from bdata_analysis import serve_dashboard
httpd = serve_dashboard(eng, "web/dashboard.html", port=8000,
                        projects_dir="projects", token=None)
httpd.serve_forever()          # open http://127.0.0.1:8000
```

The dashboard covers a spreadsheet-style **table editor** (sort, column types,
row count, add / drop columns, edit / insert / delete, filters, pagination), a
**Database** section (connection health, inferred keys & relations), an **SQL
editor** (saved snippets, ⌘/Ctrl+Enter, execution time), cross-source
**search**, **charts**, **projects** and **observability** (query log +
timings).

| Overview | Schema graph |
|---|---|
| ![Overview](docs/images/home.png) | ![Schema graph](docs/images/schema.png) |
| **Database — health & relations** | **Observability** |
| ![Database](docs/images/database.png) | ![Observability](docs/images/observability.png) |

```bash
cargo run -p bdata-core --bin bdata     # interactive REPL
```

## API server

A deployable HTTP API in front of the engine, with **API-key authentication
and roles** (`read` < `write` < `admin`) and a **persisted, server-side query
log**. The engine is single-owner, so requests are served concurrently
(`ThreadingHTTPServer`) while all engine access is serialized through one
executor thread.

Security features: admins mint, list and revoke keys at runtime
(`/api/keys/*`); keys are stored **hashed** (the plaintext is shown once at
creation); every key has an **owner** and **projects are isolated per owner**;
keys carry a **resource scope** (a list of source aliases, or `*`) enforced on
reads, writes and queries (**per-resource RBAC**); an **audit log** records
mutating actions with secrets redacted; and connection fields accept **`env:VAR`
references** resolved from the environment, so secrets never travel in a request
body or reach the logs.

```python
from bdata_analysis.server import serve_api

def setup(eng):
    eng.add_sqlite("rh", "rh.db"); eng.load("rh", "clients")

httpd = serve_api(port=8900, setup=setup, keys={"secret-key": "admin"})
httpd.serve_forever()
```

```bash
curl -s -X POST http://127.0.0.1:8900/api/query \
     -H "X-API-Key: secret-key" -H "Content-Type: application/json" \
     -d '{"sql":"SELECT * FROM rh_clients LIMIT 5"}'
```

Endpoints: `GET /api/health · /api/catalog[?counts=1] · /api/catalog/snapshot · /api/catalog/snapshots · /api/lineage ·
/api/metrics · /api/audit · /api/keys · /api/projects`, `POST /api/query · /api/search · /api/stats · /api/pipeline/{run,materialize} ·
/api/catalog/snapshot · /api/sources/add · /api/sources/remove ·
/api/views/create · /api/rows/{insert,update,delete} · /api/columns/{add,drop}
· /api/projects/{save,load} · /api/keys/{create,revoke}`. Keys also load from `BDATA_API_KEYS`
(`key:role,…`); run with `python -m bdata_analysis.server --config engine.json`.

## Performance

BDATA pushes projection and filters into sources that support them, and
streams scans where implemented (SQLite reads in bounded chunks via
`StreamingTableExec`), so a source table is not necessarily pulled into memory
in full before filtering.

This is a scan-level guarantee, **not** a whole-query one: DataFusion may
materialise intermediate results for `JOIN`, `GROUP BY` and `ORDER BY`. Treat
the above as the engine's real behaviour, not a claim of zero materialisation.

Reproducible benchmarks live in [`benchmarks/`](benchmarks/) — run
`python benchmarks/bench.py --rows 200000`. Example (200k rows/table, 2-core
cloud workspace, debug build; numbers are machine-dependent):

| query | median ms |
|---|--:|
| full scan + count | 145 |
| filtered scan (pushdown) | 90 |
| aggregation (GROUP BY) | 83 |
| join (SQLite × SQLite) | 182 |
| cross-source join (SQLite × CSV) | 108 |

## Security

- The dashboard server is **read-only by default**; writes require an explicit
  switch.
- Set `token=` on `serve_dashboard` to require authentication. Prefer the
  **`X-BDATA-Token` header** over the `?token=…` query parameter — URLs can be
  recorded in browser history, proxy and server logs.
- For any non-local deployment, put the server behind **HTTPS** and a real
  secret store. RBAC, per-project isolation, secret management and audit logs
  are on the [roadmap](ROADMAP.md).

See [SECURITY.md](SECURITY.md) for how to report a vulnerability.

## Documentation

Product vision (the universal data platform BDATA aims to be, with each
capability marked shipped / partial / planned) in
[`docs/vision.md`](docs/vision.md), and the phased implementation plan in
[`docs/planning.md`](docs/planning.md). Full usage guide — every connector,
federation, pushdown, writes, views, config, CLI, dashboard, and how to extend
BDATA — in [`docs/guide.md`](docs/guide.md). Roadmap in [ROADMAP.md](ROADMAP.md);
changes in [CHANGELOG.md](CHANGELOG.md).

## Contributing

Issues and PRs welcome. A new connector = implement the `Connector` trait
(`name`, `list_tables`, `scan`); a new column type = one variant in
`rowset.rs`. See [CONTRIBUTING.md](CONTRIBUTING.md) and the
[contributor guide](docs/guide.md#étendre-bdata). All contributors sign the
[CLA](CLA.md).

## License

Open core under **AGPL-3.0-or-later** (see [LICENSE](LICENSE)). The commercial
edition (proprietary connectors, AI query layer) is distributed separately.
