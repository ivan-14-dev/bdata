# BDATA Roadmap

This is a public, best-effort plan — not a commitment. Items marked
_shipped_ are in the current open core; the rest are proposals, ordered
roughly by priority.

## Shipped (open core)

- Rust federation kernel on Apache DataFusion (planning, joins, SQL).
- 9 connectors (SQLite, PostgreSQL, CSV, Parquet, NDJSON, Excel, Redis,
  MongoDB, Elasticsearch) with schema discovery and type mapping.
- Projection + filter pushdown; streaming scans (SQLite).
- Typed Arrow → Polars / pandas hand-off.
- Guarded writes (`UPDATE` / `DELETE` / `INSERT` / `ALTER`).
- Saved views; cross-source advanced search.
- Projects (library + dashboard): group several databases, save & switch.
- Supabase-style dashboard: table editor (sort, types, add/drop columns),
  database health, SQL editor (snippets, shortcuts), charts, schema graph,
  observability (query log + timings).
- CLI REPL; config loader; token auth on the dashboard server.
- **REST API server** with API-key authentication and roles
  (`read`/`write`/`admin`), concurrent request handling over a single-owner
  engine, and a persisted server-side query log + metrics.
- CI: Rust + Python tests, gated MongoDB/Elasticsearch integration job,
  multi-platform wheel release workflow.

## High priority

- **Unified Data Catalog** — in progress: `catalog()` gives sources, tables,
  columns, types, inferred relations and optional row counts, and the API can
  persist a snapshot (`/api/catalog/snapshot`), keep **historical snapshots**
  (`/api/catalog/snapshots`, fetch by `ts`), per-column statistics via
  `column_stats()` / `/api/stats`, and **view lineage** (`/api/lineage` — which
  base tables each created view references). Still to come: column-level
  lineage and richer statistics.
- **Advanced security** — shipped: API-key roles, an audit log, runtime key
  management (hashed keys, create/list/revoke), per-owner project isolation,
  `env:VAR` secret references, and **per-resource RBAC** (keys scoped to a set
  of source aliases, enforced on reads/writes/queries). Still to come: full
  user accounts with multiple keys, and an external secret-manager integration.
- **Query observability** — latency, memory, error rates and per-source
  statistics, beyond the current query log.
- **Reproducible benchmarks** — a `benchmarks/` suite with documented
  guarantees for scans, joins, aggregation and ordering.
- **Write & pushdown coverage** — MongoDB pushes exact equality predicates and
  the limit; Elasticsearch pushes the limit (predicate pushdown deliberately
  skipped there — analyzed-text `term` matching risks missing rows). Still to
  come: richer predicate translation (ranges/IN) for MongoDB, a safe
  mapping-aware ES translator, and write support beyond SQLite/PostgreSQL.

## Advanced / exploratory

- **Data transformation pipelines** — shipped: declarative `Pipeline` (filter,
  select, rename, cast, compute, aggregate, sort, limit, join) that compiles to
  SQL and runs / materializes / exports (`/api/pipeline/*`). Still to come:
  scheduled runs and incremental synchronization between sources.
- **AI query assistant** — natural language → SQL with an explained execution
  plan (commercial edition).
- **Plugin connector SDK** — let third parties build and register their own
  connectors.
- **Richer types** — shipped: native **Decimal** (Arrow `Decimal128` with a
  **per-column scale**; PostgreSQL `numeric` maps to it losslessly) and native
  **arrays** (Arrow `List`; MongoDB array fields map to it); UUID/JSON/JSONB
  surface as text. Still to come: configurable Decimal *precision*, typed
  (non-text) list elements, and PostgreSQL array mapping.

## Product shape

Three strategic tracks guide the above:

- **BDATA Core** — Rust engine, DataFusion, connectors, federation, Arrow.
- **BDATA SDK & Tools** — Python SDK, CLI, API, configuration, automation.
- **BDATA Studio** — dashboard, connection management, catalog, visualization,
  security and observability.
