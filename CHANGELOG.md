# Changelog

All notable changes to this project are documented here. The format is based
on [Keep a Changelog](https://keepachangelog.com/), and the project aims to
follow [Semantic Versioning](https://semver.org/) once it reaches 1.0.

## [Unreleased]

## [0.1.0] - 2026-12-19

First tagged release.

### Added
- Rust federation kernel on Apache DataFusion: planning, cross-source joins,
  SQL, projection + filter pushdown, streaming scans (SQLite).
- 9 connectors — SQLite, PostgreSQL, CSV, Parquet, NDJSON, Excel, Redis,
  MongoDB, Elasticsearch — with schema discovery and central type mapping.
- Column types mapped to Arrow in one place: int, float, text, bool, date,
  timestamp, binary, time. PostgreSQL maps `uuid`/`json`/`jsonb` → text,
  `bytea` → binary, `time` → time.
- Typed Arrow → Polars / pandas hand-off; CLI REPL; config loader.
- REST API server (`bdata_analysis.server`): API-key authentication with roles
  (read/write/admin), concurrent requests over a single-owner engine executor,
  and a persisted server-side query log exposed at `/api/metrics`.
- Catalog enrichment: `catalog(engine, with_counts=True)` adds per-table row
  counts; the API serves `/api/catalog?counts=1` and persists a browsable
  snapshot via `GET`/`POST /api/catalog/snapshot`.
- Audit log: every mutating API action is recorded (role, action, redacted
  detail — no connection strings or paths) and readable via admin-only
  `GET /api/audit`.
- Limit pushdown for MongoDB (`.limit(n)`) and Elasticsearch (`size`), plus
  exact **equality predicate pushdown** for MongoDB, all covered by the gated
  NoSQL integration tests. Elasticsearch predicate pushdown is deliberately
  skipped (analyzed-text `term` matching could miss rows); DataFusion re-applies
  all filters so results stay correct.
- Per-column statistics: `column_stats(engine, view)` (row total, nulls,
  distinct, in one scan) and the API endpoint `POST /api/stats`.
- Transformation **pipelines**: a declarative `Pipeline` (filter, select,
  rename, cast, compute, aggregate, sort, limit, join) that compiles to one SQL
  query and can run, materialize a view, or export; API `POST /api/pipeline/run`
  and `/api/pipeline/materialize`.
- Native **Decimal** type: Arrow `Decimal128` with a **per-column scale**;
  PostgreSQL `numeric` maps to it (precise, no float drift). Covered by a gated
  PostgreSQL integration CI job and `rowset` unit tests.
- Native **array** type: Arrow `List<Utf8>`; MongoDB array fields map to it.
  Covered by `rowset` unit tests and the gated MongoDB integration test.
- Catalog: historical snapshots (`/api/catalog/snapshots`, fetch one by `ts`)
  and **view lineage** (`/api/lineage`) — the base tables each created view
  references.
- Security: runtime API-key management (hashed storage, create/list/revoke via
  admin-only `/api/keys/*`), an owner on every key with **per-owner project
  isolation**, `env:VAR` secret references for connection fields (resolved
  server-side, never sent in a request or logged), and **per-resource RBAC** —
  each key carries a scope (a list of source aliases, or `*`) enforced on
  catalog, queries, search, stats, pipelines and all write operations.
- Guarded writes (`UPDATE`/`DELETE`/`INSERT`/`ALTER`) behind a read-only switch.
- Saved views; cross-source advanced search (casts every column to text).
- `Project` library — group several databases (auto-discovering their tables),
  query them as one, and save/reload the project structure.
- Supabase-style dashboard: table editor (sort, column types, row count,
  add/drop columns, edit/insert/delete, filters, pagination), Database section
  (connection health, inferred keys & relations), SQL editor (saved snippets,
  ⌘/Ctrl+Enter, execution time), charts, schema graph, projects (save/load/
  switch), observability (query log + timings). Optional `token` auth.
- CI: Rust + Python test suites, gated MongoDB/Elasticsearch integration job,
  multi-platform wheel + sdist release workflow.
- Docs: full usage guide, roadmap, security policy, contributor guide,
  connector capability matrix, dashboard screenshots, and a reproducible
  `benchmarks/` suite.

### Notes
- Pre-1.0: APIs may change. See [ROADMAP.md](ROADMAP.md) for what's planned.

[Unreleased]: https://github.com/ivan-14-dev/bdata/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ivan-14-dev/bdata/releases/tag/v0.1.0
