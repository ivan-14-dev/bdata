# BDATA benchmarks

Reproducible micro-benchmarks for the federation engine. They build synthetic
data, then time representative queries: a full scan, a filtered scan
(projection + filter pushdown into SQLite), an aggregation, a same-source join
and a cross-source join (SQLite × CSV).

## Run

```bash
# build & install the kernel first (see the root README Quick start)
python benchmarks/bench.py --rows 200000 --repeat 3
```

- `--rows` — rows per table (clients and ventes).
- `--repeat` — runs per query; the script reports **min** and **median** ms.

## Example run

Numbers are **machine-dependent** and are **not** a performance guarantee —
they only let the figures be regenerated. Example: 200,000 rows per table,
`--repeat 3`, on a 2-core cloud workspace (debug-profile kernel):

| query | min ms | median ms |
|---|--:|--:|
| full scan + count | 143.9 | 145.5 |
| filtered scan (pushdown) | 87.2 | 89.9 |
| aggregation (GROUP BY) | 73.2 | 83.2 |
| join (SQLite × SQLite) | 178.9 | 181.9 |
| cross-source join (SQLite × CSV) | 101.9 | 108.4 |

A release-profile kernel (`maturin build --release`) is faster; rebuild before
quoting numbers you care about. The filtered scan returns a subset because the
projection and `WHERE` are pushed into SQLite; DataFusion re-checks the
predicate, so results are always correct even for connectors without pushdown.
