#!/usr/bin/env python3
"""Reproducible micro-benchmarks for the BDATA federation engine.

Builds synthetic data, then times representative queries: a full scan, a
filtered scan (projection + filter pushdown into SQLite), an aggregation,
and a cross-source join (SQLite x CSV). Numbers are machine-dependent and
are **not** a performance guarantee — they exist so the figures in the
README can be regenerated honestly.

Usage:
    python benchmarks/bench.py --rows 200000 --repeat 3
"""
import argparse
import csv
import os
import sqlite3
import statistics
import tempfile
import time

import bdata


def build(dirpath, rows):
    """Create a SQLite db (clients, ventes) and a CSV (regions)."""
    db = os.path.join(dirpath, "bench.db")
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE clients(id INTEGER PRIMARY KEY, nom TEXT, ville TEXT, region_id INTEGER)")
    c.execute("CREATE TABLE ventes(id INTEGER PRIMARY KEY, client_id INTEGER, montant REAL)")
    villes = ["Douala", "Yaounde", "Bafoussam", "Garoua", "Kribi"]
    c.executemany(
        "INSERT INTO clients(nom, ville, region_id) VALUES(?,?,?)",
        [(f"client{i}", villes[i % len(villes)], i % 10) for i in range(rows)],
    )
    c.executemany(
        "INSERT INTO ventes(client_id, montant) VALUES(?,?)",
        [(i % rows + 1, float((i * 37) % 1000)) for i in range(rows)],
    )
    c.commit()
    c.close()

    regions = os.path.join(dirpath, "regions.csv")
    with open(regions, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["region_id", "region_nom"])
        for r in range(10):
            w.writerow([r, f"region-{r}"])
    return db, regions


def timed(engine, sql, repeat):
    runs = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        cols, rows = engine.sql(sql)
        runs.append((time.perf_counter() - t0) * 1000)
    return min(runs), statistics.median(runs), rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=200_000, help="rows per table")
    ap.add_argument("--repeat", type=int, default=3, help="runs per query (reports min/median)")
    args = ap.parse_args()

    d = tempfile.mkdtemp(prefix="bdata-bench-")
    print(f"building {args.rows:,} rows per table in {d} …")
    db, regions = build(d, args.rows)

    eng = bdata.Engine()
    eng.add_sqlite("db", db)
    eng.add_csv("files", regions)
    eng.load("db", "clients")
    eng.load("db", "ventes")
    eng.load("files", "regions")

    queries = [
        ("full scan + count", "SELECT COUNT(*) FROM db_clients"),
        ("filtered scan (pushdown)", "SELECT id, nom FROM db_clients WHERE ville = 'Douala'"),
        ("aggregation (GROUP BY)", "SELECT ville, COUNT(*) FROM db_clients GROUP BY ville"),
        ("join (SQLite x SQLite)",
         "SELECT c.ville, SUM(v.montant) FROM db_clients c "
         "JOIN db_ventes v ON c.id = v.client_id GROUP BY c.ville"),
        ("cross-source join (SQLite x CSV)",
         "SELECT r.region_nom, COUNT(*) FROM db_clients c "
         "JOIN files_regions r ON c.region_id = r.region_id GROUP BY r.region_nom"),
    ]

    width = max(len(name) for name, _ in queries)
    print(f"\nrepeat={args.repeat}  (min / median ms)\n")
    print(f"| {'query'.ljust(width)} | min ms | median ms | rows |")
    print(f"|{'-'*(width+2)}|-------:|----------:|-----:|")
    for name, sql in queries:
        mn, md, rows = timed(eng, sql, args.repeat)
        print(f"| {name.ljust(width)} | {mn:6.1f} | {md:9.1f} | {len(rows):4d} |")


if __name__ == "__main__":
    main()
