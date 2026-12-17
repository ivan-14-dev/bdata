"""BDATA Python analysis layer.

Sits on top of the Rust kernel (`import bdata`). The kernel does the
connectors and the federation; this layer turns typed results into
Polars / pandas DataFrames for analysis. The heavy lifting stays in
Rust; the data crosses as Arrow (IPC), preserving column types.

Example:
    import bdata
    from bdata_analysis import to_polars

    eng = bdata.Engine()
    eng.add_sqlite("rh", "rh.db")
    eng.load("rh", "clients")
    df = to_polars(eng, "SELECT * FROM rh_clients")   # a Polars DataFrame
"""
import io

__version__ = "0.1.0"


def to_polars(engine, query: str):
    """Run a federated query and return a Polars DataFrame (typed)."""
    import polars as pl

    data = engine.sql_ipc(query)
    return pl.read_ipc_stream(io.BytesIO(data))


def to_pandas(engine, query: str):
    """Run a federated query and return a pandas DataFrame (typed)."""
    import pyarrow.ipc as ipc

    data = engine.sql_ipc(query)
    reader = ipc.open_stream(io.BytesIO(data))
    return reader.read_all().to_pandas()


def export(engine, query: str, path: str):
    """Run a federated query and write the result to a file.

    Format is chosen from the extension: .csv, .parquet/.pq, .json
    (NDJSON), .xlsx. Returns the Polars DataFrame that was written.
    """
    df = to_polars(engine, query)
    ext = path.rsplit(".", 1)[-1].lower()
    if ext == "csv":
        df.write_csv(path)
    elif ext in ("parquet", "pq"):
        df.write_parquet(path)
    elif ext in ("json", "ndjson", "jsonl"):
        df.write_ndjson(path)
    elif ext == "xlsx":
        df.write_excel(path)
    else:
        raise ValueError(f"unsupported export extension: .{ext}")
    return df


def _infer_relations(tables):
    """Infer join relations by column-name heuristic.

    A column `X_id` in one table is linked to an `id` column of a table
    whose name matches `X` (singular or plural).
    """
    by_name = {t["table"]: t for t in tables}
    relations = []
    for t in tables:
        colnames = {c["name"] for c in t["columns"]}
        for col in colnames:
            if col.endswith("_id") and col != "id":
                base = col[:-3]
                for cand in (base, base + "s", base.rstrip("s")):
                    target = by_name.get(cand)
                    if target and target is not t and any(
                        c["name"] == "id" for c in target["columns"]
                    ):
                        relations.append({
                            "from_view": t["view"], "from_col": col,
                            "to_view": target["view"], "to_col": "id",
                        })
                        break
    return relations


def catalog(engine) -> dict:
    """Build a catalog of loaded sources/tables/columns + inferred
    relations, ready for the visual explorer (JSON-serialisable).

    Call it after `load(...)`-ing the tables you want to explore.
    """
    source_of = {}
    aliases = []
    for alias, tables in engine.sources():
        aliases.append(alias)
        for table in tables:
            source_of[f"{alias}_{table}"] = (alias, table)

    cols, rows = engine.sql(
        "SELECT table_name, column_name, data_type "
        "FROM information_schema.columns "
        "WHERE table_schema NOT IN ('information_schema') "
        "ORDER BY table_name, ordinal_position"
    )
    idx = {name: i for i, name in enumerate(cols)}
    tables = {}
    for r in rows:
        view = r[idx["table_name"]]
        if view not in source_of:
            continue  # skip system tables
        alias, table = source_of[view]
        tables.setdefault(view, {
            "view": view, "source": alias, "table": table, "columns": [],
        })["columns"].append({"name": r[idx["column_name"]], "type": r[idx["data_type"]]})

    table_list = list(tables.values())
    return {
        "sources": [{"alias": a} for a in sorted(aliases)],
        "tables": table_list,
        "relations": _infer_relations(table_list),
    }
