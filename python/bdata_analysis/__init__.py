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
