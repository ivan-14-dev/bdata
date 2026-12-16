"""BDATA Python analysis layer.

Sits on top of the Rust kernel (`import bdata`). This is where the
higher-level analysis and manipulation helpers live — turning federated
query results into Polars/pandas DataFrames, convenience wrappers, etc.
The performance-critical work (connectors, federation) stays in Rust.

Example:
    import bdata
    eng = bdata.Engine()
    eng.add_sqlite("rh", "rh.db")
    eng.load("rh", "clients")
    cols, rows = eng.sql("SELECT * FROM rh_clients")
"""
__version__ = "0.1.0"
