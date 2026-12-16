"""A minimal federated REPL.

Run with:  python -m bdata.repl.shell

Commands:
    .source <alias> sqlite <path>     register an SQLite source
    .load <alias> <table> [as <view>] materialise a table for querying
    .sources                          list registered sources and tables
    .tables                           list loaded federated views
    .help                             show this help
    .quit                             exit
Anything else is run as federated SQL.
"""
from __future__ import annotations

from ..federation import FederationEngine
from ..registry import get

BANNER = "BDATA REPL — type .help for commands, .quit to exit"


def _print_result(result) -> None:
    if not result.columns:
        print("(ok)")
        return
    print(" | ".join(result.columns))
    print("-" * 40)
    for row in result.rows:
        print(" | ".join("" if v is None else str(v) for v in row))
    print(f"({len(result.rows)} rows)")


def run() -> None:
    engine = FederationEngine()
    print(BANNER)
    try:
        while True:
            try:
                line = input("bdata> ").strip()
            except EOFError:
                break
            if not line:
                continue
            if line in (".quit", ".exit"):
                break
            if line == ".help":
                print(__doc__)
                continue
            if line == ".sources":
                for alias, tables in engine.sources().items():
                    print(f"{alias}: {', '.join(tables) or '(none)'}")
                continue
            if line.startswith(".source "):
                _, alias, kind, *rest = line.split()
                conn = get(kind)(rest[0])
                engine.add_source(alias, conn)
                print(f"source {alias!r} ({kind}) added")
                continue
            if line.startswith(".load "):
                parts = line.split()
                alias, table = parts[1], parts[2]
                view = parts[4] if len(parts) >= 5 and parts[3] == "as" else None
                name = engine.load(alias, table, view)
                print(f"loaded {alias}.{table} as view {name!r}")
                continue
            try:
                _print_result(engine.sql(line))
            except Exception as exc:  # noqa: BLE001 - REPL surface
                print(f"error: {exc}")
    finally:
        engine.close()


if __name__ == "__main__":
    run()
