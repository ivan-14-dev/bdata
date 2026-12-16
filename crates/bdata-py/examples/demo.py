"""Cross two SQLite databases through the BDATA Rust kernel.

    maturin develop -m crates/bdata-py/Cargo.toml
    python crates/bdata-py/examples/demo.py
"""
import os
import sqlite3
import tempfile

import bdata


def _seed():
    d = tempfile.mkdtemp(prefix="bdata_demo_")
    rh = os.path.join(d, "rh.db")
    ventes = os.path.join(d, "ventes.db")

    con = sqlite3.connect(rh)
    con.execute("CREATE TABLE clients (id INTEGER, nom TEXT, ville TEXT)")
    con.executemany("INSERT INTO clients VALUES (?, ?, ?)",
                    [(1, "Awa", "Douala"), (2, "Ben", "Yaounde"), (3, "Clara", "Douala")])
    con.commit(); con.close()

    con = sqlite3.connect(ventes)
    con.execute("CREATE TABLE commandes (client_id INTEGER, montant REAL)")
    con.executemany("INSERT INTO commandes VALUES (?, ?)",
                    [(1, 15000.0), (1, 5000.0), (2, 30000.0)])
    con.commit(); con.close()
    return rh, ventes


def main():
    rh, ventes = _seed()
    eng = bdata.Engine()
    eng.add_sqlite("rh", rh)
    eng.add_sqlite("ventes", ventes)
    print("catalog:", eng.sources())

    eng.load("rh", "clients")
    eng.load("ventes", "commandes")

    cols, rows = eng.sql(
        "SELECT c.nom, c.ville, COALESCE(SUM(v.montant), 0) AS total "
        "FROM rh_clients c LEFT JOIN ventes_commandes v ON c.id = v.client_id "
        "GROUP BY c.nom, c.ville ORDER BY total DESC"
    )
    print(" | ".join(cols))
    for row in rows:
        print(" | ".join(row))


if __name__ == "__main__":
    main()
