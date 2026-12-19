"""Declarative transformation pipelines for BDATA.

A `Pipeline` is an ordered list of steps that compiles to a single SQL
query over a base view, so the federation engine does the work (and can
join across sources). Steps nest as subqueries; the result can be run,
turned into a DataFrame, materialized as a view, or exported.

    from bdata_analysis import Pipeline

    out = (Pipeline(eng, "rh_clients")
           .filter("ville = 'Douala'")
           .rename({"nom": "client"})
           .compute("initiale", "substr(client, 1, 1)")
           .aggregate(["initiale"], [{"expr": "COUNT(*)", "as": "n"}])
           .sort("n", "DESC")
           .limit(10))
    cols, rows = out.run()
    out.to_view("clients_douala_par_initiale")
"""
from . import catalog, export, to_pandas, to_polars

_SQL_TYPES = {
    "text": "VARCHAR", "int": "BIGINT", "integer": "BIGINT",
    "float": "DOUBLE", "double": "DOUBLE", "bool": "BOOLEAN",
    "boolean": "BOOLEAN", "decimal": "DECIMAL(38,10)", "date": "DATE",
    "timestamp": "TIMESTAMP",
}


def _q(name):
    return '"' + str(name).replace('"', '""') + '"'


class Pipeline:
    """Build a transformation as composable, SQL-compiled steps."""

    def __init__(self, engine, base: str):
        self.engine = engine
        self.base = base
        self.steps = []

    # -- steps ---------------------------------------------------------------
    def filter(self, predicate: str):
        self.steps.append(("filter", {"predicate": predicate})); return self

    def select(self, cols):
        self.steps.append(("select", {"cols": list(cols)})); return self

    def rename(self, mapping: dict):
        self.steps.append(("rename", {"mapping": dict(mapping)})); return self

    def cast(self, mapping: dict):
        self.steps.append(("cast", {"mapping": dict(mapping)})); return self

    def compute(self, name: str, expr: str):
        self.steps.append(("compute", {"name": name, "expr": expr})); return self

    def aggregate(self, group_by, aggs):
        self.steps.append(("aggregate", {"group_by": list(group_by), "aggs": list(aggs)})); return self

    def sort(self, by: str, direction: str = "ASC"):
        self.steps.append(("sort", {"by": by, "dir": direction})); return self

    def limit(self, n: int):
        self.steps.append(("limit", {"n": int(n)})); return self

    def join(self, other: str, on: str, how: str = "INNER"):
        self.steps.append(("join", {"other": other, "on": on, "how": how})); return self

    # -- compile -------------------------------------------------------------
    def _cols_of(self, view):
        cat = catalog(self.engine)
        t = next((t for t in cat["tables"] if t["view"] == view), None)
        if t is None:
            raise ValueError(f"unknown view {view!r}")
        return [c["name"] for c in t["columns"]]

    def sql(self) -> str:
        cols = self._cols_of(self.base)
        sql = f"SELECT * FROM {self.base}"
        for op, p in self.steps:
            if op == "filter":
                sql = f"SELECT * FROM ({sql}) _t WHERE {p['predicate']}"
            elif op == "select":
                cols = p["cols"]
                sql = f"SELECT {', '.join(_q(c) for c in cols)} FROM ({sql}) _t"
            elif op == "rename":
                m = p["mapping"]
                proj = [f"{_q(c)} AS {_q(m[c])}" if c in m else _q(c) for c in cols]
                cols = [m.get(c, c) for c in cols]
                sql = f"SELECT {', '.join(proj)} FROM ({sql}) _t"
            elif op == "cast":
                m = p["mapping"]
                proj = [f"CAST({_q(c)} AS {_SQL_TYPES.get(m[c].lower(), 'VARCHAR')}) AS {_q(c)}"
                        if c in m else _q(c) for c in cols]
                sql = f"SELECT {', '.join(proj)} FROM ({sql}) _t"
            elif op == "compute":
                proj = [_q(c) for c in cols] + [f"{p['expr']} AS {_q(p['name'])}"]
                cols = cols + [p["name"]]
                sql = f"SELECT {', '.join(proj)} FROM ({sql}) _t"
            elif op == "aggregate":
                gb = p["group_by"]
                proj = [_q(g) for g in gb] + [f"{a['expr']} AS {_q(a['as'])}" for a in p["aggs"]]
                cols = gb + [a["as"] for a in p["aggs"]]
                gb_sql = (" GROUP BY " + ", ".join(_q(g) for g in gb)) if gb else ""
                sql = f"SELECT {', '.join(proj)} FROM ({sql}) _t{gb_sql}"
            elif op == "sort":
                d = "DESC" if str(p["dir"]).upper() == "DESC" else "ASC"
                sql = f"SELECT * FROM ({sql}) _t ORDER BY {_q(p['by'])} {d}"
            elif op == "limit":
                sql = f"SELECT * FROM ({sql}) _t LIMIT {int(p['n'])}"
            elif op == "join":
                other_cols = self._cols_of(p["other"])
                proj = [f"_l.{_q(c)}" for c in cols]
                proj += [f"_r.{_q(c)}" for c in other_cols if c not in cols]
                how = p["how"].upper()
                if how not in ("INNER", "LEFT", "RIGHT", "FULL"):
                    how = "INNER"
                cols = cols + [c for c in other_cols if c not in cols]
                sql = (f"SELECT {', '.join(proj)} FROM ({sql}) _l "
                       f"{how} JOIN {p['other']} _r ON {p['on']}")
        return sql

    # -- outputs -------------------------------------------------------------
    def run(self):
        return self.engine.sql(self.sql())

    def to_polars(self):
        return to_polars(self.engine, self.sql())

    def to_pandas(self):
        return to_pandas(self.engine, self.sql())

    def to_view(self, name: str):
        self.engine.create_view(name, self.sql())
        return name

    def export(self, path: str):
        return export(self.engine, self.sql(), path)


def run_pipeline(engine, base, steps):
    """Build a Pipeline from a list of step dicts and run it."""
    p = _from_steps(engine, base, steps)
    cols, rows = p.run()
    return {"columns": list(cols), "rows": rows, "sql": p.sql()}


def materialize_pipeline(engine, base, steps, name):
    """Build a pipeline and materialize it as a named view."""
    p = _from_steps(engine, base, steps)
    p.to_view(name)
    return {"ok": True, "view": name, "sql": p.sql()}


def _from_steps(engine, base, steps):
    p = Pipeline(engine, base)
    for s in steps:
        op = s.get("op")
        if op == "filter":
            p.filter(s["predicate"])
        elif op == "select":
            p.select(s["cols"])
        elif op == "rename":
            p.rename(s["mapping"])
        elif op == "cast":
            p.cast(s["mapping"])
        elif op == "compute":
            p.compute(s["name"], s["expr"])
        elif op == "aggregate":
            p.aggregate(s["group_by"], s["aggs"])
        elif op == "sort":
            p.sort(s["by"], s.get("dir", "ASC"))
        elif op == "limit":
            p.limit(s["n"])
        elif op == "join":
            p.join(s["other"], s["on"], s.get("how", "INNER"))
        else:
            raise ValueError(f"unknown pipeline op {op!r}")
    return p
