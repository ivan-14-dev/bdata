import React, { useEffect, useRef, useState } from "react";
import { api, jsLit, OPS } from "../api.js";
import { useCtx } from "../App.jsx";
import ResultsTable from "../components/ResultsTable.jsx";
import { Icon } from "../components/Icons.jsx";
import { fksOf, hasId, pksOf } from "../util.js";

export default function Tables() {
  const { catalog, refreshCatalog } = useCtx();
  const [tb, setTb] = useState({ view: null, filters: [], page: 0, size: 50, sort: null });
  const [data, setData] = useState({ columns: [], rows: [], ms: 0, total: null, loading: false, error: null });
  const [loadToken, setLoadToken] = useState(0);
  const initialized = useRef(false);

  const [fCol, setFCol] = useState("");
  const [fOp, setFOp] = useState("=");
  const [fVal, setFVal] = useState("");
  const [insOpen, setInsOpen] = useState(false);
  const [insVals, setInsVals] = useState({});
  const [insMsg, setInsMsg] = useState("");
  const [colName, setColName] = useState("");
  const [colType, setColType] = useState("text");
  const [msg, setMsg] = useState("");

  const tables = catalog.tables || [];
  const sources = catalog.sources || [];

  useEffect(() => {
    if (!initialized.current && tables.length > 0) {
      initialized.current = true;
      setTb((p) => (p.view ? p : { ...p, view: tables[0].view }));
    }
  }, [tables]);

  const currentTable = tables.find((t) => t.view === tb.view) || null;

  const whereClause = (o) =>
    o.filters
      .map((f) => {
        const val = f.op === "LIKE" ? "'" + String(f.val).replace(/'/g, "''") + "'" : jsLit(f.val);
        return `"${f.col}" ${f.op} ${val}`;
      })
      .join(" AND ");

  const runQueryFor = (t, o) => {
    const where = whereClause(o);
    const order = o.sort ? ` ORDER BY "${o.sort.col}" ${o.sort.dir}` : "";
    const limit = ` LIMIT ${o.size} OFFSET ${o.page * o.size}`;
    setData((d) => ({ ...d, loading: true, error: null }));
    api
      .query(`SELECT COUNT(*) AS n FROM ${t.view}${where}`)
      .then((cj) => {
        const total = parseInt(cj.rows?.[0]?.[0], 10);
        return api.query(`SELECT * FROM ${t.view}${where}${order}${limit}`).then((j) => {
          setData({
            columns: j.columns || [],
            rows: j.rows || [],
            ms: j.ms,
            total: isNaN(total) ? null : total,
            loading: false,
            error: null,
          });
        });
      })
      .catch((e) => {
        setData({ columns: [], rows: [], ms: 0, total: null, loading: false, error: e.message });
      });
  };

  useEffect(() => {
    if (!currentTable) {
      setData({ columns: [], rows: [], ms: 0, total: null, loading: false, error: null });
      return;
    }
    runQueryFor(currentTable, tb);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [currentTable?.view, tb.filters, tb.page, tb.sort, tb.size, loadToken]);

  const afterMutation = async () => {
    await refreshCatalog();
    setLoadToken((x) => x + 1);
  };

  const onSort = (col) => {
    setTb((p) => {
      const dir = p.sort && p.sort.col === col && p.sort.dir === "ASC" ? "DESC" : "ASC";
      return { ...p, sort: { col, dir }, page: 0 };
    });
  };

  const addFilter = () => {
    if (!fCol || fVal === "") return;
    setTb((p) => ({ ...p, filters: [...p.filters, { col: fCol, op: fOp, val: fVal }], page: 0 }));
    setFVal("");
  };

  const removeFilter = (i) => {
    setTb((p) => ({ ...p, filters: p.filters.filter((_, j) => j !== i), page: 0 }));
  };

  const dropColumn = async (name) => {
    if (!currentTable) return;
    if (!window.confirm(`Supprimer la colonne « ${name} » ?`)) return;
    try {
      await api.dropColumn({ alias: currentTable.source, table: currentTable.table, name });
      setMsg("colonne supprimée.");
      await afterMutation();
    } catch (e) { setMsg(e.message); }
  };

  const addColumn = async () => {
    if (!currentTable || !colName.trim()) return;
    try {
      await api.addColumn({ alias: currentTable.source, table: currentTable.table, name: colName.trim(), coltype: colType });
      setMsg("colonne ajoutée.");
      setColName("");
      await afterMutation();
    } catch (e) { setMsg(e.message); }
  };

  const submitInsert = async () => {
    if (!currentTable) return;
    const cols = currentTable.columns.map((c) => c.name);
    const vals = currentTable.columns.map((c) => insVals[c.name] ?? "");
    setInsMsg("ajout…");
    try {
      await api.insertRow({ alias: currentTable.source, table: currentTable.table, cols, vals });
      setInsMsg("ligne ajoutée.");
      setInsOpen(false);
      setInsVals({});
      await afterMutation();
    } catch (e) { setInsMsg(e.message); }
  };

  const grouped = {};
  tables.forEach((t) => { (grouped[t.source] = grouped[t.source] || []).push(t); });

  const writable = currentTable && hasId(currentTable)
    ? {
        alias: currentTable.source,
        table: currentTable.table,
        idCol: "id",
        onUpdate: async (alias, table, col, val, idVal) => {
          setMsg("mise à jour…");
          try {
            await api.update({ alias, table, set_col: col, set_val: val, id_col: "id", id_val: idVal });
            setMsg("");
            await afterMutation();
          } catch (e) { setMsg(e.message); }
        },
        onDelete: async (idVal) => {
          if (!currentTable) return;
          if (!window.confirm(`Supprimer la ligne id=${idVal} ?`)) return;
          try {
            await api.deleteRow({ alias: currentTable.source, table: currentTable.table, id_col: "id", id_val: idVal });
            await afterMutation();
          } catch (e) { window.alert(e.message); }
        },
      }
    : null;

  return (
    <div className="browser">
      <div className="tblist">
        {tables.length === 0 && <div className="msg" style={{ margin: 8 }}>Aucune table.</div>}
        {Object.entries(grouped).map(([src, ts]) => (
          <div key={src}>
            <div className="grp">{src}</div>
            {ts.map((t) => (
              <div
                key={t.view}
                className={"it" + (tb.view === t.view ? " active" : "")}
                onClick={() => setTb({ view: t.view, filters: [], page: 0, size: 50, sort: null })}
              >
                <Icon name="table" color={tb.view === t.view ? "var(--green)" : undefined} />
                {t.table}
              </div>
            ))}
          </div>
        ))}
      </div>

      <div className="tbmain">
        {!currentTable && <div className="msg">Sélectionne une table.</div>}
        {currentTable && (
          <div>
            <div className="view-head">
              <h2>{currentTable.table}</h2>
              <span className="sub">{currentTable.view} · {currentTable.columns.length} colonnes · source {currentTable.source}</span>
            </div>

            <div className="card2" style={{ marginBottom: 14 }}>
              <div className="h">Colonnes</div>
              <div>
                {currentTable.columns.map((c) => {
                  const isPk = pksOf(currentTable, catalog).has(c.name);
                  const isFk = fksOf(currentTable, catalog).has(c.name);
                  return (
                    <div className="colrow" key={c.name}>
                      {isPk ? <Icon name="key" color="var(--amber)" /> : isFk ? <Icon name="link" color="var(--green)" /> : <span style={{ width: 15, display: "inline-block" }} />}
                      <span>{c.name}</span>
                      <span className="ty">{c.type}</span>
                      <button className="rm" title="Supprimer la colonne" onClick={() => dropColumn(c.name)} style={{ marginLeft: "auto" }}>
                        <Icon name="x" size={13} />
                      </button>
                    </div>
                  );
                })}
              </div>
              <div className="addform" style={{ marginTop: 10, marginBottom: 0 }}>
                <div className="f">
                  nouvelle colonne
                  <input value={colName} onChange={(e) => setColName(e.target.value)} placeholder="nom" />
                </div>
                <div className="f">
                  type
                  <select value={colType} onChange={(e) => setColType(e.target.value)}>
                    <option>text</option><option>int</option><option>float</option><option>bool</option>
                  </select>
                </div>
                <button className="iconbtn2" onClick={addColumn}><Icon name="plus" size={13} /> + colonne</button>
                <span className="msg" style={{ padding: 0 }}>{msg}</span>
              </div>
            </div>

            <div className="addform" style={{ marginBottom: 14 }}>
              <div className="f">
                colonne
                <select value={fCol} onChange={(e) => setFCol(e.target.value)}>
                  {currentTable.columns.map((c) => <option key={c.name}>{c.name}</option>)}
                </select>
              </div>
              <div className="f">
                opérateur
                <select value={fOp} onChange={(e) => setFOp(e.target.value)}>
                  {OPS.map((o) => <option key={o}>{o}</option>)}
                </select>
              </div>
              <div className="f">
                valeur
                <input value={fVal} placeholder="valeur (LIKE: %texte%)" onChange={(e) => setFVal(e.target.value)} />
              </div>
              <button className="iconbtn2" onClick={addFilter}><Icon name="plus" size={13} /> + filtre</button>
              <div className="spacer" />
              <button className="iconbtn2" onClick={() => setLoadToken((x) => x + 1)}><Icon name="refresh" size={13} /> Rafraîchir</button>
              {hasId(currentTable) && (
                <button className="iconbtn2" onClick={() => { setInsOpen((o) => !o); setInsMsg(""); }}>
                  <Icon name="plus" size={13} /> {insOpen ? "Annuler l'ajout" : "+ Ligne"}
                </button>
              )}
            </div>

            {tb.filters.length > 0 && (
              <div className="row" style={{ marginBottom: 12, flexWrap: "wrap" }}>
                {tb.filters.map((f, i) => (
                  <span className="chip" key={i} style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                    {f.col} {f.op} {f.val}
                    <button className="chip" style={{ border: "none", background: "none", padding: 0, cursor: "pointer" }} onClick={() => removeFilter(i)} title="retirer">
                      <Icon name="x" size={11} />
                    </button>
                  </span>
                ))}
              </div>
            )}

            {insOpen && (
              <div className="addform" style={{ marginBottom: 14 }}>
                {currentTable.columns.map((c) => (
                  <div className="f" key={c.name}>
                    {c.name}
                    <input value={insVals[c.name] || ""} onChange={(e) => setInsVals((v) => ({ ...v, [c.name]: e.target.value }))} />
                  </div>
                ))}
                <button className="run" onClick={submitInsert}>Ajouter la ligne</button>
                <span className="msg" style={{ padding: 0 }}>{insMsg}</span>
              </div>
            )}

            {data.error && <div className="msg err">{data.error}</div>}
            {!data.error && data.loading && <div className="msg">Chargement…</div>}
            {!data.error && !data.loading && (
              <ResultsTable
                columns={data.columns}
                rows={data.rows}
                types={Object.fromEntries(currentTable.columns.map((c) => [c.name, c.type]))}
                sort={tb.sort}
                onSort={onSort}
                writable={writable}
                total={data.total}
                ms={data.ms}
              />
            )}

            <div className="pagination">
              <button className="chip" onClick={() => setTb((p) => ({ ...p, page: Math.max(0, p.page - 1) }))}>
                <Icon name="chevLeft" size={12} style={{ verticalAlign: -2, marginRight: 4 }} /> préc.
              </button>
              <span className="rowcount">page {tb.page + 1}</span>
              <button className="chip" onClick={() => setTb((p) => ({ ...p, page: p.page + 1 }))}>
                suivant <Icon name="chevRight" size={12} style={{ verticalAlign: -2, marginLeft: 4 }} />
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}
