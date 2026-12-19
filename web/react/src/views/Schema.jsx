import React from "react";
import { useCtx } from "../App.jsx";
import { Icon } from "../components/Icons.jsx";
import { colorFor, fksOf, pksOf } from "../util.js";

export default function Schema() {
  const { catalog } = useCtx();
  const tables = catalog.tables || [];
  const relations = catalog.relations || [];
  const sources = catalog.sources || [];
  const grouped = {};
  tables.forEach((t) => { (grouped[t.source] = grouped[t.source] || []).push(t); });

  return (
    <div>
      <div className="view-head">
        <h2>Schéma</h2>
        <span className="sub">tables, colonnes et relations inférées</span>
      </div>
      <div style={{ display: "flex", gap: 18, alignItems: "flex-start", flexWrap: "wrap" }}>
        <div style={{ width: 240, flex: "0 0 240px" }}>
          {Object.entries(grouped).map(([src, ts]) => (
            <div key={src}>
              <div className="grp" style={{ fontSize: 10, textTransform: "uppercase", color: "var(--muted)", margin: "12px 6px 4px", letterSpacing: ".07em" }}>{src}</div>
              {ts.map((t) => (
                <div key={t.view} className="it" style={{ display: "flex", alignItems: "center", gap: 8, padding: "7px 10px", borderRadius: 7, cursor: "default", fontSize: 13, background: "var(--panel-2)" }}>
                  <Icon name="table" /> {t.table}
                </div>
              ))}
            </div>
          ))}
        </div>
        <div style={{ flex: 1, minWidth: 320 }}>
          {tables.length === 0 && <div className="msg">Aucune table.</div>}
          {tables.map((t) => {
            const col = colorFor(sources, t.source);
            const pk = pksOf(t, catalog);
            const fk = fksOf(t, catalog);
            return (
              <div className="card2" key={t.view} style={{ marginBottom: 14 }}>
                <div className="h" style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 8, fontWeight: 600 }}>
                  <span className="dot" style={{ background: col }} />
                  {t.table} <span className="muted" style={{ fontWeight: 400 }}>· {t.view}</span>
                </div>
                {t.columns.map((c) => (
                  <div className="colrow" key={c.name}>
                    {pk.has(c.name) ? <Icon name="key" color="var(--amber)" /> : fk.has(c.name) ? <Icon name="link" color="var(--green)" /> : <span style={{ width: 15, display: "inline-block" }} />}
                    <span>{c.name}</span>
                    <span className="ty">{c.type}</span>
                  </div>
                ))}
              </div>
            );
          })}
          <h2 className="sec" style={{ marginTop: 18 }}>Relations</h2>
          {relations.length === 0 && <div className="msg">Aucune relation.</div>}
          {relations.map((r, i) => (
            <div className="colrow" key={i}><Icon name="link" color="var(--green)" /><span>{r.from_view}.{r.from_col} → {r.to_view}.{r.to_col}</span></div>
          ))}
        </div>
      </div>
    </div>
  );
}
