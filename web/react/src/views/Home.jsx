import React from "react";
import { useCtx } from "../App.jsx";
import { Icon } from "../components/Icons.jsx";
import { colorFor } from "../util.js";

function RecentLog({ entries }) {
  if (!entries || entries.length === 0) return <div className="msg">Aucune requête pour l'instant.</div>;
  return (
    <div className="result">
      <table className="mini">
        <thead><tr><th>heure</th><th>ms</th><th>lignes</th><th>état</th><th>SQL</th></tr></thead>
        <tbody>
          {entries.slice(0, 10).map((e, i) => (
            <tr key={i}>
              <td>{new Date(e.t).toLocaleTimeString()}</td>
              <td>{e.ms == null ? "—" : e.ms}</td>
              <td>{e.rows}</td>
              <td style={{ color: e.ok ? "var(--green)" : "var(--red)" }}>{e.ok ? "ok" : "erreur"}</td>
              <td className="muted" style={{ maxWidth: 420, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{e.sql}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default function Home() {
  const { catalog, live, health, queryLog } = useCtx();
  const sources = catalog.sources || [];
  const tables = catalog.tables || [];
  const relations = catalog.relations || [];
  const okSources = (health?.sources || []).filter((s) => s.ok).length;

  return (
    <div>
      <div className="view-head">
        <h2>Accueil</h2>
        <span className="sub">vue d'ensemble de votre fédération</span>
      </div>

      <div className="tiles">
        <div className="tile"><div className="v">{sources.length}</div><div className="l">Sources</div></div>
        <div className="tile"><div className="v">{tables.length}</div><div className="l">Tables &amp; vues</div></div>
        <div className="tile"><div className="v">{relations.length}</div><div className="l">Relations inférées</div></div>
        <div className="tile">
          <div className={"v " + (live ? "green" : "red")}>{live ? `${okSources}/${health?.sources?.length || 0}` : "—"}</div>
          <div className="l">Sources en ligne</div>
        </div>
      </div>

      <h2 className="sec">Santé des connexions</h2>
      <div className="srcgrid">
        {!health && <div className="msg">Chargement…</div>}
        {health && (!health.sources || health.sources.length === 0) && (
          <div className="msg">Aucune source connectée.</div>
        )}
        {(health?.sources || []).map((s) => {
          const col = colorFor(sources, s.alias);
          return (
            <div className="srccard" key={s.alias}>
              <div className="h">
                <span className="dot" style={{ background: col }} />
                <span className="nm">{s.alias}</span>
                <span style={{ marginLeft: "auto", fontSize: 12, color: s.ok ? "var(--green)" : "var(--red)" }}>
                  <span className="dot" style={{ background: s.ok ? "var(--green)" : "var(--red)", marginRight: 6 }} />
                  {s.ok ? "en ligne" : "erreur"}
                </span>
              </div>
              <div className="tbl"><span>{s.tables} table(s)</span><span>sonde {health.probe_ms} ms</span></div>
            </div>
          );
        })}
      </div>

      <h2 className="sec" style={{ marginTop: 22 }}>Relations inférées</h2>
      <div>
        {relations.length === 0 && <div className="msg">Aucune relation inférée.</div>}
        {relations.map((r, i) => (
          <div className="colrow" key={i}>
            <Icon name="link" color="var(--green)" />
            <span>{r.from_view}.{r.from_col} → {r.to_view}.{r.to_col}</span>
          </div>
        ))}
      </div>

      <h2 className="sec" style={{ marginTop: 22 }}>Tables &amp; vues</h2>
      <div className="srcgrid">
        {tables.length === 0 && <div className="msg">Aucune table. Ajoute une source pour commencer.</div>}
        {tables.map((t) => {
          const col = colorFor(sources, t.source);
          return (
            <div className="srccard" key={t.view}>
              <div className="h">
                <span className="dot" style={{ background: col }} />
                <span className="nm">{t.table}</span>
              </div>
              <div className="tbl"><span>{t.view}</span><span>{t.columns.length} col.</span></div>
            </div>
          );
        })}
      </div>

      <h2 className="sec" style={{ marginTop: 22 }}>Journal récent</h2>
      <RecentLog entries={queryLog} />
    </div>
  );
}
