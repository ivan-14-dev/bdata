import React from "react";
import { useCtx } from "../App.jsx";
import { Icon } from "../components/Icons.jsx";

export default function Logs() {
  const { queryLog, clearLog } = useCtx();
  return (
    <div>
      <div className="view-head">
        <h2>Observabilité</h2>
        <span className="sub">journal des requêtes exécutées dans ce navigateur</span>
      </div>
      <div className="sqlbar" style={{ marginBottom: 12 }}>
        <button className="iconbtn2" onClick={clearLog}><Icon name="trash" size={13} /> Vider le journal</button>
        <span className="rowcount">{queryLog.length} entrée(s)</span>
      </div>
      {queryLog.length === 0 && <div className="msg">Aucune requête pour l'instant — exécute une requête dans Tables ou l'éditeur SQL.</div>}
      {queryLog.length > 0 && (
        <div className="result">
          <table className="mini">
            <thead><tr><th>heure</th><th>ms</th><th>lignes</th><th>état</th><th>SQL</th></tr></thead>
            <tbody>
              {queryLog.map((e, i) => (
                <tr key={i}>
                  <td>{new Date(e.t).toLocaleTimeString()}</td>
                  <td>{e.ms == null ? "—" : e.ms}</td>
                  <td>{e.rows}</td>
                  <td style={{ color: e.ok ? "var(--green)" : "var(--red)" }}>{e.ok ? "ok" : "erreur"}</td>
                  <td className="muted" style={{ maxWidth: 520, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{e.sql}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
