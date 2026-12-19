import React, { useState } from "react";
import { api } from "../api.js";
import { useCtx } from "../App.jsx";
import ResultsTable from "../components/ResultsTable.jsx";

export default function SqlEditor() {
  const { logQuery } = useCtx();
  const [sql, setSql] = useState("SELECT * FROM <table> LIMIT 100");
  const [res, setRes] = useState(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  const run = async () => {
    const q = sql.trim().replace(/;+\s*$/, "");
    if (!q) return;
    setLoading(true);
    setErr("");
    try {
      const j = await api.query(q);
      setRes({ columns: j.columns || [], rows: j.rows || [], ms: j.ms });
      logQuery(q, j.ms, (j.rows || []).length, true);
    } catch (e) {
      setErr(e.message);
      setRes(null);
      logQuery(q, null, 0, false);
    } finally {
      setLoading(false);
    }
  };

  return (
    <div>
      <div className="view-head">
        <h2>Éditeur SQL</h2>
        <span className="sub">requêtes fédérées sur toutes les sources</span>
      </div>
      <div className="sqlwrap">
        <textarea
          className="sqlinput"
          value={sql}
          onChange={(e) => setSql(e.target.value)}
          onKeyDown={(e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") run(); }}
          placeholder="SELECT …"
          spellCheck={false}
        />
        <div className="sqlbar">
          <button className="run" onClick={run} disabled={loading}>
            {loading ? "Exécution…" : "Exécuter"}
          </button>
          <span className="rowcount">Ctrl+Entré pour exécuter</span>
        </div>
        {err && <div className="msg err">{err}</div>}
        {!err && res && res.columns.length === 0 && <div className="msg">(ok · {res.ms} ms)</div>}
        {!err && res && res.columns.length > 0 && (
          <ResultsTable columns={res.columns} rows={res.rows} ms={res.ms} />
        )}
      </div>
    </div>
  );
}
