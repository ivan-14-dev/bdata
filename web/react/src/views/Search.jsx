import React, { useState } from "react";
import { api } from "../api.js";
import { useCtx } from "../App.jsx";
import ResultsTable from "../components/ResultsTable.jsx";
import { Icon } from "../components/Icons.jsx";

export default function Search() {
  const { searchTerm } = useCtx();
  const [term, setTerm] = useState(searchTerm || "");
  const [matches, setMatches] = useState(null);
  const [err, setErr] = useState("");
  const [loading, setLoading] = useState(false);

  const go = async () => {
    if (!term.trim()) return;
    setLoading(true);
    setErr("");
    try {
      const j = await api.search(term.trim());
      setMatches(j.matches || []);
    } catch (e) {
      setErr(e.message);
      setMatches([]);
    } finally {
      setLoading(false);
    }
  };

  return (
    <div>
      <div className="view-head">
        <h2>Recherche</h2>
        <span className="sub">un terme cherché dans toutes les sources, tous types confondus</span>
      </div>
      <div className="sqlbar" style={{ marginBottom: 12 }}>
        <input
          type="search"
          value={term}
          placeholder="chercher un terme partout (id, nom, date…)"
          style={{ flex: "1 1 320px", maxWidth: "none", background: "var(--panel-2)", border: "1px solid var(--line)", color: "var(--ink)", borderRadius: 8, padding: "9px 12px", fontSize: 13 }}
          onChange={(e) => setTerm(e.target.value)}
          onKeyDown={(e) => { if (e.key === "Enter") go(); }}
        />
        <button className="run" onClick={go} disabled={loading}>{loading ? "Recherche…" : "Chercher"}</button>
      </div>
      <div className="msg" style={{ marginBottom: 12, maxWidth: 720 }}>
        La recherche caste chaque colonne en texte : elle croise donc les types de données et de bases
        (SQLite, PostgreSQL, Redis, Mongo…) en une seule passe.
      </div>
      {err && <div className="msg err">{err}</div>}
      {matches && matches.length === 0 && <div className="msg">Aucun résultat pour « {term} ».</div>}
      {matches && matches.map((m, i) => (
        <div key={i} style={{ marginBottom: 18 }}>
          <h2 className="sec" style={{ textTransform: "none", display: "flex", alignItems: "center", gap: 8, margin: "18px 0 8px" }}>
            <Icon name="table" /> <b>{m.view}</b> <span className="muted" style={{ fontWeight: 400 }}>· {m.rows.length} ligne(s) · {m.source}</span>
          </h2>
          <ResultsTable columns={m.columns} rows={m.rows} />
        </div>
      ))}
    </div>
  );
}
