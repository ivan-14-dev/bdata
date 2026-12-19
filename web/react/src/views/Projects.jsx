import React, { useEffect, useState } from "react";
import { api, LS } from "../api.js";
import { useCtx } from "../App.jsx";
import { Icon } from "../components/Icons.jsx";

const getSources = () => LS.get("projSources", []);
const setSources = (arr) => LS.set("projSources", arr);

export default function Projects() {
  const { catalog, refreshCatalog } = useCtx();
  const [projects, setProjects] = useState([]);
  const [name, setName] = useState("");
  const [msg, setMsg] = useState("");

  const currentSources = getSources().length
    ? getSources()
    : (catalog.sources || []).map((s) => ({ alias: s.alias, type: s.type }));

  const refresh = async () => {
    try {
      const j = await api.projects();
      setProjects(j.projects || []);
    } catch { /* ignore */ }
  };

  useEffect(() => { refresh(); }, []);

  const save = async () => {
    const n = name.trim();
    if (!n) { setMsg("nom requis"); return; }
    try {
      await api.saveProject(n, currentSources);
      setMsg(`projet « ${n} » enregistré.`);
      setName("");
      await refresh();
    } catch (e) { setMsg(e.message); }
  };

  const load = async (p) => {
    try {
      await api.loadProject(p);
      setMsg(`projet « ${p} » chargé.`);
      await refreshCatalog();
      // reflect loaded sources in the local project list
      setSources((catalog.sources || []).map((s) => ({ alias: s.alias, type: s.type })));
      await refresh();
    } catch (e) { setMsg(e.message); }
  };

  return (
    <div>
      <div className="view-head">
        <h2>Projets</h2>
        <span className="sub">enregistrer et recharger une configuration de sources</span>
      </div>

      <div className="card2" style={{ marginBottom: 18 }}>
        <div className="h"><Icon name="project" /> Projet courant</div>
        <div className="p" style={{ marginBottom: 10 }}>
          {currentSources.length
            ? currentSources.map((s) => (
                <span className="chip" key={s.alias} style={{ marginRight: 6 }}>{s.alias}</span>
              ))
            : <span className="msg" style={{ padding: 0 }}>aucune source</span>}
        </div>
        <div className="row">
          <input
            placeholder="nom du projet"
            value={name}
            onChange={(e) => setName(e.target.value)}
            style={{ flex: "0 0 220px", background: "var(--panel-2)", border: "1px solid var(--line)", color: "var(--ink)", borderRadius: 8, padding: "8px 10px", fontSize: 13 }}
            onKeyDown={(e) => { if (e.key === "Enter") save(); }}
          />
          <button className="run" onClick={save}>Enregistrer</button>
          <span className="msg" style={{ padding: 0 }}>{msg}</span>
        </div>
      </div>

      <h2 className="sec">Projets enregistrés</h2>
      <div className="srcgrid">
        {projects.length === 0 && <div className="msg">Aucun projet enregistré.</div>}
        {projects.map((p, i) => {
          const nm = typeof p === "string" ? p : (p.name || p.alias || "");
          return (
            <div className="srccard" key={nm + i}>
              <div className="h">
                <Icon name="project" />
                <span className="nm">{nm}</span>
              </div>
              <div className="row" style={{ marginTop: 8 }}>
                <button className="iconbtn2" onClick={() => load(nm)}>Charger</button>
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
