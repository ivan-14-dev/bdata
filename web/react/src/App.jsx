import React, { useCallback, useEffect, useState } from "react";
import { api, LS } from "./api.js";
import { Icon } from "./components/Icons.jsx";
import Home from "./views/Home.jsx";
import Projects from "./views/Projects.jsx";
import Sources from "./views/Sources.jsx";
import Tables from "./views/Tables.jsx";
import SqlEditor from "./views/SqlEditor.jsx";
import Search from "./views/Search.jsx";
import Chart from "./views/Chart.jsx";
import Schema from "./views/Schema.jsx";
import Logs from "./views/Logs.jsx";
import Trust from "./views/Trust.jsx";

const Ctx = React.createContext(null);
export const useCtx = () => React.useContext(Ctx);

const NAV_GROUPS = [
  { label: "Vue d'ensemble", items: [["home", "Accueil", "home"], ["project", "Projets", "project"]] },
  { label: "Données", items: [["source", "Sources", "source"], ["table", "Tables", "table"]] },
  { label: "Requêtes", items: [["sql", "Éditeur SQL", "sql"], ["search", "Recherche", "search"], ["chart", "Graphiques", "chart"]] },
  { label: "Catalogue", items: [["schema", "Schéma", "schema"], ["logs", "Observabilité", "logs"]] },
  { label: "Trust Layer", items: [["trust", "Trust Layer", "trust"]] },
];

const EMPTY_CAT = { sources: [], tables: [], relations: [] };

export default function App() {
  const [catalog, setCatalog] = useState(EMPTY_CAT);
  const [health, setHealth] = useState(null);
  const [live, setLive] = useState(false);
  const [view, setView] = useState("home");
  const [queryLog, setQueryLog] = useState(() => LS.get("log", []));
  const [collapsed, setCollapsed] = useState(false);
  const [searchTerm, setSearchTerm] = useState("");

  const refreshCatalog = useCallback(async () => {
    try {
      const c = await api.catalog();
      setCatalog(c || EMPTY_CAT);
      setLive((c.sources?.length || 0) > 0 || (c.tables?.length || 0) > 0);
    } catch { /* ignore */ }
  }, []);

  const refreshHealth = useCallback(async () => {
    try { setHealth(await api.health()); } catch { /* ignore */ }
  }, []);

  const logQuery = useCallback((sql, ms, rows, ok) => {
    const e = { t: Date.now(), sql: String(sql).slice(0, 500), ms, rows, ok };
    const next = [e, ...queryLog].slice(0, 200);
    setQueryLog(next);
    LS.set("log", next);
  }, [queryLog]);

  useEffect(() => {
    refreshCatalog();
    refreshHealth();
    const t = setInterval(() => { refreshCatalog(); refreshHealth(); }, 8000);
    return () => clearInterval(t);
  }, [refreshCatalog, refreshHealth]);

  const value = {
    catalog, live, health, view, setView, queryLog, logQuery,
    refreshCatalog, refreshHealth, collapsed, setCollapsed, searchTerm, setSearchTerm,
    clearLog: () => { setQueryLog([]); LS.set("log", []); },
  };

  const renderView = () => {
    switch (view) {
      case "project": return <Projects />;
      case "source": return <Sources />;
      case "table": return <Tables />;
      case "sql": return <SqlEditor />;
      case "search": return <Search />;
      case "chart": return <Chart />;
      case "schema": return <Schema />;
      case "logs": return <Logs />;
      case "trust": return <Trust />;
      default: return <Home />;
    }
  };

  return (
    <Ctx.Provider value={value}>
      <div className="app">
        <aside className={"sidebar" + (collapsed ? " collapsed" : "")}>
          <div className="sidebar-brand">
            <Icon name="database" />
            <span style={{ display: "flex", flexDirection: "column", lineHeight: 1.15, minWidth: 0 }}>
              <b>BDATA</b>
              <span className={"mode" + (live ? " live" : "")}>{live ? "live" : "démo"}</span>
            </span>
          </div>
          <nav className="nav">
            {NAV_GROUPS.map((g) => (
              <div className="nav-group" key={g.label}>
                {g.label && <div className="nav-group-label">{g.label}</div>}
                {g.items.map(([k, label, icon]) => (
                  <button
                    key={k}
                    className={"navitem" + (view === k ? " active" : "")}
                    data-tooltip={label}
                    onClick={() => setView(k)}
                  >
                    <Icon name={icon} />
                    <span className="nav-label">{label}</span>
                  </button>
                ))}
              </div>
            ))}
          </nav>
          <div className="sidebar-foot">
            <b>BDATA</b>
            fédération de bases de données
          </div>
        </aside>

        <div className="main">
          <div className="topbar">
            <button className="iconbtn" onClick={() => setCollapsed((c) => !c)} title="Réduire le menu">
              <Icon name="menu" />
            </button>
            <div className="brand">
              <Icon name="database" />
              <span>BDATA</span>
              <span className="tag">fédération</span>
            </div>
            <div className="spacer" />
            <div className="search">
              <Icon name="search" />
              <input
                placeholder="Rechercher…"
                value={searchTerm}
                onChange={(e) => setSearchTerm(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") { setSearchTerm(e.target.value); setView("search"); }
                }}
              />
            </div>
            <div className={"livechip" + (live ? "" : " off")} title={live ? "moteur live" : "mode démo"}>
              <span className="dot" />
              {live ? "live" : "démo"}
            </div>
            <div className="actions">
              <div className="avatar" title={health ? `${health.sources?.length || 0} sources` : ""}>BD</div>
            </div>
          </div>
          <div className="content">
            {!live && (
              <div className="banner info">
                Mode démo — aucune source connectée. Ajoute une source dans <b>Sources</b> pour agrandir
                le catalogue, ou lance le serveur avec un moteur pour voir les données.
              </div>
            )}
            {renderView()}
          </div>
        </div>
      </div>
    </Ctx.Provider>
  );
}
