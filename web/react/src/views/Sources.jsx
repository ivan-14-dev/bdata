import React, { useState } from "react";
import { api, LS } from "../api.js";
import { useCtx } from "../App.jsx";
import { Icon } from "../components/Icons.jsx";
import { colorFor } from "../util.js";

const SRC_FIELDS = {
  sqlite: ["path"], csv: ["path"], parquet: ["path"], json: ["path"], excel: ["path"], duckdb: ["path"],
  postgres: ["conninfo"], mysql: ["conninfo"], oracle: ["conninfo"], snowflake: ["conninfo"],
  bigquery: ["conninfo"], sqlserver: ["conninfo"],
  redis: ["url"], mongo: ["uri", "db"], elastic: ["base_url"],
  rest: ["base_url", "token"], graphql: ["url", "query", "root_path", "token"],
};

const PH = {
  path: "/path/to/file.db",
  conninfo: "host=..,port=..,database=..,user=..,password=..",
  url: "redis://host:6379/0",
  uri: "mongodb://host:27017",
  db: "mydb",
  base_url: "http://host:9200",
  token: "…",
  query: "{ … }",
  root_path: "/",
};

export default function Sources() {
  const { catalog, refreshCatalog } = useCtx();
  const [type, setType] = useState("sqlite");
  const [alias, setAlias] = useState("");
  const [fields, setFields] = useState({});
  const [msg, setMsg] = useState("");
  const sources = catalog.sources || [];

  const fieldsFor = (t) => SRC_FIELDS[t] || ["path"];
  const setField = (k, v) => setFields((f) => ({ ...f, [k]: v }));

  const add = async () => {
    if (!alias.trim()) { setMsg("alias requis"); return; }
    const body = { type, alias: alias.trim() };
    fieldsFor(type).forEach((f) => { if (fields[f] !== undefined && fields[f] !== "") body[f] = fields[f]; });
    setMsg("ajout…");
    try {
      await api.addSource(body);
      const cur = LS.get("projSources", []).filter((s) => s.alias !== body.alias).concat([body]);
      LS.set("projSources", cur);
      setAlias("");
      setFields({});
      setMsg("source ajoutée.");
      await refreshCatalog();
    } catch (e) { setMsg(e.message); }
  };

  const remove = async (a) => {
    if (!window.confirm(`Supprimer la source ${a} ?`)) return;
    try {
      await api.removeSource(a);
      LS.set("projSources", LS.get("projSources", []).filter((s) => s.alias !== a));
      await refreshCatalog();
    } catch (e) { window.alert(e.message); }
  };

  return (
    <div>
      <div className="view-head">
        <h2>Sources</h2>
        <span className="sub">connecter et retirer des bases de données fédérées</span>
      </div>

      <div className="card2" style={{ marginBottom: 18 }}>
        <div className="h"><Icon name="plus" /> Ajouter une source</div>
        <div className="addform" style={{ margin: 0 }}>
          <div className="f">
            type
            <select value={type} onChange={(e) => { setType(e.target.value); setFields({}); }}>
              {Object.keys(SRC_FIELDS).map((t) => <option key={t}>{t}</option>)}
            </select>
          </div>
          <div className="f">
            alias
            <input value={alias} placeholder="alias" onChange={(e) => setAlias(e.target.value)} />
          </div>
          {fieldsFor(type).map((f) => (
            <div className="f" key={f}>
              {f}
              <input value={fields[f] || ""} placeholder={PH[f] || f} onChange={(e) => setField(f, e.target.value)} />
            </div>
          ))}
          <button className="run" onClick={add}>Ajouter</button>
          <span className="msg" style={{ padding: 0 }}>{msg}</span>
        </div>
      </div>

      <h2 className="sec">Sources connectées ({sources.length})</h2>
      <div className="srcgrid">
        {sources.length === 0 && <div className="msg">Aucune source. Ajoute-en une ci-dessus.</div>}
        {sources.map((s) => {
          const col = colorFor(sources, s.alias);
          const tblCount = (catalog.tables || []).filter((t) => t.source === s.alias).length;
          return (
            <div className="srccard" key={s.alias}>
              <div className="h">
                <span className="dot" style={{ background: col }} />
                <span className="nm">{s.alias}</span>
                <span className="tag-pill" style={{ marginLeft: 8 }}>{s.type || type}</span>
                <button className="rm" onClick={() => remove(s.alias)} title="Supprimer">
                  <Icon name="trash" size={14} />
                </button>
              </div>
              <div className="tbl"><span>{tblCount} table(s)</span><span className="muted">{s.type || ""}</span></div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
