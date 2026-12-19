import React, { useMemo, useState } from "react";
import { api } from "../api.js";

function ChartSVG({ rows, columns, xCol, yCol, type }) {
  const xi = columns.indexOf(xCol);
  const yi = columns.indexOf(yCol);
  if (xi < 0 || yi < 0 || rows.length === 0) return <div className="msg">Choisis des axes.</div>;
  const xs = rows.map((r) => r[xi]);
  const ys = rows.map((r) => Number(r[yi]) || 0);
  const max = Math.max(1, ...ys);
  const w = 640, h = 320, pad = 44;
  const iw = w - pad * 2, ih = h - pad * 2;
  const step = xs.length > 1 ? iw / (xs.length - 1) : 0;
  const xAt = (i) => pad + (xs.length > 1 ? i * step : iw / 2);
  const yAt = (v) => pad + ih - (v / max) * ih;

  if (type === "line") {
    const pts = ys.map((v, i) => `${xAt(i)},${yAt(v)}`).join(" ");
    return (
      <svg viewBox={`0 0 ${w} ${h}`} style={{ width: "100%", height: "auto" }}>
        <line x1={pad} y1={pad + ih} x2={pad + iw} y2={pad + ih} stroke="var(--line)" />
        <line x1={pad} y1={pad} x2={pad} y2={pad + ih} stroke="var(--line)" />
        <polyline points={pts} fill="none" stroke="var(--green)" strokeWidth="2" />
        {ys.map((v, i) => <circle key={i} cx={xAt(i)} cy={yAt(v)} r="3" fill="var(--green)" />)}
      </svg>
    );
  }
  const bw = Math.max(2, iw / Math.max(1, xs.length) - 2);
  return (
    <svg viewBox={`0 0 ${w} ${h}`} style={{ width: "100%", height: "auto" }}>
      <line x1={pad} y1={pad + ih} x2={pad + iw} y2={pad + ih} stroke="var(--line)" />
      <line x1={pad} y1={pad} x2={pad} y2={pad + ih} stroke="var(--line)" />
      {ys.map((v, i) => {
        const bh = (v / max) * ih;
        return <rect key={i} x={xAt(i) - bw / 2} y={pad + ih - bh} width={bw} height={bh} fill="var(--green)" />;
      })}
      {xs.map((x, i) => (
        <text key={i} x={xAt(i)} y={pad + ih + 16} fontSize={9} fill="var(--muted)" textAnchor="middle">{String(x).slice(0, 10)}</text>
      ))}
    </svg>
  );
}

export default function Chart() {
  const [sql, setSql] = useState("SELECT date, amount FROM <table> LIMIT 200");
  const [res, setRes] = useState(null);
  const [err, setErr] = useState("");
  const [type, setType] = useState("bar");
  const [xCol, setXCol] = useState("");
  const [yCol, setYCol] = useState("");

  const run = async () => {
    const q = sql.trim().replace(/;+\s*$/, "");
    if (!q) return;
    setErr("");
    try {
      const j = await api.query(q);
      setRes({ columns: j.columns || [], rows: j.rows || [] });
      const cols = j.columns || [];
      const numeric = cols.filter((c) => {
        if (!res || res.rows.length === 0) return true;
        const i = cols.indexOf(c);
        return typeof res.rows[0][i] === "number";
      });
      setXCol(cols[0] || "");
      setYCol(numeric[0] || cols[1] || "");
    } catch (e) { setErr(e.message); setRes(null); }
  };

  const numeric = useMemo(() => {
    if (!res) return [];
    return res.columns.filter((c) => {
      const i = res.columns.indexOf(c);
      return res.rows.length === 0 || typeof res.rows[0][i] === "number";
    });
  }, [res]);

  return (
    <div>
      <div className="view-head">
        <h2>Graphiques</h2>
        <span className="sub">visualiser le résultat d'une requête</span>
      </div>
      <div className="sqlwrap">
        <textarea className="sqlinput" value={sql} onChange={(e) => setSql(e.target.value)} placeholder="SELECT …" spellCheck={false} />
        <div className="sqlbar">
          <button className="run" onClick={run}>Tracer</button>
          {res && res.columns.length > 0 && (
            <div style={{ display: "flex", gap: 8, alignItems: "center", flexWrap: "wrap", fontSize: 12, color: "var(--muted)" }}>
              <select value={type} onChange={(e) => setType(e.target.value)}>
                <option value="bar">barres</option>
                <option value="line">ligne</option>
              </select>
              <select value={xCol} onChange={(e) => setXCol(e.target.value)}>
                {res.columns.map((c) => <option key={c}>{c}</option>)}
              </select>
              <select value={yCol} onChange={(e) => setYCol(e.target.value)}>
                {numeric.map((c) => <option key={c}>{c}</option>)}
              </select>
            </div>
          )}
        </div>
        {err && <div className="msg err">{err}</div>}
        {res && res.columns.length === 0 && <div className="msg">(ok · {res.rows.length} lignes)</div>}
        {res && res.columns.length > 0 && xCol !== "" && yCol !== "" && (
          <div className="card2" style={{ padding: 14 }}>
            <ChartSVG rows={res.rows} columns={res.columns} xCol={xCol} yCol={yCol} type={type} />
          </div>
        )}
      </div>
    </div>
  );
}
