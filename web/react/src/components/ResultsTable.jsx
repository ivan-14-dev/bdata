import React, { useRef, useState } from "react";
import { api, downloadCSV } from "../api.js";
import { Icon } from "./Icons.jsx";

export default function ResultsTable({
  columns = [],
  rows = [],
  types = null,
  sort = null,
  onSort = null,
  writable = null,
  total = null,
  ms = null,
  emptyText = "Aucune ligne.",
  maxHeight = null,
}) {
  const [editing, setEditing] = useState(null); // {r, c}
  const [editVal, setEditVal] = useState("");
  const skipBlur = useRef(false);

  const idIdx = writable ? columns.indexOf(writable.idCol) : -1;
  const del = !!(writable && idIdx >= 0);

  const startEdit = (ri, ci) => {
    skipBlur.current = false;
    setEditing({ r: ri, c: ci });
    setEditVal(rows[ri][ci] == null ? "" : String(rows[ri][ci]));
  };

  const commit = () => {
    const e = editing;
    if (!e || !writable) return;
    if (skipBlur.current) { skipBlur.current = false; setEditing(null); return; }
    const r = rows[e.r];
    const col = columns[e.c];
    setEditing(null);
    writable
      .onUpdate(writable.alias, writable.table, col, editVal, r[idIdx])
      .catch((err) => window.alert("Échec de l'écriture : " + err.message));
  };

  const cancel = () => { skipBlur.current = false; setEditing(null); };

  const doSort = (col) => { if (onSort) onSort(col); };

  const copyCsv = () => {
    if (navigator.clipboard) navigator.clipboard.writeText(api.toCSV(columns, rows));
  };

  return (
    <div>
      <div className="toolbar">
        <span className="rowcount">
          {total != null && total !== rows.length
            ? `${rows.length} / ${total} ligne(s)`
            : `${rows.length} ligne(s)`}
        </span>
        {ms != null && <span className="rowcount">· {ms} ms</span>}
        <div className="spacer" />
        <button className="chip" onClick={() => downloadCSV(columns, rows)}>
          <Icon name="download" size={12} style={{ verticalAlign: -2, marginRight: 4 }} /> CSV
        </button>
        <button className="chip" onClick={copyCsv}>Copier</button>
      </div>
      <div className="result" style={maxHeight ? { maxHeight } : undefined}>
        <table className="grid">
          <thead>
            <tr>
              {del && <th />}
              {columns.map((c) => (
                <th
                  key={c}
                  className={onSort ? "sortable" : ""}
                  onClick={onSort ? () => doSort(c) : undefined}
                >
                  {c}
                  {types && types[c] && <span className="ty">{types[c]}</span>}
                  {sort && sort.col === c && (sort.dir === "ASC" ? " ▲" : " ▼")}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.length === 0 && (
              <tr>
                <td colSpan={columns.length + (del ? 1 : 0)} className="muted" style={{ padding: 18 }}>
                  {emptyText}
                </td>
              </tr>
            )}
            {rows.map((r, ri) => (
              <tr key={ri}>
                {del && (
                  <td>
                    <button
                      className="chip danger"
                      title="Supprimer la ligne"
                      onClick={() => writable.onDelete(r[idIdx])}
                    >
                      <Icon name="trash" size={12} style={{ verticalAlign: -2 }} />
                    </button>
                  </td>
                )}
                {columns.map((c, ci) => {
                  const editable = !!(writable && idIdx >= 0 && ci !== idIdx);
                  const isEditing = editing && editing.r === ri && editing.c === ci;
                  return (
                    <td
                      key={c}
                      className={editable ? "editable" : ""}
                      onDoubleClick={editable ? () => startEdit(ri, ci) : undefined}
                      title={editable ? "double-clic pour éditer" : undefined}
                    >
                      {isEditing ? (
                        <input
                          autoFocus
                          value={editVal}
                          onChange={(e) => setEditVal(e.target.value)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") { skipBlur.current = true; commit(); }
                            else if (e.key === "Escape") { skipBlur.current = true; cancel(); }
                          }}
                          onBlur={() => commit()}
                          style={{
                            width: "100%",
                            background: "#0b0f19",
                            border: "1px solid var(--green)",
                            color: "var(--ink)",
                            fontFamily: "var(--mono)",
                            padding: "2px 6px",
                          }}
                        />
                      ) : r[ci] == null ? "" : String(r[ci])}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
