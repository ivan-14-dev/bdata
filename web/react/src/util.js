export const PALETTE = ["#3ecf8e", "#5b8cff", "#eab308", "#b08bff", "#e05b6a", "#22d3ee", "#f97316", "#a3e635"];

export function colorFor(sources, alias) {
  const i = (sources || []).findIndex((s) => s.alias === alias);
  return PALETTE[(i < 0 ? 0 : i) % PALETTE.length];
}

export function pksOf(table, catalog) {
  const s = new Set();
  (table.columns || []).forEach((c) => { if (c.name === "id") s.add(c.name); });
  (catalog.relations || []).forEach((r) => { if (r.to_view === table.view) s.add(r.to_col); });
  return s;
}

export function fksOf(table, catalog) {
  const s = new Set();
  (catalog.relations || []).forEach((r) => { if (r.from_view === table.view) s.add(r.from_col); });
  return s;
}

export function hasId(table) {
  return (table.columns || []).some((c) => c.name === "id");
}
