import React from "react";
import { Icon } from "../components/Icons.jsx";

const FEATURES = [
  { icon: "key", t: "Provenance", d: "Origine et ligne de chaque donnée, avec sa source et sa transformée." },
  { icon: "alert", t: "Contradictions", d: "Détecte les conflits entre sources et les valeurs incohérentes." },
  { icon: "trust", t: "Contrats", d: "Contrats de données (schéma, nullabilité, domaines) et conformité." },
  { icon: "schema", t: "Jointures & liens", d: "Relations inférées et chemins entre tables pour l'analyse." },
  { icon: "search", t: "Pourquoi (why)", d: "Explique l'origine d'une valeur ou d'une anomalie." },
  { icon: "chart", t: "Time Travel", d: "Revenir à un état passé (selon une infra horodatée)." },
];

export default function Trust() {
  return (
    <div>
      <div className="view-head">
        <h2>Trust Layer</h2>
        <span className="sub">provenance, cohérence et contrôle des données fédérées</span>
      </div>
      <div className="tiles">
        {FEATURES.map((f, i) => (
          <div className="tile" key={i}>
            <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 6 }}>
              <Icon name={f.icon} color="var(--green)" />
              <span style={{ fontWeight: 600 }}>{f.t}</span>
            </div>
            <div className="l" style={{ fontSize: 12.5, color: "var(--muted)" }}>{f.d}</div>
          </div>
        ))}
      </div>
      <div className="banner info" style={{ marginTop: 8 }}>
        Le Trust Layer est majoritairement de la logique (Python/moteur). Time Travel dépend d'une
        infra horodatée et le langage naturel de modèles externes — non activés ici par défaut.
      </div>
    </div>
  );
}
