# BDATA — Planning d'implémentation

Plan pour amener les capacités **🟡 partielles** et **⏳ planifiées** de la
[vision](vision.md) à l'état **✅ livré**. Organisé en phases par impact et
dépendances. Pour chaque lot : périmètre, effort indicatif, dépendances, et
**mode de validation** (ce qui compte le plus ici, car certaines briques ne se
valident qu'avec des services/identifiants externes).

**Échelle d'effort** (effort de développement, pas de durée calendaire) :
S ≤ ½ j · M = 1–2 j · L = 3–5 j · XL > 1 semaine.

**Validation** : 🟢 testable localement + CI · 🟡 CI seulement (service requis) ·
🔴 nécessite identifiants/infra externes (non validable sans accès).

---

## Phase 1 — Fondations rapides (fort impact, faible risque, validable)

| Lot | Périmètre | Effort | Dép. | Valid. |
|---|---|---|---|---|
| **DuckDB** connecteur | Connecteur embarqué (même modèle que SQLite), pushdown + types | M | — | 🟢 |
| **MySQL/MariaDB** connecteur | Trait `Connector`, mapping de types, pushdown SQL | M | — | 🟡 (service CI MySQL) |
| **Rôles nommés** | `analyste`/`lecteur`/`admin` comme alias de read/write/admin ; mapping + doc | S | RBAC existant | 🟢 |
| **Qualité des données** | Étendre `column_stats` : % remplissage, valeurs invalides (par type), min/max/outliers, fraîcheur (si colonne date) ; endpoint `/api/quality` + section dashboard | M | catalogue/stats | 🟢 |
| **Export PDF/PNG/SVG** | Export d'un graphique (PNG/SVG) et d'un tableau de bord (PDF) ; Excel multi-feuilles | M | graphiques | 🟡 (rendu headless) |

*Pourquoi d'abord :* ces lots réutilisent l'existant, se valident ici ou en CI,
et complètent des 🟡 déjà entamés.

---

## Phase 2 — Nouvelles familles de sources

| Lot | Périmètre | Effort | Dép. | Valid. |
|---|---|---|---|---|
| **Connecteur API REST** | Config (URL, auth, pagination, chemin JSON→lignes) ; une réponse JSON devient une table ; **débloque la famille APIs/flux** | L | — | 🟢 (serveur mock local) |
| **Connecteur GraphQL** | Requête GraphQL → table (réutilise la couche REST) | M | REST | 🟢 (mock) |
| **Assistant d'import multi-étapes** | UI : sélection → prévisualisation → transformation (réutilise les primitives Pipeline) → destination → rapport | L | Pipelines ✅ | 🟢 |
| **Connecteurs entreprise** | SQL Server, Oracle, Snowflake, BigQuery | L/ea | — | 🔴 (drivers + identifiants) |
| **Cassandra** | Connecteur clé-colonne | L | — | 🟡/🔴 |

*Note validation :* le connecteur REST se teste contre un petit serveur mock
local ; Oracle/Snowflake/BigQuery exigent des comptes/drivers — à livrer avec
tests d'intégration **gated** (comme Mongo/PG) activés quand les identifiants
existent.

---

## Phase 3 — Profondeur plateforme / UX

| Lot | Périmètre | Effort | Dép. | Valid. |
|---|---|---|---|---|
| **Tableaux de bord multi-widgets** | Grille de graphiques, disposition (déplacer/redimensionner), filtres globaux + filtres croisés au clic, sauvegarde, partage lecture seule, rafraîchissement | L | graphiques | 🟢 (émulateur d'artefact) |
| **Affichage du plan d'exécution** | Surfacer `EXPLAIN` DataFusion dans le SQL Editor (sources, pushdown, jointures, lignes estimées) | M | moteur | 🟢 |
| **Constructeur visuel de pipelines** | UI nœuds (glisser-déposer) au-dessus de `Pipeline` ; aperçu par étape | L | Pipelines ✅ | 🟢 (émulateur) |
| **Projets complets** | Rattacher fichiers, graphiques, tableaux de bord et membres à un projet | M | projets ✅ | 🟢 |
| **UI de gestion des membres** | Page Membres & rôles (créer/lister/révoquer clés, assigner rôle + périmètre) au-dessus de `/api/keys` | M | RBAC ✅ | 🟢 |

---

## Phase 4 — Documents, médias, sémantique (gros chantiers exploratoires)

| Lot | Périmètre | Effort | Dép. | Valid. |
|---|---|---|---|---|
| **Extraction de documents** | PDF→tables/texte, Word, emails ; une pièce devient une table (texte, dates, montants, n° de facture…) ; **croisement par texte** | L | — | 🟢 (fichiers d'exemple) |
| **Médias** | Images/audio/vidéo : métadonnées extraites en table | M | extraction | 🟢 |
| **Excel Modifier complet** | Édition directe du classeur (feuilles, nettoyage, dédoublonnage, conversion de dates, versions) + réécriture `.xlsx` | L | Excel ✅ (lecture) | 🟢 |
| **Couche sémantique** | Embeddings + store vectoriel : comprendre le sens d'un champ, croisement et recherche par le sens | XL | extraction ; modèle d'embeddings | 🔴 (modèle/infra) |

---

## Phase 5 — Flux temps réel

| Lot | Périmètre | Effort | Dép. | Valid. |
|---|---|---|---|---|
| **Webhooks** | Réception d'événements → table append-only | M | API REST | 🟢 |
| **Kafka / flux d'événements / IoT** | Ingestion continue d'un flux dans une table | L | webhooks | 🟡 (broker) |

*Note :* le temps réel est un paradigme différent (ingestion continue) ; à
cadrer séparément du modèle requête-à-la-demande actuel.

---

## Ordre recommandé et jalons

1. **Jalon « sources + socle »** (Phase 1 + connecteur REST de Phase 2) :
   DuckDB, MySQL, rôles nommés, qualité des données, export PNG/PDF, connecteur
   REST. → BDATA couvre bien plus de sources et complète les 🟡.
2. **Jalon « plateforme »** (Phase 3) : tableaux de bord, plan d'exécution,
   constructeur de pipelines, projets complets, UI membres. → l'expérience
   « Studio » devient complète.
3. **Jalon « documents »** (Phase 4, hors sémantique) : extraction PDF/Word,
   Excel Modifier, médias. → croisement document ↔ base.
4. **Jalon « sémantique + temps réel »** (reste de Phase 4 + Phase 5) : couche
   sémantique, Kafka/webhooks. → nécessite infra/modèles externes.

## Principe de validation (maintenu pour chaque lot)

Chaque lot est livré avec ses tests et, pour les sources, un test d'intégration
**gated** (activé en CI avec un service, comme MongoDB/PostgreSQL aujourd'hui).
Rien de critique pour la correction (ex. traduction de requêtes) n'est publié
sans validation réelle ; ce qui exige un compte/driver externe est livré prêt à
être validé dès que l'accès existe.
