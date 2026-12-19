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

## Phase 6 — BDATA Trust Layer (signature différenciante)

> Au-delà de la connexion des sources, BDATA devient une **carte intelligente et
> vérifiable** des données : il explique comment elles sont reliées, vérifie leur
> cohérence, montre leur origine, et permet de les analyser sans perdre le lien
> avec les sources. C'est le positionnement « **Supabase universel des données,
> avec compréhension, traçabilité et vérification intégrées** ».

Cette phase arrive **après** les fondations dont elle dépend (catalogue,
qualité, relations, lineage, pipelines, extraction documents). Les 4 premières
sont la priorité recommandée ; elles forment, réunies, le *Trust Layer*.

| Lot | Périmètre | Effort | Dépend de | Valid. |
|---|---|---|---|---|
| **1. Graphe universel + relations explicables** | Graphe reliant entités (clients, commandes, factures, documents…) à travers les sources ; exploration depuis n'importe quel nœud | L | relations inférées ✅, rapprochement auto (Ph.2/4), sémantique (Ph.4) | 🟢 |
| **2. Provenance complète (« passeport » de la donnée)** | Remonter chaque valeur jusqu'à sa source + transformations appliquées + usages (vues, graphiques) | L | lineage ✅ (étendu au niveau valeur), pipelines ✅ | 🟢 |
| **3. Détection des contradictions** | Repérer les valeurs en conflit entre sources (adresse, montant, statut…), source prioritaire, résolution assistée | L | rapprochement auto, qualité (Ph.1) | 🟢 |
| **4. Mode simulation (what-if)** | Espace temporaire : appliquer une transformation (ex. +5 % prix), comparer aux données réelles, sans toucher aux sources | L | pipelines ✅ | 🟢 |
| **5. Jointures expliquées & justifiées** | Pour chaque relation : % correspondances, unicité, collisions, cohérence dans le temps, score de confiance | M | relations ✅, qualité (Ph.1) | 🟢 |
| **6. Bouton « Pourquoi ce résultat ? »** | Explication en langage clair : sources utilisées, lignes exclues et pourquoi, conversions, jointures, hypothèses | M | plan d'exécution (Ph.3), lineage ✅ | 🟢 |
| **7. Moteur de rapprochement automatique** | Proposer que `customer_id`/`client_id`/`id_client` sont le même concept (avec confiance, risques, non-correspondances) ; **jamais de fusion sans validation** | L | qualité (Ph.1), sémantique (Ph.4) | 🟢 |
| **8. Données comme contrats vérifiables** | Règles métier par source (facture = id + client + date + montant>0 + devise valide) vérifiées à chaque import ; score qualité (complétude/exactitude/fraîcheur/cohérence) | M | qualité (Ph.1), import (Ph.2) | 🟢 |
| **9. Données vivantes (3 états)** | Original → nettoyé → interprété (enrichi par relations/extraction), avec retour toujours possible à la source | L | extraction documents (Ph.4), pipelines ✅ | 🟢 |
| **10. Time Travel universel** | Reconstituer l'état des données à une date (versions de fichiers/tables, anciennes valeurs, graphiques d'alors) | XL | versioning des données (nouveau), snapshots catalogue ✅ | 🟡 |
| **11. Data Room sécurisé** | Analyse contrôlée : pas de copie définitive, masquage de colonnes sensibles, anonymisation, export limité, tout tracé | L | RBAC ✅, UI membres (Ph.3), masquage (nouveau) | 🟢 |
| **12. Mode offline & portable** | Fonctionnement 100 % local, Docker, secrets locaux, synchronisation différée | M | — (indépendant) | 🟡 (docker) |
| **13. Langage naturel contrôlé** | Question en français → sources + relation + requête générée **visible et modifiable** (jamais de boîte noire) | L | couche IA (bdata-ee) | 🔴 (modèle LLM) |

### Où les ajouter (placement vérifié)

Certaines briques **étendent des phases antérieures** plutôt que d'attendre la
Phase 6 — à faire au passage :

- **Jointures expliquées (5)** et **contrats/qualité (8)** → étendent la
  **qualité des données (Phase 1)** et les relations du catalogue.
- **Rapprochement automatique (7)** → s'appuie sur les stats (Phase 1) et la
  **sémantique (Phase 4)** ; c'est le socle du **graphe (1)** et des
  **contradictions (3)**, donc à livrer juste avant eux.
- **Provenance (2)** et **« Pourquoi ce résultat ? » (6)** → prolongent le
  **lineage** (déjà ✅ au niveau vue) et le **plan d'exécution (Phase 3)**.
- **Données vivantes (9)** → dépend de l'**extraction documents (Phase 4)**.
- **Mode offline/Docker (12)** → **indépendant**, peut être avancé dès la Phase 1
  (packaging) sans rien attendre.
- **Data Room (11)** → se greffe sur le **RBAC** ✅ et l'**UI membres (Phase 3)**,
  plus un nouveau module de masquage/anonymisation.
- **Time Travel (10)** → le plus lourd : nécessite un **versioning des données**
  (pas seulement des snapshots de catalogue) ; à planifier en dernier.
- **Langage naturel (13)** → dépend de la **couche IA** de `bdata-ee` ; hors
  open core, non validable sans modèle.

Les quatre lots **1–4** réunis constituent la signature **BDATA Trust Layer**
(graphe + provenance + contradictions + simulation), à privilégier pour
l'identité du produit.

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
5. **Jalon « Trust Layer »** (Phase 6) : la signature différenciante — graphe
   universel, provenance, détection des contradictions, simulation, puis les
   compléments (rapprochement auto, jointures expliquées, contrats, données
   vivantes, Data Room, Time Travel, langage naturel).

**Briques repositionnables** (à avancer sans attendre leur jalon, car peu ou pas
dépendantes) : le **mode offline/Docker** (Phase 6-12) peut se faire dès le
Jalon 1 ; les **jointures expliquées** et **contrats/qualité** (Phase 6-5/8)
sont de petites extensions de la qualité des données du Jalon 1.

## Principe de validation (maintenu pour chaque lot)

Chaque lot est livré avec ses tests et, pour les sources, un test d'intégration
**gated** (activé en CI avec un service, comme MongoDB/PostgreSQL aujourd'hui).
Rien de critique pour la correction (ex. traduction de requêtes) n'est publié
sans validation réelle ; ce qui exige un compte/driver externe est livré prêt à
être validé dès que l'accès existe.
