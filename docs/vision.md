# BDATA — Vision : plateforme open source universelle de données

> Ce document décrit la **vision produit** de BDATA. Chaque capacité est
> annotée selon son état réel aujourd'hui :
> **✅ livré** · **🟡 partiel** · **⏳ planifié**.
> Il sert à la fois de présentation et de feuille de route. Pour l'état
> technique détaillé, voir [ROADMAP.md](../ROADMAP.md).

## 1. Vision générale

BDATA est une plateforme open source de **fédération, de transformation et
d'analyse** des données. Elle permet de connecter des bases de données, des
fichiers, des APIs, des documents et des flux, puis de les exploiter dans une
interface unique — **sans devoir systématiquement déplacer les données dans une
seule base**.

L'utilisateur peut : importer des données, connecter des sources externes,
consulter des tables et des fichiers, modifier des données, croiser plusieurs
types de données, lancer des requêtes SQL, créer des graphiques, construire des
tableaux de bord, exporter les résultats, et suivre la qualité, les
performances et l'historique des opérations.

## 2. Organisation visuelle (inspirée de Supabase, identité propre)

Barre latérale cible :

```
VUE D'ENSEMBLE                 ✅ Accueil
DONNÉES
  Table Editor                 ✅  | Excel Viewer 🟡 | Fichiers ⏳
  Importer / Exporter          🟡 (export) / ⏳ (assistant d'import)
REQUÊTES
  SQL Editor ✅ | Historique ✅ | Vues sauvegardées ✅ | Pipelines ✅
VISUALISATION
  Graphiques ✅ | Tableaux de bord ⏳ | Modèles ⏳
CATALOGUE
  Sources ✅ | Schéma ✅ | Relations ✅ | Qualité des données 🟡
OBSERVABILITÉ
  Santé des connexions ✅ | Performances ✅ | Journal d'audit ✅
CONFIGURATION
  Membres et rôles 🟡 | API ✅ | Secrets ✅ | Paramètres du projet 🟡
```

## 3. Gestion des projets — 🟡

Chaque projet est un espace **isolé** (ses sources, requêtes, vues, droits,
historique). ✅ Les projets regroupent plusieurs bases, se sauvegardent et se
rechargent ; l'isolation par propriétaire est en place. ⏳ Restent : fichiers,
graphiques, tableaux de bord et membres attachés au projet.

## 4. Connexion à tous les types de sources

- **Bases relationnelles** : PostgreSQL ✅, SQLite ✅ ; MySQL/MariaDB, SQL
  Server, Oracle, DuckDB, Snowflake, BigQuery ⏳.
- **NoSQL & moteurs spécialisés** : MongoDB ✅, Redis ✅, Elasticsearch ✅ ;
  Cassandra et autres ⏳.
- **Fichiers** : CSV ✅, TSV 🟡, Parquet ✅, JSON ✅, NDJSON ✅, Excel ✅ ;
  XML, YAML, Avro, archives ZIP ⏳.
- **APIs & flux** : REST, GraphQL, webhooks, Kafka, flux d'événements, IoT ⏳.
- **Documents & médias** : PDF, Word, PowerPoint, emails, images, audio,
  vidéos ⏳ (à analyser/extraire avant croisement).

> Architecture fondée sur des **connecteurs** ✅ : ajouter un connecteur =
> implémenter le trait `Connector` (nom, list_tables, scan).

## 5. Modèle universel de données — 🟡

- **Données originales** ✅ : chaque source reste interrogeable dans son format.
- **Données normalisées** ✅ : représentation Arrow typée commune.
- **Données extraites** ⏳ (documents : texte, dates, montants, noms, emails…).
- **Données sémantiques** ⏳ (comprendre qu'un champ est « un client », « une
  facture »…, pour croiser des colonnes de noms différents mais de sens proche).

## 6. Croisement des données

- Par **identifiant / date / géographie** ✅ (via SQL JOIN fédéré).
- Par **texte** (relier un PDF à une base via n° de facture) ⏳.
- **Sémantique** (rechercher par le sens : « factures en retard » →
  « impayée », « échéance dépassée »…) ⏳.

> Une **recherche avancée cross-sources** ✅ existe déjà (chaque colonne castée
> en texte, toutes sources confondues).

## 7. Catalogue et schéma global — ✅ / 🟡

Le catalogue est la carte des données du projet : tables, colonnes, types,
relations inférées, statistiques (lignes, nulls, distinct) ✅, snapshots
historiques ✅, lineage des vues ✅. ⏳ Restent : fiche de colonne enrichie
(provenance, correspondances cross-sources, validité %), relations proposées à
accepter/refuser, et qualité par colonne.

## 8. Excel Viewer / Modifier — 🟡

- **Viewer** 🟡 : les fichiers Excel se connectent et se consultent (tri,
  filtres) via le connecteur et l'éditeur de table.
- **Modifier** 🟡 : l'éditeur de table modifie/insère/supprime lignes et
  colonnes **sur les sources inscriptibles (SQLite/PostgreSQL)**. L'édition
  directe d'un classeur Excel (feuilles, nettoyage, dédoublonnage, versions)
  reste ⏳.

## 9. Assistant d'importation — ⏳

L'ajout de source ✅ existe (connexion + chargement auto des tables). Un
assistant multi-étapes (sélection → prévisualisation → transformation →
destination → rapport) reste à construire.

## 10. SQL Editor universel — ✅

Croise plusieurs sources dans **une** requête ; exécuter, formater, sauvegarder,
historique, créer une vue, exporter, snippets, ⌘/Ctrl+Entrée ✅. « Interrompre »
et « expliquer le plan » (EXPLAIN affiché) ⏳.

## 11. Moteur de fédération — ✅ / 🟡

Plan d'exécution construit automatiquement (Apache DataFusion) ✅ : sources
identifiées, permissions vérifiées, filtres poussés aux sources compatibles,
lecture en streaming, jointures, agrégations. L'**affichage** du plan à
l'utilisateur (EXPLAIN visuel) reste ⏳.

## 12. Pipelines de données — ✅ / ⏳

Pipelines déclaratifs ✅ (filter, select, rename, cast, compute, aggregate,
sort, limit, join) compilés en SQL, exécutables, matérialisables en vue,
exportables. Le **constructeur visuel** (nœuds glissés-déposés) et l'exécution
planifiée restent ⏳.

## 13. Graphiques et tableaux de bord — 🟡

Graphiques depuis une requête (barres, courbes) ✅. Les types étendus (secteurs,
aires, heatmap, carte, KPI, tableau croisé) et les **tableaux de bord**
multi-widgets (disposition, filtres croisés, partage lecture seule,
rafraîchissement) restent ⏳.

## 14. Exportation — 🟡

Export CSV, JSON, Parquet, Excel ✅. PDF, PNG/SVG de graphiques, Excel
multi-feuilles, ZIP de tableau de bord ⏳.

## 15. API externe — ✅

API REST déployable : requêtes, catalogue, santé, vues, pipelines, sources,
écritures, métriques, audit. Clés API limitables par **rôle** et par
**source** (RBAC par ressource) ✅. Limites par table/vue/volume/débit ⏳.

## 16. Sécurité et permissions — ✅ / 🟡

Sources en **lecture seule par défaut** ✅ ; écritures derrière une bascule
explicite ✅ ; clés hachées, création/révocation, isolation par propriétaire,
secrets `env:`, journal d'audit ✅. Les **rôles nommés** (Administrateur /
Analyste / Lecteur) et une **UI de gestion des membres** restent 🟡/⏳ (le socle
`read`/`write`/`admin` + périmètre existe).

## 17. Observabilité et qualité — ✅ / 🟡

Journal des requêtes + temps d'exécution ✅, santé des connexions ✅, audit ✅.
La **qualité des données** (taux de nulls ✅ via stats ; doublons, valeurs
invalides, fraîcheur, confiance de correspondance) reste 🟡/⏳.

## 18. Parcours complet (cible)

Créer un projet → ajouter des sources → connecter base/fichier/API/document →
découvrir les schémas → normaliser les types → détecter les relations → valider
les correspondances → consulter → nettoyer → requête fédérée → vue/pipeline →
graphiques → tableau de bord → export → suivi des performances et de
l'historique.

## 19. Positionnement final

BDATA est une plateforme open source **universelle** qui connecte bases,
fichiers, APIs, documents et flux, les rend compréhensibles dans un catalogue
commun, puis permet de les croiser avec SQL, des pipelines, des graphiques et
des tableaux de bord.

**Différence clé avec Supabase :** Supabase organise un backend autour d'**une**
base de données ; BDATA organise **plusieurs** bases, fichiers, documents et
APIs autour d'un **moteur de fédération unique**.

## 20. Data Twin & Trust Layer — positionnement différenciant ⏳

BDATA ne se contente pas de connecter les sources : il construit un **jumeau
vivant des données**, une représentation globale, vérifiable et compréhensible
du paysage de données du projet.

Le *Data Twin* repose sur quatre piliers (le **Trust Layer**) :

- **Graphe universel** — entités (clients, commandes, factures, documents…)
  reliées à travers toutes les sources, explorable depuis n'importe quel nœud.
- **Provenance par valeur** — chaque valeur remonte à sa source, avec les
  transformations appliquées et les usages (vues, graphiques).
- **Détection des contradictions** — valeurs en conflit entre sources (adresse,
  montant, statut…), source prioritaire et résolution assistée.
- **Mode simulation (what-if)** — espace temporaire pour appliquer une
  transformation (ex. +5 % prix) et la comparer aux données réelles, sans toucher
  aux sources.

Compléments du Trust Layer : jointures expliquées avec score de confiance,
bouton « Pourquoi ce résultat ? », rapprochement automatique des colonnes
équivalentes, contrats de données vérifiables, données vivantes (3 états :
original → nettoyé → interprété), Data Room sécurisé, Time Travel universel,
mode offline/Docker et langage naturel contrôlé (reposant sur `bdata-ee`).

**Différence clé :** la plupart des plateformes déplacent ou copient les données.
BDATA les laisse en place et en déduit une carte intelligente — compréhension,
traçabilité et vérification intégrées au moteur de fédération.
