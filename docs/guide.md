# Guide d'utilisation de BDATA

BDATA se connecte à plusieurs bases de données à la fois et permet de
**croiser et manipuler** leurs données via un seul moteur. Le noyau est
en **Rust** (connecteurs + fédération sur Apache DataFusion) ; l'analyse
et l'IA sont en **Python** par-dessus.

- [Installation](#installation)
- [Démarrage rapide](#démarrage-rapide)
- [Connecteurs](#connecteurs)
- [Croiser plusieurs sources](#croiser-plusieurs-sources)
- [Interroger : chaînes ou DataFrames typés](#interroger)
- [Pushdown](#pushdown)
- [Écriture encadrée](#écriture-encadrée)
- [Vues sauvegardées](#vues-sauvegardées)
- [Démarrer depuis une config](#démarrer-depuis-une-config)
- [Exporter](#exporter)
- [CLI](#cli)
- [Explorateur visuel](#explorateur-visuel)
- [Étendre BDATA](#étendre-bdata)

## Installation

```bash
# Noyau Rust -> module Python `bdata`
pip install maturin
maturin develop -m crates/bdata-py/Cargo.toml

# Couche d'analyse Python (DataFrames)
pip install -e "python/[polars]"      # ou [pandas]
```

Le connecteur Postgres a besoin du driver libpq côté système ; le
connecteur Oracle (édition entreprise) du client OCI.

## Démarrage rapide

```python
import bdata
from bdata_analysis import to_polars

eng = bdata.Engine()
eng.add_sqlite("rh", "rh.db")
eng.add_csv("ventes", "ventes.csv")      # renvoie le nom de table (stem du fichier)
eng.load("rh", "clients")                # -> vue rh_clients
eng.load("ventes", "ventes")             # -> vue ventes_ventes

df = to_polars(eng,
    "SELECT c.nom, SUM(v.montant) AS total "
    "FROM rh_clients c JOIN ventes_ventes v ON c.id = v.client_id "
    "GROUP BY c.nom")
print(df)
```

Chaque source est enregistrée sous un **alias** ; chaque table chargée
devient la vue `alias_table`, interrogeable en SQL.

## Connecteurs

| Méthode | Source | Notes |
|---|---|---|
| `add_sqlite(alias, path)` | SQLite | |
| `add_postgres(alias, conninfo)` | PostgreSQL | `conninfo` libpq : `"host=... port=... user=... dbname=..."` |
| `add_csv(alias, path)` | CSV | schéma inféré ; renvoie le nom de table |
| `add_parquet(alias, path)` | Parquet | |
| `add_json(alias, path)` | NDJSON | un objet JSON par ligne |
| `add_excel(alias, path)` | Excel `.xlsx` | première feuille |
| `add_redis(alias, url)` | Redis | tables = clés HASH `table:*` (champs = colonnes, `id` = suffixe) |
| `add_mongo(alias, uri, db)` | MongoDB | tables = collections ; champs top-level = colonnes (type inféré) |
| `add_elastic(alias, base_url)` | Elasticsearch | tables = index ; champs de `_source` = colonnes ; `match_all` plafonné à 10 000 hits |

> MongoDB et Elasticsearch suivent le même modèle que les autres connecteurs. Ils sont couverts par un job d'intégration CI dédié (services Docker Mongo + Elasticsearch, données semées) ; les tests Rust correspondants sont ignorés hors CI, sauf si `BDATA_MONGO_URI` / `BDATA_ES_URL` sont définis.

Les connecteurs fichiers exposent **une table** (le nom du fichier sans
extension), renvoyé par `add_csv`/`add_parquet`/`add_json`/`add_excel`.

### Types de colonnes

Chaque colonne est ramenée à un type logique, mappé vers Arrow en un seul
endroit (`rowset.rs`) : entier, flottant, texte, booléen, date, timestamp,
**binaire** (BLOB/`bytea`) et **heure** (`time`). Côté PostgreSQL : `uuid`
et `json`/`jsonb` sont exposés en texte, `bytea` en binaire, `time` en heure,
`numeric` en flottant. Tout type non reconnu retombe proprement en texte.

## Croiser plusieurs sources

Une fois les tables chargées, une seule requête SQL joint des sources
hétérogènes. DataFusion planifie et exécute la jointure ; les résultats
reviennent en **Arrow** (types préservés).

```python
eng.add_postgres("erp", "host=localhost dbname=erp user=app")
eng.add_redis("cache", "redis://localhost:6379")
eng.load("erp", "factures")
eng.load("cache", "clients")
to_polars(eng, "SELECT * FROM erp_factures f JOIN cache_clients c ON f.client_id = c.id")
```

## Interroger

- `eng.sql(q)` → `(colonnes, lignes)` en **chaînes** : pratique pour un
  affichage rapide ou le REPL.
- `to_polars(eng, q)` / `to_pandas(eng, q)` → **DataFrame typé** (via
  Arrow IPC). À privilégier pour l'analyse.
- `eng.sql_ipc(q)` → octets **Arrow IPC** bruts, si vous voulez brancher
  votre propre lecteur.

## Pushdown

Le moteur **pousse dans la source** la projection (colonnes), les
filtres et la limite. Les prédicats traduits : `=`, `<>`, `<`, `<=`,
`>`, `>=`, `AND`, `OR`, `IN`, `LIKE`, `BETWEEN`, `IS [NOT] NULL`, `NOT`.
Ce qui n'est pas traduisible reste appliqué par DataFusion — le résultat
est toujours correct. Concrètement, `SELECT nom FROM pg_clients WHERE
ville IN ('Douala')` exécute `SELECT "nom" ... WHERE ("ville" IN
('Douala'))` côté Postgres, pas un rapatriement complet.

## Streaming

Les résultats traversent le plan **par lots** (`StreamingTableExec`), ils
ne sont pas matérialisés d'un bloc. Le connecteur SQLite lit réellement
par paquets (un thread pousse les lots dans un canal) ; les autres
connecteurs émettent un seul lot, que le plan diffuse quand même. Un
connecteur peut activer la lecture par paquets en surchargeant
`scan_batches` (voir `connectors/sqlite.rs`).

## Écriture encadrée

Les écritures sont **interdites par défaut** (lecture seule).

```python
eng.set_read_only(False)
n = eng.execute("rh", "UPDATE clients SET actif = 0 WHERE id = 2")   # renvoie le nb de lignes
```

`execute` s'adresse à la **table réelle** de la source (dialecte de la
source), pas à la vue fédérée. Seuls SQLite et Postgres acceptent les
écritures ; les autres connecteurs les refusent.

## Vues sauvegardées

```python
eng.create_view("clients_actifs", "SELECT nom FROM rh_clients WHERE actif = 1")
to_polars(eng, "SELECT * FROM clients_actifs")
```

## Démarrer depuis une config

`bdata.json` :

```json
{
  "sources": [
    {"alias": "rh", "type": "sqlite", "path": "rh.db"},
    {"alias": "erp", "type": "postgres", "conninfo": "host=localhost dbname=erp user=app"}
  ],
  "load": [
    {"alias": "rh", "table": "clients"},
    {"alias": "erp", "table": "factures"}
  ]
}
```

```python
from bdata_analysis import from_config
eng = from_config("bdata.json")
```

## Projets (librairie)

Un **projet** BDATA regroupe plusieurs bases de données, éventuellement de
types différents, qu'on connecte et interroge comme un tout. C'est la façon la
plus simple de se brancher à n'importe quelle base directement dans le code :

```python
from bdata_analysis import Project

p = (Project("boutique")
       .sqlite("local", "shop.db", tables=["clients", "ventes"])
       .postgres("cloud", "host=db dbname=prod user=app", tables=["commandes"])
       .csv("imports", "stock.csv"))        # fichiers : table détectée seule

eng = p.connect()                            # toutes les bases chargées

p.sql("SELECT * FROM local_clients")         # interroger
p.to_polars("SELECT * FROM cloud_commandes") # -> DataFrame typé
p.search("Douala")                           # recherche croisée toutes sources
p.export("SELECT * FROM imports_stock", "stock.parquet")
```

Chaque base a un *alias* ; ses tables deviennent des vues `alias_table`. Les
bases (`sqlite`, `postgres`, `redis`, `mongo`, `elastic`) prennent la liste des
tables/collections à charger ; les fichiers (`csv`, `parquet`, `json`, `excel`)
n'en ont pas besoin.

La structure d'un projet (ses bases) se sauvegarde et se recharge :

```python
p.save("boutique.bdata.json")
p2 = Project.open("boutique.bdata.json").connect()
```

## Exporter

```python
from bdata_analysis import export
export(eng, "SELECT * FROM rh_clients", "clients.csv")     # .csv/.parquet/.json/.xlsx
```

## CLI

```bash
cargo run -p bdata-core --bin bdata
```

```
bdata> .sqlite rh rh.db
bdata> .load rh clients
bdata> SELECT nom FROM rh_clients WHERE ville = 'Douala'
bdata> .quit
```

## Dashboard

`web/dashboard.html` est le tableau de bord complet (style Supabase) :

- **Tables** — éditeur type tableur : tri en cliquant sur l'en-tête, types
  de colonnes affichés, compteur de lignes et temps d'exécution, filtres,
  pagination, édition/insertion/suppression de lignes, et **ajout/suppression
  de colonnes** (ALTER TABLE).
- **Base de données** — santé des connexions par source, clés & relations
  inférées, liste des tables & vues.
- **Éditeur SQL** — snippets sauvegardés, raccourci ⌘/Ctrl+Entrée, modèles,
  temps d'exécution, sauvegarde d'une requête comme vue.
- **Recherche** — recherche avancée cross-sources (tous types confondus).
- **Graphiques** — un graphique à partir d'une requête (Chart.js).
- **Projets** — enregistrer/charger/basculer un ensemble de bases.
- **Observabilité** — journal des requêtes, temps moyen, requête la plus lente.

```python
from bdata_analysis import serve_dashboard
httpd = serve_dashboard(eng, "web/dashboard.html", port=8000,
                        projects_dir="projects",   # où sont stockés les projets
                        token=None)                # ou un jeton pour protéger l'accès
httpd.serve_forever()   # sur le thread qui possède le moteur
```

Depuis la section **Projets**, on enregistre l'ensemble des bases
connectées sous un nom (fichier `projects/<nom>.bdata.json`) et on bascule
d'un projet à l'autre : charger un projet reconnecte ses bases. Avec un
`token`, ouvrez le dashboard via `http://127.0.0.1:8000/?token=…` (il est
aussi accepté dans l'en-tête `X-BDATA-Token`).

## Serveur API

Un serveur HTTP déployable devant le moteur, avec **authentification par clé
API et rôles** (`read` < `write` < `admin`) et un **journal de requêtes
persisté côté serveur**. Le moteur étant mono-propriétaire, les requêtes sont
servies en concurrence pendant que tous les accès au moteur sont sérialisés
sur un thread exécuteur.

```python
from bdata_analysis.server import serve_api

def setup(eng):
    eng.add_sqlite("rh", "rh.db"); eng.load("rh", "clients")

httpd = serve_api(port=8900, setup=setup, keys={"ma-cle": "admin"})
httpd.serve_forever()
```

La clé passe dans l'en-tête `X-API-Key`. Les clés viennent de l'argument
`keys`, de la variable `BDATA_API_KEYS` (`cle:role,cle:role`), ou une clé admin
est générée et affichée au démarrage. Lancement en ligne de commande :
`python -m bdata_analysis.server --config engine.json`.

Sécurité : l'admin gère les clés à chaud (`/api/keys/create`, `GET /api/keys`,
`/api/keys/revoke`) ; les clés sont stockées **hachées** (le secret n'est
montré qu'à la création), chaque clé a un **propriétaire** et les **projets sont
isolés par propriétaire**. Les champs de connexion acceptent des références
`env:VAR` résolues côté serveur (le secret ne transite jamais dans la requête,
n'apparaît pas dans les logs). Toute action mutante est tracée dans le journal
d'audit.

Points d'entrée : `GET /api/health · /api/catalog[?counts=1] ·
/api/catalog/snapshot · /api/metrics · /api/audit · /api/keys · /api/projects` ;
`POST /api/query · /api/search · /api/stats · /api/catalog/snapshot · /api/sources/add ·
/api/sources/remove · /api/views/create · /api/rows/{insert,update,delete} ·
/api/columns/{add,drop} · /api/projects/{save,load}`. Les rôles : `read` lit,
`write` écrit (lignes, colonnes, vues, sources, projets), `admin` gère tout
(retrait de source inclus).

## Explorateur visuel

`web/explorer.html` est un graphe interactif des sources, tables et
relations inférées. Pour le brancher sur un moteur réel :

```python
from bdata_analysis import serve_explorer
httpd = serve_explorer(eng, "web/explorer.html", port=8000)
# ouvrez http://127.0.0.1:8000 ; httpd.shutdown() pour arrêter
```

Sans serveur, l'explorateur s'ouvre sur un jeu de démonstration ; vous
pouvez aussi coller le JSON de `catalog(eng)` dans son panneau.

## Étendre BDATA

**Nouveau connecteur** : implémentez le trait `bdata_core::Connector`
(`name`, `list_tables`, `scan`) ; `connectors/sqlite.rs` sert de modèle.
Il convertit chaque cellule en `rowset::Value` et alimente un
`rowset::TableBuilder` — aucun code Arrow par type à écrire.

**Nouveau type de colonne** : tout le mapping type → Arrow est dans
`crates/bdata-core/src/rowset.rs`. Ajouter un type = une variante à
`Value`, une à `LType` (+ `LType::arrow`), et un bras dans `ColBuilder`.
Aucun connecteur à réécrire.

## Licence

Noyau open source sous **AGPL-3.0-or-later** (voir `LICENSE`). Les
extensions commerciales (connecteurs propriétaires, couche IA) sont dans
le dépôt séparé `bdata-ee`.
