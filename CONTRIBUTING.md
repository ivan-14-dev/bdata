# Contribuer à BDATA

Merci de ton intérêt ! BDATA est un projet **open core** : le cœur
(ce dépôt) est sous licence **AGPL-3.0-or-later**, et des extensions
commerciales existent séparément.

## Mise en route

```bash
# Noyau Rust
cargo build -p bdata-core
cargo test  -p bdata-core

# Module Python (le noyau sous le capot)
pip install maturin
maturin develop -m crates/bdata-py/Cargo.toml
```

## Organisation

- `crates/bdata-core` — le noyau Rust (trait `Connector`, connecteurs,
  moteur de fédération DataFusion, REPL).
- `crates/bdata-py` — les bindings PyO3 (`import bdata`).
- `python/bdata_analysis` — la couche d'analyse Python.
- `web/explorer.html` — l'explorateur visuel.

## Ajouter un connecteur

Implémente le trait `bdata_core::Connector` (`name`, `list_tables`,
`scan`). Regarde `connectors/sqlite.rs` comme modèle. Ajoute un test
dans `crates/bdata-core/tests/`.

## Avant d'ouvrir une PR

- `cargo fmt` et `cargo clippy` passent.
- `cargo test -p bdata-core` est vert.
- Un test couvre le comportement ajouté.
- Pas de secrets ni d'identifiants dans le code ou les fixtures.

## CLA

Pour que le projet puisse continuer à proposer une édition commerciale,
chaque contribution doit être couverte par le **CLA** (voir `CLA.md`).
L'acceptation du CLA est requise avant la fusion d'une PR.
