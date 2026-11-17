# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Contexte

ShopFlow est un **projet d'apprentissage** du métier de data engineer : la plateforme de données d'une boutique en ligne fictive, construite phase par phase (voir « Avancement » dans `README.md`). Tout est en français : code, noms de variables, commentaires, commits (`Étape X.Y : …`), modèles dbt. Garder cette convention et le style pédagogique (docstring d'en-tête indiquant l'étape, ce qui est lu/écrit et la commande `make` de lancement ; commentaires qui expliquent le « pourquoi »).

Les dossiers `airflow/`, `streaming/`, `infra/terraform/`, `k8s/`, `.github/workflows/` ne contiennent qu'un `.gitkeep` : phases futures.

## Commandes

Tout passe par le `Makefile` (`make` seul liste les cibles). Il utilise `.venv/bin/python` s'il existe.

```bash
make install            # crée .venv/ et installe requirements.txt
make data               # génère sources/ (generer_donnees.py, seed fixe 42)
make test               # pytest -q (dossier tests/)
make lint               # ruff check . (ligne max 120, règles E/W/F/I)
.venv/bin/python -m pytest tests/test_generateur.py::test_generateur_cree_les_sources   # un seul test
```

Pipeline complet, dans l'ordre :

```bash
docker compose up -d                       # PostgreSQL 16 (identifiants dans .env, copié depuis .env.example)
make load-db                               # copie sources/shop.db (SQLite) → PostgreSQL (« base de prod »)
python generer_donnees.py --api            # dans un autre terminal : API produits sur localhost:8000 (requis par extract-products)
make ingest                                # toutes les sources → lake/raw/ (ou make extract-<source>)
make silver                                # Spark : raw → silver (Delta)
make dbt-build                             # dbt : silver → gold (run + snapshot + test)
```

dbt se lance toujours depuis `dbt_shopflow/` avec `--profiles-dir .` (le `profiles.yml` est versionné dans le projet). Pour un seul modèle ou test :

```bash
cd dbt_shopflow && ../.venv/bin/dbt build --profiles-dir . --select fct_ventes
cd dbt_shopflow && ../.venv/bin/dbt test  --profiles-dir . --select assert_fct_ventes_grain
```

`make clean` supprime `sources/` et `lake/` (tout se régénère ; rien de ces dossiers n'est dans Git).

## Architecture (médaillon)

```
sources/ (générées)  →  ingestion/  →  lake/raw/  →  spark_jobs/  →  lake/silver/  →  dbt_shopflow/  →  lake/gold/shopflow.duckdb
```

**Sources** (`generer_donnees.py`, bibliothèque standard uniquement, exclu du lint car « fourni ») : `shop.db` (commandes + lignes, chargé dans PostgreSQL), `clients.csv`, `paiements/*.json`, `logs/*.log`, API produits HTTP. Les données sont **volontairement sales** (doublons, montants négatifs, dates futures, devises mélangées, encodage Windows, paiements orphelins, bots, un jour sans commandes…) : ne pas « corriger » le générateur, c'est aux couches suivantes de gérer ces pièges.

**Ingestion** (`ingestion/`) — chaque `extraire_*.py` expose un `main()` ; `tout_extraire.py` les enchaîne en isolant les échecs (code de sortie 1 si une source échoue). Tout le commun est dans `commun.py` :
- chemins (`RACINE`, `DOSSIER_RAW`, `DOSSIER_REJETS`) ;
- watermarks incrémentaux dans `lake/_etat/watermarks.json` (`lire_etat`/`ecrire_etat`, une clé par source) ;
- colonnes techniques `_ingested_at`, `_source`, `_batch_id` ajoutées à chaque ligne ;
- écriture Parquet partitionnée `lake/raw/<source>/date=AAAA-MM-JJ/` et **atomique** (`.tmp` puis `os.replace`).
Les scripts importent `commun` directement (pas de package) : ils se lancent comme `python ingestion/xxx.py`.

**Silver** (`spark_jobs/`) — scripts PySpark exécutés en tant que scripts (pas de fonction `main`), chacun créant sa session via `session.creer_session()` (local[4], Delta activé, UTC, 8 partitions de shuffle). Chaque table silver est **entièrement recalculée** depuis raw (idempotent, écriture Delta en overwrite) : dédoublonnage (dernière version par `updated_at`/`_ingested_at`), normalisation, puis les lignes violant une règle métier partent dans `lake/quarantaine/<table>/` avec une colonne de raison. Dépendances : `silver-payments` et `silver-order-items` nécessitent `silver-orders` d'abord (la cible `make silver` respecte l'ordre).

**Gold** (`dbt_shopflow/`, adaptateur DuckDB) — DuckDB lit les tables Delta via `delta_scan('../lake/silver/{name}')` (`models/staging/_sources.yml`, source `silver`).
- `staging/` (vues) : 1 modèle = 1 source, **renommage en français et typage seulement**, aucune logique métier (`order_id` → `commande_id`, `order_date` → `commande_le`…).
- `marts/` (tables) : schéma en étoile. `fct_ventes` au grain ligne de commande ; exclut les commandes en quarantaine, garde annulées/remboursées avec drapeaux (`est_vente_valide`, `est_payee`) ; clés inconnues → membre `-1`/`'INCONNU'`. `dim_client` est construit sur le snapshot SCD2 `snap_clients` (`snapshots/snap_clients.yml`, stratégie `check` sur pays/segment/email) et la jointure faits↔client se fait sur la version valide à `commande_le` (`valide_du`/`valide_au`).
- `rapports/` (tables) : réponses aux questions métier.
- `seeds/entrepots.csv` : seul CSV autorisé dans Git.
- `tests/` : tests singuliers (grain, unicité, une seule version actuelle par client, réconciliation CA rapport ↔ faits) ; tests génériques et descriptions dans `_staging.yml` / `_marts.yml`.

## Pièges connus

- `make dbt-test` ne crée pas `lake/gold/` (contrairement à `dbt-run`/`dbt-build`) : lancer d'abord un build.
- Toute nouvelle source silver doit être déclarée dans `_sources.yml` pour être lisible par dbt.
- Le premier lancement Spark télécharge les JAR Delta (réseau nécessaire).

## Règles du projet ShopFlow (à respecter absolument)

- Projet d'APPRENTISSAGE : explique chaque modification en français, simplement, et dis POURQUOI.
- Toujours travailler sur une branche (`git switch -c ...`), jamais directement sur `main`.
- Ne JAMAIS lancer `docker compose down -v` (efface les données PostgreSQL).
- Ne JAMAIS commiter `.env`, `sources/`, `lake/` ni de clés ou mots de passe.
- Ne JAMAIS supprimer `lake/gold/shopflow.duckdb` : il contient l'historique SCD2 (snapshot), impossible à reconstruire.
- Ne jamais lancer deux commandes dbt en même temps (verrou DuckDB).
- Éteindre PostgreSQL (`docker compose down`) avant les jobs Spark : sinon WSL manque de mémoire.
- Installations pip : `TMPDIR=~/tmp-pip .venv/bin/pip install --no-cache-dir ...` (/tmp trop petit).
- Après une modification Python : `make lint`. Après une modification dbt : `make dbt-build`.

## Où en est le projet

- Phases 0 à 3 faites : ingestion (6 sources → lake/raw), Spark (raw → silver, Delta), dbt (silver → gold, DuckDB).
- `make dbt-build` attendu : PASS=51 WARN=1 ERROR=0 (le WARN de 1 180 lignes est voulu).
- Prochaine phase : 4, l'orchestration avec Airflow.
