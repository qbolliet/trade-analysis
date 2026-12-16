# Écarts au template

Le projet a été créé à partir du code de production existant, et non généré par le
template `armature`. Il en suit la forme partout où le contrat externe de la production
le permet : catalogues DuckLake, registres, empreintes de fraîcheur, expériences MLflow,
ressources Argo et Kubernetes, secrets.

`.copier-answers.yml` enregistre les réponses au template (`gh:qbolliet/armature`,
version `v0.2.0`). `copier update` peut donc proposer les évolutions du template ;
chacune est relue au regard des écarts ci-dessous.

## Repris du template

- **`pyproject.toml`** : dépendances `armature[mlflow,reports,ducklake,downloads]` et
  `tradestat` installées par étiquette git, `dt-ducklake-manager` épinglé par
  `[tool.uv.sources]` (il prévaut sur l'étiquette que `statflows` déclare), extras `docs` /
  `viz` / `optimal-transport`, groupe `dev`, `.python-version`, Python 3.13 seulement.
  `statflows` reste en v0.4.1 tant que `tradestat` v0.2.0 importe son sous-paquet
  `statflows.storage.ducklake`, absent de la v0.5.0.
- **Réglages et commandes** : `settings.py` par `project_settings`, `cli.py` par
  `make_cli`, et `python -m trade_analysis` comme commande des pods.
- **Chart backend** : construit sur la bibliothèque `armature-pipeline` (registre OCI),
  avec les copies du socle synchronisées par `armature chart sync`.
- **`.importlinter`** :
  - `armature` et `tradestat` n'importent jamais le projet ;
  - la méthodologie ne dépend ni de Kedro, ni de MLflow, ni du socle.
- **`.gitignore`**, complété des entrées du template.
- **`deploy/platform/`** : fragment du dépôt plateforme (Applications ArgoCD, valeurs par
  environnement, secrets externes, bases et rôles PostgreSQL).

## Écarts conservés

| Écart | Template | Projet | Motif |
|---|---|---|---|
| Méthodologie | `models/` dans le paquet du projet, contrat d'import sur `<paquet>.models` | dans `tradestat` (`tradestat.trade.*`) ; le contrat d'import porte sur `tradestat` | la méthodologie est un paquet publié, partagé et testé seul |
| Emplacements | `locations.py` déclare les tables | emplacements lus dans les paramètres (`DBNAME`, `CATALOG_ALIAS`, `RESULT_SCHEMA`…), vérifiés par `kedro trade config-check` | les clés et valeurs des paramètres font partie du contrat |
| Pipelines | `series`, `forecasts`, `serving`, dictionnaire `STAGES`, constante `CADENCES` | `downloads`, `baci`, `vulnerabilities`, `synthesis`, `serving` (plus la maintenance du socle), dictionnaire `BUSINESS_PIPELINES`, tags `CADENCE_DAILY` / `CADENCE_WEEKLY` | le domaine ; les noms publics sont figés par la référence d'API du projet |
| Types de machine | un type par défaut | `io-small`, `download`, `compute-medium`, `baci-large`, `synthesis-cpu`, et `strict_dependencies` dans `argo.yml` | ressources des tâches de production, inchangées |
| Filtres de périmètre | `SCOPE_FILTERS` (séries) | `FORCE_SCOPE_FILTERS` (déclarants, produits, périodes, millésimes) | nom public et filtres figés |
| Rapport de run | module `reporting.py` | paquet `reporting/` (`figures.py`, `metrics.py`) | sections du rapport propres à chaque étape |
| Verrou méthodologique | `LOCK` seul | `LOCK`, plus `load_lock` et `revised` | lecture du verrou par les empreintes de fraîcheur et par les références du découpage |
| Contrôle de configuration | catalogue ↔ paramètres | plus `weekly_schedule_mismatches` : le cron hebdomadaire de `argo.yml` tombe le jour `runtime.WEEKLY_DAY` | cadence hebdomadaire de la production |
| Modules propres | — | `config.py` (cibles BACI actives), `io/` (cache des correspondances SH, vues de registres) | données du domaine |
| Préréglages du chart backend | `values-standalone.yaml` | `values-onyxia.yaml`, `values-generic.yaml`, `values-demo.yaml` | installations existantes (Onyxia, hors Onyxia, démonstration) |
| Fichiers du chart | `Chart.lock` ignoré, pas de `NOTES.txt` | `Chart.lock` versionné, `NOTES.txt` | rendu reproductible des références Kubernetes ; aide après installation |
| Plateforme | une Application, `values-cloud.yaml`, namespace et bases préfixés | deux Applications (backend et frontend), valeurs `cloud` et `demo`, namespace `user-qbollietdgddi`, `releaseName: trade`, bases `comtrade` / `eurostat` / `vulnerabilities` / `serving`, secret `comtrade-api-credentials`, synchronisation manuelle | noms de la production (contrat) ; bascule sous contrôle |
| Environnement `demo` | absent | conservé (`config/demo/`, préréglages, valeurs de plateforme) | environnement de présentation, maintenu jusqu'à son retrait programmé |
| Tests | `tests/fakes.py`, `test_models.py`, `test_pipeline_run.py`, `test_project.py` | tests du projet (étapes, nœuds, rapports, références du découpage), monde simulé de `tests/pipeline/fakes.py` | couverture existante du domaine |
| Documentation | pages `methodology` / `operations`, nom des pages générées sous `armature/` | pages `architecture`, `exploitation`, `supervision`, `dashboards` ; page des paramètres en `configuration.md` ; page kedro-viz écrite par le projet | site existant du projet |
| CI | un job de tests | job supplémentaire des références Kubernetes (Helm et charts amont) | contrat externe de la production |
| Publication des charts | étiquettes `v*`, version commune avec l'image | étiquettes `charts-vX.Y.Z`, version commune aux deux charts et indépendante de l'image, égalité contrôlée par la CI, étiquette jamais réutilisée | un changement de code ne republie pas les charts ; les deux charts se déploient ensemble |
| Image | `uv` 0.11, aucun extra | `uv` épinglé en version corrective, extra `optimal-transport`, deux étages commentés | image de production inchangée |

Le chart du frontend (`trade-analysis-dashboard`, Superset) n'est pas un écart. Le
template ne couvre que le backend, et un projet ajoute son frontend.
