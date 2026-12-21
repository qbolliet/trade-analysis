# Écarts au template

Le projet a été créé à partir du code de production existant, et non généré par le
template `armature`. Il en suit la forme partout où le contrat externe de la production
le permet : catalogues DuckLake, registres, empreintes de fraîcheur, expériences MLflow,
ressources Argo et Kubernetes, secrets.

`.copier-answers.yml` enregistre les réponses au template (`gh:qbolliet/armature`,
version `v0.5.0`). `copier update` peut donc proposer les évolutions du template ;
chacune est relue au regard des écarts ci-dessous. Pour relire une mise à jour sans
toucher au dépôt, on la lance sur une copie, puis on compare les rendus du template aux
deux versions avec les réponses du projet (`copier copy --vcs-ref <version> --data-file
…`).

## Repris du template

- **`pyproject.toml`** : dépendances `armature[mlflow,reports,ducklake,downloads]` et
  `tradestat` installées par étiquette git, `dt-ducklake-manager` et `statflows` épinglés par
  `[tool.uv.sources]` (ils prévalent sur les étiquettes que déclarent `statflows` et
  `tradestat`, par `override-dependencies`), extras `docs` / `viz` / `optimal-transport`,
  groupe `dev`, `.python-version`, Python 3.13 seulement.
- **Réglages et commandes** : `settings.py` par `project_settings`, `cli.py` par
  `make_cli`, et `python -m trade_analysis` comme commande des pods.
- **Chart backend** : construit sur la bibliothèque `armature-pipeline` (registre OCI),
  avec les copies du socle synchronisées par `armature chart sync`.
- **`.importlinter`** :
  - `armature` et `tradestat` n'importent jamais le projet ;
  - la méthodologie ne dépend ni de Kedro, ni de MLflow, ni du socle.
- **`.gitignore`**, complété des entrées du template.
- **Instance hors de l'image** : bucket et point d'accès S3 lus dans l'environnement des
  pods (`${trade.env:S3_BUCKET,…}`, `${trade.env:AWS_S3_ENDPOINT,…}`), valeurs par défaut
  égales aux réponses `s3_bucket` et `s3_endpoint` ; `env.S3_BUCKET` et
  `env.AWS_S3_ENDPOINT` dans les valeurs du chart backend.
- **`deploy/platform/`** : déclaration au dépôt plateforme selon son contrat
  (`project.yaml`, `values/`), sans valeur d'instance, contrôlée par
  `armature platform check` en CI (`platform-fragment` du workflow de tests).
- **Workflows** : `reusable-tests`, `reusable-image`, `reusable-helm` et `reusable-docs`
  d'armature, épinglés sur `v0.5.0` ; publication des charts sur les étiquettes `v*`
  (`tag-prefix: v`), à la version de l'image.
- **Déclaration des registres** : `armature.kedro.datasets.FreshnessRegistryDataset`,
  nom que le socle accepte aussi dans un projet DuckLake (le template écrit
  `armature.kedro.registry_dataset.…`, chemin d'un projet sans DuckLake).

## Écarts conservés

| Écart | Template | Projet | Motif |
|---|---|---|---|
| Méthodologie | `models/` dans le paquet du projet, contrat d'import sur `<paquet>.models` | dans `tradestat` (`tradestat.trade.*`) ; le contrat d'import porte sur `tradestat` | la méthodologie est un paquet publié, partagé et testé seul |
| Emplacements | `locations.py` déclare les tables | emplacements lus dans les paramètres (`DBNAME`, `CATALOG_ALIAS`, `RESULT_SCHEMA`…), vérifiés par `kedro trade config-check` | les clés et valeurs des paramètres font partie du contrat |
| Pipelines | `series`, `forecasts`, `serving`, dictionnaire `STAGES`, constante `CADENCES` | `downloads`, `baci`, `vulnerabilities`, `synthesis`, `serving` (plus la maintenance du socle), dictionnaire `BUSINESS_PIPELINES`, tags `CADENCE_DAILY` / `CADENCE_WEEKLY` | le domaine ; les noms publics sont figés par la référence d'API du projet |
| Types de machine | un type par défaut | `io-small`, `download`, `compute-medium`, `baci-large`, `synthesis-cpu`, et `strict_dependencies` dans `argo.yml` | ressources des tâches de production, inchangées |
| Filtres de périmètre | `SCOPE_FILTERS` (séries) | `FORCE_SCOPE_FILTERS` (déclarants, produits, périodes, millésimes) | nom public et filtres figés |
| Rapport de run | module `reporting.py` | paquet `reporting/` (`figures.py`, `metrics.py`) | sections du rapport propres à chaque étape |
| Verrou méthodologique | `LOCK` seul | `LOCK`, plus `load_lock` et `revised` | lecture du verrou par les empreintes de fraîcheur de BACI |
| Contrôle de configuration | catalogue ↔ paramètres, et `serving_checks` (jeux de `serving.DATASETS` au contrat de données) | catalogue ↔ paramètres, plus `weekly_schedule_mismatches` (le cron hebdomadaire de `argo.yml` tombe le jour `runtime.WEEKLY_DAY`) et `serving_dataset_errors` (déclarations des jeux, périmètre `DATASET_SCOPE`, variables des requêtes) | cadence hebdomadaire de la production ; les requêtes des jeux lisent des variables de la publication (tables sources, fragments générés), à vérifier sans connexion |
| Publication de service | `publish_serving(…, datasets=serving.get("DATASETS"))` | `publish_dashboard` passe `serving.DATASETS` à `publish_serving` ; les requêtes des jeux lisent les tables plates déjà écrites (`$served_<table>`), au périmètre `DATASET_SCOPE` | les jeux dérivent des mêmes lignes que Superset, sans second calcul, et leur taille est bornée (chaque jeu est lu en mémoire) |
| Exposition à l'API | `exposure.py` : un catalogue, `serving.LOCATION`, un seul bloc `api` (environnement `cloud`) | `trade_analysis/exposure.py` : `serving.DBNAME` et `serving.DATA_PATH` (paramètres à plat), `ApiExposure(…, environments=("cloud", "demo"))`, un bloc `api` par environnement, secret `trade-reader-password` | la recette a son propre catalogue de service (`demo_serving`), dans sa propre base ; la plateforme refuse un catalogue dont la base n'est pas déclarée dans le même environnement |
| Modules propres | — | `config.py` (cibles BACI actives), `io/` (cache des correspondances SH, vues de registres) | données du domaine |
| Préréglages du chart backend | `values-standalone.yaml` | `values-onyxia.yaml`, `values-generic.yaml`, `values-demo.yaml` | installations hors plateforme (Onyxia, cluster quelconque) et surcouche de la recette |
| Fichiers du chart | `Chart.lock` ignoré, pas de `NOTES.txt` | `Chart.lock` versionné, `NOTES.txt` | rendu reproductible des charts en CI ; aide après installation |
| Valeurs du chart backend | clés S3 seulement ; `env` réduit au bucket, au point d'accès et au jeton de session | secret `comtrade-api-credentials` (clés gratuite et institutionnelle de l'API Comtrade), `MLFLOW_S3_ENDPOINT_URL`, `AWS_DEFAULT_REGION` et `PYTHONUNBUFFERED` dans `env`, `preflight.s3Path` sans barre finale | source à clé ; magasin d'artefacts MLflow sur le même stockage ; journaux des pods ligne à ligne |
| Plateforme | un composant (pipeline), environnement `cloud`, bases `trade_*` | deux composants (pipeline et tableau de bord), environnements `cloud` et `demo`, releases `trade` / `trade-dashboard` et `trade-demo` / `trade-demo-dashboard`, bases `comtrade` / `eurostat` / `vulnerabilities` / `serving` et leurs équivalents `demo_*`, rôles `trade_writer` et `trade_reader`, secret `comtrade-api-credentials`, synchronisation manuelle | noms de la production (contrat externe) ; recette permanente isolée ; lecture du tableau de bord en lecture seule |
| Environnement `demo` | absent | recette permanente (`config/demo/`, surcouches `values-demo.yaml`, environnement `demo` de la plateforme) : périmètre réduit de données réelles, bases, registres et préfixes S3 propres | toute release passe par la recette avant la production |
| Tests | `tests/fakes.py`, `test_models.py`, `test_pipeline_run.py`, `test_project.py` | tests du projet (étapes, nœuds, rapports), empreintes de fraîcheur et noms du contrat externe épinglés (`tests/data/`), monde simulé de `tests/pipeline/fakes.py` | couverture existante du domaine ; la production ne doit rien voir changer |
| Documentation | pages `methodology` / `operations`, nom des pages générées sous `armature/` | pages `architecture`, `exploitation`, `supervision`, `dashboards` ; page des paramètres en `configuration.md` ; page kedro-viz écrite par le projet | site existant du projet |
| CI | un job de tests | job supplémentaire des tests de rendu des charts (Helm et charts amont, absents du job réutilisable) ; workflow `helm` sur les deux charts et six préréglages | deux charts applicatifs ; rendu vérifié sans cluster |
| Version des charts | chart backend à la version de l'image, relevée à la main | les deux charts à la version du projet, avec l'`appVersion` du backend et les versions de chart de `deploy/platform/project.yaml`, toutes montées par release-please (`extra-files`) | une release = une version, publiée par une seule étiquette et déployée par une seule PR du dépôt plateforme |
| Image | `uv` 0.11, aucun extra | `uv` épinglé en version corrective, extra `optimal-transport`, deux étages commentés | image de production inchangée |

Le chart du frontend (`trade-analysis-dashboard`, Superset) n'est pas un écart. Le
template ne couvre que le backend, et un projet ajoute son frontend.
