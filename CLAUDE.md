# CLAUDE.md

Ce fichier guide Claude Code dans ce dépôt.

## Présentation

`trade-analysis` est le pipeline de production des vulnérabilités commerciales. Il couvre
tout le parcours :

1. téléchargement des flux Comtrade et Eurostat Comext ;
2. redressement BACI ;
3. indicateurs de vulnérabilité (partenaires, réseau) ;
4. synthèse multicritère et ses diagnostics de cohérence ;
5. publication d'un catalogue de service lu par un tableau de bord Superset, et d'une
   API de lecture de la plateforme (jeux au contrat de données, `serving.DATASETS`).

C'est un projet Kedro ordonnancé par Argo Workflows, suivi dans MLflow. Ses données vivent
dans des catalogues DuckLake : métadonnées dans PostgreSQL, fichiers Parquet sur S3.

### Frontières

| Dépôt | Rôle | Dans ce dépôt |
|---|---|---|
| [`tradestat`](https://github.com/qbolliet/tradestat) | méthodologie (redressement BACI, indicateurs, synthèse, cohérence) : paquet publié, sans Kedro, MLflow ni socle | jamais de calcul méthodologique ici ; une évolution de méthode se fait dans `tradestat`, puis on monte de version |
| [`armature`](https://github.com/qbolliet/armature) | socle générique : registres de fraîcheur, accès DuckLake, suivi et rapports MLflow, rendu Argo, chart bibliothèque `armature-pipeline`, commandes `kedro trade …`, template copier | ce que le projet déclare : étapes, nœuds, paramètres, sections de rapport, filtres de périmètre |
| `statflows` | acquisition des données brutes (clients SDMX, registres de téléchargement, stockage S3) | les planificateurs de requêtes du projet |
| [`dt-ducklake-manager`](https://github.com/qbolliet/dt-ducklake-manager) | tables DuckLake : contrat de schéma, écriture idempotente, flux de changements (`dt_ducklake_manager.tables`) | les appels à ces utilitaires, aucun utilitaire de table propre |

`armature` et `tradestat` n'importent jamais ce projet (`uv run lint-imports`). Ils sont
installés par étiquette git dans `pyproject.toml`. Une source `path` éditable ne sert qu'en
local et n'est jamais commitée.

### Dépendances et extras

- `armature[mlflow,reports,ducklake,downloads]` : le cœur n'impose ni DuckLake ni
  `statflows`, chaque brique utilisée se déclare par son extra.
- `tradestat[ducklake]`, `statflows[s3,ducklake]`, `dt-ducklake-manager`. Les sources de
  `dt-ducklake-manager` et de `statflows` dans `[tool.uv.sources]` prévalent sur les
  étiquettes que déclarent `statflows` et `tradestat` (`override-dependencies`) : le projet
  peut ainsi suivre `statflows` sans attendre une version de `tradestat`.
- Les utilitaires de tables DuckLake viennent de `dt_ducklake_manager.tables` :
  `statflows.storage.ducklake` n'existe plus depuis `statflows` v0.5.0.
- Extras du projet : `optimal-transport` (installé dans l'image), `docs`, `viz`.
- Python 3.13 seulement (`>=3.13,<3.14`) : les références d'API en dépendent.

| Chemin | Contenu |
|---|---|
| `trade_analysis/steps/` | fonctions d'étape, sans Kedro : paramètres résolus en argument, `StepResult` en retour |
| `trade_analysis/pipelines/` | nœuds et pipelines Kedro ; tags d'expérience, de cadence, de mutex et de machine (`tags.py`) |
| `trade_analysis/reporting/` | chiffres clés et sections du rapport de run de chaque étape |
| `trade_analysis/io/` | datasets propres au projet (cache des correspondances SH), vues des registres |
| `config/` | configuration Kedro : `base`, `cloud`, `demo`, `local`, `test` |
| `helm/trade-analysis-pipeline/` | chart backend (dépendance OCI `armature-pipeline`) ; version des charts : `helm/README.md` |
| `helm/trade-analysis-dashboard/` | chart frontend (Superset, import du tableau de bord) |
| `superset/` | export versionné du tableau de bord |
| `deploy/platform/` | déclaration au dépôt plateforme, copiée sans modification (`armature platform check`) ; blocs `api` des deux environnements écrits par `kedro trade api-fragment` |
| `trade_analysis/exposure.py` | catalogues exposés à l'API de lecture, un par environnement (`cloud`, `demo`) |
| `tests/data/` | empreintes de fraîcheur (`cloud`, `demo`) et noms du contrat externe (`cloud`) épinglés |

## Règles

- **Aucune valeur méthodologique en dur.** Seuils, paramètres de méthode, périmètres et
  millésimes viennent des fichiers `config/*/parameters_*.yml`. Le code reçoit des
  arguments valorisés par la configuration à l'exécution.
- **Emplacements.** Tables, schémas et registres sont décrits par les paramètres
  (`DBNAME`, `CATALOG_ALIAS`, `RESULT_SCHEMA`, `STATE`…). Le catalogue les répète, et
  `kedro trade config-check` vérifie que les deux concordent.
- **Poignées.** Un nœud ne reçoit jamais un dataset qu'il écrit : il construit sa poignée
  depuis `ducklake.catalogs` et la renvoie en sortie.
- **Tags d'un nœud.** Chaque nœud porte exactement un tag `experiment.*` (son expérience
  MLflow) et les tags `cadence.*` des cadences qui l'exécutent.
- **Après toute modification des pipelines, des tags ou de `argo.yml`** : lancer
  `uv run kedro trade render-argo`. On commite ensuite `helm/trade-analysis-pipeline/files/`.
- **Verrou méthodologique** (`trade_analysis/methodology.lock`), après une montée de
  version de `tradestat` ou un changement de ses sources déclarées. Si
  `kedro trade methodology check` échoue, on décide nom par nom :
  - `lock --bump <nom>` si les valeurs changent : la `revision` entre dans les empreintes
    de fraîcheur, ce qui recalcule tout ce qui dépend du nom ;
  - `lock --accept <nom>` si aucune valeur ne change : seul `code_hash` est mis à jour.
- **Recalcul ponctuel** :
  - `kedro trade invalidate-freshness` invalide des empreintes de fraîcheur, avec un
    périmètre (étape, métriques, déclarants, produits, périodes, millésimes) ;
  - à la soumission d'un workflow, le paramètre `force-steps` force des étapes.
- **Colonnes de restitution** : elles se modifient par `config/base/parameters_serving.yml`
  (requêtes et colonnes des tables de service), jamais dans le code.
- **Jeux au contrat de données** (`serving.DATASETS`) : déclarés dans le même fichier, avec leur
  périmètre (`DATASET_SCOPE`), qui borne leur taille : chaque jeu est lu en mémoire puis réécrit à
  chaque publication. Ils lisent les tables plates déjà écrites (`$served_<table>`), jamais un
  second calcul. Un jeu non conforme annule toute la publication, tables de Superset comprises.
  Après une modification de `DATASETS` ou de `exposure.py` : `uv run kedro trade api-fragment`,
  puis on commite `deploy/platform/project.yaml`. Les blocs `api` entre les marqueurs
  `api-fragment` ne se modifient jamais à la main.
- **Contrôles des rapports de run** : ils se modifient par
  `config/base/parameters_tracking.yml`. Une métrique visée doit être réellement émise par
  son nœud, ce que vérifie `tests/tracking/test_checks_target_emitted_metrics.py`.
- **Tableau de bord** : après une modification de `superset/` ou de
  `tools/superset_bundle.py`, lancer `uv run python tools/sync_chart_files.py`.
- **Fichiers rendus, jamais modifiés à la main** :
  - blocs `api` de `deploy/platform/project.yaml` (`kedro trade api-fragment`) ;
  - `helm/trade-analysis-pipeline/files/` (`render-argo`, `armature chart sync`) ;
  - `helm/trade-analysis-pipeline/values.schema.json` (`armature chart sync`) ;
  - `trade_analysis/methodology.lock` ;
  - `helm/trade-analysis-dashboard/files/dashboard/` et `files/superset_bundle.py`
    (`tools/sync_chart_files.py`) ; `import_dashboard.py` et `superset_serving.py` du même
    dossier sont propres au chart et se modifient à la main.
- **Contrat externe.** La production ne doit rien voir changer :
  - catalogues, schémas et chemins S3 ;
  - empreintes de fraîcheur ;
  - expériences et tags MLflow ;
  - ressources Argo ;
  - secrets.

  `tests/test_fingerprints.py` (empreintes de `cloud` et `demo`) et
  `tests/test_external_contract.py` (noms de `cloud`) le vérifient contre `tests/data/`.
  Une différence voulue se régénère (`uv run python -m tests.fingerprints --write`,
  `uv run python -m tests.contract --write`) et se justifie dans le message de commit.
- **Instance.** Ni le namespace, ni le bucket, ni le point d'accès S3 ne sont dans l'image :
  bucket et point d'accès sont lus par `${trade.env:S3_BUCKET,…}` et
  `${trade.env:AWS_S3_ENDPOINT,…}`, dont les valeurs par défaut sont celles du chart.
  `deploy/platform/` ne porte aucune valeur d'instance : seulement des variables `${…}`
  dans `instanceValues`.
- **Recette `demo`.** Environnement permanent, sur un périmètre réduit de données réelles :
  ses bases (`demo_*`, `demo_serving`), ses registres et ses fichiers (`trade/demo/`) ne sont
  jamais partagés avec `cloud` (`tests/test_environment_isolation.py`). Toute release y
  passe avant la production.

## Conventions de code

- Type hints systématiques ; conventions de l'API sklearn pour les transformations.
- Commentaires internes en français, à formulation nominale (`# Vérification des
  arguments`, pas `# Vérifier les arguments`), qui expliquent le « pourquoi ».
- Docstrings en anglais, style Google : description, `Args:`, `Returns:`, `Raises:`,
  `Examples:` (doctest quand possible).
- Aucun identifiant de document d'architecture ou de spécification dans le code, les
  commentaires ou les docstrings : la règle, sa motivation et les valeurs attendues sont
  écrites à l'endroit où elles servent.

## Déploiement

Le dépôt plateforme déploie le backend et le frontend par ArgoCD, dans deux environnements
qui partagent le namespace : `cloud` (production) et `demo` (recette). `deploy/platform/`
déclare le projet selon le contrat de ce dépôt :

- `project.yaml` : composants, environnements, bases, rôles `trade_writer` et
  `trade_reader`, secrets ;
- `values/` : valeurs des charts par composant et par environnement.

Son `README.md` décrit les secrets attendus, la publication d'une version (release-please,
étiquette `v*`, une release = une PR dans le dépôt plateforme) et le changement de
namespace.

Les charts se rendent sans cluster :

```bash
helm repo add inseefrlab-datavisualization https://inseefrlab.github.io/helm-charts-datavisualization
helm dependency build helm/trade-analysis-pipeline && helm dependency build helm/trade-analysis-dashboard
helm template trade helm/trade-analysis-pipeline -f deploy/platform/values/pipeline.yaml -f deploy/platform/values/pipeline-cloud.yaml
uv run pytest -rs tests/deploy tests/test_chart_files.py
```

Sous Windows, Helm s'exécute par WSL (`wsl -e helm`, `HELM_BIN="wsl -e helm"` pour les
tests).

Les tâches marquées 🔌 ont besoin du cluster (`kubectl`, `helm`, `argo`, accès aux
secrets) : vérifications sur `demo` puis en production. Elles se font depuis un service
VSCode Onyxia du namespace de l'instance, où `kubectl` et `helm` sont configurés. Toutes
les autres se font hors ligne, sur l'environnement `test`.

## Contrôles avant de rendre la main

```bash
uv run pytest                                   # -m "not slow" pour une boucle rapide
uv run lint-imports
uv run kedro trade config-check -e cloud        # puis base, demo, test
uv run kedro trade render-argo --check
uv run kedro trade methodology check
uv run armature chart sync --check helm/trade-analysis-pipeline
uv run kedro trade api-fragment --check
uv run armature platform check deploy/platform
```
