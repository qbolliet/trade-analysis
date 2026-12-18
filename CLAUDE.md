# CLAUDE.md

Ce fichier guide Claude Code dans ce dépôt.

## Présentation

`trade-analysis` est le pipeline de production des vulnérabilités commerciales. Il couvre
tout le parcours :

1. téléchargement des flux Comtrade et Eurostat Comext ;
2. redressement BACI ;
3. indicateurs de vulnérabilité (partenaires, réseau) ;
4. synthèse multicritère et ses diagnostics de cohérence ;
5. publication d'un catalogue de service lu par un tableau de bord Superset.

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
| `helm/trade-analysis-pipeline/` | chart backend (dépendance OCI `armature-pipeline`) ; règle de version des deux charts : `helm/README.md` |
| `helm/trade-analysis-dashboard/` | chart frontend (Superset, import du tableau de bord) |
| `superset/` | export versionné du tableau de bord |
| `deploy/platform/` | fragment à reporter dans le dépôt plateforme |
| `tests/golden/split/` | références de non-régression du contrat externe de la production |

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
- **Contrôles des rapports de run** : ils se modifient par
  `config/base/parameters_tracking.yml`. Une métrique visée doit être réellement émise par
  son nœud, ce que vérifie `tests/tracking/test_checks_target_emitted_metrics.py`.
- **Tableau de bord** : après une modification de `superset/` ou de
  `tools/superset_bundle.py`, lancer `uv run python tools/sync_chart_files.py`.
- **Fichiers rendus, jamais modifiés à la main** :
  - `helm/trade-analysis-pipeline/files/` (`render-argo`, `armature chart sync`) ;
  - `helm/trade-analysis-pipeline/values.schema.json` (`armature chart sync`) ;
  - `trade_analysis/methodology.lock` ;
  - `helm/trade-analysis-dashboard/files/` (`tools/sync_chart_files.py`).
- **Contrat externe.** La production ne doit rien voir changer :
  - catalogues, schémas et chemins S3 ;
  - empreintes de fraîcheur ;
  - expériences et tags MLflow ;
  - ressources Argo ;
  - secrets.

  Les références `tests/golden/split/` le vérifient. Une différence n'est admise que si
  elle figure, justifiée, dans `tests/golden/split/allowed_changes.yml`.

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

Le backend et le frontend sont déployés par deux Applications ArgoCD du dépôt plateforme.
`deploy/platform/` est le fragment à y reporter :

- Applications ;
- valeurs `cloud` et `demo` ;
- secrets externes ;
- bases et rôles PostgreSQL.

Son `README.md` décrit les secrets attendus et la promotion d'une version.

Les charts se rendent sans cluster :

```bash
uv run python refactoring/update_golden.py --helm-deps   # dépendances des charts, une fois (réseau)
helm template trade helm/trade-analysis-pipeline -f deploy/platform/values-pipeline-cloud.yaml
```

Sous Windows, Helm s'exécute par WSL (`HELM_BIN="wsl -e helm"`).

Les tâches marquées 🔌 ont besoin du cluster (`kubectl`, `helm`, `argo`, accès aux
secrets) : bascule, adoption par ArgoCD, vérifications en production. Elles se font depuis
un service VSCode Onyxia du namespace `user-qbollietdgddi`, où `kubectl` et `helm` sont
configurés. Toutes les autres se font hors ligne, sur l'environnement `test`.

## Contrôles avant de rendre la main

```bash
uv run pytest                                   # -m "not slow" pour une boucle rapide
uv run lint-imports
uv run kedro trade config-check -e cloud        # puis base, demo, test
uv run kedro trade render-argo --check
uv run kedro trade methodology check
uv run armature chart sync --check helm/trade-analysis-pipeline
```
