# Ligne de base des tests avant le découpage

Suite complète (tests lents compris), mesurée avant tout changement du découpage, pour
servir de point de comparaison aux étapes suivantes.

| Élément | Valeur |
|---|---|
| Date | 2026-12-03, lancement 16:16 (heure de Paris) |
| Commit | `fbd3e1a` (branche `refacto/split`), arbre de travail sans modification de code de production |
| Commande | `uv run python -m pytest -p no:cacheprovider -q --durations=15` |
| Plateforme | Windows 11 (10.0.26300), Python 3.13.4, uv 0.11.6 |
| Résultat | **1201 réussis, 0 échec, 23 ignorés** (1136 avertissements) |
| Durée | 1751,7 s (29 min 12 s) ; 29 min 20 s de bout en bout |

## Échecs préexistants

Aucun.

## Tests ignorés (23)

| Nombre | Test | Raison |
|---|---|---|
| 13 | `tests/aggregation/test_optimal_transport.py` | extra `optimal-transport` (solveur de Sinkhorn) non installé |
| 8 | `tests/deploy/test_manifest_schema.py` | binaire `helm` absent du `PATH` Windows (7) ; CLI `argo` absente (1) |
| 1 | `tests/test_docs_config.py` | `ruamel.yaml` non installé |
| 1 | `tests/tracking/test_report_html.py` | `plotly` non installé |

## Tests les plus longs

| Durée | Phase | Test |
|---|---|---|
| 218,9 s | appel | `tests/pipeline/test_kedro_run.py::test_full_runs_are_incremental_forcible_and_split_by_cadence` |
| 146,1 s | préparation | `tests/pipeline/test_kedro_mlflow_run.py::test_one_run_per_task_named_and_tagged` |
| 122,0 s | préparation | `tests/pipeline/test_maintenance_slow.py::test_two_hundred_upserts_are_compacted_expired_and_idempotent` |
| 81,4 s | appel | `tests/test_baci_steps.py::test_memory_of_the_passes_is_bounded_by_one_chunk` |
| 69,6 s | appel | `tests/pipeline/test_kedro_run.py::test_kedro_run_command_on_the_test_environment` |
| 68,7 s | appel | `tests/pipeline/test_kedro_mlflow_run.py::test_kedro_run_command_logs_its_task` |
| 61,1 s | appel | `tests/pipeline/test_kedro_mlflow_run.py::test_the_maintenance_closes_the_stale_runs_of_its_workflow` |
| 38,2 s | appel | `tests/pipeline/test_kedro_mlflow_run.py::test_project_run_command_passes_the_runtime_parameters` |
| 35,0 s | appel | `tests/test_scripts_synthesis_incremental_e2e.py::test_incremental_synthesis_and_coherence` |
| 28,0 s | appel | `tests/test_scripts_synthesis_parallel_e2e.py::test_scores_identical_for_one_and_two_processes` |

## Versions

| Paquet | Version |
|---|---|
| kedro | 1.7.0 |
| kedro-mlflow | 2.0.3 |
| argo-kedro | 0.1.41 |
| statflows | 0.4.1 |
| dt-ducklake-manager | 0.6.1 |
| duckdb | 2.0.0 |
| mlflow | 3.17.0 |
| pytest | 9.1.1 |
| pandas | 3.0.6 |
| helm | 4.1.4 (WSL Ubuntu 22.04, `wsl -e helm`) ; la CI des charts utilise 4.3.1 |

## Remarques

- `uv run pytest` échoue sur ce poste avant toute collecte (`uv trampoline failed to
  canonicalize script path`) : le lanceur `pytest.exe` de l'environnement virtuel pointe
  vraisemblablement vers l'ancien chemin du dépôt. `uv run python -m pytest` est équivalent
  et a été utilisé. Correctif suggéré, non appliqué : `uv sync --reinstall`.
- Cette mesure précède l'ajout des tests du découpage (`tests/test_split_manifest.py`,
  `tests/test_split_golden.py`, marqueur `split`). Ceux-ci s'exécutent par défaut ; les cas
  `k8s-*` requièrent Helm (`helm` dans le `PATH`, la variable `HELM_BIN`, ou à défaut
  `wsl -e helm`, détecté automatiquement sur ce poste) et les charts amont
  (`uv run python refactoring/update_golden.py --helm-deps`), sinon ils sont ignorés avec
  leur raison.
