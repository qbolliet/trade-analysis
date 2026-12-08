"""Tâche Kedro ``process_baci_hs2017`` de bout en bout sur le monde simulé, avec rapport de run MLflow.

Les tâches tournent chacune dans leur propre session, comme dans un pod Argo, sur
l'environnement ``test`` : téléchargement Comtrade et préparation BACI (clients factices de
``tests/pipeline/fakes.py``), puis redressement du millésime HS2017. Le run MLflow local qui
en résulte sert aussi à la vérification manuelle du rapport (``pytest --basetemp=<dossier>``
conserve le magasin).
"""

from __future__ import annotations

import time
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.slow

pytest.importorskip("dt_ducklake_manager")

# Racine du dépôt (projet Kedro), tâche observée et identifiant de l'exécution simulée
PROJECT = Path(__file__).resolve().parents[2]
TASK = "process_baci_hs2017"
WORKFLOW_ID = "trade-pipeline-weekly-7k2qd"


def _run_task(task: str) -> None:
    """Exécute une tâche dans une nouvelle session, comme un pod (FusedRunner d'argo-kedro)."""
    from argo_kedro.runners import FusedRunner
    from kedro.framework.session import KedroSession

    with KedroSession.create(project_path=PROJECT, env="test") as session:
        session.run(
            pipeline_names=["__default__"], node_names=[task], runner=FusedRunner(pipeline_name="__default__")
        )


@pytest.fixture
def baci_tasks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mlflow_uri: str):
    """Catalogue Comtrade simulé téléchargé et périmètre BACI préparé, MLflow sur un magasin local."""
    from kedro.framework.startup import bootstrap_project

    from armature.kedro import config
    from trade_analysis.pipelines.tags import EXPERIMENT_BACI

    root = tmp_path / "trade"
    root.mkdir()
    monkeypatch.setenv("TRADE_TEST_ROOT", str(root))
    monkeypatch.setenv("KEDRO_ENV", "test")
    monkeypatch.setenv("KEDRO_DISABLE_TELEMETRY", "true")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", mlflow_uri)
    # Variables posées dans le pod par le rendu Argo : expérience (tag `experiment.*` de la
    # tâche), exécution et image
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", EXPERIMENT_BACI.split(".", 1)[1])
    monkeypatch.setenv("WORKFLOW_ID", WORKFLOW_ID)
    monkeypatch.setenv("IMAGE_TAG", "sha-6f24c6c")
    config._cached_section.cache_clear()
    bootstrap_project(PROJECT)
    for task in ("download_comtrade", "prepare_baci"):
        _run_task(task)
    yield SimpleNamespace(root=root, uri=mlflow_uri)
    config._cached_section.cache_clear()


def _run_of_task(uri: str):
    """Unique run MLflow de la tâche observée."""
    import mlflow

    client = mlflow.tracking.MlflowClient(tracking_uri=uri)
    runs = client.search_runs(
        [e.experiment_id for e in client.search_experiments()], filter_string=f"tags.node = '{TASK}'"
    )
    assert len(runs) == 1
    return client, runs[0]


def test_the_task_publishes_the_baci_run_report(baci_tasks, monkeypatch) -> None:
    # Métriques système (onglet « System metrics ») : psutil est dans l'extra `mlflow` du socle
    monkeypatch.setenv("MLFLOW_ENABLE_SYSTEM_METRICS_LOGGING", "true")
    monkeypatch.setenv("MLFLOW_SYSTEM_METRICS_SAMPLING_INTERVAL", "0.5")

    # Le run simulé est trop court pour qu'un échantillon système soit journalisé : le
    # redressement est ralenti de quelques intervalles d'échantillonnage (l'étape lit
    # l'exécuteur des passes dans son module à chaque appel)
    from tradestat.trade import processing

    real_run_baci_passes = processing.run_baci_passes

    def slow_run_baci_passes(*args, **kwargs):
        time.sleep(2.5)
        return real_run_baci_passes(*args, **kwargs)

    monkeypatch.setattr(processing, "run_baci_passes", slow_run_baci_passes)
    _run_task(TASK)

    client, run = _run_of_task(baci_tasks.uri)
    assert client.get_experiment(run.info.experiment_id).name == "trade-02-baci"
    assert run.info.run_name == f"{TASK}-{WORKFLOW_ID}"
    assert run.info.status == "FINISHED"
    tags, metrics = run.data.tags, run.data.metrics

    # Description : titre, contexte d'exécution, unités, contrôles, chiffres clés, ressources
    description = tags["mlflow.note.content"]
    lines = description.splitlines()
    assert lines[0].startswith("### ") and TASK in lines[0]
    assert lines[1].startswith(f"Exécution `{WORKFLOW_ID}` · env `test` · image `sha-6f24c6c` · ")
    assert "| Unités prévues | Réussies | En échec |" in description and "| 1 millésime (5 années éligibles) | 1 | 0 |" in description
    assert "**Contrôles** :" in description and "**Chiffres clés** :" in description
    assert description.rstrip().endswith("ressources (System metrics)")
    assert tags["health"] in ("ok", "warning") and tags["node"] == TASK

    # Métriques hiérarchisées par « / » (Model metrics) et contrôles
    assert metrics["output/flows"] > 0 and "gravity/r_squared" in metrics and metrics["coverage/years_eligible"] == 5
    assert not any(name.startswith("baci.") for name in metrics)
    assert metrics["checks/n_failed"] == 0 and metrics["run/duration_seconds"] > 0
    # Traitement par passes : durées par passe, lignes et pic mémoire par année ;
    # fichiers de travail supprimés en fin de passe réussie (KEEP_WORK_FILES false)
    assert {f"passes/{name}/seconds" for name in ("P0", "S1", "P1", "P2", "P3", "S2", "P4", "P5")} <= set(metrics)
    assert "output/rows" in metrics and "memory/peak_mb" in metrics
    assert [m.step for m in client.get_metric_history(run.info.run_id, "output/rows")] == [
        2018, 2019, 2020, 2021, 2022
    ]
    assert not any((baci_tasks.root / "work").rglob("*.parquet"))

    # Artefacts : rapport HTML (une section par étape BACI), résumé, contrôles, tables
    files = {a.path for a in client.list_artifacts(run.info.run_id, "report")}
    assert files == {"report/summary.md", "report/report.html", "report/checks.csv"}
    tables = {a.path for a in client.list_artifacts(run.info.run_id, "tables")}
    assert {"tables/conversion_rates.csv", "tables/gravity_coefficients.csv", "tables/sigma_by_country.csv",
            "tables/rows_by_year.csv"} <= tables
    html = Path(client.download_artifacts(run.info.run_id, "report/report.html")).read_text(encoding="utf-8")
    for section in ("Conversion en tonnes", "Fobisation", "Gravité", "Qualité des déclarants",
                    "Valorisation et réconciliation", "NES", "Harmonisation de nomenclature", "Sortie",
                    "Temps et ressources"):
        assert f"<h2>{section}" in html, section
    summary = Path(client.download_artifacts(run.info.run_id, "report/summary.md")).read_text(encoding="utf-8")
    assert summary == description

    # Onglet « System metrics » : métriques `system/*` échantillonnées par MLflow
    system = client.get_metric_history(run.info.run_id, "system/cpu_utilization_percentage")
    assert system, "aucune métrique système : psutil ou la variable d'environnement manque"


def test_a_failing_vintage_gets_its_failure_report_and_the_task_still_fails(baci_tasks, monkeypatch) -> None:
    from tradestat.trade import processing

    def boom(*args, **kwargs):
        raise ValueError("gravité impossible")

    monkeypatch.setattr(processing, "run_baci_passes", boom)
    # Un pod par millésime : la tâche relève l'erreur du millésime, une fois son rapport publié
    with pytest.raises(ValueError, match="gravité impossible"):
        _run_task(TASK)

    _, run = _run_of_task(baci_tasks.uri)
    assert run.info.status == "FAILED"
    description = run.data.tags["mlflow.note.content"]
    # Rapport complet de l'échec (unités, contrôles), et non la description réduite d'une
    # exception levée avant le rapport
    assert description.splitlines()[0] == f"### ❌ {TASK} — échec"
    assert "**Unités en échec** (1) :\n- `HS2017` : ValueError: gravité impossible" in description
    assert run.data.tags["health"] == "failed"
