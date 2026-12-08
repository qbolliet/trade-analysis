"""La tâche Kedro ``publish_serving`` publie son rapport de run dans un vrai run MLflow local."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.conftest import build_serving_world, run_publish_serving

pytestmark = pytest.mark.slow

# Identifiant de l'exécution simulée
WORKFLOW_ID = "trade-pipeline-daily-abcde"


@pytest.fixture
def node_env(monkeypatch: pytest.MonkeyPatch, mlflow_uri: str) -> None:
    """Variables posées dans le pod par le rendu Argo : serveur, expérience, exécution."""
    from trade_analysis.pipelines.tags import EXPERIMENT_SERVING

    monkeypatch.setenv("MLFLOW_TRACKING_URI", mlflow_uri)
    # Expérience de la tâche : valeur de son tag `experiment.*`
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", EXPERIMENT_SERVING.split(".", 1)[1])
    monkeypatch.setenv("WORKFLOW_ID", WORKFLOW_ID)


def _only_run(uri: str):
    import mlflow

    client = mlflow.tracking.MlflowClient(tracking_uri=uri)
    runs = client.search_runs([e.experiment_id for e in client.search_experiments()])
    assert len(runs) == 1
    return client, runs[0]


def test_successful_publication_carries_a_healthy_report(tmp_path: Path, node_env, monkeypatch, mlflow_uri) -> None:
    world = build_serving_world(tmp_path)
    run_publish_serving(world, monkeypatch)

    client, run = _only_run(mlflow_uri)
    assert client.get_experiment(run.info.experiment_id).name == "trade-04-serving"
    assert run.info.run_name == f"publish_serving-{WORKFLOW_ID}"
    assert run.info.status == "FINISHED"
    tags = run.data.tags
    assert tags["health"] == "ok" and tags["node"] == "publish_serving"
    assert tags["workflow_id"] == WORKFLOW_ID
    assert tags["mlflow.note.content"].startswith("### ✅ publish_serving — ok")
    assert "env `base`" in tags["mlflow.note.content"]
    assert run.data.metrics["checks/n_failed"] == 0 and run.data.metrics["serving/cell_scores/rows"] > 0
    report_files = {a.path for a in client.list_artifacts(run.info.run_id, "report")}
    assert {"report/summary.md", "report/report.html", "report/checks.csv"} <= report_files


def test_failed_publication_is_reported_before_the_task_fails(tmp_path: Path, node_env, monkeypatch, mlflow_uri) -> None:
    world = build_serving_world(tmp_path, omit=("comext",))
    with pytest.raises(Exception):
        run_publish_serving(world, monkeypatch)

    client, run = _only_run(mlflow_uri)
    assert run.data.tags["health"] == "failed"
    description = run.data.tags["mlflow.note.content"]
    assert description.startswith("### ❌ publish_serving — échec") and "Unités en échec" in description
    assert "failures.csv" in {a.path for a in client.list_artifacts(run.info.run_id)}


def test_an_uncaught_exception_publishes_the_reduced_description_and_fails_the_run(
    tmp_path: Path, node_env, monkeypatch, mlflow_uri
) -> None:
    world = build_serving_world(tmp_path)

    def boom(*args, **kwargs):
        raise RuntimeError("panne inattendue")

    monkeypatch.setattr("trade_analysis.pipelines.serving.nodes.publish_dashboard", boom)
    with pytest.raises(RuntimeError, match="panne inattendue"):
        run_publish_serving(world, monkeypatch)

    _, run = _only_run(mlflow_uri)
    assert run.info.status == "FAILED" and run.data.tags["health"] == "failed"
    assert run.data.tags["mlflow.note.content"].splitlines()[:2] == [
        "### ❌ publish_serving — échec", "`RuntimeError` : panne inattendue",
    ]
