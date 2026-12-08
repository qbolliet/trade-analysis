"""Tâche Kedro ``publish_serving`` de l'environnement base, sur des catalogues fichiers."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.conftest import build_serving_world, run_publish_serving

pytestmark = pytest.mark.slow


@pytest.fixture
def node_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Aucun suivi MLflow : la tâche publie sans serveur."""
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)


def test_the_task_publishes_the_serving_tables(tmp_path: Path, node_env, monkeypatch) -> None:
    world = build_serving_world(tmp_path)
    run_publish_serving(world, monkeypatch)
    with world.catalog.connect() as conn:
        assert conn.execute(
            f"SELECT count(*) FROM {world.catalog.qualified_name('cell_scores')}"
        ).fetchall()[0][0] > 0


def test_the_task_fails_when_a_source_is_missing(tmp_path: Path, node_env, monkeypatch) -> None:
    # Table Comext absente : la publication échoue et la tâche aussi (pod en échec)
    world = build_serving_world(tmp_path, omit=("comext",))
    with pytest.raises(Exception):
        run_publish_serving(world, monkeypatch)
