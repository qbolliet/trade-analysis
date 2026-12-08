"""Rapport de run des tâches Kedro du projet : nom du run, contexte, publication gardée d'un échec.

Le hook du projet (``RunHooks`` du socle, avec les filtres de périmètre du commerce) nomme
le run de chaque tâche, prépare le contexte de son rapport et décrit un échec que le nœud
n'a pas pu rapporter lui-même ; la publication générique du rapport est couverte par les
tests du socle.
"""

from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from armature.kedro.hooks import RunHooks, run_context, run_tags
from armature.kedro.nodes import finish_step, node_reporting
from armature.steps.result import StepResult
from armature.tracking import CapturingTracker
from armature.tracking.publish import DESCRIPTION_TAG, build_node_report, node_context
from armature.tracking.sections import SectionsRegistry
from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS
from trade_analysis.reporting.figures import SECTIONS


@pytest.fixture
def tracker(monkeypatch: pytest.MonkeyPatch) -> CapturingTracker:
    """Tracker du run de la tâche, capturé à la place du run MLflow actif."""
    captured = CapturingTracker()
    monkeypatch.setattr("armature.tracking.publish.build_tracker", lambda **kwargs: captured)
    return captured


def _failed(hooks: RunHooks, error: BaseException, node: str) -> None:
    """Appelle le hook d'échec comme Kedro pour un nœud sans sortie de suivi."""
    hooks.on_node_error(error, SimpleNamespace(name=node, outputs=[]), SimpleNamespace(save=lambda *a: None))


class TestRunHooks:
    def test_run_name_uses_the_workflow_id_when_present(self) -> None:
        assert run_tags("process_baci_hs2017", "test", {}, {})["mlflow.runName"] == "process_baci_hs2017-local"
        tags = run_tags("process_baci_hs2017", "test", {}, {"WORKFLOW_ID": "wf-7k2qd"})
        assert tags["mlflow.runName"] == "process_baci_hs2017-wf-7k2qd"

    def test_context_and_links(self) -> None:
        environ = {"WORKFLOW_ID": "wf-1", "IMAGE_TAG": "sha-abc"}
        tracking = {"LINKS": {"ARGO_WORKFLOW": "https://argo/{workflow_id}"}}
        context = run_context("demo", tracking, environ, started_at=time.time())
        assert context["workflow_id"] == "wf-1" and context["env"] == "demo" and context["image"] == "sha-abc"
        assert context["links"] == {"DAG Argo": "https://argo/wf-1"}
        assert node_context({"CONTEXT": context}, time.time())["duration_s"] >= 0

    def test_link_needing_a_workflow_id_is_dropped_outside_a_workflow(self) -> None:
        tracking = {"LINKS": {"ARGO_WORKFLOW": "https://argo/{workflow_id}", "AUTRE": None}}
        assert "links" not in run_context("demo", tracking, {}, started_at=time.time())

    def test_a_failure_before_the_report_publishes_the_reduced_description(self, tracker) -> None:
        reporting = node_reporting("compute_synthetic_scores", {}, sections=SECTIONS)
        reporting.step = "synthèse"
        # Le hook ne masque jamais l'erreur : Kedro la relève ensuite
        _failed(RunHooks(FORCE_SCOPE_FILTERS), ValueError("boum"), "compute_synthetic_scores")
        assert tracker.tags["health"] == "failed"
        assert tracker.tags[DESCRIPTION_TAG].splitlines()[:3] == [
            "### ❌ compute_synthetic_scores — échec",
            "`ValueError` : boum",
            "Dernière étape atteinte : `synthèse`",
        ]

    def test_a_published_report_is_left_alone(self, tracker) -> None:
        reporting = node_reporting("n", {}, sections=SectionsRegistry())
        reporting.report_tracker = tracker
        failed = StepResult("s", 1, 0, failures={"a": "x"})
        with pytest.raises(Exception) as info:
            finish_step(failed, reporting=reporting)
        _failed(RunHooks(FORCE_SCOPE_FILTERS), info.value, "n")
        # Le rapport complet est conservé : pas de description réduite par-dessus
        assert "Unités en échec" in tracker.tags[DESCRIPTION_TAG]

    def test_report_merges_run_metrics_for_key_figures_and_sections(self) -> None:
        seen = {}
        sections = SectionsRegistry({
            "s": (
                lambda m: seen.setdefault("k", sorted(m)) and ["k"],
                lambda m, artifacts: seen.setdefault("s", sorted(m)) and [],
            )
        })
        tracking = {"CHECKS": {"n": [{"metric": "run/duration_seconds", "op": ">=", "threshold": 0}]}}
        report = build_node_report(
            StepResult("s", 1, 1, metrics={"x": 1.0}), node="n", tracking=tracking, sections=sections,
            context=node_context({}, time.time()),
        )
        assert "run/duration_seconds" in seen["k"] and seen["k"] == seen["s"]
        assert report.checks[-1].status == "passed"
