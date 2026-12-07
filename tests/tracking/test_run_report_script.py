"""Glue des scripts transitoires : nom de run, contexte, publication gardée d'un échec.

Ces tests visent ``scripts._run_report`` (projet) ; la publication générique du rapport
est couverte par les tests du socle (``tests/armature/test_publish_run_report.py``).
"""

from __future__ import annotations

import logging

import pytest

from armature.tracking import CapturingTracker
from armature.tracking.publish import DESCRIPTION_TAG
from armature.tracking.report import Units
from scripts._run_report import RunScope, guarded_run, load_tracking_config, run_name


class TestScriptGlue:
    def test_run_name_uses_the_workflow_id_when_present(self, monkeypatch) -> None:
        monkeypatch.delenv("WORKFLOW_ID", raising=False)
        assert run_name("baci-HS2017-2026", "process_baci_HS2017") == "baci-HS2017-2026"
        monkeypatch.setenv("WORKFLOW_ID", "wf-7k2qd")
        assert run_name("baci-HS2017-2026", "process_baci_HS2017") == "process_baci_HS2017-wf-7k2qd"

    def test_scope_context_and_links(self, monkeypatch) -> None:
        monkeypatch.setenv("WORKFLOW_ID", "wf-1")
        monkeypatch.setenv("PROFILE", "demo")
        monkeypatch.setenv("IMAGE_TAG", "sha-abc")
        scope = RunScope("n", {"LINKS": {"ARGO_WORKFLOW": "https://argo/{workflow_id}"}})
        context = scope.context()
        assert context["workflow_id"] == "wf-1" and context["env"] == "demo" and context["image"] == "sha-abc"
        assert context["links"] == {"DAG Argo": "https://argo/wf-1"} and context["duration_s"] >= 0

    def test_link_needing_a_workflow_id_is_dropped_outside_a_workflow(self, monkeypatch) -> None:
        monkeypatch.delenv("WORKFLOW_ID", raising=False)
        scope = RunScope("n", {"LINKS": {"ARGO_WORKFLOW": "https://argo/{workflow_id}", "AUTRE": None}})
        assert "links" not in scope.context()

    def test_missing_configuration_is_a_warning_not_an_error(self, tmp_path, caplog) -> None:
        with caplog.at_level(logging.WARNING):
            assert load_tracking_config(str(tmp_path / "absent.yaml")) == {}
        assert "unreadable" in caplog.text

    def test_guarded_run_publishes_the_reduced_description_then_reraises(self) -> None:
        tracker = CapturingTracker()
        scope = RunScope("compute_synthetic_scores", {}, step="synthèse")
        with pytest.raises(ValueError, match="boum"):
            with tracker, guarded_run(scope, tracker):
                raise ValueError("boum")
        assert tracker.tags["health"] == "failed"
        assert tracker.tags[DESCRIPTION_TAG].splitlines()[:3] == [
            "### ❌ compute_synthetic_scores — échec",
            "`ValueError` : boum",
            "Dernière étape atteinte : `synthèse`",
        ]

    def test_guarded_run_leaves_a_published_report_alone(self) -> None:
        tracker = CapturingTracker()
        scope = RunScope("n", {})
        with pytest.raises(RuntimeError):
            with tracker, guarded_run(scope, tracker):
                scope.publish(tracker, scope.build(metrics={}, units=Units(1, 0, 1), failures={"a": "x"}))
                raise RuntimeError("agrégée")
        # Le rapport complet est conservé : pas de description réduite par-dessus
        assert "Unités en échec" in tracker.tags[DESCRIPTION_TAG]

    def test_guarded_run_does_not_intercept_system_exit_or_interrupt(self) -> None:
        for exc in (SystemExit(1), KeyboardInterrupt()):
            tracker = CapturingTracker()
            with pytest.raises(type(exc)):
                with tracker, guarded_run(RunScope("n", {}), tracker):
                    raise exc
            assert tracker.tags == {}

    def test_build_merges_run_metrics_for_key_figures_and_sections(self) -> None:
        seen = {}
        scope = RunScope("n", {"CHECKS": {"n": [{"metric": "run/duration_seconds", "op": ">=", "threshold": 0}]}})
        report = scope.build(
            metrics={"x": 1.0},
            units=Units(1, 1, 0),
            key_figures=lambda m: seen.setdefault("k", sorted(m)) and ["k"],
            sections=lambda m: seen.setdefault("s", sorted(m)) and [],
        )
        assert "run/duration_seconds" in seen["k"] and seen["k"] == seen["s"]
        assert report.checks[-1].status == "passed"
