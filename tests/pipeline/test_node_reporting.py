"""Rapport de run des nœuds Kedro du projet : pas des millésimes, ordre de publication, sections.

La construction générique du rapport d'un nœud est couverte par les tests du socle
(``tests/armature/test_node_report.py``).

Tests sans MLflow : les trackers sont des ``CapturingTracker``.
"""

from __future__ import annotations

from dataclasses import fields
from fnmatch import fnmatchcase


from armature.tracking import CapturingTracker
from armature.tracking.publish import node_unit_runs
from armature.tracking.sections import SectionsRegistry
from trade_analysis.reporting.metrics import vintage_step

TRACKING = {
    "CHECKS": {
        "compute_network_vulnerabilities": [
            {"metric": "network/import/cells/n_total", "op": ">", "threshold": 0, "label": "Cellules"}
        ]
    },
    "REPORT": {"HTML": False},
}
# Registre vide : ces tests portent sur les contrôles et la publication, pas sur les sections
NO_SECTIONS = SectionsRegistry()


# ── Rapport d'un nœud ──────────────────────────────────────────────────────


def test_unit_runs_log_into_the_node_run_at_the_vintage_step() -> None:
    calls = []

    class _Recorder(CapturingTracker):
        def log_metrics(self, metrics, step=None):
            calls.append((dict(metrics), step))

    with node_unit_runs(_Recorder(), unit_step=vintage_step)("HS2017", {"vintage": "HS2017"}) as run:
        run.tracker.log_metrics({"network/import/cells/n_total": 4.0})
        run.tracker.log_metrics({"timing/seconds": 1.0}, step=3)
    assert calls == [({"network/import/cells/n_total": 4.0}, 2017), ({"timing/seconds": 1.0}, 3)]


# ── Sections des métriques des étapes ──────────────────────────────────────


def test_every_baci_report_field_lands_in_a_pd13_section() -> None:
    from tradestat.trade.processing.baci import BaciReport
    from trade_analysis.steps.baci import BACI_REPORT_SECTIONS, baci_section_metrics

    report = BaciReport(flows=3, regime_country_years=2, total_reconciled_value=1.5)
    metrics = baci_section_metrics(report)
    sections = {"output", "valuation", "conversion", "gravity", "reconciliation", "quality", "nes"}
    assert metrics and {name.split("/")[0] for name in metrics} <= sections
    assert set(BACI_REPORT_SECTIONS) <= {f.name for f in fields(BaciReport)}
    assert metrics["output/flows"] == 3.0 and metrics["valuation/regime_country_years"] == 2.0


# ── Configuration du suivi ─────────────────────────────────────────────────


def test_stale_run_experiments_are_the_experiments_of_the_nodes() -> None:
    from armature.kedro.config import load_parameters
    from trade_analysis.pipeline_registry import register_pipelines

    parameters = load_parameters("base")
    tags = {
        tag.split(".", 1)[1]
        for node in register_pipelines(parameters)["__default__"].nodes
        for tag in node.tags
        if tag.startswith("experiment.")
    }
    assert set(parameters["tracking"]["STALE_RUNS"]["EXPERIMENTS"]) == tags


def test_every_reporting_node_reads_the_tracking_parameters() -> None:
    from armature.kedro.config import load_parameters
    from trade_analysis.pipeline_registry import register_pipelines

    parameters = load_parameters("base")
    pipeline = register_pipelines(parameters)["__default__"]
    inner = [node for task in pipeline.nodes for node in getattr(task, "_nodes", [task])]
    reporting = [node.name for node in inner if "params:tracking" in node.inputs]
    expected = [
        "audit_coverage_eurostat", "audit_coverage_comtrade", "prepare_baci",
        "compute_partner_vulnerabilities", "compute_network_vulnerabilities",
        "compute_synthetic_scores", "compute_synthesis_coherence", "publish_serving", "maintain_ducklake",
    ]
    assert set(expected) <= set(reporting)
    assert any(fnmatchcase(name, "process_baci_*") for name in reporting)
