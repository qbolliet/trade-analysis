"""Rapport HTML autonome : avec et sans plotly, tables tronquées."""

from __future__ import annotations

import sys

import pytest

from trade_analysis.reporting import figures
from armature.tracking.report import Check, RunReport, Units, build_report


def _report(sections) -> RunReport:
    return build_report(
        "process_baci_HS2017",
        metrics={"gravity/r_squared": 0.42},
        checks=[Check("gravity/r_squared", ">=", 0.5, "warning", "R² de la gravité")],
        units=Units(1, 1, 0),
        key_figures=["212 M flux"],
        sections=sections,
        context={"workflow_id": "wf-1"},
    )


class _Figure:
    """Figure factice : enregistre le mode d'inclusion de plotly.js demandé."""

    def __init__(self, name: str) -> None:
        self.name, self.calls = name, []

    def to_html(self, full_html: bool, include_plotlyjs) -> str:
        self.calls.append(include_plotlyjs)
        return f"<div>figure {self.name}</div>"


def test_with_plotly_the_baci_sections_carry_real_figures() -> None:
    pytest.importorskip("plotly")
    metrics = {
        "conversion/share_tonnage_missing": 0.02,
        "conversion/share_converted_from_other_units": 0.3,
        "gravity/r_squared": 0.7,
        "gravity/coefficients/log_dist": -0.8,
        "output/flows": 1000.0,
    }
    sections = figures.sections_baci(metrics, {})
    assert any(section.figures for section in sections)
    page = _report(sections).to_html(plotly_js="cdn")
    assert "plotly" in page.lower() and "Gravité" in page


def test_without_plotly_sections_keep_their_tables_but_lose_their_figures(monkeypatch) -> None:
    # Import de plotly rendu impossible : `None` dans sys.modules lève ImportError
    monkeypatch.setitem(sys.modules, "plotly", None)
    monkeypatch.setitem(sys.modules, "plotly.graph_objects", None)
    assert figures._plotly() is None
    metrics = {"gravity/r_squared": 0.7, "gravity/coefficients/log_dist": -0.8, "output/flows": 1000.0}
    sections = figures.sections_baci(metrics, {})
    assert sections and all(not section.figures for section in sections)
    gravity = next(section for section in sections if section.title == "Gravité")
    assert "Coefficients" in gravity.tables
    page = _report(sections).to_html()
    assert "Gravité" in page and "log_dist" in page and "plotly" not in page.lower()


def test_every_trade_step_declares_its_report_layout() -> None:
    # Registre du projet : une mise en page complète par étape du pipeline du commerce
    steps = ("download", "baci", "partners", "network", "synthesis", "coherence", "serving", "maintenance")
    assert figures.SECTIONS.steps == steps
    assert figures.SECTIONS.layout("download") == (figures.key_figures_downloads, figures.sections_downloads)
    assert all(None not in figures.SECTIONS.layout(step) for step in steps)
    assert figures.SECTIONS.layout("unknown") == (None, None)
