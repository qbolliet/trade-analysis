"""Recette en un jour : intervalles et jours de maintenance neutralisés par ``extra-params``.

Le paramètre ``extra-params`` d'un workflow est ajouté tel quel à l'argument
``--params`` de chaque tâche. Pendant la recette, il ramène à zéro les intervalles
minimaux de BACI, de la synthèse et de la cohérence, et place la maintenance lourde et
la sauvegarde sur le jour courant. Ces réglages doivent être lus par les étapes et
n'entrer dans aucune empreinte de fraîcheur : sinon la recette recalculerait tout, et la
production après elle.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Mapping

import pytest

from armature.ducklake.maintenance import is_weekly_day
from armature.freshness import RegistryEntry, UpstreamMark
from kedro.framework.cli.utils import _split_params
from trade_analysis.steps._config import (
    baci_config_from_params,
    coherence_config_from_params,
    incremental_settings,
    load_flows,
    load_synthesis_flows,
    load_synthesis_vintages,
    network_config_from_params,
    synthesis_config_from_params,
    vulnerability_config_from_params,
)
from trade_analysis.steps.baci import baci_is_new_data, baci_requested, baci_unit
from trade_analysis.steps.coherence import coherence_requested
from trade_analysis.steps.network import network_requested
from trade_analysis.steps.partners import partner_requested
from trade_analysis.steps.synthesis import skipped_by_cadence, synthesis_context_requested

PROJECT = Path(__file__).resolve().parents[1]
# Jeudi 2026-12-17, midi à Paris : jour courant de la recette dans ce test (3 = jeudi)
NOW = datetime(2026, 12, 17, 11, 0, tzinfo=timezone.utc)
RECIPE_DAY = 3


def recipe_extra_params(day: int) -> str:
    """Valeur d'``extra-params`` de la recette en un jour (``day`` : 0 = lundi … 6 = dimanche)."""
    return ",".join((
        "baci.REFRESH.MIN_INTERVAL_DAYS=0",
        "synthesis.SYNTHESIS.CADENCE.MIN_INTERVAL_DAYS=0",
        "synthesis.COHERENCE.CADENCE.MIN_INTERVAL_DAYS=0",
        f"maintenance.WEEKLY_DAY={day}",
        f"maintenance.BACKUP.WEEKLY_DAY={day}",
    ))


def _params(env: str, extra_params: str = "") -> Dict[str, Any]:
    """Paramètres d'un environnement, ``--params`` composé comme dans le manifeste Argo."""
    from kedro.framework.session import KedroSession
    from kedro.framework.startup import bootstrap_project

    # Argument --params des tâches : forçages vides du workflow, puis extra-params
    argument = (
        "runtime.FORCE_STEPS=,runtime.FORCE_METRICS=,runtime.FORCE_METHODS=,"
        + extra_params
    )
    bootstrap_project(PROJECT)
    runtime_params = _split_params(None, None, argument)
    with KedroSession.create(project_path=PROJECT, env=env, runtime_params=runtime_params) as session:
        return session.load_context().params


def _fingerprints(params: Mapping[str, Any]) -> Dict[str, Any]:
    """Empreintes de fraîcheur des étapes calculées, hors entrées issues des données."""
    vulnerabilities = params["vulnerabilities"]
    network_block = vulnerabilities["NETWORK_VULNERABILITIES"]
    synthesis_block = params["synthesis"]["SYNTHESIS"]
    synthesis_config = synthesis_config_from_params(synthesis_block.get("PARAMETERS") or {})
    synthesis_flows, _ = load_synthesis_flows(synthesis_block, vulnerabilities, synthesis_config)
    return {
        "baci": baci_requested(baci_config_from_params(params["baci"].get("PARAMETERS"))),
        "partners": partner_requested(
            vulnerability_config_from_params(vulnerabilities.get("PARAMETERS") or {}),
            load_flows(vulnerabilities),
        ),
        "network": network_requested(
            network_config_from_params(network_block.get("PARAMETERS") or {}), load_flows(network_block)
        ),
        "synthesis": synthesis_context_requested(
            synthesis_config,
            synthesis_block["SOURCES"],
            synthesis_block.get("FILTERS") or {},
            synthesis_flows,
            load_synthesis_vintages(synthesis_block, synthesis_config),
        ),
        "coherence": coherence_requested(
            coherence_config_from_params(params["synthesis"]["COHERENCE"].get("PARAMETERS") or {})
        ),
    }


@pytest.fixture(scope="module", params=["cloud", "demo"])
def recipe(request) -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Paramètres sans puis avec les réglages de la recette."""
    return _params(request.param), _params(request.param, recipe_extra_params(RECIPE_DAY))


def test_recipe_overrides_are_read(recipe) -> None:
    configured, overridden = recipe
    # Valeurs de la configuration : intervalles non nuls, jours hebdomadaires autres
    assert configured["baci"]["REFRESH"]["MIN_INTERVAL_DAYS"] > 0
    assert not is_weekly_day(NOW, configured["maintenance"]["WEEKLY_DAY"], "Europe/Paris")
    # Valeurs de la recette, telles que les étapes les lisent
    assert overridden["baci"]["REFRESH"]["MIN_INTERVAL_DAYS"] == 0
    for block in ("SYNTHESIS", "COHERENCE"):
        assert incremental_settings(overridden["synthesis"][block], n_jobs=1).min_interval_days == 0
    maintenance = overridden["maintenance"]
    timezone_name = maintenance["TIMEZONE"]
    assert is_weekly_day(NOW, maintenance["WEEKLY_DAY"], timezone_name)
    assert is_weekly_day(NOW, maintenance["BACKUP"]["WEEKLY_DAY"], timezone_name)
    # Aucune autre clé modifiée (les blocs voisins sont fusionnés, pas remplacés)
    assert overridden["maintenance"]["BACKUP"]["PATH_TEMPLATE"] == configured["maintenance"]["BACKUP"]["PATH_TEMPLATE"]
    assert overridden["synthesis"]["SYNTHESIS"]["PARAMETERS"] == configured["synthesis"]["SYNTHESIS"]["PARAMETERS"]


def test_recipe_overrides_lift_the_cadences(recipe) -> None:
    configured, overridden = recipe
    yesterday = NOW - timedelta(days=1)
    # Synthèse et cohérence calculées la veille : sautées sans la recette, pas avec
    for block in ("SYNTHESIS", "COHERENCE"):
        before = incremental_settings(configured["synthesis"][block], n_jobs=1).min_interval_days
        after = incremental_settings(overridden["synthesis"][block], n_jobs=1).min_interval_days
        assert skipped_by_cadence(yesterday, NOW, before, False)
        assert not skipped_by_cadence(yesterday, NOW, after, False)
    # Millésime BACI redressé la veille, dont les données amont ont changé depuis
    unit = baci_unit("HS2017")
    entry = RegistryEntry(
        unit, yesterday, upstream_watermark=yesterday,
        extra={"years_scope": [2017], "years_written": [2017]},
    )
    mark = UpstreamMark(NOW - timedelta(hours=1), None)
    scopes = {unit: [2017]}
    before = baci_is_new_data(scopes, configured["baci"]["REFRESH"], NOW)(unit, entry, mark)
    after = baci_is_new_data(scopes, overridden["baci"]["REFRESH"], NOW)(unit, entry, mark)
    assert (before, after) == (False, True)


def test_recipe_overrides_enter_no_fingerprint(recipe) -> None:
    configured, overridden = recipe
    assert _fingerprints(overridden) == _fingerprints(configured)


def test_recipe_extra_params_value() -> None:
    # Valeur à coller dans le paramètre extra-params du workflow (jeudi : 3)
    assert recipe_extra_params(3) == (
        "baci.REFRESH.MIN_INTERVAL_DAYS=0,"
        "synthesis.SYNTHESIS.CADENCE.MIN_INTERVAL_DAYS=0,"
        "synthesis.COHERENCE.CADENCE.MIN_INTERVAL_DAYS=0,"
        "maintenance.WEEKLY_DAY=3,maintenance.BACKUP.WEEKLY_DAY=3"
    )
