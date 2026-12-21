"""Tests du projet Kedro : métadonnées, réglages, registre des pipelines, commande projet.

Aucune connexion ni secret : la session se crée, le contexte se charge et la commande
``kedro trade config-check`` compare catalogue et paramètres sur chaque environnement.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def project() -> Path:
    """Projet Kedro initialisé (métadonnées de pyproject.toml, réglages du paquet)."""
    from kedro.framework.startup import bootstrap_project

    metadata = bootstrap_project(ROOT)
    assert metadata.package_name == "trade_analysis"
    assert metadata.project_name == "trade-analysis"
    return ROOT


def test_settings_use_config_folder_and_soft_parameter_merge(project: Path) -> None:
    """Configuration lue dans config/, paramètres fusionnés récursivement, hooks projet."""
    from kedro.framework.project import settings

    from armature.kedro.hooks import RunHooks
    from armature.kedro.mlflow_hook import GuardedMlflowHook
    from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS

    assert settings.CONF_SOURCE == "config"
    assert settings.CONFIG_LOADER_ARGS["merge_strategy"] == {"parameters": "soft"}
    assert {"argo", "mlflow"} <= set(settings.CONFIG_LOADER_ARGS["config_patterns"])
    assert {"trade.env", "trade.test_root"} <= set(settings.CONFIG_LOADER_ARGS["custom_resolvers"])
    # Hooks du projet dans l'ordre exigé, avec les filtres de périmètre du commerce
    run_hooks, mlflow_hook = settings.HOOKS
    assert isinstance(run_hooks, RunHooks) and isinstance(mlflow_hook, GuardedMlflowHook)
    assert tuple(run_hooks.scope_filters) == FORCE_SCOPE_FILTERS
    assert tuple(settings.DISABLE_HOOKS_FOR_PLUGINS) == ("kedro_mlflow",)


def test_python_m_trade_analysis_finds_the_project_run_command() -> None:
    """``python -m trade_analysis`` exécute la commande ``run`` du socle."""
    from kedro.framework.cli.utils import find_run_command

    from armature.kedro.cli import run

    assert find_run_command("trade_analysis") is run


def test_the_trade_group_holds_the_project_commands() -> None:
    """Commandes ``kedro trade …`` : celles du socle, l'administration et l'exposition à l'API."""
    from trade_analysis.cli import cli

    assert sorted(cli.commands["trade"].commands) == [
        "api-fragment", "config-check", "docs-config", "invalidate-freshness", "methodology",
        "render-argo", "run",
    ]


def test_registry_has_the_business_pipelines_and_both_cadences(project: Path) -> None:
    """Six pipelines métier, leur somme et les deux cadences planifiées."""
    from armature.kedro.config import load_parameters
    from trade_analysis.pipeline_registry import register_pipelines

    pipelines = register_pipelines(load_parameters("base"))
    assert set(pipelines) == {
        "downloads", "baci", "vulnerabilities", "synthesis", "serving", "maintenance",
        "__default__", "daily", "weekly",
    }
    assert len(pipelines["__default__"].nodes) == 16
    assert len(pipelines["daily"].nodes) == 4


@pytest.mark.parametrize("env", ["base", "demo", "cloud", "local"])
def test_session_loads_context_of_every_environment(project: Path, env: str) -> None:
    """La session se crée sur chaque environnement (paramètres, catalogue, identifiants)."""
    from kedro.framework.session import KedroSession

    with KedroSession.create(project_path=project, env=env) as session:
        context = session.load_context()
        assert context.env == env
        assert "runtime" in context.params
        assert "comtrade.tariffline" in context.catalog


@pytest.mark.parametrize("env", ["base", "cloud", "demo", "test"])
def test_config_check_command_passes(
    project: Path, env: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``kedro trade config-check`` : catalogue et paramètres cohérents, cron hebdomadaire compris."""
    from trade_analysis.cli import cli

    # Racine temporaire de l'environnement test (lue par le résolveur trade.test_root)
    monkeypatch.setenv("TRADE_TEST_ROOT", str(tmp_path))
    result = CliRunner().invoke(cli, ["trade", "config-check", "--env", env])
    assert result.exit_code == 0, result.output
    assert f"Environment '{env}'" in result.output


def test_config_check_refuses_a_weekly_cron_off_the_weekly_day(project: Path) -> None:
    """Le jour du cron hebdomadaire d'argo.yml répète runtime.WEEKLY_DAY (convention cron)."""
    from armature.kedro.config import load_config_section, load_parameters
    from trade_analysis.config_check import weekly_schedule_mismatches

    parameters, argo = load_parameters("base"), load_config_section("argo", "base")
    assert weekly_schedule_mismatches(parameters, {"argo": argo}) == []
    shifted = {**parameters, "runtime": {**parameters["runtime"], "WEEKLY_DAY": (parameters["runtime"]["WEEKLY_DAY"] + 1) % 7}}
    (message,) = weekly_schedule_mismatches(shifted, {"argo": argo})
    assert "workflow.entry_points.weekly.schedule" in message and "runtime.WEEKLY_DAY" in message
    # Projet sans point d'entrée hebdomadaire : rien à contrôler
    assert weekly_schedule_mismatches(parameters, {"argo": {"workflow": {"entry_points": {}}}}) == []
