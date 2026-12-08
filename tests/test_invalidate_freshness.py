"""Tests des déclarations d'invalidation du commerce (``kedro trade invalidate-freshness``).

Le mécanisme est testé avec un projet fictif dans ``tests/armature/test_invalidation.py`` ;
ici : noms d'empreintes de chaque étape, sens de flux qualifiant une métrique, filtres de
périmètre applicables, registres désignés par le catalogue, invalidation d'un registre
local fictif et codes de sortie de la commande.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from armature.freshness import (
    ForceSpec,
    FreshnessRegistry,
    RegistryEntry,
    Unit,
    units_to_compute,
)
from armature.kedro.invalidation import invalidate
from trade_analysis.invalidation import INVALIDATION

T0 = datetime(2026, 9, 1, tzinfo=timezone.utc)
# Empreintes qualifiées par sens de flux, comme celles de l'étape partenaires
REQUESTED = {"HHI/import": "h", "HHI/export": "x", "CDI2/import": "c", "CDI3/import": "d"}
FR = Unit.of(classification="HS2022", reporter="FR", product="280530")
DE = Unit.of(classification="HS2022", reporter="DE", product="854140")


def _registry(tmp_path: Path) -> FreshnessRegistry:
    return FreshnessRegistry(
        f"{tmp_path.as_posix()}/state/{{classification}}/{{reporter}}.json", None, "partners",
        shard_of=lambda unit: unit.key,
    )


@pytest.fixture
def load(tmp_path: Path):
    """Chargeur de registre sur un registre partenaires enregistré portant FR et DE."""
    registry = _registry(tmp_path)
    for unit in (FR, DE):
        registry.upsert(RegistryEntry(unit, T0, T0, dict(REQUESTED), "first"))
    registry.save()
    return lambda name: _registry(tmp_path)


def _stale(tmp_path: Path):
    return set(units_to_compute([FR, DE], _registry(tmp_path), {}, REQUESTED, ForceSpec(), step="partners"))


@pytest.fixture(scope="module")
def parameters():
    from armature.kedro.config import load_parameters

    return load_parameters("base")


def test_steps_follow_the_registries_of_the_pipeline() -> None:
    assert INVALIDATION.step_names == ("partners", "network", "baci", "synthesis", "coherence")
    assert [INVALIDATION.step(step).registry_dataset for step in INVALIDATION.step_names] == [
        f"state.{step}" for step in INVALIDATION.step_names
    ]


def test_step_names(parameters) -> None:
    assert INVALIDATION.step("partners").known_names(parameters) == ("HHI", "CDI2", "CDI3", "concordance")
    assert "SPOF" in INVALIDATION.step("network").known_names(parameters)
    assert INVALIDATION.step("baci").known_names(parameters) == ("baci",)
    assert INVALIDATION.step("coherence").known_names(parameters) == ("coherence",)


def test_synthesis_names_are_the_configured_methods(parameters) -> None:
    names = INVALIDATION.step("synthesis").known_names(parameters)
    assert names[:2] == ("synthesis", "consensus") and len(names) > 2
    method = names[2]
    assert INVALIDATION.resolve_names("synthesis", [method, "synthesis"], parameters) == {method, "synthesis"}
    with pytest.raises(ValueError, match="Unknown name"):
        INVALIDATION.resolve_names("synthesis", ["not_a_method"], parameters)


def test_a_metric_is_qualified_by_a_flow_direction(parameters) -> None:
    assert INVALIDATION.resolve_names("partners", ["HHI/export"], parameters) == {"HHI/export"}
    with pytest.raises(ValueError, match="Unknown name"):
        INVALIDATION.resolve_names("partners", ["HHI/transit"], parameters)


@pytest.mark.parametrize(
    ("step", "scope"),
    [("network", {"reporters": "FR"}), ("synthesis", {"products": "28"}), ("baci", {"reporters": "FR"})],
)
def test_inapplicable_filters_are_refused(step: str, scope) -> None:
    with pytest.raises(ValueError, match="does not apply"):
        INVALIDATION.build_scope(step, scope)


def test_filters_accept_both_separators() -> None:
    scope = INVALIDATION.build_scope("partners", {"products": "28,8541", "reporters": "FR;DE"})
    assert scope.scope_values("products") == ("28", "8541")
    assert INVALIDATION.build_scope("baci", {"vintages": "HS2017"}).scope_values("vintages") == ("HS2017",)
    assert INVALIDATION.build_scope("synthesis", {"periods": "2023"}).scope_values("periods") == ("2023",)


def test_invalidation_then_next_pass_recomputes(tmp_path: Path, load, parameters) -> None:
    outcome = invalidate(
        INVALIDATION, "partners", load=load, parameters=parameters, names=["HHI"], scope={"reporters": "FR"}
    )
    assert outcome.units == (FR,)
    assert _stale(tmp_path) == {FR}


def test_qualified_name_invalidates_only_its_direction(tmp_path: Path, load, parameters) -> None:
    invalidate(INVALIDATION, "partners", load=load, parameters=parameters, names=["HHI/export"])
    assert set(_registry(tmp_path).get(FR).fingerprints) == {"HHI/import", "CDI2/import", "CDI3/import"}


def test_synthesis_method_invalidated_on_one_period(tmp_path: Path, parameters) -> None:
    """Une méthode configurée s'invalide seule, sur les contextes du périmètre."""
    from trade_analysis.steps.synthesis import context_registry

    def _synthesis_registry() -> FreshnessRegistry:
        return context_registry(
            {"STATE": {"PATH_TEMPLATE": f"{tmp_path.as_posix()}/synthesis/{{TIME_PERIOD}}.json"}},
            None, "synthesis", ("hs_vintage", "freq", "flow", "indicators", "TIME_PERIOD"),
        )

    method = INVALIDATION.step("synthesis").known_names(parameters)[2]
    fingerprints = {method: "m", "consensus": "c", "synthesis": "s"}
    contexts = [
        Unit.of(hs_vintage="HS2022", freq="A", flow="1", indicators="V", TIME_PERIOD=period)
        for period in ("2022", "2023")
    ]
    registry = _synthesis_registry()
    for unit in contexts:
        registry.upsert(RegistryEntry(unit, T0, T0, dict(fingerprints), "first"))
    registry.save()

    invalidate(
        INVALIDATION, "synthesis", load=lambda name: _synthesis_registry(), parameters=parameters,
        names=[method], scope={"periods": "2023"},
    )
    reread = _synthesis_registry()
    assert set(reread.get(contexts[1]).fingerprints) == {"consensus", "synthesis"}
    assert reread.get(contexts[0]).fingerprints == fingerprints


@pytest.mark.parametrize("step", INVALIDATION.step_names)
def test_demo_catalog_designates_the_registry_of_each_step(step: str) -> None:
    """Environnement demo : registres sous trade/demo/, nommés par l'étape."""
    from kedro.framework.session import KedroSession
    from kedro.framework.startup import bootstrap_project

    from armature.kedro.config import project_path
    from armature.kedro.config_check import ExpectedRegistry, designated

    root = project_path("trade_analysis")
    bootstrap_project(root)
    with KedroSession.create(project_path=root, env="demo") as session:
        dataset = session.load_context().catalog.get(INVALIDATION.step(step).registry_dataset)
    registry = designated(dataset)
    assert isinstance(registry, ExpectedRegistry) and registry.step == step
    assert registry.path_template.startswith("trade/demo/")


def test_the_command_refuses_an_unknown_name_and_documents_itself() -> None:
    from click.testing import CliRunner
    from kedro.framework.project import configure_project

    from trade_analysis.cli import cli

    # Projet configuré avant la commande : réglages et catalogue trouvés quel que soit
    # le dossier courant
    configure_project("trade_analysis")
    command = ["trade", "invalidate-freshness"]
    # Argument invalide : code 2, aucun registre lu
    refused = CliRunner().invoke(cli, [*command, "--env", "demo", "--step", "partners", "--metrics", "HHHI"])
    assert refused.exit_code == 2, refused.output
    assert CliRunner().invoke(cli, [*command, "--help"]).exit_code == 0
