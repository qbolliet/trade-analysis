"""Filtres de périmètre du forçage déclarés par le projet (``FORCE_SCOPE_FILTERS``).

Le mécanisme générique est couvert par les tests du socle
(``tests/armature/test_freshness.py``) ; ces tests figent les déclarations du
commerce : clés ``FORCE_SCOPE.*`` et variables ``FORCE_*`` lues, dimensions filtrées
par étape (reporter, préfixe de produit, période, millésime), ordre du tag
``forced`` et invalidation ciblée d'un registre partenaires.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict

import pytest

from armature.freshness import ForceSpec, FreshnessRegistry, RegistryEntry, Unit, UnitPlan, units_to_compute
from kedro_pipeline.freshness_scope import FORCE_SCOPE_FILTERS

# Instants de référence
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
T1 = T0 + timedelta(days=1)

# Empreintes demandées de référence
REQUESTED = {"HHI": "h1", "CDI2": "c1"}

# Unités partenaires de référence
FR = Unit.of(classification="HS2022", reporter="FR", product="280530")
DE = Unit.of(classification="HS2022", reporter="DE", product="854140")
# Unité d'un modèle BACI (millésime entier)
BACI = Unit.of(vintage="HS2017")


# Fonction de construction d'un forçage sur les filtres du projet
def _force(**kwargs) -> ForceSpec:
    """Build a forcing scoped by the trade filters."""
    return ForceSpec.of(FORCE_SCOPE_FILTERS, **kwargs)


# Fonction de construction d'un registre partenaires local
def _registry(tmp_path: Path) -> FreshnessRegistry:
    """Build a partners-like registry under ``tmp_path``."""
    return FreshnessRegistry(
        f"{tmp_path.as_posix()}/state/{{classification}}/{{reporter}}.json",
        None,
        "partners",
        shard_of=lambda unit: f"{unit.get('classification')}/{unit.get('reporter')}",
    )


# Fonction de construction d'une entrée calculée
def _entry(unit: Unit, fingerprints: Dict[str, str] = REQUESTED) -> RegistryEntry:
    """Build a computed entry."""
    return RegistryEntry(unit, T1, T0, dict(fingerprints), "new_data")


def test_the_declared_filters_keep_the_runtime_keys_and_variables() -> None:
    assert [f.name for f in FORCE_SCOPE_FILTERS] == ["reporters", "products", "periods", "vintages"]
    assert [f.parameter for f in FORCE_SCOPE_FILTERS] == ["REPORTERS", "PRODUCTS", "PERIODS", "VINTAGES"]
    assert [f.variable for f in FORCE_SCOPE_FILTERS] == [
        "FORCE_REPORTERS", "FORCE_PRODUCTS", "FORCE_PERIODS", "FORCE_VINTAGES",
    ]


def test_force_spec_from_runtime_reads_yaml_and_env_overrides() -> None:
    runtime = {
        "runtime": {
            "FORCE_STEPS": "partners",
            "FORCE_METRICS": "",
            "FORCE_SCOPE": {"REPORTERS": "DE", "PRODUCTS": "", "PERIODS": "", "VINTAGES": ""},
        }
    }
    spec = ForceSpec.from_runtime(
        runtime, environ={"FORCE_REPORTERS": "FR;IT", "FORCE_STEPS": " "}, scope_filters=FORCE_SCOPE_FILTERS
    )
    assert spec.steps == {"partners"}
    assert spec.scope_values("reporters") == ("FR", "IT")


@pytest.mark.parametrize(
    "spec, step, unit, expected",
    [
        (_force(steps=frozenset({"partners"}), reporters=("FR",)), "partners", FR, True),
        (_force(steps=frozenset({"partners"}), reporters=("FR",)), "partners", DE, False),
        (_force(steps=frozenset({"partners"}), products=("85",)), "partners", DE, True),
        (_force(steps=frozenset({"partners"}), products=("85",)), "partners", FR, False),
        # Dimension absente de l'unité : filtre ignoré (BACI réestime le millésime entier)
        (_force(steps=frozenset({"baci"}), periods=("2020",)), "baci", BACI, True),
        (_force(steps=frozenset({"baci"}), vintages=("HS2022",)), "baci", BACI, False),
        # Classification d'une unité partenaire filtrée comme un millésime
        (_force(steps=frozenset({"partners"}), vintages=("HS2022",)), "partners", FR, True),
        # Millésime SH de rattachement d'un contexte de synthèse et période TIME_PERIOD
        (_force(steps=frozenset({"synthesis"}), vintages=("HS2017",)), "synthesis",
         Unit.of(hs_vintage="HS2022", TIME_PERIOD="2023"), False),
        (_force(steps=frozenset({"synthesis"}), periods=("2023",)), "synthesis",
         Unit.of(hs_vintage="HS2022", TIME_PERIOD="2023"), True),
    ],
)
def test_force_spec_covers_the_trade_units(spec, step, unit, expected) -> None:
    assert spec.covers(step, unit, REQUESTED) is expected


def test_force_describe_lists_the_filters_in_declared_order() -> None:
    spec = _force(steps=frozenset({"partners"}), metrics=("HHI",), reporters=("FR",))
    assert spec.describe() == "steps=partners;metrics=HHI;reporters=FR"
    spec = _force(vintages=("HS2017",), products=("85",), reporters=("FR",))
    assert spec.describe() == "reporters=FR;products=85;vintages=HS2017"


@pytest.mark.parametrize(
    "scope, expected_units",
    [
        (_force(reporters=("FR",)), {FR}),
        (_force(products=("85",)), {DE}),
    ],
)
def test_invalidate_a_scope_of_partner_units(tmp_path: Path, scope, expected_units) -> None:
    registry = _registry(tmp_path)
    registry.upsert(_entry(FR))
    registry.upsert(_entry(DE))
    registry.save()
    registry = _registry(tmp_path)
    assert set(registry.invalidate({"HHI"}, scope)) == expected_units
    registry.save()
    # Prochaine passe (registre relu) : seules les unités invalidées sont recalculées
    plans = units_to_compute([FR, DE], _registry(tmp_path), {FR: T0, DE: T0}, REQUESTED,
                             ForceSpec(), step="partners")
    assert set(plans) == expected_units
    assert all(plan == UnitPlan("fingerprint", frozenset({"HHI"})) for plan in plans.values())
