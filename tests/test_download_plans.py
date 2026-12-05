"""Planned query lists of the Comtrade and Comext downloads on the test configuration.

The planned list is the catch-up order of a download (``statflows`` sorts the
never-downloaded queries first with a stable sort): it must stay exactly the
one below, query by query, whatever the code that runs the download. The
codelists are fixed here (no network): the planners only filter and order them.
"""
# Importation des modules
from __future__ import annotations
# Modules de base
from types import SimpleNamespace
from typing import Any, Dict, List, Tuple

# Modules de manipulation de données
import pandas as pd
import pytest

# Modules du package
from armature.kedro.config import load_parameters
from armature.steps.downloads import plan_download
from kedro_pipeline.steps import downloads

# Codelists fixes : un code hors filtre par dimension, pour vérifier le filtrage
PRODUCTS = ["010121", "280519", "300490", "810510", "854110"]
COMTRADE_REPORTERS = ["251", "276", "380"]
COMEXT_REPORTERS = ["DE", "ES", "FR", "IT"]

# Liste planifiée attendue (Comtrade) : années décroissantes, puis lots de deux produits
EXPECTED_COMTRADE: List[Tuple[str, Any, Any]] = [
    (year, batch, None)
    for year in ("2022", "2021", "2020", "2019", "2018")
    for batch in (["280519", "300490"], ["810510", "854110"])
]
# Liste planifiée attendue (Comext) : produits, puis reporters dans l'ordre d'inclusion
EXPECTED_COMEXT: List[Tuple[str, str]] = [
    (product, reporter)
    for product in ("280519", "300490", "810510", "854110")
    for reporter in ("FR", "DE", "IT")
]


# Client factice : périodes valides et structure de dataflow, sans réseau
class FakeClient:
    """Stand-in for the API clients: valid periods and dataflow structure only."""

    def get_valid_periods(self, period_start: str, frequency: str = "annual") -> List[str]:
        """Return the years from ``period_start`` to 2024 (the current year excluded)."""
        return [str(year) for year in range(int(period_start), 2025)]

    def get_dataflow_structure(self, dataflow: str) -> Any:
        """Return an opaque structure (the codelists are fixed by the test)."""
        return SimpleNamespace(dataflow=dataflow)


# Fonction de codelist factice
def _codes(codes: List[str]) -> pd.DataFrame:
    """Build a codelist frame from codes."""
    return pd.DataFrame({"code": codes, "label": codes})


@pytest.fixture
def fixed_codelists(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace the codelist fetchers by fixed codelists."""
    comtrade = {"reporter": COMTRADE_REPORTERS, "cmd:HS": PRODUCTS}
    comext = {"reporter": COMEXT_REPORTERS, "product": PRODUCTS, "partner": ["CN", "US"]}
    monkeypatch.setattr(
        downloads, "fetch_comtrade_codelist",
        lambda dimension, client=None: _codes(comtrade[dimension]),
    )
    monkeypatch.setattr(
        downloads, "fetch_eurostat_codelist",
        lambda structure, dimension, client=None: _codes(comext[dimension]),
    )


@pytest.fixture
def params(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Dict[str, Any]:
    """Parameters of the test environment (its paths below a temporary root)."""
    monkeypatch.setenv("TRADE_TEST_ROOT", str(tmp_path))
    return load_parameters("test")


# Fonction de planification d'une source
def _plan(source: str, params: Dict[str, Any], max_queries: Any = None) -> Any:
    """Plan a source of the test configuration, with an optional cap."""
    block = params[source]
    if max_queries is not None:
        dataflow = block["DATAFLOW"]
        parameters = {**block["parameters"][dataflow], "max_queries": max_queries}
        block = {**block, "parameters": {**block["parameters"], dataflow: parameters}}
    return plan_download(
        downloads.PLANNERS[source], FakeClient(), source=source, params=block,
        runtime=params["runtime"],
    )


@pytest.mark.usefixtures("fixed_codelists")
def test_comtrade_planned_list_is_year_major(params: Dict[str, Any]) -> None:
    """Comtrade: one query per year x batch of two products, recent years first."""
    plan = _plan("comtrade", params)
    assert [(q.periods, q.products, q.reporters) for q in plan.planned] == EXPECTED_COMTRADE
    assert {q.dataflow for q in plan.planned} == {"C_A_HS"}
    assert all(
        (q.frequency, q.flows, q.type_code, q.classification) == ("annual", ["M", "X"], "C", "HS")
        for q in plan.planned
    )
    assert plan.queries == plan.planned
    assert [plan.shard_key(q) for q in plan.planned] == [p for p, _, _ in EXPECTED_COMTRADE]
    assert sorted(plan.reference_codes) == ["cmd:HS", "reporter"]
    assert (plan.source, plan.dataflow) == ("comtrade", "C_A_HS")


@pytest.mark.usefixtures("fixed_codelists")
def test_comext_planned_list_is_product_major(params: Dict[str, Any]) -> None:
    """Comext: one query per product x reporter, every year from the first year."""
    plan = _plan("eurostat", params)
    assert [
        (q.dimensions["product"], q.dimensions["reporter"]) for q in plan.planned
    ] == EXPECTED_COMEXT
    assert {q.start_period for q in plan.planned} == {"2018"}
    assert all(
        {key: q.dimensions[key] for key in ("freq", "partner", "flow", "indicators")}
        == {"freq": "A", "partner": "*", "flow": ["1", "2"],
            "indicators": ["QUANTITY_IN_100KG", "VALUE_IN_EUROS"]}
        for q in plan.planned
    )
    assert [plan.shard_key(q) for q in plan.planned] == [r for _, r in EXPECTED_COMEXT]
    assert sorted(plan.reference_codes) == ["partner", "product", "reporter"]
    assert (plan.source, plan.dataflow) == ("eurostat", "DS-045409")


@pytest.mark.usefixtures("fixed_codelists")
@pytest.mark.parametrize("source", ["comtrade", "eurostat"])
def test_cap_keeps_the_head_of_the_planned_list(params: Dict[str, Any], source: str) -> None:
    """The cap truncates the downloaded queries, never the planned list."""
    full = _plan(source, params)
    capped = _plan(source, params, max_queries=3)
    assert capped.planned == full.planned
    assert capped.queries == full.planned[:3]
