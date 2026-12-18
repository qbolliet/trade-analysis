"""External contract of production: names it is known by from outside.

A renamed catalog, schema, path, registry, experiment, tag key, Argo resource
or secret does not fail at once: production would write next to its data,
recompute from scratch, lose its run history or wait for a secret that no
longer exists. Each part of the contract is compared with its pinned value
(``tests/data/contract-cloud.json``, see ``tests/contract.py``). When a change
of name is intended, the pinned file is rewritten by
``uv run python -m tests.contract --write``, and the data, runs or secrets it
designates are moved at deployment.
"""

from __future__ import annotations

from typing import Any, Dict

import pytest

from tests.contract import compute_contract, load_pinned

# Parties du contrat comparées séparément : l'échec nomme celle qui a changé
PARTS = {
    "storage": ("datasets", "registries"),
    "tracking": ("experiments_by_node", "run_tags", "report", "failure_tags", "description_tag", "experiment_tag"),
    "argo": (
        "workflow_template", "cron_workflows", "entry_points", "exit_handler", "mutexes",
        "parameters", "labels", "command", "image",
    ),
    "secrets": ("declared", "role_secrets", "read_by_charts", "configuration_variables"),
}


@pytest.fixture(scope="module")
def contract() -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Contract pinned and computed from the repository."""
    return load_pinned(), compute_contract()


@pytest.mark.parametrize(
    ("section", "part"), [(section, part) for section, parts in PARTS.items() for part in parts]
)
def test_contract_part_is_unchanged(contract, section: str, part: str) -> None:
    pinned, computed = contract
    assert computed[section][part] == pinned[section][part], (
        f"external contract changed: {section}.{part}. If intended, rewrite it with "
        "`uv run python -m tests.contract --write` and move what it designates at deployment."
    )


def test_every_part_is_compared(contract) -> None:
    pinned, computed = contract
    assert {section: tuple(sorted(parts)) for section, parts in computed.items()} == {
        section: tuple(sorted(parts)) for section, parts in PARTS.items()
    }
    assert {section: sorted(parts) for section, parts in pinned.items()} == {
        section: sorted(parts) for section, parts in computed.items()
    }


def test_production_names(contract) -> None:
    """The names everything else depends on, written out."""
    _, computed = contract
    datasets = computed["storage"]["datasets"]
    catalogs = {
        (location["dbname"], location["catalog_alias"])
        for location in datasets.values()
        if isinstance(location, dict) and "dbname" in location
    }
    assert catalogs == {
        ("comtrade", "comtrade"), ("eurostat", "eurostat"), ("vulnerabilities", "vulnerabilities"),
    }
    assert datasets["serving.tables"]["location"]["dbname"] == "serving"
    assert computed["argo"]["workflow_template"] == "trade-pipeline"
    assert computed["argo"]["cron_workflows"] == ["trade-pipeline-daily", "trade-pipeline-weekly"]
    experiments = {name for names in computed["tracking"]["experiments_by_node"].values() for name in names}
    assert experiments == {
        "trade-00-maintenance", "trade-01-downloads", "trade-02-baci", "trade-03-vulnerabilities", "trade-04-serving",
    }
    # Tout chemin du projet sous le préfixe `trade/` du bucket de l'instance
    for name, location in datasets.items():
        path = location.get("data_path") or location.get("path_template") if isinstance(location, dict) else None
        if path:
            assert path.startswith("trade/") and location["bucket"] == "<S3_BUCKET>", name
