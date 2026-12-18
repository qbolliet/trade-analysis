"""Isolation of the acceptance environment (``demo``) from production (``cloud``).

``demo`` is the permanent acceptance environment: a reduced scope of real data,
run before each important release. It shares the namespace, the PostgreSQL
instance and the bucket of production, so isolation rests on names alone: no
metadata database, no registry and no S3 folder may be common to both, else a
run of the acceptance environment would write into production (or read its
registries and skip work). The catalogs, registries, caches, input files and
backups of each environment are collected from its resolved configuration.
"""

from __future__ import annotations

from typing import Any, Dict, Set

import pytest
import yaml

from tests.configuration import ROOT, databases, resolved_configuration, s3_prefixes

# Registres de fraîcheur et curseurs : entrées `state.*` du catalogue
REGISTRY_PREFIX = "state."


@pytest.fixture(scope="module")
def configurations() -> Dict[str, Dict[str, Any]]:
    """Resolved configurations of production and of the acceptance environment."""
    return {env: resolved_configuration(env) for env in ("cloud", "demo")}


# Fonction des chemins des registres d'un environnement
def _registries(config: Dict[str, Any]) -> Set[str]:
    """Path templates of the freshness registries and cursors of the catalog."""
    return {
        str(entry["path_template"])
        for name, entry in config["catalog"].items()
        if name.startswith(REGISTRY_PREFIX) and isinstance(entry, dict) and "path_template" in entry
    }


def test_no_database_is_shared(configurations) -> None:
    cloud, demo = (databases(configurations[env]) for env in ("cloud", "demo"))
    assert cloud == {"comtrade", "eurostat", "vulnerabilities", "serving"}
    assert demo == {"demo_comtrade", "demo_eurostat", "demo_vulnerabilities", "demo_serving"}
    assert cloud.isdisjoint(demo)


def test_no_registry_is_shared(configurations) -> None:
    cloud, demo = (_registries(configurations[env]) for env in ("cloud", "demo"))
    # Fraîcheur des cinq étapes et curseurs DuckLake, dans chaque environnement
    assert len(cloud) == len(demo) == 6
    assert cloud.isdisjoint(demo)


def test_no_s3_folder_is_shared(configurations) -> None:
    cloud, demo = (s3_prefixes(configurations[env]) for env in ("cloud", "demo"))
    assert len(cloud) > 10 and len(demo) > 10
    # Aucun dossier commun, ni contenu dans un dossier de l'autre environnement
    overlaps = sorted(
        (prod, acceptance)
        for prod in cloud
        for acceptance in demo
        if prod.startswith(acceptance) or acceptance.startswith(prod)
    )
    assert overlaps == []
    assert all(prefix.startswith("trade/demo/") for prefix in demo)


def test_demo_serving_catalog_is_its_own(configurations) -> None:
    """The acceptance dashboard reads the serving catalog the acceptance pipeline writes."""
    demo = configurations["demo"]
    location = demo["catalog"]["serving.tables"]["location"]
    serving = demo["parameters"]["serving"]
    assert (location["dbname"], location["data_path"]) == (serving["DBNAME"], serving["DATA_PATH"])
    assert (serving["DBNAME"], serving["DATA_PATH"]) == ("demo_serving", "trade/demo/datasets/serving/")
    maintained = {catalog["dbname"] for catalog in demo["parameters"]["maintenance"]["CATALOGS"]}
    assert maintained == databases(demo)
    assert demo["parameters"]["maintenance"]["BACKUP"]["PATH_TEMPLATE"].startswith("trade/demo/")


def test_dashboard_presets_follow_the_environments(configurations) -> None:
    """The dashboard chart presets attach the serving catalog of their environment."""
    chart = ROOT / "helm/trade-analysis-dashboard"
    defaults = yaml.safe_load((chart / "values.yaml").read_text(encoding="utf-8"))
    demo = yaml.safe_load((chart / "values-demo.yaml").read_text(encoding="utf-8"))
    for env, values in (("cloud", defaults), ("demo", {**defaults, **demo})):
        serving = configurations[env]["parameters"]["serving"]
        catalog = {**defaults["catalog"], **(values.get("catalog") or {})}
        assert catalog["database"] == serving["DBNAME"], env
        assert catalog["alias"] == serving["CATALOG_ALIAS"], env
