"""Declaration of the project to a platform repository (``deploy/platform/``).

The folder is copied as is into ``projects/trade-analysis/`` of a platform
repository: it must satisfy the platform contract, carry no value of an instance,
and agree with the configuration and the charts of the project (databases of
each environment, read-only account of the dashboard, chart versions, storage
variables of the pods).
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any, Dict, List

import pytest
import yaml

from armature.deploy.platform import fragment_errors
from tests.configuration import databases, resolved_configuration

ROOT = Path(__file__).resolve().parents[2]
FRAGMENT = ROOT / "deploy" / "platform"
# Valeurs propres à une instance : elles vivent dans le fichier d'instance de la plateforme
INSTANCE_VALUES = ("qbollietdgddi", "sspcloud", "user.lab", "minio.")


@pytest.fixture(scope="module")
def project() -> Dict[str, Any]:
    """The declaration of the project."""
    return yaml.safe_load((FRAGMENT / "project.yaml").read_text(encoding="utf-8"))


# Fonction de lecture d'un fichier de valeurs YAML
def _yaml(path: Path) -> Dict[str, Any]:
    """Read a YAML file of the repository."""
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


# Fonction de fusion de valeurs Helm
def _merged(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Merge ``override`` into ``base`` recursively, as Helm merges value files.

    Examples:
        >>> _merged({"a": {"b": 1, "c": 2}}, {"a": {"c": 3}})
        {'a': {'b': 1, 'c': 3}}
    """
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merged(merged[key], value)
        else:
            merged[key] = value
    return merged


def test_fragment_conforms_to_the_contract() -> None:
    assert fragment_errors(FRAGMENT) == []


def test_fragment_holds_no_instance_value() -> None:
    found: List[str] = []
    for path in sorted(FRAGMENT.rglob("*")):
        if path.is_file():
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
                found.extend(
                    f"{path.relative_to(ROOT).as_posix()}:{number}: {value}"
                    for value in INSTANCE_VALUES if value in line
                )
    assert found == []


@pytest.mark.parametrize("env", ["cloud", "demo"])
def test_declared_databases_are_those_of_the_configuration(project, env: str) -> None:
    declared = {database["name"] for database in project["environments"][env]["databases"]}
    assert declared == databases(resolved_configuration(env))


def test_environments_share_no_database(project) -> None:
    cloud, demo = (
        {database["name"] for database in project["environments"][env]["databases"]} for env in ("cloud", "demo")
    )
    assert cloud.isdisjoint(demo)


def test_dashboard_reads_with_the_read_only_role(project) -> None:
    """Superset receives the read-only account, and only the address from the writer secret."""
    values = _yaml(ROOT / "helm/trade-analysis-dashboard/values.yaml")
    for name in ("dashboard.yaml", "dashboard-demo.yaml"):
        values = _merged(values, _yaml(FRAGMENT / "values" / name))
    superset = values["superset"]["superset"]
    sources = {
        entry["name"]: entry["valueFrom"]["secretKeyRef"] for entry in superset["extraEnvRaw"]
    }
    readers = {role["passwordSecret"] for role in project["roles"] if role["access"] == "read"}
    writer = _yaml(FRAGMENT / "values" / "pipeline.yaml")["postgres"]["existingSecret"]
    # Compte et mot de passe : secret d'un rôle de lecture seule
    assert {sources["PGUSER"]["name"], sources["PGPASSWORD"]["name"]} <= readers
    assert (sources["PGUSER"]["key"], sources["PGPASSWORD"]["key"]) == ("username", "password")
    # Du secret d'écriture, seules l'adresse et le port de l'instance
    assert {key for key, ref in sources.items() if ref["name"] == writer} == {"PGHOST", "PGPORT"}
    exposed_whole = {str(entry) for entry in superset["envFromSecrets"]}
    assert writer not in exposed_whole and not any("readerSecret" in entry for entry in exposed_whole)


def test_chart_versions_follow_the_project(project) -> None:
    """One version for the project, its image and both charts (bumped by release-please)."""
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    charts = {
        "pipeline": ROOT / "helm/trade-analysis-pipeline/Chart.yaml",
        "dashboard": ROOT / "helm/trade-analysis-dashboard/Chart.yaml",
    }
    for component, path in charts.items():
        chart = _yaml(path)
        declared = project["components"][component]["chart"]
        assert (declared["name"], declared["version"]) == (chart["name"], chart["version"]) == (
            chart["name"], version
        ), component
    assert str(_yaml(charts["pipeline"])["appVersion"]) == version


def test_pods_receive_the_storage_of_the_instance(project) -> None:
    env = project["components"]["pipeline"]["instanceValues"]["env"]
    assert env["S3_BUCKET"] == "${s3.bucket}"
    assert env["AWS_S3_ENDPOINT"] == "${s3.endpoint}"


def test_acceptance_names_differ_from_production(project) -> None:
    environments = project["environments"]
    releases = [
        component["release"]
        for environment in environments.values()
        for component in environment["components"].values()
    ]
    assert len(releases) == len(set(releases))
    cloud = _yaml(ROOT / "helm/trade-analysis-pipeline/values.yaml")["workflow"]
    demo = _yaml(FRAGMENT / "values" / "pipeline-demo.yaml")
    assert demo["kedroEnv"] == "demo"
    assert demo["workflow"]["name"] != cloud["name"]
    assert demo["workflow"]["runMutex"] != cloud["runMutex"]
    assert demo["schedules"]["suspend"] is True
