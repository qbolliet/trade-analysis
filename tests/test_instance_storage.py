"""Object storage of the instance, read at deployment.

The same image runs on any platform instance: the bucket (``S3_BUCKET``) and
the endpoint (``AWS_S3_ENDPOINT``) reach the pods as environment variables set
by the chart, and the configuration reads them through the ``trade.env``
resolver, with the values of the current instance as defaults. This module
checks that:

* without the variables, the configuration keeps its current storage;
* with them, every bucket, S3 path and endpoint of the configuration follows,
  and no trace of the default bucket remains;
* the freshness fingerprints of every step do not depend on the instance, so
  moving to another bucket recomputes nothing by itself;
* the chart sets the same defaults as the configuration.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

import pytest
import yaml

from tests.configuration import S3_URL, resolved_configuration, scalar_items
from tests.fingerprints import compute_fingerprints, fresh_parameters

ROOT = Path(__file__).resolve().parents[1]
# Stockage par défaut : celui de l'instance actuelle, repris par le chart
DEFAULT_BUCKET = "qbollietdgddi"
DEFAULT_ENDPOINT = "minio.lab.sspcloud.fr"
# Stockage d'une autre instance
OTHER_BUCKET = "other-bucket"
OTHER_ENDPOINT = "s3.other.example.org"
# Environnements déployés (sur S3) et environnement local (sans bucket)
DEPLOYED = ("cloud", "demo")
STORAGE_VARIABLES = ("S3_BUCKET", "AWS_S3_ENDPOINT")


# Fonction de relevé des buckets d'une configuration
def _buckets(config: Dict[str, Any]) -> List[str]:
    """Every bucket of a configuration: ``bucket``/``BUCKET`` values and ``s3://`` URLs."""
    found = []
    for section in ("parameters", "catalog"):
        for key, value in scalar_items(config[section]):
            if key.lower() == "bucket" and value:
                found.append(str(value))
            match = S3_URL.match(value) if isinstance(value, str) else None
            if match:
                found.append(match.group(1))
    return found


@pytest.fixture
def storage(monkeypatch: pytest.MonkeyPatch):
    """Set or unset the storage variables of the instance (``None`` unsets)."""

    def _set(bucket: str | None, endpoint: str | None) -> None:
        for name, value in zip(STORAGE_VARIABLES, (bucket, endpoint)):
            if value is None:
                monkeypatch.delenv(name, raising=False)
            else:
                monkeypatch.setenv(name, value)

    return _set


@pytest.mark.parametrize("env", DEPLOYED)
def test_defaults_keep_the_current_storage(env: str, storage) -> None:
    storage(None, None)
    config = resolved_configuration(env)
    buckets = _buckets(config)
    # Registres, catalogues DuckLake, fichiers BACI, sauvegardes : tous au moins une fois
    assert len(buckets) > 10
    assert set(buckets) == {DEFAULT_BUCKET}
    assert config["credentials"]["s3"]["endpoint"] == DEFAULT_ENDPOINT
    assert config["credentials"]["s3fs"]["client_kwargs"]["endpoint_url"] == f"https://{DEFAULT_ENDPOINT}"


@pytest.mark.parametrize("env", DEPLOYED)
def test_storage_follows_the_instance(env: str, storage) -> None:
    storage(OTHER_BUCKET, OTHER_ENDPOINT)
    config = resolved_configuration(env)
    assert set(_buckets(config)) == {OTHER_BUCKET}
    # Aucune trace du bucket par défaut, où qu'elle soit (chemins composés compris)
    leftovers = [
        f"{section}: {key}={value}"
        for section in ("parameters", "catalog")
        for key, value in scalar_items(config[section])
        if isinstance(value, str) and DEFAULT_BUCKET in value
    ]
    assert leftovers == []
    assert config["credentials"]["s3"]["endpoint"] == OTHER_ENDPOINT
    assert config["credentials"]["s3fs"]["client_kwargs"]["endpoint_url"] == f"https://{OTHER_ENDPOINT}"


@pytest.mark.parametrize("env", ["cloud", "demo", "test"])
def test_fingerprints_do_not_depend_on_the_instance(
    env: str, storage, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Environnement test : chemins sous une racine temporaire
    monkeypatch.setenv("TRADE_TEST_ROOT", str(tmp_path))
    storage(None, None)
    current = compute_fingerprints(fresh_parameters(env))
    storage(OTHER_BUCKET, OTHER_ENDPOINT)
    assert compute_fingerprints(fresh_parameters(env)) == current


def test_chart_defaults_are_the_configuration_defaults(storage) -> None:
    """An installation without instance values keeps the storage of the configuration."""
    storage(None, None)
    values = yaml.safe_load((ROOT / "helm/trade-analysis-pipeline/values.yaml").read_text(encoding="utf-8"))
    parameters = fresh_parameters("cloud")
    assert values["env"]["S3_BUCKET"] == parameters["serving"]["BUCKET"] == DEFAULT_BUCKET
    assert values["env"]["AWS_S3_ENDPOINT"] == DEFAULT_ENDPOINT
    assert values["preflight"]["s3Path"].startswith(f"s3://{DEFAULT_BUCKET}/")
