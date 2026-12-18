"""Names production is known by from outside, computed from the repository alone.

Production is reached by names: DuckLake catalogs (metadata database, alias,
schema, data path), freshness registries and other S3 paths, MLflow experiments
and tag keys, Argo resources, secrets and environment variables of the pods.
Renaming any of them silently orphans existing data, runs or deployments, so
they are pinned in ``tests/data/contract-cloud.json`` and compared by
``tests/test_external_contract.py``.

The bucket belongs to the instance, not to the project: it is recorded as the
marker ``<S3_BUCKET>`` (the configuration reads it from ``S3_BUCKET``, see
``tests/test_instance_storage.py``). Nothing here opens a connection or reads a
secret value. An intended change of name is recorded by::

    uv run python -m tests.contract --write
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import re
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional

import yaml

from armature.deploy.render import tag_values
from armature.kedro.hooks import run_tags
from armature.tracking import CapturingTracker
from armature.tracking.publish import (
    DESCRIPTION_TAG,
    EXPERIMENT_KIND,
    EXPERIMENT_KIND_TAG,
    publish_failure,
    publish_run_report,
)
from armature.tracking.report import RunReport, Units
from tests.configuration import resolved_configuration
from trade_analysis.config_check import expected_datasets
from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS
from trade_analysis.pipeline_registry import register_pipelines
from trade_analysis.steps.baci import concordance_registry_path

ROOT = Path(__file__).resolve().parents[1]
PINNED = ROOT / "tests" / "data" / "contract-cloud.json"
ENV = "cloud"
# Bucket de l'instance, remplacé par un marqueur : il n'appartient pas au contrat du projet
BUCKET_MARKER = "<S3_BUCKET>"
# Charts du projet et valeurs de déploiement de la production (fragment de plateforme)
PIPELINE_CHART = ROOT / "helm" / "trade-analysis-pipeline"
DASHBOARD_CHART = ROOT / "helm" / "trade-analysis-dashboard"
FRAGMENT = ROOT / "deploy" / "platform"
# Variables lues par la configuration : `oc.env` (credentials) et le résolveur du projet
_CONFIG_VARIABLE = re.compile(r"\$\{(?:oc|trade)\.env:([A-Za-z_][A-Za-z0-9_]*)")


# Fonction de conversion d'un objet en structure JSON stable
def to_plain(obj: Any) -> Any:
    """Convert an object into a JSON-compatible structure with a stable order.

    Args:
        obj: Object to convert (dataclasses, mappings, sequences, scalars).

    Returns:
        Dicts sorted by key, lists, strings, numbers, booleans and None.

    Examples:
        >>> to_plain({"b": (1, 2), "a": {3}})
        {'a': [3], 'b': [1, 2]}
    """
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return to_plain({field.name: getattr(obj, field.name) for field in dataclasses.fields(obj)})
    if isinstance(obj, Mapping):
        return {str(key): to_plain(value) for key, value in sorted(obj.items(), key=lambda kv: str(kv[0]))}
    if isinstance(obj, (set, frozenset)):
        return sorted((to_plain(value) for value in obj), key=repr)
    if isinstance(obj, (list, tuple)):
        return [to_plain(value) for value in obj]
    if obj is None or isinstance(obj, (str, bool, int, float)):
        return obj
    return str(obj)


# Fonction de lecture d'un fichier YAML
def _yaml(path: Path) -> Dict[str, Any]:
    """Read a YAML file (empty mapping when empty)."""
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


# Fonction de fusion de valeurs Helm
def merged_values(*layers: Mapping[str, Any]) -> Dict[str, Any]:
    """Merge value layers recursively, the last one winning, as Helm does.

    Args:
        *layers: Value mappings, from lowest to highest priority.

    Returns:
        The merged values.

    Examples:
        >>> merged_values({"a": {"b": 1, "c": 2}}, {"a": {"c": 3}})
        {'a': {'b': 1, 'c': 3}}
    """
    merged: Dict[str, Any] = {}
    for layer in layers:
        for key, value in layer.items():
            if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
                merged[key] = merged_values(merged[key], value)
            else:
                merged[key] = value
    return merged


# Fonction des valeurs de production des deux charts
def production_values() -> Dict[str, Dict[str, Any]]:
    """Values of both charts in production: chart defaults, then the fragment value files.

    Returns:
        ``{"pipeline": …, "dashboard": …}``.
    """
    project = _yaml(FRAGMENT / "project.yaml")
    values = {}
    for component, chart in (("pipeline", PIPELINE_CHART), ("dashboard", DASHBOARD_CHART)):
        files = project["environments"][ENV]["components"][component]["valueFiles"]
        values[component] = merged_values(_yaml(chart / "values.yaml"), *(_yaml(FRAGMENT / name) for name in files))
    return values


# Fonction de lecture de la configuration de production, bucket remplacé par son marqueur
def _configuration() -> Dict[str, Any]:
    """Configuration of production, read with the bucket marker as ``S3_BUCKET``."""
    previous = os.environ.get("S3_BUCKET")
    os.environ["S3_BUCKET"] = BUCKET_MARKER
    try:
        return resolved_configuration(ENV)
    finally:
        if previous is None:
            os.environ.pop("S3_BUCKET", None)
        else:
            os.environ["S3_BUCKET"] = previous


# Fonction du contrat de stockage
def storage_contract(params: Mapping[str, Any], catalog: Mapping[str, Any]) -> Dict[str, Any]:
    """DuckLake datasets, registries and other S3 locations of production.

    Args:
        params: Parameters of production.
        catalog: Catalog of production (cursors of the DuckLake change feeds).

    Returns:
        ``{"datasets": …, "registries": …}``.
    """
    baci = params["baci"]
    concordance_path = str(baci["CLASSIFICATIONS"]["CONCORDANCE_PATH"])
    downloads = {}
    for source in ("eurostat", "comtrade"):
        block = params[source]["DOWNLOADS"]
        dataflow = params[source]["DATAFLOW"]
        downloads[source] = {
            "dataflow": dataflow,
            "dbname": block["DBNAME"],
            "catalog_alias": block["CATALOG_ALIAS"],
            "storage": block[dataflow],
        }
    maintenance = params["maintenance"]
    return {
        "datasets": to_plain(expected_datasets(params)),
        "registries": {
            "downloads": to_plain(downloads),
            "cursors": {key: catalog["state.cursors"][key] for key in ("bucket", "path_template", "step")},
            "baci_work": baci["PASSES"]["WORK_PATH"],
            "baci_cepii": to_plain(baci["PATHS"]),
            "concordance_cache": {"path": concordance_path, "registry": concordance_registry_path(concordance_path)},
            "backups": maintenance["BACKUP"]["PATH_TEMPLATE"],
            "maintained_catalogs": to_plain(maintenance["CATALOGS"]),
        },
    }


# Fonction du contrat de suivi MLflow
def tracking_contract(params: Mapping[str, Any]) -> Dict[str, Any]:
    """MLflow experiment of every node, and tag keys of runs and reports.

    The report functions run on an in-memory tracker: no server is contacted.

    Args:
        params: Parameters of production.

    Returns:
        Experiments by node, run tags (placeholder values), report and failure
        keys, description and experiment tags.
    """
    default = register_pipelines(params)["__default__"]
    environ = {"WORKFLOW_ID": "<workflow_id>", "GIT_SHA": "<git_sha>", "IMAGE_TAG": "<image_tag>"}
    tracking = params.get("tracking") or {}
    tracker = CapturingTracker()
    report = RunReport(
        node="<node>",
        context={"workflow_id": "<workflow_id>"},
        units=Units(2, 1, 1),
        failures={"<unit>": "<message>"},
        tables={"<table>": [{"column": 1}]},
    )
    publish_run_report(tracker, report, tracking)
    failure = CapturingTracker()
    publish_failure(failure, "<node>", RuntimeError("<message>"), tracking, context={"workflow_id": "<workflow_id>"})
    return {
        "experiments_by_node": {node.name: tag_values(node.tags, "experiment") for node in default.nodes},
        "run_tags": run_tags("<node>", ENV, {}, environ, scope_filters=FORCE_SCOPE_FILTERS),
        "report": {
            "tags": sorted(tracker.tags),
            "metrics": sorted(tracker.metrics),
            "texts": sorted(tracker.texts),
            "tables": sorted(tracker.tables),
        },
        "failure_tags": sorted(failure.tags),
        "description_tag": DESCRIPTION_TAG,
        "experiment_tag": {EXPERIMENT_KIND_TAG: EXPERIMENT_KIND},
    }


# Fonction du contrat Argo
def argo_contract(pipeline: Mapping[str, Any]) -> Dict[str, Any]:
    """Argo resources of production, from the rendered DAG and the chart values.

    Args:
        pipeline: Values of the backend chart in production.

    Returns:
        Template and cron names, entry points with their tasks (node,
        experiment, mutex), exit handler, mutexes, workflow parameters, labels
        and command.
    """
    dag = _yaml(PIPELINE_CHART / "files" / f"dag-{ENV}.yaml")
    workflow = pipeline["workflow"]
    entry_points = {
        entry["name"]: {
            "cron": entry.get("cron"),
            "tag": entry.get("tag"),
            "tasks": {
                task["name"]: {key: task.get(key) for key in ("node", "experiment", "mutex") if task.get(key)}
                for task in entry.get("tasks", [])
            },
        }
        for entry in dag.get("entryPoints", [])
    }
    exit_handler = dag.get("exit") or {}
    return {
        "workflow_template": workflow["name"],
        "cron_workflows": sorted(f"{workflow['name']}-{name}" for name in entry_points),
        "entry_points": entry_points,
        "exit_handler": {key: exit_handler.get(key) for key in ("name", "node", "experiment", "mutex")},
        "mutexes": sorted(set(dag.get("mutexes") or []) | {workflow.get("runMutex")} - {None}),
        "parameters": ["image-tag", *[parameter["name"] for parameter in workflow.get("parameters", [])]],
        "labels": workflow.get("labels"),
        "command": workflow.get("command"),
        "image": pipeline["image"]["repository"].rsplit("/", 1)[-1],
    }


# Fonction de parcours des références de secrets de valeurs Helm
def _secret_references(node: Any) -> Iterator[tuple]:
    """Yield ``(secret, key or None)`` for every secret named by chart values."""
    if isinstance(node, Mapping):
        reference = node.get("secretKeyRef") or (node if {"secret", "key"} <= set(node) else None)
        if isinstance(reference, Mapping):
            yield str(reference.get("name") or reference.get("secret")), str(reference["key"])
        for key, child in node.items():
            if key in {"existingSecret", "s3Secret", "credentialsSecret"} and isinstance(child, str) and child:
                yield child, None
            yield from _secret_references(child)
    elif isinstance(node, list):
        for child in node:
            yield from _secret_references(child)


# Fonction du contrat des secrets et des variables d'environnement
def secrets_contract(values: Mapping[str, Mapping[str, Any]]) -> Dict[str, Any]:
    """Secrets declared and read in production, and variables read by the configuration.

    Args:
        values: Values of both charts in production (:func:`production_values`).

    Returns:
        Secrets declared by the platform fragment (with their keys), secret
        keys read by each chart, and variables read by the configuration.
    """
    project = _yaml(FRAGMENT / "project.yaml")
    read: Dict[str, Dict[str, List[str]]] = {}
    for component, component_values in values.items():
        found: Dict[str, set] = {}
        for secret, key in _secret_references(component_values):
            # Nom gabarit (`{{ .Values.global… }}`) : référence à un nom déjà relevé
            if not secret.startswith("{{"):
                found.setdefault(secret, set()).update([key] if key else [])
        read[component] = {secret: sorted(keys) for secret, keys in sorted(found.items())}
    variables = set()
    for layer in ("base", ENV):
        for path in sorted((ROOT / "config" / layer).glob("*.yml")):
            variables.update(_CONFIG_VARIABLE.findall(path.read_text(encoding="utf-8")))
    return {
        "declared": {secret["name"]: sorted(secret["keys"]) for secret in project["secrets"]},
        "role_secrets": sorted(role["passwordSecret"] for role in project["roles"]),
        "read_by_charts": read,
        "configuration_variables": sorted(variables),
    }


# Fonction du contrat externe de la production
def compute_contract() -> Dict[str, Any]:
    """Compute every name production is known by.

    Returns:
        ``{"storage": …, "tracking": …, "argo": …, "secrets": …}``.
    """
    configuration = _configuration()
    params = configuration["parameters"]
    values = production_values()
    return {
        "storage": storage_contract(params, configuration["catalog"]),
        "tracking": tracking_contract(params),
        "argo": argo_contract(values["pipeline"]),
        "secrets": secrets_contract(values),
    }


# Fonction de lecture du contrat épinglé
def load_pinned() -> Dict[str, Any]:
    """Read the pinned contract (``tests/data/contract-cloud.json``).

    Returns:
        The contract written by :func:`write_pinned`.
    """
    return json.loads(PINNED.read_text(encoding="utf-8"))


# Fonction d'écriture du contrat épinglé
def write_pinned() -> Path:
    """Compute and write the pinned contract, as sorted indented JSON.

    Returns:
        The written file.
    """
    PINNED.parent.mkdir(parents=True, exist_ok=True)
    PINNED.write_text(json.dumps(compute_contract(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return PINNED


# Point d'entrée : réécriture volontaire du contrat épinglé
def main(argv: Optional[List[str]] = None) -> int:
    """Rewrite the pinned contract (``--write``).

    Args:
        argv: Command-line arguments; ``sys.argv`` when ``None``.

    Returns:
        Process exit code.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", required=True, help="rewrite tests/data/contract-cloud.json")
    parser.parse_args(argv)
    print(f"written: {write_pinned().relative_to(ROOT).as_posix()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
