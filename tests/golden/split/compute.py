"""Computation of the non-regression references of the repository split.

The repository is about to be split into a methodology package, a generic
production skeleton and a production project. Production must switch to the
split code without recomputing anything and without any visible change. This
module computes, from the configuration and the code alone, every reference
that proves it:

* ``contract-<env>.json``: what production sees from outside (DuckLake
  catalogs and S3 paths, registries, MLflow experiments and tag keys, Argo
  resources, names of secrets and environment keys, Superset schemas, project
  commands);
* ``fingerprints-<env>.json``: every freshness fingerprint (a changed
  fingerprint recomputes production) and the revisions of the methodology lock;
* ``dag-<env>.yaml``: the Argo DAG data rendered for the chart;
* ``serving-<env>.sql``: the SQL of every serving table;
* ``datasets-<env>.json``: what every catalog dataset must designate;
* ``k8s-<preset>-<env>.yaml``: the Kubernetes resources rendered by Helm,
  indexed by kind and name, split into backend and frontend;
* ``api-<package>.json``: the public API of the Python packages.

Nothing here opens a network, database or S3 connection, and no secret value is
ever read: only names of secrets and environment variables are recorded. Helm
is the only external program; its references are computed only when Helm and
the upstream chart archives are available (see :func:`helm_status`).

All the imports of the code under test are grouped below: when a later step of
the split moves a module, only these lines change, while the references must
not (except for the changes listed in ``allowed_changes.yml``).
"""
# Importation des modules
# Modules de base
from __future__ import annotations

import ast
import contextlib
import dataclasses
import difflib
import fnmatch
import functools
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path
from string import Template
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import click
import pandas as pd
import yaml

# Modules du code de production (seules lignes à adapter quand un module est déplacé)
from armature.deploy.render import render_files, tag_values
from armature.kedro import config as project_config
from armature.kedro.config import load_config_section, load_parameters
from armature.kedro.hooks import run_tags
from trade_analysis.cli import cli as project_cli
from trade_analysis.config import requested_vintages
from trade_analysis.config_check import expected_datasets
from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS
from armature.freshness import fingerprint
from armature.tracking.publish import (
    DESCRIPTION_TAG,
    EXPERIMENT_KIND,
    EXPERIMENT_KIND_TAG,
    publish_failure,
    publish_run_report,
)
from trade_analysis.methodology import load_lock
from trade_analysis.pipeline_registry import register_pipelines
from trade_analysis.steps._config import (
    baci_config_from_params,
    coherence_config_from_params,
    load_flows,
    load_synthesis_flows,
    load_synthesis_vintages,
    network_config_from_params,
    synthesis_config_from_params,
    vulnerability_config_from_params,
)
from trade_analysis.steps.baci import (
    baci_inputs,
    baci_requested,
    concordance_registry_path,
    work_root,
)
from trade_analysis.steps.coherence import coherence_requested
from trade_analysis.steps.network import network_requested
from trade_analysis.steps.partners import historical_requested, partner_requested
from armature.steps.serving import build_table_specs, render_context
from trade_analysis.steps.serving import serving_context, source_tables
from trade_analysis.steps.synthesis import source_cursors, synthesis_context_requested
from armature.tracking import CapturingTracker
from armature.tracking.report import RunReport, Units

# ──────────────────────────────────────────────────────────────────────
# Constantes
# ──────────────────────────────────────────────────────────────────────

# Racine du dépôt et dossier des références
REPO_ROOT = Path(__file__).resolve().parents[3]
GOLDEN_DIR = Path(__file__).resolve().parent

# Environnements Kedro couverts : production, démonstration, tests de bout en bout
ENVIRONMENTS: Tuple[str, ...] = ("cloud", "demo", "test")
# Environnements pour lesquels le chart embarque un DAG rendu
CHART_ENVIRONMENTS: Tuple[str, ...] = ("cloud", "demo")

# Racine fictive de l'environnement `test` : ses chemins sont réécrits en un marqueur
# stable, indépendant du poste
TEST_ROOT_VARIABLE = "TRADE_TEST_ROOT"
TEST_ROOT_VALUE = "/trade-golden-test-root"
TEST_ROOT_MARKER = "<TRADE_TEST_ROOT>"
REPO_ROOT_MARKER = "<REPO_ROOT>"

# Chemin situé sous un marqueur, jusqu'au premier guillemet ou blanc
_MARKED_PATH = re.compile(
    rf"(?:{re.escape(TEST_ROOT_MARKER)}|{re.escape(REPO_ROOT_MARKER)})[^'\"\s]*"
)
# Longueur maximale d'une représentation de constante dans les références d'API
API_REPR_LENGTH = 200

# Paquets dont l'API publique est figée : nom de la référence -> paquet importé. La référence
# du projet garde le nom de son paquet à la création des références (`kedro_pipeline`) ;
# elle est calculée sur le paquet renommé, la règle de paquet de `allowed_changes.yml`
# admettant le renommage des modules qu'elle décrit
API_PACKAGES: Dict[str, str] = {"tradestat": "tradestat", "kedro_pipeline": "trade_analysis"}

# Paquets parcourus pour relever les variables d'environnement lues par la production :
# le projet depuis le dépôt, le socle et la méthodologie depuis leur version installée.
# Les fichiers que le paquet `armature` livre aux charts sont exclus (script de pré-vol
# embarqué dans un ConfigMap : il lit l'environnement du pod de contrôle, pas celui du
# pipeline)
ENV_SCAN_ROOTS: Tuple[str, ...] = ("armature", "trade_analysis", "tradestat")
ENV_SCAN_EXCLUDED: Tuple[str, ...] = ("armature/chart_files",)

# Rendu Helm : nom de release et namespace de la production, charts du projet (backend
# et frontend, déployés séparément ; la bibliothèque du backend est une dépendance de son
# Chart.lock), préréglages et valeurs imposées au rendu, identiques à celles de l'intégration continue des charts.
# Chaque préréglage rend les deux charts avec la même release : les noms du backend sont
# ceux de la production, et l'URL de Superset lue par le Job d'import du frontend (qui
# dépend du nom de release) reste comparable.
HELM_RELEASE = "trade"
HELM_NAMESPACE = "trade"
HELM_BACKEND = "trade-analysis-pipeline"
HELM_FRONTEND = "trade-analysis-dashboard"
_ONYXIA_SET = "superset.ingress.hostname=trade.example.org"
_GENERIC_SET = "dashboardImport.supersetUrl=http://superset:8088"
HELM_PRESETS: Dict[str, Dict[str, Dict[str, Any]]] = {
    "onyxia-cloud": {
        HELM_BACKEND: {"values": ["values-onyxia.yaml"], "set": []},
        HELM_FRONTEND: {"values": ["values-onyxia.yaml"], "set": [_ONYXIA_SET]},
    },
    "onyxia-demo": {
        HELM_BACKEND: {"values": ["values-onyxia.yaml", "values-demo.yaml"], "set": []},
        HELM_FRONTEND: {"values": ["values-onyxia.yaml", "values-demo.yaml"], "set": [_ONYXIA_SET]},
    },
    "generic-cloud": {
        HELM_BACKEND: {"values": ["values-generic.yaml"], "set": []},
        HELM_FRONTEND: {"values": ["values-generic.yaml"], "set": [_GENERIC_SET]},
    },
}
# Variable d'environnement désignant la commande helm (ex. `wsl -e helm`)
HELM_BIN_VARIABLE = "HELM_BIN"

# Témoins des empreintes dépendant de données : millésime de travail BACI, fichiers
# CEPII et tables de correspondance minimaux, fixes
WITNESS_FIT_ID = "<fit_id>"
WITNESS_VINTAGE = "HS2017"
_WITNESS_FLOWS: Tuple[str, ...] = ("import", "export")


# ──────────────────────────────────────────────────────────────────────
# Sérialisation et normalisation
# ──────────────────────────────────────────────────────────────────────

# Fonction de conversion d'un objet en structure JSON stable
def to_plain(obj: Any) -> Any:
    """Convert an object into a JSON-compatible structure with a stable order.

    Dataclasses become mappings carrying their class name under ``__type__``,
    mappings are sorted by key, tuples and lists become lists, sets become
    sorted lists, paths become POSIX strings.

    Args:
        obj: Object to convert.

    Returns:
        A structure made of dicts, lists, strings, numbers, booleans and None.

    Examples:
        >>> to_plain({"b": (1, 2), "a": {3}})
        {'a': [3], 'b': [1, 2]}
    """
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        plain = {field.name: to_plain(getattr(obj, field.name)) for field in dataclasses.fields(obj)}
        plain["__type__"] = type(obj).__name__
        return dict(sorted(plain.items()))
    if isinstance(obj, Mapping):
        return {str(key): to_plain(value) for key, value in sorted(obj.items(), key=lambda kv: str(kv[0]))}
    if isinstance(obj, (set, frozenset)):
        return sorted((to_plain(value) for value in obj), key=repr)
    if isinstance(obj, (list, tuple)):
        return [to_plain(value) for value in obj]
    if isinstance(obj, Path):
        return obj.as_posix()
    if obj is None or isinstance(obj, (str, bool, int, float)):
        return obj
    return str(obj)


# Fonction de remplacement des chemins propres au poste par des marqueurs
def _machine_paths() -> List[Tuple[str, str]]:
    """Return the ``(machine path, marker)`` pairs to rewrite, longest first."""
    test_root = Path(TEST_ROOT_VALUE).resolve().as_posix()
    repo_posix = REPO_ROOT.as_posix()
    repo_native = str(REPO_ROOT)
    pairs = [
        (test_root, TEST_ROOT_MARKER),
        (repo_posix, REPO_ROOT_MARKER),
        (repo_native, REPO_ROOT_MARKER),
        # Représentation `repr` d'un chemin Windows (barres obliques inverses doublées)
        (repo_native.replace("\\", "\\\\"), REPO_ROOT_MARKER),
    ]
    return sorted(set(pairs), key=lambda pair: -len(pair[0]))


# Fonction de normalisation des chaînes d'une structure
def normalize(obj: Any) -> Any:
    """Rewrite machine-dependent paths in every string of a structure.

    The ``test`` environment writes under a temporary root, and some public
    constants are absolute paths of the repository: both are replaced by
    markers so that a reference does not depend on the workstation. The path
    below a marker is written with forward slashes on every system.

    Args:
        obj: Structure (or string) to normalise.

    Returns:
        The same structure, strings rewritten.

    Examples:
        >>> normalize({"a": [REPO_ROOT.as_posix() + "/x"]})
        {'a': ['<REPO_ROOT>/x']}
        >>> normalize(REPO_ROOT.as_posix() + r"\\x\\y")
        '<REPO_ROOT>/x/y'
    """
    if isinstance(obj, str):
        for path, marker in _machine_paths():
            obj = obj.replace(path, marker)
        # Séparateurs Windows (simples ou doublés par `repr`) du reste du chemin
        return _MARKED_PATH.sub(lambda match: re.sub(r"\\+", "/", match.group()), obj)
    if isinstance(obj, dict):
        return {normalize(key): normalize(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [normalize(value) for value in obj]
    return obj


# Fonction d'écriture JSON stable
def dump_json(obj: Any) -> str:
    """Serialise a structure as indented, key-sorted JSON ending with a newline.

    Args:
        obj: JSON-compatible structure.

    Returns:
        The JSON text.

    Examples:
        >>> dump_json({"b": 1, "a": 2})
        '{\\n  "a": 2,\\n  "b": 1\\n}\\n'
    """
    return json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


# Fonction d'écriture YAML stable
def dump_yaml(obj: Any) -> str:
    """Serialise a structure as block-style, key-sorted YAML.

    Args:
        obj: YAML-compatible structure.

    Returns:
        The YAML text.

    Examples:
        >>> dump_yaml({"b": 1, "a": [2]})
        'a:\\n- 2\\nb: 1\\n'
    """
    return yaml.safe_dump(obj, sort_keys=True, allow_unicode=True, default_flow_style=False, width=4096)


# ──────────────────────────────────────────────────────────────────────
# Chargement de la configuration
# ──────────────────────────────────────────────────────────────────────

# Profondeur d'imbrication du contexte de lecture de la configuration
_ENVIRONMENT_DEPTH = 0


# Gestionnaire de contexte de lecture de la configuration d'un environnement
@contextlib.contextmanager
def configuration_environment() -> Iterator[None]:
    """Make every environment loadable without secrets or temporary directory.

    The ``test`` environment resolves its paths below ``TRADE_TEST_ROOT``: a
    fixed value is set (and rewritten into a marker by :func:`normalize`). The
    MLflow variables the configuration may read (tracking URI, experiment,
    workflow id) are removed, so that their defaults are recorded rather than
    the workstation's. The configuration cache is cleared before and after,
    since its key ignores these variables. Nested uses share the outermost one.

    Yields:
        Nothing; the previous value of the variable is restored on exit.
    """
    global _ENVIRONMENT_DEPTH
    # Contexte réentrant : seul le niveau le plus externe pose la variable et vide le
    # cache, ce qui évite de relire la configuration à chaque appel imbriqué
    outermost = _ENVIRONMENT_DEPTH == 0
    # Variables lues par la configuration : racine de `test` fixée, variables du suivi
    # MLflow retirées (la configuration doit garder ses valeurs par défaut, pas celles
    # du poste)
    variables = (TEST_ROOT_VARIABLE, *sorted(project_config.TRACKING_ENV_VARIABLES))
    previous = {name: os.environ.get(name) for name in variables}
    if outermost:
        for name in variables:
            os.environ.pop(name, None)
        os.environ[TEST_ROOT_VARIABLE] = TEST_ROOT_VALUE
        project_config._cached_section.cache_clear()
    _ENVIRONMENT_DEPTH += 1
    try:
        yield
    finally:
        _ENVIRONMENT_DEPTH -= 1
        if outermost:
            for name, value in previous.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            project_config._cached_section.cache_clear()


# Décorateur : calcul entier dans un seul contexte de lecture de la configuration
def configured(function: Callable[..., Any]) -> Callable[..., Any]:
    """Run a computation inside one :func:`configuration_environment`.

    The configuration is then read once per computation instead of once per
    section.

    Args:
        function: Computation to wrap.

    Returns:
        The wrapped computation.
    """

    @functools.wraps(function)
    def _wrapper(*args: Any, **kwargs: Any) -> Any:
        with configuration_environment():
            return function(*args, **kwargs)

    return _wrapper


# Fonction de chargement des paramètres d'un environnement
def parameters_of(env: str) -> Dict[str, Any]:
    """Load the merged parameters of an environment, as the pipeline does.

    Args:
        env: Kedro environment.

    Returns:
        The parameters (a deep copy).
    """
    with configuration_environment():
        return load_parameters(env)


# Fonction de chargement d'une section de configuration
def section_of(key: str, env: str) -> Dict[str, Any]:
    """Load a merged configuration section (catalog, mlflow, experiments…).

    Args:
        key: Section key of the configuration loader.
        env: Kedro environment.

    Returns:
        The section, or an empty mapping when the environment has none.
    """
    with configuration_environment():
        try:
            return load_config_section(key, env)
        except Exception:  # noqa: BLE001 - section absente de l'environnement
            return {}


# Fonction de fusion profonde de deux dictionnaires (valeurs Helm)
def deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> Dict[str, Any]:
    """Merge ``override`` into ``base`` recursively, as Helm merges values.

    Args:
        base: Default values.
        override: Values that take precedence.

    Returns:
        A new merged mapping.

    Examples:
        >>> deep_merge({"a": {"b": 1, "c": 2}}, {"a": {"c": 3}})
        {'a': {'b': 1, 'c': 3}}
    """
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), Mapping):
            merged[key] = deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


# Fonction de lecture d'un fichier YAML du dépôt
def _read_yaml(relative: str) -> Dict[str, Any]:
    """Read a YAML file of the repository (empty mapping when absent)."""
    path = REPO_ROOT / relative
    if not path.exists():
        return {}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


# Fonction des valeurs Helm d'un environnement (préréglage Onyxia de production)
def chart_values(env: str) -> Dict[str, Dict[str, Any]]:
    """Merge the chart values deployed for an environment.

    Production is the Onyxia preset (``values-onyxia.yaml``), the demonstration
    adds ``values-demo.yaml``. Each chart of the project (backend ``pipeline``,
    frontend ``dashboard``) merges its defaults with its own presets.

    Args:
        env: Kedro environment (``cloud`` or ``demo``).

    Returns:
        ``{"global": …, "pipeline": …, "dashboard": …}`` merged values.
    """
    presets = ["values.yaml", "values-onyxia.yaml"] + (["values-demo.yaml"] if env == "demo" else [])
    merged: Dict[str, Dict[str, Any]] = {}
    for key, chart in (("pipeline", HELM_BACKEND), ("dashboard", HELM_FRONTEND)):
        values: Dict[str, Any] = {}
        for name in presets:
            values = deep_merge(values, _read_yaml(f"helm/{chart}/{name}"))
        merged[key] = values
    # Valeurs globales : celles du frontend, seul chart qui en déclare (noms des secrets lus
    # par les sous-charts Superset)
    return {"global": merged["dashboard"].get("global") or {}, **merged}


# ──────────────────────────────────────────────────────────────────────
# Contrat externe
# ──────────────────────────────────────────────────────────────────────

# Fonction de localisation du dossier d'un paquet importable
def package_directory(name: str) -> Optional[Path]:
    """Return the directory of an importable package, without importing it.

    Args:
        name: Top-level package name.

    Returns:
        The package directory (repository or installed copy), ``None`` when the
        package cannot be found.

    Examples:
        >>> package_directory("trade_analysis").name
        'trade_analysis'
        >>> package_directory("no_such_package") is None
        True
    """
    import importlib.util

    spec = importlib.util.find_spec(name)
    if spec is None or not spec.submodule_search_locations:
        return None
    return Path(list(spec.submodule_search_locations)[0])


# Fonction de relevé des clés d'environnement lues par le code
def environment_keys_read(roots: Sequence[str] = ENV_SCAN_ROOTS) -> List[str]:
    """List the environment variables the production code reads, by static analysis.

    Detected forms, with a string literal or a module-level string constant as
    key: ``os.environ[KEY]``, ``<…environ…>.get(KEY)``, ``.pop(KEY)``,
    ``os.getenv(KEY)``. Only the keys are returned, never a value.

    Args:
        roots: Packages to scan, located by their import (absent ones are ignored).

    Returns:
        Sorted variable names.
    """
    keys = set()
    for root in roots:
        base = package_directory(root)
        if base is None:
            continue
        for path in sorted(base.rglob("*.py")):
            # Chemin relatif au dossier parent du paquet : `paquet/module.py`
            relative = path.relative_to(base.parent).as_posix()
            if any(relative.startswith(excluded) for excluded in ENV_SCAN_EXCLUDED):
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"))
            # Constantes de module : NOM = "LITTÉRAL"
            constants = {
                target.id: node.value.value
                for node in tree.body
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
                for target in node.targets
                if isinstance(target, ast.Name)
            }

            def _key(arg: ast.AST) -> Optional[str]:
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    return arg.value
                if isinstance(arg, ast.Name):
                    return constants.get(arg.id)
                return None

            for node in ast.walk(tree):
                if isinstance(node, ast.Subscript) and "environ" in ast.unparse(node.value):
                    key = _key(node.slice)
                elif isinstance(node, ast.Call) and node.args:
                    func = node.func
                    if isinstance(func, ast.Attribute) and func.attr in {"get", "pop"} and (
                        "environ" in ast.unparse(func.value)
                    ):
                        key = _key(node.args[0])
                    elif (isinstance(func, ast.Attribute) and func.attr == "getenv") or (
                        isinstance(func, ast.Name) and func.id == "getenv"
                    ):
                        key = _key(node.args[0])
                    else:
                        key = None
                else:
                    key = None
                if key and re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
                    keys.add(key)
    return sorted(keys)


# Fonction de relevé des variables lues par les credentials Kedro
def credential_keys(env: str) -> List[str]:
    """List the environment variables referenced by ``credentials.yml`` (``oc.env``).

    The files are scanned as text: no value is resolved.

    Args:
        env: Kedro environment.

    Returns:
        Sorted variable names.
    """
    keys = set()
    for layer in ("base", env):
        path = REPO_ROOT / "config" / layer / "credentials.yml"
        if path.exists():
            keys.update(re.findall(r"\$\{oc\.env:([A-Za-z_][A-Za-z0-9_]*)", path.read_text(encoding="utf-8")))
    return sorted(keys)


# Fonction de test d'un nom de ressource Kubernetes
def _is_resource_name(value: Any) -> bool:
    """Tell whether a value is a valid Kubernetes resource name (DNS subdomain).

    Examples:
        >>> _is_resource_name("trade-s3-credentials"), _is_resource_name("SECRET_KEY = x")
        (True, False)
    """
    return isinstance(value, str) and bool(re.fullmatch(r"[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?", value))


# Fonction de relevé des secrets référencés par des valeurs Helm
def _secret_references(values: Any) -> Dict[str, List[str]]:
    """Collect ``secret name -> keys`` from chart values (``existingSecret``, ``secretEnv``…)."""
    found: Dict[str, set] = {}

    def _walk(node: Any, key: str = "") -> None:
        if isinstance(node, Mapping):
            # Seuls les noms valides de ressources Kubernetes sont retenus (une clé
            # `secret` peut aussi porter un fragment de configuration Superset)
            if _is_resource_name(node.get("secret")):
                found.setdefault(node["secret"], set()).update([str(node["key"])] if node.get("key") else [])
            for child_key, child in node.items():
                if child_key in {"existingSecret", "readerSecret", "s3Secret", "credentialsSecret"} and (
                    _is_resource_name(child)
                ):
                    found.setdefault(child, set())
                _walk(child, str(child_key))
        elif isinstance(node, list):
            for child in node:
                _walk(child, key)

    _walk(values)
    return {name: sorted(keys) for name, keys in sorted(found.items())}


# Fonction des clés de tags MLflow posées par le pipeline
def mlflow_tag_keys(env: str, tracking: Mapping[str, Any]) -> Dict[str, Any]:
    """Record the MLflow tag keys and artifact paths written by the run hooks and reports.

    The functions are called on an in-memory tracker: no server is contacted.

    Args:
        env: Kedro environment.
        tracking: The ``tracking`` parameters of the environment.

    Returns:
        Run tags (with placeholder values), report tags, metrics and artifacts,
        failure tags and experiment tag.
    """
    environ = {"WORKFLOW_ID": "<workflow_id>", "GIT_SHA": "<git_sha>", "IMAGE_TAG": "<image_tag>"}
    tags = run_tags("<node>", env, {}, environ, scope_filters=FORCE_SCOPE_FILTERS)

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
        "run_tags": tags,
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


# Fonction des commandes du projet
def project_commands() -> Dict[str, List[str]]:
    """List the project commands (``kedro <group> <command>``) and their options.

    Returns:
        ``"group command" -> sorted option flags``.
    """
    commands: Dict[str, List[str]] = {}

    def _walk(command: click.Command, prefix: str) -> None:
        if isinstance(command, click.Group):
            for name, child in sorted(command.commands.items()):
                _walk(child, f"{prefix} {name}".strip())
            return
        options = sorted(opt for param in command.params for opt in getattr(param, "opts", []))
        commands[prefix] = options

    for name, child in sorted(project_cli.commands.items()):
        _walk(child, name)
    return commands


# Fonction des ressources Argo du contrat
def argo_contract(env: str, dag: Mapping[str, Any]) -> Dict[str, Any]:
    """Describe the Argo resources of an environment from its DAG data and chart values.

    Args:
        env: Kedro environment (``cloud`` or ``demo``).
        dag: Parsed DAG data (``dag-<env>.yaml``).

    Returns:
        Template and cron names, entry points with their tasks (node,
        experiment, mutex), exit handler, mutexes, workflow parameters,
        labels, command and service account.
    """
    pipeline = chart_values(env)["pipeline"]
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
    return {
        "workflow_template": workflow["name"],
        "cron_workflows": sorted(f"{workflow['name']}-{name}" for name in entry_points),
        "entry_points": entry_points,
        "exit_handler": dag.get("exit"),
        "mutexes": sorted(set(dag.get("mutexes") or []) | {workflow.get("runMutex")} - {None}),
        "parameters": ["image-tag", *[parameter["name"] for parameter in workflow.get("parameters", [])]],
        "labels": workflow.get("labels"),
        "command": workflow.get("command"),
        "kedro_params": workflow.get("kedroParams"),
        "service_account": pipeline.get("serviceAccount"),
        "image_repository": (pipeline.get("image") or {}).get("repository"),
        "schedules": {
            key: value for key, value in (pipeline.get("schedules") or {}).items() if key != "entryPoints"
        },
    }


# Fonction de calcul du contrat externe
@configured
def compute_contract(env: str) -> Dict[str, Any]:
    """Compute what production sees from outside, for one environment.

    Args:
        env: Kedro environment.

    Returns:
        The contract, JSON-compatible and normalised.
    """
    params = parameters_of(env)
    catalog = section_of("catalog", env)
    expected = expected_datasets(params)

    # Registres : fraîcheur, curseurs, téléchargements, travail BACI, correspondances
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
            "reference": block.get("REFERENCE"),
        }
    registries = {
        "freshness": {
            name.split(".", 1)[1]: to_plain(value)
            for name, value in expected.items() if name.startswith("state.")
        },
        "cursors": catalog.get("state.cursors"),
        "downloads": downloads,
        "baci_work": {
            "work_path": (baci.get("PASSES") or {}).get("WORK_PATH"),
            "bucket": baci.get("BUCKET"),
            "example": work_root(
                str((baci.get("PASSES") or {}).get("WORK_PATH")), WITNESS_VINTAGE, WITNESS_FIT_ID, baci.get("BUCKET")
            ),
        },
        "concordance_cache": {
            "path": concordance_path,
            "registry": concordance_registry_path(concordance_path),
            "bucket": baci.get("BUCKET"),
        },
        "backups": (params.get("maintenance") or {}).get("BACKUP"),
    }

    # Suivi MLflow : expérience de chaque nœud, configuration, clés de tags
    with configuration_environment():
        default = register_pipelines(params)["__default__"]
    experiments = {node.name: tag_values(node.tags, "experiment") for node in default.nodes}
    mlflow = {
        "experiments_by_node": experiments,
        "mlflow_config": section_of("mlflow", env),
        "tags": mlflow_tag_keys(env, params.get("tracking") or {}),
    }

    # Ressources Argo et valeurs du chart (environnements dotés d'un DAG rendu)
    argo = None
    secrets_values: Dict[str, Any] = {}
    superset: Dict[str, Any] = {
        "serving": {key: params["serving"].get(key) for key in ("DBNAME", "CATALOG_ALIAS", "SCHEMA", "DATA_PATH")},
    }
    if env in CHART_ENVIRONMENTS:
        dag = yaml.safe_load(compute_dag(env))
        argo = argo_contract(env, dag)
        values = chart_values(env)
        secrets_values = _secret_references(values)
        superset["dashboard_import_schema"] = values["dashboard"]["dashboardImport"].get("schema")
        superset["catalog"] = values["dashboard"].get("catalog")

    contract = {
        "environment": env,
        "ducklake": {
            "datasets": {name: to_plain(value) for name, value in expected.items()},
            "catalog": catalog,
        },
        "registries": registries,
        "mlflow": mlflow,
        "argo": argo,
        "secrets": {
            "chart_secrets": secrets_values,
            "credential_keys": credential_keys(env),
            "environment_keys_read": environment_keys_read(),
        },
        "superset": superset,
        "commands": project_commands(),
    }
    return normalize(to_plain(contract))


# ──────────────────────────────────────────────────────────────────────
# Empreintes de fraîcheur
# ──────────────────────────────────────────────────────────────────────

# Fonction des fichiers CEPII témoins
def witness_cepii() -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Return two minimal, fixed CEPII tables (distances and geography).

    Returns:
        ``(dist, geo)`` frames.
    """
    dist = pd.DataFrame(
        {"iso_o": ["FRA", "DEU"], "iso_d": ["DEU", "FRA"], "dist": [880.0, 880.0], "contig": [1, 1]}
    )
    geo = pd.DataFrame({"iso3": ["DEU", "FRA"], "landlocked": [0, 0], "area": [357.0, 549.0]})
    return dist, geo


# Fonction des tables de correspondance témoins
def witness_concordances(vintage: str) -> Dict[Tuple[str, str], pd.DataFrame]:
    """Return one minimal, fixed correspondence table into ``vintage``.

    Args:
        vintage: Target vintage label.

    Returns:
        ``{("HS2022", vintage): table}``.
    """
    table = pd.DataFrame({"source": ["010121", "010129"], "target": ["010121", "010129"]})
    return {("HS2022", vintage): table}


# Fonction de calcul des empreintes d'un environnement
@configured
def compute_fingerprints(env: str) -> Dict[str, Any]:
    """Compute every freshness fingerprint of an environment, with its inputs.

    The fingerprints of a step are the same for all its units: they are
    computed once per step. Partners and network are computed for the flows of
    the configuration and for both flows. Two values depend on data rather than
    configuration: the CEPII digest of BACI and the correspondence-table digest
    of the historical partner rows; they are computed on fixed witness tables.

    Args:
        env: Kedro environment.

    Returns:
        The fingerprints, JSON-compatible and normalised.
    """
    params = parameters_of(env)
    runtime = params["runtime"]

    # BACI : une empreinte par millésime, sans puis avec les fichiers CEPII témoins
    baci_config = replace(
        baci_config_from_params(params["baci"].get("PARAMETERS")),
        apply_nes=bool(params["baci"].get("APPLY_NES", True)),
    )
    dist, geo = witness_cepii()
    cepii = baci_inputs(dist, geo)

    # Partenaires : empreintes par métrique et par sens, puis lignes historiques
    vulnerabilities = params["vulnerabilities"]
    partner_config = vulnerability_config_from_params(vulnerabilities.get("PARAMETERS") or {})
    partner_flows = load_flows(vulnerabilities)
    in_force = partner_requested(partner_config, partner_flows)
    vintages = requested_vintages(vulnerabilities.get("VINTAGES", []), runtime["NOMENCLATURES"]["HS"])
    on_unmapped = vulnerabilities.get("VINTAGES_ON_UNMAPPED", "drop")
    historical = {
        str(vintage): {
            "witness_table": historical_requested(in_force, witness_concordances(str(vintage)), str(vintage), on_unmapped),
            "no_table": historical_requested(in_force, {}, str(vintage), on_unmapped),
        }
        for vintage in vintages
    }

    # Réseau
    network_block = vulnerabilities["NETWORK_VULNERABILITIES"]
    network_config = network_config_from_params(network_block.get("PARAMETERS") or {})
    network_flows = load_flows(network_block)

    # Synthèse et cohérence
    synthesis_block = params["synthesis"]["SYNTHESIS"]
    synthesis_config = synthesis_config_from_params(synthesis_block.get("PARAMETERS") or {})
    synthesis_flows, _ = load_synthesis_flows(synthesis_block, vulnerabilities, synthesis_config)
    synthesis_vintages = load_synthesis_vintages(synthesis_block, synthesis_config)
    sources = synthesis_block["SOURCES"]
    filters = synthesis_block.get("FILTERS") or {}
    coherence_config = coherence_config_from_params(
        params["synthesis"]["COHERENCE"].get("PARAMETERS") or {}
    )

    lock = load_lock()
    fingerprints = {
        "_units": {
            "rule": (
                "Fingerprints are kept per unit but do not depend on it: every unit of a "
                "step receives the same fingerprints. Partners and network are keyed "
                "'<metric>/<flow>' and computed for the configured flows and for both flows."
            ),
            "historical_vintages": [str(vintage) for vintage in vintages],
            "witness_cepii": {"dist": to_plain(dist.to_dict("list")), "geo": to_plain(geo.to_dict("list"))},
            "witness_concordance": "one table HS2022 -> <vintage>, two identity codes (010121, 010129)",
            "baci_work_example": {"vintage": WITNESS_VINTAGE, "fit_id": WITNESS_FIT_ID},
        },
        "fingerprint_doctest": fingerprint("HHI", {"world_code": "WORLD"}),
        "methodology_lock": {
            name: {"revision": entry.get("revision"), "code_hash": entry.get("code_hash")}
            for name, entry in sorted(lock.items())
        },
        "baci": {
            "methodology_only": baci_requested(baci_config),
            "with_witness_cepii": baci_requested(baci_config, cepii),
            "witness_cepii_digest": cepii,
        },
        "partners": {
            "configured_flows": list(partner_flows),
            "in_force": in_force,
            "both_flows": partner_requested(partner_config, _WITNESS_FLOWS),
            "historical": historical,
            "on_unmapped": on_unmapped,
        },
        "network": {
            "configured_flows": list(network_flows),
            "requested": network_requested(network_config, network_flows),
            "both_flows": network_requested(network_config, _WITNESS_FLOWS),
        },
        "synthesis": {
            "flows": to_plain(synthesis_flows),
            "vintages": to_plain(synthesis_vintages),
            "requested": synthesis_context_requested(
                synthesis_config, sources, filters, synthesis_flows, synthesis_vintages
            ),
            "source_cursors": [
                to_plain(cursor) for cursor in source_cursors(sources, synthesis_config.context_columns)
            ],
        },
        "coherence": {"requested": coherence_requested(coherence_config)},
        "inputs": {
            "baci": to_plain(baci_config),
            "partners": to_plain(partner_config),
            "network": to_plain(network_config),
            "synthesis": to_plain(synthesis_config),
            "synthesis_sources": to_plain(sources),
            "synthesis_filters": to_plain(filters),
            "coherence": to_plain(coherence_config),
        },
    }
    return normalize(to_plain(fingerprints))


# ──────────────────────────────────────────────────────────────────────
# DAG, SQL de service, datasets attendus
# ──────────────────────────────────────────────────────────────────────

# Fonction de rendu du DAG d'un environnement
@configured
def compute_dag(env: str) -> str:
    """Render the DAG data file of the chart for an environment.

    Args:
        env: Kedro environment (``cloud`` or ``demo``).

    Returns:
        The rendered ``dag-<env>.yaml`` text.
    """
    with configuration_environment():
        return render_files((env,), namespace="trade", package="trade_analysis")[f"dag-{env}.yaml"]


# Fonction de rendu du SQL de service
@configured
def compute_serving_sql(env: str) -> str:
    """Render the SQL of every serving table, without any connection.

    Two renderings: every source present (nominal), then the stand-in tables
    used when the optional sources are missing.

    Args:
        env: Kedro environment.

    Returns:
        The SQL text, one commented block per table.
    """
    params = parameters_of(env)
    serving = params["serving"]
    _, tables = source_tables(
        eurostat=params["eurostat"], comtrade=params["comtrade"],
        vulnerabilities=params["vulnerabilities"], synthesis=params["synthesis"],
    )
    context = serving_context(tables, params=serving, runtime=params["runtime"])
    variables, _ = render_context(context, {table.key for table in tables.values()})
    specs = build_table_specs(serving["TABLES"], variables)
    stub_variables, missing = render_context(context, set())

    blocks = [
        f"-- Serving SQL rendered for the environment '{env}' (no connection).",
        "-- prelude: nomenclature macros",
        *(statement.strip() for statement in context.prelude),
    ]
    for spec in specs:
        blocks.append(
            f"-- table: {spec.name} | partitioned: {spec.partitioned} | sort_by: {', '.join(spec.sort_by)}"
        )
        blocks.append(spec.sql.strip())
    for name, query in sorted((serving.get("METRICS") or {}).items()):
        blocks.append(f"-- metric: {name} ($serving = qualified serving schema)")
        blocks.append(Template(str(query)).safe_substitute({}).strip())
    for name in sorted(missing):
        blocks.append(f"-- stand-in for the missing optional source: {name}")
        blocks.append(stub_variables[name].strip())
    return normalize("\n".join(blocks) + "\n")


# Fonction des datasets attendus
@configured
def compute_datasets(env: str) -> Dict[str, Any]:
    """Serialise what every catalog dataset must designate (``expected_datasets``).

    Args:
        env: Kedro environment.

    Returns:
        Dataset name -> expectation, JSON-compatible and normalised.
    """
    return normalize(to_plain(expected_datasets(parameters_of(env))))


# ──────────────────────────────────────────────────────────────────────
# API publique
# ──────────────────────────────────────────────────────────────────────

# Motif de la représentation d'un ensemble de chaînes simples
_SET_REPR = re.compile(r"(frozenset\(\{|(?<![\w)])\{)((?:'[^'\\]*'(?:, )?)+)(\})")


# Fonction de tri des représentations d'ensembles
def _sort_set_reprs(obj: Any) -> Any:
    """Sort the elements of set representations, whose order depends on the hash seed.

    Args:
        obj: Structure whose strings may contain ``{'b', 'a'}`` or
            ``frozenset({'b', 'a'})``.

    Returns:
        The same structure, set elements sorted.

    Examples:
        >>> _sort_set_reprs({"value": "frozenset({'b', 'a'})"})
        {'value': "frozenset({'a', 'b'})"}
    """
    if isinstance(obj, str):
        def _sorted(match: "re.Match[str]") -> str:
            items = sorted(re.findall(r"'[^'\\]*'", match.group(2)))
            return f"{match.group(1)}{', '.join(items)}{match.group(3)}"

        return _SET_REPR.sub(_sorted, obj)
    if isinstance(obj, dict):
        return {key: _sort_set_reprs(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [_sort_set_reprs(value) for value in obj]
    return obj


# Fonction de troncature des représentations de constantes
def _truncate_reprs(obj: Any, max_length: int = API_REPR_LENGTH) -> Any:
    """Truncate the ``value`` strings of an API snapshot.

    Done after normalisation: truncating the raw ``repr`` would cut at a place
    depending on the length of memory addresses and machine paths.

    Args:
        obj: API snapshot (or part of it).
        max_length: Maximum length of a ``value`` string.

    Returns:
        The same structure, long ``value`` strings ending with ``...``.

    Examples:
        >>> _truncate_reprs({"value": "abcdefgh"}, max_length=6)
        {'value': 'abc...'}
    """
    if isinstance(obj, dict):
        return {
            key: value[: max_length - 3] + "..."
            if key == "value" and isinstance(value, str) and len(value) > max_length
            else _truncate_reprs(value, max_length)
            for key, value in obj.items()
        }
    if isinstance(obj, list):
        return [_truncate_reprs(value, max_length) for value in obj]
    return obj


# Fonction de capture de l'API publique d'un paquet
def compute_api(package: str) -> Dict[str, Any]:
    """Snapshot the public API of a package with ``api_snapshot.py`` (next to this module).

    The snapshot runs in a subprocess so that importing every module of the
    package leaves the current process untouched. Memory addresses, machine
    paths and the order of set elements are normalised, then long constant
    representations are truncated.

    Args:
        package: Root package.

    Returns:
        The snapshot, ``{module: {symbol: description}}``.

    Raises:
        RuntimeError: If the snapshot tool fails.
    """
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "api.json"
        environ = {
            **os.environ, "PYTHONPATH": str(REPO_ROOT), "KEDRO_DISABLE_TELEMETRY": "true",
            "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8", "MLFLOW_DISABLE_AGENT_HINT": "1",
            # Graine de hachage fixe : ordre plus stable des ensembles dans les représentations
            "PYTHONHASHSEED": "0",
        }
        completed = subprocess.run(
            [sys.executable, str(GOLDEN_DIR / "api_snapshot.py"), str(output),
             "--packages", package, "--public-without-all", "--max-repr-length", "0"],
            cwd=REPO_ROOT, env=environ, capture_output=True, text=True, encoding="utf-8",
            errors="replace", check=False,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"api_snapshot failed for {package}:\n{completed.stderr[-4000:]}")
        text = output.read_text(encoding="utf-8")
    text = re.sub(r" at 0x[0-9A-Fa-f]+", " at 0x…", text)
    text = re.sub(r"\b(?:Windows|Posix)Path\(", "Path(", text)
    return _truncate_reprs(normalize(_sort_set_reprs(json.loads(text))))


# ──────────────────────────────────────────────────────────────────────
# Ressources Kubernetes (helm template)
# ──────────────────────────────────────────────────────────────────────

# Exception : rendu Helm impossible sur ce poste
class HelmUnavailable(RuntimeError):
    """Raised when Helm or the upstream chart archives are not available."""


# Fonction de résolution de la commande helm
@functools.lru_cache(maxsize=1)
def helm_command() -> Tuple[str, ...]:
    """Resolve the command that runs Helm.

    Order: the ``HELM_BIN`` variable (e.g. ``wsl -e helm``), then ``helm`` on
    the ``PATH``, then ``wsl -e helm`` when WSL answers.

    Returns:
        The command as a tuple of arguments.

    Raises:
        HelmUnavailable: If no Helm can be run.
    """
    configured = os.environ.get(HELM_BIN_VARIABLE)
    candidates: List[Tuple[str, ...]] = []
    if configured:
        candidates.append(tuple(shlex.split(configured, posix=os.name != "nt")))
    found = shutil.which("helm")
    if found:
        candidates.append((found,))
    if shutil.which("wsl"):
        candidates.append(("wsl", "-e", "helm"))
    for candidate in candidates:
        try:
            completed = subprocess.run(
                [*candidate, "version", "--short"], capture_output=True, text=True, errors="replace",
                timeout=120, check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if completed.returncode == 0:
            return candidate
    raise HelmUnavailable(
        "helm not found: install it, or set HELM_BIN (for instance HELM_BIN='wsl -e helm')."
    )


# Fonction des archives des charts amont attendues
def upstream_archives() -> Dict[str, Path]:
    """Locate the upstream chart archives listed by the ``Chart.lock`` files.

    They are downloaded once into the ignored ``helm/<chart>/charts/`` folders,
    the library of the backend (OCI chart published by armature) included.

    Returns:
        Archive file name -> path.

    Raises:
        HelmUnavailable: If an archive is missing.
    """
    archives: Dict[str, Path] = {}
    missing: List[str] = []
    for chart in (HELM_BACKEND, HELM_FRONTEND):
        lock = _read_yaml(f"helm/{chart}/Chart.lock")
        for dependency in lock.get("dependencies") or []:
            if str(dependency.get("repository", "")).startswith("file://"):
                continue
            name = f"{dependency['name']}-{dependency['version']}.tgz"
            path = REPO_ROOT / "helm" / chart / "charts" / name
            if path.exists():
                archives[f"{chart}/{name}"] = path
            else:
                missing.append(f"helm/{chart}/charts/{name}")
    if missing:
        raise HelmUnavailable(
            "upstream chart archives missing ("
            + ", ".join(missing)
            + "): run `uv run python refactoring/update_golden.py --helm-deps` (network)."
        )
    return archives


# Fonction de disponibilité du rendu Helm
def helm_status() -> Optional[str]:
    """Tell whether the Kubernetes references can be computed here.

    Returns:
        None when Helm and the upstream archives are available, else the reason.
    """
    try:
        helm_command()
        upstream_archives()
    except HelmUnavailable as exc:
        return str(exc)
    return None


# Fonction de construction de l'arborescence de rendu
def _render_tree(folder: Path) -> None:
    """Assemble in ``folder`` the two charts of the project with their dependencies.

    The dependency archives pinned by the ``Chart.lock`` files are copied, the
    library of the backend included.
    """
    archives = upstream_archives()
    ignore = shutil.ignore_patterns("charts")
    for chart in (HELM_BACKEND, HELM_FRONTEND):
        shutil.copytree(REPO_ROOT / "helm" / chart, folder / chart, ignore=ignore)
        (folder / chart / "charts").mkdir()
    for key, path in archives.items():
        chart, name = key.split("/", 1)
        shutil.copy2(path, folder / chart / "charts" / name)


# Fonction de découpage du rendu Helm en documents sourcés
def split_rendered(text: str) -> List[Tuple[str, Dict[str, Any]]]:
    """Split a ``helm template`` output into ``(source template, resource)`` pairs.

    Args:
        text: Multi-document YAML rendered by Helm.

    Returns:
        The non-empty documents with the path of their template.

    Examples:
        >>> split_rendered("---\\n# Source: c/templates/a.yaml\\nkind: A\\nmetadata: {name: x}\\n")
        [('c/templates/a.yaml', {'kind': 'A', 'metadata': {'name': 'x'}})]
    """
    documents = []
    for chunk in re.split(r"(?m)^---\s*$", text):
        match = re.search(r"(?m)^# Source: (.+)$", chunk)
        resource = yaml.safe_load(chunk)
        if not resource:
            continue
        documents.append((match.group(1).strip() if match else "", resource))
    return documents


# Fonction de réduction d'une variable d'environnement de conteneur
def _env_entry(entry: Mapping[str, Any]) -> Any:
    """Keep the value of a container variable, or only the key of its secret."""
    if "value" in entry:
        return entry["value"]
    source = entry.get("valueFrom") or {}
    for kind, reference in source.items():
        return {"from": kind, "key": (reference or {}).get("key") or (reference or {}).get("fieldPath")}
    return None


# Fonction de normalisation d'un rendu Helm
def normalize_rendered(text: str) -> Dict[str, Any]:
    """Index the rendered resources by kind and name, split into backend and frontend.

    * backend (backend chart of the project): every resource, whole;
    * frontend (frontend chart of the project, Superset included): only the content
      that survives the recreation of the frontend, without resource names —
      the dashboard export and the configuration that reads the serving
      catalog (serving fragment and the variables of the import job);
    * other: resources of any other origin, whole (none expected).

    Args:
        text: Multi-document YAML rendered by Helm.

    Returns:
        ``{"backend": …, "frontend": …, "other": …}``.
    """
    backend: Dict[str, Any] = {}
    other: Dict[str, Any] = {}
    dashboard_export: Dict[str, Any] = {}
    catalog_read: Dict[str, Any] = {}
    for source, resource in split_rendered(text):
        key = f"{resource.get('kind')}/{(resource.get('metadata') or {}).get('name')}"
        # Chart d'origine : premier segment du chemin du gabarit (« <chart>/templates/… »)
        match = re.match(r"^([^/]+)/(.*)$", source)
        origin, template = (match.group(1), match.group(2)) if match else ("", source)
        if origin == HELM_BACKEND:
            backend[key] = resource
        elif origin == HELM_FRONTEND:
            if template == "templates/configmap-dashboard.yaml":
                dashboard_export.update(resource.get("data") or {})
                dashboard_export.update(resource.get("binaryData") or {})
            elif template == "templates/configmap-serving.yaml":
                catalog_read["serving_configuration"] = resource.get("data") or {}
            elif template == "templates/job-import.yaml":
                containers = ((resource.get("spec") or {}).get("template") or {}).get("spec", {}).get("containers", [])
                catalog_read["import_job_env"] = {
                    entry["name"]: _env_entry(entry) for container in containers for entry in container.get("env") or []
                }
        else:
            other[key] = {"source": source, "resource": resource}
    return {
        "backend": backend,
        "frontend": {"dashboard_export": dashboard_export, "catalog_read": catalog_read},
        "other": other,
    }


# Fonction de rendu Helm d'un préréglage
def compute_k8s(preset: str) -> Dict[str, Any]:
    """Render the backend and frontend charts for a preset and normalise the resources.

    Args:
        preset: Key of :data:`HELM_PRESETS` (``onyxia-cloud``, ``onyxia-demo``,
            ``generic-cloud``).

    Returns:
        The normalised resources (see :func:`normalize_rendered`).

    Raises:
        HelmUnavailable: If Helm or the upstream archives are missing.
        RuntimeError: If ``helm template`` fails.
    """
    command = helm_command()
    rendered: List[str] = []
    with tempfile.TemporaryDirectory() as folder:
        _render_tree(Path(folder))
        for chart, spec in HELM_PRESETS[preset].items():
            arguments = [*command, "template", HELM_RELEASE, chart, "-n", HELM_NAMESPACE]
            for values in spec["values"]:
                arguments += ["-f", f"{chart}/{values}"]
            for assignment in spec["set"]:
                arguments += ["--set", assignment]
            completed = subprocess.run(
                arguments, cwd=folder, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=300, check=False,
            )
            if completed.returncode != 0:
                raise RuntimeError(f"helm template failed for {preset} ({chart}):\n{completed.stderr[-4000:]}")
            rendered.append(completed.stdout)
    return normalize(normalize_rendered("\n---\n".join(rendered)))


# ──────────────────────────────────────────────────────────────────────
# Inventaire des références
# ──────────────────────────────────────────────────────────────────────

# Référence de non-régression
@dataclass(frozen=True)
class Reference:
    """A non-regression reference file and the way to recompute it.

    Attributes:
        name: File name under ``tests/golden/split/``.
        kind: ``json`` (structure), ``yaml`` (structure stored as YAML text) or
            ``text`` (compared line by line).
        compute: Function returning the current value (structure or text).
        needs_helm: Whether Helm is required.
    """

    name: str
    kind: str
    compute: Callable[[], Any]
    needs_helm: bool = False

    @property
    def path(self) -> Path:
        """Path of the stored reference."""
        return GOLDEN_DIR / self.name

    def render(self, value: Any) -> str:
        """Serialise a computed value into the stored text.

        Args:
            value: Value returned by :attr:`compute`.

        Returns:
            The text to store.
        """
        if isinstance(value, str):
            return value
        return dump_json(value) if self.kind == "json" else dump_yaml(value)

    def parse(self, text: str) -> Any:
        """Parse a stored text into the compared value.

        Args:
            text: Stored text.

        Returns:
            A structure (``json`` / ``yaml``) or the text itself.
        """
        if self.kind == "json":
            return json.loads(text)
        if self.kind == "yaml":
            return yaml.safe_load(text)
        return text


# Fonction de l'inventaire des références
def references() -> List[Reference]:
    """List every reference of the split, in a stable order.

    Returns:
        The references.
    """
    items: List[Reference] = []
    for env in ENVIRONMENTS:
        items += [
            Reference(f"contract-{env}.json", "json", functools.partial(compute_contract, env)),
            Reference(f"fingerprints-{env}.json", "json", functools.partial(compute_fingerprints, env)),
            Reference(f"serving-{env}.sql", "text", functools.partial(compute_serving_sql, env)),
            Reference(f"datasets-{env}.json", "json", functools.partial(compute_datasets, env)),
        ]
    for env in CHART_ENVIRONMENTS:
        items.append(Reference(f"dag-{env}.yaml", "yaml", functools.partial(compute_dag, env)))
    for preset in HELM_PRESETS:
        items.append(Reference(f"k8s-{preset}.yaml", "yaml", functools.partial(compute_k8s, preset), needs_helm=True))
    for label, package in API_PACKAGES.items():
        items.append(Reference(f"api-{label}.json", "json", functools.partial(compute_api, package)))
    return sorted(items, key=lambda item: item.name)


# Fonction de sélection des références par motif
def select(patterns: Sequence[str] = ()) -> List[Reference]:
    """Select the references whose file name matches one of the patterns.

    Args:
        patterns: Glob patterns (``fnmatch``); all references when empty.

    Returns:
        The selected references.

    Examples:
        >>> [item.name for item in select(["dag-*"])]
        ['dag-cloud.yaml', 'dag-demo.yaml']
    """
    items = references()
    if not patterns:
        return items
    return [item for item in items if any(fnmatch.fnmatch(item.name, pattern) for pattern in patterns)]


# ──────────────────────────────────────────────────────────────────────
# Changements admis et comparaison
# ──────────────────────────────────────────────────────────────────────

# Fichier des changements admis
ALLOWED_CHANGES_PATH = GOLDEN_DIR / "allowed_changes.yml"
# Champs obligatoires d'une entrée de changement admis
_ALLOWED_FIELDS: Tuple[str, ...] = ("reference", "path", "before", "after", "justification", "prompt")
# Valeur de `path` d'une règle de renommage de paquet Python
PACKAGE_PATH = "package"
# Nombre maximal de lignes de diff affichées
MAX_DIFF_LINES = 200


# Changement admis entre une référence et le calcul courant
@dataclass(frozen=True)
class AllowedChange:
    """One admitted difference between a stored reference and the current computation.

    Attributes:
        reference: Glob pattern of the reference file names concerned.
        path: ``text`` (substring replacement in a text reference),
            ``package`` (renaming of a Python package: ``before`` and ``after``
            are package names, replaced as whole words in every key and string
            of the reference) or a JSON pointer (``/a/b/0``; ``~1`` stands for
            ``/`` and ``~0`` for ``~`` inside a key; a ``*`` segment matches any
            key or index).
        before: Value in the stored reference (``None``: the key is added).
        after: Value now computed (``None``: the key is removed).
        justification: Why the change is admissible.
        prompt: Step of the split that introduced it.
        key: When true, ``path`` designates a mapping and ``before`` / ``after``
            are the old and new names of one of its keys (value unchanged).
    """

    reference: str
    path: str
    before: Any
    after: Any
    justification: str
    prompt: str
    key: bool = False


# Fonction de lecture des changements admis
def load_allowed_changes(path: Path = ALLOWED_CHANGES_PATH) -> List[AllowedChange]:
    """Read and validate ``allowed_changes.yml``.

    Args:
        path: File to read.

    Returns:
        The admitted changes.

    Raises:
        ValueError: If an entry lacks a field, has an empty justification, has
            neither a ``before`` nor an ``after`` value, or is a package rule
            whose names are not Python identifiers.
    """
    if not path.exists():
        return []
    document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    changes = []
    for rank, entry in enumerate(document.get("changes") or []):
        missing = [name for name in _ALLOWED_FIELDS if name not in entry]
        if missing:
            raise ValueError(f"allowed change #{rank}: missing field(s) {missing}")
        if not str(entry["justification"] or "").strip():
            raise ValueError(f"allowed change #{rank}: empty justification")
        if entry["before"] is None and entry["after"] is None:
            raise ValueError(f"allowed change #{rank}: 'before' and 'after' are both null")
        if entry["path"] == PACKAGE_PATH and not all(
            str(entry[name] or "").isidentifier() for name in ("before", "after")
        ):
            raise ValueError(f"allowed change #{rank}: a package rule renames one identifier into another")
        changes.append(AllowedChange(**{name: entry[name] for name in (*_ALLOWED_FIELDS, "key") if name in entry}))
    return changes


# Fonction de découpage d'un pointeur JSON
def _pointer_segments(pointer: str) -> List[str]:
    """Split a JSON pointer into unescaped segments.

    Examples:
        >>> _pointer_segments("/a~1b/0")
        ['a/b', '0']
    """
    if not pointer.startswith("/"):
        raise ValueError(f"invalid JSON pointer: {pointer!r}")
    return [segment.replace("~1", "/").replace("~0", "~") for segment in pointer.split("/")[1:]]


# Fonction de résolution des emplacements d'un motif de pointeur
def _matching_parents(document: Any, segments: Sequence[str]) -> Iterator[Tuple[Any, Any]]:
    """Yield ``(container, key)`` for every location matched by the segments."""
    if not segments:
        return
    head, rest = segments[0], segments[1:]
    if isinstance(document, dict):
        keys = list(document) if head == "*" else [head]
    elif isinstance(document, list):
        keys = list(range(len(document))) if head == "*" else ([int(head)] if head.isdigit() else [])
    else:
        return
    for key in keys:
        if not rest:
            yield document, key
        elif (isinstance(document, dict) and key in document) or (
            isinstance(document, list) and 0 <= key < len(document)
        ):
            yield from _matching_parents(document[key], rest)


# Fonction d'application d'un changement admis à une structure
def _apply_structured(document: Any, change: AllowedChange) -> int:
    """Apply one change to a structure in place; return the number of locations changed."""
    segments = _pointer_segments(change.path)
    applied = 0
    if change.key:
        # Renommage d'une clé : `path` désigne le dictionnaire parent
        containers = [document] if not segments else [
            parent[key] for parent, key in _matching_parents(document, segments)
            if isinstance(parent, (dict, list)) and _has(parent, key)
        ]
        for container in containers:
            if isinstance(container, dict) and change.before in container and change.after not in container:
                container[change.after] = container.pop(change.before)
                applied += 1
        return applied
    for parent, key in list(_matching_parents(document, segments)):
        present = _has(parent, key)
        if change.before is None:
            if not present and isinstance(parent, dict):
                parent[key] = change.after
                applied += 1
        elif present and parent[key] == change.before:
            if change.after is None:
                del parent[key]
            else:
                parent[key] = change.after
            applied += 1
    return applied


# Fonction de renommage d'un paquet dans une référence
def _rename_package(value: Any, before: str, after: str) -> Tuple[Any, int]:
    """Rename a Python package, as a whole word, in every key and string of a value.

    Args:
        value: Structure or text of a reference.
        before: Former package name.
        after: New package name.

    Returns:
        ``(value, count)``: the renamed copy and the number of replacements.

    Examples:
        >>> _rename_package({"old.io": ["python -m old", "old_name", "bold"]}, "old", "new")
        ({'new.io': ['python -m new', 'old_name', 'bold']}, 2)
    """
    pattern = re.compile(rf"(?<!\w){re.escape(before)}(?!\w)")
    count = 0

    def _walk(node: Any) -> Any:
        nonlocal count
        if isinstance(node, str):
            renamed, found = pattern.subn(after, node)
            count += found
            return renamed
        if isinstance(node, dict):
            return {_walk(key): _walk(item) for key, item in node.items()}
        if isinstance(node, list):
            return [_walk(item) for item in node]
        return node

    return _walk(value), count


# Fonction de test de présence d'une clé ou d'un indice
def _has(container: Any, key: Any) -> bool:
    """Tell whether a mapping has a key, or a list an index."""
    if isinstance(container, dict):
        return key in container
    if isinstance(container, list):
        return isinstance(key, int) and 0 <= key < len(container)
    return False


# Fonction d'application des changements admis à une référence
def apply_allowed_changes(
    reference: Reference, expected: Any, changes: Sequence[AllowedChange]
) -> Tuple[Any, List[AllowedChange]]:
    """Apply the admitted changes of one reference to its stored value.

    The changes apply in the order of the file: a package rule renames what the
    entries before it produced, so it comes after them.

    Args:
        reference: The reference.
        expected: Parsed stored value (modified copy returned).
        changes: Every admitted change.

    Returns:
        ``(value, unused)``: the stored value with the changes applied, and the
        changes of this reference that matched nothing (obsolete entries).

    Examples:
        >>> ref = Reference("x.json", "json", dict)
        >>> change = AllowedChange("x.json", "/a", 1, 2, "test", "R-00")
        >>> apply_allowed_changes(ref, {"a": 1}, [change])
        ({'a': 2}, [])
    """
    value = json.loads(json.dumps(expected)) if reference.kind != "text" else expected
    unused = []
    for change in changes:
        if not fnmatch.fnmatch(reference.name, change.reference):
            continue
        if change.path == PACKAGE_PATH:
            value, count = _rename_package(value, str(change.before), str(change.after))
            if count == 0:
                unused.append(change)
        elif change.path == "text":
            if not isinstance(value, str) or str(change.before) not in value:
                unused.append(change)
                continue
            value = value.replace(str(change.before), "" if change.after is None else str(change.after))
        elif _apply_structured(value, change) == 0:
            unused.append(change)
    return value, unused


# Fonction de diff lisible entre deux valeurs
def readable_diff(reference: Reference, expected: Any, actual: Any) -> str:
    """Return a unified diff between the expected and computed values.

    Args:
        reference: The reference (its kind chooses the serialisation).
        expected: Stored value, admitted changes applied.
        actual: Computed value.

    Returns:
        The diff, truncated to :data:`MAX_DIFF_LINES` lines.
    """
    def _text(value: Any) -> List[str]:
        if isinstance(value, str):
            return value.splitlines(keepends=True)
        rendered = dump_json(value) if reference.kind == "json" else dump_yaml(value)
        return rendered.splitlines(keepends=True)

    lines = list(difflib.unified_diff(
        _text(expected), _text(actual),
        fromfile=f"{reference.name} (reference + allowed changes)", tofile=f"{reference.name} (computed)",
    ))
    if len(lines) > MAX_DIFF_LINES:
        lines = lines[:MAX_DIFF_LINES] + [f"... ({len(lines) - MAX_DIFF_LINES} more diff lines)\n"]
    return "".join(lines)


# Résultat de la comparaison d'une référence
@dataclass(frozen=True)
class Comparison:
    """Outcome of the comparison of one reference.

    Attributes:
        reference: The reference.
        diff: Readable diff, empty when equal.
        unused: Admitted changes of this reference that matched nothing.
        missing: Whether the stored reference file is absent.
    """

    reference: Reference
    diff: str
    unused: Tuple[AllowedChange, ...] = ()
    missing: bool = False

    @property
    def ok(self) -> bool:
        """Whether the reference is up to date with no obsolete admitted change."""
        return not self.diff and not self.unused and not self.missing

    def message(self) -> str:
        """Human-readable explanation of a failed comparison."""
        parts = []
        if self.missing:
            parts.append(f"{self.reference.name}: reference file missing (run update_golden.py --write).")
        if self.diff:
            parts.append(
                f"{self.reference.name} differs from its reference. A difference is acceptable only "
                f"if it is one of the admissible changes listed at the top of allowed_changes.yml, "
                f"added there with its justification.\n{self.diff}"
            )
        for change in self.unused:
            parts.append(f"{self.reference.name}: obsolete allowed change (matches nothing): {change}")
        return "\n".join(parts)


# Fonction de comparaison d'une référence au calcul courant
def compare(reference: Reference, changes: Optional[Sequence[AllowedChange]] = None) -> Comparison:
    """Recompute a reference and compare it with the stored file.

    Args:
        reference: The reference.
        changes: Admitted changes (read from ``allowed_changes.yml`` when None).

    Returns:
        The comparison.
    """
    changes = load_allowed_changes() if changes is None else changes
    actual = reference.parse(reference.render(reference.compute()))
    if not reference.path.exists():
        return Comparison(reference, "", missing=True)
    stored = reference.parse(reference.path.read_text(encoding="utf-8"))
    expected, unused = apply_allowed_changes(reference, stored, changes)
    diff = "" if expected == actual else readable_diff(reference, expected, actual)
    return Comparison(reference, diff, tuple(unused))


# Fonction d'écriture d'une référence
def write_reference(reference: Reference, value: Any) -> None:
    """Store a computed value as the reference file (LF line endings).

    Args:
        reference: The reference.
        value: Computed value.
    """
    reference.path.write_text(reference.render(value), encoding="utf-8", newline="\n")
