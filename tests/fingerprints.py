"""Freshness fingerprints of every step, computed from the configuration alone.

A freshness fingerprint is what a step compares with its registry to decide
whether a unit must be recomputed: a fingerprint that changes recomputes the
step, then everything downstream, in the environment that runs it. The
fingerprints of ``cloud`` and ``demo`` are therefore pinned by
``tests/test_fingerprints.py``, and their independence from the instance
(bucket, endpoint) by ``tests/test_instance_storage.py``.

Every unit of a step receives the same fingerprints: they are computed once per
step. Partners and network are computed for the configured flows and for both
flows. Two values depend on data rather than configuration, the CEPII digest of
BACI and the correspondence-table digest of the historical partner rows: they
are computed on small fixed witness tables. Nothing here opens a network,
database or S3 connection.

When a methodology bump (``kedro trade methodology lock --bump``) or a change of
method parameters is meant to recompute production, the pinned values are
rewritten by::

    uv run python -m tests.fingerprints --write
"""

from __future__ import annotations

import argparse
import json
from dataclasses import replace
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

import pandas as pd

from armature.kedro import config as project_config
from armature.kedro.config import load_parameters
from trade_analysis.config import requested_vintages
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
from trade_analysis.steps.baci import baci_inputs, baci_requested
from trade_analysis.steps.coherence import coherence_requested
from trade_analysis.steps.network import network_requested
from trade_analysis.steps.partners import historical_requested, partner_requested
from trade_analysis.steps.synthesis import synthesis_context_requested

# Valeurs épinglées : une par environnement déployé
DATA_DIR = Path(__file__).resolve().parent / "data"
PINNED_ENVIRONMENTS: Tuple[str, ...] = ("cloud", "demo")
# Deux sens de flux, pour couvrir les empreintes d'un sens que la configuration n'active pas
BOTH_FLOWS: Tuple[str, ...] = ("import", "export")


# Fonction du chemin des valeurs épinglées d'un environnement
def pinned_path(env: str) -> Path:
    """Return the file of the pinned fingerprints of an environment.

    Args:
        env: Kedro environment.

    Returns:
        ``tests/data/fingerprints-<env>.json``.

    Examples:
        >>> pinned_path("cloud").name
        'fingerprints-cloud.json'
    """
    return DATA_DIR / f"fingerprints-{env}.json"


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
    """Return one minimal, fixed correspondence table from HS2022 into ``vintage``.

    Args:
        vintage: Target vintage label.

    Returns:
        ``{("HS2022", vintage): table}``, two identity codes.
    """
    table = pd.DataFrame({"source": ["010121", "010129"], "target": ["010121", "010129"]})
    return {("HS2022", vintage): table}


# Fonction de lecture des paramètres sans cache
def fresh_parameters(env: str) -> Dict[str, Any]:
    """Load the parameters of an environment, ignoring the configuration cache.

    The cache of :mod:`armature.kedro.config` is keyed by environment only: a
    variable read by the configuration (``S3_BUCKET``…) set since the previous
    load would be ignored without this reset.

    Args:
        env: Kedro environment.

    Returns:
        The merged parameters.
    """
    project_config._cached_section.cache_clear()
    try:
        return load_parameters(env)
    finally:
        project_config._cached_section.cache_clear()


# Fonction de calcul des empreintes d'un environnement
def compute_fingerprints(params: Mapping[str, Any]) -> Dict[str, Any]:
    """Compute every freshness fingerprint of a step from the parameters.

    Args:
        params: Merged parameters of an environment.

    Returns:
        ``{step: fingerprints}``, JSON-compatible: ``baci`` (without and with
        the witness CEPII files), ``partners`` (configured flows, both flows,
        historical rows per vintage with and without a correspondence table),
        ``network``, ``synthesis`` and ``coherence``.
    """
    runtime = params["runtime"]

    # Redressement BACI : une empreinte par millésime, sans puis avec les fichiers CEPII
    baci_config = replace(
        baci_config_from_params(params["baci"].get("PARAMETERS")),
        apply_nes=bool(params["baci"].get("APPLY_NES", True)),
    )
    dist, geo = witness_cepii()

    # Partenaires : par métrique et par sens, puis lignes historiques de chaque millésime
    vulnerabilities = params["vulnerabilities"]
    partner_config = vulnerability_config_from_params(vulnerabilities.get("PARAMETERS") or {})
    in_force = partner_requested(partner_config, load_flows(vulnerabilities))
    on_unmapped = vulnerabilities.get("VINTAGES_ON_UNMAPPED", "drop")
    vintages = requested_vintages(vulnerabilities.get("VINTAGES", []), runtime["NOMENCLATURES"]["HS"])
    historical = {
        str(vintage): {
            "witness_table": historical_requested(
                in_force, witness_concordances(str(vintage)), str(vintage), on_unmapped
            ),
            "no_table": historical_requested(in_force, {}, str(vintage), on_unmapped),
        }
        for vintage in vintages
    }

    # Réseau
    network_block = vulnerabilities["NETWORK_VULNERABILITIES"]
    network_config = network_config_from_params(network_block.get("PARAMETERS") or {})

    # Synthèse et cohérence
    synthesis_block = params["synthesis"]["SYNTHESIS"]
    synthesis_config = synthesis_config_from_params(synthesis_block.get("PARAMETERS") or {})
    synthesis_flows, _ = load_synthesis_flows(synthesis_block, vulnerabilities, synthesis_config)
    coherence_config = coherence_config_from_params(
        params["synthesis"]["COHERENCE"].get("PARAMETERS") or {}
    )

    return {
        "baci": {
            "methodology_only": baci_requested(baci_config),
            "with_witness_cepii": baci_requested(baci_config, baci_inputs(dist, geo)),
        },
        "partners": {
            "in_force": in_force,
            "both_flows": partner_requested(partner_config, BOTH_FLOWS),
            "historical": historical,
        },
        "network": {
            "requested": network_requested(network_config, load_flows(network_block)),
            "both_flows": network_requested(network_config, BOTH_FLOWS),
        },
        "synthesis": synthesis_context_requested(
            synthesis_config,
            synthesis_block["SOURCES"],
            synthesis_block.get("FILTERS") or {},
            synthesis_flows,
            load_synthesis_vintages(synthesis_block, synthesis_config),
        ),
        "coherence": coherence_requested(coherence_config),
    }


# Fonction de lecture des empreintes épinglées
def load_pinned(env: str) -> Dict[str, Any]:
    """Read the pinned fingerprints of an environment.

    Args:
        env: Kedro environment, one of :data:`PINNED_ENVIRONMENTS`.

    Returns:
        The fingerprints written by :func:`write_pinned`.
    """
    return json.loads(pinned_path(env).read_text(encoding="utf-8"))


# Fonction d'écriture des empreintes épinglées
def write_pinned(environments: Tuple[str, ...] = PINNED_ENVIRONMENTS) -> List[Path]:
    """Compute and write the pinned fingerprints, as sorted indented JSON.

    Args:
        environments: Environments to write.

    Returns:
        The written files.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    written = []
    for env in environments:
        path = pinned_path(env)
        content = json.dumps(compute_fingerprints(fresh_parameters(env)), indent=2, sort_keys=True)
        path.write_text(content + "\n", encoding="utf-8")
        written.append(path)
    return written


# Point d'entrée : réécriture volontaire des valeurs épinglées
def main(argv: Optional[List[str]] = None) -> int:
    """Rewrite the pinned fingerprints (``--write``).

    Args:
        argv: Command-line arguments; ``sys.argv`` when ``None``.

    Returns:
        Process exit code.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write", action="store_true", required=True, help="rewrite tests/data/fingerprints-*.json")
    parser.parse_args(argv)
    for path in write_pinned():
        print(f"written: {path.relative_to(DATA_DIR.parents[1]).as_posix()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
