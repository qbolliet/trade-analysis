"""Resolved configuration of an environment, for the tests that scan it whole.

The parameters are merged as the pipeline merges them; the catalog and the
credentials are read by the configuration loader of the project, interpolations
(``trade.env``…) resolved with the current environment variables. Nothing is
instantiated and no connection is opened.
"""

from __future__ import annotations

import posixpath
import re
from pathlib import Path
from typing import Any, Dict, Iterator, Set, Tuple

from tests.fingerprints import fresh_parameters

ROOT = Path(__file__).resolve().parents[1]
# Sections parcourues : celles qui désignent des emplacements (les credentials n'en ont pas)
LOCATION_SECTIONS: Tuple[str, ...] = ("parameters", "catalog")
# Chemin S3 dans une chaîne : bucket en premier segment, puis la clé
S3_URL = re.compile(r"s3://([^/]+)/?(.*)")
# Préfixe commun à tous les chemins relatifs au bucket du projet
PROJECT_PREFIX = "trade/"


# Fonction de lecture de la configuration résolue d'un environnement
def resolved_configuration(env: str) -> Dict[str, Any]:
    """Return the parameters, catalog and credentials of an environment.

    Args:
        env: Kedro environment.

    Returns:
        ``{"parameters": …, "catalog": …, "credentials": …}``, resolved.
    """
    from kedro.config import OmegaConfigLoader

    from trade_analysis.settings import CONFIG_LOADER_ARGS

    loader = OmegaConfigLoader(conf_source=str(ROOT / "config"), env=env, **CONFIG_LOADER_ARGS)
    return {
        "parameters": fresh_parameters(env),
        "catalog": loader["catalog"],
        "credentials": loader["credentials"],
    }


# Fonction de parcours des valeurs d'une structure, avec leur clé
def scalar_items(node: Any, key: str = "") -> Iterator[Tuple[str, Any]]:
    """Yield ``(key, value)`` for every scalar of a nested structure.

    Args:
        node: Mapping, list or scalar.
        key: Key of ``node`` in its parent (the key of a list applies to its items).

    Yields:
        The key of each scalar and the scalar.

    Examples:
        >>> list(scalar_items({"a": [1, {"b": 2}]}))
        [('a', 1), ('b', 2)]
    """
    if isinstance(node, dict):
        for child_key, child in node.items():
            yield from scalar_items(child, str(child_key))
    elif isinstance(node, list):
        for child in node:
            yield from scalar_items(child, key)
    else:
        yield key, node


# Fonction de relevé des bases PostgreSQL des catalogues
def databases(config: Dict[str, Any]) -> Set[str]:
    """Every metadata database named by a configuration (``dbname``/``DBNAME`` keys).

    Args:
        config: Resolved configuration (:func:`resolved_configuration`).

    Returns:
        The database names.
    """
    return {
        str(value)
        for section in LOCATION_SECTIONS
        for key, value in scalar_items(config[section])
        if key.lower() == "dbname" and value
    }


# Fonction du préfixe de dossier d'un chemin S3
def directory_prefix(path: str) -> str:
    """Return the fixed directory part of an S3 key, a path template or a file.

    The part before the first ``{`` placeholder is kept, then cut at its last
    ``/`` unless the key designates a folder (ending with ``/`` or without an
    extension).

    Args:
        path: Key relative to the bucket.

    Returns:
        The directory, ending with ``/``.

    Examples:
        >>> directory_prefix("trade/state/baci/{vintage}.json")
        'trade/state/baci/'
        >>> directory_prefix("trade/datasets/cepii/dist_cepii.xls")
        'trade/datasets/cepii/'
        >>> directory_prefix("trade/datasets/comext")
        'trade/datasets/comext/'
    """
    fixed = path.split("{", 1)[0]
    if fixed != path or posixpath.splitext(fixed.rstrip("/"))[1]:
        fixed = fixed.rsplit("/", 1)[0] if "/" in fixed else ""
    return fixed.rstrip("/") + "/"


# Fonction de relevé des préfixes S3 d'une configuration
def s3_prefixes(config: Dict[str, Any]) -> Set[str]:
    """Every S3 folder a configuration reads or writes, relative to the bucket.

    Keys relative to the bucket (strings starting with ``trade/``) and keys of
    ``s3://`` URLs are both collected: data paths of DuckLake catalogs,
    registries, work folders, caches, input files, backups.

    Args:
        config: Resolved configuration (:func:`resolved_configuration`).

    Returns:
        The folders, each ending with ``/``.
    """
    found = set()
    for section in LOCATION_SECTIONS:
        for _, value in scalar_items(config[section]):
            if not isinstance(value, str):
                continue
            match = S3_URL.match(value)
            key = match.group(2) if match else value
            if key.startswith(PROJECT_PREFIX):
                found.add(directory_prefix(key))
    return found
