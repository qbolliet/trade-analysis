"""Methodological lock of the trade pipeline: code changes that alter results recompute them.

The mechanism (digests of the normalised syntax tree of the declared code,
lock file, ``--bump`` / ``--accept`` decisions) lives in
:mod:`armature.methodology`. This module binds it to the project:

- :data:`~kedro_pipeline.methodology_sources.METHODOLOGY_SOURCES` declares, for
  every methodological name, the code its values depend on;
- the versioned file ``kedro_pipeline/methodology.lock`` records, per name, the
  digest of that code and a ``revision`` number;
- ``tests/test_methodology_lock.py`` fails when a digest no longer matches,
  until the developer runs either

  - ``python -m kedro_pipeline.methodology lock --bump HHI``: the change alters
    the values; the revision is incremented, or
  - ``python -m kedro_pipeline.methodology lock --accept HHI``: the change does
    not alter them (refactoring, performance); only the digest is updated;

- the revision enters the fingerprint parameters of the name
  (:func:`revised`), only when positive so that introducing the lock
  recomputes nothing. After a ``--bump``, the next scheduled run finds a
  different fingerprint and recomputes the name everywhere (reason
  ``fingerprint``, cascaded downstream); nothing is to be done in production.

``scripts/invalidate_freshness.py`` remains the tool for a recomputation
restricted to a scope (some reporters, vintages, periods).
"""
# Importation des modules
from __future__ import annotations
# Modules de base
from pathlib import Path
import sys
from typing import Any, Dict, Mapping, Optional, Sequence

# Modules du package
from armature import methodology as _mechanism
from kedro_pipeline.methodology_sources import METHODOLOGY_SOURCES

# Emplacement du verrou versionné du projet
LOCK_PATH = Path(__file__).with_name("methodology.lock")

# Verrou du projet : fichier, déclarations et commande citée dans les messages
LOCK = _mechanism.MethodologyLock(
    path=LOCK_PATH,
    sources=METHODOLOGY_SOURCES,
    command="python -m kedro_pipeline.methodology",
)


# Fonction de lecture du verrou du projet
def load_lock() -> Dict[str, Dict[str, Any]]:
    """Read the methodological lock of the project (cached per process).

    Returns:
        Mapping ``name -> {"revision", "code_hash", "sources"}``.

    Examples:
        >>> load_lock()["HHI"]["revision"] >= 0
        True
    """
    return LOCK.read()


# Fonction d'ajout de la révision aux paramètres d'une empreinte
def revised(
    name: str, params: Mapping[str, Any], lock: Optional[Mapping[str, Mapping[str, Any]]] = None
) -> Dict[str, Any]:
    """Return fingerprint parameters extended by the revision of a name.

    The revision is added only when positive: introducing the lock leaves
    every fingerprint unchanged, and only a ``--bump`` makes a name stale.

    Args:
        name: Methodological name.
        params: Fingerprint parameters.
        lock: Lock to read; the project's lock by default.

    Returns:
        A copy of ``params``, with ``methodology_revision`` when positive.

    Examples:
        >>> revised("HHI", {"a": 1}, lock={"HHI": {"revision": 2}})
        {'a': 1, 'methodology_revision': 2}
        >>> revised("HHI", {"a": 1}, lock={})
        {'a': 1}
    """
    # Lecture du verrou à chaque appel : un test peut substituer `load_lock`
    return _mechanism.revised(name, params, load_lock() if lock is None else lock)


# Point d'entrée de la ligne de commande
def main(argv: Optional[Sequence[str]] = None) -> int:
    """Check (``check``) or update (``lock [--bump …] [--accept …]``) the project's lock.

    Args:
        argv: Command-line arguments (``sys.argv[1:]`` by default).

    Returns:
        The exit code.
    """
    return _mechanism.main(argv, lock=LOCK)


if __name__ == "__main__":
    sys.exit(main())
