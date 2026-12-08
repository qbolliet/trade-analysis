"""Regenerate or check the non-regression references of the repository split.

The references live in ``tests/golden/split/`` and are computed by
``tests/golden/split/compute.py`` (configuration and code only, no network or
database; Helm for the Kubernetes references).

Writing the references is meant for their creation only. Afterwards, a
difference between a reference and the current code is either a regression to
fix, or one of the admissible changes listed at the top of
``tests/golden/split/allowed_changes.yml``, recorded there with its
justification: ``--write`` therefore refuses to overwrite a reference that
differs, unless ``--force`` is given.

Examples:
    Download the upstream Helm charts pinned by the Chart.lock files, once (network)::

        $ uv run python refactoring/update_golden.py --helm-deps

    Check every reference (exit code 1 on difference, Helm required)::

        $ uv run python refactoring/update_golden.py --check

    Create the missing references, or some of them::

        $ uv run python refactoring/update_golden.py --write --only "dag-*"
"""
# Importation des modules
# Modules de base
from __future__ import annotations

import argparse
import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import List, Optional, Sequence

# Racine du dépôt et module de calcul des références
REPO_ROOT = Path(__file__).resolve().parents[1]
COMPUTE_PATH = REPO_ROOT / "tests" / "golden" / "split" / "compute.py"
# Charts dont les dépendances amont (dépôts Helm distants ou registre OCI) sont téléchargées
HELM_DEPENDENCY_CHARTS = ("helm/trade-analysis-pipeline", "helm/trade-analysis-dashboard")


# Fonction de chargement du module de calcul
def load_compute() -> ModuleType:
    """Load ``tests/golden/split/compute.py`` by path (``tests`` is not a package).

    Returns:
        The loaded module.
    """
    spec = importlib.util.spec_from_file_location("split_golden_compute", COMPUTE_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


# Fonction de téléchargement des charts amont
def build_helm_dependencies(compute: ModuleType) -> int:
    """Download the upstream chart archives pinned by the ``Chart.lock`` files.

    Each archive is fetched with ``helm pull <name> --repo <url> --version
    <locked version>`` (``helm pull oci://<registry>/<name>`` for an OCI
    dependency, such as the library of the backend) into the ignored
    ``helm/<chart>/charts/`` folder. Unlike ``helm dependency build``, this needs
    no ``helm repo add`` and never touches ``Chart.lock``.

    Args:
        compute: The computation module (Helm command, chart locks).

    Returns:
        Process exit code (0 on success).
    """
    command = compute.helm_command()
    for chart in HELM_DEPENDENCY_CHARTS:
        lock = compute._read_yaml(f"{chart}/Chart.lock")
        destination = REPO_ROOT / chart / "charts"
        for dependency in lock.get("dependencies") or []:
            repository = str(dependency.get("repository", ""))
            if repository.startswith("file://"):
                continue
            archive = destination / f"{dependency['name']}-{dependency['version']}.tgz"
            if archive.exists():
                print(f"[present] {archive.relative_to(REPO_ROOT).as_posix()}")
                continue
            destination.mkdir(parents=True, exist_ok=True)
            # Registre OCI : la référence complète du chart remplace le couple nom + dépôt
            if repository.startswith("oci://"):
                source = [f"{repository.rstrip('/')}/{dependency['name']}"]
            else:
                source = [str(dependency["name"]), "--repo", repository]
            print(f"helm pull {' '.join(source)} --version {dependency['version']}")
            completed = subprocess.run(
                [*command, "pull", *source, "--version", str(dependency["version"]),
                 "--destination", f"{chart}/charts"],
                cwd=REPO_ROOT, check=False,
            )
            if completed.returncode != 0:
                return completed.returncode
    return 0


# Fonction de vérification des références
def check(compute: ModuleType, patterns: Sequence[str]) -> int:
    """Recompute and compare the selected references.

    Args:
        compute: The computation module.
        patterns: Reference name patterns (all when empty).

    Returns:
        0 when every reference is up to date, 1 otherwise (Helm missing included).
    """
    changes = compute.load_allowed_changes()
    status = 0
    for reference in compute.select(patterns):
        if reference.needs_helm:
            reason = compute.helm_status()
            if reason:
                print(f"[KO] {reference.name}: {reason}")
                status = 1
                continue
        comparison = compute.compare(reference, changes)
        print(f"[{'ok' if comparison.ok else 'KO'}] {reference.name}")
        if not comparison.ok:
            print(comparison.message())
            status = 1
    return status


# Fonction d'écriture des références
def write(compute: ModuleType, patterns: Sequence[str], force: bool) -> int:
    """Compute and store the selected references.

    An existing reference that differs from the computation is left untouched
    unless ``force`` is set: after their creation, differences go through
    ``allowed_changes.yml``.

    Args:
        compute: The computation module.
        patterns: Reference name patterns (all when empty).
        force: Overwrite references that differ.

    Returns:
        0 on success, 1 if a reference could not be written.
    """
    status = 0
    for reference in compute.select(patterns):
        if reference.needs_helm:
            reason = compute.helm_status()
            if reason:
                print(f"[skip] {reference.name}: {reason}")
                status = 1
                continue
        value = reference.compute()
        text = reference.render(value)
        if reference.path.exists():
            stored = reference.path.read_text(encoding="utf-8")
            if reference.parse(stored) == reference.parse(text):
                print(f"[unchanged] {reference.name}")
                continue
            if not force:
                print(
                    f"[refused] {reference.name} differs from its stored reference: record the "
                    f"admissible difference in allowed_changes.yml, or use --force deliberately."
                )
                status = 1
                continue
        compute.write_reference(reference, value)
        print(f"[written] {reference.name}")
    return status


# Fonction de lecture des arguments
def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list (``sys.argv`` when None).

    Returns:
        The parsed namespace.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="Compare chaque référence au calcul courant.")
    mode.add_argument("--write", action="store_true", help="Crée les références manquantes.")
    mode.add_argument("--helm-deps", action="store_true", help="Télécharge les charts amont (réseau).")
    parser.add_argument("--only", action="append", default=[], metavar="MOTIF", help="Motif de nom de référence.")
    parser.add_argument("--force", action="store_true", help="Avec --write : écrase une référence qui diffère.")
    return parser.parse_args(argv)


# Point d'entrée
def main(argv: Optional[List[str]] = None) -> int:
    """Entry point.

    Args:
        argv: Argument list (``sys.argv`` when None).

    Returns:
        Process exit code.
    """
    args = parse_args(argv)
    compute = load_compute()
    if args.helm_deps:
        return build_helm_dependencies(compute)
    if args.check:
        return check(compute, args.only)
    return write(compute, args.only, args.force)


if __name__ == "__main__":
    raise SystemExit(main())
