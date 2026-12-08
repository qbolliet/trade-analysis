"""Snapshot and comparison of the public API of Python packages.

Walks the given packages recursively (``--packages``; ``tradestat.storage`` by
default). For every module exposing ``__all__``, each re-exported symbol is
serialised to JSON: qualified name, kind (``class`` / ``function`` / ``constant``
/ ``property``), ``inspect.signature`` of callables, and the public methods of
classes with their signatures.

With ``--public-without-all``, a module without ``__all__`` is described too: the
public names (no leading underscore) **defined** in the module itself, not
imported into it.

The non-regression references of the repository split call it in a subprocess
(``api-<package>.json``); ``--compare`` prints the diff with an earlier snapshot
and exits with code 1 as soon as the public API moved.

Examples:
    Snapshot of a package::

        $ python tests/golden/split/api_snapshot.py api.json --packages trade_analysis

    Comparison with a reference snapshot (exit code 1 on divergence)::

        $ python tests/golden/split/api_snapshot.py after.json --compare before.json
"""

from __future__ import annotations

import argparse
import ast
import importlib
import inspect
import json
import pkgutil
import sys
from typing import Any, Dict, List, Tuple

# Packages dont l'API publique est suivie
TRACKED_PACKAGES: Tuple[str, ...] = (
    "tradestat.storage",
)

# Longueur maximale par défaut de la représentation d'une constante
MAX_REPR_LENGTH = 200

# Type alias pour la structure de snapshot : {module: {symbole: description}}
Snapshot = Dict[str, Dict[str, Any]]


def _safe_signature(obj: Any) -> str | None:
    """Return the ``inspect.signature`` string of an object, or None.

    Args:
        obj: Callable to introspect.

    Returns:
        The stringified signature, or None when it cannot be resolved.
    """
    try:
        return str(inspect.signature(obj))
    except (TypeError, ValueError):
        return None


def _describe_class_methods(cls: type) -> Dict[str, Dict[str, Any]]:
    """Describe the public methods and properties of a class.

    Args:
        cls: Class to introspect.

    Returns:
        Mapping ``{member_name: {"kind": ..., "signature": ...}}`` sorted by name,
        restricted to public members (no leading underscore) that are routines or
        properties.
    """
    members: Dict[str, Dict[str, Any]] = {}
    for name, member in inspect.getmembers(cls):
        if name.startswith("_"):
            continue
        if isinstance(member, property):
            members[name] = {"kind": "property", "signature": None}
        elif inspect.isfunction(member) or inspect.ismethod(member) or inspect.isbuiltin(member):
            members[name] = {"kind": "method", "signature": _safe_signature(member)}
        elif isinstance(member, (staticmethod, classmethod)):
            members[name] = {
                "kind": "method",
                "signature": _safe_signature(member.__func__),
            }
    return dict(sorted(members.items()))


def _describe_symbol(qualified_name: str, obj: Any, max_repr_length: int) -> Dict[str, Any]:
    """Describe a single public symbol exported by a module.

    Args:
        qualified_name: Fully qualified name (``module.symbol``).
        obj: The object bound to that symbol.
        max_repr_length: Maximum length of a constant ``repr`` (0: no limit).

    Returns:
        Description dict with keys ``qualified_name``, ``kind`` and, depending on
        the kind, ``signature`` (callables), ``methods`` (classes) or ``value``
        (constants).
    """
    description: Dict[str, Any] = {"qualified_name": qualified_name}

    if inspect.isclass(obj):
        description["kind"] = "class"
        description["signature"] = _safe_signature(obj)
        description["methods"] = _describe_class_methods(obj)
    elif inspect.isfunction(obj) or inspect.isbuiltin(obj) or inspect.ismethod(obj):
        description["kind"] = "function"
        description["signature"] = _safe_signature(obj)
    elif callable(obj) and not isinstance(obj, type):
        # Instances callables (ex. objets partiels, singletons configurés)
        description["kind"] = "function"
        description["signature"] = _safe_signature(obj)
    else:
        description["kind"] = "constant"
        description["value"] = _safe_repr(obj, max_repr_length)

    return description


def _safe_repr(obj: Any, max_len: int) -> str:
    """Return a truncated ``repr`` of an object, never raising.

    Args:
        obj: Object to represent.
        max_len: Maximum length of the returned string (0: no limit).

    Returns:
        A ``repr`` string, truncated with an ellipsis when longer than ``max_len``.
    """
    try:
        text = repr(obj)
    except Exception:  # noqa: BLE001 - un repr défaillant ne doit pas casser le snapshot
        text = f"<unrepresentable {type(obj).__name__}>"
    if max_len and len(text) > max_len:
        text = text[: max_len - 3] + "..."
    return text


def _iter_modules(package_name: str) -> List[str]:
    """Return the names of ``package_name`` and all its importable submodules.

    Args:
        package_name: Dotted path of the root package.

    Returns:
        Sorted list of module names.

    Raises:
        ImportError: If the root package itself cannot be imported.
    """
    root = importlib.import_module(package_name)
    names = {package_name}
    for module_info in pkgutil.walk_packages(root.__path__, prefix=f"{package_name}."):
        names.add(module_info.name)
    return sorted(names)


def _defined_public_names(module: Any) -> List[str]:
    """Return the public names defined by a module itself (not imported into it).

    A name is public when it has no leading underscore. Classes and functions
    count when their ``__module__`` is the module; other objects (constants)
    count when the module assigns them at top level, read from its source.

    Args:
        module: Imported module.

    Returns:
        Sorted public names.

    Examples:
        >>> import json
        >>> "dumps" in _defined_public_names(json), "codecs" in _defined_public_names(json)
        (True, False)
    """
    names = set()
    for name, obj in vars(module).items():
        if name.startswith("_") or inspect.ismodule(obj):
            continue
        if inspect.isclass(obj) or inspect.isfunction(obj):
            if getattr(obj, "__module__", None) == module.__name__:
                names.add(name)
    # Constantes : affectations de premier niveau du source du module
    try:
        tree = ast.parse(inspect.getsource(module))
    except (OSError, TypeError, SyntaxError):
        tree = None
    if tree is not None:
        for node in tree.body:
            targets = node.targets if isinstance(node, ast.Assign) else (
                [node.target] if isinstance(node, ast.AnnAssign) else []
            )
            for target in targets:
                if isinstance(target, ast.Name) and not target.id.startswith("_") and hasattr(module, target.id):
                    obj = getattr(module, target.id)
                    if not inspect.ismodule(obj):
                        names.add(target.id)
    return sorted(names)


def build_snapshot(
    packages: Tuple[str, ...] = TRACKED_PACKAGES,
    public_without_all: bool = False,
    max_repr_length: int = MAX_REPR_LENGTH,
) -> Snapshot:
    """Build the public-API snapshot for the given packages.

    Args:
        packages: Dotted paths of the root packages to introspect.
        public_without_all: Also describe the modules without ``__all__``, from
            the public names they define themselves.
        max_repr_length: Maximum length of a constant ``repr`` (0: no limit).

    Returns:
        Mapping ``{module_name: {symbol_name: description}}`` sorted by module and
        by symbol. By default only modules exposing a non-empty ``__all__`` are
        included.
    """
    snapshot: Snapshot = {}

    for package_name in packages:
        for module_name in _iter_modules(package_name):
            try:
                module = importlib.import_module(module_name)
            except Exception as exc:  # noqa: BLE001 - un module cassé est signalé, pas fatal
                print(f"[warn] import impossible : {module_name} ({exc})", file=sys.stderr)
                continue

            exported = getattr(module, "__all__", None)
            if not exported and public_without_all:
                exported = _defined_public_names(module)
            if not exported:
                continue

            module_entry: Dict[str, Any] = {}
            for symbol_name in sorted(exported):
                if not hasattr(module, symbol_name):
                    print(
                        f"[warn] {module_name}.__all__ référence un symbole absent : {symbol_name}",
                        file=sys.stderr,
                    )
                    continue
                obj = getattr(module, symbol_name)
                module_entry[symbol_name] = _describe_symbol(
                    f"{module_name}.{symbol_name}", obj, max_repr_length
                )

            if module_entry:
                snapshot[module_name] = module_entry

    return dict(sorted(snapshot.items()))


def _diff_symbol(module: str, name: str, before: Dict[str, Any], after: Dict[str, Any]) -> List[str]:
    """Return the human-readable diff lines for a single symbol.

    Args:
        module: Name of the module owning the symbol.
        name: Symbol name.
        before: Previous description.
        after: Current description.

    Returns:
        List of diff lines (empty when the symbol is unchanged).
    """
    lines: List[str] = []
    prefix = f"  {module}.{name}"

    if before.get("kind") != after.get("kind"):
        lines.append(f"{prefix}: type {before.get('kind')} -> {after.get('kind')}")

    if before.get("signature") != after.get("signature"):
        lines.append(
            f"{prefix}: signature {before.get('signature')} -> {after.get('signature')}"
        )

    if before.get("value") != after.get("value"):
        lines.append(f"{prefix}: valeur {before.get('value')} -> {after.get('value')}")

    before_methods = before.get("methods", {}) or {}
    after_methods = after.get("methods", {}) or {}
    for method_name in sorted(set(before_methods) - set(after_methods)):
        lines.append(f"{prefix}.{method_name}: méthode supprimée")
    for method_name in sorted(set(after_methods) - set(before_methods)):
        lines.append(f"{prefix}.{method_name}: méthode ajoutée")
    for method_name in sorted(set(before_methods) & set(after_methods)):
        b_method = before_methods[method_name]
        a_method = after_methods[method_name]
        if b_method != a_method:
            lines.append(
                f"{prefix}.{method_name}: {b_method.get('signature')} -> {a_method.get('signature')}"
            )

    return lines


def diff_snapshots(before: Snapshot, after: Snapshot) -> List[str]:
    """Compute the diff between two snapshots.

    Args:
        before: Reference snapshot.
        after: Current snapshot.

    Returns:
        List of diff lines. An empty list means the public API is unchanged.
    """
    lines: List[str] = []

    for module in sorted(set(before) - set(after)):
        lines.append(f"- module supprimé : {module}")
    for module in sorted(set(after) - set(before)):
        lines.append(f"+ module ajouté : {module}")

    for module in sorted(set(before) & set(after)):
        before_symbols = before[module]
        after_symbols = after[module]
        for name in sorted(set(before_symbols) - set(after_symbols)):
            lines.append(f"- symbole supprimé : {module}.{name}")
        for name in sorted(set(after_symbols) - set(before_symbols)):
            lines.append(f"+ symbole ajouté : {module}.{name}")
        for name in sorted(set(before_symbols) & set(after_symbols)):
            lines.extend(
                _diff_symbol(module, name, before_symbols[name], after_symbols[name])
            )

    return lines


def _parse_args(argv: List[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments.

    Args:
        argv: Optional argument list (defaults to ``sys.argv``).

    Returns:
        Parsed namespace with ``output``, ``packages``, ``public_without_all``,
        ``max_repr_length`` and ``compare`` attributes.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output", help="Chemin du fichier JSON de sortie du snapshot.")
    parser.add_argument(
        "--packages",
        nargs="+",
        metavar="PACKAGE",
        default=list(TRACKED_PACKAGES),
        help="Packages racines à décrire (défaut : %(default)s).",
    )
    parser.add_argument(
        "--public-without-all",
        action="store_true",
        help=(
            "Décrire aussi les modules sans __all__, à partir des noms publics qu'ils "
            "définissent eux-mêmes."
        ),
    )
    parser.add_argument(
        "--max-repr-length",
        type=int,
        default=MAX_REPR_LENGTH,
        help="Longueur maximale des représentations de constantes, 0 sans limite (défaut : %(default)s).",
    )
    parser.add_argument(
        "--compare",
        metavar="FICHIER",
        help=(
            "Snapshot antérieur à comparer au snapshot courant. Affiche le diff et "
            "sort en code 1 si l'API publique a changé."
        ),
    )
    return parser.parse_args(argv)


def main(argv: List[str] | None = None) -> int:
    """Entry point.

    Args:
        argv: Optional argument list (defaults to ``sys.argv``).

    Returns:
        Process exit code: 0 if the API is unchanged (or no comparison was
        requested), 1 if ``--compare`` detected a change.
    """
    args = _parse_args(argv)

    snapshot = build_snapshot(
        tuple(args.packages),
        public_without_all=args.public_without_all,
        max_repr_length=args.max_repr_length,
    )
    with open(args.output, "w", encoding="utf-8") as handle:
        json.dump(snapshot, handle, indent=2, ensure_ascii=False, sort_keys=True)
        handle.write("\n")
    print(f"Snapshot écrit : {args.output}")

    if not args.compare:
        return 0

    with open(args.compare, "r", encoding="utf-8") as handle:
        reference = json.load(handle)

    changes = diff_snapshots(reference, snapshot)
    if not changes:
        print(f"API publique inchangée par rapport à {args.compare}.")
        return 0

    print(f"\nChangements d'API par rapport à {args.compare} :")
    for line in changes:
        print(line)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
