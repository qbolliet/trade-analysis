"""Check the file manifest of the repository split and report import couplings.

The repository is split into three code repositories: ``tradestat`` (the
methodology package), ``armature`` (a generic production skeleton) and the
project ``trade-analysis``; some files are not migrated at all.
``refactoring/split-manifest.yml`` assigns every file of the repository to one
destination. This script checks that manifest and lists, from the imports of
the Python files, the couplings the split must still remove.

Checks:

* schema: valid destinations, a note for every file split between several
  destinations, parts covering the top-level names of a split Python file;
* exhaustiveness: every file of the repository (tracked, or new and not
  ignored) appears exactly once, and no entry names a file that no longer exists;
* imports (static analysis of every Python file): an ``armature`` file imports
  no file going to the project, to ``tradestat`` or not migrated; a
  ``tradestat`` file imports neither ``kedro*``, ``mlflow``, ``argo_kedro``,
  ``kedro_pipeline`` nor ``scripts``, nor any file going elsewhere than
  ``tradestat``. A project file importing a file that is not migrated is
  reported for information.

The violations are the road map of the split, not errors: each one is assigned
to the step that removes it (the earliest step, from the second one on, that
moves or splits the importing or the imported file) and written to
``refactoring/coupling-report.md``.

Examples:
    Write the coupling report::

        $ uv run python refactoring/check_manifest.py --write-report

    Check the manifest and that the report is up to date (exit code 1 otherwise)::

        $ uv run python refactoring/check_manifest.py --check
"""
# Importation des modules
# Modules de base
from __future__ import annotations

import argparse
import ast
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import yaml

# ──────────────────────────────────────────────────────────────────────
# Constantes
# ──────────────────────────────────────────────────────────────────────

# Racine du dépôt, manifeste et rapport
REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = REPO_ROOT / "refactoring" / "split-manifest.yml"
REPORT_PATH = REPO_ROOT / "refactoring" / "coupling-report.md"

# Destinations d'un fichier, et destinations d'une partie de fichier scindé
DESTINATIONS: Tuple[str, ...] = ("tradestat", "armature", "project", "split", "not-migrated")
PART_DESTINATIONS: Tuple[str, ...] = ("tradestat", "armature", "project", "not-migrated")

# Étapes du découpage, dans l'ordre (attribution d'une violation à la première étape utile)
PROMPT_ORDER: Tuple[str, ...] = (
    "R-01", "R-02", "R-03", "R-04", "R-05", "R-06", "R-07", "R-08", "R-09", "R-10", "R-11",
    "P-01", "R-12", "K-17b", "P-02", "K-18",
)
# Première étape qui retire des couplages, et étapes ayant chacune leur section du rapport
FIRST_DECOUPLING_PROMPT = "R-02"
REPORT_GROUPS: Tuple[str, ...] = ("R-02", "R-03", "R-04", "R-05")
OTHER_GROUP = "Autres"

# Racines de résolution des modules : le dépôt, et le dossier des tests (pytest y ajoute
# `tests/` au chemin d'import, d'où `import conftest` ou `import sqlite_catalog`)
MODULE_ROOTS: Tuple[str, ...] = ("", "tests")

# Paquets externes interdits à la méthodologie (orchestration et suivi d'exécution)
TRADESTAT_FORBIDDEN_PREFIX = "kedro"
TRADESTAT_FORBIDDEN_PACKAGES: Tuple[str, ...] = ("mlflow", "argo_kedro", "scripts")


# ──────────────────────────────────────────────────────────────────────
# Manifeste
# ──────────────────────────────────────────────────────────────────────

# Partie d'un fichier scindé
@dataclass(frozen=True)
class Part:
    """One part of a file split between several destinations.

    Attributes:
        destinations: Destination(s) of the part (several when copied).
        target: Target path in the destination repository.
        symbols: Top-level names of a Python file that go to this part.
        rest: Whether the part receives every name not listed elsewhere.
        content: For a non-Python file, what goes to this part.
        prompt: Step that moves the part (the entry's step when None).
    """

    destinations: Tuple[str, ...]
    target: Optional[str]
    symbols: Tuple[str, ...] = ()
    rest: bool = False
    content: Optional[str] = None
    prompt: Optional[str] = None


# Entrée du manifeste
@dataclass(frozen=True)
class Entry:
    """The fate of one file of the repository.

    Attributes:
        path: Path in the current repository (POSIX).
        destination: One of :data:`DESTINATIONS`.
        target: Target path (None for a file that is not migrated or split).
        note: Explanation (mandatory for a split file).
        prompt: First step that moves or splits the file (None: stays in place).
        parts: Parts of a split file.
    """

    path: str
    destination: str
    target: Optional[str]
    note: Optional[str] = None
    prompt: Optional[str] = None
    parts: Tuple[Part, ...] = ()

    def part_prompt(self, part: Optional[Part]) -> Optional[str]:
        """Step of a part, or of the entry when the part has none."""
        return (part.prompt if part is not None and part.prompt else None) or self.prompt

    def part_destinations(self, part: Optional[Part]) -> Tuple[str, ...]:
        """Destinations of a part, or of the entry when it is not split."""
        return part.destinations if part is not None else (self.destination,)


# Fonction de lecture des destinations d'une partie
def _destinations(value: object) -> Tuple[str, ...]:
    """Normalise a part destination (string or list) into a tuple."""
    if isinstance(value, str):
        return (value,)
    if isinstance(value, list):
        return tuple(str(item) for item in value)
    return ()


# Fonction de lecture du manifeste
def load_manifest(path: Path = MANIFEST_PATH) -> List[Entry]:
    """Read the manifest.

    Args:
        path: Manifest file.

    Returns:
        The entries, in file order.

    Raises:
        ValueError: If the document has no ``files`` list or an entry no ``path``.
    """
    document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    raw = document.get("files")
    if not isinstance(raw, list):
        raise ValueError(f"{path}: a 'files' list is expected")
    return parse_entries(raw)


# Fonction de conversion des entrées brutes
def parse_entries(raw: Iterable[Mapping[str, object]]) -> List[Entry]:
    """Convert raw manifest entries into :class:`Entry` objects.

    Args:
        raw: Mappings read from the manifest.

    Returns:
        The entries.

    Raises:
        ValueError: If an entry has no ``path``.

    Examples:
        >>> parse_entries([{"path": "a.py", "destination": "project", "target": "b.py"}])[0].target
        'b.py'
    """
    entries = []
    for item in raw:
        if not item.get("path"):
            raise ValueError(f"manifest entry without path: {item}")
        parts = tuple(
            Part(
                destinations=_destinations(part.get("destination")),
                target=part.get("target"),
                symbols=tuple(part.get("symbols") or ()),
                rest=bool(part.get("rest", False)),
                content=part.get("content"),
                prompt=part.get("prompt"),
            )
            for part in item.get("parts") or ()
        )
        entries.append(Entry(
            path=str(item["path"]),
            destination=str(item.get("destination")),
            target=item.get("target"),
            note=item.get("note"),
            prompt=item.get("prompt"),
            parts=parts,
        ))
    return entries


# ──────────────────────────────────────────────────────────────────────
# Univers des fichiers et analyse syntaxique
# ──────────────────────────────────────────────────────────────────────

# Fonction de l'univers des fichiers du dépôt
def repository_files(root: Path = REPO_ROOT) -> List[str]:
    """List the files of the repository: tracked, plus new files that are not ignored.

    Files deleted from the working tree are left out.

    Args:
        root: Repository root.

    Returns:
        Sorted POSIX paths relative to the root.

    Raises:
        RuntimeError: If git is not available.
    """
    try:
        output = subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=root, capture_output=True, check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError) as exc:
        raise RuntimeError(f"git ls-files failed: {exc}") from exc
    paths = {path for path in output.decode("utf-8").split("\0") if path}
    return sorted(path for path in paths if (root / path).is_file())


# Fonction d'analyse syntaxique d'un fichier Python
def parse_python(root: Path, path: str) -> Optional[ast.Module]:
    """Parse a Python file of the repository, None if it is not valid Python."""
    try:
        return ast.parse((root / path).read_text(encoding="utf-8"))
    except (SyntaxError, UnicodeDecodeError):
        return None


# Fonction des noms de premier niveau d'un module
def top_level_names(tree: ast.Module) -> Tuple[Set[str], Set[str]]:
    """Return the names a module defines and the names it imports, at top level.

    Args:
        tree: Parsed module.

    Returns:
        ``(defined, imported)``: functions, classes and assigned names; names
        bound by imports.

    Examples:
        >>> [sorted(names) for names in top_level_names(ast.parse("import os\\nX = 1\\ndef f(): pass"))]
        [['X', 'f'], ['os']]
    """
    defined: Set[str] = set()
    imported: Set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defined.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                defined.update(name.id for name in ast.walk(target) if isinstance(name, ast.Name))
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)) and isinstance(node.target, ast.Name):
            defined.add(node.target.id)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                if alias.name != "*":
                    imported.add(alias.asname or alias.name.split(".")[0])
    return defined, imported


# Fonction du nom défini par une instruction de premier niveau
def _statement_names(node: ast.stmt) -> List[str]:
    """Names a top-level statement defines (empty for imports and expressions)."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [node.name]
    if isinstance(node, ast.Assign):
        return [name.id for target in node.targets for name in ast.walk(target) if isinstance(name, ast.Name)]
    if isinstance(node, (ast.AnnAssign, ast.AugAssign)) and isinstance(node.target, ast.Name):
        return [node.target.id]
    return []


# ──────────────────────────────────────────────────────────────────────
# Validation du manifeste
# ──────────────────────────────────────────────────────────────────────

# Fonction de validation du manifeste
def validate(entries: Sequence[Entry], files: Sequence[str], root: Path = REPO_ROOT) -> List[str]:
    """Check the manifest against the files of the repository.

    Args:
        entries: Manifest entries.
        files: Files of the repository (see :func:`repository_files`).
        root: Repository root (to read the split Python files).

    Returns:
        Error messages (empty when the manifest is valid).
    """
    errors: List[str] = []
    counts = Counter(entry.path for entry in entries)
    errors += [f"duplicate entry: {path} ({count} times)" for path, count in sorted(counts.items()) if count > 1]
    known = set(files)
    listed = set(counts)
    errors += [f"file missing from the manifest: {path}" for path in sorted(known - listed)]
    errors += [f"obsolete entry (no such file): {path}" for path in sorted(listed - known)]
    for entry in entries:
        errors += _validate_entry(entry, root)
    return errors


# Fonction de validation d'une entrée
def _validate_entry(entry: Entry, root: Path) -> List[str]:
    """Check one entry: destination, target, note and parts."""
    errors: List[str] = []
    where = entry.path
    if entry.destination not in DESTINATIONS:
        return [f"{where}: invalid destination {entry.destination!r}"]
    for prompt in [entry.prompt, *(part.prompt for part in entry.parts)]:
        if prompt is not None and prompt not in PROMPT_ORDER:
            errors.append(f"{where}: unknown step {prompt!r}")
    if entry.destination != "split":
        if entry.parts:
            errors.append(f"{where}: parts are only allowed for a split file")
        if entry.destination != "not-migrated" and not entry.target:
            errors.append(f"{where}: target missing")
        return errors
    if not (entry.note or "").strip():
        errors.append(f"{where}: a split file needs a note (what goes where)")
    if len(entry.parts) < 1:
        return errors + [f"{where}: a split file needs parts"]
    for part in entry.parts:
        if not part.destinations or any(dest not in PART_DESTINATIONS for dest in part.destinations):
            errors.append(f"{where}: invalid part destination {part.destinations!r}")
        if "not-migrated" not in part.destinations and not part.target:
            errors.append(f"{where}: part target missing ({part.destinations})")
    if not entry.path.endswith(".py"):
        errors += [
            f"{where}: a part of a non-Python file needs a 'content' description"
            for part in entry.parts if not (part.content or "").strip()
        ]
        return errors
    return errors + _validate_python_parts(entry, root)


# Fonction de validation des parties d'un fichier Python scindé
def _validate_python_parts(entry: Entry, root: Path) -> List[str]:
    """Check that the parts of a split Python file cover its top-level names once."""
    where = entry.path
    errors: List[str] = []
    rests = [part for part in entry.parts if part.rest]
    if len(rests) > 1:
        errors.append(f"{where}: at most one part may take the rest")
    for part in entry.parts:
        if not part.symbols and not part.rest:
            errors.append(f"{where}: part {part.destinations} lists no symbols and is not the rest")
    tree = parse_python(root, entry.path)
    if tree is None:
        return errors
    defined, imported = top_level_names(tree)
    listed = Counter(symbol for part in entry.parts for symbol in part.symbols)
    errors += [f"{where}: symbol in several parts: {name}" for name, count in sorted(listed.items()) if count > 1]
    errors += [f"{where}: unknown symbol: {name}" for name in sorted(set(listed) - defined - imported)]
    if not rests:
        errors += [f"{where}: symbol in no part: {name}" for name in sorted(defined - set(listed))]
    return errors


# ──────────────────────────────────────────────────────────────────────
# Analyse des imports
# ──────────────────────────────────────────────────────────────────────

# Import relevé dans un fichier
@dataclass(frozen=True)
class ImportRecord:
    """One import found in a Python file.

    Attributes:
        importer: Importing file.
        line: Line number.
        module: Absolute module name.
        symbol: Imported name (``from module import symbol``), None for a module.
        bound: Names the import binds in the importing file.
        enclosing: Top-level function or class containing the import (None at
            module level).
    """

    importer: str
    line: int
    module: str
    symbol: Optional[str]
    bound: Tuple[str, ...]
    enclosing: Optional[str]

    @property
    def text(self) -> str:
        """Readable form of the import."""
        return f"{self.module}:{self.symbol}" if self.symbol else self.module


# Fonction du paquet d'un fichier (imports relatifs)
def _package_of(path: str) -> List[str]:
    """Return the package parts of a file, relative to its module root.

    The test folder is not a package: pytest puts it on the import path, so a
    test sub-package (``tests/aggregation``) is imported as ``aggregation``.

    Examples:
        >>> _package_of("tests/aggregation/test_x.py"), _package_of("a/b/c.py")
        (['aggregation'], ['a', 'b'])
    """
    parts = Path(path).with_suffix("").parts
    if parts and parts[0] == "tests":
        parts = parts[1:]
    return list(parts[:-1])


# Fonction de relevé des imports d'un fichier
def collect_imports(path: str, tree: ast.Module) -> List[ImportRecord]:
    """List the imports of a module, wherever they are.

    Covered: ``import a.b``, ``from a import b`` (relative ones resolved),
    imports inside functions, and ``importlib.import_module("<literal>")``.

    Args:
        path: File path (POSIX, relative to the repository root).
        tree: Parsed module.

    Returns:
        The import records.

    Examples:
        >>> source = "from .b import c\\ndef f():\\n    import x.y as z"
        >>> [(r.module, r.symbol, r.enclosing) for r in collect_imports("p/a.py", ast.parse(source))]
        [('p.b', 'c', None), ('x.y', None, 'f')]
    """
    records: List[ImportRecord] = []
    package = _package_of(path)
    for top in tree.body:
        enclosing = (
            top.name if isinstance(top, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else None
        )
        for node in ast.walk(top):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    bound = alias.asname or alias.name.split(".")[0]
                    records.append(ImportRecord(path, node.lineno, alias.name, None, (bound,), enclosing))
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    base = package[: len(package) - (node.level - 1)] if node.level > 1 else package
                    module = ".".join([*base, *([node.module] if node.module else [])])
                else:
                    module = node.module or ""
                for alias in node.names:
                    symbol = None if alias.name == "*" else alias.name
                    bound = () if symbol is None else (alias.asname or alias.name,)
                    records.append(ImportRecord(path, node.lineno, module, symbol, bound, enclosing))
            elif (
                isinstance(node, ast.Call) and node.args and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str) and _is_import_module(node.func)
            ):
                records.append(ImportRecord(path, node.lineno, node.args[0].value, None, (), enclosing))
    return records


# Fonction de détection d'un appel à importlib.import_module
def _is_import_module(func: ast.expr) -> bool:
    """Tell whether a call targets ``importlib.import_module`` (or a bare ``import_module``)."""
    if isinstance(func, ast.Attribute):
        return func.attr == "import_module"
    return isinstance(func, ast.Name) and func.id == "import_module"


# Fonction de résolution d'un module en fichier du dépôt
def resolve_module(module: str, files: Set[str]) -> Optional[str]:
    """Find the repository file that implements a module, if any.

    Args:
        module: Absolute module name.
        files: Files of the repository.

    Returns:
        The file path, or None for an external module.

    Examples:
        >>> resolve_module("conftest", {"tests/conftest.py"})
        'tests/conftest.py'
        >>> resolve_module("a.b", {"a/b/__init__.py"})
        'a/b/__init__.py'
    """
    if not module:
        return None
    relative = module.replace(".", "/")
    for root in MODULE_ROOTS:
        prefix = f"{root}/" if root else ""
        for candidate in (f"{prefix}{relative}.py", f"{prefix}{relative}/__init__.py"):
            if candidate in files:
                return candidate
    return None


# Cible résolue d'un import
@dataclass(frozen=True)
class Resolved:
    """What an import designates.

    Attributes:
        record: The import.
        path: Repository file imported (None for an external package).
        symbol: Name imported from that file, if any.
    """

    record: ImportRecord
    path: Optional[str]
    symbol: Optional[str]


# Fonction de résolution des imports
def resolve(record: ImportRecord, files: Set[str]) -> Resolved:
    """Resolve an import into a repository file (and symbol) or an external package.

    ``from a import b`` designates the module ``a.b`` when it exists, else the
    name ``b`` of the module ``a``.

    Args:
        record: The import.
        files: Files of the repository.

    Returns:
        The resolved target.
    """
    if record.symbol is not None:
        submodule = resolve_module(f"{record.module}.{record.symbol}", files)
        if submodule:
            return Resolved(record, submodule, None)
    return Resolved(record, resolve_module(record.module, files), record.symbol)


# ──────────────────────────────────────────────────────────────────────
# Règles de dépendance
# ──────────────────────────────────────────────────────────────────────

# Violation d'une règle de dépendance
@dataclass(frozen=True)
class Violation:
    """An import that breaks a dependency rule of the split.

    Attributes:
        importer: Importing file.
        line: Line of the import.
        imported: Readable import.
        target: Imported file, or external package.
        importer_destination: Destination of the importing code.
        target_destination: Destination of the imported code (``external``).
        rule: Readable rule.
        prompt: Step that removes the coupling (``Autres`` when none of the
            decoupling steps does).
        informational: Whether the coupling is only reported for information.
    """

    importer: str
    line: int
    imported: str
    target: str
    importer_destination: str
    target_destination: str
    rule: str
    prompt: str
    informational: bool = False


# Fonction de l'étape d'attribution d'une violation
def assign_prompt(*prompts: Optional[str]) -> str:
    """Return the earliest decoupling step among the given ones.

    Args:
        *prompts: Steps of the importing and imported code (None: stays in place).

    Returns:
        The earliest step from :data:`FIRST_DECOUPLING_PROMPT` on, or
        :data:`OTHER_GROUP`.

    Examples:
        >>> assign_prompt("R-04", "R-02")
        'R-02'
        >>> assign_prompt(None, "R-01")
        'Autres'
    """
    first = PROMPT_ORDER.index(FIRST_DECOUPLING_PROMPT)
    ranks = [PROMPT_ORDER.index(prompt) for prompt in prompts if prompt in PROMPT_ORDER]
    ranks = [rank for rank in ranks if rank >= first]
    return PROMPT_ORDER[min(ranks)] if ranks else OTHER_GROUP


# Fonction de la partie d'un fichier scindé désignée par un symbole
def part_of_symbol(entry: Entry, symbol: Optional[str]) -> List[Optional[Part]]:
    """Return the parts of an entry concerned by an imported name.

    Args:
        entry: Imported entry.
        symbol: Imported name (None: the whole module).

    Returns:
        ``[None]`` for a file that is not split; the part listing the symbol,
        else the rest part, else every part.
    """
    if entry.destination != "split":
        return [None]
    if symbol is not None:
        for part in entry.parts:
            if symbol in part.symbols:
                return [part]
        rest = [part for part in entry.parts if part.rest]
        if rest:
            return rest
    return list(entry.parts)


# Fonction des parties d'un importateur scindé concernées par un import
def importer_parts(entry: Entry, tree: ast.Module, record: ImportRecord) -> List[Optional[Part]]:
    """Return the parts of a split importing file that use an import.

    An import inside a top-level function or class belongs to the part of that
    definition. A module-level import belongs to the parts whose top-level
    definitions use one of the names it binds; a name used by no definition
    belongs to the part that lists it (re-export), else to the rest part.

    Args:
        entry: Importing entry.
        tree: Its parsed module.
        record: The import.

    Returns:
        The parts concerned (``[None]`` when the file is not split, empty when
        the import is unused).
    """
    if entry.destination != "split":
        return [None]

    def _owner(name: str) -> List[Part]:
        owners = [part for part in entry.parts if name in part.symbols]
        return owners or [part for part in entry.parts if part.rest]

    if record.enclosing is not None:
        return list(_owner(record.enclosing))
    parts: List[Part] = []
    bound = set(record.bound)
    for node in tree.body:
        names = _statement_names(node)
        if not names or isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        used = {item.id for item in ast.walk(node) if isinstance(item, ast.Name)}
        used |= {item.value.id for item in ast.walk(node)
                 if isinstance(item, ast.Attribute) and isinstance(item.value, ast.Name)}
        if used & bound:
            for name in names:
                parts += [part for part in _owner(name) if part not in parts]
    if not parts:
        for name in bound:
            parts += [part for part in entry.parts if name in part.symbols and part not in parts]
    return parts


# Fonction de détection d'un paquet externe interdit à la méthodologie
def forbidden_for_tradestat(module: str) -> bool:
    """Tell whether the methodology may not import a module.

    Examples:
        >>> [forbidden_for_tradestat(m) for m in ("kedro.io", "kedro_pipeline.x", "mlflow", "pandas")]
        [True, True, True, False]
    """
    top = module.split(".")[0]
    return top.startswith(TRADESTAT_FORBIDDEN_PREFIX) or top in TRADESTAT_FORBIDDEN_PACKAGES


# Fonction de calcul des violations
def find_violations(entries: Sequence[Entry], root: Path = REPO_ROOT) -> Tuple[List[Violation], List[str]]:
    """Analyse the imports of every Python file of the manifest.

    Args:
        entries: Manifest entries.
        root: Repository root.

    Returns:
        ``(violations, warnings)``: broken or informational couplings, sorted;
        and analysis warnings (unparsable file).
    """
    by_path = {entry.path: entry for entry in entries}
    files = set(by_path)
    violations: Set[Violation] = set()
    warnings: List[str] = []
    for entry in entries:
        if not entry.path.endswith(".py") or not (root / entry.path).is_file():
            continue
        tree = parse_python(root, entry.path)
        if tree is None:
            warnings.append(f"{entry.path}: not parsable, imports not analysed")
            continue
        for record in collect_imports(entry.path, tree):
            resolved = resolve(record, files)
            for importer_part in importer_parts(entry, tree, record):
                for destination in entry.part_destinations(importer_part):
                    violations.update(_check(entry, importer_part, destination, resolved, by_path))
    return sorted(violations, key=lambda v: (v.prompt, v.importer, v.line, v.imported, v.importer_destination)), warnings


# Fonction de contrôle d'un import pour une destination de l'importateur
def _check(
    entry: Entry, importer_part: Optional[Part], destination: str, resolved: Resolved, by_path: Mapping[str, Entry]
) -> List[Violation]:
    """Apply the dependency rules to one import seen from one destination."""
    record = resolved.record
    importer_prompt = entry.part_prompt(importer_part)
    found: List[Violation] = []
    if resolved.path is None:
        # Paquet externe : seule la méthodologie a des interdits
        if destination == "tradestat" and forbidden_for_tradestat(record.module):
            found.append(Violation(
                entry.path, record.line, record.text, record.module.split(".")[0], destination, "external",
                f"tradestat must not import {record.module.split('.')[0]}", assign_prompt(importer_prompt),
            ))
        return found
    target_entry = by_path[resolved.path]
    for target_part in part_of_symbol(target_entry, resolved.symbol):
        target_destinations = target_entry.part_destinations(target_part)
        # Code copié dans plusieurs dépôts : la copie du dépôt de l'importateur fait foi
        if destination in target_destinations:
            continue
        target_prompt = target_entry.part_prompt(target_part)
        prompt = assign_prompt(importer_prompt, target_prompt)
        for target_destination in target_destinations:
            rule = _rule(destination, target_destination, record.module)
            if rule is None:
                continue
            found.append(Violation(
                entry.path, record.line, record.text, resolved.path, destination, target_destination,
                rule[0], prompt, informational=rule[1],
            ))
    return found


# Fonction de la règle enfreinte par un couple de destinations
def _rule(importer: str, target: str, module: str) -> Optional[Tuple[str, bool]]:
    """Return ``(rule, informational)`` broken by an import, or None.

    Examples:
        >>> _rule("armature", "project", "x")
        ('armature must not import project code', False)
        >>> _rule("project", "armature", "x") is None
        True
    """
    if importer == "armature" and target in ("project", "tradestat", "not-migrated"):
        return f"armature must not import {target} code", False
    if importer == "tradestat" and target != "tradestat":
        if forbidden_for_tradestat(module):
            return f"tradestat must not import {module.split('.')[0]}", False
        return f"tradestat must not import {target} code", False
    if importer == "project" and target == "not-migrated":
        return "project imports code that is not migrated", True
    return None


# ──────────────────────────────────────────────────────────────────────
# Rapport
# ──────────────────────────────────────────────────────────────────────

# Libellés des sections du rapport
_GROUP_TITLES: Dict[str, str] = {
    "R-02": "R-02 — frontière de la méthodologie (suivi d'exécution, verrou méthodologique)",
    "R-03": "R-03 — socle 1/3 (DuckLake, fraîcheur, curseurs, service, maintenance, résultat d'étape)",
    "R-04": "R-04 — socle 2/3 (intégration Kedro, MLflow, Argo, commandes d'administration)",
    "R-05": "R-05 — socle 3/3 (étapes génériques de téléchargement et de publication)",
    OTHER_GROUP: "Autres (création des dépôts, nettoyage final)",
}


# Fonction de rendu d'une table de violations
def _table(violations: Sequence[Violation]) -> List[str]:
    """Render violations as a Markdown table."""
    lines = [
        "| Fichier:ligne | Import | Cible | Règle |",
        "|---|---|---|---|",
    ]
    for violation in violations:
        importer = f"`{violation.importer}:{violation.line}` ({violation.importer_destination})"
        target = f"`{violation.target}` ({violation.target_destination})"
        lines.append(f"| {importer} | `{violation.imported}` | {target} | {violation.rule} |")
    return lines


# Fonction de rendu du rapport de couplage
def render_report(violations: Sequence[Violation], warnings: Sequence[str] = ()) -> str:
    """Render the coupling report, grouped by the step that removes each coupling.

    The text is deterministic (no date) so that the check can compare it.

    Args:
        violations: Violations (informational ones included).
        warnings: Analysis warnings.

    Returns:
        Markdown text.
    """
    blocking = [violation for violation in violations if not violation.informational]
    informational = [violation for violation in violations if violation.informational]
    lines = [
        "# Rapport de couplage du découpage",
        "",
        "Produit par `uv run python refactoring/check_manifest.py --write-report` à partir de",
        "`refactoring/split-manifest.yml` et de l'analyse statique des imports. Ne pas éditer.",
        "",
        "Règles : un fichier destiné au socle `armature` n'importe aucun fichier destiné au",
        "projet, à `tradestat` ou non migré ; un fichier destiné à `tradestat` n'importe ni",
        "`kedro*`, ni `mlflow`, ni `argo_kedro`, ni `kedro_pipeline`, ni `scripts`, ni aucun fichier",
        "destiné ailleurs qu'à `tradestat`. Chaque couplage est attribué à la première étape, à",
        "partir de R-02, qui déplace ou scinde le fichier importateur ou le fichier importé.",
        "",
        f"Total : {len(blocking)} couplage(s) à supprimer, {len(informational)} couplage(s) informatif(s).",
        "",
    ]
    by_group: Dict[str, List[Violation]] = defaultdict(list)
    for violation in blocking:
        by_group[violation.prompt if violation.prompt in REPORT_GROUPS else OTHER_GROUP].append(violation)
    for group in (*REPORT_GROUPS, OTHER_GROUP):
        items = by_group.get(group, [])
        lines += [f"## {_GROUP_TITLES[group]}", "", f"{len(items)} couplage(s).", ""]
        if items:
            lines += _table(items) + [""]
    lines += [
        "## Informatif — projet → code non migré",
        "",
        "Fichiers du projet qui importent du code laissé dans l'état d'avant le découpage",
        "(monde fictif, scripts) : à réécrire ou retirer à la création du dépôt du projet.",
        "",
        f"{len(informational)} couplage(s).",
        "",
    ]
    if informational:
        lines += _table(informational) + [""]
    if warnings:
        lines += ["## Avertissements d'analyse", ""] + [f"- {warning}" for warning in warnings] + [""]
    return "\n".join(lines)


# ──────────────────────────────────────────────────────────────────────
# Interface en ligne de commande
# ──────────────────────────────────────────────────────────────────────

# Résultat complet d'un contrôle
@dataclass
class Outcome:
    """Result of a full check of the manifest.

    Attributes:
        errors: Manifest errors.
        violations: Coupling violations.
        warnings: Analysis warnings.
        report: Rendered coupling report.
    """

    errors: List[str] = field(default_factory=list)
    violations: List[Violation] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    report: str = ""


# Fonction de contrôle complet
def run_checks(root: Path = REPO_ROOT, manifest: Optional[Path] = None, files: Optional[Sequence[str]] = None) -> Outcome:
    """Validate the manifest and analyse the imports.

    Args:
        root: Repository root.
        manifest: Manifest path (``refactoring/split-manifest.yml`` under the root
            when None).
        files: Files of the repository (git listing when None).

    Returns:
        The outcome.
    """
    entries = load_manifest(manifest or root / "refactoring" / "split-manifest.yml")
    files = repository_files(root) if files is None else list(files)
    outcome = Outcome(errors=validate(entries, files, root))
    outcome.violations, outcome.warnings = find_violations(entries, root)
    outcome.report = render_report(outcome.violations, outcome.warnings)
    return outcome


# Point d'entrée
def main(argv: Optional[List[str]] = None) -> int:
    """Entry point.

    Args:
        argv: Arguments (``sys.argv`` when None).

    Returns:
        Exit code: 1 if the manifest is invalid or, with ``--check``, if the
        report is not up to date.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--write-report", action="store_true", help="Écrit refactoring/coupling-report.md.")
    parser.add_argument("--check", action="store_true", help="Vérifie que le rapport est à jour.")
    args = parser.parse_args(argv)
    outcome = run_checks()
    for error in outcome.errors:
        print(f"[manifest] {error}")
    blocking = sum(not violation.informational for violation in outcome.violations)
    print(f"{len(outcome.errors)} manifest error(s), {blocking} coupling(s) to remove, "
          f"{len(outcome.violations) - blocking} informational.")
    status = 1 if outcome.errors else 0
    if args.write_report:
        REPORT_PATH.write_text(outcome.report, encoding="utf-8", newline="\n")
        print(f"written: {REPORT_PATH.relative_to(REPO_ROOT).as_posix()}")
    if args.check:
        current = REPORT_PATH.read_text(encoding="utf-8") if REPORT_PATH.exists() else ""
        if current != outcome.report:
            print("coupling-report.md is not up to date: run with --write-report.")
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main())
