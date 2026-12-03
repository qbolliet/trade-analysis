"""Tests of the file manifest of the repository split and of its import analysis.

Unit tests run on a small temporary repository; the last tests check the real
manifest (exhaustive and valid) and that the coupling report is up to date.
"""
# Importation des modules
# Modules de base
from __future__ import annotations

import importlib.util
import shutil
import sys
from pathlib import Path
from types import ModuleType
from typing import Dict, List

import pytest

# Marqueur commun : tests du découpage, exécutés par défaut
pytestmark = pytest.mark.split

REPO_ROOT = Path(__file__).resolve().parents[1]


# Fonction de chargement du script de contrôle (le dossier refactoring n'est pas un paquet)
def _load_checker() -> ModuleType:
    """Load ``refactoring/check_manifest.py`` once per process."""
    name = "split_check_manifest"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / "refactoring" / "check_manifest.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


cm = _load_checker()


# Fonction de création d'un mini-dépôt
def _repo(tmp_path: Path, sources: Dict[str, str]) -> List[str]:
    """Write files under ``tmp_path`` and return their sorted relative paths."""
    for relative, text in sources.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return sorted(sources)


# Fonction de construction d'entrées
def _entries(*items: dict) -> list:
    """Build manifest entries with a default target."""
    return cm.parse_entries([{"target": item["path"], **item} for item in items])


# ──────────────────────────────────────────────────────────────────────
# Exhaustivité et schéma
# ──────────────────────────────────────────────────────────────────────

def test_missing_duplicate_and_obsolete_entries(tmp_path: Path) -> None:
    """A file absent from the manifest, a duplicate and a stale entry are reported."""
    files = _repo(tmp_path, {"a.py": "", "b.py": ""})
    entries = _entries(
        {"path": "a.py", "destination": "project"},
        {"path": "a.py", "destination": "project"},
        {"path": "gone.py", "destination": "project"},
    )
    errors = cm.validate(entries, files, tmp_path)
    assert "duplicate entry: a.py (2 times)" in errors
    assert "file missing from the manifest: b.py" in errors
    assert "obsolete entry (no such file): gone.py" in errors


def test_invalid_destination_and_missing_target(tmp_path: Path) -> None:
    """Unknown destinations and missing targets are reported; not migrated needs no target."""
    files = _repo(tmp_path, {"a.py": "", "b.py": "", "c.py": ""})
    entries = cm.parse_entries([
        {"path": "a.py", "destination": "elsewhere", "target": "a.py"},
        {"path": "b.py", "destination": "armature", "target": None},
        {"path": "c.py", "destination": "not-migrated", "target": None},
    ])
    errors = cm.validate(entries, files, tmp_path)
    assert errors == ["a.py: invalid destination 'elsewhere'", "b.py: target missing"]


def test_split_requires_note_and_covering_parts(tmp_path: Path) -> None:
    """A split Python file needs a note and parts covering its top-level names exactly once."""
    files = _repo(tmp_path, {"m.py": "X = 1\ndef f():\n    pass\ndef g():\n    pass\n"})
    entries = cm.parse_entries([{
        "path": "m.py", "destination": "split", "target": None,
        "parts": [
            {"destination": "armature", "target": "a/m.py", "symbols": ["f", "X"]},
            {"destination": "project", "target": "p/m.py", "symbols": ["f", "unknown"]},
        ],
    }])
    errors = cm.validate(entries, files, tmp_path)
    assert "m.py: a split file needs a note (what goes where)" in errors
    assert "m.py: symbol in several parts: f" in errors
    assert "m.py: unknown symbol: unknown" in errors
    assert "m.py: symbol in no part: g" in errors


def test_split_with_rest_part_is_valid(tmp_path: Path) -> None:
    """A rest part takes every name not listed elsewhere."""
    files = _repo(tmp_path, {"m.py": "def f():\n    pass\ndef g():\n    pass\n", "README": ""})
    entries = cm.parse_entries([
        {"path": "m.py", "destination": "split", "target": None, "note": "f au projet",
         "parts": [{"destination": "project", "target": "p.py", "symbols": ["f"]},
                   {"destination": "armature", "target": "a.py", "rest": True}]},
        {"path": "README", "destination": "split", "target": None, "note": "copié",
         "parts": [{"destination": ["armature", "project"], "target": "README", "content": "copie"}]},
    ])
    assert cm.validate(entries, files, tmp_path) == []


# ──────────────────────────────────────────────────────────────────────
# Analyse des imports
# ──────────────────────────────────────────────────────────────────────

def test_imports_relative_inside_functions_and_importlib(tmp_path: Path) -> None:
    """Relative imports, imports in functions and literal ``import_module`` calls are found and resolved."""
    sources = {
        "pkg/__init__.py": "",
        "pkg/a.py": (
            "import importlib\n"
            "from .b import helper\n"
            "def run():\n"
            "    from pkg import c\n"
            "    return importlib.import_module('pkg.d')\n"
        ),
        "pkg/b.py": "def helper():\n    pass\n",
        "pkg/c.py": "",
        "pkg/d.py": "",
    }
    files = set(_repo(tmp_path, sources))
    tree = cm.parse_python(tmp_path, "pkg/a.py")
    resolved = [cm.resolve(record, files) for record in cm.collect_imports("pkg/a.py", tree)]
    found = {(item.path, item.symbol, item.record.enclosing) for item in resolved if item.path}
    assert found == {("pkg/b.py", "helper", None), ("pkg/c.py", None, "run"), ("pkg/d.py", None, "run")}


def test_test_folder_is_an_import_root(tmp_path: Path) -> None:
    """``import conftest`` and test sub-packages resolve below ``tests/``."""
    files = set(_repo(tmp_path, {"tests/conftest.py": "", "tests/sub/__init__.py": "", "tests/sub/fx.py": ""}))
    assert cm.resolve_module("conftest", files) == "tests/conftest.py"
    assert cm.resolve_module("sub.fx", files) == "tests/sub/fx.py"
    assert cm.resolve_module("tests.sub.fx", files) == "tests/sub/fx.py"


def test_rules_and_prompt_assignment(tmp_path: Path) -> None:
    """Forbidden couplings are reported with the earliest decoupling step; allowed ones are not."""
    sources = {
        "core/__init__.py": "",
        "core/method.py": "import kedro\nimport pandas\nfrom glue.tools import helper\n",
        "glue/__init__.py": "",
        "glue/tools.py": "from proj.steps import plan\ndef helper():\n    return plan\n",
        "proj/__init__.py": "",
        "proj/steps.py": "from glue.tools import helper\nfrom legacy import old\ndef plan():\n    return helper, old\n",
        "legacy.py": "",
    }
    files = _repo(tmp_path, sources)
    entries = cm.parse_entries([
        {"path": "core/__init__.py", "destination": "tradestat", "target": "x"},
        {"path": "core/method.py", "destination": "tradestat", "target": "x"},
        {"path": "glue/__init__.py", "destination": "armature", "target": "x", "prompt": "R-03"},
        {"path": "glue/tools.py", "destination": "armature", "target": "x", "prompt": "R-04"},
        {"path": "proj/__init__.py", "destination": "project", "target": "x", "prompt": "R-10"},
        {"path": "proj/steps.py", "destination": "project", "target": "x", "prompt": "R-10"},
        {"path": "legacy.py", "destination": "not-migrated", "target": None, "prompt": "R-10"},
    ])
    assert cm.validate(entries, files, tmp_path) == []
    violations, warnings = cm.find_violations(entries, tmp_path)
    summary = {(v.importer, v.target, v.prompt, v.informational) for v in violations}
    assert summary == {
        ("core/method.py", "kedro", "Autres", False),
        ("core/method.py", "glue/tools.py", "R-04", False),
        ("glue/tools.py", "proj/steps.py", "R-04", False),
        ("proj/steps.py", "legacy.py", "R-10", True),
    }
    assert not warnings


def test_split_files_resolve_by_symbol_and_usage(tmp_path: Path) -> None:
    """A split target is resolved by imported symbol; a split importer by the definitions using the import."""
    sources = {
        "lib.py": "def generic():\n    pass\ndef specific():\n    pass\n",
        "user.py": (
            "from lib import generic, specific\n"
            "def test_generic():\n    generic()\n"
            "def test_specific():\n    specific()\n"
        ),
    }
    files = _repo(tmp_path, sources)
    library = {
        "path": "lib.py", "destination": "split", "target": None, "note": "n", "prompt": "R-05",
        "parts": [{"destination": "project", "target": "p.py", "symbols": ["specific"]},
                  {"destination": "armature", "target": "a.py", "rest": True}],
    }
    entries = cm.parse_entries([library, {
        "path": "user.py", "destination": "split", "target": None, "note": "n", "prompt": "R-07",
        "parts": [{"destination": "armature", "target": "t.py", "symbols": ["test_generic", "test_specific"]}],
    }])
    assert cm.validate(entries, files, tmp_path) == []
    violations, _ = cm.find_violations(entries, tmp_path)
    assert [(v.importer, v.imported, v.target_destination, v.prompt) for v in violations] == [
        ("user.py", "lib:specific", "project", "R-05"),
    ]

    # Test du code spécifique rattaché au projet : plus aucun couplage
    entries = cm.parse_entries([library, {
        "path": "user.py", "destination": "split", "target": None, "note": "n",
        "parts": [{"destination": "armature", "target": "t.py", "symbols": ["test_generic"]},
                  {"destination": "project", "target": "t.py", "symbols": ["test_specific"]}],
    }])
    assert cm.find_violations(entries, tmp_path)[0] == []


def test_copied_code_is_resolved_in_the_importing_repository(tmp_path: Path) -> None:
    """Code copied into several repositories satisfies an importer of any of them."""
    files = _repo(tmp_path, {"fx.py": "X = 1\n", "t.py": "from fx import X\n"})
    entries = cm.parse_entries([
        {"path": "fx.py", "destination": "split", "target": None, "note": "copié",
         "parts": [{"destination": ["tradestat", "project"], "target": "fx.py", "rest": True}]},
        {"path": "t.py", "destination": "tradestat", "target": "t.py"},
    ])
    assert cm.validate(entries, files, tmp_path) == []
    assert cm.find_violations(entries, tmp_path)[0] == []


def test_report_groups_by_prompt() -> None:
    """The report has one section per decoupling step, then the other and informational couplings."""
    violation = cm.Violation("a.py", 3, "b", "b.py", "armature", "project", "rule", "R-03")
    report = cm.render_report([violation])
    assert report.index("## R-02") < report.index("## R-03") < report.index("## Autres") < report.index("## Informatif")
    assert "`a.py:3` (armature)" in report


# ──────────────────────────────────────────────────────────────────────
# Dépôt réel
# ──────────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def real_outcome():
    """Check the real manifest (git required)."""
    if shutil.which("git") is None:
        pytest.skip("git not available")
    return cm.run_checks(REPO_ROOT)


def test_real_manifest_is_exhaustive_and_valid(real_outcome) -> None:
    """Every file of the repository appears once in the manifest, with a valid entry."""
    assert real_outcome.errors == [], "\n".join(real_outcome.errors)


def test_real_coupling_report_is_up_to_date(real_outcome) -> None:
    """The committed coupling report matches the current manifest and imports."""
    current = cm.REPORT_PATH.read_text(encoding="utf-8")
    assert current == real_outcome.report, (
        "refactoring/coupling-report.md is stale: run `uv run python refactoring/check_manifest.py --write-report`."
    )
