"""Non-regression tests of the repository split.

Each reference of ``tests/golden/split/`` is recomputed from the current code and
configuration, then compared with the stored file after applying the admitted
changes of ``allowed_changes.yml``. A failure prints a unified diff.

The Kubernetes references need Helm (``helm`` on the ``PATH``, or the
``HELM_BIN`` variable, e.g. ``HELM_BIN="wsl -e helm"``) and the upstream chart
archives (``uv run python refactoring/update_golden.py --helm-deps``): without
them these cases are skipped with the reason.
"""
# Importation des modules
# Modules de base
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest
import yaml

# Marqueur commun : tests du découpage, exécutés par défaut
pytestmark = pytest.mark.split

# Module de calcul, chargé par son chemin (le dossier des tests n'est pas un paquet)
COMPUTE_PATH = Path(__file__).resolve().parent / "golden" / "split" / "compute.py"


# Fonction de chargement du module de calcul
def _load_compute() -> ModuleType:
    """Load ``tests/golden/split/compute.py`` once per process."""
    name = "split_golden_compute"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, COMPUTE_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


compute = _load_compute()


# ──────────────────────────────────────────────────────────────────────
# Références
# ──────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("reference", compute.references(), ids=lambda reference: reference.name)
def test_reference_unchanged(reference) -> None:
    """The recomputed reference equals the stored one, admitted changes applied."""
    if reference.needs_helm:
        reason = compute.helm_status()
        if reason:
            pytest.skip(reason)
    comparison = compute.compare(reference)
    assert comparison.ok, comparison.message()


def test_every_reference_file_is_known() -> None:
    """No stray file in the reference folder (renamed or removed references)."""
    known = {reference.name for reference in compute.references()}
    support = {"compute.py", "api_snapshot.py", "allowed_changes.yml"}
    stray = sorted(
        path.name for path in compute.GOLDEN_DIR.iterdir()
        if path.is_file() and path.name not in known | support
    )
    assert not stray, f"unknown files in {compute.GOLDEN_DIR}: {stray}"


def test_allowed_changes_file_is_valid() -> None:
    """``allowed_changes.yml`` parses and every entry is complete."""
    compute.load_allowed_changes()


# ──────────────────────────────────────────────────────────────────────
# Mécanisme des changements admis
# ──────────────────────────────────────────────────────────────────────

def _reference(name: str = "contract-cloud.json", kind: str = "json"):
    """Build a reference whose computation is irrelevant."""
    return compute.Reference(name, kind, dict)


def _change(**fields):
    """Build an admitted change with default justification and prompt."""
    defaults = {"reference": "contract-*.json", "justification": "test", "prompt": "R-00"}
    return compute.AllowedChange(**{**defaults, **fields})


def test_change_by_pointer() -> None:
    """A JSON pointer replaces the stored value when it equals ``before``."""
    value, unused = compute.apply_allowed_changes(
        _reference(), {"a": {"b/c": 1}}, [_change(path="/a/b~1c", before=1, after=2)]
    )
    assert value == {"a": {"b/c": 2}} and not unused


def test_change_with_wildcard() -> None:
    """A ``*`` segment matches every key and index."""
    stored = {"tasks": [{"image": "old"}, {"image": "old"}, {"image": "other"}]}
    value, unused = compute.apply_allowed_changes(
        _reference(), stored, [_change(path="/tasks/*/image", before="old", after="new")]
    )
    assert [task["image"] for task in value["tasks"]] == ["new", "new", "other"] and not unused


def test_change_adds_and_removes_keys() -> None:
    """``before: null`` adds a key, ``after: null`` removes one."""
    value, unused = compute.apply_allowed_changes(
        _reference(), {"a": 1},
        [_change(path="/b", before=None, after=2), _change(path="/a", before=1, after=None)],
    )
    assert value == {"b": 2} and not unused


def test_change_renames_key() -> None:
    """``key: true`` renames a key of the designated mapping."""
    value, unused = compute.apply_allowed_changes(
        _reference(), {"resources": {"Pod/old": {"x": 1}}},
        [_change(path="/resources", before="Pod/old", after="Pod/new", key=True)],
    )
    assert value == {"resources": {"Pod/new": {"x": 1}}} and not unused


def test_change_in_text_reference() -> None:
    """``path: text`` replaces a substring of a text reference."""
    value, unused = compute.apply_allowed_changes(
        _reference("serving-cloud.sql", "text"), "SELECT old FROM t",
        [_change(reference="serving-*.sql", path="text", before="old", after="new")],
    )
    assert value == "SELECT new FROM t" and not unused


def test_package_rule_renames_keys_and_strings() -> None:
    """A package rule renames the package as a whole word, after the entries before it."""
    stored = {"old.io": {"signature": "(x: old.io.T)"}, "command": ["python", "-m", "old"], "other": "old_name"}
    changes = [
        _change(path="/old.io/signature", before="(x: old.io.T)", after="(x: old.base.T)"),
        _change(path="package", before="old", after="new"),
    ]
    value, unused = compute.apply_allowed_changes(_reference(), stored, changes)
    assert value == {"new.io": {"signature": "(x: new.base.T)"}, "command": ["python", "-m", "new"], "other": "old_name"}
    assert not unused


def test_package_rule_needs_identifiers(tmp_path: Path) -> None:
    """A package rule whose names are not identifiers is rejected."""
    path = tmp_path / "allowed_changes.yml"
    entry = {"reference": "x", "path": "package", "before": "old.io", "after": "new", "justification": "ok", "prompt": "R-10"}
    path.write_text(yaml.safe_dump({"changes": [entry]}), encoding="utf-8")
    with pytest.raises(ValueError, match="package rule"):
        compute.load_allowed_changes(path)


def test_change_matching_nothing_is_obsolete() -> None:
    """An entry whose ``before`` is not found is reported as obsolete."""
    change = _change(path="/a", before=99, after=2)
    value, unused = compute.apply_allowed_changes(_reference(), {"a": 1}, [change])
    assert value == {"a": 1} and unused == [change]


def test_change_of_another_reference_is_ignored() -> None:
    """An entry is applied only to the references its pattern matches."""
    change = _change(reference="dag-*.yaml", path="/a", before=1, after=2)
    value, unused = compute.apply_allowed_changes(_reference(), {"a": 1}, [change])
    assert value == {"a": 1} and not unused


def test_entry_without_justification_is_refused(tmp_path: Path) -> None:
    """An entry with an empty justification or a missing field is rejected."""
    path = tmp_path / "allowed_changes.yml"
    entry = {"reference": "x", "path": "/a", "before": 1, "after": 2, "justification": " ", "prompt": "R-02"}
    path.write_text(yaml.safe_dump({"changes": [entry]}), encoding="utf-8")
    with pytest.raises(ValueError, match="justification"):
        compute.load_allowed_changes(path)
    del entry["prompt"]
    entry["justification"] = "ok"
    path.write_text(yaml.safe_dump({"changes": [entry]}), encoding="utf-8")
    with pytest.raises(ValueError, match="missing"):
        compute.load_allowed_changes(path)


def test_difference_produces_readable_diff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A difference fails with a unified diff naming the changed value; an admitted change fixes it."""
    monkeypatch.setattr(compute, "GOLDEN_DIR", tmp_path)
    reference = compute.Reference("contract-x.json", "json", lambda: {"a": 1, "b": "new"})
    (tmp_path / reference.name).write_text(compute.dump_json({"a": 1, "b": "old"}), encoding="utf-8")
    comparison = compute.compare(reference, [])
    assert not comparison.ok
    assert '-  "b": "old"' in comparison.diff and '+  "b": "new"' in comparison.diff
    admitted = compute.compare(reference, [_change(reference="contract-x.json", path="/b", before="old", after="new")])
    assert admitted.ok
