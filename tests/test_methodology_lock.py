"""Verrou méthodologique : contrôle de CI et effet sur les empreintes.

Comportement figé :

- le verrou versionné ``kedro_pipeline/methodology.lock`` est à jour : toute
  modification du code d'un nom méthodologique doit être tranchée
  (``lock --bump`` ou ``lock --accept``) avant de passer la CI ;
- les sources sont déclarées par nom de module (``paquet.module[::Objet]``) et
  résolues par ``importlib`` ;
- l'empreinte du code ignore commentaires, docstrings et mise en forme ;
- ``--bump`` incrémente la révision, ``--accept`` ne met à jour que l'empreinte ;
- la révision n'entre dans les empreintes de fraîcheur que si elle est positive.
"""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Dict

import pytest

from armature.methodology import (
    MethodologyLock,
    code_hash,
    main,
    source_hash,
    stale_names,
    update_lock,
)
from kedro_pipeline import methodology
from kedro_pipeline.methodology import LOCK, revised
from kedro_pipeline.methodology_sources import METHODOLOGY_SOURCES


# ── Verrou du projet ───────────────────────────────────────────────────────


def test_lock_is_up_to_date() -> None:
    stale = LOCK.stale()
    assert stale == {}, LOCK.message(stale)


def test_every_declared_source_exists() -> None:
    for specs in METHODOLOGY_SOURCES.values():
        for spec in specs:
            assert len(source_hash(spec)) == 16


def test_revision_enters_the_fingerprints_only_when_positive(monkeypatch) -> None:
    from tradestat.trade.vulnerabilities import VulnerabilityConfig

    from kedro_pipeline.steps.partners import partner_requested

    before = partner_requested(VulnerabilityConfig())
    assert revised("HHI", {"a": 1}, lock={"HHI": {"revision": 0}}) == {"a": 1}

    # Révision de HHI incrémentée : seule son empreinte change
    lock = {name: dict(entry) for name, entry in methodology.load_lock().items()}
    lock["HHI"]["revision"] = 1
    monkeypatch.setattr(methodology, "load_lock", lambda: lock)
    after = partner_requested(VulnerabilityConfig())

    assert after["HHI/import"] != before["HHI/import"]
    assert after["CDI2/import"] == before["CDI2/import"]


# ── Mécanisme (modules temporaires résolus par importlib) ──────────────────


@pytest.fixture
def modules(tmp_path: Path, monkeypatch, request):
    """Write modules of a unique name under a folder put on ``sys.path``.

    Returns a function ``write(name, body)`` giving the import name of the module.
    """
    monkeypatch.syspath_prepend(str(tmp_path))
    # Nom unique par test : aucun module n'est importé, mais le nom reste propre au test
    prefix = f"methodology_lock_{request.node.name.replace('[', '_').replace(']', '_')}"

    def write(name: str, body: str) -> str:
        (tmp_path / f"{prefix}_{name}.py").write_text(body, encoding="utf-8")
        # Fichiers créés pendant le test : caches des chercheurs de modules invalidés
        importlib.invalidate_caches()
        return f"{prefix}_{name}"

    return write


def test_hash_ignores_comments_docstrings_and_layout(modules) -> None:
    module = modules("m", 'def f(x):\n    return x + 1\n\nclass C:\n    pass\n')
    reference = source_hash(f"{module}::f")
    modules(
        "m",
        '"""Module."""\n# commentaire\n\n\ndef f(x):  # commentaire\n    """Doc."""\n'
        '    return (x\n            + 1)\n\nclass C:\n    pass\n',
    )
    assert source_hash(f"{module}::f") == reference
    modules("m", 'def f(x):\n    return x + 2\n\nclass C:\n    pass\n')
    assert source_hash(f"{module}::f") != reference


def test_sources_are_resolved_by_module_name(modules) -> None:
    module = modules("m", "class Outer:\n    class Inner:\n        x = 1\n")
    assert len(source_hash(f"{module}::Outer.Inner")) == 16
    with pytest.raises(KeyError):
        source_hash(f"{module}::Missing")
    with pytest.raises(ModuleNotFoundError):
        source_hash("no_such_package_for_the_lock.module")


def test_bump_and_accept(modules) -> None:
    module = modules("m", 'def f(x):\n    return x\n\nclass C:\n    pass\n')
    sources = {"F": (f"{module}::f",), "C": (f"{module}::C",)}
    lock = update_lock({}, sources)
    assert stale_names(lock, sources) == {}
    assert {name: entry["revision"] for name, entry in lock.items()} == {"F": 0, "C": 0}

    modules("m", 'def f(x):\n    return 2 * x\n\nclass C:\n    a = 1\n')
    assert stale_names(lock, sources) == {"F": "changed", "C": "changed"}
    lock = update_lock(lock, sources, bump=["F"], accept=["C"])

    assert stale_names(lock, sources) == {}
    assert (lock["F"]["revision"], lock["C"]["revision"]) == (1, 0)
    with pytest.raises(ValueError, match="both"):
        update_lock(lock, sources, bump=["F"], accept=["F"])
    with pytest.raises(ValueError, match="Unknown"):
        update_lock(lock, sources, bump=["X"])


def test_code_hash_depends_on_every_source(modules) -> None:
    first = modules("a", "x = 1\n")
    second = modules("b", "y = 1\n")
    sources = {"N": (first, second)}
    reference = code_hash("N", sources)
    modules("b", "y = 2\n")
    assert code_hash("N", sources) != reference


def test_command_line_checks_and_records_the_decision(modules, tmp_path: Path, capsys) -> None:
    module = modules("m", "def f(x):\n    return x\n")
    lock = MethodologyLock(tmp_path / "methodology.lock", {"F": (f"{module}::f",)}, "python -m p.methodology")

    # Verrou absent : nom nouveau, enregistré sans décision
    assert main(["check"], lock=lock) == 1
    assert main(["lock"], lock=lock) == 0
    assert main(["check"], lock=lock) == 0
    header = lock.path.read_text(encoding="utf-8")
    assert "`python -m p.methodology lock`" in header and f"- {module}::f" in header

    # Code modifié : décision exigée, puis révision incrémentée par --bump
    modules("m", "def f(x):\n    return 2 * x\n")
    assert main(["lock"], lock=lock) == 1
    assert "python -m p.methodology lock --bump F" in capsys.readouterr().err
    assert main(["lock", "--bump", "F"], lock=lock) == 0
    written: Dict[str, Dict] = lock.read()
    assert written["F"]["revision"] == 1 and lock.stale() == {}
    assert lock.revised("F", {"a": 1}) == {"a": 1, "methodology_revision": 1}
