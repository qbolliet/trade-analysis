"""Verrou méthodologique : contrôle de CI et effet sur les empreintes.

Comportement figé :

- le verrou versionné ``trade_analysis/methodology.lock`` est à jour : toute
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

import pytest

from armature.methodology import (
    source_hash,
)
from trade_analysis import methodology
from trade_analysis.methodology import LOCK, revised
from trade_analysis.methodology_sources import METHODOLOGY_SOURCES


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

    from trade_analysis.steps.partners import partner_requested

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


