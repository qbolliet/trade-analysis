"""Freshness fingerprints of the deployed environments.

A changed fingerprint recomputes the step it belongs to, then everything
downstream: in ``cloud``, the whole production history. The fingerprints of
every step of ``cloud`` and ``demo`` are pinned in ``tests/data/``; a change of
configuration or of code that moves one fails here. When the recomputation is
intended (``kedro trade methodology lock --bump``, new method parameter), the
pinned values are rewritten by ``uv run python -m tests.fingerprints --write``
and the diff of ``tests/data/`` shows which steps will be recomputed.
"""

from __future__ import annotations

from typing import Any, Dict

import pytest

from tests.fingerprints import PINNED_ENVIRONMENTS, compute_fingerprints, fresh_parameters, load_pinned


@pytest.fixture(scope="module", params=PINNED_ENVIRONMENTS)
def fingerprints(request) -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Fingerprints pinned and computed for one environment."""
    env = request.param
    return load_pinned(env), compute_fingerprints(fresh_parameters(env))


@pytest.mark.parametrize("step", ["baci", "partners", "network", "synthesis", "coherence"])
def test_fingerprints_are_pinned(fingerprints, step: str) -> None:
    pinned, computed = fingerprints
    # Comparaison étape par étape : l'échec nomme l'étape qui serait recalculée
    assert computed[step] == pinned[step], (
        f"fingerprints of {step!r} changed: the step would be recomputed. If intended, "
        "rewrite them with `uv run python -m tests.fingerprints --write`."
    )


def test_every_step_is_pinned(fingerprints) -> None:
    pinned, computed = fingerprints
    assert sorted(pinned) == sorted(computed) == ["baci", "coherence", "network", "partners", "synthesis"]


def test_configured_flows_and_vintages_are_covered() -> None:
    """The pinned values hold one fingerprint per metric and flow, and per historical vintage."""
    pinned = load_pinned("cloud")
    assert pinned["partners"]["in_force"], "no partner fingerprint in force"
    assert pinned["network"]["requested"], "no network fingerprint"
    assert pinned["partners"]["historical"], "no historical vintage"
    # Empreinte BACI propre aux fichiers CEPII : distincte de l'empreinte méthodologique seule
    assert pinned["baci"]["with_witness_cepii"] != pinned["baci"]["methodology_only"]
