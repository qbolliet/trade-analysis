"""Conformité des traqueurs du socle au protocole de suivi de la méthodologie.

La méthodologie déclare son propre protocole ``RunTracker`` (typage structurel,
sans dépendance vers le socle) ; le projet lui passe les traqueurs du socle. Ces
tests vérifient que chaque traqueur du socle expose bien chaque méthode du
protocole avec la même signature : mêmes paramètres (noms, sortes, valeurs par
défaut, annotations) et même annotation de retour. Une simple vérification
``isinstance`` ne comparerait que les noms des méthodes.
"""

from __future__ import annotations

import inspect
from typing import Callable, List

import pytest

import armature.tracking.base as armature_base
from armature.tracking import (
    ActiveRunTracker,
    CapturingTracker,
    MlflowTracker,
    NullTracker,
    RecordingTracker,
)
import tradestat.tracking as methodology_tracking

# Traqueurs du socle transmis aux runners de la méthodologie
TRACKERS = [NullTracker, CapturingTracker, RecordingTracker, MlflowTracker, ActiveRunTracker]


# Fonction des membres d'un protocole (méthodes publiques et gestion de contexte)
def _protocol_members(protocol: type) -> List[str]:
    """Return the method names a protocol declares, in definition order."""
    return [
        name for name, value in vars(protocol).items()
        if callable(value) and (not name.startswith("_") or name in ("__enter__", "__exit__"))
    ]


# Fonction de description comparable des paramètres d'une méthode
def _parameters(method: Callable) -> List[tuple]:
    """Describe the parameters of a method, ``self`` excluded."""
    signature = inspect.signature(method)
    return [
        (parameter.name, parameter.kind, parameter.default, str(parameter.annotation))
        for parameter in list(signature.parameters.values())[1:]
    ]


PROTOCOL_MEMBERS = _protocol_members(methodology_tracking.RunTracker)


def test_the_protocol_lists_the_expected_operations() -> None:
    assert PROTOCOL_MEMBERS == [
        "log_params", "log_metrics", "log_dict", "log_table", "log_text", "set_tags", "__enter__", "__exit__",
    ]


def test_both_protocols_are_structurally_identical() -> None:
    assert _protocol_members(armature_base.RunTracker) == PROTOCOL_MEMBERS
    for name in PROTOCOL_MEMBERS:
        expected = getattr(methodology_tracking.RunTracker, name)
        actual = getattr(armature_base.RunTracker, name)
        assert _parameters(actual) == _parameters(expected), name
        assert inspect.signature(actual).return_annotation == inspect.signature(expected).return_annotation, name


@pytest.mark.parametrize("tracker", TRACKERS, ids=lambda tracker: tracker.__name__)
@pytest.mark.parametrize("name", PROTOCOL_MEMBERS)
def test_armature_trackers_satisfy_the_methodology_protocol(tracker: type, name: str) -> None:
    expected = getattr(methodology_tracking.RunTracker, name)
    actual = getattr(tracker, name, None)
    assert callable(actual), f"{tracker.__name__} lacks {name}"
    assert _parameters(actual) == _parameters(expected), f"{tracker.__name__}.{name}"
    # Retour de `__enter__` : le traqueur lui-même, annoté de sa propre classe
    if name != "__enter__":
        assert inspect.signature(actual).return_annotation == inspect.signature(expected).return_annotation


def test_methodology_runners_accept_an_armature_tracker() -> None:
    # Exemple de bout en bout : une configuration journalisée par un runner de la méthodologie
    tracker = CapturingTracker()
    tracker.log_params(methodology_tracking.run_params({"cook_factor": 4.0}, package="not-installed"))
    tracker.log_metrics(methodology_tracking.flatten_metrics({"cells": {"n_total": 3}}, sep="/"))
    assert tracker.params["config.cook_factor"] == "4.0"
    assert tracker.params["tradestat_version"] == "unknown"
    assert tracker.metrics == {"cells/n_total": 3.0}
