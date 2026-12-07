"""Garde-fou des fonctions d'étape du projet : aucune lecture de l'environnement.

Les fonctions d'étape reçoivent leurs paramètres en arguments (configuration Kedro
ou scripts) : une lecture directe de l'environnement contournerait la configuration
et rendrait le résultat dépendant du pod qui l'exécute.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_step_functions_never_read_the_environment() -> None:
    """Aucune lecture de variable d'environnement dans les fonctions d'étape du projet."""
    pattern = re.compile(r"os\.environ|getenv\(")
    steps = sorted((ROOT / "kedro_pipeline" / "steps").glob("*.py"))
    assert steps
    offenders = [path.name for path in steps if pattern.search(path.read_text(encoding="utf-8"))]
    assert offenders == []
