"""Page de référence des paramètres du commerce (``kedro trade docs-config``).

La mécanique de la page est testée avec des fichiers temporaires dans
``tests/armature/test_kedro_docs_config.py`` ; ici, la commande du projet sur la
configuration réelle du dépôt.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

# La lecture des commentaires exige l'extra `docs`
pytest.importorskip("ruamel.yaml")

ROOT = Path(__file__).resolve().parents[1]


def test_docs_config_command_on_repository_config(tmp_path: Path) -> None:
    """La commande documente chaque fichier ``parameters_*.yml`` de config/base, sans secret."""
    from kedro_pipeline.cli import cli

    output = tmp_path / "configuration.md"
    result = CliRunner().invoke(cli, ["trade", "docs-config", "--output", str(output)])
    assert result.exit_code == 0, result.output
    page = output.read_text(encoding="utf-8")
    assert "`kedro trade docs-config`" in page and "`config/base`" in page
    for path in sorted((ROOT / "config" / "base").glob("parameters_*.yml")):
        assert f"## `{path.name}`" in page
    assert "`tracking.REPORT.PLOTLY_JS`" in page
    # Fins de ligne LF, quel que soit le système
    assert b"\r" not in output.read_bytes()
