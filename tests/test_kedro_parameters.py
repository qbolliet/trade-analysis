"""Tests des paramètres du projet : même chargeur que Kedro (arguments de ``settings.py``).

Les secrets ne passent jamais par les paramètres : ``oc.env`` est réservé aux credentials.
"""

from __future__ import annotations

from pathlib import Path

import pytest


def test_oc_env_is_refused_in_parameters(tmp_path: Path) -> None:
    """Les secrets ne passent jamais par les paramètres (oc.env réservé aux credentials)."""
    from kedro.config import OmegaConfigLoader

    from trade_analysis.settings import CONFIG_LOADER_ARGS

    (tmp_path / "base").mkdir()
    (tmp_path / "local").mkdir()
    (tmp_path / "base" / "parameters_x.yml").write_text("x: {host: '${oc.env:PGHOST}'}\n")
    loader = OmegaConfigLoader(conf_source=str(tmp_path), env="local", **CONFIG_LOADER_ARGS)
    with pytest.raises(Exception, match="oc.env"):
        loader["parameters"]
