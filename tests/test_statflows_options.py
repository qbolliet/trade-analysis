"""Tests des options transmises à ``statflows`` par la configuration du projet.

- bloc ``DOWNLOADS.<DATAFLOW>.BUFFERING`` de chaque configuration de téléchargement,
  traduit en arguments de ``download_updates`` ;
- clés de fragment du registre (reporter pour Eurostat, année pour Comtrade) ;
- contrôle : sans option d'ajout de colonne, ``write_dataframe`` refuse une nouvelle
  colonne.

Les fonctions génériques (``download_buffering_options``, ``compute_write_options``)
sont couvertes par les tests du socle (``tests/armature/test_write_options.py``).
"""

from __future__ import annotations

import inspect
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import pytest

from kedro_pipeline.config import load_parameters
from armature.ducklake import download_buffering_options
from scripts.download_comtrade import registry_shard_key as comtrade_shard_key
from scripts.download_eurostat_comext import registry_shard_key as eurostat_shard_key
from statflows import ComtradeQueryRequest, EurostatQueryRequestV30
from statflows.core.download import SDMXDownloader, download_updates
from statflows.storage.ducklake.tables import write_dataframe

ROOT = Path(__file__).resolve().parents[1]
# Blocs de téléchargement × environnements (production et demo)
CONFIG_FILES = {
    "comtrade": [("comtrade", "base"), ("comtrade", "demo")],
    "eurostat": [("eurostat", "base"), ("eurostat", "demo")],
}
EXPECTED_BUFFERING = {
    "REGISTRY_FLUSH_EVERY": 500,
    "REGISTRY_FLUSH_SECONDS": 300,
    "WRITE_BATCH_QUERIES": 200,
    "WRITE_BATCH_ROWS": 500000,
    "COMPACT_AFTER_UPDATE": False,
    "SHARD_REGISTRY": True,
}


def _buffering(path: Any) -> Dict[str, Any]:
    block, env = path
    config = load_parameters(env)[block]
    return config["DOWNLOADS"][config["DATAFLOW"]]["BUFFERING"]


# ──────────────────────────────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("path", [p for paths in CONFIG_FILES.values() for p in paths])
def test_buffering_block_in_every_download_config(path: str) -> None:
    """Les quatre configurations (production et demo) portent le bloc BUFFERING attendu."""
    buffering = _buffering(path)
    assert {key: buffering[key] for key in EXPECTED_BUFFERING} == EXPECTED_BUFFERING
    assert buffering["DUCKLAKE_OPTIONS"] is None


def test_config_translates_to_statflows_arguments() -> None:
    """Toutes les clés produites existent dans la signature de ``download_updates``."""
    options = download_buffering_options(_buffering(CONFIG_FILES["eurostat"][0]), shard_key=eurostat_shard_key, environ={})
    accepted = set(inspect.signature(download_updates).parameters)
    assert set(options) <= accepted
    assert set(options) <= set(inspect.signature(SDMXDownloader).parameters)
    assert options["registry_flush_every"] == 500
    assert options["registry_flush_seconds"] == 300
    assert options["write_batch_queries"] == 200
    assert options["write_batch_rows"] == 500000
    assert options["registry_shard_key"] is eurostat_shard_key
    # Téléchargement : compaction désactivée, jamais d'ajout de colonne
    assert options["update_options"] == {"compact_after_update": False}


# ──────────────────────────────────────────────────────────────────────
# Clés de fragment
# ──────────────────────────────────────────────────────────────────────


def test_eurostat_shard_key_is_the_reporter() -> None:
    def query(reporter: Any) -> EurostatQueryRequestV30:
        return EurostatQueryRequestV30(dataflow="DS-045409", dimensions={"reporter": reporter, "product": "854140"})

    assert eurostat_shard_key(query("FR")) == "FR"
    assert eurostat_shard_key(query(["FR", "DE"])) == "FR_DE"
    assert eurostat_shard_key(EurostatQueryRequestV30(dataflow="DS-045409", dimensions={})) == "_default"


def test_comtrade_shard_key_is_the_year() -> None:
    def query(periods: Any) -> ComtradeQueryRequest:
        return ComtradeQueryRequest(dataflow="C_A_HS", periods=periods)

    assert comtrade_shard_key(query("2023")) == "2023"
    assert comtrade_shard_key(query("202305")) == "2023"
    assert comtrade_shard_key(query(["2023", "2022"])) == "2022_2023"
    assert comtrade_shard_key(ComtradeQueryRequest(dataflow="C_A_HS", period_start="2020")) == "_default"


# ──────────────────────────────────────────────────────────────────────
# Écriture sans options
# ──────────────────────────────────────────────────────────────────────


def test_write_dataframe_without_options_rejects_new_column(ducklake_conn) -> None:
    """Contrôle : sans ``allow_new_columns``, la nouvelle colonne n'est pas acceptée."""
    conn, alias = ducklake_conn
    write_dataframe(conn, pd.DataFrame({"id": [1], "HHI": [0.1]}), ["id"], catalog_alias=alias, schema="s1")
    with pytest.raises(Exception):
        write_dataframe(
            conn, pd.DataFrame({"id": [1], "HHI": [0.1], "CDI2": [1.0]}), ["id"], catalog_alias=alias, schema="s1"
        )
