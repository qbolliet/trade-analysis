"""Mécanique des nœuds propre au commerce : datasets du projet, alias de fournisseurs, maintenance.

La mécanique commune (sorties de suivi, ordre des échecs, hooks, datasets génériques,
nœud de maintenance) est testée avec un projet fictif dans ``tests/armature/test_kedro_nodes.py``.
"""

from __future__ import annotations

import pickle

import pytest
from kedro.io import DatasetError

from armature.kedro.datasets import ClientFactoryDataset
from kedro_pipeline.io.datasets import ConcordanceCache, ConcordanceCacheDataset


def test_client_factory_dataset_validates_at_load_and_accepts_provider_aliases() -> None:
    # Option inconnue : refusée au chargement du catalogue, pas au premier appel du nœud
    with pytest.raises(DatasetError, match="unexpected keyword argument 'timeot'"):
        ClientFactoryDataset(factory="unsd", options={"timeot": 30}).load()
    # Alias de fournisseur et clé d'abonnement transmise en credentials (jamais affichée)
    factory = ClientFactoryDataset(
        factory="comtrade", credentials={"subscription_key": "secret"}
    ).load()
    assert factory.path == "statflows.sources.comtrade.client.ComtradeClient"
    assert "secret" not in repr(factory)
    assert pickle.loads(pickle.dumps(factory)) == factory


def test_concordance_cache_dataset_checks_identity() -> None:
    dataset = ConcordanceCacheDataset(cache_path="trade/unsd", bucket="b")
    assert dataset.load() == ConcordanceCache("trade/unsd", "b")
    # Désignation lue par `kedro trade config-check`
    assert dataset.designation() == ConcordanceCache("trade/unsd", "b")
    dataset.save(ConcordanceCache("trade/unsd", "b"))
    with pytest.raises(DatasetError):
        dataset.save(ConcordanceCache("elsewhere", "b"))


def test_the_maintenance_pipeline_carries_the_trade_declarations() -> None:
    """Maintenance du socle avec les sections du rapport, tags et type de machine du commerce."""
    from armature.kedro.config import load_parameters
    from kedro_pipeline.pipeline_registry import register_pipelines
    from kedro_pipeline.reporting.figures import SECTIONS

    (node,) = register_pipelines(load_parameters("base"))["maintenance"].nodes
    assert node.name == "maintain_ducklake" and node.machine_type == "io-small"
    assert set(node.tags) == {"experiment.trade-00-maintenance", "mutex.trade-maintenance", "onexit"}
    assert node.func.keywords["sections"] is SECTIONS
