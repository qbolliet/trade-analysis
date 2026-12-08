"""Tests de bout en bout de la maintenance DuckLake, catalogues fichiers temporaires.

Les écritures passent par ``DuckLakeTable`` (upserts réels, un snapshot chacun) ; la maintenance par
le véritable nœud ``maintain_ducklake`` branché sur une fabrique de catalogues fichiers. L'horloge
de la maintenance est injectée (``now``) pour faire vieillir les snapshots sans attendre.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import pytest

from armature.ducklake import DuckLakeLocation
from armature.ducklake import maintenance as ops
from armature.serving import ServingTableSpec
from armature.steps.maintenance import run_maintenance
from armature.kedro.config import load_parameters
from armature.kedro.datasets import DuckLakeCatalogs
from tests.conftest import build_serving_world, file_connector_factory

pytestmark = pytest.mark.slow

ALIAS = "maint"
SCHEMA = "s1"
LOCATION = DuckLakeLocation(dbname=ALIAS, catalog_alias=ALIAS, schema=SCHEMA, bucket="b", data_path="p")

# Requête source des tables de service : grille des indicateurs (deux années, 2019 et 2023)
_SERVING_SOURCE = """
    SELECT CAST(substr(CAST(p."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS year,
           CAST(p."reporter" AS VARCHAR) AS reporter,
           CAST(p."product" AS VARCHAR) AS product,
           CAST(p."flow" AS VARCHAR) AS flow,
           CAST(p."HHI" AS DOUBLE) * {factor} AS hhi
    FROM {indicators} AS p
    WHERE CAST(p."indicators" AS VARCHAR) = 'VALUE_IN_EUROS'
"""


def _serving_specs(world, factor: float = 1.0):
    """Deux tables de service : une partitionnée (cells), une petite (reporters)."""
    sql = _SERVING_SOURCE.format(factor=factor, indicators=world.tables["indicators"].qualified_name)
    cells = ServingTableSpec("cells", sql, partitioned=True, sort_by=("year", "reporter", "product"))
    reporters = ServingTableSpec("reporters", f"SELECT DISTINCT reporter FROM ({sql})")
    return [cells, reporters]


@pytest.fixture(scope="module")
def production_maintenance() -> Dict[str, Any]:
    """Section ``maintenance`` des paramètres de production, chargée à la préparation.

    Le premier chargement de la configuration Kedro d'un processus remplace les gestionnaires
    du journal racine ; chargée hors de la phase d'appel, elle laisse en place celui que
    ``caplog`` installe au début de cette phase.
    """
    return load_parameters("base")["maintenance"]


def _params(production: Dict[str, Any], **overrides: Any) -> Dict[str, Any]:
    """Paramètres de production, restreints au catalogue du test."""
    params = dict(production)
    params["CATALOGS"] = [
        {"dbname": ALIAS, "catalog_alias": ALIAS, "bucket": "b", "data_path": "p"}
    ]
    params["PARTITIONS"] = {}
    # Jamais de VACUUM ni de sauvegarde sur un catalogue fichier (aucun PostgreSQL)
    params.update(overrides)
    return params


def _checksum(conn: Any, qualified: str) -> str:
    """Empreinte du contenu complet, ordonné (``SELECT * ORDER BY``)."""
    frame = conn.execute(f"SELECT * FROM {qualified} ORDER BY ALL").df()
    return hashlib.sha256(frame.to_csv(index=False).encode()).hexdigest()


def _live_files(conn: Any, qualified_alias: str, schema: str, table: str) -> int:
    """Fichiers Parquet vivants d'une table : fichiers de données et fichiers de suppression."""
    data, deletes = conn.execute(
        f"SELECT count(data_file), count(delete_file) "
        f"FROM ducklake_list_files('{qualified_alias}', '{table}', schema => '{schema}')"
    ).fetchall()[0]
    return int(data) + int(deletes)


def _catalog_live_files(conn: Any, alias: str) -> int:
    """Fichiers Parquet vivants de toutes les tables d'un catalogue."""
    return sum(
        _live_files(conn, alias, schema, table)
        for schema, table in ops.list_tables(conn, alias).values()
    )


def _parquet_files(directory: Path) -> int:
    return sum(1 for _ in directory.rglob("*.parquet"))


def test_partitioning_is_applied_once_and_leaves_the_existing_files(
    tmp_path, caplog, production_maintenance
) -> None:
    pytest.importorskip("dt_ducklake_manager")
    catalogs = DuckLakeCatalogs({}, {}, file_connector_factory(tmp_path))
    table = catalogs.table(LOCATION)
    table.upsert(pd.DataFrame({"k": list(range(30)), "year": [2020 + i % 3 for i in range(30)]}), ["k"])
    partitions = {f"{ALIAS}.{SCHEMA}": ["year"]}
    now = datetime.now(timezone.utc)

    with caplog.at_level("INFO"):
        run_maintenance(catalogs, params=_params(production_maintenance, PARTITIONS=partitions), now=now)
    with table.connect() as conn:
        assert ops.current_partitioning(conn, ALIAS, SCHEMA, "fact_table") == ["year"]
        files_after_first = _live_files(conn, ALIAS, SCHEMA, "fact_table")
    assert any("repartition('fact_table'" in record.message for record in caplog.records)

    caplog.clear()
    with caplog.at_level("INFO"):
        run_maintenance(catalogs, params=_params(production_maintenance, PARTITIONS=partitions), now=now)
    assert not any("Partitionnement" in record.message for record in caplog.records)
    with table.connect() as conn:
        assert _live_files(conn, ALIAS, SCHEMA, "fact_table") == files_after_first

    # Les écritures suivantes suivent le partitionnement posé
    table.upsert(pd.DataFrame({"k": list(range(100, 130)), "year": [2020 + i % 3 for i in range(30)]}), ["k"])
    with table.connect() as conn:
        paths = [row[0] for row in conn.execute(
            f"SELECT data_file FROM ducklake_list_files('{ALIAS}', 'fact_table', schema => '{SCHEMA}')"
        ).fetchall()]
    assert any("year=" in path for path in paths)


def test_serving_catalog_storage_is_bounded_after_successive_full_publications(
    tmp_path, production_maintenance
) -> None:
    world = build_serving_world(tmp_path)
    serving = world.catalog.location
    catalogs = DuckLakeCatalogs({}, {}, world.factory)
    entry = {
        "dbname": serving.dbname, "catalog_alias": serving.catalog_alias,
        "bucket": serving.bucket, "data_path": serving.data_path,
    }
    params = _params(production_maintenance, CATALOGS=[entry])
    data_directory = tmp_path / f"{serving.dbname}_data"

    # Cinq publications complètes : chacune recrée les tables, les fichiers précédents s'accumulent
    for factor in (1.0, 2.0, 3.0, 4.0, 5.0):
        with world.catalog.connect() as conn:
            world.catalog.publish(_serving_specs(world, factor), "full", conn=conn)
    with world.catalog.connect() as conn:
        qualified = world.catalog.qualified_name("cells")
        checksum = _checksum(conn, qualified)
    files_before = _parquet_files(data_directory)

    # Rétention non échue : rien à supprimer
    now = datetime.now(timezone.utc)
    recent = run_maintenance(catalogs, params=params, now=now)
    assert not recent.failures and recent.metrics["ducklake/files_cleaned"] == 0

    # Rétention échue : snapshots expirés, fichiers des anciennes publications supprimés
    later = now + timedelta(days=30)
    expired = run_maintenance(catalogs, params=params, now=later)
    assert not expired.failures
    assert expired.metrics["ducklake/snapshots_expired"] > 0 and expired.metrics["ducklake/files_cleaned"] > 0
    files_after = _parquet_files(data_directory)
    assert files_after < files_before
    # Seuls les fichiers de la dernière publication demeurent, et son contenu est intact
    with world.catalog.connect() as conn:
        live = _catalog_live_files(conn, serving.catalog_alias)
        assert _checksum(conn, qualified) == checksum
    assert files_after == live
