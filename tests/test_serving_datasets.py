"""Tests des jeux de données au contrat publiés à côté des tables de Superset.

Les requêtes RÉELLES de ``serving.DATASETS`` sont exécutées par ``publish_dashboard`` sur des
catalogues DuckLake fichiers alimentés de données fictives (``build_serving_world``) : jeux
conformes (colonnes, clé, métadonnées, hiérarchie, liens code → libellé, périmètre) et tables
de Superset strictement identiques avec ou sans jeux.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Dict

import pandas as pd
import pytest

from trade_analysis.config_check import serving_dataset_errors
from trade_analysis.exposure import EXPOSED_ENVIRONMENTS, EXPOSURE, READER_SECRET, api_catalogs
from trade_analysis.steps.serving import method_rows_sql, publish_dashboard

from tests.conftest import build_serving_world, serving_configs

# Tables de Superset : sources de lecture des jeux, publiées avec eux
FLAT_TABLES = ("cell_scores", "flows", "coherence_metrics", "coherence_methods", "products",
               "countries", "hs_concordance", "hs_vintages")


def _read(world, table: str, schema: str = None) -> pd.DataFrame:
    """Relit une table de service (schéma des tables plates par défaut)."""
    with world.catalog.connect() as conn:
        name = world.catalog.qualified_name(table) if schema is None else f"{world.catalog.location.catalog_alias}.{schema}.{table}"
        return conn.execute(f"SELECT * FROM {name}").df()


@pytest.fixture(scope="module")
def published(tmp_path_factory):
    """Catalogue de service publié avec ses jeux, une fois pour le module."""
    world = build_serving_world(tmp_path_factory.mktemp("datasets"))
    result = publish_dashboard(world.tables, world.catalog, params=world.params, runtime=world.runtime)
    assert result["failures"] == {}, result["failures"]
    return world, result


def test_every_declared_dataset_is_published_with_its_three_tables(published) -> None:
    world, result = published
    declared = list(world.params["DATASETS"])
    assert result["datasets"] == declared
    for name in declared:
        fact = _read(world, "fact_table", name)
        assert len(fact) > 0, name
        assert set(_read(world, "metadata", name)["name"]) == set(world.params["DATASETS"][name]["COLUMNS"])
        meta = _read(world, "dataset_metadata", name)
        assert len(meta) == 1
        assert meta["label"].iloc[0] == world.params["DATASETS"][name]["LABEL"]
        assert pd.notna(meta["updated_at"].iloc[0])
    assert all(rows > 0 for rows in result["dataset_rows"].values())


def test_metadata_follows_the_declaration(published) -> None:
    world, _ = published
    for name, declaration in world.params["DATASETS"].items():
        metadata = _read(world, "metadata", name).set_index("name")
        for column, declared in declaration["COLUMNS"].items():
            row = metadata.loc[column]
            assert row["label"] == declared["LABEL"], (name, column)
            for key, field in (("UNIT", "unit"), ("FORMAT", "display_format"), ("FAMILY", "family"),
                               ("DESCRIPTION", "description"), ("PARENT", "parent_name"), ("LABEL_FOR", "label_for")):
                if key in declared:
                    assert row[field] == declared[key], (name, column, field)


def test_product_hierarchy_and_code_to_label_links(published) -> None:
    world, _ = published
    metadata = _read(world, "metadata", "vulnerability_scores").set_index("name")
    assert metadata.loc["product", "parent_name"] == "hs4"
    assert metadata.loc["hs4", "parent_name"] == "hs2"
    for label_column, code_column in (("reporter_label", "reporter"), ("product_label", "product"), ("flow_label", "flow")):
        assert metadata.loc[label_column, "label_for"] == code_column
    facts = _read(world, "fact_table", "vulnerability_scores")
    assert (facts["hs2"] == facts["product"].str[:2]).all() and (facts["hs4"] == facts["product"].str[:4]).all()


def test_scores_dataset_derives_from_the_served_table(published) -> None:
    world, _ = published
    scope = world.params["DATASET_SCOPE"]
    cells = _read(world, "cell_scores")
    facts = _read(world, "fact_table", "vulnerability_scores")
    keys = ["year", "flow", "reporter", "product"]
    # Périmètre : lignes en vigueur au niveau exposé, années récentes, au moins un score
    assert facts["product"].str.len().eq(scope["PRODUCT_LEVEL"]).all()
    assert facts["year"].min() > cells["year"].max() - scope["RECENT_YEARS"]
    expected = cells[cells["in_force"] & cells["product_level"].eq(scope["PRODUCT_LEVEL"])
                     & cells["year"].gt(cells["year"].max() - scope["RECENT_YEARS"])
                     & cells[["primary_score_by_reporter", "primary_score_by_product",
                              "primary_score_by_reporter_level"]].notna().any(axis=1)]
    assert len(facts) == len(expected) > 0
    merged = facts.merge(expected, on=keys, suffixes=("", "_flat"))
    assert len(merged) == len(facts)
    for level in world.params["LEVELS"]:
        for column in (f"primary_score_{level}", f"primary_rank_{level}", f"rank_spread_{level}"):
            both = merged[[column, f"{column}_flat"]]
            assert (both[column].fillna(-1) == both[f"{column}_flat"].fillna(-1)).all(), column


def test_method_scores_is_the_long_form_of_the_pivoted_columns(published) -> None:
    world, _ = published
    long = _read(world, "fact_table", "method_scores")
    cells = _read(world, "cell_scores").set_index(["year", "flow", "reporter", "product"])
    assert set(long["method"]) <= set(world.params["METHODS"])
    sample = long.sample(min(50, len(long)), random_state=0)
    for row in sample.itertuples():
        cell = cells.loc[(row.year, row.flow, row.reporter, row.product)]
        for level in world.params["LEVELS"]:
            for kind in ("score", "rank"):
                flat = cell[f"{row.method}_{kind}_{level}"]
                value = getattr(row, f"{kind}_{level}")
                assert (pd.isna(flat) and pd.isna(value)) or flat == value


def test_partner_flows_keeps_the_recent_years_only(published) -> None:
    world, _ = published
    scope = world.params["DATASET_SCOPE"]
    flows = _read(world, "flows")
    facts = _read(world, "fact_table", "partner_flows")
    assert facts["year"].min() > flows["year"].max() - scope["FLOW_YEARS"]
    assert facts["product"].str.len().eq(scope["PRODUCT_LEVEL"]).all()
    assert set(facts[facts["is_aggregate"]]["partner"]) >= {"WORLD"}
    assert facts.loc[facts["is_aggregate"], "rank"].isna().all()


def test_network_indicators_describe_the_product_not_the_reporter(published) -> None:
    world, _ = published
    facts = _read(world, "fact_table", "network_indicators")
    assert "reporter" not in facts.columns
    assert not facts.duplicated(["classification", "year", "flow", "product"]).any()
    assert facts["product"].str.len().eq(6).all()


def test_reference_datasets_do_not_link_codes_to_labels(published) -> None:
    """Un code porte des libellés différents selon la source : aucun lien code → libellé."""
    world, _ = published
    for name in ("product_reference", "country_reference"):
        metadata = _read(world, "metadata", name)
        assert metadata["label_for"].isna().all() or (metadata["label_for"] == "").all()


def test_labels_fall_back_to_the_code_without_reference(tmp_path: Path) -> None:
    """Sans référentiel publié, la publication aboutit : le libellé est alors le code."""
    world = build_serving_world(tmp_path, with_reference=False)
    result = publish_dashboard(world.tables, world.catalog, params=world.params, runtime=world.runtime)
    assert result["failures"] == {}, result["failures"]
    facts = _read(world, "fact_table", "vulnerability_scores")
    assert (facts["reporter_label"] == facts["reporter"]).all()
    assert (facts["product_label"] == facts["product"]).all()


def test_superset_tables_are_identical_with_and_without_datasets(published, tmp_path: Path) -> None:
    """Les jeux s'ajoutent : chaque table de Superset a les mêmes lignes qu'une publication sans jeux."""
    with_datasets, _ = published
    bare = build_serving_world(tmp_path)
    params = copy.deepcopy(bare.params)
    del params["DATASETS"]
    result = publish_dashboard(bare.tables, bare.catalog, params=params, runtime=bare.runtime)
    assert result["failures"] == {}, result["failures"]
    assert set(FLAT_TABLES) <= set(with_datasets.params["TABLES"])
    for table in with_datasets.params["TABLES"]:
        left, right = _read(with_datasets, table), _read(bare, table)
        assert list(left.columns) == list(right.columns), table
        order = list(left.columns)
        pd.testing.assert_frame_equal(
            left.sort_values(order).reset_index(drop=True),
            right.sort_values(order).reset_index(drop=True),
            check_dtype=True,
        )


# ──────────────────────────────────────────────────────────────────────
# Déclarations, générateur et exposition
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("profile", ["base", "cloud", "demo", "test"])
def test_datasets_are_well_declared_in_every_environment(profile: str, monkeypatch) -> None:
    from armature.kedro.config import load_parameters

    monkeypatch.setenv("TRADE_TEST_ROOT", "x")
    assert serving_dataset_errors(load_parameters(profile), {}) == []


def test_a_dataset_query_with_an_unknown_variable_is_reported() -> None:
    from armature.kedro.config import load_parameters

    parameters = copy.deepcopy(dict(load_parameters("base")))
    parameters["serving"] = copy.deepcopy(dict(parameters["serving"]))
    parameters["serving"]["DATASETS"]["partner_flows"]["SQL"] += "\n -- $nothing"
    parameters["serving"]["DATASET_SCOPE"] = {"PRODUCT_LEVEL": 6, "RECENT_YEARS": 0, "FLOW_YEARS": 1}
    errors = serving_dataset_errors(parameters, {})
    assert "DATASET_SCOPE.RECENT_YEARS: a positive integer is expected" in errors
    parameters["serving"]["DATASET_SCOPE"]["RECENT_YEARS"] = 5
    assert serving_dataset_errors(parameters, {}) == ["DATASETS.partner_flows.SQL: unknown variable $nothing"]


def test_method_rows_sql_reads_back_the_pivoted_columns() -> None:
    sql = method_rows_sql(["auto_sum", "mpi"], ["by_product", "by_reporter"], "t", keys=["year"], where="in_force")
    assert sql.count("UNION ALL BY NAME") == 1
    assert '"auto_sum_score_by_product" AS "score_by_product"' in sql
    assert '"mpi_rank_by_reporter" AS "rank_by_reporter"' in sql
    assert "WHERE (in_force)" in sql
    with pytest.raises(ValueError):
        method_rows_sql(["a; DROP"], ["by_product"], "t", keys=["year"])


def test_each_environment_exposes_its_own_serving_catalog() -> None:
    from armature.kedro.config import load_parameters

    assert EXPOSED_ENVIRONMENTS == ("cloud", "demo")
    assert EXPOSURE.targets == (("cloud", "cloud"), ("demo", "demo"))
    catalogs: Dict[str, object] = {}
    for environment in EXPOSED_ENVIRONMENTS:
        parameters = load_parameters(environment)
        (catalog,) = api_catalogs(parameters)
        catalogs[environment] = catalog
        assert catalog.name == catalog.database == parameters["serving"]["DBNAME"]
        assert catalog.secret == READER_SECRET
        assert list(catalog.schemas) == list(parameters["serving"]["DATASETS"])
    assert catalogs["cloud"].name == "serving" and catalogs["demo"].name == "demo_serving"
    assert catalogs["demo"].data_path.startswith("trade/demo/")
    assert not catalogs["cloud"].data_path.startswith("trade/demo/")


def test_the_exposure_blocks_of_the_platform_fragment_are_up_to_date() -> None:
    from armature.deploy.platform import fragment_errors, update_api_block
    from armature.kedro.config import load_parameters

    root = Path(__file__).resolve().parents[1]
    fragment = root / EXPOSURE.fragment
    for environment, marker in EXPOSURE.targets:
        stale = update_api_block(fragment, api_catalogs(load_parameters(environment)), check=True, environment=marker)
        assert stale is False, f"{environment}: run `uv run kedro trade api-fragment`"
    assert fragment_errors(fragment.parent) == []


def test_the_reader_role_is_the_one_the_api_connects_with() -> None:
    """Le secret du catalogue exposé est le mot de passe du rôle de lecture, jamais celui d'écriture."""
    import yaml

    root = Path(__file__).resolve().parents[1]
    project = yaml.safe_load((root / "deploy" / "platform" / "project.yaml").read_text(encoding="utf-8"))
    roles = {role["name"]: role for role in project["roles"]}
    assert roles["trade_reader"]["access"] == "read" and roles["trade_reader"]["passwordSecret"] == READER_SECRET
    for environment, declaration in project["environments"].items():
        for catalog in declaration["api"]["catalogs"].values():
            assert catalog["postgres"]["existingSecret"] == READER_SECRET
            assert catalog["database"] in {database["name"] for database in declaration["databases"]}
