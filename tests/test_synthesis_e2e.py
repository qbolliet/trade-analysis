"""Test de bout en bout de l'étape de synthèse (``trade_analysis.steps.synthesis``).

Contrairement à ``tests/test_synthesis_queries.py`` (helpers purs), ce module
exerce la partie « lecture -> run_synthesis -> écriture » (requête source, scores
et diagnostics d'ajustement) sur un
catalogue DuckLake temporaire (fixture ``synthesis_source_tables`` de
``tests/conftest.py``), sans ``DuckLakeConnector.from_postgres`` ni variable
d'environnement : ``run_from_connections`` est appelé directement sur la
connexion de la fixture. Marqué ``slow`` (calcul réel sur 240 cellules x 2
contextes, plusieurs méthodes).
"""

from __future__ import annotations

import pandas as pd
import pytest

# L'étape importe ``dt_ducklake_manager`` en tête de module
pytest.importorskip("dt_ducklake_manager")

from trade_analysis.steps.synthesis import build_source_query, run_from_connections  # noqa: E402
from tradestat.trade.aggregation import MethodSpec, SynthesisConfig  # noqa: E402
from tradestat.trade.aggregation.synthesis import score_columns  # noqa: E402


# ──────────────────────────────────────────────────────────────────────
# Configuration et requête source de test (S-2.2 / S-2.3, allégées)
# ──────────────────────────────────────────────────────────────────────

# Une méthode par famille de S-1.4 (pareto, rang, deux pondérées, MPI, TOPSIS,
# VIKOR, BoD) plus Kantorovitch (toujours sauté ici : `min_group_size=500` >
# `n_global=120`, ce qui exerce le chemin « méthode présente mais sautée »
# sans dépendre de `jax`). `min_group_size=3` abaisse le plancher global pour
# que les groupes `by_product` (4 lignes) soient effectivement scorés par les
# méthodes dont le défaut S-1.4 est <= 3 (pareto, rang, MPI, BoD) ; les
# méthodes à défaut 30 (pondérées, TOPSIS, VIKOR) y restent sautées, comme en
# production, et sont scorées à `by_reporter` (30) et `global` (120).
def _build_synthesis_config() -> SynthesisConfig:
    """Build the ``SynthesisConfig`` exercised by the end-to-end test."""
    return SynthesisConfig(
        metric_columns=(
            "HHI", "CDI2", "CDI3", "WORLD_HHI", "CENTRALITY_RISK", "CLUSTERING_W",
        ),
        levels=("by_product", "by_reporter", "global"),
        min_group_size=3,
        consensus=("borda", "copeland"),
        random_state=0,
        methods=(
            MethodSpec(
                name="pareto", kind="pareto",
                params={
                    "epsilon": 0.1, "epsilon_scale": "mad",
                    "reduce": {"threshold": 0.3}, "layers": True,
                },
            ),
            MethodSpec(name="rank_mean", kind="rank_mean"),
            MethodSpec(
                name="entropy_sum", kind="weighted",
                params={"weighting": "entropy", "aggregation": "weighted_sum"},
            ),
            MethodSpec(
                name="critic_sum", kind="weighted",
                params={
                    "weighting": "critic", "aggregation": "weighted_sum",
                    "weighting_params": {"method": "spearman", "scale": "mad"},
                },
            ),
            MethodSpec(name="mpi", kind="mpi"),
            MethodSpec(
                name="topsis_critic", kind="topsis",
                params={"weighting": "critic", "robust": True},
            ),
            MethodSpec(
                name="vikor_critic", kind="vikor",
                params={"weighting": "critic", "v": 0.5},
            ),
            MethodSpec(
                name="bod", kind="bod",
                params={"rho": 4.0, "restriction": "assurance_region"},
            ),
            MethodSpec(
                name="kantorovich", kind="kantorovich",
                metrics=("HHI", "CDI2", "CDI3", "WORLD_HHI"),
                params={
                    "epsilon": 0.1, "n_target": 4096, "fit_sample_size": 20_000,
                    "alpha": 0.05, "theta0_degrees": 60.0,
                    "conformal": "split", "alert": "projected",
                },
            ),
        ),
    )


# Requête source de test : jointure indicators/network_indicators de S-2.2, sans
# restriction de périodes (la fixture n'en écrit que deux), sur le flux 1 par défaut
def _build_query(catalog_alias: str, flow_codes=(1,)) -> str:
    """Build the S-2.3 source query joining the fixture's two schemas, flow by flow."""
    sources = [
        {"SCHEMA": "indicators", "ALIAS": "p", "COLUMNS": ["HHI", "CDI2", "CDI3"]},
        {
            "SCHEMA": "network_indicators",
            "ALIAS": "n",
            "COLUMNS": ["WORLD_HHI", "CENTRALITY_RISK", "CLUSTERING_W"],
            "JOIN": {
                "ON": [
                    'substr(p."product", 1, 6) = n."product"',
                    'CAST(substr(p."TIME_PERIOD", 1, 4) AS INTEGER) = n."year"',
                    'n."flow" = p."flow"',
                ],
                "WHERE": "n.\"classification\" = 'HS2022'",
            },
        },
    ]
    filters = {
        "WHERE": 'p."indicators" = \'VALUE_IN_EUROS\' AND p."freq" = \'A\'',
        "LAST_N_PERIODS": None,
    }
    return build_source_query(sources, filters, catalog_alias, list(flow_codes))


def _read_scores(conn, catalog_alias: str) -> pd.DataFrame:
    """Read back the whole ``synthesis`` fact table."""
    from statflows.storage.ducklake.tables import FACT_TABLE

    return conn.execute(
        f'SELECT * FROM "{catalog_alias}"."synthesis"."{FACT_TABLE}"'
    ).df()


# ──────────────────────────────────────────────────────────────────────
# Test de bout en bout
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.slow
def test_synthesis_run_from_connections_end_to_end(synthesis_source_tables) -> None:
    """Lecture -> run_synthesis -> écriture, relecture, puis upsert idempotent."""
    conn = synthesis_source_tables.conn
    catalog_alias = synthesis_source_tables.catalog_alias
    n_reporters = len(synthesis_source_tables.reporters)
    n_products = len(synthesis_source_tables.products)
    n_periods = len(synthesis_source_tables.periods)

    config = _build_synthesis_config()
    query = _build_query(catalog_alias)

    reports, failures, created_any, n_contexts = run_from_connections(
        conn,
        conn,
        query,
        config,
        catalog_alias=catalog_alias,
        result_schema="synthesis",
        diagnostics_schema="synthesis_diagnostics",
        log_artifacts=False,
    )

    # Aucun contexte en échec, un contexte par période
    assert failures == {}
    assert n_contexts == n_periods
    assert len(reports) == n_periods
    assert created_any is True
    assert sum(report.n_cells for report in reports) == (
        n_periods * n_reporters * n_products
    )

    df_scores = _read_scores(conn, catalog_alias)

    # Colonnes de la table des scores (S-2.4)
    assert set(score_columns(config)) == set(df_scores.columns)

    # Clé primaire unique (S-2.4)
    scores_keys = [
        *config.context_columns, config.reporter_col, config.product_col, "method",
    ]
    assert not df_scores.duplicated(subset=scores_keys).any()

    # Chaque méthode configurée (et chaque pseudo-méthode de consensus) est présente
    expected_methods = {spec.name for spec in config.methods} | {
        f"consensus_{rule}" for rule in config.consensus
    }
    assert set(df_scores["method"].unique()) == expected_methods

    # Tailles de groupe : la grille de la fixture est complète (aucune valeur
    # manquante), donc `n_*` vaut la taille du groupe pour toute méthode,
    # sautée ou non (D-15/D-16 : `n` est renseigné avant le test de saut)
    assert (df_scores["n_by_product"] == n_reporters).all()
    assert (df_scores["n_by_reporter"] == n_products).all()
    assert (df_scores["n_global"] == n_reporters * n_products).all()

    # Ré-exécution : upsert idempotent, aucune ligne créée ni perdue
    reports2, failures2, created_any2, n_contexts2 = run_from_connections(
        conn,
        conn,
        query,
        config,
        catalog_alias=catalog_alias,
        result_schema="synthesis",
        diagnostics_schema="synthesis_diagnostics",
        log_artifacts=False,
    )
    assert failures2 == {}
    assert n_contexts2 == n_periods
    assert created_any2 is False

    df_scores_again = _read_scores(conn, catalog_alias)
    left = df_scores.sort_values(scores_keys).reset_index(drop=True)
    right = df_scores_again.sort_values(scores_keys).reset_index(drop=True)
    pd.testing.assert_frame_equal(left, right, check_dtype=False)


@pytest.mark.slow
def test_synthesis_two_flows_never_compared_together(synthesis_source_tables) -> None:
    """Import et export : contextes distincts, ligne export jointe au réseau du flux 2."""
    from trade_analysis.steps.synthesis import read_source_metrics

    conn = synthesis_source_tables.conn
    catalog_alias = synthesis_source_tables.catalog_alias
    n_reporters = len(synthesis_source_tables.reporters)
    n_products = len(synthesis_source_tables.products)
    n_periods = len(synthesis_source_tables.periods)
    query = _build_query(catalog_alias, flow_codes=(1, 2))

    # Jointure réseau par flux : une ligne par cellule, valeur réseau du même sens
    source = read_source_metrics(conn, query)
    assert len(source) == 2 * n_periods * n_reporters * n_products
    network = conn.execute(
        f'SELECT * FROM "{catalog_alias}"."network_indicators"."fact_table"'
    ).df()
    export_row = source[source["flow"] == 2].iloc[0]
    expected = network[
        (network["flow"] == 2)
        & (network["product"] == str(export_row["product"])[:6])
        & (network["year"] == int(str(export_row["TIME_PERIOD"])[:4]))
    ]["WORLD_HHI"]
    assert export_row["WORLD_HHI"] == pytest.approx(float(expected.iloc[0]))

    config = _build_synthesis_config()
    reports, failures, _, n_contexts = run_from_connections(
        conn, conn, query, config, catalog_alias=catalog_alias,
        result_schema="synthesis", diagnostics_schema="synthesis_diagnostics",
        log_artifacts=False,
    )
    assert failures == {} and n_contexts == 2 * n_periods
    df_scores = _read_scores(conn, catalog_alias)
    assert set(df_scores["flow"].astype(int)) == {1, 2}
    # Groupe global = cellules d'un seul flux : l'import n'est jamais classé contre l'export
    assert (df_scores["n_global"] == n_reporters * n_products).all()
    for _, group in df_scores[df_scores["method"] == "rank_mean"].groupby(
        list(config.context_columns)
    ):
        assert group["rank_global"].min() == 1.0
        assert group["rank_global"].max() <= n_reporters * n_products


# ──────────────────────────────────────────────────────────────────────
# Millésimes de nomenclature : contextes et jointure réseau (configuration réelle)
# ──────────────────────────────────────────────────────────────────────

# Référentiel restreint de la fixture et valeurs réseau distinctes par millésime x année
_HS = {"HS2017": 2017, "HS2022": 2022}
_NETWORK_HHI = {("HS2017", 2019): 0.11, ("HS2017", 2023): 0.22, ("HS2022", 2023): 0.33}
_REPORTERS = [f"R{i:02d}" for i in range(6)]
_PRODUCTS = [854110, 10121, 854140, 300490]


def _vintage_world(conn, alias: str) -> None:
    """Partenaires : 2019 en vigueur (HS2017), 2023 en vigueur (HS2022) et historique (HS2017)."""
    import numpy as np
    from statflows.storage.ducklake.tables import write_dataframe

    rng = np.random.default_rng(11)
    rows = []
    for period, classification, in_force in (
        ("2019", "HS2017", True), ("2023", "HS2022", True), ("2023", "HS2017", False)
    ):
        for reporter in _REPORTERS:
            for product in _PRODUCTS:
                hhi, cdi2, cdi3 = rng.uniform(0, 1, 3)
                rows.append(
                    {"classification": classification, "freq": "A", "reporter": reporter,
                     "product": product, "flow": 1, "indicators": "VALUE_IN_EUROS",
                     "TIME_PERIOD": period, "HHI": hhi, "CDI2": cdi2, "CDI3": cdi3,
                     "hs_vintage": classification, "in_force": in_force, "is_provisional": False}
                )
    write_dataframe(
        conn, pd.DataFrame(rows),
        ["classification", "freq", "reporter", "product", "flow", "indicators", "TIME_PERIOD"],
        catalog_alias=alias, schema="indicators",
    )
    network = [
        {"classification": classification, "product": str(product).zfill(6), "year": year,
         "flow": 1, "WORLD_HHI": hhi, "CENTRALITY_RISK": 1.0 + hhi, "CLUSTERING_W": 0.5}
        for (classification, year), hhi in _NETWORK_HHI.items()
        for product in _PRODUCTS
    ]
    write_dataframe(
        conn, pd.DataFrame(network), ["classification", "product", "year", "flow"],
        catalog_alias=alias, schema="network_indicators",
    )
    from trade_analysis.config import nomenclature_macros_sql

    for statement in nomenclature_macros_sql(_HS):
        conn.execute(statement)


def _real_query(alias: str, vintages: str) -> str:
    """Requête source de la configuration réelle (SOURCES et JOIN des paramètres synthesis)."""
    from tests.conftest import serving_configs

    block = serving_configs("base")["synthesis"]["SYNTHESIS"]
    filters = {"WHERE": block["FILTERS"]["WHERE"], "LAST_N_PERIODS": None}
    return build_source_query(block["SOURCES"], filters, alias, [1], vintages)


@pytest.mark.slow
@pytest.mark.parametrize("vintages", ["in_force", "all"])
def test_synthesis_vintages_contexts_and_network_join(ducklake_conn, vintages: str) -> None:
    from trade_analysis.steps.synthesis import read_source_metrics

    conn, alias = ducklake_conn
    _vintage_world(conn, alias)
    source = read_source_metrics(conn, _real_query(alias, vintages))

    # Jointure réseau au millésime de chaque ligne : une ligne 2019 lit HS2017
    # (jamais HS2022), une ligne 2023 historique lit HS2017 2023
    year = source["TIME_PERIOD"].str[:4].astype(int)
    expected = [
        _NETWORK_HHI[(vintage, y)] for vintage, y in zip(source["hs_vintage"], year)
    ]
    assert source["WORLD_HHI"].tolist() == pytest.approx(expected)
    assert (source.loc[year == 2019, "WORLD_HHI"] == _NETWORK_HHI[("HS2017", 2019)]).all()

    config = SynthesisConfig(
        context_columns=("hs_vintage", "freq", "flow", "indicators", "TIME_PERIOD"),
        metric_columns=("HHI", "CDI2", "CDI3", "WORLD_HHI", "CENTRALITY_RISK"),
        levels=("by_reporter", "global"),
        min_group_size=3,
        consensus=(),
        methods=(MethodSpec(name="rank_mean", kind="rank_mean"),),
    )
    _, failures, _, n_contexts = run_from_connections(
        conn, conn, _real_query(alias, vintages), config, catalog_alias=alias,
        result_schema="synthesis", diagnostics_schema="synthesis_diagnostics",
        log_artifacts=False,
    )
    assert failures == {}
    df_scores = _read_scores(conn, alias)
    contexts = set(zip(df_scores["hs_vintage"], df_scores["TIME_PERIOD"].astype(str)))
    if vintages == "in_force":
        # Contextes en vigueur seulement
        assert source["in_force"].all()
        assert contexts == {("HS2017", "2019"), ("HS2022", "2023")}
    else:
        # Un contexte par millésime et par période, jamais mélangés
        assert contexts == {("HS2017", "2019"), ("HS2022", "2023"), ("HS2017", "2023")}
    assert n_contexts == len(contexts)
    # Groupe global = cellules d'un seul millésime
    assert (df_scores["n_global"] == len(_REPORTERS) * len(_PRODUCTS)).all()
