"""Tests des helpers purs de l'étape de synthèse (``trade_analysis.steps.synthesis``).

Comportement figé, sans base : construction de la requête source (lecture des métriques),
et construction de la configuration méthodologique par surcharge. L'écriture
DuckLake et ``run_synthesis`` ne sont pas exercés ici.
"""

from __future__ import annotations

from datetime import timezone
import logging

import pytest
from armature.kedro.config import load_parameters

# L'étape importe ``dt_ducklake_manager`` en tête de module
pytest.importorskip("dt_ducklake_manager")

from trade_analysis.steps.synthesis import (  # noqa: E402
    build_source_query,
    load_synthesis_flows,
    synthesis_config_from_params,
    synthesis_requested,
    validate_flow_context,
)
from tradestat.trade.aggregation import SynthesisConfig  # noqa: E402

UTC = timezone.utc

# Chemin de la configuration de référence (exemple S-2.2)
# Bloc de paramètres de référence (environnement base)
REFERENCE = load_parameters("base")["synthesis"]


# ──────────────────────────────────────────────────────────────────────
# build_source_query (S-2.3)
# ──────────────────────────────────────────────────────────────────────

# Sources et filtres figés avec un filtre de flux écrit à la main : sans
# ``flow_codes``, la requête construite doit rester caractère pour caractère la même
_BASE_SOURCES = [
    {"SCHEMA": "indicators", "ALIAS": "p", "COLUMNS": ["HHI", "CDI2", "CDI3"]},
    {
        "SCHEMA": "network_indicators",
        "ALIAS": "n",
        "COLUMNS": ["WORLD_HHI", "CENTRALITY_RISK", "CLUSTERING_W"],
        "JOIN": {
            "ON": [
                "substr(lpad(CAST(p.\"product\" AS VARCHAR), 8, '0'), 1, 6) = lpad(CAST(n.\"product\" AS VARCHAR), 6, '0')",
                'CAST(substr(CAST(p."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) = n."year"',
            ],
            "WHERE": "n.\"classification\" = 'HS2022'",
        },
    },
]
_BASE_FILTERS = {
    "WHERE": "p.\"flow\" = 1 AND p.\"indicators\" = 'VALUE_IN_EUROS' AND p.\"freq\" = 'A'",
    "LAST_N_PERIODS": 5,
}

# Requête attendue sur l'exemple S-2.2 complet
_EXPECTED_QUERY = '''SELECT p.*, n."WORLD_HHI", n."CENTRALITY_RISK", n."CLUSTERING_W"
FROM "vulnerabilities"."indicators"."fact_table" AS p
LEFT JOIN "vulnerabilities"."network_indicators"."fact_table" AS n
  ON substr(lpad(CAST(p."product" AS VARCHAR), 8, \'0\'), 1, 6) = lpad(CAST(n."product" AS VARCHAR), 6, \'0\')
  AND CAST(substr(CAST(p."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) = n."year"
  AND n."classification" = \'HS2022\'
WHERE p."flow" = 1 AND p."indicators" = \'VALUE_IN_EUROS\' AND p."freq" = \'A\'
  AND p."TIME_PERIOD" IN (
    SELECT DISTINCT "TIME_PERIOD"
    FROM "vulnerabilities"."indicators"."fact_table"
    ORDER BY 1 DESC
    LIMIT 5
  )'''


@pytest.fixture
def synthesis_block() -> dict:
    """Bloc ``SYNTHESIS`` de la configuration de référence."""
    return REFERENCE["SYNTHESIS"]


def test_build_source_query_matches_s2_2() -> None:
    """Sans ``flow_codes``, la requête construite sur l'exemple S-2.2 est inchangée."""
    query = build_source_query(_BASE_SOURCES, _BASE_FILTERS, "vulnerabilities")
    assert query == _EXPECTED_QUERY


def test_build_source_query_with_flow_codes(synthesis_block: dict) -> None:
    """Configuration de référence : prédicat de flux généré et jointure réseau par flux."""
    query = build_source_query(
        synthesis_block["SOURCES"], synthesis_block["FILTERS"], "vulnerabilities", [1, 2]
    )
    lines = query.splitlines()
    where = lines.index(
        "WHERE p.\"indicators\" = 'VALUE_IN_EUROS' AND p.\"freq\" = 'A' AND p.\"reporter\" <> 'EU27_2020'"
    )
    assert lines[where + 1] == '  AND p."flow" IN (1, 2)'
    assert '  AND n."flow" = p."flow"' in lines
    assert 'p."flow" = 1' not in query
    # Avec flow_codes, seule la ligne du prédicat de flux s'ajoute à la requête
    without = build_source_query(synthesis_block["SOURCES"], synthesis_block["FILTERS"], "vulnerabilities")
    assert [line for line in lines if line != '  AND p."flow" IN (1, 2)'] == without.splitlines()


def test_synthesis_flows_require_flow_in_context(synthesis_block: dict) -> None:
    """Plusieurs sens : le flux doit être une clé de contexte, sinon échec explicite."""
    config = synthesis_config_from_params(synthesis_block["PARAMETERS"])
    assert load_synthesis_flows(synthesis_block, {}, config) == (("import", "export"), [1, 2])
    without_flow = SynthesisConfig(context_columns=("freq", "indicators", "TIME_PERIOD"))
    with pytest.raises(ValueError, match="context_columns"):
        validate_flow_context(without_flow, ("import", "export"))
    validate_flow_context(without_flow, ("import",))
    # Codes lus dans les paramètres partenaires, jamais en dur
    codes = load_synthesis_flows(synthesis_block, {"PARAMETERS": {"import_flow": 7, "export_flow": 8}}, config)[1]
    assert codes == [7, 8]
    # Les sens entrent dans l'empreinte de la synthèse
    assert synthesis_requested(config, flows=["import"]) != synthesis_requested(config, flows=["import", "export"])


def test_build_source_query_without_last_n_periods() -> None:
    """``LAST_N_PERIODS`` nul => aucune sous-requête sur les périodes."""
    filters = {**_BASE_FILTERS, "LAST_N_PERIODS": None}
    query = build_source_query(_BASE_SOURCES, filters, "vulnerabilities")
    assert "TIME_PERIOD\" IN (" not in query
    assert "SELECT DISTINCT" not in query
    assert query.splitlines()[-1] == (
        'WHERE p."flow" = 1 AND p."indicators" = \'VALUE_IN_EUROS\' AND p."freq" = \'A\''
    )


def test_build_source_query_grid_only() -> None:
    """Grille seule, sans filtre : projection ``p.*`` et aucune clause WHERE."""
    query = build_source_query(
        [{"SCHEMA": "indicators", "ALIAS": "p", "COLUMNS": ["HHI"]}],
        {},
        "cat",
    )
    assert query == (
        'SELECT p.*\n'
        'FROM "cat"."indicators"."fact_table" AS p'
    )


def test_build_source_query_rejects_empty_sources() -> None:
    """Sans source, la construction échoue explicitement."""
    with pytest.raises(ValueError, match="grille"):
        build_source_query([], {}, "cat")


def test_build_source_query_rejects_join_without_condition() -> None:
    """Une source jointe sans condition de jointure échoue explicitement."""
    sources = [
        {"SCHEMA": "indicators", "ALIAS": "p", "COLUMNS": ["HHI"]},
        {"SCHEMA": "network_indicators", "ALIAS": "n", "COLUMNS": ["SPOF"], "JOIN": {}},
    ]
    with pytest.raises(ValueError, match="jointure"):
        build_source_query(sources, {}, "cat")


# ──────────────────────────────────────────────────────────────────────
# synthesis_config_from_params
# ──────────────────────────────────────────────────────────────────────


def test_synthesis_config_from_params_defaults() -> None:
    """Sans surcharge (``None`` ou mapping vide) : configuration par défaut."""
    assert synthesis_config_from_params(None) == SynthesisConfig()
    assert synthesis_config_from_params({}) == SynthesisConfig()


def test_synthesis_config_from_params_coercions() -> None:
    """Listes -> tuples, paires imbriquées, ``methods`` -> ``MethodSpec``."""
    config = synthesis_config_from_params(
        {
            "context_columns": ["freq", "flow"],
            "metric_columns": ["HHI", "CDI2"],
            "levels": ["global"],
            "polarities": [["HHI", -1]],
            "bootstrap_methods": ["critic_sum"],
            "random_state": 7,
            # Méthode bootstrappée déclarée : la configuration refuse un bootstrap sur une
            # méthode absente
            "methods": [
                {"name": "mpi", "kind": "mpi"},
                {"name": "rk", "kind": "rank_mean", "levels": ["global"]},
                {"name": "critic_sum", "kind": "weighted",
                 "params": {"weighting": "critic", "aggregation": "weighted_sum"}},
            ],
        }
    )
    assert config.context_columns == ("freq", "flow")
    assert config.metric_columns == ("HHI", "CDI2")
    assert config.levels == ("global",)
    assert config.polarities == (("HHI", -1),)
    assert config.bootstrap_methods == ("critic_sum",)
    assert config.random_state == 7
    assert isinstance(config.methods, tuple) and len(config.methods) == 3
    assert config.methods[0].name == "mpi" and config.methods[0].kind == "mpi"
    assert config.methods[1].levels == ("global",)


def test_synthesis_config_from_params_unknown_key_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Une clé inconnue est ignorée avec un avertissement, sans lever."""
    with caplog.at_level(logging.WARNING, logger="scripts.compute_synthetic_scores"):
        config = synthesis_config_from_params({"levels": ["global"], "made_up": 1})
    assert config.levels == ("global",)
    assert "made_up" in caplog.text


def test_synthesis_config_from_params_on_reference_config() -> None:
    """La configuration de référence est acceptée intégralement (16 méthodes)."""
    parameters = REFERENCE["SYNTHESIS"]["PARAMETERS"]
    config = synthesis_config_from_params(parameters)
    assert [spec.name for spec in config.methods] == [
        "pareto",
        "pareto_global",
        "rank_mean",
        "entropy_sum",
        "critic_sum",
        "auto_sum",
        "auto_geo",
        "mpi",
        "topsis_critic",
        "vikor_critic",
        "bod",
        "whitened",
        "kantorovich",
        "smaa",
        "cone_quantile",
    ]
    assert config.metric_columns == (
        "HHI", "CDI2", "CDI3", "WORLD_HHI", "CENTRALITY_RISK", "CLUSTERING_W"
    )
    assert "flow" in config.context_columns
    assert config.winsorize_quantile is None
    assert config.methods[1].levels == ("global",)
    assert config.methods[12].metrics == ("HHI", "CDI2", "CDI3", "WORLD_HHI")


def test_read_source_metrics_casts_identifier_columns_to_text() -> None:
    """Les colonnes identifiantes entières deviennent du texte (cohabitation avec « ALL »)."""
    import duckdb

    from trade_analysis.steps.synthesis import read_source_metrics

    conn = duckdb.connect()
    query = "SELECT 28444190::BIGINT AS product, 'FR' AS reporter, 2022::BIGINT AS year"
    df = read_source_metrics(conn, query, ("reporter", "product", "absente"))
    assert df["product"].tolist() == ["28444190"]
    assert df["reporter"].tolist() == ["FR"]
    # Les autres colonnes gardent leur type ; les colonnes absentes sont ignorées
    assert str(df["year"].dtype) == "int64"
