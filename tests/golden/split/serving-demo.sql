-- Serving SQL rendered for the environment 'demo' (no connection).
-- prelude: nomenclature macros
CREATE OR REPLACE TEMP MACRO product_code(p) AS CASE WHEN regexp_full_match(CAST(p AS VARCHAR), '[0-9]+') AND length(CAST(p AS VARCHAR)) % 2 = 1 THEN '0' || CAST(p AS VARCHAR) ELSE CAST(p AS VARCHAR) END
CREATE OR REPLACE TEMP MACRO vintage_in_force(y) AS CASE WHEN CAST(y AS INTEGER) >= 2022 THEN 'HS2022' WHEN CAST(y AS INTEGER) >= 2017 THEN 'HS2017' WHEN CAST(y AS INTEGER) >= 2012 THEN 'HS2012' WHEN CAST(y AS INTEGER) >= 2007 THEN 'HS2007' WHEN CAST(y AS INTEGER) >= 2002 THEN 'HS2002' WHEN CAST(y AS INTEGER) >= 1996 THEN 'HS1996' WHEN CAST(y AS INTEGER) >= 1988 THEN 'HS1992' END
CREATE OR REPLACE TEMP MACRO classification_of(p, y) AS CASE WHEN length(product_code(p)) = 8 THEN 'CN' || CAST(CAST(y AS INTEGER) AS VARCHAR) ELSE vintage_in_force(y) END
CREATE OR REPLACE TEMP MACRO hs_vintage_of(c, y) AS CASE WHEN starts_with(CAST(c AS VARCHAR), 'CN') THEN vintage_in_force(y) ELSE CAST(c AS VARCHAR) END
-- table: cell_scores | partitioned: True | sort_by: year, reporter, product
WITH grid AS (
  SELECT
    CAST(p."classification" AS VARCHAR) AS classification,
    CAST(p."hs_vintage" AS VARCHAR) AS hs_vintage,
    CAST(p."in_force" AS BOOLEAN) AS in_force,
    CAST(p."freq" AS VARCHAR) AS freq,
    CAST(p."flow" AS VARCHAR) AS flow,
    CAST(p."indicators" AS VARCHAR) AS indicators,
    CAST(p."TIME_PERIOD" AS VARCHAR) AS time_period,
    CAST(substr(CAST(p."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS year,
    CAST(p."reporter" AS VARCHAR) AS reporter,
    product_code(p."product") AS product,
    CAST(p."HHI" AS DOUBLE) AS "HHI",
    CAST(p."CDI2" AS DOUBLE) AS "CDI2",
    CAST(p."CDI3" AS DOUBLE) AS "CDI3",
    CAST(p."HHI_ALERT" AS BOOLEAN) AS "HHI_ALERT",
    CAST(p."CDI2_ALERT" AS BOOLEAN) AS "CDI2_ALERT",
    CAST(p."CDI3_ALERT" AS BOOLEAN) AS "CDI3_ALERT"
  FROM vulnerabilities."demo_indicators"."fact_table" AS p
  WHERE CAST(p."indicators" AS VARCHAR) = 'VALUE_IN_EUROS' AND CAST(p."freq" AS VARCHAR) = 'A'
),
net AS (
  SELECT
    CAST(n."classification" AS VARCHAR) AS classification,
    lpad(CAST(n."product" AS VARCHAR), 6, '0') AS hs6,
    CAST(n."year" AS INTEGER) AS year,
    CAST(n."flow" AS VARCHAR) AS flow,
    CAST(n."WORLD_HHI" AS DOUBLE) AS "WORLD_HHI",
    CAST(n."CENTRALITY_RISK" AS DOUBLE) AS "CENTRALITY_RISK",
    CAST(n."CLUSTERING_W" AS DOUBLE) AS "CLUSTERING_W",
    CAST(n."SPOF" AS DOUBLE) AS "SPOF",
    CAST(n."WORLD_HHI_ALERT" AS BOOLEAN) AS "WORLD_HHI_ALERT",
    CAST(n."CENTRALITY_RISK_ALERT" AS BOOLEAN) AS "CENTRALITY_RISK_ALERT",
    CAST(n."CLUSTERING_W_ALERT" AS BOOLEAN) AS "CLUSTERING_W_ALERT",
    CAST(n."SPOF_ALERT" AS BOOLEAN) AS "SPOF_ALERT"
  FROM vulnerabilities."demo_network_indicators"."fact_table" AS n
),
synthesis_levels AS (
  -- Rangs par pays restreints au niveau de nomenclature du produit (longueur du
  -- code) : ordre de chaque méthode conservé, rangs renumérotés, ex aequo au rang
  -- moyen comme dans la synthèse ; NULL sans rang par pays
  SELECT
    s.*,
    s."score_by_reporter" AS "score_by_reporter_level",
    CASE WHEN s."rank_by_reporter" IS NOT NULL THEN
      rank() OVER (PARTITION BY s."hs_vintage", s."freq", s."flow", s."indicators",
                                s."TIME_PERIOD", s."reporter", s."method",
                                length(product_code(s."product"))
                   ORDER BY s."rank_by_reporter")
      + (count(*) OVER (PARTITION BY s."hs_vintage", s."freq", s."flow",
                                     s."indicators", s."TIME_PERIOD", s."reporter",
                                     s."method", length(product_code(s."product")),
                                     s."rank_by_reporter") - 1) / 2
    END AS "rank_by_reporter_level",
    count(s."rank_by_reporter") OVER (
      PARTITION BY s."hs_vintage", s."freq", s."flow", s."indicators",
                   s."TIME_PERIOD", s."reporter", s."method",
                   length(product_code(s."product"))
    ) AS "n_by_reporter_level"
  FROM vulnerabilities."demo_synthesis"."fact_table" AS s
),
scores AS (
  SELECT
    CAST(s."hs_vintage" AS VARCHAR) AS hs_vintage,
    CAST(s."freq" AS VARCHAR) AS freq,
    CAST(s."flow" AS VARCHAR) AS flow,
    CAST(s."indicators" AS VARCHAR) AS indicators,
    CAST(s."TIME_PERIOD" AS VARCHAR) AS time_period,
    CAST(s."reporter" AS VARCHAR) AS reporter,
    product_code(s."product") AS product,
    max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_reporter" END) AS "consensus_borda_score_by_reporter",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_reporter" END) AS "consensus_borda_rank_by_reporter",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_product" END) AS "consensus_borda_score_by_product",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_product" END) AS "consensus_borda_rank_by_product",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_reporter_level" END) AS "consensus_borda_score_by_reporter_level",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_reporter_level" END) AS "consensus_borda_rank_by_reporter_level",
max(CASE WHEN s."method" = 'auto_sum' THEN s."score_by_reporter" END) AS "auto_sum_score_by_reporter",
max(CASE WHEN s."method" = 'auto_sum' THEN s."rank_by_reporter" END) AS "auto_sum_rank_by_reporter",
max(CASE WHEN s."method" = 'auto_sum' THEN s."score_by_product" END) AS "auto_sum_score_by_product",
max(CASE WHEN s."method" = 'auto_sum' THEN s."rank_by_product" END) AS "auto_sum_rank_by_product",
max(CASE WHEN s."method" = 'auto_sum' THEN s."score_by_reporter_level" END) AS "auto_sum_score_by_reporter_level",
max(CASE WHEN s."method" = 'auto_sum' THEN s."rank_by_reporter_level" END) AS "auto_sum_rank_by_reporter_level",
max(CASE WHEN s."method" = 'critic_sum' THEN s."score_by_reporter" END) AS "critic_sum_score_by_reporter",
max(CASE WHEN s."method" = 'critic_sum' THEN s."rank_by_reporter" END) AS "critic_sum_rank_by_reporter",
max(CASE WHEN s."method" = 'critic_sum' THEN s."score_by_product" END) AS "critic_sum_score_by_product",
max(CASE WHEN s."method" = 'critic_sum' THEN s."rank_by_product" END) AS "critic_sum_rank_by_product",
max(CASE WHEN s."method" = 'critic_sum' THEN s."score_by_reporter_level" END) AS "critic_sum_score_by_reporter_level",
max(CASE WHEN s."method" = 'critic_sum' THEN s."rank_by_reporter_level" END) AS "critic_sum_rank_by_reporter_level",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_reporter" END) AS "primary_score_by_reporter",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_reporter" END) AS "primary_rank_by_reporter",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."n_by_reporter" END) AS "primary_n_by_reporter",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_product" END) AS "primary_score_by_product",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_product" END) AS "primary_rank_by_product",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."n_by_product" END) AS "primary_n_by_product",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."score_by_reporter_level" END) AS "primary_score_by_reporter_level",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."rank_by_reporter_level" END) AS "primary_rank_by_reporter_level",
max(CASE WHEN s."method" = 'consensus_borda' THEN s."n_by_reporter_level" END) AS "primary_n_by_reporter_level",
    count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) AS "n_methods_by_reporter",
CASE WHEN count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN min(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_min_by_reporter",
CASE WHEN count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN max(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_max_by_reporter",
CASE WHEN count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q25_by_reporter",
CASE WHEN count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q75_by_reporter",
CASE WHEN count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) - quantile_cont(s."rank_by_reporter", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_spread_by_reporter",
count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) AS "n_methods_by_product",
CASE WHEN count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN min(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_min_by_product",
CASE WHEN count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN max(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_max_by_product",
CASE WHEN count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_product", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q25_by_product",
CASE WHEN count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_product", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q75_by_product",
CASE WHEN count(s."rank_by_product") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_product", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) - quantile_cont(s."rank_by_product", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_spread_by_product",
count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) AS "n_methods_by_reporter_level",
CASE WHEN count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN min(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_min_by_reporter_level",
CASE WHEN count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN max(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_max_by_reporter_level",
CASE WHEN count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter_level", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q25_by_reporter_level",
CASE WHEN count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter_level", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_q75_by_reporter_level",
CASE WHEN count(s."rank_by_reporter_level") FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) >= 2 THEN quantile_cont(s."rank_by_reporter_level", 0.75) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) - quantile_cont(s."rank_by_reporter_level", 0.25) FILTER (WHERE s."method" IN ('auto_sum', 'auto_geo', 'critic_sum', 'entropy_sum', 'topsis_critic', 'vikor_critic', 'whitened', 'mpi', 'rank_mean', 'bod')) END AS "rank_spread_by_reporter_level"
  FROM synthesis_levels AS s
  GROUP BY ALL
),
trade_raw AS (
  SELECT
    CAST(substr(CAST(c."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS year,
    CAST(c."reporter" AS VARCHAR) AS reporter,
    product_code(c."product") AS product,
    CAST(c."flow" AS VARCHAR) AS flow,
    CAST(c."partner" AS VARCHAR) AS partner,
    max(CASE WHEN CAST(c."indicators" AS VARCHAR) = 'VALUE_IN_EUROS'
             THEN CAST(c."OBS_VALUE" AS DOUBLE) END) AS value_eur,
    max(CASE WHEN CAST(c."indicators" AS VARCHAR) = 'QUANTITY_IN_100KG'
             THEN CAST(c."OBS_VALUE" AS DOUBLE) END) AS quantity_100kg
  FROM eurostat."DS_045409"."fact_table" AS c
  WHERE CAST(c."indicators" AS VARCHAR) IN ('VALUE_IN_EUROS', 'QUANTITY_IN_100KG') AND CAST(c."freq" AS VARCHAR) = 'A' AND CAST(c."partner" AS VARCHAR) IN ('WORLD', 'EXT_EU27_2020')
  GROUP BY ALL
),
trade AS (
  -- Premier agrégat total disponible (WORLD, sinon extra-UE pour l'Union)
  SELECT year, reporter, product, flow,
         arg_min(value_eur, CASE partner WHEN 'WORLD' THEN 0 WHEN 'EXT_EU27_2020' THEN 1 END) AS value_eur,
         arg_min(quantity_100kg, CASE partner WHEN 'WORLD' THEN 0 WHEN 'EXT_EU27_2020' THEN 1 END) AS quantity_raw
  FROM trade_raw
  GROUP BY ALL
),
trade_totals AS (
  -- Quantité nulle pour une valeur positive : quantité non déclarée, pas un flux nul
  SELECT year, reporter, product, flow, value_eur,
         CASE WHEN quantity_raw = 0 AND value_eur > 0 THEN NULL
              ELSE quantity_raw END AS quantity_100kg
  FROM trade
),
product_labels AS (
  SELECT code, arg_max(label, classification) AS label
  FROM eurostat."reference_products"."fact_table"
  GROUP BY code
),
reporter_labels AS (
  SELECT code, first(label) AS label
  FROM eurostat."reference_reporters"."fact_table"
  GROUP BY code
),
cells AS (
  SELECT
    g.classification, g.hs_vintage, g.in_force,
    g.year, g.time_period, g.freq, g.flow, CASE g.flow WHEN '1' THEN 'Import' WHEN '2' THEN 'Export' ELSE g.flow END AS flow_label, g.indicators,
    g.reporter, rl.label AS reporter_label,
    CASE WHEN rl.label IS NULL THEN g.reporter
         ELSE g.reporter || ' — ' || rl.label END AS reporter_display,
    g.product, pl.label AS product_label, length(g.product) AS product_level,
    CASE length(g.product) WHEN 2 THEN 'SH2' WHEN 4 THEN 'SH4' WHEN 6 THEN 'SH6' WHEN 8 THEN 'NC8' ELSE CAST(length(g.product) AS VARCHAR) END AS product_level_label,
    CASE WHEN pl.label IS NULL THEN g.product
         ELSE g.product || ' — ' || pl.label END AS product_display,
    tr.value_eur AS trade_value_eur, tr.quantity_100kg AS trade_quantity_100kg,
    g."HHI", g."CDI2", g."CDI3",
    net."WORLD_HHI", net."CENTRALITY_RISK", net."CLUSTERING_W", net."SPOF",
    g."HHI_ALERT", g."CDI2_ALERT", g."CDI3_ALERT",
    net."WORLD_HHI_ALERT", net."CENTRALITY_RISK_ALERT", net."CLUSTERING_W_ALERT",
    net."SPOF_ALERT",
    sc.* EXCLUDE (hs_vintage, freq, flow, indicators, time_period, reporter, product)
  FROM grid AS g
  LEFT JOIN net
    ON net.classification = g.hs_vintage
   AND net.hs6 = substr(g.product, 1, 6)
   AND length(g.product) >= 6
   AND net.year = g.year
   AND net.flow = g.flow
  LEFT JOIN scores AS sc
    ON sc.hs_vintage = g.hs_vintage
   AND sc.freq = g.freq AND sc.flow = g.flow AND sc.indicators = g.indicators
   AND sc.time_period = g.time_period AND sc.reporter = g.reporter
   AND sc.product = g.product
  LEFT JOIN trade_totals AS tr
    ON g.in_force
   AND tr.year = g.year AND tr.reporter = g.reporter AND tr.product = g.product
   AND tr.flow = g.flow
  LEFT JOIN product_labels AS pl ON pl.code = g.product
  LEFT JOIN reporter_labels AS rl ON rl.code = g.reporter
)
SELECT *, ("HHI" - min("HHI") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("HHI") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("HHI") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "HHI_norm",
("CDI2" - min("CDI2") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("CDI2") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("CDI2") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "CDI2_norm",
("CDI3" - min("CDI3") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("CDI3") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("CDI3") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "CDI3_norm",
("WORLD_HHI" - min("WORLD_HHI") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("WORLD_HHI") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("WORLD_HHI") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "WORLD_HHI_norm",
("CENTRALITY_RISK" - min("CENTRALITY_RISK") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("CENTRALITY_RISK") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("CENTRALITY_RISK") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "CENTRALITY_RISK_norm",
("CLUSTERING_W" - min("CLUSTERING_W") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("CLUSTERING_W") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("CLUSTERING_W") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "CLUSTERING_W_norm",
("SPOF" - min("SPOF") OVER (PARTITION BY "hs_vintage", "flow", "year")) / NULLIF(max("SPOF") OVER (PARTITION BY "hs_vintage", "flow", "year") - min("SPOF") OVER (PARTITION BY "hs_vintage", "flow", "year"), 0) AS "SPOF_norm"
FROM cells
-- table: coherence_metrics | partitioned: False | sort_by: 
WITH d AS (
  SELECT *, CAST(substr(CAST("TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS _year
  FROM vulnerabilities."demo_synthesis_diagnostics"."fact_table"
)
SELECT
  CASE WHEN CAST(d."product" AS VARCHAR) = 'ALL' THEN CAST(d."hs_vintage" AS VARCHAR)
       WHEN CAST(d."hs_vintage" AS VARCHAR) = vintage_in_force(d._year)
       THEN classification_of(d."product", d._year)
       ELSE CAST(d."hs_vintage" AS VARCHAR) END AS classification,
  CAST(d."hs_vintage" AS VARCHAR) AS hs_vintage,
  d._year AS year,
  CAST(d."TIME_PERIOD" AS VARCHAR) AS time_period,
  CAST(d."freq" AS VARCHAR) AS freq,
  CAST(d."flow" AS VARCHAR) AS flow,
  CAST(d."indicators" AS VARCHAR) AS indicators,
  CAST(d."product_level" AS INTEGER) AS product_level,
  CAST(d."level" AS VARCHAR) AS level,
  NULLIF(CAST(d."reporter" AS VARCHAR), 'ALL') AS reporter,
  CASE WHEN CAST(d."product" AS VARCHAR) = 'ALL' THEN NULL
       ELSE product_code(d."product") END AS product,
  CAST(d."statistic" AS VARCHAR) AS statistic,
  NULLIF(CAST(d."item_a" AS VARCHAR), '') AS metric_a,
  NULLIF(CAST(d."item_b" AS VARCHAR), '') AS metric_b,
  CAST(d."value" AS DOUBLE) AS value,
  CAST(d."n" AS INTEGER) AS n
FROM d
WHERE CAST(d."family" AS VARCHAR) = 'metrics'
-- table: coherence_methods | partitioned: False | sort_by: 
WITH d AS (
  SELECT *, CAST(substr(CAST("TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS _year
  FROM vulnerabilities."demo_synthesis_diagnostics"."fact_table"
)
SELECT
  CASE WHEN CAST(d."product" AS VARCHAR) = 'ALL' THEN CAST(d."hs_vintage" AS VARCHAR)
       WHEN CAST(d."hs_vintage" AS VARCHAR) = vintage_in_force(d._year)
       THEN classification_of(d."product", d._year)
       ELSE CAST(d."hs_vintage" AS VARCHAR) END AS classification,
  CAST(d."hs_vintage" AS VARCHAR) AS hs_vintage,
  d._year AS year,
  CAST(d."TIME_PERIOD" AS VARCHAR) AS time_period,
  CAST(d."freq" AS VARCHAR) AS freq,
  CAST(d."flow" AS VARCHAR) AS flow,
  CAST(d."indicators" AS VARCHAR) AS indicators,
  CAST(d."product_level" AS INTEGER) AS product_level,
  CAST(d."level" AS VARCHAR) AS level,
  NULLIF(CAST(d."reporter" AS VARCHAR), 'ALL') AS reporter,
  CASE WHEN CAST(d."product" AS VARCHAR) = 'ALL' THEN NULL
       ELSE product_code(d."product") END AS product,
  CAST(d."statistic" AS VARCHAR) AS statistic,
  NULLIF(CAST(d."item_a" AS VARCHAR), '') AS method_a,
  NULLIF(CAST(d."item_b" AS VARCHAR), '') AS method_b,
  CAST(d."value" AS DOUBLE) AS value,
  CAST(d."n" AS INTEGER) AS n
FROM d
WHERE CAST(d."family" AS VARCHAR) = 'methods'
-- table: flows | partitioned: True | sort_by: year, product, reporter
WITH f_raw AS (
  SELECT
    CAST(substr(CAST(c."TIME_PERIOD" AS VARCHAR), 1, 4) AS INTEGER) AS year,
    CAST(c."reporter" AS VARCHAR) AS reporter,
    product_code(c."product") AS product,
    CAST(c."flow" AS VARCHAR) AS flow,
    CAST(c."partner" AS VARCHAR) AS partner,
    max(CASE WHEN CAST(c."indicators" AS VARCHAR) = 'VALUE_IN_EUROS'
             THEN CAST(c."OBS_VALUE" AS DOUBLE) END) AS value_eur,
    max(CASE WHEN CAST(c."indicators" AS VARCHAR) = 'QUANTITY_IN_100KG'
             THEN CAST(c."OBS_VALUE" AS DOUBLE) END) AS quantity_100kg
  FROM eurostat."DS_045409"."fact_table" AS c
  WHERE CAST(c."indicators" AS VARCHAR) IN ('VALUE_IN_EUROS', 'QUANTITY_IN_100KG') AND CAST(c."freq" AS VARCHAR) = 'A'
  GROUP BY ALL
),
f AS (
  SELECT year, reporter, product, flow, partner, value_eur,
         CASE WHEN quantity_100kg = 0 AND value_eur > 0 THEN NULL
              ELSE quantity_100kg END AS quantity_100kg
  FROM f_raw
  -- Ligne de quantité sans valeur : hors du périmètre en valeur des tables de service
  WHERE value_eur IS NOT NULL
),
world AS (
  -- Premier agrégat total disponible (WORLD, sinon extra-UE pour l'Union)
  SELECT year, reporter, product, flow,
         arg_min(value_eur, CASE partner WHEN 'WORLD' THEN 0 WHEN 'EXT_EU27_2020' THEN 1 END) AS world_value
  FROM f
  WHERE partner IN ('WORLD', 'EXT_EU27_2020')
  GROUP BY ALL
),
ranked AS (
  SELECT f.*,
         CAST(rank() OVER (PARTITION BY year, reporter, product, flow
                           ORDER BY value_eur DESC NULLS LAST) AS INTEGER) AS rank,
         FALSE AS is_aggregate
  FROM f
  WHERE (partner NOT IN ('WORLD', 'QW', 'EXT_EU') AND strpos(partner, '_') = 0)
  QUALIFY rank() OVER (PARTITION BY year, reporter, product, flow
                       ORDER BY value_eur DESC NULLS LAST) <= 12
),
aggregates AS (
  SELECT f.*, CAST(NULL AS INTEGER) AS rank, TRUE AS is_aggregate
  FROM f
  WHERE partner IN ('WORLD', 'EXT_EU') OR partner IN ('WORLD', 'EXT_EU27_2020')
),
partner_labels AS (
  SELECT code, first(label) AS label FROM eurostat."reference_partners"."fact_table" GROUP BY code
),
reporter_labels AS (
  SELECT code, first(label) AS label FROM eurostat."reference_reporters"."fact_table" GROUP BY code
),
product_labels AS (
  SELECT code, arg_max(label, classification) AS label
  FROM eurostat."reference_products"."fact_table"
  GROUP BY code
)
SELECT
  classification_of(r.product, r.year) AS classification,
  vintage_in_force(r.year) AS hs_vintage,
  r.year, r.reporter, rl.label AS reporter_label,
  r.product, pl.label AS product_label, length(r.product) AS product_level,
  r.flow, r.partner, ptl.label AS partner_label, r.is_aggregate,
  r.value_eur, r.quantity_100kg, r.value_eur / NULLIF(w.world_value, 0) AS share,
  r.rank
FROM (SELECT * FROM ranked UNION ALL BY NAME SELECT * FROM aggregates) AS r
LEFT JOIN world AS w
  ON w.year = r.year AND w.reporter = r.reporter AND w.product = r.product
 AND w.flow = r.flow
LEFT JOIN partner_labels AS ptl ON ptl.code = r.partner
LEFT JOIN reporter_labels AS rl ON rl.code = r.reporter
LEFT JOIN product_labels AS pl ON pl.code = r.product
-- table: products | partitioned: False | sort_by: 
SELECT 'eurostat' AS source, classification, code, label, level, parent_code
FROM eurostat."reference_products"."fact_table"
UNION ALL BY NAME
SELECT 'comtrade' AS source, classification, code, label, level, parent_code
FROM comtrade."reference_products"."fact_table"
-- table: countries | partitioned: False | sort_by: 
WITH c AS (
  SELECT *, TRUE AS is_reporter, FALSE AS is_partner FROM eurostat."reference_reporters"."fact_table"
  UNION ALL BY NAME
  SELECT *, FALSE AS is_reporter, TRUE AS is_partner FROM eurostat."reference_partners"."fact_table"
  UNION ALL BY NAME
  SELECT *, TRUE AS is_reporter, FALSE AS is_partner FROM comtrade."reference_reporters"."fact_table"
)
SELECT source, code, first(label) AS label, max(iso3) AS iso3, max(m49) AS m49,
       bool_or(is_aggregate) AS is_aggregate,
       bool_or(is_reporter) AS is_reporter, bool_or(is_partner) AS is_partner
FROM c
GROUP BY source, code
-- table: hs_concordance | partitioned: False | sort_by: 
SELECT * FROM comtrade."reference_hs_concordance"."fact_table"
-- table: hs_vintages | partitioned: False | sort_by: 
SELECT * FROM comtrade."reference_hs_vintages"."fact_table"
-- metric: cell_scores/trade_value_coverage ($serving = qualified serving schema)
SELECT coalesce(avg(CASE WHEN trade_value_eur IS NOT NULL THEN 1.0 ELSE 0.0 END), 1.0) FROM $serving.cell_scores WHERE in_force
-- metric: cell_scores/uncertainty_coverage_by_product ($serving = qualified serving schema)
SELECT coalesce(avg(CASE WHEN n_methods_by_product >= 2 THEN 1.0 ELSE 0.0 END), 1.0) FROM $serving.cell_scores WHERE primary_rank_by_product IS NOT NULL
-- metric: cell_scores/uncertainty_coverage_by_reporter ($serving = qualified serving schema)
SELECT coalesce(avg(CASE WHEN n_methods_by_reporter >= 2 THEN 1.0 ELSE 0.0 END), 1.0) FROM $serving.cell_scores WHERE primary_rank_by_reporter IS NOT NULL
-- stand-in for the missing optional source: diagnostics
(SELECT CAST(NULL AS VARCHAR) AS "hs_vintage", CAST(NULL AS VARCHAR) AS "freq", CAST(NULL AS VARCHAR) AS "flow", CAST(NULL AS VARCHAR) AS "indicators", CAST(NULL AS VARCHAR) AS "TIME_PERIOD", CAST(NULL AS BIGINT) AS "product_level", CAST(NULL AS VARCHAR) AS "level", CAST(NULL AS VARCHAR) AS "reporter", CAST(NULL AS VARCHAR) AS "product", CAST(NULL AS VARCHAR) AS "family", CAST(NULL AS VARCHAR) AS "statistic", CAST(NULL AS VARCHAR) AS "item_a", CAST(NULL AS VARCHAR) AS "item_b", CAST(NULL AS DOUBLE) AS "value", CAST(NULL AS INTEGER) AS "n" WHERE false)
-- stand-in for the missing optional source: hs_concordance
(SELECT CAST(NULL AS VARCHAR) AS "source_classification", CAST(NULL AS VARCHAR) AS "source_code", CAST(NULL AS VARCHAR) AS "target_classification", CAST(NULL AS VARCHAR) AS "target_code", CAST(NULL AS VARCHAR) AS "relationship", CAST(NULL AS VARCHAR) AS "checksum" WHERE false)
-- stand-in for the missing optional source: hs_vintages
(SELECT CAST(NULL AS VARCHAR) AS "classification", CAST(NULL AS INTEGER) AS "entry_year", CAST(NULL AS INTEGER) AS "in_force_until" WHERE false)
-- stand-in for the missing optional source: network
(SELECT CAST(NULL AS VARCHAR) AS "classification", CAST(NULL AS VARCHAR) AS "product", CAST(NULL AS INTEGER) AS "year", CAST(NULL AS BIGINT) AS "flow", CAST(NULL AS DOUBLE) AS "WORLD_HHI", CAST(NULL AS DOUBLE) AS "CENTRALITY_RISK", CAST(NULL AS DOUBLE) AS "CLUSTERING_W", CAST(NULL AS DOUBLE) AS "SPOF", CAST(NULL AS BOOLEAN) AS "WORLD_HHI_ALERT", CAST(NULL AS BOOLEAN) AS "CENTRALITY_RISK_ALERT", CAST(NULL AS BOOLEAN) AS "CLUSTERING_W_ALERT", CAST(NULL AS BOOLEAN) AS "SPOF_ALERT" WHERE false)
-- stand-in for the missing optional source: ref_comtrade_products
(SELECT CAST(NULL AS VARCHAR) AS "classification", CAST(NULL AS VARCHAR) AS "code", CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS INTEGER) AS "level", CAST(NULL AS VARCHAR) AS "parent_code" WHERE false)
-- stand-in for the missing optional source: ref_comtrade_reporters
(SELECT CAST(NULL AS VARCHAR) AS "source", CAST(NULL AS VARCHAR) AS "code", CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS VARCHAR) AS "iso3", CAST(NULL AS VARCHAR) AS "m49", CAST(NULL AS BOOLEAN) AS "is_aggregate" WHERE false)
-- stand-in for the missing optional source: ref_eurostat_partners
(SELECT CAST(NULL AS VARCHAR) AS "source", CAST(NULL AS VARCHAR) AS "code", CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS VARCHAR) AS "iso3", CAST(NULL AS VARCHAR) AS "m49", CAST(NULL AS BOOLEAN) AS "is_aggregate" WHERE false)
-- stand-in for the missing optional source: ref_eurostat_products
(SELECT CAST(NULL AS VARCHAR) AS "classification", CAST(NULL AS VARCHAR) AS "code", CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS INTEGER) AS "level", CAST(NULL AS VARCHAR) AS "parent_code" WHERE false)
-- stand-in for the missing optional source: ref_eurostat_reporters
(SELECT CAST(NULL AS VARCHAR) AS "source", CAST(NULL AS VARCHAR) AS "code", CAST(NULL AS VARCHAR) AS "label", CAST(NULL AS VARCHAR) AS "iso3", CAST(NULL AS VARCHAR) AS "m49", CAST(NULL AS BOOLEAN) AS "is_aggregate" WHERE false)
-- stand-in for the missing optional source: synthesis
(SELECT CAST(NULL AS VARCHAR) AS "hs_vintage", CAST(NULL AS VARCHAR) AS "freq", CAST(NULL AS VARCHAR) AS "flow", CAST(NULL AS VARCHAR) AS "indicators", CAST(NULL AS VARCHAR) AS "TIME_PERIOD", CAST(NULL AS BIGINT) AS "product_level", CAST(NULL AS VARCHAR) AS "reporter", CAST(NULL AS VARCHAR) AS "product", CAST(NULL AS VARCHAR) AS "method", CAST(NULL AS DOUBLE) AS "score_by_product", CAST(NULL AS DOUBLE) AS "score_by_reporter", CAST(NULL AS DOUBLE) AS "score_global", CAST(NULL AS DOUBLE) AS "rank_by_product", CAST(NULL AS DOUBLE) AS "rank_by_reporter", CAST(NULL AS DOUBLE) AS "rank_global", CAST(NULL AS INTEGER) AS "n_by_product", CAST(NULL AS INTEGER) AS "n_by_reporter", CAST(NULL AS INTEGER) AS "n_global" WHERE false)
