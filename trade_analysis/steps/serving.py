"""Serving layer of the trade dashboard: source tables, SQL fragments, publication.

The rendering of the SQL templates and the transactional publication live in
:mod:`armature.steps.serving`; this module declares what the trade dashboard
needs: :func:`source_tables` resolves the physical tables from the
configurations of the upstream steps (``demo_*`` schemas of the profile
included), the generated fragments (synthesis pivot, rank uncertainty,
normalised columns, partner predicates, labels) come from the parameters
(:func:`serving_context`, with the nomenclature macros as prelude), and
:func:`publish_dashboard` publishes the tables of ``serving.TABLES`` (the
``serving`` parameters).

The synthesis fragments also carry the uncertainty of the consensus rank:
for each exposed level, the spread of the ranks the uncertainty methods give
to the same cell (minimum, maximum, quartiles, interquartile range and number
of contributing methods). It measures the disagreement between synthesis
methods, not a sampling uncertainty.

The synthesis ranks the products of a reporter all together, whatever their
nomenclature level (HS2, HS4, HS6 and CN8 codes in one ranking). The derived
level ``by_reporter_level`` restricts that ranking to the products of one
level: the order given by each method is kept and the ranks are renumbered
within the level by the ``cell_scores`` query, so that the dashboard can rank
the products of a reporter at the chosen nomenclature level.

The nomenclature columns (``classification``, ``hs_vintage``, ``in_force`` of
the partner table, ``hs_vintage`` of the synthesis and coherence tables) are
read as written by the upstream steps.

No environment variable and no YAML path are read here.
"""# Importation des modules
# Modules de base
import logging
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

# Modules internes
from tradestat.trade.aggregation.synthesis import CONSENSUS_PREFIX
from trade_analysis.config import nomenclature_macros_sql
from armature.ducklake import DuckLakeLocation
from armature.serving import ServingCatalog
from armature.steps.result import StepResult
from armature.steps.serving import (
    ServingContext,
    SourceTable,
    checked_identifier,
    escaped_literal,
    publish_serving,
)
from trade_analysis.steps.reference import REFERENCE_COLUMNS, reference_schema

# Logger
logger = logging.getLogger(__name__)
# Niveaux de comparaison de la table synthesis (S-2.4), plus le niveau dérivé
# by_reporter_level : rangs par pays renumérotés au sein d'un niveau de nomenclature,
# colonnes produites par la requête cell_scores avant le pivot
_LEVELS = ("by_product", "by_reporter", "by_reporter_level", "global")
# Table de référence de chaque variable de référentiel
_REFERENCE_OF = {
    "ref_eurostat_products": "products",
    "ref_eurostat_reporters": "reporters",
    "ref_eurostat_partners": "partners",
    "ref_comtrade_products": "products",
    "ref_comtrade_reporters": "reporters",
    "hs_concordance": "hs_concordance",
    "hs_vintages": "hs_vintages",
}


# Fonction de résolution des tables sources depuis les configurations amont
def source_tables(
    *,
    eurostat: Mapping[str, Any],
    comtrade: Mapping[str, Any],
    vulnerabilities: Mapping[str, Any],
    synthesis: Mapping[str, Any],
) -> Tuple[Dict[str, DuckLakeLocation], Dict[str, SourceTable]]:
    """Resolve the source catalogs and tables from the upstream configurations.

    The profile's schemas (``demo_*``) are read from the same parameters the
    upstream nodes read, so the serving queries always target what the
    pipeline actually wrote.

    Args:
        eurostat: The ``eurostat`` parameter block (``DATAFLOW``, ``DOWNLOADS``).
        comtrade: The ``comtrade`` parameter block (``DATAFLOW``, ``DOWNLOADS``).
        vulnerabilities: The ``vulnerabilities`` parameter block.
        synthesis: The ``synthesis`` parameter block (``SYNTHESIS``, ``COHERENCE``).

    Returns:
        Tuple ``(locations, tables)``: the source catalogs to attach
        ``READ_ONLY`` keyed by alias, and the template variables mapped to
        their :class:`SourceTable`.

    Raises:
        KeyError: If a configuration lacks a required key.
    """
    from statflows.core.download import _schema_name

    # Catalogues sources (Comext, Comtrade, résultats)
    locations: Dict[str, DuckLakeLocation] = {}
    for config in (eurostat, comtrade):
        downloads = config["DOWNLOADS"]
        dataflow = config["DATAFLOW"]
        locations[downloads["CATALOG_ALIAS"]] = DuckLakeLocation(
            dbname=downloads["DBNAME"],
            catalog_alias=downloads["CATALOG_ALIAS"],
            schema=_schema_name(dataflow),
            bucket=downloads[dataflow]["BUCKET"],
            data_path=downloads[dataflow]["PATHS"]["DATA_PATH"],
        )
    catalog = vulnerabilities["VULNERABILITIES"]
    partners = catalog[eurostat["DATAFLOW"]]
    locations[catalog["CATALOG_ALIAS"]] = DuckLakeLocation(
        dbname=catalog["DBNAME"],
        catalog_alias=catalog["CATALOG_ALIAS"],
        schema=_schema_name(partners["RESULT_SCHEMA"]),
        bucket=partners["BUCKET"],
        data_path=partners["PATHS"]["DATA_PATH"],
    )

    eurostat_alias = eurostat["DOWNLOADS"]["CATALOG_ALIAS"]
    comtrade_alias = comtrade["DOWNLOADS"]["CATALOG_ALIAS"]
    results_alias = catalog["CATALOG_ALIAS"]
    eurostat_prefix = eurostat["DOWNLOADS"]["REFERENCE"]["SCHEMA_PREFIX"]
    comtrade_prefix = comtrade["DOWNLOADS"]["REFERENCE"]["SCHEMA_PREFIX"]

    tables = {
        "comext": SourceTable(eurostat_alias, _schema_name(eurostat["DATAFLOW"])),
        "indicators": SourceTable(results_alias, _schema_name(partners["RESULT_SCHEMA"])),
        "network": SourceTable(
            results_alias,
            _schema_name(vulnerabilities["NETWORK_VULNERABILITIES"]["RESULT_SCHEMA"]),
        ),
        "synthesis": SourceTable(
            results_alias, _schema_name(synthesis["SYNTHESIS"]["RESULT_SCHEMA"])
        ),
        "diagnostics": SourceTable(
            results_alias, _schema_name(synthesis["COHERENCE"]["RESULT_SCHEMA"])
        ),
    }
    for name, reference in _REFERENCE_OF.items():
        on_comtrade = name.startswith("ref_comtrade") or name.startswith("hs_")
        tables[name] = SourceTable(
            comtrade_alias if on_comtrade else eurostat_alias,
            reference_schema(comtrade_prefix if on_comtrade else eurostat_prefix, reference),
        )
    return locations, tables


# Fonction de génération du pivot des scores de synthèse
def synthesis_pivot_sql(
    methods: Sequence[str],
    levels: Sequence[str],
    primary_method: str,
    *,
    alias: str = "s",
) -> str:
    """Generate the select list pivoting the long ``synthesis`` table into columns.

    One ``<method>_score_<level>`` and ``<method>_rank_<level>`` column per
    method × level, plus ``primary_score_<level>``, ``primary_rank_<level>``
    and ``primary_n_<level>`` for the primary method. Meant for a query
    grouped by the cell keys (one row per cell).

    Args:
        methods: Values of the ``method`` column to expose.
        levels: Comparison levels to expose (``by_product``, ``by_reporter``,
            ``global``).
        primary_method: Method duplicated in the ``primary_*`` columns.
        alias: Alias of the synthesis table in the query.

    Returns:
        Comma-separated aggregate expressions.

    Raises:
        ValueError: If a method, level or alias is not a plain identifier, or
            a level is unknown.

    Examples:
        >>> print(synthesis_pivot_sql(["auto_sum"], ["by_product"], "auto_sum").splitlines()[0])
        max(CASE WHEN s."method" = 'auto_sum' THEN s."score_by_product" END) AS "auto_sum_score_by_product",
    """
    alias = checked_identifier(alias, "alias")
    for level in levels:
        if level not in _LEVELS:
            raise ValueError(f"Unknown level '{level}', expected one of {_LEVELS}")

    # Fonction de génération d'une colonne pivotée
    def _column(method: str, kind: str, level: str, name: str) -> str:
        return (
            f"max(CASE WHEN {alias}.\"method\" = '{method}' "
            f'THEN {alias}."{kind}_{level}" END) AS "{name}"'
        )

    columns: List[str] = []
    for method in methods:
        method = checked_identifier(method, "method")
        for level in levels:
            for kind in ("score", "rank"):
                columns.append(_column(method, kind, level, f"{method}_{kind}_{level}"))
    primary = checked_identifier(primary_method, "primary method")
    for level in levels:
        for kind in ("score", "rank", "n"):
            columns.append(_column(primary, kind, level, f"primary_{kind}_{level}"))
    return ",\n".join(columns)


# Fonction de génération des colonnes d'incertitude du rang consensus
def rank_uncertainty_sql(
    methods: Optional[Sequence[str]],
    levels: Sequence[str],
    *,
    alias: str = "s",
) -> str:
    """Generate the select list of the spread of ranks between synthesis methods.

    For each level, the ranks given to the cell by the selected methods are
    summarised in ``rank_min_<level>``, ``rank_max_<level>``,
    ``rank_q25_<level>``, ``rank_q75_<level>`` (linear interpolation, as
    ``quantile_cont`` and numpy's default) and ``rank_spread_<level>``
    (``q75 - q25``), plus ``n_methods_<level>``, the number of methods that
    ranked the cell. The five rank columns are ``NULL`` when fewer than two
    methods ranked the cell: a single rank says nothing about the agreement
    between methods. Meant for a query grouped by the cell keys, like
    :func:`synthesis_pivot_sql`.

    Args:
        methods: Values of the ``method`` column taken into account; ``None``
            takes every method except the consensus pseudo-methods (prefixed
            ``consensus_``), which aggregate the others.
        levels: Comparison levels (``by_product``, ``by_reporter``,
            ``global``).
        alias: Alias of the synthesis table in the query.

    Returns:
        Comma-separated aggregate expressions.

    Raises:
        ValueError: If a method, level or alias is not a plain identifier, a
            level is unknown, or the method list is empty.

    Examples:
        >>> sql = rank_uncertainty_sql(["auto_sum", "mpi"], ["by_reporter"])
        >>> print(sql.splitlines()[0])
        count(s."rank_by_reporter") FILTER (WHERE s."method" IN ('auto_sum', 'mpi')) AS "n_methods_by_reporter",
        >>> "NOT starts_with" in rank_uncertainty_sql(None, ["by_product"])
        True
    """
    alias = checked_identifier(alias, "alias")
    for level in levels:
        if level not in _LEVELS:
            raise ValueError(f"Unknown level '{level}', expected one of {_LEVELS}")

    # Prédicat de sélection des méthodes (liste explicite, ou toutes hors consensus)
    if methods is None:
        predicate = f"NOT starts_with({alias}.\"method\", '{escaped_literal(CONSENSUS_PREFIX)}')"
    else:
        if not methods:
            raise ValueError("UNCERTAINTY_METHODS must be null or a non-empty list")
        names = ", ".join(f"'{checked_identifier(method, 'method')}'" for method in methods)
        predicate = f"{alias}.\"method\" IN ({names})"

    columns: List[str] = []
    for level in levels:
        rank = f'{alias}."rank_{level}"'
        n_methods = f"count({rank}) FILTER (WHERE {predicate})"

        # Fonction de génération d'une statistique, NULL sous deux méthodes
        def _statistic(expression: str, name: str) -> str:
            return f'CASE WHEN {n_methods} >= 2 THEN {expression} END AS "{name}"'

        q25 = f"quantile_cont({rank}, 0.25) FILTER (WHERE {predicate})"
        q75 = f"quantile_cont({rank}, 0.75) FILTER (WHERE {predicate})"
        columns += [
            f'{n_methods} AS "n_methods_{level}"',
            _statistic(f"min({rank}) FILTER (WHERE {predicate})", f"rank_min_{level}"),
            _statistic(f"max({rank}) FILTER (WHERE {predicate})", f"rank_max_{level}"),
            _statistic(q25, f"rank_q25_{level}"),
            _statistic(q75, f"rank_q75_{level}"),
            _statistic(f"{q75} - {q25}", f"rank_spread_{level}"),
        ]
    return ",\n".join(columns)


# Fonction de génération du libellé des flux
def flow_label_sql(labels: Mapping[Any, str], column: str = "g.flow") -> str:
    """Generate the ``CASE`` expression labelling the flow codes.

    Args:
        labels: Flow code (``"1"``, ``"2"``) -> label (``"Import"``…).
        column: Flow column (text code), possibly qualified by an alias.

    Returns:
        A SQL expression; unlisted codes keep their code as label.

    Raises:
        ValueError: If a part of ``column`` is not a plain identifier.

    Examples:
        >>> flow_label_sql({"1": "Import"})
        "CASE g.flow WHEN '1' THEN 'Import' ELSE g.flow END"
    """
    column = ".".join(checked_identifier(part, "column") for part in column.split("."))
    if not labels:
        return column
    cases = " ".join(
        f"WHEN '{escaped_literal(code)}' THEN '{escaped_literal(label)}'" for code, label in labels.items()
    )
    return f"CASE {column} {cases} ELSE {column} END"


# Fonction de génération du libellé des niveaux de nomenclature
def product_level_label_sql(labels: Mapping[Any, str], column: str = "g.product") -> str:
    """Generate the ``CASE`` expression labelling the nomenclature level of a code.

    The level of a product code is its number of digits (2, 4 and 6 for the
    Harmonized System, 8 for the Combined Nomenclature).

    Args:
        labels: Number of digits -> label (``6`` -> ``"SH6"``…).
        column: Product code column (text, leading zero restored), possibly
            qualified by an alias.

    Returns:
        A SQL expression; unlisted lengths are labelled by their number of
        digits.

    Raises:
        ValueError: If a part of ``column`` is not a plain identifier, or a key
            of ``labels`` is not an integer.

    Examples:
        >>> product_level_label_sql({6: "SH6", 8: "NC8"})
        "CASE length(g.product) WHEN 6 THEN 'SH6' WHEN 8 THEN 'NC8' ELSE CAST(length(g.product) AS VARCHAR) END"
    """
    column = ".".join(checked_identifier(part, "column") for part in column.split("."))
    length = f"length({column})"
    cases = " ".join(
        f"WHEN {int(digits)} THEN '{escaped_literal(label)}'" for digits, label in labels.items()
    )
    fallback = f"CAST({length} AS VARCHAR)"
    return f"CASE {length} {cases} ELSE {fallback} END" if cases else fallback


# Fonction de génération des lignes par méthode de synthèse
def method_rows_sql(
    methods: Sequence[str],
    levels: Sequence[str],
    table: str,
    *,
    keys: Sequence[str],
    where: str = "TRUE",
) -> str:
    """Generate the long form of the per-method score and rank columns of a served table.

    The served ``cell_scores`` table pivots every method of ``METHODS`` into
    ``<method>_score_<level>`` and ``<method>_rank_<level>`` columns
    (:func:`synthesis_pivot_sql`). The data contract wants one row per method,
    with ``score_<level>`` and ``rank_<level>`` columns: this query reads the
    same columns back, so the two forms cannot disagree.

    Args:
        methods: Values of the ``method`` column to expose (``METHODS``).
        levels: Comparison levels to expose (``LEVELS``).
        table: Qualified name of the served table the columns are read from.
        keys: Key columns copied as they are.
        where: Row predicate applied to each method (a SQL expression).

    Returns:
        A ``UNION ALL BY NAME`` of one ``SELECT`` per method, without trailing
        semicolon. A row is kept when the method gave a score or a rank at one
        level at least.

    Raises:
        ValueError: If a method, level or key is not a plain identifier.

    Examples:
        >>> sql = method_rows_sql(["auto_sum"], ["by_product"], "t", keys=["year"])
        >>> print(sql.splitlines()[0])
        SELECT "year", 'auto_sum' AS "method", "auto_sum_score_by_product" AS "score_by_product", "auto_sum_rank_by_product" AS "rank_by_product"
    """
    key_list = ", ".join(f'"{checked_identifier(key, "key")}"' for key in keys)
    selects = []
    for method in methods:
        method = checked_identifier(method, "method")
        columns = [
            f'"{method}_{kind}_{checked_identifier(level, "level")}" AS "{kind}_{level}"'
            for level in levels
            for kind in ("score", "rank")
        ]
        present = " OR ".join(
            f'"{method}_{kind}_{level}" IS NOT NULL' for level in levels for kind in ("score", "rank")
        )
        selects.append(
            f"SELECT {key_list}, '{method}' AS \"method\", {', '.join(columns)}\n"
            f"FROM {table}\nWHERE ({where}) AND ({present})"
        )
    return "\nUNION ALL BY NAME\n".join(selects)


# Fonction de génération des colonnes normalisées min-max
def norm_columns_sql(metrics: Sequence[str], partition: Sequence[str]) -> str:
    """Generate the ``<metric>_norm`` min-max columns, per normalisation context.

    ``(x - min) / (max - min)`` over the window ``partition``; ``NULL`` when
    the context is constant (``max = min``) or the value missing.

    Args:
        metrics: Metric columns to normalise.
        partition: Columns defining the normalisation context.

    Returns:
        Comma-separated window expressions.

    Raises:
        ValueError: If a metric or partition column is not a plain identifier.

    Examples:
        >>> print(norm_columns_sql(["HHI"], ["year"]))
        ("HHI" - min("HHI") OVER (PARTITION BY "year")) / NULLIF(max("HHI") OVER (PARTITION BY "year") - min("HHI") OVER (PARTITION BY "year"), 0) AS "HHI_norm"
    """
    over = "OVER (PARTITION BY " + ", ".join(
        f'"{checked_identifier(column, "partition column")}"' for column in partition
    ) + ")"
    columns = []
    for metric in metrics:
        m = f'"{checked_identifier(metric, "metric")}"'
        columns.append(
            f"({m} - min({m}) {over}) / NULLIF(max({m}) {over} - min({m}) {over}, 0) "
            f'AS "{metric}_norm"'
        )
    return ",\n".join(columns)


# Fonction de génération du prédicat « partenaire individuel »
def individual_partner_sql(partners: Mapping[str, Any], column: str = "partner") -> str:
    """Generate the predicate selecting individual partner countries.

    Same rule as ``individual_partner_expr`` of the vulnerability metrics:
    explicit aggregate codes excluded and, when enabled, every code
    containing an underscore (``EXT_EU``, ``INT_EU27_2020``…).

    Args:
        partners: ``serving.PARTNERS`` (``AGGREGATE_CODES``,
            ``EXCLUDE_UNDERSCORE``, ``WORLD``, ``EXTRA_EU``).
        column: Partner column.

    Returns:
        A boolean SQL expression.

    Examples:
        >>> individual_partner_sql({"AGGREGATE_CODES": ["WORLD"], "EXCLUDE_UNDERSCORE": True})
        "(partner NOT IN ('WORLD') AND strpos(partner, '_') = 0)"
    """
    column = checked_identifier(column, "column")
    codes = list(partners.get("AGGREGATE_CODES") or [])
    codes += [partners[key] for key in ("WORLD", "EXTRA_EU") if partners.get(key)]
    codes = list(dict.fromkeys(codes))
    clauses = ["TRUE"]
    if codes:
        clauses = [f"{column} NOT IN (" + ", ".join(f"'{escaped_literal(c)}'" for c in codes) + ")"]
    if partners.get("EXCLUDE_UNDERSCORE", True):
        clauses.append(f"strpos({column}, '_') = 0")
    return "(" + " AND ".join(clauses) + ")"


# Fonction de génération des fragments « échanges totaux avec le monde »
def total_partner_sql(codes: Sequence[str], column: str = "partner") -> Tuple[str, str]:
    """Generate the fragments selecting the total-trade partner aggregate of a cell.

    Comext publishes the ``WORLD`` aggregate for the member states but only
    extra-EU aggregates for the Union as a whole (``EU27_2020``): the total
    of a cell is the first code of ``codes`` present for it.

    Args:
        codes: Total-trade aggregate codes, by order of preference.
        column: Partner column.

    Returns:
        Tuple ``(in_list, priority)``: the quoted list of ``codes`` (for an
        ``IN (...)`` predicate) and a ``CASE`` giving the preference rank of
        ``column`` (for ``arg_min(value, priority)``).

    Raises:
        ValueError: If ``codes`` is empty or ``column`` is not a plain identifier.

    Examples:
        >>> total_partner_sql(["WORLD", "EXT_EU27_2020"])
        ("'WORLD', 'EXT_EU27_2020'", "CASE partner WHEN 'WORLD' THEN 0 WHEN 'EXT_EU27_2020' THEN 1 END")
    """
    column = checked_identifier(column, "column")
    if not codes:
        raise ValueError("PARTNERS.TOTAL must list at least one aggregate code")
    in_list = ", ".join(f"'{escaped_literal(code)}'" for code in codes)
    cases = " ".join(f"WHEN '{escaped_literal(code)}' THEN {i}" for i, code in enumerate(codes))
    return in_list, f"CASE {column} {cases} END"


# Fonction de construction du contexte de rendu des gabarits
def serving_context(
    sources: Mapping[str, SourceTable],
    *,
    params: Mapping[str, Any],
    runtime: Mapping[str, Any],
) -> ServingContext:
    """Build the rendering context of the dashboard templates.

    Args:
        sources: Template variable -> source table (see :func:`source_tables`).
        params: ``serving`` parameters (``OPTIONAL_SOURCES``, ``PARTNERS``,
            ``CELL_FILTER``, ``COMEXT_FILTER``, ``METHODS``, ``LEVELS``,
            ``PRIMARY_METHOD``, ``UNCERTAINTY_METHODS``, ``FLOW_LABELS``,
            ``PRODUCT_LEVEL_LABELS``, ``NORM_METRICS``, ``NORM_PARTITION``,
            ``TOP_PARTNERS``, ``TABLES``, ``DATASET_SCOPE``).
        runtime: ``runtime`` parameters (``NOMENCLATURES.HS``, for the
            nomenclature macros of the prelude).

    Returns:
        The sources, the generated fragments (among them ``served_<table>``,
        the qualified name of each served table, which the datasets at the data
        contract read, and ``method_rows``, the per-method long form of the
        scores), the columns of the stand-in table of each optional source
        (``"reference"`` designates the columns of the reference table of the
        variable) and the nomenclature macros.

    Raises:
        KeyError: If a parameter is missing.
        ValueError: If a generated fragment would interpolate an unsafe
            identifier.
    """
    # Sources facultatives : colonnes de la table vide de remplacement
    optional = {
        name: REFERENCE_COLUMNS[_REFERENCE_OF[name]] if spec == "reference" else spec
        for name, spec in (params.get("OPTIONAL_SOURCES") or {}).items()
    }

    partners = params.get("PARTNERS") or {}
    total_partners, total_priority = total_partner_sql(
        partners.get("TOTAL") or [partners.get("WORLD", "WORLD")]
    )
    # Tables plates de la publication, lisibles par les jeux au contrat : elles sont écrites
    # avant eux dans la même transaction, donc les jeux dérivent des mêmes lignes que
    # celles de Superset, sans second calcul
    served = {
        f"served_{name}": (
            f'{checked_identifier(params["CATALOG_ALIAS"], "catalog alias")}'
            f'."{checked_identifier(params["SCHEMA"], "schema")}"."{checked_identifier(name, "table")}"'
        )
        for name in params["TABLES"]
    }
    # Périmètre des jeux (niveau de nomenclature, années récentes) : lu, sans repli
    scope = params["DATASET_SCOPE"]
    product_level = int(scope["PRODUCT_LEVEL"])
    fragments = {
        **served,
        "exposed_product_level": str(product_level),
        "exposed_recent_years": str(int(scope["RECENT_YEARS"])),
        "exposed_flow_years": str(int(scope["FLOW_YEARS"])),
        "method_rows": method_rows_sql(
            params["METHODS"],
            params["LEVELS"],
            served["served_cell_scores"],
            keys=("year", "flow", "reporter", "product"),
            where=f"in_force AND product_level = {product_level}",
        ),
        "cell_filter": str(params["CELL_FILTER"]),
        "comext_filter": str(params["COMEXT_FILTER"]),
        "synthesis_pivot": synthesis_pivot_sql(
            params["METHODS"], params["LEVELS"], params["PRIMARY_METHOD"]
        ),
        "rank_uncertainty": rank_uncertainty_sql(
            params.get("UNCERTAINTY_METHODS"), params["LEVELS"]
        ),
        "flow_label": flow_label_sql(params.get("FLOW_LABELS") or {}),
        "product_level_label": product_level_label_sql(
            params.get("PRODUCT_LEVEL_LABELS") or {}
        ),
        "norm_columns": norm_columns_sql(
            params["NORM_METRICS"], params["NORM_PARTITION"]
        ),
        "individual_partner": individual_partner_sql(partners),
        "top_partners": str(int(params["TOP_PARTNERS"])),
        "world_code": escaped_literal(partners.get("WORLD", "WORLD")),
        "extra_eu_code": escaped_literal(partners.get("EXTRA_EU", "EXT_EU")),
        "total_partners": total_partners,
        "total_priority": total_priority,
    }
    return ServingContext(
        sources=sources,
        fragments=fragments,
        optional_sources=optional,
        prelude=tuple(nomenclature_macros_sql(runtime["NOMENCLATURES"]["HS"])),
    )


# Fonction de résolution du mode de publication
def resolve_mode(
    params: Mapping[str, Any], runtime: Mapping[str, Any]
) -> Tuple[str, Optional[List[int]]]:
    """Resolve the publication mode and the years to refresh.

    ``by_year`` needs years: ``serving.YEARS``, else
    ``runtime.FORCE_SCOPE.PERIODS``; without any, the publication falls back
    to ``full``.

    Args:
        params: ``serving`` parameters (``MODE``, ``YEARS``).
        runtime: ``runtime`` parameters.

    Returns:
        Tuple ``(mode, years)``; ``years`` is ``None`` in ``full`` mode.

    Examples:
        >>> resolve_mode({"MODE": "by_year", "YEARS": [2023]}, {})
        ('by_year', [2023])
        >>> resolve_mode({"MODE": "by_year"}, {"FORCE_SCOPE": {"PERIODS": "2021, 2022"}})
        ('by_year', [2021, 2022])
        >>> resolve_mode({"MODE": "by_year"}, {})
        ('full', None)
    """
    mode = params.get("MODE", "full")
    if mode != "by_year":
        return "full", None
    years = params.get("YEARS")
    if not years:
        periods = ((runtime.get("FORCE_SCOPE") or {}).get("PERIODS") or "").split(",")
        years = [period.strip()[:4] for period in periods if period.strip()]
    if not years:
        logger.warning("Mode by_year sans année à republier : repli en mode full.")
        return "full", None
    return "by_year", sorted({int(year) for year in years})


# Fonction d'étape : publication des tables du tableau de bord
def publish_dashboard(
    sources: Mapping[str, SourceTable],
    serving: ServingCatalog,
    *,
    params: Mapping[str, Any],
    runtime: Mapping[str, Any],
    tracker: Any = None,
) -> StepResult:
    """Publish the dashboard tables in one transaction and report the outcome.

    Resolves the publication mode (:func:`resolve_mode`), then runs
    :func:`armature.steps.serving.publish_serving` on the tables of
    ``serving.TABLES`` with the context of :func:`serving_context`, built
    inside the publication (a faulty parameter is reported as a failure of the
    publication), and the quality queries of ``serving.METRICS``.

    Args:
        sources: Template variable -> source table (see
            :func:`source_tables`).
        serving: Serving catalog handle (its sources attached ``READ_ONLY``).
        params: ``serving`` parameters (the ``serving`` parameters).
        runtime: ``runtime`` parameters (``NOMENCLATURES.HS``,
            ``FORCE_SCOPE``).
        tracker: Run tracker receiving the metrics; inert by default.

    Returns:
        Step result, one unit per configured table: ``failures`` (table or
        ``"publication"`` -> message), ``metrics``, and the outputs ``mode``,
        ``tables`` (published names), ``rows`` (per table) and
        ``missing_sources``, all readable by key (``result["rows"]``). A
        failure does not raise: the whole publication was rolled back (no
        table succeeded) and the caller decides (:meth:`StepResult.raise_if_failed`,
        which fails the node and its pod).

    Examples:
        >>> result = publish_dashboard(tables, catalog, params=params,
        ...                            runtime=runtime)  # doctest: +SKIP
        >>> result["rows"]["cell_scores"]  # doctest: +SKIP
        312480
    """
    mode, years = resolve_mode(params, runtime)
    return publish_serving(
        params["TABLES"],
        lambda: serving_context(sources, params=params, runtime=runtime),
        serving,
        mode=mode,
        years=years,
        quality_queries=params.get("METRICS") or {},
        tracker=tracker,
        datasets=params.get("DATASETS") or None,
    )
