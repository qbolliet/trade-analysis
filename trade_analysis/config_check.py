"""Expectations of the trade project on its Kedro catalog and its Argo configuration.

The catalog repeats the locations the steps read in the parameters (catalog
database and alias, sanitised schema, bucket, data path, registry template):
:func:`expected_datasets` derives, from the parameters alone, what every
dataset must designate, compared to the instantiated catalog by the generic
mechanism :func:`armature.kedro.config_check.catalog_mismatches`.
:func:`weekly_schedule_mismatches` checks that the cron of the ``weekly``
entry point of ``argo.yml`` runs on ``runtime.WEEKLY_DAY``, the reference of
the weekly day. :func:`serving_dataset_errors` checks the datasets at the data
contract of ``serving.DATASETS``. All are run by ``kedro trade config-check`` and by the tests,
on every environment.
"""
# Importation des modules
# Modules de base
from typing import Any, Dict, List, Mapping

# Modules du socle
from armature.ducklake import DuckLakeLocation
from armature.kedro.config_check import ExpectedRegistry, ExpectedServing

# Modules internes
from trade_analysis.config import active_targets

# Section de configuration Argo, point d'entrée hebdomadaire et clé de son jour de référence
ARGO_SECTION = "argo"
WEEKLY_ENTRY_POINT = "weekly"
WEEKLY_DAY_KEY = "WEEKLY_DAY"
# Position du jour de la semaine dans une expression cron (minute heure jour mois jour-semaine)
_CRON_WEEKDAY_FIELD = 4


# Fonction de construction de l'emplacement d'un schéma
def _location(dbname: str, alias: str, schema: str, bucket: str, data_path: str) -> DuckLakeLocation:
    """Build the location of a schema whose name is sanitised as the steps do."""
    from statflows.core.download import _schema_name

    return DuckLakeLocation(
        dbname=dbname, catalog_alias=alias, schema=_schema_name(schema),
        bucket=bucket, data_path=data_path,
    )


# Fonction de dérivation des datasets attendus depuis les paramètres
def expected_datasets(parameters: Mapping[str, Any]) -> Dict[str, Any]:
    """Derive from the parameters what every catalog dataset must designate.

    Args:
        parameters: Merged parameters of one environment (``load_parameters``).

    Returns:
        Mapping ``dataset name -> expectation``: a :class:`DuckLakeLocation` for
        a table, an :class:`ExpectedRegistry` for a freshness registry, an
        :class:`ExpectedServing` for ``serving.tables``, a
        :class:`~trade_analysis.io.datasets.ConcordanceCache` for the
        correspondence-table cache ``baci.concordances``. BACI datasets are named
        ``baci.<vintage in lower case>`` (one per enabled target), reference
        tables ``reference.<source>.<table>``.

    Raises:
        KeyError: If a parameter block lacks a key the steps read.

    Examples:
        >>> from armature.kedro.config import load_parameters
        >>> expected_datasets(load_parameters("base"))["baci.hs2017"].schema
        'baci_hs2017'
    """
    from trade_analysis.io.datasets import ConcordanceCache
    from trade_analysis.steps.reference import reference_schema
    from trade_analysis.steps.serving import source_tables

    eurostat, comtrade = parameters["eurostat"], parameters["comtrade"]
    vulnerabilities, synthesis = parameters["vulnerabilities"], parameters["synthesis"]
    baci, serving = parameters["baci"], parameters["serving"]
    expected: Dict[str, Any] = {}

    # Données brutes et référentiels de chaque source
    for source, name in ((eurostat, "eurostat.comext"), (comtrade, "comtrade.tariffline")):
        downloads, dataflow = source["DOWNLOADS"], source["DATAFLOW"]
        catalog = (downloads["DBNAME"], downloads["CATALOG_ALIAS"])
        storage = (downloads[dataflow]["BUCKET"], downloads[dataflow]["PATHS"]["DATA_PATH"])
        expected[name] = _location(*catalog, dataflow, *storage)
        reference = downloads["REFERENCE"]
        tables = list(reference["DIMENSIONS"].values())
        # Tables de passage et millésimes SH : publiées par BACI dans le catalogue Comtrade
        if source is comtrade:
            tables += ["hs_concordance", "hs_vintages"]
        for table in tables:
            schema = reference_schema(reference["SCHEMA_PREFIX"], table)
            expected[f"reference.{downloads['CATALOG_ALIAS']}.{table}"] = _location(
                *catalog, schema, *storage
            )

    # BACI : un schéma par millésime cible actif, dans le catalogue Comtrade
    downloads, dataflow = comtrade["DOWNLOADS"], comtrade["DATAFLOW"]
    for label, target in active_targets(baci["CLASSIFICATIONS"]["TARGETS"]).items():
        expected[f"baci.{label.lower()}"] = _location(
            downloads["DBNAME"], downloads["CATALOG_ALIAS"], target["RESULT_SCHEMA"],
            downloads[dataflow]["BUCKET"], downloads[dataflow]["PATHS"]["DATA_PATH"],
        )

    # Résultats : catalogue des vulnérabilités
    catalog = vulnerabilities["VULNERABILITIES"]
    partners = catalog[eurostat["DATAFLOW"]]
    network = vulnerabilities["NETWORK_VULNERABILITIES"]
    scores, coherence = synthesis["SYNTHESIS"], synthesis["COHERENCE"]
    results = {
        "vulnerabilities.partners": (partners, partners["BUCKET"]),
        "vulnerabilities.network": (network, network["BUCKET"]),
        "synthesis.scores": (scores, scores["BUCKET"]),
        # La cohérence écrit dans le bucket de la synthèse
        "synthesis.diagnostics": (coherence, scores["BUCKET"]),
    }
    for name, (block, bucket) in results.items():
        expected[name] = _location(
            catalog["DBNAME"], catalog["CATALOG_ALIAS"], block["RESULT_SCHEMA"],
            bucket, block["PATHS"]["DATA_PATH"],
        )

    # Registres de fraîcheur
    registries = {
        "baci": (baci, baci["BUCKET"]),
        "partners": (partners, partners["BUCKET"]),
        "network": (network, network["BUCKET"]),
        "synthesis": (scores, scores["BUCKET"]),
        "coherence": (coherence, scores["BUCKET"]),
    }
    for step, (block, bucket) in registries.items():
        expected[f"state.{step}"] = ExpectedRegistry(
            str(block["STATE"]["PATH_TEMPLATE"]), bucket, step
        )

    # Cache des tables de correspondance SH, partagé par BACI et les métriques partenaires
    expected["baci.concordances"] = ConcordanceCache(
        str(baci["CLASSIFICATIONS"]["CONCORDANCE_PATH"]), baci.get("BUCKET")
    )

    # Restitution : catalogue `serving` et catalogues sources lus par ses requêtes
    locations, _ = source_tables(
        eurostat=eurostat, comtrade=comtrade, vulnerabilities=vulnerabilities, synthesis=synthesis
    )
    expected["serving.tables"] = ExpectedServing(
        DuckLakeLocation(
            dbname=serving["DBNAME"], catalog_alias=serving["CATALOG_ALIAS"],
            schema=serving["SCHEMA"], bucket=serving["BUCKET"], data_path=serving["DATA_PATH"],
        ),
        dict(locations),
    )
    return expected


# Fonction de contrôle du jour du cron hebdomadaire
def weekly_schedule_mismatches(parameters: Mapping[str, Any], config: Mapping[str, Any]) -> List[str]:
    """Check that the weekly entry point of ``argo.yml`` runs on ``runtime.WEEKLY_DAY``.

    ``runtime.WEEKLY_DAY`` (0 = Monday … 6 = Sunday) is the reference of the
    weekly day; the cron of the ``weekly`` entry point repeats it in the cron
    convention (0 = Sunday … 6 = Saturday), so its day-of-week field must be
    ``(WEEKLY_DAY + 1) % 7``.

    Args:
        parameters: Merged parameters of one environment.
        config: Configuration sections of the same environment, read by key
            (the Kedro configuration loader): the ``argo`` section is read.

    Returns:
        One readable message per difference (empty when consistent, or when
        the configuration declares no weekly entry point).

    Examples:
        >>> config = {"argo": {"workflow": {"entry_points": {"weekly": {"tag": "t", "schedule": "0 2 * * 6"}}}}}
        >>> weekly_schedule_mismatches({"runtime": {"WEEKLY_DAY": 5}}, config)
        []
        >>> weekly_schedule_mismatches({"runtime": {"WEEKLY_DAY": 0}}, config)
        ["argo.yml workflow.entry_points.weekly.schedule '0 2 * * 6' runs on cron day 6, runtime.WEEKLY_DAY = 0 expects cron day 1"]
    """
    entry_points = ((config[ARGO_SECTION] or {}).get("workflow") or {}).get("entry_points") or {}
    weekly = entry_points.get(WEEKLY_ENTRY_POINT)
    if not weekly:
        return []
    schedule = str(weekly.get("schedule", ""))
    weekly_day = int((parameters.get("runtime") or {})[WEEKLY_DAY_KEY])
    # Jour cron attendu : convention cron (0 = dimanche) décalée d'un jour sur celle de Python
    expected = (weekly_day + 1) % 7
    fields = schedule.split()
    day = fields[_CRON_WEEKDAY_FIELD] if len(fields) > _CRON_WEEKDAY_FIELD else None
    if day is None or not day.isdigit() or int(day) % 7 != expected:
        message = (
            f"argo.yml workflow.entry_points.{WEEKLY_ENTRY_POINT}.schedule '{schedule}' runs on "
            f"cron day {day}, runtime.{WEEKLY_DAY_KEY} = {weekly_day} expects cron day {expected}"
        )
        return [message]
    return []


# Fonction de contrôle des jeux au contrat de données
def serving_dataset_errors(parameters: Mapping[str, Any], config: Mapping[str, Any]) -> List[str]:
    """Check the datasets of ``serving.DATASETS`` and their scope, without connection.

    The declarations are checked as the publication does (names, key, columns,
    hierarchy and code to label links, no clash with a served table), and every
    variable of the queries must be one the publication provides: a source table
    or a generated fragment (:func:`trade_analysis.steps.serving.serving_context`).

    Args:
        parameters: Merged parameters of one environment.
        config: Configuration sections of the same environment (unused).

    Returns:
        One readable message per error, empty when the datasets are well declared.

    Examples:
        >>> from armature.kedro.config import load_parameters
        >>> serving_dataset_errors(load_parameters("base"), {})
        []
    """
    from string import Template

    from armature.serving.dataset import dataset_declaration_errors
    from trade_analysis.steps.serving import serving_context, source_tables

    serving = parameters["serving"]
    datasets = serving.get("DATASETS") or {}
    errors = list(dataset_declaration_errors(
        datasets, tables=serving["TABLES"], reserved_schemas=[serving["SCHEMA"]]
    ))
    scope = serving.get("DATASET_SCOPE") or {}
    if datasets:
        errors.extend(
            f"DATASET_SCOPE.{key}: a positive integer is expected"
            for key in ("PRODUCT_LEVEL", "RECENT_YEARS", "FLOW_YEARS")
            if not isinstance(scope.get(key), int) or isinstance(scope.get(key), bool) or scope[key] < 1
        )
    if errors:
        return errors

    # Variables des requêtes : tables sources et fragments générés, comme à la publication
    _, tables = source_tables(
        eurostat=parameters["eurostat"], comtrade=parameters["comtrade"],
        vulnerabilities=parameters["vulnerabilities"], synthesis=parameters["synthesis"],
    )
    context = serving_context(tables, params=serving, runtime=parameters["runtime"])
    known = set(context.sources) | set(context.fragments)
    for name, declaration in datasets.items():
        if "SQL" in declaration:
            unknown = sorted(set(Template(str(declaration["SQL"])).get_identifiers()) - known)
            errors.extend(f"DATASETS.{name}.SQL: unknown variable ${variable}" for variable in unknown)
    return errors
