"""Steps of the trade pipeline whose fingerprints may be invalidated.

Declarations handed to ``kedro trade invalidate-freshness`` (see
:mod:`armature.kedro.invalidation` for the procedure): the five steps holding
a freshness registry, the dimensions of their units, the names of their
fingerprints and the flow directions qualifying a metric name
(``HHI/export``).

Examples of the procedure::

    # HHI corrigé : recalcul de HHI (et des autres métriques) sur toutes les unités
    kedro trade invalidate-freshness --step partners --metrics HHI
    # Aperçu, sans écriture, restreint à deux reporters
    kedro trade invalidate-freshness --step partners --metrics HHI --reporters "FR;DE" --dry-run
    # Un seul sens de flux : nom qualifié par le sens
    kedro trade invalidate-freshness --step partners --metrics HHI/export
    # Étape BACI corrigée : réestimation du millésime HS2017
    kedro trade invalidate-freshness --step baci --vintages HS2017
    # Méthode de synthèse corrigée : recalcul de cette méthode (et du consensus)
    kedro trade invalidate-freshness --step synthesis --metrics critic_sum
    # Toute la synthèse, sur une seule période
    kedro trade invalidate-freshness --step synthesis --periods 2023
    # Curseurs DuckLake de la synthèse réinitialisés : relecture complète de ses sources
    kedro trade invalidate-freshness --step synthesis --reset-cursor

The registries are those of the Kedro catalog of the environment (``--env``,
else ``KEDRO_ENV``, else ``local``), as the steps themselves read them.
"""
# Importation des modules
# Modules de base
from typing import Any, FrozenSet, Mapping, Tuple

# Modules du package
from armature.kedro.invalidation import InvalidableStep, Invalidation
from kedro_pipeline.freshness_scope import FORCE_SCOPE_FILTERS

# Empreinte des tables de passage des unités partenaires historiques (même nom que
# dans l'étape des vulnérabilités partenaires)
CONCORDANCE_FINGERPRINT = "concordance"
# Empreinte des pseudo-méthodes de consensus de la synthèse (même nom que dans l'étape
# de synthèse)
CONSENSUS_FINGERPRINT = "consensus"
# Dimensions des contextes de la synthèse et de la cohérence (clés de contexte de la
# synthèse : millésime SH, fréquence, flux, indicateur, période)
CONTEXT_DIMENSIONS: FrozenSet[str] = frozenset({"hs_vintage", "freq", "flow", "indicators", "TIME_PERIOD"})


# Noms d'empreintes de l'étape des vulnérabilités partenaires
def partner_names(parameters: Mapping[str, Any]) -> Tuple[str, ...]:
    """Names whose fingerprint the partner step records.

    One fingerprint per metric, plus the fingerprint of the correspondence
    tables the historical units were converted with (``concordance``).

    Args:
        parameters: Merged parameters of the environment (unused: the metrics
            are those of the methodology).

    Returns:
        The names, in registry order.

    Examples:
        >>> partner_names({})
        ('HHI', 'CDI2', 'CDI3', 'concordance')
    """
    from tradestat.trade.vulnerabilities import DEFAULT_METRIC_CLASSES

    return (*(cls.name for cls in DEFAULT_METRIC_CLASSES), CONCORDANCE_FINGERPRINT)


# Noms d'empreintes de l'étape des vulnérabilités de réseau
def network_names(parameters: Mapping[str, Any]) -> Tuple[str, ...]:
    """Names whose fingerprint the network step records: one per metric.

    Args:
        parameters: Merged parameters of the environment (unused).

    Returns:
        The names, in registry order.
    """
    from tradestat.trade.vulnerabilities import DEFAULT_NETWORK_METRIC_CLASSES

    return tuple(cls.name for cls in DEFAULT_NETWORK_METRIC_CLASSES)


# Noms d'empreintes de l'étape de synthèse
def synthesis_names(parameters: Mapping[str, Any]) -> Tuple[str, ...]:
    """Names whose fingerprint the synthesis step records.

    One fingerprint per configured method, one for the consensus
    (``consensus``) and one for its input selection, named after the step
    (``synthesis``: invalidating it recomputes every method).

    Args:
        parameters: Merged parameters of the environment (``synthesis`` block).

    Returns:
        The names, in registry order.

    Examples:
        >>> synthesis_names({"synthesis": {"SYNTHESIS": {"PARAMETERS": {
        ...     "methods": [{"name": "my_mean", "kind": "rank_mean"}]}}}})
        ('synthesis', 'consensus', 'my_mean')
    """
    from kedro_pipeline.steps._config import synthesis_config_from_params

    block = (parameters.get("synthesis") or {}).get("SYNTHESIS") or {}
    config = synthesis_config_from_params(block.get("PARAMETERS") or {})
    return ("synthesis", CONSENSUS_FINGERPRINT, *(spec.name for spec in config.methods))


# Sens de flux qualifiant un nom de métrique (`HHI/export`)
def flow_qualifiers() -> Tuple[str, ...]:
    """Flow directions accepted as qualifiers of a metric name.

    Returns:
        The flow directions of the methodology.

    Examples:
        >>> sorted(flow_qualifiers())
        ['export', 'import']
    """
    from tradestat.trade.vulnerabilities import FLOW_NAMES

    return tuple(FLOW_NAMES)


# Déclarations d'invalidation du projet, dans l'ordre de l'option --step
INVALIDATION = Invalidation(
    steps=(
        InvalidableStep("partners", frozenset({"classification", "reporter", "product"}), partner_names),
        InvalidableStep("network", frozenset({"vintage"}), network_names),
        InvalidableStep("baci", frozenset({"vintage"})),
        InvalidableStep("synthesis", CONTEXT_DIMENSIONS, synthesis_names),
        InvalidableStep("coherence", CONTEXT_DIMENSIONS),
    ),
    scope_filters=FORCE_SCOPE_FILTERS,
    qualifiers=flow_qualifiers,
)
