"""Sources of the methodological lock of the trade pipeline.

For every methodological name whose results carry a freshness fingerprint (a
partner or network metric, the BACI reconciliation, the concordance of
historical vintages, the synthesis, the coherence diagnostics), the code its
values depend on. Sources are import names: ``package.module`` for a whole
module, ``package.module::Class`` for one of its definitions. A change of that
code must be decided in the lock (``--bump`` when values change, ``--accept``
otherwise) before the CI passes.
"""
# Importation des modules
from __future__ import annotations
# Modules de base
from typing import Mapping, Tuple

# Modules partagés par les familles de métriques
_VULNERABILITY_SHARED = (
    "tradestat.trade.vulnerabilities.base",
    "tradestat.trade.vulnerabilities.runner",
    "tradestat.trade.methodology",
)
_NETWORK_SHARED = (*_VULNERABILITY_SHARED, "tradestat.trade.vulnerabilities.graph")
_PARTNER_METRICS = {
    "HHI": "HerfindahlHirschmanIndex",
    "CDI2": "ConcentrationDependencyIndex2",
    "CDI3": "ConcentrationDependencyIndex3",
}
_NETWORK_METRICS = {
    "CENTRALITY_RISK": "WeightedOutdegreeCentralityRisk",
    "CLUSTERING_W": "WeightedClusteringCoefficient",
    "DIAMETER": "NetworkDiameter",
    "WORLD_HHI": "WorldExportConcentration",
    "SPOF": "SinglePointOfFailureRisk",
    "SPOF_DECILE": "SinglePointOfFailureDecile",
}
_AGGREGATION = "tradestat.trade.aggregation"

# Code dont dépendent les valeurs de chaque nom méthodologique (empreintes du même nom)
METHODOLOGY_SOURCES: Mapping[str, Tuple[str, ...]] = {
    **{
        name: (f"tradestat.trade.vulnerabilities.metrics::{cls}", *_VULNERABILITY_SHARED)
        for name, cls in _PARTNER_METRICS.items()
    },
    **{
        name: (f"tradestat.trade.vulnerabilities.network_metrics::{cls}", *_NETWORK_SHARED)
        for name, cls in _NETWORK_METRICS.items()
    },
    # Conversion des lignes historiques vers un millésime SH antérieur (partenaires)
    "concordance": ("tradestat.trade.processing.classification",),
    # Redressement BACI : toutes les étapes sont couplées (une empreinte par millésime)
    "baci": (
        "tradestat.trade.processing.baci",
        "tradestat.trade.processing.streaming",
        "tradestat.trade.processing.aggregation",
        "tradestat.trade.processing.classification",
    ),
    # Synthèse multicritère : toutes les méthodes et le consensus. `diagnostics` porte la
    # profondeur effective et l'acceptabilité de rang du SMAA, dont dépendent ses valeurs
    "synthesis": tuple(
        f"{_AGGREGATION}.{module}"
        for module in (
            "base", "diagnostics", "estimators", "functions", "methods", "optimal_transport",
            "pareto", "preprocessing", "runner", "synthesis", "weights",
        )
    ),
    # Diagnostics de cohérence (empreinte globale)
    "coherence": (f"{_AGGREGATION}.coherence", f"{_AGGREGATION}.diagnostics"),
}
