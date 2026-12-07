"""Run metrics and MLflow steps specific to the trade computations.

The generic run tracking (:mod:`armature.tracking.publish`) knows neither the
HS vintages nor the trade flow directions: this module holds the two project
conventions it is given.

* :func:`vintage_step` — the MLflow step of a unit labelled by an HS vintage
  (its year), injected into :func:`armature.tracking.publish.node_unit_runs`
  so that each metric of a multi-vintage node draws one point per vintage;
* :func:`flow_run_metrics` — the metrics of a vulnerability run, prefixed by
  family and flow direction.
"""
# Importation des modules
# Modules de base
import re
from typing import Any, Dict, Optional


# Motif d'un libellé de millésime (« HS2017 ») : lettres puis année sur quatre chiffres
_VINTAGE_LABEL = re.compile(r"^[A-Za-z]+(\d{4})$")


# Fonction du step MLflow d'une unité
def vintage_step(label: str) -> Optional[int]:
    """Return the MLflow step of a unit labelled by an HS vintage: its year.

    Args:
        label: Unit label (``"HS2017"``).

    Returns:
        The year, ``None`` when the label is not a vintage.

    Examples:
        >>> vintage_step("HS2017"), vintage_step("coverage")
        (2017, None)
    """
    match = _VINTAGE_LABEL.match(str(label))
    return int(match.group(1)) if match else None


# Fonction des métriques d'un calcul de vulnérabilités, préfixées par famille et par sens
def flow_run_metrics(report: Any, family: str) -> Dict[str, float]:
    """MLflow metrics of a vulnerability run, prefixed by family and direction.

    The vulnerability runners diagnose each flow direction on its own
    (``report.flows``); the prefix is applied here, by the caller, so that the
    import and export distributions are never mixed:
    ``partners/import/HHI/mean``, ``network/export/SPOF/mean``.

    Args:
        report: ``VulnerabilityReport`` or ``NetworkVulnerabilityReport`` whose
            ``flows`` holds one sub-report per direction.
        family: Family prefix (``"partners"`` or ``"network"``).

    Returns:
        Slash-separated metric names mapped to their values.

    Examples:
        >>> from tradestat.trade.vulnerabilities import VulnerabilityReport
        >>> report = VulnerabilityReport(flows={"export": VulnerabilityReport(cells=3)})
        >>> flow_run_metrics(report, "partners")["partners/export/cells/n_total"]
        3.0
    """
    from armature.tracking import rekey_metrics

    metrics: Dict[str, float] = {}
    for flow, sub in report.flows.items():
        metrics.update(rekey_metrics(sub.to_metrics(prefix=f"{family}.{flow}")))
    return metrics
