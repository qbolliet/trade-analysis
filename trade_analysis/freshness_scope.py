"""Scope filters of a one-off forcing, declared by the trade project.

A forcing (``FORCE_STEPS``, ``FORCE_METRICS``, ``FORCE_METHODS``) may be
restricted to a scope of units. The generic mechanism
(:class:`armature.freshness.ForceSpec`) knows no unit dimension: this module
declares the four filters of the trade pipeline, read under ``FORCE_SCOPE`` in
the ``runtime`` parameters (``REPORTERS``, ``PRODUCTS``, ``PERIODS``,
``VINTAGES``) and overridden by the environment variables ``FORCE_REPORTERS``,
``FORCE_PRODUCTS``, ``FORCE_PERIODS`` and ``FORCE_VINTAGES``.

Their order is the order of the scope fields in the ``forced`` run tag
(``steps=partners;metrics=HHI;reporters=FR``).
"""
# Importation des modules
# Modules de base
from typing import Tuple

# Modules du package
from armature.freshness import ScopeFilter

# Filtres de périmètre du forçage, dans l'ordre du tag « forced »
FORCE_SCOPE_FILTERS: Tuple[ScopeFilter, ...] = (
    # Codes pays déclarants
    ScopeFilter("reporters", ("reporter",)),
    # Préfixes de codes produits : « 85 » couvre tout le chapitre
    ScopeFilter("products", ("product",), by_prefix=True),
    # Périodes, quel que soit le nom de la dimension de l'étape
    ScopeFilter("periods", ("period", "year", "TIME_PERIOD")),
    # Millésime d'un modèle BACI ou réseau, classification d'une unité partenaire,
    # millésime SH de rattachement d'un contexte de synthèse
    ScopeFilter("vintages", ("vintage", "classification", "hs_vintage")),
)
