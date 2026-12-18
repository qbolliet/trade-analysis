"""Kedro project settings for the trade vulnerability pipeline.

Every value comes from :func:`armature.kedro.settings.project_settings`, which
guarantees the invariants of the production skeleton (soft merge of the
parameters, configuration resolvers, order of the hooks, guarded MLflow hook
instead of the kedro-mlflow one). ``CONF_SOURCE`` and ``CONFIG_LOADER_ARGS``
are also the single source of the arguments of
:func:`armature.kedro.config.load_parameters`, which reproduces the Kedro
configuration merge outside a Kedro session (configuration checks, tests).
"""
# Importation des modules
from armature.kedro.settings import project_settings
from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS

# Réglages du projet :
# - espace de noms `trade` : résolveurs `trade.env` (variables du suivi MLflow posées
#   dans les pods par le rendu Argo) et `trade.test_root` (racine temporaire
#   TRADE_TEST_ROOT de l'environnement test), commandes `kedro trade …` ;
# - source de configuration : dossier existant `config/` (et non `conf/`) ;
# - environnements : base (paramètres de production, versionnés), local (par défaut :
#   surcharges de poste, non versionnées), cloud (production, exécutée dans Argo), demo
#   (recette permanente : périmètre réduit de données réelles), test (exécution locale complète sur données simulées) ;
# - filtres de périmètre d'un forçage ponctuel (pays, produits, périodes, millésimes),
#   décrits dans le tag `forced` des runs MLflow.
_SETTINGS = project_settings(
    "trade",
    test_root_env="TRADE_TEST_ROOT",
    scope_filters=FORCE_SCOPE_FILTERS,
    conf_source="config",
)

CONF_SOURCE = _SETTINGS.conf_source
CONFIG_LOADER_CLASS = _SETTINGS.config_loader_class
CONFIG_LOADER_ARGS = _SETTINGS.config_loader_args
HOOKS = _SETTINGS.hooks
DISABLE_HOOKS_FOR_PLUGINS = _SETTINGS.disable_hooks_for_plugins
