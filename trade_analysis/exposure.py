"""Catalogs of the trade project exposed to the read API of a platform.

The serving catalog of each deployed environment holds datasets at the data
contract (``serving.DATASETS``): self-described schemas that the shared read
API of a platform serves without knowing the project. ``kedro trade
api-fragment`` writes, from the parameters of each environment, the block of
``deploy/platform/project.yaml`` that declares its catalog to the platform; the
API reads it with the read-only role ``trade_reader``.

The production (``cloud``) and the acceptance environment (``demo``) have their
own serving database, so each is exposed in its own block: the platform refuses
a catalog whose database is not declared in the same environment.
"""
# Importation des modules
# Modules de base
from typing import Any, List, Mapping

# Socle
from armature.deploy.platform import ApiCatalog, ApiExposure

# Secret du rôle de lecture seule `trade_reader`, tenu par l'opérateur PostgreSQL de la plateforme
READER_SECRET = "trade-reader-password"
# Environnements déployés, chacun avec son catalogue de service
EXPOSED_ENVIRONMENTS = ("cloud", "demo")


# Catalogues exposés
def api_catalogs(parameters: Mapping[str, Any]) -> List[ApiCatalog]:
    """Return the exposed catalog of an environment: its serving catalog and its datasets.

    Args:
        parameters: Project parameters of the deployed environment.

    Returns:
        One catalog named like its database, limited to the declared datasets.

    Raises:
        KeyError: If the serving parameters lack ``DBNAME`` or ``DATA_PATH``.

    Examples:
        >>> serving = {"DBNAME": "serving", "DATA_PATH": "trade/datasets/serving/",
        ...            "DATASETS": {"vulnerability_scores": {}}}
        >>> catalog = api_catalogs({"serving": serving})[0]
        >>> catalog.name, catalog.schemas
        ('serving', ('vulnerability_scores',))
    """
    serving = parameters["serving"]
    return [ApiCatalog(
        name=serving["DBNAME"],
        database=serving["DBNAME"],
        data_path=serving["DATA_PATH"],
        schemas=tuple(serving.get("DATASETS") or ()),
        secret=READER_SECRET,
    )]


# Exposition déclarée aux commandes du projet
EXPOSURE = ApiExposure(api_catalogs, environments=EXPOSED_ENVIRONMENTS)
