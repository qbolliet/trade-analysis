"""Kedro datasets of the trade project, beside the generic ones of :mod:`armature.kedro.datasets`.

* :class:`ConcordanceCacheDataset` — the location of the shared cache of HS
  correspondence tables (Parquet), exchanged between the BACI preparation and
  the partner metrics to order them; nothing is read.
"""
# Importation des modules
# Modules de base
from dataclasses import dataclass
from typing import Any, Dict, Optional

# Kedro
from kedro.io import AbstractDataset, DatasetError


# Poignée du cache des tables de correspondance SH
@dataclass(frozen=True)
class ConcordanceCache:
    """Location of the shared cache of HS correspondence tables (Parquet).

    Written by the BACI preparation (and completed by the partner metrics when
    a historical vintage needs a missing pair); exchanged between nodes to
    order them, the steps reading the very same location in their parameters.

    Attributes:
        path: Root directory of the cache (``baci.CLASSIFICATIONS.CONCORDANCE_PATH``).
        bucket: S3 bucket, ``None`` for a local cache (``baci.BUCKET``).
    """

    path: str
    bucket: Optional[str] = None


# Dataset du cache des tables de correspondance
class ConcordanceCacheDataset(AbstractDataset[ConcordanceCache, ConcordanceCache]):
    """Dataset whose data is the location of the correspondence-table cache.

    ``load`` never reads the cache (it may not exist yet: the partner metrics
    of the daily run do not wait for BACI); ``save`` only checks the identity
    of the location returned by the node.

    Args:
        cache_path: Root directory of the cache, relative to ``bucket`` (not
            named ``path``: Kedro would turn a relative ``path`` argument into a
            local absolute path).
        bucket: S3 bucket, ``None`` for a local cache.
        metadata: Free metadata, ignored by Kedro.

    Examples:
        >>> ConcordanceCacheDataset(cache_path="trade/unsd", bucket="b").load()
        ConcordanceCache(path='trade/unsd', bucket='b')
    """

    def __init__(
        self,
        *,
        cache_path: str,
        bucket: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._cache = ConcordanceCache(str(cache_path), bucket)
        self.metadata = metadata

    def load(self) -> ConcordanceCache:
        """Return the cache location (nothing read)."""
        return self._cache

    def save(self, data: ConcordanceCache) -> None:
        """Accept back the cache location the node prepared.

        Args:
            data: Location returned by the node.

        Raises:
            DatasetError: If ``data`` designates another cache.
        """
        if data != self._cache:
            raise DatasetError(f"Concordance cache {data} returned for the dataset of {self._cache}")

    def designation(self) -> ConcordanceCache:
        """Return what the dataset designates, compared by ``kedro trade config-check``.

        Returns:
            The cache location (nothing read).
        """
        return self._cache

    def _describe(self) -> Dict[str, Any]:
        """Describe the dataset."""
        return {"path": self._cache.path, "bucket": self._cache.bucket}
