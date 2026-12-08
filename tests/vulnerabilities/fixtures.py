"""Données fictives déterministes des tests de vulnérabilité de réseau.

Une table BACI réconciliée à trois produits sur deux années, tirée avec
``numpy.random.default_rng(0)`` : ``P1`` a un exportateur dominant, ``P2`` un
importateur dominant, ``P3`` est équilibré. Copie, limitée à ce que le projet
utilise, du jeu de données des tests de sens de la méthodologie (``tradestat``).
"""

from __future__ import annotations

from typing import List

import numpy as np
import pandas as pd

# Graphe fictif
COUNTRIES = ("A", "B", "C", "D", "E", "F")
NETWORK_PRODUCTS = ("P1", "P2", "P3")
YEARS = (2020, 2021)
CLASSIFICATION = "HS2017"


# Fonction de construction de la table BACI réconciliée fictive
def network_frame() -> pd.DataFrame:
    """Build a BACI-like reconciled flow table with oriented concentrations.

    ``P1``: exporter ``A`` supplies most of every importer; ``P2``: importer
    ``A`` absorbs most of every exporter's sales; ``P3``: balanced flows.

    Returns:
        Rows ``classification x product x year x exporter x importer`` with a
        ``reconciled_value`` column.

    Examples:
        >>> network_frame()["product"].nunique()
        3
    """
    rng = np.random.default_rng(0)
    rows: List[dict] = []
    for year in YEARS:
        for product in NETWORK_PRODUCTS:
            for exporter in COUNTRIES:
                for importer in COUNTRIES:
                    if exporter == importer or rng.uniform() < 0.2:
                        continue
                    value = float(rng.uniform(1.0, 10.0))
                    if product == "P1" and exporter == "A":
                        value *= 50
                    if product == "P2" and importer == "A":
                        value *= 50
                    rows.append(
                        {
                            "classification": CLASSIFICATION, "product": product,
                            "year": year, "exporter": exporter, "importer": importer,
                            "reconciled_value": value,
                        }
                    )
    return pd.DataFrame(rows)
