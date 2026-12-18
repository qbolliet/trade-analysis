"""Clients d'API factices de l'environnement Kedro ``test`` (aucun appel réseau).

Le catalogue de ``config/test/`` désigne ces classes à la place des clients
``statflows`` (datasets ``clients.*``) : le pipeline complet tourne alors sur un
petit monde simulé (10 pays, 4 produits SH6, 2018-2022), sans réseau ni secret.

* :func:`simulated_world` — flux bilatéraux « vrais » du monde, en valeur (USD) et en
  poids (kg), déterministes : offre et demande croissantes avec la taille du pays,
  pénalité entre régions, effet propre à chaque couple, tendance et bruit annuels.
* :class:`FakeComtradeClient` — ``ComtradeClient`` dont seuls les appels réseau sont
  remplacés : les déclarations tariffline sont tirées du monde simulé (exportations
  valorisées FOB, importations CIF ou FOB selon le déclarant, bruit de déclaration,
  quantités parfois absentes, lignes « Areas, nes » et « World »), les métadonnées de
  référence (codelists) sont construites ici. Il écrit aussi, au besoin, les fichiers
  de gravité CEPII du monde sous la racine de test (lus par la préparation BACI).
* :class:`FakeEurostatClient` — client Comext minimal : structure du dataflow,
  codelists et observations construites depuis le même monde ; une requête déjà
  téléchargée ne renvoie rien (comme l'API sans nouvelle publication).
* :class:`FakeUNSDClient` — tables de correspondance SH identité sur les produits
  du monde.

Ce module est autonome (il n'importe pas ``conftest``) : la session Kedro
l'importe par son chemin pointé ``tests.pipeline.fakes``.
"""

from __future__ import annotations

import functools
import itertools
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np
import pandas as pd
from statflows import ComtradeClient

# Pays du monde simulé : (ISO3, ISO2, code M49, taille, région)
COUNTRIES = (
    ("FRA", "FR", 251, 3.0, "EU"),
    ("DEU", "DE", 276, 4.0, "EU"),
    ("ITA", "IT", 380, 2.0, "EU"),
    ("CHN", "CN", 156, 18.0, "ASIA"),
    ("USA", "US", 842, 27.0, "NORTH_AMERICA"),
    ("JPN", "JP", 392, 4.0, "ASIA"),
    ("KOR", "KR", 410, 2.0, "ASIA"),
    ("COD", "CD", 180, 0.1, "AFRICA"),
    ("CAN", "CA", 124, 2.0, "NORTH_AMERICA"),
    ("BRA", "BR", 76, 2.0, "SOUTH_AMERICA"),
)
# Produits SH6 (millésime HS2017) et leurs libellés
PRODUCTS = {
    "280519": "Alkali or alkaline-earth metals",
    "300490": "Medicaments, n.e.s.",
    "810510": "Cobalt mattes and unwrought cobalt",
    "854110": "Diodes",
}
# Graine et années simulées
SEED = 20261009
YEARS: Tuple[int, ...] = (2018, 2019, 2020, 2021, 2022)


# ──────────────────────────────────────────────────────────────────────
# Monde simulé : flux bilatéraux vrais
# ──────────────────────────────────────────────────────────────────────

# Paramètres du modèle de flux
# - probabilité qu'un couple exportateur → importateur échange un produit ;
# - part des pays producteurs d'un produit (au moins deux) ;
# - élasticités de l'offre et de la demande à la taille, pénalité inter-régions (log) ;
# - écarts-types de l'effet de couple, du bruit annuel et de la dérive de l'offre (log) ;
# - croissance tendancielle, commerce mondial médian d'un produit (USD), valeur minimale
#   d'un flux (USD) et prix unitaire médian (USD/kg).
DENSITY = 0.8
PRODUCER_SHARE = 0.6
SUPPLY_SIZE_EXPONENT, DEMAND_SIZE_EXPONENT, REGION_PENALTY = 0.8, 0.9, 1.2
PAIR_SIGMA, FLOW_SIGMA, SUPPLY_DRIFT_SIGMA = 0.3, 0.15, 0.12
TREND_GROWTH, WORLD_TRADE_MEDIAN, MIN_VALUE, UNIT_PRICE_MEDIAN = 0.03, 1.5e8, 100.0, 6.0
# Concentration de l'offre par préfixe SH (défaut 1.0) et avantage d'un fournisseur
# (log, additif) : le cobalt est concentré et dominé par la République démocratique du Congo
CONCENTRATION_BY_PREFIX = {"8105": 0.5}
SUPPLIER_BIAS = {"8105": {"COD": 5.0}}


# Générateur aléatoire indépendant par usage, produit et année
def _rng(*key: int) -> np.random.Generator:
    return np.random.default_rng([SEED, *key])


# Trajectoires d'un produit sur toutes les années, calculées une fois par processus
@functools.lru_cache(maxsize=None)
def _paths(product: str) -> Tuple[np.ndarray, np.ndarray]:
    """Simulate the value (USD) and weight (kg) arrays ``(year, exporter, importer)``.

    Args:
        product: HS6 product code.

    Returns:
        Tuple ``(value, weight)`` of shape ``(len(YEARS), N, N)``, zero where no
        flow exists.
    """
    size = np.array([country[3] for country in COUNTRIES])
    region = np.array([country[4] for country in COUNTRIES])
    iso3 = np.array([country[0] for country in COUNTRIES])
    n = len(COUNTRIES)
    rng = _rng(1, int(product))
    gamma = next((v for p, v in CONCENTRATION_BY_PREFIX.items() if product.startswith(p)), 1.0)
    bias = next((v for p, v in SUPPLIER_BIAS.items() if product.startswith(p)), {})
    # Producteurs du produit : tirage, fournisseurs favorisés compris, au moins deux
    producer = rng.random(n) < PRODUCER_SHARE
    producer |= np.isin(iso3, list(bias))
    if producer.sum() < 2:
        producer[rng.choice(n, size=2, replace=False)] = True
    log_supply = (
        SUPPLY_SIZE_EXPONENT * np.log(size) + gamma * rng.standard_normal(n)
        + np.array([bias.get(code, 0.0) for code in iso3])
    )
    log_demand = DEMAND_SIZE_EXPONENT * np.log(size) + 0.5 * rng.standard_normal(n)
    exists = (rng.random((n, n)) < DENSITY) & producer[:, None]
    np.fill_diagonal(exists, False)
    resistance = -REGION_PENALTY * (region[:, None] != region[None, :]) + PAIR_SIGMA * rng.standard_normal((n, n))
    supply = log_supply[None, :] + SUPPLY_DRIFT_SIGMA * np.cumsum(rng.standard_normal((len(YEARS), n)), axis=0)
    noise = FLOW_SIGMA * rng.standard_normal((len(YEARS), n, n))
    raw = np.exp(supply[:, :, None] + log_demand[None, None, :] + resistance[None, :, :] + noise) * exists
    # Normalisation au commerce mondial du produit, croissant avec la tendance
    totals = WORLD_TRADE_MEDIAN * np.exp(1.4 * rng.standard_normal()) * np.exp(
        TREND_GROWTH * (np.array(YEARS) - YEARS[0])
    )
    value = raw * (totals / raw.sum(axis=(1, 2)))[:, None, None]
    value = np.where(value >= MIN_VALUE, value, 0.0)
    unit_price = UNIT_PRICE_MEDIAN * np.exp(1.5 * rng.standard_normal())
    weight = value / unit_price * np.exp(0.15 * rng.standard_normal(value.shape))
    return value, weight


# Flux vrais d'un produit et d'une année
def simulated_world(product: str, year: int) -> Tuple[np.ndarray, np.ndarray]:
    """Return the true value (USD) and weight (kg) matrices ``(exporter, importer)``.

    Args:
        product: HS6 product code.
        year: Simulated year (one of :data:`YEARS`).

    Returns:
        Tuple ``(value, weight)`` of shape ``(N, N)``, rows and columns in the
        order of :data:`COUNTRIES`.

    Examples:
        >>> value, weight = simulated_world("810510", 2018)
        >>> value.shape == (len(COUNTRIES), len(COUNTRIES)) and bool((np.diag(value) == 0).all())
        True
    """
    value, weight = _paths(product)
    index = YEARS.index(int(year))
    return value[index], weight[index]


# ──────────────────────────────────────────────────────────────────────
# Déclarations Comtrade (tariffline)
# ──────────────────────────────────────────────────────────────────────

# Paramètres des erreurs de déclaration
# - probabilité qu'une déclaration existe, qu'un déclarant manque une année entière ;
# - bruit relatif des valeurs et des poids déclarés ;
# - marge CIF des importations (moyenne, écart-type) et déclarants valorisant FOB ;
# - part des déclarations sans quantité, part d'un total déclarée « Areas, nes ».
REPORT_PROBABILITY, REPORTER_MISSING_YEAR = 0.9, 0.03
VALUE_NOISE_SIGMA, WEIGHT_NOISE_SIGMA = 0.06, 0.10
CIF_MARKUP_MEAN, CIF_MARKUP_SIGMA, FOB_IMPORT_REPORTERS = 0.06, 0.02, ("CAN",)
NO_QUANTITY_SHARE, NES_SHARE = 0.1, 0.02
# Code de nomenclature déclaré et unité de quantité (kilogrammes ; -1 : sans quantité)
CLASSIFICATION_CODE, QUANTITY_UNIT = "H5", 8
# Codes Comtrade des agrégats de partenaires : (code, libellé, ISO)
_WORLD, _NES = (0, "World", "W00"), (899, "Areas, nes", "X1")
# Ordre des colonnes d'une ligne tariffline
TARIFFLINE_COLUMNS = (
    "typeCode", "freqCode", "refPeriodId", "refYear", "refMonth", "period",
    "reporterCode", "reporterDesc", "reporterISO",
    "flowCode", "flowDesc",
    "partnerCode", "partnerDesc", "partnerISO",
    "partner2Code", "partner2Desc", "partner2ISO",
    "classificationCode", "cmdCode", "cmdDesc",
    "customsCode", "customsDesc", "mosCode", "motCode", "motDesc",
    "qtyUnitCode", "qtyUnitAbbr", "altQtyUnitCode", "altQtyUnitAbbr",
    "qty", "altQty", "netWgt", "grossWgt", "cifvalue", "fobvalue", "primaryValue",
    "isReported", "isAggregate",
)


# Déclarations (exportations et importations) d'un produit et d'une année
def _declarations(product: str, year: int) -> pd.DataFrame:
    """Draw the declarations of one product-year, with their aggregate lines.

    Each true flow may be declared by its exporter (valued FOB) and by its importer
    (valued CIF, or FOB for the reporters of :data:`FOB_IMPORT_REPORTERS`), each side
    with its own noise: mirror flows disagree the way real ones do.

    Args:
        product: HS6 product code.
        year: Simulated year.

    Returns:
        One row per declaration: ``reporter`` and ``partner`` indices into
        :data:`COUNTRIES` (``-2``: "Areas, nes", ``-3``: "World"), ``flow``
        (``"M"``/``"X"``), ``cif``, ``fob``, ``netwgt``, ``qty`` and ``unit``.
    """
    value, weight = simulated_world(product, year)
    exporter, importer = np.nonzero(value)
    true_value, true_weight = value[exporter, importer], weight[exporter, importer]
    n_flows = len(true_value)
    rng = _rng(2, int(product), int(year))
    report = rng.random((2, n_flows)) < REPORT_PROBABILITY
    value_noise = 1 + VALUE_NOISE_SIGMA * rng.standard_normal((2, n_flows))
    weight_noise = 1 + WEIGHT_NOISE_SIGMA * rng.standard_normal((2, n_flows))
    markup = np.clip(CIF_MARKUP_MEAN + CIF_MARKUP_SIGMA * rng.standard_normal(n_flows), 0.0, None)
    no_quantity = rng.random((2, n_flows)) < NO_QUANTITY_SHARE
    # Déclarants absents une année entière (indépendamment du produit)
    present = _rng(3, int(year)).random(len(COUNTRIES)) >= REPORTER_MISSING_YEAR
    iso3 = np.array([country[0] for country in COUNTRIES])
    fob_importer = np.isin(iso3[importer], FOB_IMPORT_REPORTERS)
    import_value = true_value * value_noise[1]
    sides = (
        # Exportations : FOB, déclarées par l'exportateur
        (report[0] & present[exporter], exporter, importer, "X",
         np.zeros(n_flows), true_value * value_noise[0], 0),
        # Importations : CIF, ou FOB pour quelques déclarants
        (report[1] & present[importer], importer, exporter, "M",
         np.where(fob_importer, 0.0, import_value * (1 + markup)), np.where(fob_importer, import_value, 0.0), 1),
    )
    frames = []
    for selected, reporter, partner, flow, cif, fob, side in sides:
        netwgt = true_weight[selected] * weight_noise[side][selected]
        missing = no_quantity[side][selected]
        frames.append(pd.DataFrame({
            "reporter": reporter[selected], "partner": partner[selected], "flow": flow,
            "cif": cif[selected], "fob": fob[selected], "netwgt": netwgt,
            "qty": np.where(missing, 0.0, netwgt), "unit": np.where(missing, -1, QUANTITY_UNIT),
        }))
    rows = pd.concat(frames, ignore_index=True)
    if rows.empty:
        return rows
    # Lignes « Areas, nes » (une part du total de la moitié des déclarants-flux) et
    # « World » (somme de toutes les lignes déclarées, « nes » incluses)
    measures = ["cif", "fob", "netwgt", "qty"]
    totals = rows.groupby(["reporter", "flow"], as_index=False)[measures].sum()
    nes = totals[_rng(4, int(product), int(year)).random(len(totals)) < 0.5].copy()
    nes[measures] = nes[measures] * NES_SHARE
    nes["partner"], nes["unit"], nes["qty"] = -2, -1, 0.0
    world = pd.concat([totals, nes[totals.columns]]).groupby(["reporter", "flow"], as_index=False)[measures].sum()
    world["partner"], world["unit"], world["qty"] = -3, -1, 0.0
    return pd.concat([rows, nes, world], ignore_index=True)


# Lignes tariffline déclarées pour des produits une année donnée
def tariffline(
    year: int,
    products: Sequence[str],
    *,
    reporters: Optional[Sequence[int]] = None,
    partners: Optional[Sequence[int]] = None,
    flows: Sequence[str] = ("M", "X"),
) -> pd.DataFrame:
    """Build the tariffline rows of the simulated world for some products in a year.

    Args:
        year: Declared year (outside :data:`YEARS`: no row).
        products: HS6 product codes.
        reporters: M49 codes of the reporters kept (``None``: all).
        partners: M49 codes of the partners kept (``None``: all).
        flows: Flow codes kept (``"M"``, ``"X"``).

    Returns:
        Rows with the columns of :data:`TARIFFLINE_COLUMNS`.

    Examples:
        >>> rows = tariffline(2019, ["810510"], reporters=[251])
        >>> set(rows["reporterCode"]) == {251} and {0, 899} >= set(rows.query("isAggregate")["partnerCode"])
        True
    """
    empty = pd.DataFrame(columns=list(TARIFFLINE_COLUMNS))
    if int(year) not in YEARS:
        return empty
    frames = [_declarations(product, year).assign(product=product) for product in products]
    rows = pd.concat([frame for frame in frames if not frame.empty] or [empty], ignore_index=True)
    if rows.empty:
        return empty
    m49 = np.array([country[2] for country in COUNTRIES])
    iso3 = np.array([country[0] for country in COUNTRIES])
    names = np.array([country[0].title() for country in COUNTRIES])
    reporter, partner = rows["reporter"].to_numpy(int), rows["partner"].to_numpy(int)
    individual = np.clip(partner, 0, None)
    nes, world = partner == -2, partner == -3
    reporter_code = m49[reporter]
    partner_code = np.select([nes, world], [_NES[0], _WORLD[0]], default=m49[individual])
    # Filtres de la requête : flux, déclarants, partenaires
    keep = rows["flow"].isin(list(flows)).to_numpy(copy=True)
    if reporters is not None:
        keep &= np.isin(reporter_code, list(reporters))
    if partners is not None:
        keep &= np.isin(partner_code, list(partners))
    rows, reporter, individual = rows[keep], reporter[keep], individual[keep]
    nes, world, partner_code = nes[keep], world[keep], partner_code[keep]
    if rows.empty:
        return empty
    unit = rows["unit"].to_numpy(int)
    out = pd.DataFrame({
        "typeCode": "C", "freqCode": "A", "refPeriodId": int(f"{year}0101"), "refYear": int(year),
        "refMonth": 52, "period": int(year),
        "reporterCode": m49[reporter].astype("int64"), "reporterDesc": names[reporter],
        "reporterISO": iso3[reporter],
        "flowCode": rows["flow"].to_numpy(), "flowDesc": np.where(rows["flow"] == "M", "Import", "Export"),
        "partnerCode": partner_code.astype("int64"),
        "partnerDesc": np.select([nes, world], [_NES[1], _WORLD[1]], default=names[individual]),
        "partnerISO": np.select([nes, world], [_NES[2], _WORLD[2]], default=iso3[individual]),
        "partner2Code": 0, "partner2Desc": _WORLD[1], "partner2ISO": _WORLD[2],
        "classificationCode": CLASSIFICATION_CODE,
        "cmdCode": rows["product"].to_numpy(), "cmdDesc": rows["product"].map(PRODUCTS).to_numpy(),
        "customsCode": "C00", "customsDesc": "TOTAL CPC", "mosCode": "0", "motCode": 0, "motDesc": "TOTAL MOT",
        "qtyUnitCode": unit, "qtyUnitAbbr": np.where(unit == QUANTITY_UNIT, "kg", "N/A"),
        "altQtyUnitCode": -1, "altQtyUnitAbbr": "N/A",
        "qty": rows["qty"].to_numpy(), "altQty": 0.0,
        "netWgt": rows["netwgt"].to_numpy(), "grossWgt": rows["netwgt"].to_numpy() * 1.02,
        "cifvalue": rows["cif"].to_numpy(), "fobvalue": rows["fob"].to_numpy(),
        "primaryValue": np.where(rows["cif"] > 0, rows["cif"], rows["fob"]),
        "isReported": ~world, "isAggregate": world,
    })
    return out[list(TARIFFLINE_COLUMNS)].reset_index(drop=True)


# ──────────────────────────────────────────────────────────────────────
# Observations Comext
# ──────────────────────────────────────────────────────────────────────

# Dataflow Comext et codelists de ses dimensions
COMEXT_DATAFLOW = "DS-045409"
# Types des colonnes d'une table Comext réelle : flux entier (1 = importation,
# 2 = exportation), période en texte, valeur flottante
COMEXT_DTYPES = {
    "freq": "object", "reporter": "object", "partner": "object", "product": "object",
    "flow": "int64", "indicators": "object", "TIME_PERIOD": "object", "OBS_VALUE": "float64",
}
_COMEXT_DIMENSIONS = (
    ("freq", None),
    ("reporter", "CXT_REPORTER"),
    ("partner", "CXT_PARTNER"),
    ("product", "CXT_PRODUCT"),
    ("flow", "CXT_FLOW"),
    ("indicators", "CXT_INDICATORS"),
)
# Conversion des valeurs en euros, codes des agrégats de partenaires et du déclarant
# « Union européenne », région des États membres
USD_TO_EUR = 0.92
WORLD_PARTNER, EXTRA_EU_PARTNER, INTRA_EU_PARTNER = "WORLD", "EXT_EU", "INT_EU"
UNION_REPORTER, EU_REGION = "EU27_2020", "EU"


# Mise en liste d'une valeur de dimension (scalaire → singleton, None → vide)
def _as_list(value: Any) -> List[Any]:
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


# Observations Comext d'un déclarant et d'un produit
def comext(
    reporter: str, product: str, dimensions: Mapping[str, Any], start_period: Optional[str] = None
) -> pd.DataFrame:
    """Build the Comext observations of one reporter and one product, every year.

    Values are the true flows in euros, quantities the true weights in hundreds of
    kilograms; each reporter-flow carries its individual partners, then the "world",
    extra-EU and (for a member state) intra-EU aggregates.

    Args:
        reporter: ISO2 code of a member state, or :data:`UNION_REPORTER`.
        product: Comext product code (its first six digits give the HS6 product).
        dimensions: Fixed dimensions of the query (``freq``, ``flow``,
            ``indicators``…); lists are expanded.
        start_period: First year kept (``None``: every simulated year).

    Returns:
        Observations with the columns and dtypes of :data:`COMEXT_DTYPES` (empty
        when the reporter is unknown or nothing is traded).

    Examples:
        >>> rows = comext("FR", "810510", {"freq": "A", "flow": [1, 2], "indicators": ["VALUE_IN_EUROS"]})
        >>> {"WORLD", "EXT_EU", "INT_EU"} <= set(rows["partner"]) and list(rows.columns) == list(COMEXT_DTYPES)
        True
    """
    iso2 = np.array([country[1] for country in COUNTRIES])
    member = np.array([country[4] == EU_REGION for country in COUNTRIES])
    union = reporter == UNION_REPORTER
    if not union and reporter not in set(iso2):
        return pd.DataFrame()
    first = int(start_period) if start_period else YEARS[0]
    flows, indicators = _as_list(dimensions.get("flow")), _as_list(dimensions.get("indicators"))
    # Code de flux et indicateur de la requête portant sur la valeur ou sur la quantité
    flow_code = {
        side: next((code for code in flows if str(code) == str(side)), side) for side in (1, 2)
    }
    indicator = {
        "value": next((code for code in indicators if "VALUE" in str(code).upper()), None),
        "weight": next((code for code in indicators if "QUANTITY" in str(code).upper()), None),
    }
    records = []
    for year in (y for y in YEARS if y >= first):
        value, weight = simulated_world(product[:6], year)
        for measure, matrix in (("value", value * USD_TO_EUR), ("weight", weight / 100.0)):
            if indicator[measure] is None:
                continue
            # Union : somme des États membres, vis-à-vis des seuls partenaires hors Union
            if union:
                imports, exports, partners = matrix[:, member].sum(axis=1), matrix[member, :].sum(axis=0), ~member
            else:
                index = int(np.flatnonzero(iso2 == reporter)[0])
                imports, exports = matrix[:, index], matrix[index, :]
                partners = np.arange(len(iso2)) != index
            for side, series in ((1, imports), (2, exports)):
                amounts = np.where(partners, series, 0.0)
                if amounts.sum() <= 0:
                    continue
                observed = [(str(code), float(amount)) for code, amount in zip(iso2, amounts) if amount > 0]
                observed += [(WORLD_PARTNER, float(amounts.sum())), (EXTRA_EU_PARTNER, float(amounts[~member].sum()))]
                if not union:
                    observed.append((INTRA_EU_PARTNER, float(amounts[member].sum())))
                records += [
                    (partner, flow_code[side], indicator[measure], str(year), amount)
                    for partner, amount in observed if amount > 0
                ]
    if not records:
        return pd.DataFrame()
    rows = pd.DataFrame(records, columns=["partner", "flow", "indicators", "TIME_PERIOD", "OBS_VALUE"])
    rows["reporter"], rows["product"] = reporter, product
    # Dimensions fixes restantes (fréquence…)
    for name, fixed in dimensions.items():
        if name not in rows.columns and not isinstance(fixed, list):
            rows[name] = fixed
    for column in COMEXT_DTYPES:
        if column not in rows.columns:
            rows[column] = None
    return rows[list(COMEXT_DTYPES)].astype(COMEXT_DTYPES).reset_index(drop=True)


# ──────────────────────────────────────────────────────────────────────
# Référentiels et fichiers de gravité
# ──────────────────────────────────────────────────────────────────────


# Métadonnées Comtrade de la catégorie « reporter »
def _reporter_metadata() -> pd.DataFrame:
    return pd.DataFrame({
        "reporterCode": [m49 for _, _, m49, _, _ in COUNTRIES],
        "reporterDesc": [iso3.title() for iso3, *_ in COUNTRIES],
        "reporterCodeIsoAlpha2": [iso2 for _, iso2, *_ in COUNTRIES],
        "reporterCodeIsoAlpha3": [iso3 for iso3, *_ in COUNTRIES],
        "isGroup": False,
        "entryEffectiveDate": "1900-01-01",
        "entryExpiredDate": None,
    })


# Métadonnées Comtrade de toutes les catégories utilisées par le téléchargement
@functools.lru_cache(maxsize=None)
def _comtrade_metadata() -> Dict[Optional[str], pd.DataFrame]:
    partners = [(m49, iso3.title(), iso3) for iso3, _, m49, _, _ in COUNTRIES]
    partners += [(_WORLD[0], _WORLD[1], "W00"), (_NES[0], _NES[1], "X1")]
    chapters = sorted({code[:2] for code in PRODUCTS})
    headings = sorted({code[:4] for code in PRODUCTS})
    return {
        None: pd.DataFrame({
            "category": ["reporter", "partner", "cmd:HS", "flow"],
            "fileuri": ["reporter.json", "partner.json", "HS.json", "flow.json"],
        }),
        "reporter": _reporter_metadata(),
        "partner": pd.DataFrame({
            "PartnerCode": [code for code, _, _ in partners],
            "PartnerDesc": [label for _, label, _ in partners],
            "PartnerCodeIsoAlpha3": [iso3 for _, _, iso3 in partners],
            "isGroup": False,
            "entryExpiredDate": None,
        }),
        "cmd:HS": pd.DataFrame({
            "id": chapters + headings + list(PRODUCTS),
            "text": [f"Chapter {c}" for c in chapters] + [f"Heading {h}" for h in headings]
            + list(PRODUCTS.values()),
            "parent": ["TOTAL"] * len(chapters) + [h[:2] for h in headings] + [p[:4] for p in PRODUCTS],
        }),
        "flow": pd.DataFrame({"id": ["M", "X"], "text": ["Import", "Export"]}),
    }


# Écriture des fichiers de gravité CEPII du monde simulé
def ensure_cepii_files(root: Any) -> Dict[str, Path]:
    """Write the CEPII distance and geography files of the simulated world, if absent.

    Args:
        root: Root directory of the ``test`` environment.

    Returns:
        Paths of the ``dist`` and ``geo`` Parquet files (``<root>/cepii/``).
    """
    folder = Path(root) / "cepii"
    paths = {"dist": folder / "dist_cepii.parquet", "geo": folder / "geo_cepii.parquet"}
    if all(path.exists() for path in paths.values()):
        return paths
    folder.mkdir(parents=True, exist_ok=True)
    dist, geo = cepii_tables()
    dist.to_parquet(paths["dist"], index=False)
    geo.to_parquet(paths["geo"], index=False)
    return paths


# Tables de gravité CEPII du monde simulé
def cepii_tables() -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Return the CEPII distance and geography tables of the simulated world.

    Returns:
        Tuple ``(dist, geo)``: every ordered pair of countries with a weighted
        distance (km) and no contiguity, every country not landlocked.

    Examples:
        >>> dist, geo = cepii_tables()
        >>> len(dist) == len(COUNTRIES) * (len(COUNTRIES) - 1) and len(geo) == len(COUNTRIES)
        True
    """
    isos = [iso3 for iso3, *_ in COUNTRIES]
    dist = pd.DataFrame(list(itertools.permutations(isos, 2)), columns=["iso_o", "iso_d"])
    dist["distw"] = np.random.default_rng(SEED).uniform(500, 15000, len(dist))
    dist["contig"] = 0
    return dist, pd.DataFrame({"iso3": isos, "landlocked": 0})


# ──────────────────────────────────────────────────────────────────────
# Clients factices
# ──────────────────────────────────────────────────────────────────────


# Analyse d'une liste de codes transmise à l'API (None reste None)
def _codes(value: Optional[str]) -> Optional[List[str]]:
    if value is None:
        return None
    return [code.strip() for code in str(value).split(",") if code.strip()]


# Client Comtrade factice
class FakeComtradeClient(ComtradeClient):
    """``ComtradeClient`` answering from the simulated world, without any network call.

    Only the call fetching tariffline rows and the reference metadata are replaced:
    query planning, primary keys, upsert and the download registry behave as for a
    real download.

    Args:
        root: Root directory of the ``test`` environment, where the CEPII
            files of the world are written when missing (``None``: none).
        **kwargs: Forwarded to ``ComtradeClient`` (``subscription_key`` is
            ignored: no API key is ever needed).
    """

    def __init__(self, root: Optional[str] = None, **kwargs: Any) -> None:
        kwargs["subscription_key"] = None
        super().__init__(**kwargs)
        if root:
            ensure_cepii_files(root)

    # Appel de données remplacé : réponse du monde simulé, période par période
    def _fetch_tariffline(self, api_kwargs: Dict[str, Optional[str]], **params: Any) -> Tuple[pd.DataFrame, bool]:
        reporters, partners = _codes(api_kwargs.get("reporterCode")), _codes(api_kwargs.get("partnerCode"))
        frames = [
            tariffline(
                int(str(period)[:4]),
                # Requête sans restriction de produits : tout l'univers SH6 du monde
                _codes(api_kwargs.get("cmdCode")) or list(PRODUCTS),
                reporters=[int(code) for code in reporters] if reporters is not None else None,
                partners=[int(code) for code in partners] if partners is not None else None,
                flows=_codes(api_kwargs.get("flowCode")) or ["M", "X"],
            )
            for period in _codes(api_kwargs.get("period")) or []
        ]
        frames = [frame for frame in frames if not frame.empty]
        return (pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()), False

    # Téléchargement incrémental : une requête déjà écrite n'est pas régénérée
    def fetch_updates(self, query: Any, since: Optional[datetime], n_observations: int = 10) -> pd.DataFrame:
        if since is not None:
            return pd.DataFrame()
        return self.execute_query(query)

    # Métadonnées de référence construites localement (au lieu des fichiers de l'API)
    def get_metadata(self, category: Optional[str] = None, refresh: bool = False) -> pd.DataFrame:
        metadata = _comtrade_metadata()
        if category not in metadata:
            raise ValueError(f"Invalid 'category' : {category}.")
        return metadata[category].copy()


# Client Comext factice
class FakeEurostatClient:
    """Minimal Comext client answering from the simulated world, without any network call.

    Implements what the download task uses: the dataflow structure, the
    codelists of its dimensions, and the incremental fetch of one query
    (nothing new once a query was downloaded, except the revisions declared in
    :attr:`revisions`).

    Args:
        root: Root directory of the ``test`` environment (unused).
    """

    PROVIDER_CONFIG_NAME = "eurostat"
    # Révisions simulées du fournisseur : (reporter, année, partenaire) -> facteur appliqué
    # aux observations correspondantes (un test les pose, puis les retire)
    revisions: Dict[Tuple[str, str, str], float] = {}
    # Codes produits ajoutés à la codelist par un test (code -> libellé), et codes sans
    # aucun échange, dont la réponse est vide
    extra_products: Dict[str, str] = {}
    untraded_products: Tuple[str, ...] = ()

    def __init__(self, root: Optional[str] = None, **kwargs: Any) -> None:
        from statflows.core.structures import DataflowStructureRegistry

        self.structure_registry = DataflowStructureRegistry()

    # Structure (DSD) du dataflow Comext
    def get_dataflow_structure(self, dataflow: str, version: str = "+") -> Any:
        from statflows.core.structures import DataflowStructure, DimensionInfo

        return DataflowStructure(
            agency="ESTAT",
            dataflow=dataflow,
            num_dimensions=len(_COMEXT_DIMENSIONS),
            dimensions=[
                DimensionInfo(name, position, codelist=codelist)
                for position, (name, codelist) in enumerate(_COMEXT_DIMENSIONS)
            ],
        )

    # Structure d'une requête (clés primaires de la table)
    def resolve_query_structure(self, query: Any) -> Any:
        return self.get_dataflow_structure(query.dataflow)

    # Codelists des dimensions, avec libellés et parents
    def get_codelist(self, codelist_id: str, agency: str = "ESTAT", refresh: bool = False) -> pd.DataFrame:
        if codelist_id == "CXT_REPORTER":
            codes = [iso2 for _, iso2, _, _, region in COUNTRIES if region == EU_REGION] + [UNION_REPORTER]
            return pd.DataFrame({"code": codes, "label": codes, "parent": None})
        if codelist_id == "CXT_PARTNER":
            codes = [iso2 for _, iso2, *_ in COUNTRIES] + ["WORLD", "EXT_EU27_2020", "INT_EU27_2020"]
            return pd.DataFrame({"code": codes, "label": codes, "parent": None})
        if codelist_id == "CXT_PRODUCT":
            products = {**PRODUCTS, **self.extra_products}
            return pd.DataFrame({
                "code": list(products), "label": list(products.values()),
                "parent": [code[:4] for code in products],
            })
        raise KeyError(f"Codelist {codelist_id} is not simulated")

    # Requête complète : observations du monde simulé, un lot de produits compris
    def execute_query(self, query: Any) -> pd.DataFrame:
        dimensions = dict(query.dimensions)
        frames = [
            comext(str(dimensions["reporter"]), str(product), dimensions, start_period=query.start_period)
            for product in _as_list(dimensions["product"])
            if str(product) not in self.untraded_products
        ]
        frames = [frame for frame in frames if not frame.empty]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    # Téléchargement incrémental : rien de nouveau après le premier téléchargement,
    # hormis les observations révisées
    def fetch_updates(self, query: Any, since: Optional[datetime], n_observations: int = 10) -> pd.DataFrame:
        if since is not None:
            return self._revised(self.execute_query(query)) if self.revisions else pd.DataFrame()
        return self.execute_query(query)

    # Observations révisées d'une réponse (les autres ne sont pas renvoyées)
    def _revised(self, frame: pd.DataFrame) -> pd.DataFrame:
        selected = pd.Series(False, index=frame.index)
        revised = frame.copy()
        for (reporter, year, partner), factor in self.revisions.items():
            mask = (
                (frame["reporter"] == reporter) & (frame["partner"] == partner)
                & frame["TIME_PERIOD"].astype(str).str.startswith(year)
            )
            revised.loc[mask, "OBS_VALUE"] = frame.loc[mask, "OBS_VALUE"] * factor
            selected |= mask
        return revised[selected]

    def close(self) -> None:
        return None


# Client UNSD factice
class FakeUNSDClient:
    """UNSD client returning identity correspondence tables on the simulated products.

    Args:
        root: Root directory of the ``test`` environment (unused).
    """

    def __init__(self, root: Optional[str] = None, **kwargs: Any) -> None:
        self._vintages = ("HS1992", "HS1996", "HS2002", "HS2007", "HS2012", "HS2017", "HS2022")

    # Catalogue des tables publiées
    def list_available_tables(self) -> pd.DataFrame:
        pairs = [(s, t) for s, t in itertools.permutations(self._vintages, 2)]
        return pd.DataFrame({
            "source_classification": [s for s, _ in pairs],
            "target_classification": [t for _, t in pairs],
            "filename": [f"{s}-{t}.xlsx" for s, t in pairs],
            "extension": ".xlsx",
            "url": [f"https://unsd.invalid/{s}-{t}.xlsx" for s, t in pairs],
        })

    # Table de correspondance (identité : les produits simulés existent dans tous les millésimes)
    def get_correspondence(self, source: str, target: str, *, kind: str = "conversion") -> pd.DataFrame:
        return pd.DataFrame({
            "source_classification": source,
            "source_code": list(PRODUCTS),
            "target_classification": target,
            "target_code": list(PRODUCTS),
            "relationship": pd.NA,
        })

    def close(self) -> None:
        return None
