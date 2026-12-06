# trade-analysis

Pipeline de calcul de scores de vulnérabilité du commerce international, du
preprocessing des flux bilatéraux jusqu'aux métriques de dépendance et de réseau.

## Structure

- **`tradestat/`** — le package. Aucune valeur méthodologique n'y est
  hardcodée : les paramètres sont fournis à l'exécution via les fichiers de
  `config/`.
  - `trade/processing/` — redressement des flux BACI (conversion tonnage, modèle
    gravitaire CIF, fobisation, réconciliation miroir, réallocation « Areas NES »,
    harmonisation des nomenclatures HS).
  - `trade/vulnerabilities/` — métriques de vulnérabilité partenaires (HHI, indices
    de concentration/dépendance) et de réseau (centralité, clustering, diamètre,
    single point of failure), avec leurs diagnostics structurés.
  - `trade/aggregation/` — synthèse multicritère des métriques de vulnérabilité
    (partenaires + réseau) en scores agrégés, méthodologie pure sans I/O. Registre
    déclaratif de méthodes (`methods.py`, configuration → pipeline sklearn) couvrant
    six familles : ordres partiels (Pareto), pondérations endogènes (entropie,
    CRITIC, ACP, *benefit of the doubt*), fonctions d'agrégation (somme pondérée,
    moyenne géométrique, MPI, TOPSIS, VIKOR, Mahalanobis, projection blanchie),
    rangs multivariés par transport optimal (score de Kantorovitch orienté, extra
    `optimal-transport`), exploration des poids (SMAA, quantile de cône) et
    comparaison/contrôle de cohérence (accord de classements, stabilité,
    consensus). Orchestrée à **trois niveaux** de comparaison (`by_product`,
    `by_reporter`, `global`) par deux scripts :
    - `compute_synthetic_scores.py` (`vulnerabilities-synthesis-script`) — calcule
      les scores synthétiques par méthode et niveau, écrits dans le schéma
      DuckLake `synthesis` ;
    - `compute_synthesis_coherence.py` (`vulnerabilities-coherence-script`) —
      contrôle la cohérence entre métriques et entre méthodes de synthèse, écrit
      dans le schéma `synthesis_diagnostics`.

    Convention de rang partagée par tout le module : **rang 1 = unité la plus
    vulnérable**.
  - `storage/` — rôle résiduel : chargeurs / sauveurs tabulaires (`Loader`,
    `Saver`) pour `.xls` / `.xlsx` / `.parquet`, en local ou sur S3.
  - `tracking/` — abstraction de suivi d'expériences (implémentation MLflow
    optionnelle, `mlflow` importé paresseusement).
- **`scripts/`** — étapes du pipeline, paramétrées par `config/`. Ordre
  d'exécution : téléchargement (`comtrade-script` / `eurostat-script`) → redressement
  BACI (`baci-script` / `baci-hs-script`) → vulnérabilités partenaires et de réseau
  (`vulnerabilities-eurostat-script` / `vulnerabilities-network-script`) → synthèse
  (`vulnerabilities-synthesis-script`) → cohérence (`vulnerabilities-coherence-script`).
- **`kedro_pipeline/`** — projet Kedro du commerce : réglages (`settings.py`, construits par
  `armature.kedro.settings.project_settings`), registre des pipelines, liaison des commandes
  `kedro trade …` et logique d'étape. L'intégration Kedro générique (datasets DuckLake et
  registres, hooks, commandes, rendu Argo) est dans `armature/`.
- **`config/`** — configuration Kedro : `base/` (paramètres de production, un fichier
  `parameters_<domaine>.yml` par clé racine, catalogue, identifiants par variables
  d'environnement), `demo/` (surcharges du périmètre de démonstration), `cloud/`, `local/`
  (non versionné). Les scripts la lisent par `armature.kedro.config.load_parameters()`,
  environnement choisi par `KEDRO_ENV` (`local` par défaut).
- **`helm/`** — charts Helm de déploiement : `trade-pipeline` (Argo Workflows ; DAG rendu
  depuis Kedro dans `files/` par `kedro trade render-argo`), `trade-dashboard` (Superset),
  `trade-analysis` (parapluie, commande unique ; préréglages Onyxia et générique). Voir
  `helm/README.md`.
- **`tests/`** — tests de caractérisation qui figent le comportement courant.
  Certains tests de bout en bout (catalogue DuckLake temporaire) sont marqués
  `slow` (cf. `pyproject.toml`) ; `pytest` seul les exécute, `pytest -m "not slow"`
  les exclut pour une boucle de développement plus rapide.

L'API publique du package expose les points d'entrée des pipelines :

```python
from tradestat import (
    run_baci,
    run_vulnerabilities,
    run_network_vulnerabilities,
    run_synthesis,
    run_coherence,
)
```

## Dépendance `statflows`

L'acquisition des données sources (clients Comtrade / Eurostat / UNSD, conventions
SDMX, rate limiting, orchestration des mises à jour) et le stockage générique
(JSON, tables DuckLake, connexion S3) sont fournis par la dépendance externe
**`statflows`** (tirée avec les extras `s3` et `ducklake`). Frontière :
`statflows` gère l'acquisition et la persistance des données brutes,
`tradestat` ne porte que la méthodologie.

L'écriture DuckLake (`statflows.storage.ducklake.tables.write_dataframe`) est le
seul point qui requiert `dt-ducklake-manager` : son absence lève une `ImportError`
explicite, le reste du package s'importe et s'exécute sans lui.

## Installation

```bash
pip install -e .
# suivi d'expériences MLflow
pip install -e ".[tracking]"
# score de Kantorovitch orienté (tradestat.trade.aggregation.optimal_transport) :
# dépendance lourde jax/ott-jax, import paresseux, ImportError explicite en son absence
pip install -e ".[optimal-transport]"
```

## Tests

```bash
pytest
# exclut les tests de bout en bout marqués `slow` (catalogue DuckLake temporaire)
pytest -m "not slow"
```

## Image Docker

Une image de production (Python 3.13, dépendances figées par `uv.lock`, extensions
DuckDB `ducklake` / `postgres` / `httpfs` préinstallées, utilisateur non root) est
publiée sur GitHub Container Registry par le workflow `.github/workflows/image.yml` :

```bash
docker pull ghcr.io/qbolliet/trade-analysis:latest
# les scripts du pipeline s'appellent explicitement
docker run --rm ghcr.io/qbolliet/trade-analysis:latest baci-hs-script --help
```

Étiquettes : `sha-<court>` (immuable), nom de branche, `latest` (branche `main`) et
`vX.Y.Z` sur tag git. Construction locale :

```bash
docker build -f docker/Dockerfile --build-arg GIT_SHA=$(git rev-parse HEAD) -t trade-analysis .
```

> **Action manuelle unique** : après la première publication, le paquet est privé par
> défaut. Le rendre public dans GitHub (*Packages* → `trade-analysis` → *Package
> settings* → *Change visibility* → *Public*) pour permettre le `docker pull` sans
> authentification.

## Déploiement

Pipeline (Argo Workflows) et tableau de bord (Superset) ont chacun leur chart :
`helm/trade-analysis-pipeline` (backend, sur la bibliothèque `helm/armature-pipeline`) et
`helm/trade-analysis-dashboard` (frontend). En production, ils sont déployés par ArgoCD
depuis le dépôt `platform`. Sur un cluster sans ArgoCD, après création des secrets :

```bash
helm dependency build helm/trade-analysis-pipeline && helm dependency build helm/trade-analysis-dashboard
helm upgrade --install trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-onyxia.yaml --set image.tag=sha-<court>
helm upgrade --install trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-onyxia.yaml --set superset.ingress.hostname=<hôte>
helm test trade --logs
```

Prérequis, valeurs, recette, mise à jour et désinstallation : `helm/README.md`.
Les charts sont validés et publiés (`oci://ghcr.io/qbolliet/charts`) par
`.github/workflows/helm.yml`.

## Documentation

Site de documentation (architecture, exploitation, supervision MLflow, tableaux de bord,
référence de la configuration, méthodologie, visualisation interactive du pipeline avec
kedro-viz) : <https://qbolliet.github.io/trade-analysis/>.

Il est publié sur GitHub Pages par `.github/workflows/docs.yml` à chaque push sur `main`.
Construction locale (aucun secret requis) :

```bash
uv run --extra docs armature docs build
# puis, pour le consulter :
python -m http.server --directory site 8000
```

La commande construit les pages (`mkdocs build --strict`) ; le plugin mkdocs `armature`
y injecte la référence des paramètres (`configuration.md`, générée depuis `config/base`,
jamais écrite dans `docs/`), puis construit kedro-viz (`kedro viz build`) et en copie le
rendu dans `site/pipeline/`.

## Feuille de route

Migration des étapes de `scripts/` vers Kedro (kedro-viz pour la documentation,
argo-kedro pour l'ordonnancement, kedro-mlflow pour le stockage des métriques).
