# trade-analysis

[![ci](https://github.com/qbolliet/trade-analysis/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/qbolliet/trade-analysis/actions/workflows/ci.yml)
[![image](https://github.com/qbolliet/trade-analysis/actions/workflows/image.yml/badge.svg?branch=main)](https://github.com/qbolliet/trade-analysis/actions/workflows/image.yml)
[![helm](https://github.com/qbolliet/trade-analysis/actions/workflows/helm.yml/badge.svg)](https://github.com/qbolliet/trade-analysis/actions/workflows/helm.yml)
[![docs](https://github.com/qbolliet/trade-analysis/actions/workflows/docs.yml/badge.svg?branch=main)](https://qbolliet.github.io/trade-analysis/)

Pipeline de production des vulnérabilités commerciales. Il couvre tout le parcours :

1. téléchargement des flux Comtrade et Eurostat Comext ;
2. redressement BACI ;
3. indicateurs de vulnérabilité par partenaire et de réseau ;
4. synthèse multicritère et ses diagnostics de cohérence ;
5. catalogue de service lu par un tableau de bord Superset.

C'est un projet Kedro ordonnancé par Argo Workflows et suivi dans MLflow. Il est construit
sur le socle [armature](https://github.com/qbolliet/armature) et sur la méthodologie
[tradestat](https://github.com/qbolliet/tradestat).

| Pipeline | Nœuds | Cadence |
|---|---|---|
| `downloads` | `download_comtrade`, `download_eurostat` | quotidienne |
| `baci` | `prepare_baci`, `process_baci_<millésime>` | hebdomadaire |
| `vulnerabilities` | `compute_partner_vulnerabilities` (quotidienne), `compute_network_vulnerabilities` (hebdomadaire) | quotidienne, hebdomadaire |
| `synthesis` | `compute_synthetic_scores`, `compute_synthesis_coherence` | hebdomadaire |
| `serving` | `publish_serving` | quotidienne, hebdomadaire |
| `maintenance` | `maintain_ducklake` (fin de chaque workflow) | quotidienne, hebdomadaire |

## Installation

```bash
uv sync --all-extras
```

## Exécution locale

L'environnement `test` tourne hors ligne. Il n'utilise ni PostgreSQL ni stockage objet :

- clients de téléchargement simulés ;
- catalogues DuckLake sur fichiers ;
- registres sous le dossier désigné par `TRADE_TEST_ROOT`.

```bash
TRADE_TEST_ROOT=.test-run uv run kedro run --env test
```

## Contrôles

```bash
uv run pytest                                   # -m "not slow" pour une boucle rapide
uv run lint-imports
uv run kedro trade config-check -e cloud        # puis base, demo, test
uv run kedro trade render-argo --check
uv run kedro trade methodology check
uv run armature chart sync --check helm/trade-analysis-pipeline
```

## Déploiement

Le projet publie :

| Artefact | Adresse | Publication |
|---|---|---|
| image | `ghcr.io/qbolliet/trade-analysis` | `image.yml` : `sha-<court>` et branche à chaque push sur `main`, version sur étiquette `v*` |
| chart backend | `oci://ghcr.io/qbolliet/charts/trade-analysis-pipeline` | `helm.yml`, sur étiquette `v*` |
| chart frontend (Superset) | `oci://ghcr.io/qbolliet/charts/trade-analysis-dashboard` | idem |

L'image et les deux charts portent la version du projet : release-please la monte dans sa
PR de release, dont la fusion crée l'étiquette `vX.Y.Z` qui les publie.

Ce qui tourne sur le cluster est décrit dans
[`qbolliet/platform`](https://github.com/qbolliet/platform), déployé par ArgoCD.
`deploy/platform/` y déclare le projet et s'y copie sans modification
(`uv run armature platform check deploy/platform` le contrôle) : deux composants (pipeline et
tableau de bord) et deux environnements, `cloud` (production) et `demo` (recette
permanente, sur un périmètre réduit de données réelles, entièrement isolée de la production).
Une release se déploie par une PR du dépôt plateforme : `demo` d'abord, `cloud` après la
recette. Le namespace, le bucket et le point d'accès S3 viennent de l'instance : l'image n'en
contient aucun. Son `README.md` décrit les secrets attendus, la promotion d'une version et le
changement de namespace ; `helm/README.md` l'installation sans ArgoCD.

## Documentation

- [Site du projet](https://qbolliet.github.io/trade-analysis/) : architecture,
  exploitation, supervision, tableaux de bord, référence de configuration et pipeline
  interactif. Construction locale : `uv run --extra docs armature docs build`.
- [Méthodologie (`tradestat`)](https://github.com/qbolliet/tradestat)
- [Socle (`armature`)](https://github.com/qbolliet/armature)

Les règles de travail dans ce dépôt sont dans `CLAUDE.md`. Les écarts au template
d'armature sont décrits dans la page « Écarts au template » de la documentation.
