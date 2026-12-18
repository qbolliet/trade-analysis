# Architecture

## Couches

| Couche | Contenu | Où |
|---|---|---|
| Restitution | tableau de bord Superset « Vulnérabilités », lecture seule du catalogue `serving` | `superset/`, `helm/trade-analysis-dashboard` |
| Supervision | un run MLflow par tâche, avec son rapport de contrôle | `trade_analysis/reporting/`, `config/base/parameters_tracking.yml` |
| Ordonnancement | `WorkflowTemplate` et deux `CronWorkflow` Argo | `config/base/argo.yml`, `helm/trade-analysis-pipeline` |
| Projet Kedro | pipelines, nœuds et fonctions d'étape | `trade_analysis/` |
| Socle | fraîcheur, accès DuckLake, suivi, rendu Argo, publication de service, maintenance | [`armature`](https://github.com/qbolliet/armature) |
| Méthodologie | redressement BACI, indicateurs, synthèse, cohérence | [`tradestat`](https://github.com/qbolliet/tradestat) |
| Acquisition | clients de téléchargement et registres | `statflows` |

`armature` et `tradestat` n'importent jamais le projet. Le projet les installe par
étiquette git.

## Graphe des traitements

```mermaid
flowchart LR
  DC[download_comtrade] --> BS[prepare_baci]
  BS --> B[process_baci_&lt;millésime&gt;]
  B --> N[compute_network_vulnerabilities]
  DE[download_eurostat] --> P[compute_partner_vulnerabilities]
  P --> S[compute_synthetic_scores]
  N --> S
  S --> C[compute_synthesis_coherence]
  P --> PUB[publish_serving]
  C --> PUB
  PUB -.-> M[maintain_ducklake]
```

Les nœuds échangent des poignées du catalogue Kedro, jamais des tables en mémoire. En
local, `kedro run` exécute tout le graphe dans un processus ; sur Argo, chaque nœud est une
tâche, donc un pod. Le détail des dépendances rendues pour Argo figure dans la page
« Cadences et DAG ».

## Cadences

| Point d'entrée | Nœuds | Planification (Europe/Paris) |
|---|---|---|
| `daily` | téléchargements, vulnérabilités par partenaire, `publish_serving` | chaque jour à 01:00 |
| `weekly` | BACI, vulnérabilités de réseau, synthèse, cohérence, `publish_serving` | le samedi à 02:00 |

L'acquisition et les métriques par partenaire sont incrémentales et peu coûteuses. BACI
réestime un millésime entier et la cohérence se calcule sans approximation : la justesse
prime sur la fraîcheur.

Les deux cadences peuvent se recouvrir. `publish_serving` et la maintenance sont protégés
par un mutex Argo. La maintenance DuckLake s'exécute en fin de workflow, qu'il ait réussi
ou non.

## Fraîcheur et reprise sur erreur

- Chaque étape décide seule de ce qui est à recalculer, d'après ses registres de
  fraîcheur : données sources réellement modifiées, ou empreinte différente (paramètres de
  méthode et révision du verrou méthodologique).
- Les étapes aval s'exécutent même après l'échec d'une étape amont : elles ne lisent que
  des données commitées. Seuls les `process_baci_*` exigent la réussite de `prepare_baci`,
  sans lequel aucun millésime n'est calculable.
- Une unité n'est enregistrée qu'après l'écriture de ses résultats : une exécution
  interrompue est reprise à la suivante.
- Les téléchargements tiennent dans un budget de temps (`MAX_RUNTIME`) et s'arrêtent
  proprement quand il est épuisé.

## Données

Les données vivent dans des catalogues DuckLake : métadonnées dans PostgreSQL (une base par
catalogue), fichiers Parquet sur S3.

| Catalogue | Contenu |
|---|---|
| `comtrade` | flux Comtrade, tables BACI `baci_hs<année>`, référentiels |
| `eurostat` | flux Comext, référentiels |
| `vulnerabilities` | indicateurs par partenaire et de réseau, synthèse, diagnostics de cohérence |
| `serving` | tables de restitution, schéma `dashboard` |

Ces catalogues sont ceux de la production (`cloud`). La recette (`demo`) a les siens :
`demo_comtrade`, `demo_eurostat`, `demo_vulnerabilities` et `demo_serving` (schéma
`demo_dashboard`), fichiers sous `trade/demo/`. Le bucket et le point d'accès S3 sont ceux de
l'instance (variables `S3_BUCKET` et `AWS_S3_ENDPOINT` des pods) : ils n'entrent dans aucune
empreinte de fraîcheur.

Les noms de bases, de schémas et de chemins viennent des fichiers
`config/base/parameters_*.yml` ; voir les pages « Configuration » et « Catalogue de
données ».

## Publication et déploiement

Ce dépôt publie une image (`ghcr.io/qbolliet/trade-analysis`) et deux charts Helm
(`oci://ghcr.io/qbolliet/charts`). Ce qui tourne sur le cluster est décrit dans
[`qbolliet/platform`](https://github.com/qbolliet/platform), déployé par ArgoCD, qui
recopie sans modification la déclaration `deploy/platform/` du dépôt : deux composants
(pipeline et tableau de bord), deux environnements (`cloud` et la recette `demo`). L'image,
les charts et cette déclaration portent la même version ; une release se déploie par une PR
du dépôt plateforme, sur `demo` d'abord.
