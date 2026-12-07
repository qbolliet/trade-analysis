# Architecture du découpage — `tradestat` · `armature` · `trade-analysis`, et plateforme de déploiement `platform`

> **Statut** : référence de conception, rédigée le 2026-12-02 à partir de la branche
> `qb-vulnerabilities` (commit `0c5f8b8`), après exécution des prompts K-01 à K-17d de
> `PIPELINE_PROMPTS.md` : la production tourne en environnement `cloud` sur le cluster
> (deux `CronWorkflow` actifs, image `ghcr.io/qbolliet/trade-analysis:sha-…`) ; il reste
> K-17b (retrait des données de démonstration) et K-18 (nettoyage final).
>
> **Compagnon** : `REFACTORING_PROMPTS.md` (prompts R-xx, puis K-17b et K-18 réécrits).
> Ce document (ci-après « RARCH ») fait foi pour la **répartition du code entre dépôts** ;
> `PIPELINE_ARCHITECTURE.md` (« ARCH ») reste la référence du **comportement** du pipeline
> (fraîcheur, idempotence, suivi, déploiement), qui ne doit pas changer.
>
> Identifiants : `RC-xx` constats, `RD-xx` décisions, `RS-xx` spécifications, `RR-xx`
> risques, `RQ-xx` questions ouvertes (avec hypothèse retenue par défaut), `M-xx` actions
> manuelles, `R-xx` prompts.

### Journal des révisions

| Date | Changement | Sections touchées |
|---|---|---|
| 2026-12-02 | Version initiale | — |
| 2026-12-02 | Socle renommé `armature` (squelette de mise en production de tout pipeline, pas seulement statistique) ; publication PyPI non décidée ; aucun prompt ne commite, chacun propose ses messages de commit | RD-01, RQ-01, RQ-03, RQ-14, RS-12 |
| 2026-12-02 | Dépôt de méthodologie renommé `tradestat` ; le projet de production prend le nom `trade-analysis` (paquet `trade_analysis`) à la place de `trade-vulnerabilities` ; l'image GHCR et le chart du projet gardent leur nom `trade-analysis` | tout le document, RD-01, RD-08, RR-10, RQ-01, RQ-13, M-00, M-06 |
| 2026-12-03 | Après M-00. `armature` ne gabarise plus que le **backend** (une seule bibliothèque `armature-pipeline`) ; le frontend (Superset) devient un chart applicatif autonome du projet, ou plus tard un frontend unifié de la plateforme. Nouveau dépôt **`platform`** : déploiement GitOps par **ArgoCD** des services partagés (PostgreSQL par l'opérateur CloudNativePG, MLflow, contrôleur Argo Workflows) et des projets. La bascule R-12 se fait **directement sous ArgoCD** : plus de release Helm. Les services avec état sont migrés après, en P-02. Perte des métadonnées Superset acceptée. Deux sites de documentation : celui du socle et le squelette de site des projets | RC-02, RC-09, §2, RD-08, RD-09, RD-12, RD-13, RD-15 à RD-21, RS-01, RS-03, RS-05 à RS-08, RS-10, RS-11, RS-13 à RS-15, RR-13 à RR-19, RQ-06, RQ-13, RQ-15 à RQ-21, §7 |
| 2026-12-03 | Après M-00b. **ArgoCD** : CRD `applications` / `appprojects` présentes, droit de créer des `Application` dans le namespace, service ArgoCD au catalogue Onyxia : le repli sans ArgoCD est écarté. **CloudNativePG** : CRD `clusters`, `backups`, `scheduledbackups` et `databases` présentes, droit de créer un `Cluster` ; version de l'opérateur non relevée, à lire sur le cluster par le premier prompt qui s'en sert. **Secrets** : External Secrets Operator présent et Vault accessible depuis le namespace. **Argo Workflows** : CRD présentes, contrôleur namespacé installable | RD-17, RD-18, RD-19, RD-20, RS-13, RR-13, RQ-15, RQ-18, RQ-21, §7 |
| 2026-12-03 | Après R-01. Manifeste exhaustif `refactoring/split-manifest.yml` (fait foi) et rapport de couplage. RS-01 corrigé : documents retirés du suivi par `f5f06ec` hors manifeste ; `CLAUDE.md` suivi (tradestat) ; cinq noms conservés par `tradestat/tracking.py` ; `ConcordanceCache` au projet ; `tests/sqlite_catalog.py` au projet ; `tests/baci_synthetic.py` copié (tradestat, projet) ; `tests/conftest.py` réparti fixture par fixture ; tests mixtes scindés test par test ; tests ne portant que sur `statflows` ; `test_write_compaction.py` copié ; `values.schema.json` du chart backend dans la bibliothèque ; rendu SQL de service par `string.Template` et non Jinja ; fichiers non suivis relevés dans `refactoring/untracked.md` | RS-01, RD-13 |
| 2026-12-03 | Après R-02. Septième changement admis : injection des déclarations du projet (registre des sections du rapport, sources et chemin du verrou passés en arguments, signatures internes modifiées en conséquence, valeurs inchangées). RD-05 corrigé : le libellé de chaque source entre dans `code_hash`, qui change donc avec la résolution par module (arbres syntaxiques identiques, `revision` inchangées, `--accept` seul). `kedro_pipeline/methodology.py` reste au projet comme liaison au verrou et porte la commande `python -m kedro_pipeline.methodology lock` jusqu'à R-04. `armature.tracking.run_params` reçoit le nom du paquet versionné (plus de défaut `tradestat`). Le nœud de maintenance importe le registre des sections du projet jusqu'à R-04 | §2.3, RD-04, RD-05, RS-01, RS-02 |
| 2026-12-04 | Après R-03. Le septième changement admis couvre aussi les filtres de périmètre du forçage (`ScopeFilter` déclarés par le projet dans `kedro_pipeline/freshness_scope.py`, passés à `ForceSpec`) et le pas MLflow d'une unité (`node_unit_runs(…, unit_step=…)`, `vintage_step` fourni par le projet) : mêmes clés `FORCE_SCOPE.*`, variables `FORCE_*`, tag `forced` et pas. RS-02 corrigé : `summarize_upstream` n'existe pas (noms réels : `UpstreamMark`, `upstream_mark_is_newer`, `mark_pending`, `plan_metrics`…). RS-01 corrigé : la façade `kedro_pipeline/io/__init__.py` reste au projet sans réexport ; `test_serving_catalog` va dans armature (entrepôt fictif neutre) ; règle de placement des tests du code déplacé (`tests/armature/`, conftest autonome, `from tests.conftest import …` côté projet) | §2.3, RS-01, RS-02, RS-03 |
| 2026-12-04 | Après R-04. Intégration Kedro, MLflow et Argo déplacée dans `armature/kedro/` et `armature/deploy/`, paramétrée par l'identité du projet ; `kedro_pipeline` ne garde que la configuration du commerce. Huitième changement admis : commandes `invalidate-freshness` et `methodology` ajoutées au groupe `kedro <ns>`. **Aucune notion de fréquence dans `armature`** (décision du 2026-12-04) : points d'entrée `{tag, schedule}` à tag et cron libres, cadences du commerce déclarées par le projet ; le cron hebdomadaire est écrit dans `argo.yml` et `kedro trade config-check` refuse tout écart à `runtime.WEEKLY_DAY`. RS-03 et RS-04 corrigés : `project_settings` ne porte ni `label_prefix` (le label `trade-analysis/kedro-env` n'existe que dans les gabarits Helm et arrive avec la bibliothèque en R-06 ; les tags MLflow n'ont aucun préfixe), ni `report_sections` (registre passé à la fabrique du pipeline de maintenance, seul lecteur générique) ; il reçoit `scope_filters` et `conf_source`. `experiment_name`, `active_targets` et `read_config_file` restent au projet (section `experiments`, cibles BACI, scripts transitoires). `ExpectedRegistry` / `ExpectedServing` vont à `armature`, et les datasets du projet exposent `designation()`. Pas MLflow d'une unité déclaré dans le catalogue (`unit_step:`). RQ-22 ouverte (logique hebdomadaire de la maintenance DuckLake). ARCH n'est pas rétabli : les modifications à y reporter sont listées en RS-04 | §2.3, RC-04, RD-04, RD-05, RS-01, RS-03, RS-04, RS-12, RQ-22 |
| 2026-12-05 | Après R-05. Étapes génériques de téléchargement (`QueryPlanner`, `run_download`) et de publication de service (`ServingContext`, `publish_serving`) dans `armature/steps/`, sans exception `import-linter`. RS-03 corrigé : le rendu reste `string.Template` (comme déjà relevé après R-01), pas Jinja ; fragments passés comme variables, macros de nomenclature comme prélude. Le septième changement admis couvre le planificateur et ses rappels, les fragments, les tables de remplacement et le prélude ; le projet renomme ses fonctions d'assemblage (`download_source`, `publish_dashboard`). Écarts au manifeste de R-01 : `cap_queries` et `T` vont à `armature` (utilisés par `plan_download`) ; `resolve_mode` reste au projet (repli sur le filtre `PERIODS` déclaré par le projet) ; `_identifier` / `_literal` deviennent `checked_identifier` / `escaped_literal` d'`armature` ; `test_download_helpers` déplacé dans `tests/armature/` ; entrées manquantes de R-04 ajoutées (`tests/armature/test_project_settings.py`, `test_toy_project.py`). Restent 3 couplages hors socle (`test_kedro_parameters` → R-07, `test_partner_vintages` → R-10). RQ-08 : candidats relevés dans les étapes du projet, aucun déplacé. ARCH (PD-06/07, PS-12/13/28/29) absent du dépôt : comportement pris du code, des tests et des références | §2.3, RS-01, RS-02, RS-03, RQ-08 |
| 2026-12-05 | Après R-06. Bibliothèque `helm/armature-pipeline`, charts `helm/trade-analysis-pipeline` et `helm/trade-analysis-dashboard`, parapluie supprimé (dépendances amont Argo Workflows et MLflow abandonnées au profit de `platform`). Rendu backend identique aux références aux changements admis près (label `helm.sh/chart` ; annotations ArgoCD du pré-vol, dont `sync-wave: "-1"` sur le ConfigMap) ; frontend identique sur le contenu. RS-05 corrigé : le schéma de valeurs n'est pas à la racine de la bibliothèque (Helm valide le schéma d'une dépendance contre ses propres valeurs, vides) mais dans `schema/`, et à la racine du chart du projet par `armature chart sync` ; dépendance `file://../armature-pipeline` jusqu'à l'extraction ; le DAG est passé en texte et lu par la bibliothèque ; `argo.version` requis sans découverte ; `labelPrefix` (préfixe des labels du projet) et `nameOverride: pipeline` ; `credentials.create` supprimé (secret existant). RS-06 : entrées effectives. RS-15 : le plugin injecte la page de référence des paramètres et kedro-viz ; le marqueur `armature:` de `nav` et les autres pages générées sont reportés à R-08. Écart au manifeste de R-01 : `tests/deploy/test_manifest_schema.py` reste au projet (DAG et valeurs du commerce) ; la bibliothèque est testée sur un chart jouet (`tests/armature/test_library_chart.py`). ARCH (PD-28, PS-21, PS-22, PS-23) absent du dépôt : modifications à reporter listées en RS-05 | §2.3, RS-05, RS-06, RS-15 |

## Sommaire

1. [Constats](#1-constats)
2. [Cible](#2-cible)
3. [Décisions](#3-décisions)
4. [Spécifications](#4-spécifications)
5. [Risques](#5-risques)
6. [Questions ouvertes et hypothèses retenues](#6-questions-ouvertes-et-hypothèses-retenues)
7. [Actions manuelles](#7-actions-manuelles)

---

## 1. Constats

**RC-01 — Les trois couches existent déjà dans le code, mêlées dans un dépôt.**
`tradestat/` porte la méthodologie et n'importe ni Kedro ni MLflow (docstring de
`kedro_pipeline/__init__.py`). `kedro_pipeline/` mêle le projet Kedro, une couche
d'entrées-sorties et d'outillage générique, et les étapes propres au commerce. Le
déploiement (`helm/`, `superset/`, `docker/`, `.github/`) est à part. ARCH PD-25 annonçait
déjà ce découpage : « logique pure » dans son propre dépôt, outillage Kedro / Argo / MLflow
dans un dépôt commun.

**RC-02 — Une large part de `kedro_pipeline/` est générique (≈ 10 000 lignes).**

| Module | Lignes | Nature |
|---|---|---|
| `io/freshness.py` | 1 441 | registres de fraîcheur fragmentés, empreintes, forçage (« Generic freshness registries ») |
| `io/ducklake.py` | 1 342 | fabrique de connecteur, `DuckLakeTable` (upsert, ajout de colonnes, tranche transactionnelle) |
| `io/tracking.py` | 902 | publication du rapport de run, traqueur du run actif, runs orphelins |
| `io/maintenance.py` + `steps/maintenance.py` + `pipelines/maintenance/` | ≈ 1 570 | maintenance DuckLake / PostgreSQL |
| `io/datasets.py`, `io/mlflow_datasets.py` | 864 | datasets Kedro (poignées paresseuses, sorties MLflow) |
| `io/cursors.py`, `io/serving.py`, `io/download_report.py` | 910 | curseurs de snapshots, catalogue de service transactionnel, politique d'échec `statflows` |
| `steps/result.py`, `parallel.py`, `methodology.py` | 908 | contrat de résultat d'étape, parallélisme intra-pod, verrou méthodologique |
| `mlflow_hook.py`, `hooks.py`, `cli.py`, `config.py` (partie), `config_check.py` (partie), `docs_config.py` | ≈ 1 700 | intégration Kedro / kedro-mlflow, commandes d'administration |
| `deploy/` | 886 | rendu du DAG Argo (argo-kedro) |
| `pipelines/_common.py` | 428 | plomberie des nœuds (rapport, ordre des échecs, cadences) |

À cela s'ajoutent `tradestat/tracking/{base,mlflow,report}.py` (≈ 2 200 lignes, protocole de
suivi, adaptateur MLflow, moteur de rapport pur), les templates des charts
`helm/trade-pipeline` et `helm/trade-dashboard`, l'outillage Superset (`tools/superset_bundle.py`,
`tools/sync_chart_files.py`, `helm/trade-dashboard/files/*.py`) et les workflows GitHub.
`tests/deploy/toy.py` prouve déjà que le rendu Argo fonctionne sur un pipeline jouet.

*Révision du 2026-12-03.* Le chart `trade-dashboard` et l'outillage Superset ont une
forme générique, mais ils relèvent du **frontend**. Ils ne vont donc pas dans `armature`, qui
ne gabarise que le backend (RD-15). Seuls les templates de `helm/trade-pipeline` et le
pré-vol deviennent la bibliothèque du socle.

**RC-03 — Le code propre au commerce dans `kedro_pipeline/`.** `steps/{baci, partners,
network, synthesis, coherence, downloads, coverage, reference, serving, _config}.py`
(≈ 11 600 lignes), `config.py` (millésimes de nomenclature, macros SQL),
`io/registry_views.py` (unités reporter × produit), `pipelines/{downloads, baci,
vulnerabilities, synthesis, serving}/`, `tradestat/tracking/figures.py` (figures du rapport
par étape du pipeline commerce).

**RC-04 — Couplages à défaire avant d'extraire.**

1. `tradestat/tracking/` mêle le **protocole** dont la méthodologie a besoin et l'outillage
   du pipeline. `tradestat/trade` n'en importe que quatre noms : `RunTracker`,
   `NULL_TRACKER`, `flatten_metrics`, `run_params`.
2. **Verrou méthodologique** : mécanisme générique (empreinte d'AST, `--bump` / `--accept`),
   mais déclarations par **chemins de dépôt** (`tradestat/trade/...`) et fichier
   `kedro_pipeline/methodology.lock`.
3. **Charts Helm** : les templates lisent `files/dag-<env>.yaml` et les exports Superset
   dans leurs propres `files/`. Publiés tels quels, ils ne serviraient qu'à un seul projet.
4. **Noms « trade » dans du code générique** : résolveurs `trade.env` / `trade.test_root`
   (`TRADE_TEST_ROOT`), groupe CLI `kedro trade`, `HOOKS = (TradeRunHooks(), …)`, sortie par
   défaut `helm/trade-pipeline/files`, label `trade-analysis/kedro-env`, exemples de docstrings
   (`comtrade`, `trade/datasets/...`). *Levé en R-04* : résolveurs, groupe CLI, hooks et sortie
   par défaut (`workflow.chart`) paramétrés, exemples neutralisés ; le label reste dans les
   gabarits Helm jusqu'à la bibliothèque (R-06).
5. **Deux cadences câblées en dur** : constantes `CADENCE_DAILY` / `CADENCE_WEEKLY`,
   `weekly: true` + `runtime.WEEKLY_DAY` dans `argo.yml`. Un projet de prévision aura des
   cadences mensuelles ou trimestrielles. *Levé en R-04* : `armature` ne connaît plus aucune
   fréquence ; chaque point d'entrée associe un tag libre à un cron libre (RS-03).
6. **Empaquetage commun** : la roue construit `tradestat`, `kedro_pipeline` et `scripts`
   ensemble. Les dépendances de `tradestat` incluent Kedro, kedro-mlflow et argo-kedro.

**RC-05 — Code transitoire ou de démonstration à ne pas migrer.** `scripts/` (12 fichiers),
`kedro_pipeline/synthetic/`, `config/profiles/demo/`, `kubernetes/{transition, examples}/`,
`tests/test_synthetic_*.py`, `tests/test_scripts_*.py`, `config/*/experiments.yml` (noms
d'expériences des scripts) sont destinés à disparaître (K-17b, K-18). Le découpage est
l'occasion de **ne pas les migrer** : ils restent consultables au tag `pre-split`.
`config/demo/` sert encore à la recette post-découpage (RD-10).

**RC-06 — La production tourne et le rattrapage Comtrade n'est pas fini.** Depuis K-17d,
les `CronWorkflow` `daily` et `weekly` sont actifs en `cloud`. Les bases demo contiennent les
données réelles de la recette K-17d. Le critère « données réelles complètes » (ARCH PQ-20),
qui conditionne K-17b, n'est pas encore rempli. Le découpage doit donc se faire **sans
interrompre la production**, puis **basculer sans recalcul**.

**RC-07 — Le modèle « paquets de domaine + paquets transverses » existe déjà.** `statflows`
(acquisition et stockage, `release-please`, consommé par tag git via `[tool.uv.sources]`),
`ts-forecast` (paquet `tsforecast`, prévision de séries temporelles), `macro-forecast`
(ancien dépôt). Un projet « PIB et finances publiques » combinerait `statflows` +
`tsforecast` + le socle commun.

**RC-08 — Tests.** 58 fichiers de tests à la racine de `tests/`, dont 47 importent
`kedro_pipeline` ou `scripts`. `tests/vulnerabilities/` et `tests/aggregation/` n'importent
que la méthodologie.

**RC-09 — Le déploiement actuel repose sur des gestes manuels.** La production est une
release Helm unique (parapluie `trade-analysis` : `pipeline` + `dashboard` + Superset
d'Onyxia), installée par `helm upgrade --install` depuis un service VSCode Onyxia. Les
services dont elle dépend ont été lancés depuis l'interface d'Onyxia, et leurs valeurs ne
sont versionnées nulle part :
- PostgreSQL (`postgresql-cnpg`, donc l'opérateur CloudNativePG est présent sur le cluster),
  qui porte les métadonnées des catalogues DuckLake ;
- MLflow ;
- Argo Workflows (contrôleur `--namespaced`, CRD préinstallées).

Les charts découvrent PostgreSQL, MLflow et la version d'Argo par `lookup`, qui ne
fonctionne qu'avec `helm install/upgrade` contre le cluster. Les pods de ces services sont
gérés par des Deployments ou StatefulSets, donc relancés en cas de panne. Ce qui manque,
c'est un **état déclaré** : réinstallable à l'identique, corrigé en cas de dérive,
historisé. Ces services ne sont pas non plus partageables proprement entre plusieurs
projets.

---

## 2. Cible

### 2.1 Trois dépôts de code, un dépôt de déploiement, une règle de dépendance

```mermaid
flowchart LR
  SF[statflows<br/>acquisition, stockage]
  TS[tradestat<br/>méthodologie commerce]
  SO[armature<br/>socle backend : Kedro · Argo · MLflow<br/>DuckLake · chart bibliothèque<br/>+ template copier]
  TV[trade-analysis<br/>projet Kedro<br/>étapes, pipelines, config,<br/>chart backend, chart frontend]
  PF[platform<br/>GitOps ArgoCD<br/>PostgreSQL · MLflow · Argo WF<br/>Applications des projets]
  GF[futur : projet PIB /<br/>finances publiques]
  TSF[ts-forecast<br/>tsforecast]
  TS --> SF
  SO --> SF
  TV --> SO
  TV --> TS
  TV --> SF
  PF -. déploie chart + image publiés .-> TV
  PF -. déploie .-> GF
  GF -.-> SO
  GF -.-> TSF
  GF -.-> SF
```

| Dépôt (dossier frère) | Rôle | Paquet(s) | Publie | Dépend de |
|---|---|---|---|---|
| `tradestat` (existant) | méthodologie du commerce international, **sans orchestration** | `tradestat` | tags `vX.Y.Z` (release-please) | `statflows` (léger), pandas, scikit-learn… |
| `armature` (nouveau) | squelette de mise en production du **backend** de tout pipeline Kedro (ML, statistique, règles métier) : intégration Kedro, fraîcheur, DuckLake, suivi MLflow, rendu Argo, maintenance, publication de service, chart Helm **bibliothèque** `armature-pipeline`, workflows GitHub réutilisables, **template copier** de projet, contrat plateforme (RS-14), plugin de site de documentation. **Aucun frontend** (RD-15) | `armature` | tags `vX.Y.Z`, chart OCI `ghcr.io/qbolliet/charts/armature-pipeline`, workflows `uses: qbolliet/armature/.github/workflows/…@vX.Y.Z` | `statflows`, kedro, argo-kedro, duckdb ; extras `mlflow`, `reports`, `docs` |
| `trade-analysis` (nouveau) | projet de production : étapes et pipelines du commerce, configuration, chart **backend** (`trade-analysis-pipeline`), chart **frontend** (`trade-analysis-dashboard`, Superset), documentation, runbooks du projet | `trade_analysis` | image `ghcr.io/qbolliet/trade-analysis`, charts OCI du projet, site de documentation | `armature`, `tradestat`, `statflows` (tags git) |
| `platform` (nouveau, nom à confirmer, RQ-16) | déploiement GitOps (RD-16 à RD-19) : amorçage d'ArgoCD, services partagés (PostgreSQL CloudNativePG, MLflow, contrôleur Argo Workflows), déclaration de chaque projet (Applications backend et frontend, base et rôles), frontend unifié éventuel | aucun (YAML seulement) | rien : c'est l'état désiré du cluster | charts et images **publiés** des projets, épinglés par version |

Les quatre dépôts sont clonés dans le même dossier parent (`…/COD Code/`), à côté de
`statflows` et `ts-forecast`.

**Règle de dépendance** (vérifiée par `import-linter` dans la CI de chaque dépôt de code) :

- `tradestat` n'importe ni `kedro*`, ni `mlflow`, ni `argo_kedro`, ni `armature`, ni le projet ;
- `armature` n'importe ni `tradestat`, ni le projet, ni aucun paquet de domaine ;
- le projet importe `armature`, `tradestat`, `statflows`. Rien ne l'importe ;
- `platform` ne contient pas de code. Il ne référence que des **artefacts publiés** (charts
  OCI, tags d'image) et jamais un chemin d'un autre dépôt. Aucun dépôt de code ne connaît
  `platform` : un projet expose seulement ce qu'il attend de la plateforme (RS-14).

### 2.2 Arborescences cibles

```
tradestat/                      # dépôt existant, recentré
├── tradestat/
│   ├── trade/                       # inchangé (processing, vulnerabilities, aggregation, methodology.py)
│   ├── storage/                     # Loader / Saver tabulaires (inchangé)
│   └── tracking.py                  # protocole minimal : RunTracker, NullTracker, NULL_TRACKER, flatten_metrics, run_params
├── tests/                           # tests de méthodologie uniquement
├── tools/api_snapshot.py            # garde-fou de l'API publique
├── notebooks/, *.tex, bibliography.bib, AGREGATION_*.md
├── .github/workflows/ci.yml         # tests + lint-imports (+ release-please)
└── pyproject.toml                   # roue : tradestat seul ; aucune dépendance d'orchestration

armature/                             # nouveau
├── armature/
│   ├── ducklake/      {location, connector, table, cursors, maintenance}.py
│   ├── freshness/     {registry, fingerprint, force, decision}.py
│   ├── tracking/      {base, mlflow, report, sections, publish}.py
│   ├── steps/         {result, maintenance, downloads, serving}.py
│   ├── serving/       catalog.py    # ServingCatalog (transaction unique)
│   ├── kedro/         {settings, config, hooks, mlflow_hook, datasets, mlflow_datasets,
│   │                   nodes, cli, config_check, docs_config}.py, pipelines/maintenance.py
│   ├── deploy/        {config, render}.py   # DAG Argo via argo-kedro
│   ├── docs_site/     {build, plugin}.py    # `armature docs build`, plugin mkdocs des pages générées (RS-15)
│   ├── methodology.py                # verrou : empreintes d'AST, lock --bump / --accept
│   ├── parallel.py
│   └── cli.py                        # console `armature` : chart sync, docs build
├── charts/
│   └── armature-pipeline/             # chart BIBLIOTHÈQUE : WorkflowTemplate, CronWorkflow, pré-vol, SA
├── template/                         # template copier d'un projet backend (RS-07)
├── examples/                         # projet généré de référence (prévision jouet), testé en CI ; son site est publié dans celui du socle
├── .github/workflows/
│   ├── reusable-{tests,image,helm,docs}.yml   # on: workflow_call
│   └── ci.yml, release-please.yml, charts.yml, template-smoke.yml
├── docs/                             # site du socle : concepts, guides, contrat plateforme, référence
└── pyproject.toml

trade-analysis/               # nouveau, historique de kedro_pipeline conservé
├── trade_analysis/            # ex-kedro_pipeline, sans le générique
│   ├── settings.py, pipeline_registry.py, cli.py, __main__.py
│   ├── config.py                     # millésimes de nomenclature, macros SQL
│   ├── methodology_sources.py, methodology.lock   # déclarations du verrou (modules tradestat)
│   ├── io/registry_views.py
│   ├── reporting/figures.py          # ex-tradestat/tracking/figures.py
│   ├── steps/   {_config, downloads (planificateurs), coverage, reference, baci, partners,
│   │             network, synthesis, coherence, serving (fragments SQL)}.py
│   └── pipelines/{downloads, baci, vulnerabilities, synthesis, serving}/
├── config/{base, cloud, local, test, demo}/   # demo retiré en K-18
├── helm/
│   ├── trade-analysis-pipeline/      # BACKEND : templates minces appelant `armature-pipeline`,
│   │                                 # files/dag-<env>.yaml, files/armature/ (synchronisés), préréglages
│   └── trade-analysis-dashboard/     # FRONTEND autonome (ex-trade-dashboard) : Superset d'Onyxia en
│                                     # dépendance, configuration, Job d'import, files/dashboard/
├── superset/                         # README + export versionné « Vulnérabilités »
├── tools/{superset_bundle, sync_chart_files}.py   # outillage du frontend (propre au projet)
├── deploy/platform/                  # fragment à reporter dans `platform` (Applications, valeurs, base et rôles)
├── docs/, mkdocs.yml                 # site du projet, construit avec le plugin d'`armature`
├── docker/Dockerfile
├── tests/ (dont tests/golden/split/ : références de non-régression du découpage)
├── PIPELINE_ARCHITECTURE.md, PIPELINE_PROMPTS.md   # historique du projet
└── pyproject.toml

platform/                             # nouveau (RD-16) : aucun code Python
├── bootstrap/                        # amorçage d'ArgoCD (si la plateforme ne le fournit pas), AppProject, application racine
├── apps/                             # application racine (app-of-apps) : une Application par service et par projet
├── services/
│   ├── postgresql/                   # Cluster CloudNativePG partagé, rôles et bases gérés, sauvegardes S3 (P-02)
│   ├── mlflow/                       # serveur MLflow partagé : métadonnées PostgreSQL, artefacts S3 (P-02)
│   └── argo-workflows/               # contrôleur namespacé (P-02 ; service Onyxia jusque-là)
├── projects/
│   └── trade-analysis/               # Applications backend et frontend (chart OCI + version), valeurs
│                                     # d'environnement (tag d'image, noms des secrets), recette/ hors racine
├── frontends/                        # (plus tard) frontend unifié de plusieurs projets
├── README.md, docs/                  # runbooks : amorçage, ajout d'un projet, montée de version,
│                                     # retour arrière, sauvegarde et restauration
└── .github/workflows/ci.yml          # rendu hors ligne (helm template, kubeconform), sans accès au cluster
```

### 2.3 Contrat externe inchangé

Ce que la production **voit** ne change pas. C'est l'invariant central du découpage,
contrôlé par les références de R-01 (RS-08) :

| Domaine | Inchangé |
|---|---|
| DuckLake | noms des bases PostgreSQL, alias, schémas, tables, clés primaires, chemins S3 de données (`trade/datasets/…`) |
| Registres S3 | registres de téléchargement `statflows`, registres de fraîcheur (`trade/state/…`), curseurs (`trade/state/cursors/{step}.json`), travail BACI (`trade/work/baci/<V>/`), cache de correspondances |
| Empreintes | **toutes** les empreintes de fraîcheur (noms, paramètres, `revision` du verrou) : zéro recalcul à la bascule |
| MLflow | noms d'expériences, clés de tags, noms de métriques (`checks/*`, `freshness/*`…), chemins d'artefacts (`report/…`) |
| Argo | `WorkflowTemplate` `trade-pipeline`, `CronWorkflow` `trade-pipeline-daily` / `-weekly`, points d'entrée, noms de tâches, paramètres (`force-steps`, `force-vintages`, `image-tag`…), mutex, labels |
| Kubernetes | noms des secrets `trade-*` et clés d'environnement lues, compte de service, **noms et spécifications des ressources du backend** (le `releaseName` de l'Application backend reprend le nom de l'actuelle release Helm, donc `app.kubernetes.io/instance` est inchangé) |
| Superset | **données** du tableau de bord : connexion DuckDB au catalogue `serving`, schémas `dashboard` / `demo_dashboard`, datasets, identifiant (UUID) du tableau de bord, nom d'hôte public si la plateforme le permet. L'**instance** Superset est recréée (RD-20) |
| Services | PostgreSQL, MLflow et Argo Workflows **jusqu'à P-02** : mêmes services Onyxia, mêmes bases, mêmes secrets. P-02 les migre sous `platform` en préservant le contenu des bases (catalogues, MLflow) |
| Commandes | `kedro trade …` (config-check, render-argo, docs-config, invalidate-freshness, methodology) |

**Changements admis** (listés dans `tests/golden/split/allowed_changes.yml`, chacun
justifié) :
- module de la commande des pods (`python -m kedro_pipeline` → `python -m trade_analysis`) ;
- chemins d'import Python ;
- chaînes `type:` des datasets du catalogue Kedro ;
- label `helm.sh/chart` (nom et version du chart ; le nom de l'image ne change pas) ;
- `code_hash` du verrou s'il dépend de chemins (jamais `revision`) ;
- injection des déclarations du projet (décision du 2026-12-03, R-02) : une fonction interne
  reçoit en argument ce qu'elle lisait elle-même dans le code du commerce (registre des
  sections du rapport de run, sources du verrou déclarées par nom de module, chemin du
  verrou ; depuis R-03, filtres de périmètre du forçage ponctuel et pas MLflow d'une unité
  suivie ; depuis R-05, planificateur des requêtes d'un téléchargement avec ses rappels de
  publication des référentiels et d'audit, fragments SQL, tables de remplacement des sources
  facultatives et prélude de macros de la publication de service). Sa signature change en
  conséquence, et une fonction peut être remplacée par la déclaration qu'elle encapsulait
  (`report_layout` → `SECTIONS`, `_PLANNERS[source]` → argument `planner`) ; le projet garde
  alors sous un autre nom la fonction qui assemble ses déclarations (`run_download` →
  `download_source`, `publish_serving` → `publish_dashboard`). Le projet passe les mêmes
  déclarations : aucune valeur calculée, aucun rapport, aucune empreinte ne change ;
- commandes d'administration ajoutées au groupe `kedro <ns>` (décision du 2026-12-04, R-04) :
  `invalidate-freshness` (auparavant le script `scripts/invalidate_freshness.py`, conservé comme
  simple appel de la commande) et `methodology` (auparavant `python -m
  kedro_pipeline.methodology`). Les commandes existantes et leurs options ne changent pas.

S'y ajoutent les changements de **déploiement** (décision du 2026-12-03) :
- la release Helm est remplacée par deux Applications ArgoCD ;
- les chemins de valeurs perdent les préfixes `pipeline.` / `dashboard.` du parapluie ;
- la découverte par `lookup` est remplacée par des valeurs explicites ;
- le pré-vol devient un hook `PreSync` ;
- ArgoCD ajoute une annotation de suivi ;
- les ressources du frontend sont recréées sous de nouveaux noms, et les métadonnées
  Superset (utilisateurs, requêtes enregistrées) ne sont pas conservées.

Le **backend** garde à l'identique ses ressources Argo (`WorkflowTemplate`, `CronWorkflow`),
son compte de service et les secrets qu'il référence.

---

## 3. Décisions

### RD-01 — Trois dépôts : méthodologie, socle, projet

**Décision.** Le dépôt actuel est **renommé `tradestat`** (M-00) et ne contient plus que le
paquet du même nom. Deux dépôts sont créés : `armature` (socle) et `trade-analysis` (projet),
ce dernier reprenant l'ancien nom du dépôt.

**Justification.** La demande distingue trois responsabilités qui évoluent à des rythmes
différents : la méthodologie (publications, révisions de formules), le socle (réutilisé par
d'autres projets) et le projet (configuration, déploiement, tableau de bord). Le socle n'est
pas propre à la statistique. C'est un **squelette de mise en production** pour tout type de
pipeline Kedro : apprentissage automatique, statistique, règles métier. D'où `armature`, la
structure porteuse sur laquelle on coule n'importe quel ouvrage. Le mot est le même en
français et en anglais et n'évoque aucun domaine. Noms écartés : `statops` (connotation
statistique), `chassis`, `shipyard`, `launchpad`. `trade-analysis` désigne le produit
(analyse du commerce : scores de vulnérabilité et tableau de bord) et reprend le nom sous
lequel la production est déjà connue (image, chart, labels) ; `tradestat` désigne la boîte à
outils méthodologique.

**Note.** Avant le 2026-12-02, `trade-analysis` désignait le dépôt unique, dont le paquet de
méthodologie s'appelle `tradestat` depuis PD-25. Le nom passe au **projet** (dépôt
`trade-analysis`, paquet `trade_analysis`) ; le dépôt de méthodologie devient `tradestat`.
Attention à la lecture des documents antérieurs (ARCH, `PIPELINE_PROMPTS.md`) : un
`trade-analysis` y désigne l'ancien dépôt unique.

### RD-02 — Le socle est un paquet versionné, accompagné d'un template copier

**Décision.** `armature` est un **paquet** installable (le code générique) **et** il
contient un **template copier** (`template/`) qui génère le squelette d'un projet : settings
Kedro, configuration, Dockerfile, workflows, chart, documentation, exemple.

**Justification.** Le code générique (≈ 12 000 lignes) porte des invariants subtils
(fraîcheur, idempotence, transactions, suivi jamais bloquant). Un simple « dépôt template »
GitHub le **copierait** dans chaque projet, et les copies divergeraient dès le premier
correctif. Un paquet se met à jour en changeant un tag. À l'inverse, le squelette (fichiers
que le projet modifie) ne peut pas vivre dans un paquet. Copier, contrairement à cookiecutter
ou au template GitHub, sait **mettre à jour** un projet généré (`copier update`) quand le
squelette évolue.

**Écarté.** Template GitHub seul (divergence du code). Paquet seul (chaque projet réécrit son
squelette à la main). Monorepo des trois (pas de cycle de vie séparé pour la méthodologie).

### RD-03 — Découplage en place d'abord, extraction mécanique ensuite

**Décision.** Les frontières sont d'abord construites **dans `tradestat`** (R-02 à
R-06). Le paquet `armature/` est créé à la racine du dépôt **sous son nom définitif**, et les
chart bibliothèque sous `helm/armature-pipeline`. La suite de tests complète et les références de
R-01 restent vertes à chaque prompt. L'extraction (R-07, R-09, R-10) n'est plus alors qu'un
déplacement de fichiers, sans changement d'import pour `armature`.

**Justification.** Refactoriser et déplacer en même temps, dans trois dépôts sans CI
commune, ferait perdre la preuve de non-régression. En place, une seule commande
(`uv run pytest`) couvre tout.

### RD-04 — Suivi d'exécution : protocole minimal dans `tradestat`, outillage dans `armature`

**Décision.** `tradestat/tracking/` devient le module `tradestat/tracking.py`, réduit à ce
que la méthodologie importe : `RunTracker` (Protocol), `NullTracker`, `NULL_TRACKER`,
`flatten_metrics`, `run_params`. `armature.tracking.base` redéclare un `RunTracker`
**structurellement identique**, et porte le reste : traqueurs de capture et
d'enregistrement, `ArtifactCollector`, `log_metrics_series`, `rekey_metrics`. Il accueille
aussi `mlflow.py` et `report.py`, moteur pur des contrôles et du rendu Markdown / HTML.
Les **figures par étape** (`figures.py`) vont au projet. Le moteur de rapport les reçoit
par un **registre de sections** (`armature.tracking.sections`) que le projet renseigne dans
ses settings.

*Réalisé en R-02.* Le registre (`SectionsRegistry`) n'est jamais global : il est passé en
argument à `build_step_report` / `build_node_report` et à `node_reporting`. Les nœuds du
projet et les scripts passent `kedro_pipeline.reporting.figures.SECTIONS`. Depuis R-04, le
nœud de maintenance (générique) le reçoit de la fabrique de son pipeline
(`armature.kedro.pipelines.maintenance.create_pipeline(sections=…)`), que le projet appelle
avec `SECTIONS` ; `project_settings` ne le porte pas. Le `run_params`
d'`armature` exige le nom du paquet dont il journalise la version (clé
`<paquet>_version`), et celui de `tradestat` garde `tradestat_version`.

**Justification.** La méthodologie journalise des métriques sans connaître MLflow : c'est
du typage structurel, sans dépendance. Dupliquer une centaine de lignes de protocole coûte
moins qu'une dépendance de `tradestat` vers le socle. Un test de conformité dans le projet
vérifie que les traqueurs de `armature` satisfont `tradestat.tracking.RunTracker`.

### RD-05 — Verrou méthodologique : mécanisme dans `armature`, verrou dans le projet

**Décision.** `armature.methodology` porte le mécanisme. Il résout les sources déclarées
**par nom de module** (`tradestat.trade.vulnerabilities.metrics::HHI`, par `importlib`)
plutôt que par chemin de dépôt, et expose la commande `kedro <ns> methodology lock
[--bump|--accept] <nom>`. Les déclarations (`methodology_sources.py`) et le fichier
`methodology.lock` restent dans **le projet**.

**Justification.** La `revision` entre dans les empreintes de fraîcheur : décider qu'un
changement de formule recalcule la production est un acte **du projet**. Ce moment arrive
quand le projet **adopte** une nouvelle version de `tradestat`. La montée de version de
`tradestat` dans le projet fait échouer le test du verrou jusqu'à la décision `--bump` ou
`--accept`. La règle reste celle d'ARCH (« une correction d'implémentation recalcule
automatiquement »), et `tradestat` ne dépend pas du socle. Pour un projet de prévision, les
déclarations viseraient les modules de `tsforecast` et du projet.

**Conséquence.** L'empreinte d'AST de chaque source est inchangée par la résolution par
module (même source, même arbre : vérifié en R-02 sur les 59 sources). En revanche,
`code_hash` condense les couples `source=empreinte`, et le libellé des sources passe de
`tradestat/…/x.py` à `tradestat.….x`. Tous les `code_hash` changent donc, une fois. Le
changement s'est réglé par `--accept` sans `--bump`. Les `revision` sont inchangées, donc
les empreintes de fraîcheur aussi.

*Réalisé en R-02.* `kedro_pipeline/methodology.py` reste au projet jusqu'à R-04. Il lie le
mécanisme au projet (`LOCK`, `load_lock`, `revised`) et garde la commande
`python -m kedro_pipeline.methodology lock`, que R-04 remplace par `kedro <ns> methodology
lock`.

*Réalisé en R-04.* La commande `kedro trade methodology {check, lock} [--bump|--accept]`
transmet ses arguments à `armature.methodology.main` avec le verrou du projet ;
`kedro_pipeline/methodology.py` ne garde que la liaison (`LOCK`, `load_lock`, `revised`). Seul
l'en-tête de `methodology.lock` (la commande qu'il cite) a changé : aucune `revision`, aucun
`code_hash`.

### RD-06 — Points d'extension limités à ce que deux projets justifient

**Décision.** Le socle n'introduit que les points d'extension de RS-03. Tout le reste est
**paramétré**, et non abstrait : noms, préfixes, chemins, cadences, espace de noms CLI. Le
code propre à un domaine reste dans le projet, même s'il « pourrait » servir ailleurs. C'est
le cas des unités reporter × produit, de l'audit de couverture et des référentiels de
nomenclature. Une extraction ultérieure vers `armature` ou `statflows` se décide quand un
second projet en a besoin (RQ-08).

**Justification.** Généraliser sans second utilisateur produit des abstractions fausses
(RR-06). Le cas PIB / finances publiques (RS-12) sert de **test** à chaque point d'extension.

### RD-07 — Historique git : conservé par `git filter-repo`

**Décision.** `tradestat` garde tout son historique et reçoit le tag `pre-split` avant
d'être recentré. `trade-analysis` et `armature` sont créés par `git filter-repo` sur un
clone de `tradestat`, en retenant les **anciens et nouveaux chemins** des fichiers
qu'ils reçoivent (liste tirée du manifeste de R-01). `git log --follow` reste donc utile.

### RD-08 — Continuité de production : mêmes noms côté backend, nouvelle image, adoption par ArgoCD

**Décision** (révisée le 2026-12-03, voir RD-20). La bascule (R-12) fait **adopter** les
ressources du backend par l'Application ArgoCD `trade-analysis-pipeline`. Cette
Application est déclarée dans `platform` avec :
- le chart OCI `trade-analysis-pipeline` ;
- la nouvelle image `ghcr.io/qbolliet/trade-analysis:sha-…` ;
- `releaseName` = nom de l'actuelle release Helm.

Les noms de ressources sont préservés par valeurs explicites (`workflow.name:
trade-pipeline`, `nameOverride`, `releaseName`). Le frontend est recréé par une seconde
Application. L'image garde le nom de paquet GHCR `ghcr.io/qbolliet/trade-analysis` : les
anciens tags `sha-…` restent disponibles pour le retour arrière (runbook de RS-10). Le dépôt
`trade-analysis` doit recevoir l'accès en écriture à ce paquet (M-06).

**Preuve d'équivalence.** Avant de basculer, une Application de recette **temporaire**
(`trade-analysis-recette`, `workflow.name` distinct) exécute le nouveau code en
environnement `demo`, sur les bases demo déjà calculées par l'ancien code (K-17d). Aucune
unité planifiée (`freshness/units_planned` = 0, hors données réellement nouvelles) prouve
que les empreintes et les décisions sont identiques.

### RD-09 — Charts : une bibliothèque backend dans `armature`, des charts applicatifs dans le projet

**Décision** (révisée le 2026-12-03). `armature-pipeline` est le **seul** chart du socle.
C'est un chart Helm de type `library`, qui expose des templates nommés
(`armature-pipeline.workflowtemplate`, `.cronworkflows`, `.serviceaccount`, `.secrets`,
`.preflight`, …). Le chart backend du projet (`helm/trade-analysis-pipeline`) contient des
templates d'**une ligne** qui les incluent avec le contexte du projet. `.Files` désigne alors
les fichiers **du projet**, c'est-à-dire les DAG rendus. Le script que le socle doit
embarquer dans un ConfigMap (pré-vol) est copié depuis le paquet installé vers
`files/armature/` par `armature chart sync`, et vérifié par `--check` en CI. C'est le motif
de `tools/sync_chart_files.py`, déjà en place.

Le chart **frontend** (`helm/trade-analysis-dashboard`, ex-`trade-dashboard`) est un chart
applicatif **autonome** du projet, sans bibliothèque du socle (RD-15). L'outillage Superset
(`superset_bundle.py`, `import_dashboard.py`, `superset_serving.py`,
`tools/sync_chart_files.py`) reste dans le projet.

Le parapluie `helm/trade-analysis` **disparaît**. Les deux charts sont déployés séparément
par deux Applications ArgoCD (RD-17), ce qui supprime l'argument de « l'installation en une
seule commande ».

Les deux charts du projet sont **compatibles avec un rendu sans cluster** (ArgoCD rend par
`helm template`) :
- aucune valeur nécessaire n'est obtenue par `lookup`. La découverte reste un repli
  facultatif pour `helm install`, désactivé par défaut ;
- le pré-vol porte à la fois l'annotation `helm.sh/hook: test` et
  `argocd.argoproj.io/hook: PreSync`. ArgoCD ignore les hooks Helm quand ses propres
  annotations sont présentes ;
- aucun secret n'est généré aléatoirement dans un template.

**Justification.** Un chart applicatif générique ne peut pas lire les fichiers du chart
parent. Il faudrait faire transiter le DAG par des fichiers de valeurs, ce qui est fragile.
Un chart bibliothèque évalué dans le contexte du parent n'a pas ce problème. Pour le
frontend, la question ne se pose plus : il n'est pas gabarisé.

**Écarté** (RQ-06) : charts applicatifs génériques recevant le DAG par
`-f values-dag-<env>.yaml` ; bibliothèque `armature-dashboard` (RD-15).

### RD-10 — L'environnement `demo` survit jusqu'à K-18

**Décision.** `config/demo/` est migré dans `trade-analysis` pour la recette R-12,
puis supprimé par K-18 après K-17b. Le code fictif (`synthetic/`, scripts) n'est **pas**
migré : rien n'en dépend en production (`tests/test_synthetic_isolation.py` le prouve), et il
reste lisible au tag `pre-split`. K-17b s'y réfère pour l'inventaire.

### RD-11 — Versions et dépendances croisées

**Décision.** Chaque dépôt publie par `release-please` (comme `statflows`) des tags
`vX.Y.Z`. Le projet épingle `armature` et `tradestat` par tag git dans `[tool.uv.sources]`.
Pas de PyPI pour l'instant (RQ-03). Pendant un développement croisé, on installe en local
`uv pip install -e ../armature`, jamais commité. Une PR du projet ne fusionne qu'avec des
tags publiés.

### RD-12 — CI réutilisable

**Décision.** `armature` publie quatre workflows `on: workflow_call` (`reusable-tests`,
`reusable-image`, `reusable-helm`, `reusable-docs`). Les workflows du projet et ceux générés
par le template les appellent, épinglés par tag. Ils sont mis au point en place
(R-06 : les workflows de `tradestat` les appellent par `./.github/workflows/…`).

### RD-13 — Documentation répartie

**Décision.** Les décisions **génériques** d'ARCH sont réécrites en pages « concepts » de
`armature` sans exemple propre au commerce : PD-04, PD-10, PD-13, PD-14, PD-16, PD-18, PD-23,
PD-28, PS-06, PS-10, PS-11, PS-18, PS-19, PS-21, PS-24, PS-31. `PIPELINE_ARCHITECTURE.md` et
`PIPELINE_PROMPTS.md` partent avec leur historique dans `trade-analysis`, où ARCH reste
la référence du projet et renvoie à `armature` pour les concepts. `AGREGATION_*.md`, les `.tex`
et la bibliographie restent dans `tradestat`. `REFACTORING_*.md` sont archivés dans
`trade-analysis/docs/history/` par K-18. Les deux sites statiques (socle, projets) sont
décrits en RD-21 et RS-15. Les runbooks de la plateforme (amorçage, ajout d'un projet,
sauvegarde) vivent dans `platform`, et ceux du projet dans son site.

**Constat de R-01.** `PIPELINE_ARCHITECTURE.md`, `PIPELINE_PROMPTS.md`, `AGREGATION_*.md`,
`AUDIT_WATERMARKS_AVAL.md`, `EXTENSION_PARCIMONIE_AVAL.md`, les `.tex` et `bibliography.bib`
ont été retirés du suivi par le commit `f5f06ec`, avant le découpage. Ils ne figurent donc
pas au manifeste et ne sont copiés nulle part : ils restent consultables par
`git show f5f06ec^:<fichier>`, et l'historique conservé de chaque dépôt (RD-07) les porte.
Les répartitions ci-dessus valent pour le cas où l'utilisateur les rétablirait.

### RD-14 — Gel fonctionnel et correctifs pendant le découpage

**Décision.** De R-01 à R-12, aucune évolution fonctionnelle. Un correctif de production se
fait sur une branche `hotfix/*` issue de la branche de référence (avant `pre-split`) ou du tag
`pre-split` (après). L'image est construite par les workflows encore présents sur cette
branche. Le correctif est ensuite reporté dans le dépôt de destination selon le manifeste.

### RD-15 — `armature` ne gabarise que le backend

**Décision.** Le socle et son template couvrent le **backend** d'un projet : pipeline Kedro,
DAG Argo, suivi, fraîcheur, publication dans le catalogue de service, chart backend. Le
**frontend** n'est pas gabarisé. Selon le cas, c'est :
- un chart applicatif du projet (cas de `trade-analysis` : Superset) ;
- ou un frontend **unifié** de la plateforme, qui lit les catalogues de service de plusieurs
  projets (`platform/frontends/`).

Un projet a donc un ou deux charts : backend, et frontend s'il en a un.

**Contrat backend → frontend.** Le frontend ne connaît du backend que le **catalogue de
service** : DuckLake, schémas publiés (par exemple `dashboard`), lu avec un **rôle
PostgreSQL en lecture seule** propre au projet (`<projet>_reader`, ex-`superset_reader`
jamais créé, RC-09) et des identifiants S3 en lecture. Aucune ressource du frontend ne
référence une ressource du backend.

**Justification.** Le backend obéit à des invariants subtils, que le socle doit garantir à
l'identique dans tous les projets. Le frontend, lui, varie d'un projet à l'autre et a
vocation à être mutualisé. Gabariser Superset figerait un outil de restitution dans le socle
d'un squelette qui vise aussi l'apprentissage automatique ou les règles métier, sans second
utilisateur pour justifier l'abstraction (RD-06). L'outillage Superset reste dans le projet.
Il sera extrait vers `platform/frontends/` si un frontend unifié voit le jour.

### RD-16 — Trois couches de déploiement et un dépôt `platform`

**Décision.**

| Couche | Contenu | Où c'est décrit | Cycle de vie |
|---|---|---|---|
| **Plateforme** | ArgoCD, PostgreSQL (CloudNativePG), MLflow, contrôleur Argo Workflows ; plus tard un frontend unifié | `platform/services/`, `platform/bootstrap/` | rare ; partagé par tous les projets |
| **Backend d'un projet** | `WorkflowTemplate`, `CronWorkflow`, compte de service, pré-vol | chart publié par le projet ; Application et valeurs d'environnement dans `platform/projects/<projet>/` | à chaque version d'image |
| **Frontend d'un projet** | Superset et sa configuration, Job d'import | idem | rare |

`platform` est le **seul** endroit qui décrit ce qui tourne sur le cluster. Un projet
**publie** (image, charts OCI) et décrit en `deploy/platform/` le fragment à y reporter :
Applications, valeurs, base et rôles, généré par le template. **Déployer** une nouvelle
version d'un projet, c'est modifier une ligne de `platform` : version du chart, tag
d'image.

**Justification.** Les services partagés n'appartiennent à aucun projet : les décrire dans
`trade-analysis` empêcherait un second projet de les partager sans dépendre du premier. Un
dépôt de déploiement séparé des dépôts de code est le modèle GitOps courant : droits
distincts, historique des déploiements lisible, retour arrière par `git revert`.

**Écarté.** Services partagés dans `armature` (le socle deviendrait opinioné sur une
plateforme particulière) ; Applications dans chaque dépôt de projet (pas de vue d'ensemble,
pas de place pour les services partagés).

### RD-17 — GitOps par ArgoCD pour l'état durable ; Argo Workflows pour l'exécution

**Décision.** Tout ce qui doit **exister durablement** sur le cluster est réconcilié par
ArgoCD depuis `platform`. C'est le cas des services (PostgreSQL, MLflow, Superset, API
éventuelle, contrôleur Argo Workflows) et des ressources déclaratives du backend
(`WorkflowTemplate`, `CronWorkflow`, compte de service). Argo Workflows reste le moteur qui
**exécute** les lots.

Politique de synchronisation :
- `automated` + `selfHeal` pour les projets, une fois la bascule validée ;
- `prune` activé seulement après la bascule ;
- **aucun** finaliseur de suppression en cascade sur les Applications de production ;
- suivi des ressources par **annotation**.

**Justification.** Argo Workflows ne maintient aucun service en vie. Les Deployments et
StatefulSets relancent déjà les pods en échec. Ce qui manque aujourd'hui (RC-09), c'est un
état **déclaré** : réinstallable, corrigé en cas de dérive, historisé.

| Option | Écart / limite |
|---|---|
| `helm upgrade` à la main (actuel) | aucune réconciliation, état connu du seul opérateur, valeurs Onyxia non versionnées |
| helmfile, Terraform / OpenTofu | appliquent une fois, sans corriger la dérive ; état Terraform à héberger |
| Flux | équivalent fonctionnel, sans interface de visualisation ; ArgoCD est de la même famille qu'Argo Workflows |
| Services lancés depuis l'interface Onyxia | non déclarés, non reproductibles |
| **ArgoCD** (retenu) | ses CRD sont cluster-scoped : elles sont déjà installées sur le SSP Cloud et le namespace peut créer des `Application` (constaté en M-00b, RQ-15) |

**Limites assumées.** ArgoCD ne relance pas un workflow en échec : c'est le rôle du
`retryStrategy` d'Argo Workflows et des contrôles du rapport de run (tag `health`). ArgoCD
garantit seulement que ce qui tourne est ce qui est décrit.

### RD-18 — Services partagés : opérateur pour PostgreSQL, MLflow et contrôleur Argo mutualisés

**Décision.**
- **PostgreSQL** par l'**opérateur CloudNativePG** : il est déjà présent sur le cluster
  (RC-09) ; confirmé en M-00b (CRD `clusters`, `backups`, `scheduledbackups`, `databases`
  présentes, droit de créer un `Cluster` dans le namespace). Un `Cluster` partagé est
  déclaré dans `platform/services/postgresql/`, avec :
  - sauvegardes continues vers S3 (archivage WAL + `ScheduledBackup`). La version de
    l'opérateur n'a pas été relevée en M-00b : le prompt qui écrit ce manifeste la lit sur
    le cluster (`kubectl get deployment -A -l app.kubernetes.io/name=cloudnative-pg -o
    jsonpath='{..image}'`, ou à défaut le champ `status` d'un `Cluster` existant). À partir
    de la 1.26, l'archivage S3 intégré (`barmanObjectStore`) est déprécié au profit du
    plugin Barman Cloud (CRD `objectstores.barmancloud.cnpg.io`) : le manifeste suit ce
    que la version installée fournit ;
  - **rôles gérés** (`managed.roles`) ;
  - bases déclarées par la CRD `Database`, présente sur le cluster (le Job SQL idempotent
    en hook `PostSync` n'est plus qu'un repli).

  Une base par catalogue DuckLake, aux noms inchangés. Pour chaque projet, un rôle
  d'écriture (backend) et un rôle de lecture (frontend). Un rôle et une base pour MLflow.
  Un seul cluster tant que la charge le permet.
- **MLflow** : **un** serveur partagé, avec les métadonnées dans la base `mlflow` du cluster
  et les artefacts sur S3. Chaque projet garde ses propres noms d'expériences : c'est déjà
  le cas, et le contrat plateforme (RS-14) l'impose.
- **Argo Workflows** : un contrôleur namespacé, partagé par les projets du namespace. Le
  service Onyxia est conservé jusqu'à P-02, puis le contrôleur est déclaré dans `platform` :
  l'installation namespacée est possible, les CRD étant préinstallées (constaté en M-00b ;
  version du contrôleur à relever sur le cluster au moment de P-02 pour épingler le chart).
- **Mutualisation** : tout nom porté par un projet sur une ressource partagée est
  **préfixé** par le projet. C'est le cas de `WorkflowTemplate`, `CronWorkflow`, mutex,
  secrets, compte de service, bases et rôles PostgreSQL, préfixes S3, expériences MLflow.
  Le préfixe vient de `project_settings(label_prefix=…)` et est contrôlé par `config-check`.

**Justification.** Pour une base avec état, un opérateur gère ce qu'un chart ne fait
qu'installer : bascule, sauvegarde et restauration à un instant donné, génération et rotation
des mots de passe. MLflow et le contrôleur sont sans état propre (tout est dans PostgreSQL
et S3), donc faciles à partager.

### RD-19 — Aucun secret dans git

**Décision.** Les secrets ne sont jamais versionnés. Ordre de préférence :
1. secrets **générés par un opérateur** : CloudNativePG crée un Secret par rôle géré, que
   les charts référencent par nom ;
2. **External Secrets Operator** alimenté par le Vault du SSP Cloud : l'opérateur est
   présent et le Vault accessible depuis le namespace (constaté en M-00b, RQ-18). Un
   `SecretStore` du namespace pointe vers le Vault ; chaque secret non généré par un
   opérateur (identifiants S3, clés d'API, `SECRET_KEY` de Superset) est un
   `ExternalSecret` versionné dans `platform`, dont la valeur vit dans le Vault ;
3. en dernier recours (amorçage du `SecretStore` lui-même, si son authentification au
   Vault l'exige, ou installation hors plateforme), **secrets d'amorçage** créés une fois par une commande documentée dans `platform`
   (`kubectl create secret … --from-env-file`), puis référencés par nom.

Les charts ne créent plus de secret à partir d'une valeur. Le mode `secrets` du chart
backend reste réservé aux installations hors plateforme. Aucun secret aléatoire n'est
généré dans un template : la `SECRET_KEY` de Superset passe par `existingSecret`, faute de
quoi ArgoCD la régénérerait à chaque synchronisation.

### RD-20 — Bascule directe sous ArgoCD en R-12 ; services avec état migrés en P-02

**Décision** (2026-12-03). R-12 bascule le **déploiement** (release Helm → Applications
ArgoCD) en même temps que le code. Les services avec état, en revanche, ne bougent pas : ils
sont migrés en P-02, après la surveillance (M-07) et le retrait du demo (K-17b).

En R-12 :
- **Backend** : l'Application adopte les ressources existantes (mêmes noms, RD-08). Les
  enregistrements de la release Helm (`sh.helm.release.v1.<release>.v*`) sont sauvegardés
  puis supprimés **sans** supprimer les ressources : Helm ne gère plus rien.
- **Frontend** : les ressources de l'ancien Superset sont supprimées. La seconde
  Application recrée Superset, sa configuration et le Job d'import (hook `PostSync`). Les
  métadonnées Superset hors tableau de bord sont **perdues** (décision du 2026-12-03).
- **Services** (PostgreSQL, MLflow, Argo Workflows) : les services Onyxia sont inchangés et
  référencés par des secrets nommés explicitement.

Repli si ArgoCD est indisponible (RQ-15) : même découpage en deux charts, installés par deux
`helm upgrade --install` dont les valeurs sont versionnées dans `platform`. Le GitOps est
alors reporté. M-00b a constaté qu'ArgoCD est disponible : ce repli n'est pas retenu et ne
sert plus que de retour arrière (RR-17).

**Justification.** C'est le choix de l'utilisateur : ne faire qu'une bascule de
déploiement. Le risque est contenu, car le backend garde ses noms et le frontend est
reconstructible. Migrer les bases dans la même fenêtre mêlerait deux preuves de
non-régression (code et données).

### RD-21 — Deux sites statiques : le socle et le squelette des projets

**Décision.**
- **Site d'`armature`** : concepts, guides, contrat plateforme, référence de l'API. Il
  publie aussi le **site rendu du projet d'exemple** (`/example/`), qui montre à quoi
  ressemble le site d'un projet.
- **Site d'un projet** : le template livre `mkdocs.yml` et les pages que le projet modifie
  (accueil, méthodologie, exploitation). Les pages **génériques** sont produites à la
  construction par le plugin mkdocs d'`armature`, et ne sont jamais copiées dans le projet :
  kedro-viz, référence de la configuration, catalogue de données, cadences et DAG, valeurs
  du chart, liens vers MLflow et le frontend.

**Justification.** Une page copiée dans le projet diverge, et `copier update` y créerait des
conflits. Une page générée suit la version du paquet. Publier le site de l'exemple teste le
squelette en CI (`mkdocs build --strict`).

---

## 4. Spécifications

### RS-01 — Répartition des fichiers

Principe : **un test va où va le code qu'il teste**. Le manifeste exhaustif fichier par
fichier (`refactoring/split-manifest.yml`, produit par R-01) fait foi. La table ci-dessous
en est le pré-remplissage, que R-01 corrige et complète.

| Source (`tradestat@pre-split`) | Destination | Remarque |
|---|---|---|
| `tradestat/trade/**`, `tradestat/storage/**`, `tradestat/__init__.py` | **tradestat** (reste) | |
| `tradestat/tracking/base.py` (5 noms : `RunTracker`, `NullTracker`, `NULL_TRACKER`, `flatten_metrics`, `run_params`, et leurs dépendances privées `MetricSeries`, `flatten_params`, `_walk`, `_clean_key`) | **tradestat** `tracking.py` | RD-04 |
| `tradestat/tracking/{base (reste), mlflow, report}.py` | **armature** `tracking/` | RD-04 |
| `tradestat/tracking/figures.py` | **projet** `reporting/figures.py` | registre de sections ; fait en R-02 (`kedro_pipeline/reporting/figures.py`, registre `SECTIONS`) |
| `kedro_pipeline/io/{ducklake, cursors, maintenance}.py` | **armature** `ducklake/` | exemples de docstrings neutralisés ; fait en R-03 : `ducklake.py` réparti entre `location.py`, `connector.py` et `table.py` |
| `kedro_pipeline/io/freshness.py` | **armature** `freshness/` | fait en R-03 : réparti entre `fingerprint.py`, `registry.py`, `force.py` et `decision.py` ; filtres de périmètre du forçage déclarés par le projet (`kedro_pipeline/freshness_scope.py`) |
| `kedro_pipeline/io/{serving, datasets, mlflow_datasets, download_report}.py` | **armature** `serving/`, `kedro/`, `steps/downloads.py` ; `ConcordanceCache` et `ConcordanceCacheDataset` (cache des tables UNSD) → **projet** | `serving.py` et `download_report.py` faits en R-03 (`serving/catalog.py`, `steps/downloads.py`) ; `datasets.py` scindé et `mlflow_datasets.py` déplacé en R-04 (`kedro/datasets.py`, `kedro/mlflow_datasets.py` ; cache UNSD dans `kedro_pipeline/io/datasets.py`) |
| `kedro_pipeline/io/__init__.py` | **projet** | docstring du paquet des datasets et vues de registres restants : depuis R-03, plus aucun réexport, chaque nom s'importe depuis son module |
| `kedro_pipeline/io/tracking.py` | **armature** `tracking/publish.py` ; `vintage_step`, `flow_run_metrics` → **projet** | fait en R-03 : `kedro_pipeline/reporting/metrics.py` ; `node_unit_runs` reçoit le pas d'une unité (`unit_step`) |
| `kedro_pipeline/io/registry_views.py` | **projet** | unités reporter × produit (RQ-08) |
| `kedro_pipeline/steps/{result, maintenance}.py`, `parallel.py` | **armature** | fait en R-03 (`armature/steps/`, `armature/parallel.py`) |
| `kedro_pipeline/steps/downloads.py` | **armature** `steps/downloads.py` (exécution `statflows`, politique d'échec, métriques) ; planificateurs Comtrade / Comext → **projet** | RS-03 ; fait en R-05 : protocole `QueryPlanner`, `PlannedQueries`, `DownloadPlan`, `plan_download(planner, …)`, `download_planned`, `download_result`, `run_download(planner, …, publish_codelists=, audit=)`, `cap_queries`, `max_runtime`, `query_metrics` dans armature ; `plan_comtrade`, `plan_eurostat`, `PLANNERS`, référentiels, audit de couverture et `download_source` au projet |
| `kedro_pipeline/steps/serving.py` | **armature** `steps/serving.py` (rendu des gabarits SQL par `string.Template`, publication) ; fragments (pivot de synthèse, incertitude, prédicat partenaires) → **projet** | RS-03 ; fait en R-05 : `SourceTable`, `ServingContext`, `render_context`, `render_sql`, `build_table_specs`, `quality_metrics`, `publish_serving(tables, context, catalog, …)` dans armature ; `source_tables`, fragments, `serving_context`, `resolve_mode` et `publish_dashboard` au projet |
| `kedro_pipeline/steps/{baci, partners, network, synthesis, coherence, coverage, reference, _config}.py` | **projet** | |
| `kedro_pipeline/{mlflow_hook, docs_config}.py` | **armature** `kedro/` | fait en R-04 |
| `kedro_pipeline/hooks.py` | **armature** `kedro/hooks.py` (`RunHooks` paramétrable) | fait en R-04 : `TradeRunHooks` disparaît, filtres de périmètre passés par `project_settings` |
| `kedro_pipeline/cli.py` | **armature** `kedro/cli.py` (`make_cli`) ; groupe `trade` → **projet** | fait en R-04 : `kedro_pipeline/cli.py` appelle `make_cli("trade", …)` et importe la commande `run` cherchée par `python -m` |
| `kedro_pipeline/config.py` | `load_parameters`, résolveurs → **armature** `kedro/config.py` ; millésimes, macros SQL → **projet** | fait en R-04 ; `experiment_name`, `active_targets`, `read_config_file` restent au projet (section `experiments`, cibles BACI, scripts) |
| `kedro_pipeline/config_check.py` | mécanisme → **armature** ; `expected_datasets` → **projet** | fait en R-04 : `catalog_mismatches`, `ExpectedRegistry`, `ExpectedServing`, `designated` → **armature** ; `expected_datasets` et contrôle du cron hebdomadaire → **projet** |
| `kedro_pipeline/methodology.py` | mécanisme → **armature** ; `METHODOLOGY_SOURCES` → **projet** | RD-05 ; fait en R-02 : `armature/methodology.py`, `kedro_pipeline/methodology_sources.py` ; le reste (liaison au verrou) → **projet** ; commande `kedro trade methodology` depuis R-04 |
| `kedro_pipeline/methodology.lock` | **projet** | |
| `kedro_pipeline/{settings, pipeline_registry, __init__, __main__}.py` | **projet** | fait en R-04 : settings via `armature.kedro.settings.project_settings` |
| `kedro_pipeline/pipelines/_common.py` | **armature** `kedro/nodes.py` | fait en R-04 : aucune cadence dans `armature` ; tags du commerce dans `kedro_pipeline/pipelines/tags.py` |
| `kedro_pipeline/pipelines/maintenance/` | **armature** `kedro/pipelines/maintenance.py` (fabrique) | fait en R-04 : sections, tags et type de machine passés par le projet |
| `kedro_pipeline/pipelines/{downloads, baci, vulnerabilities, synthesis, serving}/` | **projet** | |
| `kedro_pipeline/deploy/` | **armature** `deploy/` | fait en R-04 : chart (`workflow.chart`), espace de noms et paquet paramétrés ; labels dans les gabarits Helm (R-06) |
| `kedro_pipeline/synthetic/`, `scripts/**`, `config/profiles/`, `kubernetes/**`, `config/*/experiments.yml` | **non migrés** (tag `pre-split`) | RC-05 ; `scripts/invalidate_freshness.py` devient une commande de `armature` : depuis R-04, simple appel de `kedro trade invalidate-freshness` |
| `config/{base, cloud, local, test, demo}/` | **projet** | `demo` retiré en K-18 |
| `helm/trade-pipeline/templates/**`, `files/preflight.py`, `values.schema.json` | **armature** `charts/armature-pipeline` | bibliothèque |
| `helm/trade-pipeline/files/dag-*.yaml`, `helm/trade-pipeline/{Chart.yaml, values.yaml, .helmignore}` | **projet** `helm/trade-analysis-pipeline/` | chart backend mince |
| `helm/trade-dashboard/**` (templates, `files/**`, `Chart.lock`) | **projet** `helm/trade-analysis-dashboard/` | chart frontend autonome (RD-15) |
| `helm/trade-analysis/**` (parapluie) | **non migré** | remplacé par les Applications de `platform` ; préréglages `values-{onyxia,generic,demo}.yaml` répartis entre les deux charts du projet |
| `superset/**` | **projet** | |
| `tools/{superset_bundle, sync_chart_files}.py` | **projet** | outillage du frontend |
| `tools/build_docs.sh` | **armature** (`armature docs build`) | |
| `tools/api_snapshot.py` | **tradestat** | garde-fou d'API |
| `docker/Dockerfile`, `.dockerignore` | **projet** (et modèle dans `template/`) | |
| `.github/workflows/*` | **armature** (versions réutilisables) + appelants dans chaque dépôt | RD-12 |
| `docs/**`, `mkdocs.yml` | **projet** ; pages concepts → **armature** | RD-13 |
| `PIPELINE_ARCHITECTURE.md`, `PIPELINE_PROMPTS.md` | hors manifeste (retirés du suivi par `f5f06ec`) ; **projet** s'ils sont rétablis | RD-13 |
| `REFACTORING_*.md` | **projet** `docs/history/` (K-18) ; `refactoring/**` → **projet** | outillage et rapports du découpage |
| `notebooks/**`, `CLAUDE.md` | **tradestat** (reste) | `CLAUDE.md` désormais suivi, réécrit en R-09 |
| `AGREGATION_*.md`, `*.tex`, `bibliography.bib` | hors manifeste (retirés du suivi par `f5f06ec`) ; **tradestat** s'ils sont rétablis | RD-13 |
| `tests/vulnerabilities/`, `tests/aggregation/`, tests de méthodologie pure | **tradestat** | |
| `tests/deploy/{toy.py, test_render_toy.py, golden/toy/}` (dans `tests/armature/deploy/` depuis R-04, `toy.py` renommé `toy_dag.py`), tests de fraîcheur, curseurs, DuckLake, maintenance, parallélisme, suivi, datasets, résultat d'étape, catalogue de service | **armature** | tests ne portant que sur `statflows` tel qu'armature le consomme (`test_storage_loader_saver`, `test_storage2_tables`, `test_download_helpers`) : **armature** ; `test_optional_ducklake` : **tradestat** ; ceux du code déplacé en R-03 sont déjà dans `tests/armature/` (voir ci-dessous) |
| `tests/pipeline/**`, `tests/deploy/test_render_real.py`, tests d'étapes, de service (requêtes du commerce), de configuration, du tableau de bord, du verrou | **projet** | `test_serving_catalog` porte sur le mécanisme générique de publication : **armature**, réécrit en R-03 sur un entrepôt fictif neutre |
| `tests/test_scripts_*.py` | **projet**, réécrits sur les fonctions d'étape (mêmes assertions) | ex-K-18 étape 1 |
| `tests/test_synthetic_*.py`, section « Monde fictif » de `tests/conftest.py` | **non migrés** | |
| `tests/conftest.py` | réparti fixture par fixture : S3 simulé (`BUCKET`, `aws_env`, `s3_bucket`, `s3_client`) copié dans les trois dépôts ; `sample_*` → **tradestat** ; `ducklake_conn`, `file_connector_factory` → **armature** et **projet** ; sources factices de la synthèse et couche de service → **projet** ; monde fictif → **non migré** | les sources factices de la synthèse sont des données de test des étapes, pas le monde fictif ; la copie armature des fixtures génériques existe depuis R-03 (`tests/armature/conftest.py`), celle de `tests/conftest.py` sert les tests destinés à armature qui n'ont pas encore été déplacés |
| `tests/sqlite_catalog.py` | **projet** | ses quatre utilisateurs sont des tests du projet |
| `tests/baci_synthetic.py` | copié dans **tradestat** (`test_baci_passes`) et le **projet** (`test_baci_steps`) | données de test de BACI, pas le monde fictif |
| `tests/pipeline/fakes.py`, `tests/tracking/test_checks_target_emitted_metrics.py` | **projet** | importent le monde fictif (non migré) : à réécrire en R-10 |
| `tests/test_write_compaction.py` | copié dans **armature** et le **projet**, chacun sur ses sources | |
| tests mixtes (`test_cursors`, `test_methodology_lock`, `test_kedro_parameters`, `test_statflows_options`, `tracking/test_base_tracking`, …) | scindés test par test selon le code testé | liste et symboles dans le manifeste ; `test_cursors`, `test_statflows_options`, `tracking/test_publish_run_report`, `tracking/test_active_run_tracking` et `pipeline/test_node_reporting` scindés en R-03 |

**Placement des tests à partir de R-03.** Un test dont le sujet est du code déplacé dans
`armature`, et qui ne requiert aucun code encore à déplacer (R-04, R-05) ni aucun code du
projet, part dans `tests/armature/` dès le prompt qui déplace ce code. Ses données sont
réécrites sans vocabulaire du commerce (régions, items, éditions, entrepôt fictif), sans
affaiblir aucune assertion. Les parties propres au commerce d'un tel fichier restent au
projet, dans un fichier à part (par exemple `tests/test_freshness_scope.py` pour les
filtres de périmètre du forçage). R-07 renomme `tests/armature/` en `tests/` du dépôt
`armature`. Trois contraintes de pytest (mode d'import `prepend`) en découlent :
- `tests/armature/` n'a pas d'`__init__.py`, qui masquerait le paquet `armature` ;
- son `conftest.py`, autonome, devient le module `conftest` à la place de celui de
  `tests/`. Les tests du projet importent donc les aides de leur conftest par
  `from tests.conftest import …` ;
- les noms de fichiers de test sont uniques entre `tests/`, `tests/pipeline/` et
  `tests/armature/`.

Les entrées **non suivies** par git ne sont pas dans le manifeste. R-01 les a relevées dans
`refactoring/untracked.md`, à partir des seules métadonnées du système de fichiers et sans
en ouvrir le contenu : à la racine, il ne reste que des dossiers ignorés (caches,
environnement virtuel, `build/`, `site/`, `logs/`, ancien `macroforecast/`). Les fichiers
non suivis cités auparavant (`AUDIT_WATERMARKS_AVAL.md`, `EXTENSION_PARCIMONIE_AVAL.md`,
`Trade deployment.md`, `TODO`, des `.tex`, `sspcloud_access_script.txt`) n'existent plus, et
`CLAUDE.md` est désormais suivi. L'utilisateur décide du sort des entrées restantes ;
**aucune** n'est copiée vers un nouveau dépôt sans relecture, car certaines peuvent contenir
des informations d'accès.

### RS-02 — API publique de `armature` (principaux symboles)

| Module | Symboles |
|---|---|
| `armature.ducklake` | `DuckLakeLocation`, `build_connector`, `connector_factory_for`, `CheckedConnectorFactory`, `FileConnectorFactory`, `MissingCredentialsError`, `require_credentials`, `pg_credentials_from_env`, `s3_credentials_from_env`, `DuckLakeTable`, `ConnectionReader`, `BorrowedReader`, `attached_catalog_alias`, `workflow_run_id`, `compute_write_options`, `download_buffering_options` ; `cursors.{StepCursors, current_snapshot, cursor_fingerprint, oldest_cursors, …}` ; `maintenance.{merge_adjacent, expire_snapshots, cleanup_old_files, repartition_command, …}` |
| `armature.freshness` | `FreshnessRegistry`, `RegistryEntry`, `Unit`, `UnitPlan`, `UpstreamMark`, `fingerprint`, `qualified_name`, `ScopeFilter`, `ForceSpec` (`of`, `from_runtime(…, scope_filters=…)`), `parse_force_list`, `units_to_compute`, `qualifiers_to_compute`, `upstream_is_newer`, `upstream_mark_is_newer`, `mark_pending`, `plan_metrics`, `parse_instant`, `utc_now` |
| `armature.tracking` | `RunTracker`, `NULL_TRACKER`, `CapturingTracker`, `RecordingTracker`, `ActiveRunTracker`, `log_metrics_series`, `rekey_metrics` ; `report.{evaluate_checks, render_markdown, render_html}` ; `sections.{SectionsRegistry}` ; `publish.{build_tracker, publish_run_report, publish_failure, build_step_report, build_node_report, close_stale_runs, node_unit_runs(…, unit_step=…)}` ; `NullTracker`, `ArtifactCollector`, `flatten_metrics`, `flatten_params`, `run_params`, `MlflowTracker`, `get_tracker` |
| `armature.steps` | `StepResult`, `StepProgress`, `UnitRun`, `UnitRuns`, `capturing`, `shared_runs`, `failure_message`, `mark` ; `run_maintenance` ; `downloads.{check_download_report, DownloadFailureError, download_run_metrics, QueryPlanner, PlannedQueries, DownloadPlan, plan_download, download_planned, download_result, run_download, cap_queries, max_runtime, query_metrics}` ; `serving.{SourceTable, ServingContext, render_context, render_sql, build_table_specs, quality_metrics, empty_table_sql, checked_identifier, escaped_literal, publish_serving}` (modules non réexportés par `armature.steps`, pour que son import n'importe pas `statflows`) |
| `armature.serving` | `ServingCatalog`, `ServingTableSpec`, `ServingPublicationError`, `TableStats`, `MODES` |
| `armature.kedro` | `project_settings`, `load_parameters`, `RunHooks`, `GuardedMlflowHook`, `DuckLakeTableDataset`, `FreshnessRegistryDataset`, `ServingCatalogDataset`, datasets MLflow, `node_reporting`, `make_cli`, `pipelines.maintenance.create_pipeline` |
| `armature.deploy` | `RenderConfig`, `EntryPointSettings`, `MachineSpec`, `build_dag`, `render_chart_data` |
| `armature.methodology` | `MethodologyLock`, `revised`, `source_hash`, `code_hash`, `load_lock`, `stale_names`, `update_lock`, `write_lock`, `main` (commande `check` / `lock`) |
| `armature.parallel` | `resolve_n_jobs`, `parallel_map`, `serialisable_exception` |

Les noms exacts sont ceux du code actuel, que R-03 à R-05 déplacent. La table fixe la
**destination**, pas un renommage. Un renommage n'est fait que s'il retire un nom propre au
commerce. Depuis R-03, les modules `ducklake`, `freshness`, `serving`, `steps` (résultat,
maintenance, politique d'échec des téléchargements), `parallel` et `tracking.publish` sont en
place ; `run_download` et `publish_serving` depuis R-05.

### RS-03 — Points d'extension

| Point | Forme | Fourni par le projet commerce | Fourni par un projet de prévision |
|---|---|---|---|
| Identité du projet | `armature.kedro.settings.project_settings("trade", test_root_env="TRADE_TEST_ROOT", scope_filters=…, extra_config_patterns=…, conf_source="config")` ; pas de `label_prefix` (labels portés par les gabarits Helm) | valeurs actuelles (contrat externe) | `namespace="macro"`… |
| Commandes CLI | `armature.kedro.cli.make_cli(namespace, expected_datasets=…, extra_checks=…, lock=…, invalidation=…, extra_commands=…)` ; commandes communes : `config-check`, `render-argo`, `docs-config`, `invalidate-freshness` (si `invalidation`), `methodology` (si `lock`) ; commande `run` des pods importée par `<paquet>/cli.py` | groupe `kedro trade` | `kedro macro` |
| Cadences | `argo.yml` → `workflow.entry_points.<nom>: {tag, schedule: "<cron>"}` ; tag et cron libres, aucune fréquence connue d'`armature` (cron validé à cinq champs) | `daily` (`0 1 * * *`), `weekly` (`0 2 * * 6`, jour vérifié par `config-check` contre `runtime.WEEKLY_DAY`) — rendu **identique** à l'actuel | `monthly`, `quarterly` |
| Planification des téléchargements | protocole `QueryPlanner(client, params, runtime) → PlannedQueries` (liste ordonnée de requêtes `statflows`, clé de fragment du registre, codelists ; aucune I/O hors du client injecté) ; `run_download(planner, client_factory, table, …, publish_codelists=, audit=)` | Comtrade année-majeur, Comext produit-majeur ; référentiels et audit de couverture en rappels | séries Eurostat / OCDE |
| Publication de service | `publish_serving(tables, context, catalog, mode=, years=, quality_queries=)` ; gabarits SQL `string.Template` (`$nom`) ; `ServingContext` : sources (tables qualifiées, ou table vide typée pour une source facultative absente), **fragments** SQL et prélude (macros de session) fournis par le projet, éventuellement par une fabrique évaluée dans la transaction | pivot de synthèse, incertitude du rang, prédicat partenaires, libellés, macros de nomenclature | table des prévisions par millésime |
| Rapport de run | `SectionsRegistry` : `step → (key_figures, sections)` | figures BACI, partenaires, réseau, synthèse… | erreurs de prévision par horizon |
| Périmètre du forçage ponctuel | déclarations `ScopeFilter(name, dimensions, by_prefix)` passées à `ForceSpec.from_runtime(…, scope_filters=…)` ou `ForceSpec.of` ; clé `FORCE_SCOPE.<NAME>` des paramètres d'exécution, variable `FORCE_<NAME>` ; ordre de déclaration = ordre du tag `forced` | reporters, produits (préfixe), périodes, millésimes (`FORCE_SCOPE_FILTERS`) | pays, séries, horizons |
| Pas d'une unité suivie | `node_unit_runs(tracker, unit_step=…)` : libellé d'unité → pas MLflow de ses métriques ; dans le catalogue, `unit_step: <module>.<fonction>` du dataset `mlflow.metrics.{node}` | `vintage_step` (année d'un millésime SH) | date d'origine d'une prévision |
| Verrou méthodologique | déclarations `{nom: (module[::objet], …)}` + fichier lock du projet | modules `tradestat` | modules `tsforecast` + projet |
| Contrôle catalogue / paramètres | `catalog_mismatches(catalog, expected)` ; `expected_datasets(params)` et contrôles `extra_checks(params, config)` fournis par le projet ; un dataset du projet expose `designation()` | attentes actuelles, accord du cron hebdomadaire avec `runtime.WEEKLY_DAY` | propre |
| Invalidation des empreintes | `Invalidation(steps=(InvalidableStep(name, dimensions, names), …), scope_filters, qualifiers)` ; registres lus dans le catalogue (`state.<étape>`, `state.cursors`) | étapes partenaires, réseau, BACI, synthèse, cohérence ; sens de flux | étapes de modèle |
| Site de documentation | pages du projet + section générée par le plugin `armature` (RS-15) | méthodologie, tableaux de bord, exploitation | méthodologie de prévision |
| Frontend | **aucun** point d'extension : chart applicatif du projet ou frontend de la plateforme (RD-15) | chart `trade-analysis-dashboard` | aucun, ou frontend unifié |

### RS-04 — Settings d'un projet `armature` (forme cible)

```python
# trade_analysis/settings.py
from armature.kedro.settings import project_settings

from trade_analysis.freshness_scope import FORCE_SCOPE_FILTERS

_PROJECT = project_settings(
    "trade",                           # résolveurs `trade.env`, `trade.test_root`, groupe CLI
    test_root_env="TRADE_TEST_ROOT",
    scope_filters=FORCE_SCOPE_FILTERS,  # tag `forced` des runs MLflow
    extra_config_patterns={"experiments": ["experiments*", "experiments*/**"]},  # retiré si inutile
    conf_source="config",
)
CONF_SOURCE = _PROJECT.conf_source
CONFIG_LOADER_CLASS = _PROJECT.config_loader_class
CONFIG_LOADER_ARGS = _PROJECT.config_loader_args
HOOKS = _PROJECT.hooks
DISABLE_HOOKS_FOR_PLUGINS = _PROJECT.disable_hooks_for_plugins
```

L'ordre des hooks (`RunHooks` puis `GuardedMlflowHook`), la fusion `soft` des paramètres et
la désactivation du hook natif de kedro-mlflow restent garantis par `armature`. Ce sont des
invariants documentés dans ARCH PS-03 et testés dans `armature`.

*Réalisé en R-04*, sous la forme ci-dessus (`kedro_pipeline/settings.py`). Deux écarts à la
forme prévue : pas de `label_prefix`, car aucun code Python ne porte de préfixe (le label
`trade-analysis/kedro-env` n'existe que dans les gabarits Helm, qui le recevront de la
bibliothèque en R-06, et les tags MLflow n'ont aucun préfixe) ; pas de `report_sections`,
car le seul lecteur générique du registre est le nœud de maintenance, dont la fabrique le
reçoit. Les invariants sont testés par `tests/armature/test_project_settings.py`, et un
projet jouet complet (réglages, commandes, catalogue DuckLake fichier, MLflow `file:`) par
`tests/armature/test_toy_project.py`.

**Modifications à reporter dans ARCH s'il est rétabli** (décision du 2026-12-04 : ARCH n'est
pas rétabli pendant le découpage) :
- **PS-03** : `settings.py` construit par `armature.kedro.settings.project_settings("trade",
  test_root_env="TRADE_TEST_ROOT", scope_filters=FORCE_SCOPE_FILTERS,
  extra_config_patterns={"experiments": …}, conf_source="config")`. L'ordre des hooks
  (`RunHooks` puis `GuardedMlflowHook`), la fusion `soft`, les résolveurs `trade.env` /
  `trade.test_root` et la désactivation du hook natif de kedro-mlflow sont garantis et testés
  par `armature` ; `TradeRunHooks` disparaît.
- **PS-20** : points d'entrée `workflow.entry_points.<nom>: {tag, schedule: "<cron>"}` (plus de
  `weekly: true`) ; nouvelle clé `workflow.chart` (dossier de sortie par défaut
  `helm/<chart>/files` et chart cité dans l'en-tête) ; le cron `weekly` (`0 2 * * 6`) répète
  `runtime.WEEKLY_DAY` (jour cron = `WEEKLY_DAY + 1` modulo 7) et `kedro trade config-check`
  refuse tout écart ; en-tête des fichiers rendus : `kedro trade render-argo`,
  `config/base/argo.yml`, chart `trade-pipeline`.
- **PS-21** : groupe `kedro trade` construit par `armature.kedro.cli.make_cli("trade",
  expected_datasets=…, extra_checks=(weekly_schedule_mismatches,), lock=LOCK,
  invalidation=INVALIDATION)`. Nouvelles commandes `kedro trade invalidate-freshness`
  (`--step`, `--metrics`, `--reporters`, `--products`, `--periods`, `--vintages`, `--dry-run`,
  `--reset-cursor`, `--env`) et `kedro trade methodology {check, lock} [--bump|--accept]`.
  `python -m kedro_pipeline` trouve toujours la commande `run` dans `kedro_pipeline.cli`.
- **§5** (exploitation) : `kedro trade invalidate-freshness …` remplace
  `invalidate-freshness-script …` (le script n'est plus qu'un appel de la commande) et
  `kedro trade methodology lock …` remplace `python -m kedro_pipeline.methodology lock …`.

### RS-05 — Charts

- **`armature-pipeline`** (bibliothèque, seul chart du socle) : templates actuels de
  `helm/trade-pipeline`, paramétrés par un dictionnaire `(root, values, dag)`. `dag` est lu
  par le chart du projet (`.Files.Get (printf "files/dag-%s.yaml" .Values.kedroEnv) |
  fromYaml`). Le schéma de valeurs (`values.schema.json`) est livré dans la bibliothèque et
  recopié par `armature chart sync`. Rendu sans cluster (RD-09) : découverte par `lookup`
  derrière `discovery.enabled` (faux par défaut), version d'Argo explicite
  (`argo.version`), pré-vol en double hook (`helm.sh/hook: test` +
  `argocd.argoproj.io/hook: PreSync`).
- **Chart backend du projet** (`helm/trade-analysis-pipeline`) : dépendance OCI épinglée
  vers `armature-pipeline`, templates d'une ligne, `files/dag-<env>.yaml`, `files/armature/`.
  Préréglages `values-{onyxia,generic,demo}.yaml`, issus de la partie `pipeline.*` des
  préréglages actuels, **sans** le préfixe. `nameOverride` et `workflow.name` sont fixés pour
  conserver les noms.
- **Chart frontend du projet** (`helm/trade-analysis-dashboard`, ex-`trade-dashboard`) :
  chart applicatif autonome, avec en dépendance facultative le Superset d'Onyxia (même plage
  de versions). `SECRET_KEY` et identifiants d'administration par `existingSecret`. Job
  d'import en hook `post-install,post-upgrade` (traduit en `PostSync` par ArgoCD). Lecture
  du catalogue par le rôle `<projet>_reader`.
- **Services amont** (Argo Workflows, MLflow), qui étaient des dépendances facultatives du
  parapluie pour les clusters hors Onyxia : ils relèvent désormais de `platform/services/`.
- **Contrôle** : `helm template` de chaque chart, comparé à la référence de R-01
  **ressource par ressource**, par (kind, nom) :
  - backend : chaque ressource du backend est **identique** aux changements admis près ;
  - frontend : seuls le **contenu** de l'export du tableau de bord et la configuration de
    lecture du catalogue sont comparés, puisque les noms changent.

*Réalisé en R-06*, avec ces précisions :
- **Bibliothèque.** Appel `(dict "root" $ "values" .Values "dag" <texte>)` : le chart du
  projet passe le **texte** de `files/dag-<kedroEnv>.yaml` (`.Files.Get`), la bibliothèque le
  lit et échoue explicitement s'il est absent ou si `formatVersion` ≠ 1. Les défauts neutres
  (fuseau UTC, aucun secret, aucune variable, pré-vol sans préfixe S3) sont fusionnés aux
  valeurs par un template récursif, où une valeur explicite l'emporte même vide ou fausse.
  Sont **requis**, avec un message explicite : `workflow.name`, `workflow.command`,
  `image.repository`, `serviceAccount.name`, `kedroEnv`, `labelPrefix` (préfixe des labels et
  annotations du projet : `trade-analysis/kedro-env`, `trade-analysis/entry-point`), et
  `argo.version` faute de découverte. Le pré-vol lit `files/armature/preflight.py` du chart du
  projet et invite, s'il manque, à lancer `armature chart sync`. Le ConfigMap du pré-vol porte
  aussi `argocd.argoproj.io/sync-wave: "-1"` (ordre que donnait `hook-weight` sous Helm) ; les
  deux ressources portent `argocd.argoproj.io/hook-delete-policy:
  BeforeHookCreation,HookSucceeded`.
- **Schéma de valeurs.** Source unique `armature/chart_files/values.schema.json`, recopiée à
  la racine du chart du projet par `armature chart sync` (avec `files/armature/preflight.py`).
  La copie livrée avec la bibliothèque est rangée dans `schema/` et non à la racine : Helm
  valide le schéma d'une dépendance contre les valeurs propres à cette dépendance, vides, et
  échouerait sur les champs requis.
- **Dépendance** `file://../armature-pipeline` (avec `Chart.lock`) tant que la bibliothèque
  est dans ce dépôt ; la version OCI épinglée la remplace à l'extraction (R-07).
- **Chart backend.** `nameOverride: pipeline` conserve `app.kubernetes.io/name` (alias du
  sous-chart du parapluie) ; seul `helm.sh/chart` change (`pipeline-0.1.0` →
  `trade-analysis-pipeline-0.1.0`).
- **Chart frontend.** `credentials.create` (secret tiré au hasard par `lookup` et
  `randAlphaNum`) est supprimé : `global.dashboard.credentialsSecret` est l'existingSecret de
  `SUPERSET_SECRET_KEY`, `ADMIN_USERNAME`, `ADMIN_PASSWORD` et `DB_PASS`. Il reste sous
  `global`, que lisent les gabarits `tpl` du sous-chart Superset. `global.dashboard.readerSecret`
  désigne le secret de lecture du catalogue : identifiants du pipeline par défaut, en
  attendant le rôle `trade_reader` déclaré par `platform`. Le frontend garde son choix de
  plateforme (`platform`, `global.platform`) : il n'a pas de découverte par `lookup`.
- **Releases sans ArgoCD** (`helm/README.md`) : backend en release `trade` (labels
  `app.kubernetes.io/instance` inchangés), frontend en release `trade-dashboard` (ses noms
  dérivent de la release).
- **Contrôle.** `tests/golden/split/compute.py` rend les deux charts (release et namespace
  `trade`), la bibliothèque placée en dossier sous `charts/` ; `tests/armature/test_library_chart.py`
  rend un chart jouet sans nom de domaine.

**Modifications à reporter dans ARCH s'il est rétabli** :
- **PD-28** : deux charts applicatifs (`trade-analysis-pipeline` sur la bibliothèque
  `armature-pipeline`, `trade-analysis-dashboard` autonome) au lieu de trois ; plus de
  parapluie ni de commande unique, ni de dépendances amont Argo Workflows / MLflow (dépôt
  `platform`) ; `global.platform` du backend remplacé par `discovery.enabled` (faux par
  défaut) ; données du DAG dans `helm/trade-analysis-pipeline/files/dag-<env>.yaml` ; pré-vol
  en double hook (`helm test` et `PreSync`) ; secret de Superset jamais généré par le chart.
- **PS-20** : `workflow.chart: trade-analysis-pipeline` dans `config/base/argo.yml` ; l'en-tête
  des fichiers rendus cite ce chart.
- **PS-21.3** : `render-argo` écrit `helm/trade-analysis-pipeline/files/dag-{cloud,demo}.yaml` ;
  installation hors ArgoCD par deux `helm upgrade --install` (`trade` et `trade-dashboard`)
  sans préfixe de valeurs ; `armature chart sync [--check] helm/trade-analysis-pipeline`.
- **PS-22** : code copié par `ARG PROJECT_PATHS` (défaut `tradestat armature scripts
  kedro_pipeline config`) monté depuis le contexte, extras par `ARG UV_EXTRAS` ; même contenu
  de `/app` par défaut.
- **PS-23** : `ci.yml`, `image.yml`, `helm.yml` et `docs.yml` appellent
  `reusable-{tests,image,helm,docs}.yml` (mêmes déclencheurs) ; `ci.yml` ajoute
  `armature chart sync --check` ; `docs.yml` construit par `armature docs build` (plugin
  mkdocs `armature`, plus de `tools/build_docs.sh`) et ne publie que depuis `main` ;
  `helm.yml` rend six préréglages (trois par chart) et publie les deux charts applicatifs.

### RS-06 — Workflows réutilisables

| Workflow | Entrées principales | Étapes |
|---|---|---|
| `reusable-tests.yml` | `python-version`, `uv-extras`, `pytest-args`, `kedro-namespace` (facultatif), `lint-imports` (bool) | `uv sync --frozen`, `pytest`, `lint-imports`, `kedro <ns> render-argo --check`, `kedro <ns> config-check`, `armature chart sync --check` |
| `reusable-image.yml` | `image-name`, `dockerfile`, `build-args` | build multi-plateforme, tags `sha-<court>` et branche, push GHCR, `GIT_SHA` |
| `reusable-helm.yml` | `chart-paths` (liste : backend, frontend éventuel), `presets`, `oci-repository`, `publish` (bool) | `helm dependency build`, lint, rendu des préréglages **sans cluster**, kubeconform, push OCI sur tag |
| `reusable-docs.yml` | `kedro-namespace`, `docs-extra` | `armature docs build` (mkdocs + plugin `armature` : kedro-viz, configuration, catalogue, cadences, valeurs du chart), déploiement Pages |

*Réalisé en R-06* (en place, appelés par `./.github/workflows/…`), entrées effectives :

| Workflow | Entrées |
|---|---|
| `reusable-tests.yml` | `python-version`, `uv-args` (défaut `--group dev`), `lint-imports` (bool), `pytest-args`, `kedro-namespace` (vide = sans `render-argo --check`), `config-check` (bool, faux par défaut : la CI actuelle ne le lance pas), `chart-sync` (charts contrôlés par `armature chart sync --check`) |
| `reusable-image.yml` | `image-name`, `dockerfile`, `context`, `platforms`, `tags` (règles de `docker/metadata-action`, défaut : `sha-<court>`, branche, `latest` sur la branche par défaut, semver), `build-args` (`GIT_SHA` toujours ajouté), `push` (bool) |
| `reusable-helm.yml` | `charts` (charts applicatifs : dépendances, lint, empaquetage), `lint-charts` (bibliothèques : lint seul), `presets` (JSON `[{name, chart, values, set}]`, chacun contrôlé par lint et rendu dans `rendered/<name>.yaml`), `release`, `namespace`, `publish` (bool), `oci-repository`, `helm-version`, `kubeconform-version` |
| `reusable-docs.yml` | `uv-args` (défaut `--extra docs`), `config-file`, `deploy` (bool) |

`kedro-namespace` n'est pas une entrée de `reusable-docs.yml` : il est une option du plugin
dans `mkdocs.yml`. La bibliothèque n'est pas publiée par le projet (elle le sera par
`armature`).

### RS-07 — Template copier

Questions (`copier.yml`) : `project_name`, `package_name`, `kedro_namespace`,
`github_owner`, `image_name`, `python_version`, `use_statflows_downloads` (bool),
`entry_points` (liste nom + cron), `armature_version`, `resource_prefix` (préfixe des
ressources partagées, RD-18). Pas de question sur le frontend (RD-15).

Génère :
- `pyproject.toml` (armature épinglé, extras) ;
- `<package>/{settings, pipeline_registry, cli, __main__, methodology_sources}.py` et un
  pipeline d'exemple ;
- `config/{base,local,cloud,test}/` : catalog, credentials en `oc.env`, `mlflow.yml`,
  `argo.yml`, `parameters_{runtime,tracking,maintenance}.yml` ;
- `docker/Dockerfile` ;
- `.github/workflows/` : appelants des workflows réutilisables ;
- `helm/<project>-pipeline/` : templates minces, préréglages ;
- `deploy/platform/` : fragment à reporter dans `platform` (Application backend, valeurs
  d'environnement, déclaration de la base et des rôles, liste des secrets attendus selon
  RS-14) ;
- `mkdocs.yml` + `docs/` : pages modifiables, plugin `armature` (RS-15) ;
- `CLAUDE.md` : conventions de code du dépôt actuel, règles du socle ;
- `tests/` : projet Kedro, rendu Argo, config-check, exemple de bout en bout ;
- `.copier-answers.yml`.

Une page de documentation du socle montre comment ajouter un chart frontend à un projet
généré (exemple : le Superset de `trade-analysis`), sans que le template le fasse.

**Exemple** (`examples/forecast-toy/`, généré par le template et testé en CI) : pipeline
**hors ligne** « séries simulées → ajustement d'un modèle naïf par série (unité de
fraîcheur = série) → prévision → publication dans un catalogue de service ». Il exerce
fraîcheur, verrou, rapport de run, rendu Argo, chart et maintenance sans réseau. Une page de
documentation montre comment brancher `statflows` (téléchargement) et `tsforecast` (modèles).

### RS-08 — Références de non-régression (R-01)

Sous `tests/golden/split/` (suivent le projet en R-10), par environnement `cloud`, `demo`,
`test` :

| Référence | Contenu | Calcul |
|---|---|---|
| `contract-<env>.json` | contrat externe de 2.3 : catalogues, chemins S3 des registres, expériences, ressources Argo, secrets (noms et clés), schémas Superset | fonctions pures sur la configuration, sans I/O |
| `fingerprints-<env>.json` | empreinte de chaque métrique, méthode, étape (et par sens de flux), avec les `revision` du verrou | fonctions d'empreinte des étapes, sur un jeu d'unités représentatif documenté |
| `dag-<env>.yaml` | données de DAG rendues | `render-argo` |
| `serving-<env>.sql` | SQL rendu de chaque table de service | rendu pur de l'étape de service |
| `datasets-<env>.json` | `expected_datasets` | `config_check` |
| `k8s-<préréglage>-<env>.yaml` | ressources de `helm template` du parapluie actuel, **indexées par (kind, nom)** et classées `backend` / `frontend` selon le sous-chart d'origine ; pour le frontend, contenu de l'export et de la configuration de lecture seulement | `helm`, normalisation par `compute.py` |
| `api-tradestat.json`, `api-kedro_pipeline.json` | API publique | `tools/api_snapshot.py` étendu |

`tests/test_split_golden.py` (marqueur `split`) recalcule et compare ces références.
`allowed_changes.yml` liste, avec justification, les seules différences admises (2.3). Une
différence non listée fait échouer le test.

### RS-09 — Développement croisé et montées de version

1. Correctif du socle découvert depuis le projet : branche dans `../armature`, test, PR, tag
   de correctif. Le projet monte la version dans `[tool.uv.sources]`. En attendant le tag :
   `uv pip install -e ../armature` en local, jamais commité.
2. Nouvelle version de `tradestat` : montée du tag dans le projet. Le test du verrou échoue
   si des sources déclarées ont changé, puis décision `--bump` (recalcul planifié) ou
   `--accept` (refactorisation).
3. Nouvelle version du template : `copier update` dans le projet. Conflits résolus comme
   une fusion.

### RS-10 — Bascule (R-12) : résumé

1. **Pré-vol en lecture seule** : release Helm (révision, valeurs, manifeste sauvegardé),
   image, état des `CronWorkflow`, ArgoCD opérationnel, application racine de `platform`
   synchronisée, secrets d'amorçage présents (clés seulement).
2. **Comparaison statique** : rendu des deux charts avec les valeurs de `platform`, comparé
   au manifeste de production ressource par ressource. Contrôle par le diff ArgoCD de
   l'Application backend, créée en synchronisation **manuelle** : seules les différences
   admises apparaissent.
3. **Recette** : Application temporaire `trade-analysis-recette`, définie dans
   `platform/projects/trade-analysis/recette/` (hors application racine). Elle tourne en
   `demo`, avec planifications suspendues, `workflow.name` distinct, sans frontend et sans
   secret géré. On soumet `daily` + `weekly` et on vérifie qu'aucune unité n'est planifiée.
   Le retour arrière est testé sur la recette : `targetRevision` remis sur l'ancien chart,
   puis rétabli. La recette est ensuite supprimée en cascade, après avoir vérifié qu'elle ne
   possède aucune ressource partagée.
4. **Bascule**, dans une fenêtre sans exécution :
   - suspension des `CronWorkflow` ;
   - sauvegarde puis suppression des enregistrements de la release Helm ;
   - synchronisation de l'Application backend (adoption, nouvelle image) ;
   - suppression des ressources de l'ancien Superset, puis synchronisation de
     l'Application frontend (nouveau Superset, Job d'import) ;
   - reprise des `CronWorkflow` ;
   - passage en `automated` + `selfHeal` par un commit dans `platform`.
5. **Vérifications** : premières exécutions `cloud`, MLflow, tableau de bord.
6. **Runbooks** : déploiement = commit dans `platform` ; retour arrière = `git revert` dans
   `platform`. Retour arrière **d'urgence vers Helm** : suppression des Applications **sans
   cascade**, restauration des enregistrements de release sauvegardés, puis `helm rollback`.

### RS-11 — Ce que chaque dépôt documente

| Dépôt | `README.md` | `CLAUDE.md` | `docs/` |
|---|---|---|---|
| `tradestat` | méthodologie, installation, API | méthodologie seule, frontière avec `statflows` et `armature`, aucune valeur en dur, API sklearn | (facultatif) API |
| `armature` | promesse, installation, création de projet (copier), compatibilité des versions | conventions, règle « aucun nom de domaine », points d'extension de RS-03 | concepts, guides, référence |
| `trade-analysis` | exécution locale, production, configuration, maintenance | règles d'ARCH (verrou, `render-argo`, `parameters_serving.yml`, `parameters_tracking.yml`) ; déploiement par `platform` | site actuel (pipeline, tableaux de bord, supervision, exploitation), construit avec le plugin `armature` |
| `platform` | services, projets déclarés, versions déployées, amorçage | aucun secret dans git, aucune modification du cluster hors ArgoCD (sauf amorçage et secrets documentés), confirmations avant toute action | runbooks : amorçage, ajout d'un projet, montée de version, retour arrière, sauvegarde et restauration PostgreSQL |

### RS-12 — Validation de la généricité : projet PIB et finances publiques

| Besoin du projet de prévision | Brique `armature` | Écart éventuel |
|---|---|---|
| Télécharger comptes nationaux et finances publiques (Eurostat, OCDE) incrémentalement | `run_download` + `QueryPlanner` + registres `statflows` | une source absente de `statflows` (p. ex. INSEE) s'ajoute **dans `statflows`** |
| Ne recalculer que les séries ou millésimes de données modifiés | fraîcheur (unité = série × millésime de publication), curseurs | aucun |
| Exécuter des modèles de séries temporelles | fonctions d'étape + `parallel_map`, modèles `tsforecast` | aucun |
| Recalcul automatique quand un modèle change | verrou sur les modules `tsforecast` / projet | aucun |
| Suivre l'exactitude des prévisions | rapport de run, contrôles déclaratifs, `SectionsRegistry` | métriques propres au projet |
| Conserver les modèles entraînés | kedro-mlflow natif (`MlflowModelTrackingDataset`) | non fourni par `armature` (inutile) |
| Publier les prévisions dans une base | `ServingCatalog` (DuckLake, lu par Superset ou DuckDB) | publication **PostgreSQL** native non fournie (RQ-12) |
| Cadences mensuelle ou trimestrielle | `entry_points` à tag et cron libres (R-04) | aucun |
| Maintenance, déploiement | bibliothèque Helm backend, maintenance, CI réutilisable, template, déclaration dans `platform` (services partagés réutilisés) | aucun |
| Tableau de bord de trajectoires | hors `armature` (RD-15) : chart frontend du projet, ou frontend unifié de `platform` | à construire par le projet |

**Autres familles de pipelines.** `armature` vise aussi des pipelines sans téléchargement
statistique. La même grille s'applique, sans rien ajouter au socle à ce stade :

| Famille | Unité de fraîcheur | Briques mobilisées | Écart éventuel |
|---|---|---|---|
| Apprentissage automatique (entraînement, scoring par lots) | jeu d'entraînement × version des données ; lot à scorer | fraîcheur, verrou (modules du modèle), rapport de run (métriques de validation en contrôles), kedro-mlflow natif pour les modèles, machines dédiées dans `argo.yml` | ressources GPU déclarées par `machine_types` (déjà prévu : `num_gpu`) ; registre de modèles laissé à kedro-mlflow |
| Règles métier (contrôles, calculs réglementaires) | entité × période | fraîcheur, verrou (modules des règles : toute modification de règle recalcule), publication de service, tableau de bord | aucun |

Un téléchargement `statflows` n'est qu'un point d'extension parmi d'autres (RQ-14).

### RS-13 — Dépôt `platform`

**Amorçage** (`bootstrap/`, seule étape appliquée à la main) :
- l'instance ArgoCD du namespace (RQ-21) : service ArgoCD du catalogue Onyxia, dont le
  chart et les valeurs retenues (version épinglée, installation namespacée, CRD **non**
  réinstallées car déjà présentes sur le cluster, suivi des ressources par annotation)
  sont versionnés dans `bootstrap/` pour pouvoir le relancer à l'identique ;
- le `SecretStore` External Secrets vers le Vault du SSP Cloud (RD-19) ;
- un `AppProject` qui limite les sources (`ghcr.io/qbolliet/charts`, dépôts `qbolliet/*`) et
  la destination (namespace du projet) ;
- l'application racine `apps/`.

La procédure d'amorçage est décrite dans le README, avec la liste des secrets à créer
(RD-19).

**Applications** (une par fichier dans `apps/`) :

| Application | Source | Synchronisation | Depuis |
|---|---|---|---|
| `trade-analysis-pipeline` | chart OCI `trade-analysis-pipeline` @ version, valeurs `projects/trade-analysis/values-pipeline-<env>.yaml` (tag d'image, noms des secrets, `kedroEnv`), `releaseName` = nom de l'ancienne release | manuelle pendant R-12, puis `automated` + `selfHeal` + `prune` | R-12 |
| `trade-analysis-dashboard` | chart OCI `trade-analysis-dashboard` @ version, valeurs `projects/trade-analysis/values-dashboard-<env>.yaml` | idem | R-12 |
| `postgresql` | manifeste `Cluster` CloudNativePG, rôles, bases, `ScheduledBackup` | `automated` + `selfHeal`, **sans** `prune` ni cascade | P-02 |
| `mlflow` | chart MLflow épinglé, base `mlflow`, artefacts S3 | `automated` + `selfHeal` | P-02 |
| `argo-workflows` | chart du contrôleur namespacé épinglé | `automated` + `selfHeal` | P-02, si possible |

`projects/trade-analysis/recette/` contient l'Application temporaire de R-12, **hors**
application racine.

**CI** : rendu hors ligne de chaque Application (`helm template` du chart OCI avec ses
valeurs), `kubeconform` avec les schémas des CRD Argo, ArgoCD et CloudNativePG, et une
vérification qu'aucun fichier ne contient de valeur de secret. Aucun accès au cluster depuis
la CI.

**Montée de version d'un projet** : PR dans `platform` qui change la version du chart et le
tag d'image. Elle est ouverte à la main, ou par un workflow du projet sur tag (jeton à
portée limitée, facultatif).

### RS-14 — Contrat plateforme (ce qu'un backend `armature` attend)

Documenté dans `armature` (page « Contrat plateforme »), vérifié par `config-check` et par le
pré-vol :

| Besoin | Forme | Fourni par |
|---|---|---|
| Catalogues DuckLake | une base PostgreSQL par catalogue, préfixée ; Secret `<prefix>-postgres-credentials` (clés `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, `PGADMINUSER`) | `platform/services/postgresql` (rôle d'écriture) ; service Onyxia jusqu'à P-02 |
| Stockage | Secret `<prefix>-s3-credentials` (endpoint, clés, région), préfixe S3 propre au projet | amorçage (RD-19) |
| Suivi | Secret `<prefix>-mlflow-credentials` (`MLFLOW_TRACKING_URI` interne, identifiants) ; expériences préfixées | `platform/services/mlflow` |
| Exécution | contrôleur Argo Workflows ≥ version déclarée dans les valeurs, compte de service du projet | `platform/services/argo-workflows` ; service Onyxia jusque-là |
| Téléchargements (facultatif) | Secret `<prefix>-api-credentials` (clés d'API des fournisseurs `statflows`) | amorçage (RD-19) |
| Lecture par un frontend | rôle `<prefix>_reader` en lecture seule sur les catalogues publiés | `platform/services/postgresql` |

Les noms actuels (`trade-postgres-credentials`, `trade-s3-credentials`,
`trade-mlflow-credentials`, `trade-api-credentials`) respectent déjà ce contrat avec
`prefix = trade`. `trade-superset-credentials` relève du frontend, hors contrat.

### RS-15 — Sites de documentation

| Site | Construit par | Contenu | Publié |
|---|---|---|---|
| `armature` | `mkdocs build --strict` du dépôt | concepts, guides (créer, mettre à jour et déployer un projet, ajouter un frontend), contrat plateforme, référence (mkdocstrings) ; `/example/` : site rendu de `examples/forecast-toy` | Pages d'`armature` |
| projet | `armature docs build` | pages du projet (modifiables) + section **générée** par le plugin `armature` : kedro-viz statique, référence de configuration par environnement, catalogue de données, cadences et DAG, valeurs du chart backend, liens MLflow et frontend | Pages du projet |

Règle : une page générée n'est jamais écrite dans `docs/` du projet. Le plugin l'injecte à la
construction, à un emplacement de navigation choisi par le projet (`armature:` dans `nav`).

*Réalisé en partie en R-06* : `armature docs build` (remplace `tools/build_docs.sh`) et
plugin mkdocs `armature` (options `namespace`, `package`, `configuration_page`,
`source_dir`, `max_value_length`, `kedro_viz`, `kedro_viz_dir`). Il injecte la page de
référence des paramètres (`File.generated`, qui remplace un éventuel `docs/configuration.md`
écrit par `kedro trade docs-config`) et copie le rendu de `kedro viz build` dans
`site/<kedro_viz_dir>/`. Les pages générées sont citées par leur chemin dans `nav` ; le
marqueur `armature:` et les autres pages générées (catalogue, cadences et DAG, valeurs du
chart, liens MLflow et frontend) sont reportés au template (R-08).

---

## 5. Risques

| ID | Risque | Parade |
|---|---|---|
| RR-01 | Dérive d'une empreinte → recalcul massif en production | références `fingerprints-*` (R-01) vertes à chaque prompt ; recette demo à zéro unité planifiée avant la bascule (RD-08) |
| RR-02 | Renommage de ressources du backend à l'adoption par ArgoCD (doublons de `CronWorkflow`, secret recréé) | comparaison ressource par ressource avec `helm get manifest` ; diff ArgoCD en synchronisation manuelle ; `nameOverride`, `releaseName` ; aucun changement non listé dans `allowed_changes.yml` |
| RR-03 | Objets picklés dont les classes changent de module (`baci.scope`, `scope.pkl`) | régénérés à chaque préparation BACI (ARCH PD-25) ; vérifié en recette ; sinon `Unpickler.find_class` de redirection |
| RR-04 | Correctif de production pendant le découpage | gel fonctionnel, branche `hotfix/*`, report selon le manifeste (RD-14) |
| RR-05 | Désynchronisation des versions entre dépôts | tags épinglés, release-please, CI du template, montée de version documentée (RS-09) |
| RR-06 | Sur-généralisation de `armature` | RD-06 : on déplace et on paramètre, on n'invente pas ; tout point d'extension justifié par RS-12 |
| RR-07 | Perte d'historique git | `filter-repo` sur anciens et nouveaux chemins (RD-07) ; tag `pre-split` |
| RR-08 | `.Files` d'un chart bibliothèque mal compris ; scripts du socle désynchronisés dans le chart du projet | `armature chart sync --check` en CI ; test `helm template` du projet d'exemple dans `armature` |
| RR-09 | Fichiers sensibles copiés vers un nouveau dépôt public | `filter-repo` limité aux chemins du manifeste ; fichiers non suivis exclus ; revue avant le premier push |
| RR-10 | Liens morts (site de documentation, image, URL de MLflow dans les descriptions Superset) | recherche des URL `qbolliet/trade-analysis` et `qbolliet.github.io/trade-analysis` en R-10 / R-11. Le renommage en `tradestat` (M-00) fait rediriger l'ancienne URL du dépôt, mais la création du nouveau dépôt `trade-analysis` (M-02) rompt cette redirection : les liens qui visent la méthodologie passent à `qbolliet/tradestat`, ceux de l'image et du site du pipeline restent valides pour le projet une fois ses Pages publiées (M-06) |
| RR-11 | Contexte insuffisant dans les gros prompts (R-03, R-04, R-10) | prompts découpés par couche, commits intermédiaires suggérés, effort `xhigh` |
| RR-12 | Session Claude Code sans droit sur un dossier frère | lancer avec `claude --add-dir <dossier>` (indiqué pour chaque prompt) |
| RR-13 | ArgoCD indisponible sur le SSP Cloud (CRD cluster-scoped non installables) | **écarté par M-00b** (CRD présentes, droits de création, service au catalogue Onyxia) ; repli de RD-20 conservé comme retour arrière |
| RR-14 | `lookup` vide sous ArgoCD : secrets ou version d'Argo non résolus | découverte facultative et désactivée par défaut ; valeurs explicites dans `platform` ; rendu sans cluster testé en CI (RS-05, RS-13) |
| RR-15 | Conflit de suivi : le label `app.kubernetes.io/instance` posé par Helm interprété par ArgoCD | suivi par annotation (défaut d'ArgoCD ≥ 3, à forcer sinon) ; `releaseName` identique à l'ancienne release |
| RR-16 | Suppression en cascade d'une Application (finaliseur `resources-finalizer.argocd.argoproj.io`) qui emporte des ressources partagées | aucun finaliseur sur les Applications de production et de services ; recette sans ressource partagée, vérifiée avant suppression ; `prune` activé seulement après la bascule |
| RR-17 | Double gestion Helm / ArgoCD pendant la bascule, ou retour arrière impossible | enregistrements de release sauvegardés avant suppression ; runbook de retour vers Helm testé sur la recette (RS-10) ; plus aucun `helm upgrade` après la bascule |
| RR-18 | Perte ou divergence de données lors de la migration des services avec état (P-02) | fenêtre sans exécution ; sauvegarde vérifiée ; dump / restauration ; comparaison des snapshots DuckLake et des runs MLflow avant / après ; registres S3 non touchés ; exécution sans unité planifiée après migration ; ancien service conservé jusqu'à M-10 |
| RR-19 | Collision de noms entre projets sur les services partagés | préfixe obligatoire (RD-18, RS-14) contrôlé par `config-check` et par la CI de `platform` |
| RR-20 | Secret aléatoire régénéré à chaque synchronisation (Superset) | `existingSecret` (RD-19) ; aucun `randAlphaNum` dans les charts du projet |

---

## 6. Questions ouvertes et hypothèses retenues

| ID | Question | Hypothèse retenue par défaut |
|---|---|---|
| RQ-01 | Noms des dépôts et paquets | **Décidé le 2026-12-02** : `armature` (paquet, console, chart `armature-pipeline`) ; `tradestat` (dépôt renommé depuis `trade-analysis` en M-00 ; paquet `tradestat` inchangé) ; `trade-analysis` (nouveau dépôt du projet, qui reprend l'ancien nom du dépôt ; paquet `trade_analysis`). Disponibilité sur PyPI non vérifiée (RQ-03) |
| RQ-02 | Paquet + copier, ou dépôt template GitHub | paquet + copier (RD-02) |
| RQ-03 | Publication PyPI | non décidée ; tags git comme `statflows` en attendant. Une publication imposerait de vérifier la disponibilité des noms (`armature` peut être pris) et, au besoin, un nom de distribution distinct du nom d'import |
| RQ-04 | Branche de référence | `qb-vulnerabilities` fusionnée dans `main` avant R-01 (M-00) ; `refacto/split` issue de `main` |
| RQ-05 | Emplacement du verrou méthodologique | projet (RD-05) ; alternative : dans `tradestat`, avec `armature` en dépendance de développement |
| RQ-06 | Charts | **Décidé le 2026-12-03** : une seule bibliothèque, backend (`armature-pipeline`) ; chart frontend applicatif autonome dans le projet ; plus de parapluie (RD-09, RD-15) |
| RQ-07 | Espace de noms CLI | `kedro trade` conservé (runbooks inchangés) |
| RQ-08 | `registry_views`, `coverage`, `reference`, et le code générique des étapes du projet | restent au projet ; extraction vers `armature` ou `statflows` quand un second projet en a besoin. Candidats relevés en R-05 (aucun déplacé : un seul module appelant, ou motif de blocage) : `read_contexts` (`fetchall` trivial, synthèse et cohérence) ; `last_computation`, `skipped_by_cadence`, `skip_by_cadence` (synthèse et cohérence ; un délai minimal entre deux calculs est une notion de fréquence, exclue d'`armature`) ; `_sql_literal`, `_sql_list` (synthèse seule ; recouvrent `armature.steps.serving.escaped_literal` et le `_literal` de la maintenance DuckLake) ; `table_checksum` (BACI) et son double `frame_checksum` (référentiels) ; `peak_memory_mb` de BACI, doublon de `armature.tracking.publish.peak_memory_mb` (type de retour différent) ; `DuckLakeYearWriter` (écriture par année, BACI seul) ; `delete_s3_prefix`, `_connection` (un appelant) ; `chunks` (aucun appelant) ; `_at` (redondant avec `armature.ducklake.cursors.time_travel`) |
| RQ-09 | Dépôt du projet PIB / finances publiques (R-13) | dépôt `macro-forecast` |
| RQ-10 | `demo` pendant la recette | conservé jusqu'à K-18 (RD-10) |
| RQ-11 | Dépendance `tradestat` → `statflows` (`S3Connection`, `vintage_year`) | conservée |
| RQ-12 | Publication PostgreSQL native dans `armature` | non (aucun besoin avéré) ; à rouvrir avec R-13 |
| RQ-13 | Noms des charts du projet | `trade-analysis-pipeline` (backend) et `trade-analysis-dashboard` (frontend) ; le nom `trade-analysis` reste celui de l'image et du projet |
| RQ-14 | Dépendance d'`armature` à `statflows` (stockage JSON des registres, écritures DuckLake, téléchargements) | conservée en R-07 pour ne rien réécrire pendant le découpage. Le cœur n'importe `statflows` que par les modules qui en ont besoin, et l'étape de téléchargement est isolée (RS-03). Passer `statflows` en extra facultatif sera réexaminé quand un projet sans données statistiques adoptera `armature` |
| RQ-15 | ArgoCD disponible sur le SSP Cloud ? (CRD `applications.argoproj.io` présentes, ou installables ; droit de créer des `Application` dans le namespace) | **Constaté le 2026-12-03 (M-00b)** : oui. CRD `applications` et `appprojects` présentes, `kubectl auth can-i create applications.argoproj.io` positif dans le namespace, service ArgoCD au catalogue Onyxia. Repli de RD-20 non retenu |
| RQ-16 | Nom du dépôt de déploiement | `platform` (à confirmer avant M-02) |
| RQ-17 | Namespace | namespace utilisateur Onyxia actuel jusqu'à la fin du parcours ; un namespace de **projet** Onyxia (`projet-…`) quand un second projet ou une seconde personne partagera la plateforme (migration à part, hors de ce document) |
| RQ-18 | Gestion des secrets | **Constaté le 2026-12-03 (M-00b)** : CRD `externalsecrets.external-secrets.io` présentes et Vault du SSP Cloud accessible depuis le namespace. Retenu : External Secrets Operator + Vault ; secrets d'amorçage limités à ce que le `SecretStore` exige (RD-19) |
| RQ-19 | Métadonnées Superset à la bascule | **Décidé le 2026-12-03** : perte acceptée (le tableau de bord est réimporté par le Job) |
| RQ-20 | Moment du passage à ArgoCD | **Décidé le 2026-12-03** : dès la bascule R-12 ; services avec état en P-02 (RD-20) |
| RQ-21 | Instance ArgoCD | Après M-00b : aucune instance partagée de la plateforme n'a été signalée ; Onyxia propose un service ArgoCD au catalogue. Hypothèse retenue : une instance namespacée lancée depuis ce service, dont le chart et les valeurs sont versionnés dans `platform/bootstrap/` (RS-13) |
| RQ-22 | Logique hebdomadaire de la maintenance DuckLake dans `armature` (`maintenance.WEEKLY_DAY`, `maintenance.BACKUP.WEEKLY_DAY`, `is_weekly_day`, déplacés en R-03) : contraire à la règle du 2026-12-04, selon laquelle `armature` n'implémente aucune fréquence | conservée tant que le gel fonctionnel interdit de renommer des clés de paramètres. Piste : un calendrier libre des opérations lourdes (jours de la semaine, ou cron, lu par l'étape) à la place du jour hebdomadaire, décidé par l'utilisateur, avec un changement admis dédié |

---

## 7. Actions manuelles

Détail et ordre dans `REFACTORING_PROMPTS.md` (blocs « 🖐 M-xx »). En résumé :

| ID | Quand | Où | Action |
|---|---|---|---|
| M-00 | avant R-01 | local, GitHub | valider RQ-01 / RQ-04 ; PR `qb-vulnerabilities` → `main` et fusion ; renommer le dépôt et le dossier en `tradestat` ; branche `refacto/split` ; outils `helm`, `git-filter-repo`, `copier` |
| M-00b | avant R-06 | Onyxia (lecture seule) | vérifier la plateforme : CRD et droits ArgoCD, opérateur CloudNativePG (version, CRD `Database`, rôles gérés, sauvegarde S3), External Secrets / Vault ; consigner dans RQ-15, RQ-18, RQ-21 — **fait le 2026-12-03** (ArgoCD disponible ; version de CloudNativePG à relever plus tard) |
| M-01 | après R-06 | GitHub, local | CI verte ; fusion de `refacto/split` ; tag `pre-split` ; arbre de travail `../tradestat-pre-split` |
| M-02 | avant R-07 | GitHub, local | créer `qbolliet/armature`, `qbolliet/trade-analysis` et `qbolliet/platform` (vides, publics) ; réglages Actions et Pages ; clones dans le dossier parent |
| M-03 | après R-07 | GitHub | CI verte, fusion, PR de release → `armature` v0.1.0 ; chart OCI `armature-pipeline` public |
| M-04 | après R-08 | GitHub | release `armature` v0.2.0 |
| M-05 | après R-09 | GitHub | fusion, release `tradestat` (tag `v0.2.0`) ; désactiver Pages de `tradestat` ou le réaffecter |
| M-06 | après R-11 | GitHub, Onyxia | image `trade-analysis` publique, avec accès du dépôt `trade-analysis` au paquet GHCR existant ; charts OCI du projet publics ; Pages ; clones dans le service VSCode Onyxia ; noter le tag `sha-…` |
| M-06b | après P-01 | GitHub, Onyxia | push de `platform` ; amorçage d'ArgoCD (si nécessaire) et de l'application racine ; secrets d'amorçage ; aucune Application de projet synchronisée |
| M-07 | après R-12 | Onyxia | surveiller une semaine de production (deux `weekly`) |
| M-08 | avant K-17b | — | données réelles complètes (PQ-20) ; présentation passée |
| M-10 | après P-02 | Onyxia | surveiller une semaine sur les services de `platform` ; puis arrêt des anciens services Onyxia (PostgreSQL, MLflow, Argo Workflows) après sauvegarde finale |
| M-09 | après K-18 | local, GitHub | commits ; suppression de l'arbre `../tradestat-pre-split` (le tag reste) ; descriptions et sujets des quatre dépôts |
