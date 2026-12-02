# Architecture du découpage en trois dépôts — `tradestat` · `armature` · `trade-analysis`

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
   (`comtrade`, `trade/datasets/...`).
5. **Deux cadences câblées en dur** : constantes `CADENCE_DAILY` / `CADENCE_WEEKLY`,
   `weekly: true` + `runtime.WEEKLY_DAY` dans `argo.yml`. Un projet de prévision aura des
   cadences mensuelles ou trimestrielles.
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

---

## 2. Cible

### 2.1 Trois dépôts, une règle de dépendance

```mermaid
flowchart LR
  SF[statflows<br/>acquisition, stockage]
  TS[tradestat<br/>méthodologie commerce]
  SO[armature<br/>socle Kedro · Argo · MLflow<br/>DuckLake · Superset · Helm<br/>+ template copier]
  TV[trade-analysis<br/>projet Kedro<br/>étapes, pipelines, config,<br/>chart, tableau de bord]
  GF[futur : projet PIB /<br/>finances publiques]
  TSF[ts-forecast<br/>tsforecast]
  TS --> SF
  SO --> SF
  TV --> SO
  TV --> TS
  TV --> SF
  GF -.-> SO
  GF -.-> TSF
  GF -.-> SF
```

| Dépôt (dossier frère) | Rôle | Paquet(s) | Publie | Dépend de |
|---|---|---|---|---|
| `tradestat` (existant) | méthodologie du commerce international, **sans orchestration** | `tradestat` | tags `vX.Y.Z` (release-please) | `statflows` (léger), pandas, scikit-learn… |
| `armature` (nouveau) | squelette de mise en production de tout pipeline Kedro (ML, statistique, règles métier) : intégration Kedro, fraîcheur, DuckLake, suivi MLflow, rendu Argo, maintenance, publication de service, outillage Superset, charts Helm **bibliothèques**, workflows GitHub réutilisables, **template copier** de projet | `armature` | tags `vX.Y.Z`, charts OCI `ghcr.io/qbolliet/charts/armature-*`, workflows `uses: qbolliet/armature/.github/workflows/…@vX.Y.Z` | `statflows`, kedro, argo-kedro, duckdb ; extras `mlflow`, `reports`, `docs`, `superset` |
| `trade-analysis` (nouveau) | projet de production : étapes et pipelines du commerce, configuration, chart du projet, tableau de bord, documentation, runbooks | `trade_analysis` | image `ghcr.io/qbolliet/trade-analysis`, chart OCI du projet, site de documentation | `armature`, `tradestat`, `statflows` (tags git) |

Les trois dépôts sont clonés dans le même dossier parent (`…/COD Code/`), à côté de
`statflows` et `ts-forecast`.

**Règle de dépendance** (vérifiée par `import-linter` dans la CI de chaque dépôt) :

- `tradestat` n'importe ni `kedro*`, ni `mlflow`, ni `argo_kedro`, ni `armature`, ni le projet ;
- `armature` n'importe ni `tradestat`, ni le projet, ni aucun paquet de domaine ;
- le projet importe `armature`, `tradestat`, `statflows`. Rien ne l'importe.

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
│   ├── superset/      {bundle, sync}.py
│   ├── methodology.py                # verrou : empreintes d'AST, lock --bump / --accept
│   ├── parallel.py
│   └── cli.py                        # console `armature` : chart sync, superset bundle, docs build
├── charts/
│   ├── armature-pipeline/             # chart BIBLIOTHÈQUE : WorkflowTemplate, CronWorkflow, pré-vol, SA
│   └── armature-dashboard/            # chart BIBLIOTHÈQUE : configuration Superset, Job d'import
├── template/                         # template copier d'un projet (RS-07)
├── examples/                         # projet généré de référence (prévision jouet), testé en CI
├── .github/workflows/
│   ├── reusable-{tests,image,helm,docs}.yml   # on: workflow_call
│   └── ci.yml, release-please.yml, charts.yml, template-smoke.yml
├── docs/                             # concepts (fraîcheur, curseurs, rapport de run, rendu Argo, charts, maintenance)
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
├── helm/trade-analysis/       # chart du projet : templates minces appelant les bibliothèques,
│                                     # files/dag-<env>.yaml, files/dashboard/, files/armature/ (synchronisés)
├── superset/                         # README + export versionné « Vulnérabilités »
├── docs/, mkdocs.yml
├── docker/Dockerfile
├── tests/ (dont tests/golden/split/ : références de non-régression du découpage)
├── PIPELINE_ARCHITECTURE.md, PIPELINE_PROMPTS.md   # historique du projet
└── pyproject.toml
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
| Kubernetes | noms des secrets `trade-*`, clés d'environnement lues, compte de service, nom de la release Helm, chemins des valeurs des préréglages (`pipeline.*`, `dashboard.*`) |
| Superset | connexion DuckDB, schémas `dashboard` / `demo_dashboard`, datasets, identifiant du tableau de bord |
| Commandes | `kedro trade …` (config-check, render-argo, docs-config, invalidate-freshness) |

**Changements admis** (listés dans `tests/golden/split/allowed_changes.yml`, chacun
justifié) : module de la commande des pods (`python -m kedro_pipeline` →
`python -m trade_analysis`), chemins d'import Python, chaînes `type:` des datasets du
catalogue Kedro, version dans le label `helm.sh/chart` (le nom du chart et le nom de l'image
ne changent pas), `code_hash`
du verrou s'il dépend de chemins (jamais `revision`).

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
charts bibliothèques sous `helm/armature-*`. La suite de tests complète et les références de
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

**Conséquence.** Si l'empreinte d'AST change avec la résolution par module (elle ne
devrait pas : même source, même arbre), le changement se règle par `--accept` sans
`--bump`. Les `revision` sont inchangées, donc les empreintes de fraîcheur aussi.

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

### RD-08 — Continuité de production : même release, mêmes noms, nouvelle image

**Décision.** La bascule (R-12) fait un `helm upgrade` de la **même release** avec le chart
du projet et la nouvelle image `ghcr.io/qbolliet/trade-analysis:sha-…`. Les noms de
ressources sont préservés par valeurs explicites (`workflow.name: trade-pipeline`,
`nameOverride`, alias `pipeline` / `dashboard`). L'image garde le nom de
paquet GHCR `ghcr.io/qbolliet/trade-analysis` : les anciens tags `sha-…` restent disponibles pour
le retour arrière (`helm rollback`). Le dépôt `trade-analysis` doit recevoir l'accès en
épriture à ce paquet (M-06).

**Preuve d'équivalence.** Avant de basculer, une release de recette **temporaire** exécute
le nouveau code en environnement `demo`, sur les bases demo déjà calculées par l'ancien code
(K-17d). Aucune unité planifiée (`freshness/units_planned` = 0, hors données réellement
nouvelles) prouve que les empreintes et les décisions sont identiques.

### RD-09 — Charts : bibliothèques dans `armature`, chart applicatif mince dans le projet

**Décision.** `armature-pipeline` et `armature-dashboard` sont des charts Helm de type
`library`. Ils exposent des templates nommés (`armature-pipeline.workflowtemplate`,
`.cronworkflows`, `.serviceaccount`, `.secrets`, `.preflight-test`,
`armature-dashboard.configmaps`, `.import-job`, …). Le chart du projet
(`helm/trade-analysis`) contient des templates d'**une ligne** qui les incluent avec
le contexte du projet. `.Files` désigne alors les fichiers **du projet** : DAG rendus,
exports Superset. Les scripts que le socle doit embarquer dans un ConfigMap (pré-vol, import
Superset) sont copiés depuis le paquet installé vers `files/armature/` par
`armature chart sync`, et vérifiés par `--check` en CI. C'est le motif de
`tools/sync_chart_files.py`, déjà en place.

**Justification.** Un chart applicatif générique ne peut pas lire les fichiers du chart
parent. Il faudrait faire transiter le DAG et un export Superset de plusieurs milliers de
lignes par des fichiers de valeurs, ce qui est fragile et limité par la taille du secret de
release. Un chart bibliothèque évalué dans le contexte du parent n'a pas ce problème.

**Écarté** (RQ-06) : charts applicatifs génériques recevant le DAG par
`-f values-dag-<env>.yaml`.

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
`trade-analysis/docs/history/` par K-18.

### RD-14 — Gel fonctionnel et correctifs pendant le découpage

**Décision.** De R-01 à R-12, aucune évolution fonctionnelle. Un correctif de production se
fait sur une branche `hotfix/*` issue de la branche de référence (avant `pre-split`) ou du tag
`pre-split` (après). L'image est construite par les workflows encore présents sur cette
branche. Le correctif est ensuite reporté dans le dépôt de destination selon le manifeste.

---

## 4. Spécifications

### RS-01 — Répartition des fichiers

Principe : **un test va où va le code qu'il teste**. Le manifeste exhaustif fichier par
fichier (`refactoring/split-manifest.yml`, produit par R-01) fait foi. La table ci-dessous
en est le pré-remplissage, que R-01 corrige et complète.

| Source (`tradestat@pre-split`) | Destination | Remarque |
|---|---|---|
| `tradestat/trade/**`, `tradestat/storage/**`, `tradestat/__init__.py` | **tradestat** (reste) | |
| `tradestat/tracking/base.py` (4 noms) | **tradestat** `tracking.py` | RD-04 |
| `tradestat/tracking/{base (reste), mlflow, report}.py` | **armature** `tracking/` | RD-04 |
| `tradestat/tracking/figures.py` | **projet** `reporting/figures.py` | registre de sections |
| `kedro_pipeline/io/{ducklake, cursors, maintenance}.py` | **armature** `ducklake/` | exemples de docstrings neutralisés |
| `kedro_pipeline/io/freshness.py` | **armature** `freshness/` | |
| `kedro_pipeline/io/{serving, datasets, mlflow_datasets, download_report}.py` | **armature** `serving/`, `kedro/`, `steps/downloads.py` | |
| `kedro_pipeline/io/tracking.py` | **armature** `tracking/publish.py` ; `vintage_step`, `flow_run_metrics` → **projet** | à scinder |
| `kedro_pipeline/io/registry_views.py` | **projet** | unités reporter × produit (RQ-08) |
| `kedro_pipeline/steps/{result, maintenance}.py`, `parallel.py` | **armature** | |
| `kedro_pipeline/steps/downloads.py` | **armature** `steps/downloads.py` (exécution `statflows`, politique d'échec, métriques) ; planificateurs Comtrade / Comext → **projet** | RS-03 |
| `kedro_pipeline/steps/serving.py` | **armature** `steps/serving.py` (rendu Jinja, publication) ; fragments (pivot de synthèse, incertitude, prédicat partenaires) → **projet** | RS-03 |
| `kedro_pipeline/steps/{baci, partners, network, synthesis, coherence, coverage, reference, _config}.py` | **projet** | |
| `kedro_pipeline/{mlflow_hook, docs_config}.py` | **armature** `kedro/` | |
| `kedro_pipeline/hooks.py` | **armature** `kedro/hooks.py` (`RunHooks` paramétrable) | `TradeRunHooks` disparaît |
| `kedro_pipeline/cli.py` | **armature** `kedro/cli.py` (`make_cli`) ; groupe `trade` → **projet** | |
| `kedro_pipeline/config.py` | `load_parameters`, résolveurs → **armature** `kedro/config.py` ; millésimes, macros SQL → **projet** | à scinder |
| `kedro_pipeline/config_check.py` | mécanisme → **armature** ; `expected_datasets` → **projet** | à scinder |
| `kedro_pipeline/methodology.py` | mécanisme → **armature** ; `METHODOLOGY_SOURCES` → **projet** | RD-05 |
| `kedro_pipeline/methodology.lock` | **projet** | |
| `kedro_pipeline/{settings, pipeline_registry, __init__, __main__}.py` | **projet** | settings via `armature.kedro.project_settings` |
| `kedro_pipeline/pipelines/_common.py` | **armature** `kedro/nodes.py` | cadences paramétrées |
| `kedro_pipeline/pipelines/maintenance/` | **armature** `kedro/pipelines/maintenance.py` (fabrique) | |
| `kedro_pipeline/pipelines/{downloads, baci, vulnerabilities, synthesis, serving}/` | **projet** | |
| `kedro_pipeline/deploy/` | **armature** `deploy/` | sortie et labels paramétrés |
| `kedro_pipeline/synthetic/`, `scripts/**`, `config/profiles/`, `kubernetes/**`, `config/*/experiments.yml` | **non migrés** (tag `pre-split`) | RC-05 ; `scripts/invalidate_freshness.py` devient une commande de `armature` (R-04) |
| `config/{base, cloud, local, test, demo}/` | **projet** | `demo` retiré en K-18 |
| `helm/trade-pipeline/templates/**`, `files/preflight.py` | **armature** `charts/armature-pipeline` | bibliothèque |
| `helm/trade-dashboard/templates/**`, `files/{import_dashboard, superset_bundle, superset_serving}.py` | **armature** `charts/armature-dashboard`, `armature/superset/` | bibliothèque |
| `helm/trade-pipeline/files/dag-*.yaml`, `helm/trade-dashboard/files/dashboard/**`, `helm/trade-analysis/**` | **projet** `helm/trade-analysis/` | |
| `superset/**` | **projet** | |
| `tools/{superset_bundle, sync_chart_files}.py`, `tools/build_docs.sh` | **armature** (console `armature`) | |
| `tools/api_snapshot.py` | **tradestat** | garde-fou d'API |
| `docker/Dockerfile`, `.dockerignore` | **projet** (et modèle dans `template/`) | |
| `.github/workflows/*` | **armature** (versions réutilisables) + appelants dans chaque dépôt | RD-12 |
| `docs/**`, `mkdocs.yml` | **projet** ; pages concepts → **armature** | RD-13 |
| `PIPELINE_ARCHITECTURE.md`, `PIPELINE_PROMPTS.md` | **projet** | RD-13 |
| `AGREGATION_*.md`, `*.tex`, `bibliography.bib`, `notebooks/**` | **tradestat** (reste) | |
| `tests/vulnerabilities/`, `tests/aggregation/`, tests de méthodologie pure | **tradestat** | |
| `tests/deploy/{toy.py, test_render_toy.py, golden/toy/}`, tests de fraîcheur, curseurs, DuckLake, maintenance, parallélisme, suivi, datasets, résultat d'étape | **armature** | fixtures génériques (`tests/sqlite_catalog.py`) dupliquées si nécessaire |
| `tests/pipeline/**`, `tests/deploy/test_render_real.py`, tests d'étapes, de service, de configuration, du tableau de bord, du verrou | **projet** | |
| `tests/test_scripts_*.py` | **projet**, réécrits sur les fonctions d'étape (mêmes assertions) | ex-K-18 étape 1 |
| `tests/test_synthetic_*.py`, section « Monde fictif » de `tests/conftest.py` | **non migrés** | |

Les fichiers **non suivis** par git (`CLAUDE.md`, `AUDIT_WATERMARKS_AVAL.md`,
`EXTENSION_PARCIMONIE_AVAL.md`, `Trade deployment.md`, `TODO`, certains `.tex`,
`sspcloud_access_script.txt`…) ne sont pas dans le manifeste. R-01 les liste et
l'utilisateur décide de leur sort. **Aucun** n'est copié vers un nouveau dépôt sans
relecture, car certains peuvent contenir des informations d'accès.

### RS-02 — API publique de `armature` (principaux symboles)

| Module | Symboles |
|---|---|
| `armature.ducklake` | `DuckLakeLocation`, `build_connector`, `pg_credentials_from_env`, `s3_credentials_from_env`, `DuckLakeTable`, `BorrowedReader`, `attached_catalog_alias`, `workflow_run_id`, `download_buffering_options` ; `cursors.{current_snapshot, time_travel, oldest_cursors, …}` |
| `armature.freshness` | `FreshnessRegistry`, `Unit`, `UpstreamMark`, `fingerprint`, `ForceSpec`, `units_to_compute`, `summarize_upstream`, `utc_now` |
| `armature.tracking` | `RunTracker`, `NULL_TRACKER`, `CapturingTracker`, `RecordingTracker`, `ActiveRunTracker`, `log_metrics_series`, `rekey_metrics` ; `report.{evaluate_checks, render_markdown, render_html}` ; `sections.{SectionsRegistry}` ; `publish.{build_tracker, publish_run_report, publish_failure, close_stale_runs, node_unit_runs}` |
| `armature.steps` | `StepResult`, `StepProgress`, `UnitRuns`, `capturing`, `shared_runs`, `failure_message` ; `run_maintenance` ; `run_download` ; `publish_serving` |
| `armature.serving` | `ServingCatalog`, `ServingTableSpec`, `ServingPublicationError` |
| `armature.kedro` | `project_settings`, `load_parameters`, `RunHooks`, `GuardedMlflowHook`, `DuckLakeTableDataset`, `FreshnessRegistryDataset`, `ServingCatalogDataset`, datasets MLflow, `node_reporting`, `make_cli`, `pipelines.maintenance.create_pipeline` |
| `armature.deploy` | `RenderConfig`, `EntryPointSettings`, `MachineSpec`, `build_dag`, `render_chart_data` |
| `armature.methodology` | `MethodologyLock`, `revised`, commande `lock` |
| `armature.parallel` | `resolve_n_jobs`, `parallel_map`, `serialisable_exception` |

Les noms exacts sont ceux du code actuel, que R-03 à R-05 déplacent. La table fixe la
**destination**, pas un renommage. Un renommage n'est fait que s'il retire un nom propre au
commerce.

### RS-03 — Points d'extension

| Point | Forme | Fourni par le projet commerce | Fourni par un projet de prévision |
|---|---|---|---|
| Identité du projet | `armature.kedro.project_settings(namespace="trade", test_root_env="TRADE_TEST_ROOT", label_prefix="trade-analysis", …)` | valeurs actuelles (contrat externe) | `namespace="macro"`… |
| Commandes CLI | `make_cli(namespace, extra_commands=…)` ; commandes communes : `config-check`, `render-argo`, `docs-config`, `invalidate-freshness`, `methodology lock` | groupe `kedro trade` | `kedro macro` |
| Cadences | `argo.yml` → `workflow.entry_points.<nom>: {tag, schedule: "<cron>"}` ; tag `cadence.<nom>` libre | `daily` (`0 1 * * *`), `weekly` (cron du jour hebdomadaire) — rendu **identique** à l'actuel | `monthly`, `quarterly` |
| Planification des téléchargements | protocole `QueryPlanner` → liste ordonnée de requêtes `statflows` ; `run_download(planner, …)` | Comtrade année-majeur, Comext produit-majeur | séries Eurostat / OCDE |
| Publication de service | `publish_serving(tables, context, catalog)` ; templates SQL Jinja + **fragments** (macros) fournis par le projet | pivot de synthèse, incertitude du rang, prédicat partenaires, macros de nomenclature | table des prévisions par millésime |
| Rapport de run | `SectionsRegistry` : `step → (key_figures, sections)` | figures BACI, partenaires, réseau, synthèse… | erreurs de prévision par horizon |
| Verrou méthodologique | déclarations `{nom: (module[::objet], …)}` + fichier lock du projet | modules `tradestat` | modules `tsforecast` + projet |
| Contrôle catalogue / paramètres | `config_check.check(catalog, expected)` ; `expected_datasets(params)` fourni par le projet | actuel | propre |

### RS-04 — Settings d'un projet `armature` (forme cible)

```python
# trade_analysis/settings.py
from armature.kedro import project_settings

from trade_analysis.reporting.figures import SECTIONS

_PROJECT = project_settings(
    namespace="trade",                 # résolveurs `trade.env`, `trade.test_root`, groupe CLI
    test_root_env="TRADE_TEST_ROOT",
    label_prefix="trade-analysis",     # labels et tags existants (contrat externe)
    report_sections=SECTIONS,
    extra_config_patterns={"experiments": ["experiments*", "experiments*/**"]},  # retiré si inutile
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

### RS-05 — Charts

- **`armature-pipeline`** (bibliothèque) : templates actuels de `helm/trade-pipeline`,
  paramétrés par un dictionnaire `(root, values, dag)`. `dag` est lu par le chart du projet
  (`.Files.Get (printf "files/dag-%s.yaml" .Values.pipeline.kedroEnv) | fromYaml`). Le schéma
  de valeurs (`values.schema.json`) est livré dans la bibliothèque et recopié par
  `armature chart sync`.
- **`armature-dashboard`** (bibliothèque) : configuration Superset, ConfigMaps (export du
  projet lu dans `files/dashboard/`, scripts du socle dans `files/armature/`), Job d'import,
  test de santé. Le Superset d'Onyxia reste une dépendance **du chart du projet** (même
  alias, donc mêmes noms de ressources).
- **Chart du projet** (`helm/trade-analysis`, ex-parapluie du même nom : le nom ne change pas) :
  dépendances `armature-pipeline`, `armature-dashboard` (OCI, version épinglée), `superset`,
  `argo-workflows`, `mlflow` (facultatives). Templates minces. Préréglages
  `values-{onyxia,generic,demo}.yaml` **aux mêmes chemins de valeurs** (`pipeline.*`,
  `dashboard.*`). `nameOverride` et `workflow.name` fixés pour conserver les noms.
- **Contrôle** : `helm template` du chart du projet (préréglages onyxia + cloud,
  onyxia + demo, generic + cloud) **identique** à la référence de R-01, aux changements
  admis près.

### RS-06 — Workflows réutilisables

| Workflow | Entrées principales | Étapes |
|---|---|---|
| `reusable-tests.yml` | `python-version`, `uv-extras`, `pytest-args`, `kedro-namespace` (facultatif), `lint-imports` (bool) | `uv sync --frozen`, `pytest`, `lint-imports`, `kedro <ns> render-argo --check`, `kedro <ns> config-check`, `armature chart sync --check` |
| `reusable-image.yml` | `image-name`, `dockerfile`, `build-args` | build multi-plateforme, tags `sha-<court>` et branche, push GHCR, `GIT_SHA` |
| `reusable-helm.yml` | `chart-path`, `presets`, `oci-repository`, `publish` (bool) | `helm dependency build`, lint, rendu des préréglages, kubeconform, push OCI sur tag |
| `reusable-docs.yml` | `kedro-namespace`, `docs-extra` | `armature docs build` (mkdocs + kedro-viz + page de configuration), déploiement Pages |

### RS-07 — Template copier

Questions (`copier.yml`) : `project_name`, `package_name`, `kedro_namespace`,
`github_owner`, `image_name`, `python_version`, `use_statflows_downloads` (bool),
`use_dashboard` (bool), `entry_points` (liste nom + cron), `armature_version`.

Génère : `pyproject.toml` (armature épinglé, extras), `<package>/{settings,
pipeline_registry, cli, __main__, methodology_sources}.py`, un pipeline d'exemple,
`config/{base,local,cloud,test}/` (catalog, credentials en `oc.env`, `mlflow.yml`,
`argo.yml`, `parameters_{runtime,tracking,maintenance}.yml`), `docker/Dockerfile`,
`.github/workflows/` (appelants des workflows réutilisables), `helm/<project>/` (templates
minces, préréglages), `mkdocs.yml` + `docs/`, `CLAUDE.md` (conventions de code du dépôt
actuel, règles du socle), `tests/` (projet Kedro, rendu Argo, config-check, exemple de bout
en bout), `.copier-answers.yml`.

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
| `helm-<préréglage>-<env>.yaml` | `helm template` du parapluie | `helm` |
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

Pré-vol en lecture seule (release, révision, valeurs, image et état des `CronWorkflow`). Rendu
`--dry-run=server` comparé à `helm get manifest`. Release de recette temporaire en `demo`
(planifications suspendues, tableau de bord désactivé, `workflow.name` distinct) :
`daily` + `weekly` sans unité planifiée. Retour arrière testé sur cette release. Puis
`helm upgrade` de la release de production dans une fenêtre sans exécution, et vérification
des premières exécutions `cloud`, de MLflow et du tableau de bord. Mise à jour des runbooks.

### RS-11 — Ce que chaque dépôt documente

| Dépôt | `README.md` | `CLAUDE.md` | `docs/` |
|---|---|---|---|
| `tradestat` | méthodologie, installation, API | méthodologie seule, frontière avec `statflows` et `armature`, aucune valeur en dur, API sklearn | (facultatif) API |
| `armature` | promesse, installation, création de projet (copier), compatibilité des versions | conventions, règle « aucun nom de domaine », points d'extension de RS-03 | concepts, guides, référence |
| `trade-analysis` | exécution locale, production, configuration, maintenance | règles d'ARCH (verrou, `render-argo`, `parameters_serving.yml`, `parameters_tracking.yml`) | site actuel (pipeline, tableaux de bord, supervision, exploitation) |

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
| Cadences mensuelle ou trimestrielle | `entry_points` à cron libre (R-04) | aucun après R-04 |
| Tableau de bord, maintenance, déploiement | bibliothèques Helm, maintenance, CI réutilisable, template | aucun |

**Autres familles de pipelines.** `armature` vise aussi des pipelines sans téléchargement
statistique. La même grille s'applique, sans rien ajouter au socle à ce stade :

| Famille | Unité de fraîcheur | Briques mobilisées | Écart éventuel |
|---|---|---|---|
| Apprentissage automatique (entraînement, scoring par lots) | jeu d'entraînement × version des données ; lot à scorer | fraîcheur, verrou (modules du modèle), rapport de run (métriques de validation en contrôles), kedro-mlflow natif pour les modèles, machines dédiées dans `argo.yml` | ressources GPU déclarées par `machine_types` (déjà prévu : `num_gpu`) ; registre de modèles laissé à kedro-mlflow |
| Règles métier (contrôles, calculs réglementaires) | entité × période | fraîcheur, verrou (modules des règles : toute modification de règle recalcule), publication de service, tableau de bord | aucun |

Un téléchargement `statflows` n'est qu'un point d'extension parmi d'autres (RQ-14).

---

## 5. Risques

| ID | Risque | Parade |
|---|---|---|
| RR-01 | Dérive d'une empreinte → recalcul massif en production | références `fingerprints-*` (R-01) vertes à chaque prompt ; recette demo à zéro unité planifiée avant la bascule (RD-08) |
| RR-02 | Renommage de ressources au `helm upgrade` (doublons de `CronWorkflow`, secret recréé, Job immuable) | comparaison `helm get manifest` / rendu `--dry-run=server` ; `nameOverride`, mêmes alias ; aucun changement non listé dans `allowed_changes.yml` |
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

---

## 6. Questions ouvertes et hypothèses retenues

| ID | Question | Hypothèse retenue par défaut |
|---|---|---|
| RQ-01 | Noms des dépôts et paquets | **Décidé le 2026-12-02** : `armature` (paquet, console, charts `armature-*`) ; `tradestat` (dépôt renommé depuis `trade-analysis` en M-00 ; paquet `tradestat` inchangé) ; `trade-analysis` (nouveau dépôt du projet, qui reprend l'ancien nom du dépôt ; paquet `trade_analysis`). Disponibilité sur PyPI non vérifiée (RQ-03) |
| RQ-02 | Paquet + copier, ou dépôt template GitHub | paquet + copier (RD-02) |
| RQ-03 | Publication PyPI | non décidée ; tags git comme `statflows` en attendant. Une publication imposerait de vérifier la disponibilité des noms (`armature` peut être pris) et, au besoin, un nom de distribution distinct du nom d'import |
| RQ-04 | Branche de référence | `qb-vulnerabilities` fusionnée dans `main` avant R-01 (M-00) ; `refacto/split` issue de `main` |
| RQ-05 | Emplacement du verrou méthodologique | projet (RD-05) ; alternative : dans `tradestat`, avec `armature` en dépendance de développement |
| RQ-06 | Charts | bibliothèques (RD-09) ; alternative : applicatifs + DAG en fichier de valeurs |
| RQ-07 | Espace de noms CLI | `kedro trade` conservé (runbooks inchangés) |
| RQ-08 | `registry_views`, `coverage`, `reference` | restent au projet ; extraction vers `armature` ou `statflows` quand un second projet en a besoin |
| RQ-09 | Dépôt du projet PIB / finances publiques (R-13) | dépôt `macro-forecast` |
| RQ-10 | `demo` pendant la recette | conservé jusqu'à K-18 (RD-10) |
| RQ-11 | Dépendance `tradestat` → `statflows` (`S3Connection`, `vintage_year`) | conservée |
| RQ-12 | Publication PostgreSQL native dans `armature` | non (aucun besoin avéré) ; à rouvrir avec R-13 |
| RQ-13 | Nom du chart du projet | garder `trade-analysis` (nom du projet) |
| RQ-14 | Dépendance d'`armature` à `statflows` (stockage JSON des registres, écritures DuckLake, téléchargements) | conservée en R-07 pour ne rien réécrire pendant le découpage. Le cœur n'importe `statflows` que par les modules qui en ont besoin, et l'étape de téléchargement est isolée (RS-03). Passer `statflows` en extra facultatif sera réexaminé quand un projet sans données statistiques adoptera `armature` |

---

## 7. Actions manuelles

Détail et ordre dans `REFACTORING_PROMPTS.md` (blocs « 🖐 M-xx »). En résumé :

| ID | Quand | Où | Action |
|---|---|---|---|
| M-00 | avant R-01 | local, GitHub | valider RQ-01 / RQ-04 ; PR `qb-vulnerabilities` → `main` et fusion ; renommer le dépôt et le dossier en `tradestat` ; branche `refacto/split` ; outils `helm`, `git-filter-repo`, `copier` |
| M-01 | après R-06 | GitHub, local | CI verte ; fusion de `refacto/split` ; tag `pre-split` ; arbre de travail `../tradestat-pre-split` |
| M-02 | avant R-07 | GitHub, local | créer `qbolliet/armature` et `qbolliet/trade-analysis` (vides, publics) ; réglages Actions et Pages ; clones dans le dossier parent |
| M-03 | après R-07 | GitHub | CI verte, fusion, PR de release → `armature` v0.1.0 ; paquets OCI des charts publics |
| M-04 | après R-08 | GitHub | release `armature` v0.2.0 |
| M-05 | après R-09 | GitHub | fusion, release `tradestat` (tag `v0.2.0`) ; désactiver Pages de `tradestat` ou le réaffecter |
| M-06 | après R-11 | GitHub, Onyxia | image `trade-analysis` publique, avec accès du dépôt `trade-analysis` au paquet GHCR existant ; Pages ; clones de `trade-analysis`, `tradestat` et `tradestat-pre-split` dans le service VSCode Onyxia ; noter le tag `sha-…` |
| M-07 | après R-12 | Onyxia | surveiller une semaine de production (deux `weekly`) |
| M-08 | avant K-17b | — | données réelles complètes (PQ-20) ; présentation passée |
| M-09 | après K-18 | local, GitHub | commits ; suppression de l'arbre `../tradestat-pre-split` (le tag reste) ; descriptions et sujets des dépôts |
