# Charts Helm : déploiement de trade-analysis

Trois charts, rendus **sans accès au cluster** (`helm template`, ArgoCD) :

| Chart | Type | Rôle | Contenu |
|---|---|---|---|
| `armature-pipeline` | bibliothèque | socle backend, sans nom de domaine | templates nommés : `WorkflowTemplate` (un DAG par point d'entrée), un `CronWorkflow` par point d'entrée, compte de service facultatif, secrets facultatifs, pré-vol (`helm test` et hook `PreSync` d'ArgoCD), notes |
| `trade-analysis-pipeline` | applicatif | backend du projet | templates d'une ligne vers la bibliothèque (dépendance `file://../armature-pipeline`), données du DAG `files/dag-<env>.yaml`, copies du socle `files/armature/` et `values.schema.json`, valeurs du commerce |
| `trade-analysis-dashboard` | applicatif | frontend du projet | configuration de Superset (lecture seule du catalogue DuckLake `serving`, gabarits Jinja), Superset facultatif (chart Superset d'Onyxia), Job d'import du tableau de bord après chaque installation ou mise à jour |

La bibliothèque sera extraite dans le dépôt `armature` et publiée en OCI ; la dépendance du
backend deviendra alors une version épinglée. Elle ne connaît que des valeurs : noms
(`workflow.name`, `serviceAccount.name`, `labelPrefix`, `image.repository`, `kedroEnv`) et
commande des pods (`workflow.command`) sont **requis**, tous les autres défauts sont
neutres (fuseau UTC, aucun secret, aucune variable).

Pourquoi deux charts applicatifs plutôt qu'un :
- **Cycles de vie distincts.** Le pipeline change à chaque image, le tableau de bord
  rarement.
- **Droits distincts.**
- **Pas de redémarrage croisé.** Une mise à jour du pipeline ne redémarre pas Superset.
- **Déploiement GitOps.** Une Application ArgoCD par chart (dépôt `platform`).

Le chart parapluie `trade-analysis` a été **supprimé**, avec ses deux dépendances
facultatives hors Onyxia (charts amont **Argo Workflows** et **MLflow**) : ces services
partagés relèvent désormais du dépôt `platform` (contrôleur Argo et MLflow mutualisés). Un
cluster sans eux doit les installer à part avant le backend.

Chaque chart applicatif a ses préréglages, sans préfixe : `values-onyxia.yaml` (SSP Cloud),
`values-generic.yaml` (cluster quelconque) et la surcouche de recette `values-demo.yaml`.

**Déploiement de production : par ArgoCD**, depuis le dépôt `platform` (une Application par
chart, `releaseName` du backend = `trade`, nom de l'actuelle release). Les commandes `helm`
de ce document servent un cluster **sans ArgoCD** (recette, poste de développement).
**Ne pas** remplacer la release parapluie de production par ces charts à la main :
`helm upgrade` d'une release vers un chart qui ne contient plus le backend supprimerait le
`WorkflowTemplate` et les `CronWorkflow` ; la bascule est une opération dédiée (runbook de
`platform`).

### Chemins de valeurs modifiés

| Avant (parapluie, `trade-pipeline`, `trade-dashboard`) | Après |
|---|---|
| `pipeline.<clé>` | `<clé>` du chart `trade-analysis-pipeline` |
| `dashboard.<clé>` | `<clé>` du chart `trade-analysis-dashboard` |
| `global.platform` / `platform` (backend) | `discovery.enabled` (faux par défaut) : découverte par `lookup`, avec accès au cluster seulement |
| `argo.version` vide = découverte, sinon `3.6` | `argo.version` **requis** sans découverte (`"3.6"` dans les valeurs du projet) |
| annotations `trade-analysis/kedro-env`, label `trade-analysis/entry-point` (fixes) | préfixe `labelPrefix` (`trade-analysis`) |
| `app.kubernetes.io/name: pipeline` (alias du sous-chart) | `nameOverride: pipeline` |
| `dashboard.credentials.create` (secret tiré au hasard par le chart) | supprimé : `global.dashboard.credentialsSecret` est un secret **existant** |
| `global.platform` (frontend) | `global.platform` / `platform` du chart `trade-analysis-dashboard`, inchangés |
| `argoWorkflows.*`, `mlflow.*` (dépendances amont) | supprimés (dépôt `platform`) |

## Version des charts

Les deux charts applicatifs se publient ensemble, sur une étiquette `charts-vX.Y.Z` :
- **une version commune** : `trade-analysis-pipeline` et `trade-analysis-dashboard` portent
  toujours la même `version`, même quand un seul a changé ;
- **une étiquette égale à cette version** : la CI (`helm.yml`, `tag-prefix: charts-v`)
  compare l'étiquette au champ `version` de chaque `Chart.yaml` et échoue avant
  l'empaquetage au moindre écart ;
- **jamais réutilisée** : republier un chart, c'est choisir une nouvelle version, puis ouvrir
  une PR dans `platform`. Une version réécrite changerait ce qui est déjà déployé sans
  qu'aucun commit de `platform` ne le montre.

## Ce qu'Onyxia fournit

Relevé du 2026-10-29 sur le namespace `user-qbollietdgddi`. Les commandes utilisées
(`helm list`, `helm get values` réduit aux noms de clés, `helm get manifest`, `helm show
values`) sont en lecture seule.

| Service | Release / chart (dépôt) | Dernière version de l'index | Ce que le projet en utilise |
|---|---|---|---|
| Argo Workflows | `argo-workflows-470615`, `argo-workflows-1.0.7` (`inseefrlab/helm-charts-automation`, enveloppe d'argo-helm 0.45.x) | 1.0.8 | contrôleur `quay.io/argoproj/workflow-controller:v3.6.10`, lancé avec `--namespaced` ; compte de service `workflow` (créé par la release, avec Role et RoleBinding `workflow`) |
| MLflow | `mlflow-284750`, `mlflow-3.1.6` (`automation`) | 3.1.7 | image `inseefrlab/mlflow:v3.15.1`, Service `mlflow-284750:80` ; Secret de découverte `discoverable-mlflow-284750` |
| PostgreSQL | `postgresql-cnpg-82431`, `postgresql-cnpg-0.5.1` (`inseefrlab/helm-charts-databases`, CloudNativePG) | 0.5.2 | base `serving` des métadonnées du catalogue ; Secret de découverte `discoverable-postgresql-cnpg-82431` |
| Superset | `superset-899573`, `superset-0.1.12` (`inseefrlab/helm-charts-datavisualization`) ; la version est de nouveau présente dans l'index | 0.1.13 = apache/superset 0.13.5 (Superset 4.1.1) + library-chart 1.5.41 | remplacé par le Superset du chart `trade-analysis-dashboard` |

**Convention de découverte** (library-chart d'InseeFrLab, lue dans le gabarit
`_discovery.tpl` du chart Superset) : un service publie un **Secret** annoté
`onyxia/discovery: <type>`.

| Type | Clés |
|---|---|
| `postgres` | `postgres-service`, `postgres-port`, `postgres-username`, `postgres-password`, `postgres-database`, `password` |
| `mlflow` | `uri` (URL **externe** en https), `MLFLOW_TRACKING_USERNAME`, `MLFLOW_TRACKING_PASSWORD`, `MLFLOW_S3_ENDPOINT_URL` |

Argo Workflows ne publie pas de Secret de découverte : sa version se lit sur l'image du
Deployment du contrôleur.

**Chart Superset d'Onyxia** (`helm show values superset --repo
https://inseefrlab.github.io/helm-charts-datavisualization`) : c'est une enveloppe. Les
valeurs du chart amont apache/superset se placent sous `superset.*` :
- `configOverrides` (passées par `tpl`) ;
- `bootstrapScript` (installation des pilotes, `duckdb-engine` sans version épinglée par
  défaut) ;
- `init.initscript` ;
- `extraConfigs` (connexions découvertes) ;
- `envFromSecrets`, `extraVolumes` et `extraVolumeMounts` (tous trois passés par `tpl`) ;
- `discovery.*` (connexions importées depuis les Secrets de découverte).

L'enveloppe ajoute l'Ingress du library-chart (`ingress.hostname`, `ingressClassName:
onyxia`). Le chart s'installe en CLI avec nos valeurs.

**Autres constats**
- **NetworkPolicies** sur Argo, MLflow et PostgreSQL : un pod du namespace atteint MLflow
  et PostgreSQL, ce qui couvre les tâches du pipeline et le pré-vol.
- **Secrets du projet** :
  - `trade-postgres-credentials` désigne la même instance et le même utilisateur que le
    Secret de découverte PostgreSQL ;
  - `trade-mlflow-credentials` pointe sur l'URL **interne** du service MLflow, et non sur
    l'URL externe découverte.
- **Rôle PostgreSQL en lecture seule `trade_reader`** : il **n'existe pas encore** (il sera
  déclaré par `platform`). Le Superset actuel lit le catalogue avec les identifiants du
  pipeline.
- **Versions de DuckDB** : l'image Superset 4.1.1 tourne sous Python 3.10, avec DuckDB 1.5.6.
  DuckDB 2.0.0 (version du pipeline) exige Python ≥ 3.11 : voir « Points de vigilance ».

### Stratégie de découverte (`discovery.enabled`)

Le chart backend ne recopie jamais une valeur de secret : il ne référence que des noms de
Secrets et de clés (`secretKeyRef`, `secretRef`).

1. **Une valeur explicite gagne toujours** : `postgres.existingSecret`,
   `mlflow.existingSecret`, `mlflow.url`, `argo.version`.
2. **Sinon, si `discovery.enabled` est vrai, `lookup` dans le namespace** :
   - **version d'Argo** : étiquette de l'image d'un Deployment `workflow-controller`. Elle
     détermine le champ `schedules` (Argo ≥ 3.6) ou `schedule` des `CronWorkflow` ;
   - **PostgreSQL** : Secret `onyxia/discovery: postgres`, projeté sur PGHOST, PGUSER,
     PGPASSWORD, PGDATABASE et PGADMINUSER. PGPORT vient de `postgres.port`, car le
     port du Secret de découverte n'est pas fiable ;
   - **MLflow** : Secret `onyxia/discovery: mlflow`, projeté sur MLFLOW_TRACKING_URI
     (`uri`), MLFLOW_TRACKING_USERNAME et MLFLOW_TRACKING_PASSWORD.
3. **Sinon, échec explicite** : version d'Argo ou secret PostgreSQL manquants.

La découverte est **désactivée par défaut** : sous `helm template` ou ArgoCD, sans accès au
cluster, `lookup` ne renvoie rien, et le rendu ne doit dépendre que des valeurs. Les
préréglages nomment donc les secrets `trade-*` existants et la version d'Argo (`"3.6"`).
`--set discovery.enabled=true` la rétablit pour une installation `helm` sur Onyxia :
la version d'Argo se découvre alors à chaque `helm upgrade`, et si une clé facultative
disparaît d'un Secret de découverte, la référence correspondante (marquée `optional`)
reste vide sans faire échouer le pod.

### Stratégie Superset

Le chart `trade-analysis-dashboard` déclare une dépendance facultative vers le **chart
Superset d'Onyxia** :
- plage de versions `>=0.1.12 <0.2.0` ;
- `Chart.lock` verrouillé sur 0.1.13 (Superset 4.1.1, celui du service actuel) ;
- condition `superset.enabled`, vraie dans `values-onyxia.yaml`.

Le Superset fait alors partie de la release. Sa configuration est portée par le chart, si
bien qu'**aucun correctif n'est perdu à un redéploiement**. Elle comprend :
- **le fragment Python** `files/superset_serving.py`. Il est monté depuis le ConfigMap
  `<release>-superset-serving` et exécuté à la fin de `superset_config.py`. Il reprend à
  l'identique la configuration actuelle :
  - écouteur `connect` restreint aux connexions `duckdb_engine` ;
  - extensions `ducklake` et `httpfs` ;
  - secret S3 en mémoire ;
  - `ATTACH 'ducklake:postgres:dbname=serving …' AS serving (READ_ONLY)` ;
  - `ENABLE_TEMPLATE_PROCESSING`.
- **les secrets** `global.dashboard.readerSecret`, `s3Secret` et `credentialsSecret`,
  exposés dans les pods ;
- **des pilotes épinglés** ;
- **la découverte désactivée** : sinon, la connexion PostgreSQL CNPG serait importée dans
  Superset avec ses identifiants ;
- **une base de métadonnées embarquée** nommée `<release>-superset-db`, distincte de la
  `superset-db` du service Onyxia.

Hors Onyxia, ou pour un Superset existant (`superset.enabled: false`), le chart ne fait que
l'import et le ConfigMap. La configuration est alors à reporter une fois dans ce Superset
(voir « Superset existant »).

## Prérequis

1. **Accès au cluster** : `kubectl` et `helm` (version 3.8 ou plus, pour l'OCI), un rôle
   `admin` sur le namespace. Sur Onyxia, un service VSCode suffit.
2. **Services** :
   - **Onyxia** : lancer Argo Workflows, MLflow (persistance activée) et PostgreSQL depuis
     le catalogue ;
   - **ailleurs** : un contrôleur Argo Workflows, et un serveur MLflow si le suivi est
     voulu, installés à part (le parapluie qui pouvait les installer est supprimé).
3. **Secrets**, à créer une fois, jamais versionnés. Aucune valeur ne doit être recopiée
   dans un fichier du dépôt.

```bash
# Clés de l'API UN Comtrade (https://comtradedeveloper.un.org, Profile → subscriptions)
kubectl create secret generic comtrade-api-credentials \
  --from-literal=COMTRADE_FREE_SUBSCRIPTION_KEY='…' \
  --from-literal=COMTRADE_PREMIUM_INSTITUTIONNAL_SUBSCRIPTION_KEY='…'

# Stockage S3 (Minio du SSP Cloud : compte de service, https://docs.sspcloud.fr/content/storage.html)
kubectl create secret generic trade-s3-credentials \
  --from-literal=S3_ACCESS_KEY='…' --from-literal=S3_SECRET_KEY='…'

# PostgreSQL des catalogues DuckLake (relevé dans le service PostgreSQL d'Onyxia)
kubectl create secret generic trade-postgres-credentials \
  --from-literal=PGHOST='…' --from-literal=PGPORT='5432' \
  --from-literal=PGUSER='…' --from-literal=PGPASSWORD='…' \
  --from-literal=PGDATABASE='postgres' --from-literal=PGADMINUSER='…'

# Serveur MLflow : URL INTERNE au cluster (http://<service MLflow>), identifiants si l'authentification est active
kubectl create secret generic trade-mlflow-credentials \
  --from-literal=MLFLOW_TRACKING_URI='http://…' \
  --from-literal=MLFLOW_TRACKING_USERNAME='…' --from-literal=MLFLOW_TRACKING_PASSWORD='…'

# Superset (existingSecret, jamais créé par le chart) : clé de chiffrement, compte
# administrateur (utilisé par l'import du tableau de bord) et mot de passe de sa base de
# métadonnées, tirés au hasard une fois
kubectl create secret generic trade-superset-credentials \
  --from-literal=SUPERSET_SECRET_KEY="$(openssl rand -base64 48)" \
  --from-literal=ADMIN_USERNAME='admin' \
  --from-literal=ADMIN_PASSWORD="$(openssl rand -base64 24)" \
  --from-literal=DB_PASS="$(openssl rand -hex 24)"

# Vérification (noms de clés seulement)
kubectl get secret trade-superset-credentials -o go-template='{{range $k, $v := .data}}{{$k}} {{end}}{{"\n"}}'
```

Ce dernier secret n'est **plus** créé par le chart (l'ancienne option
`dashboard.credentials.create` tirait les valeurs au hasard par `lookup` et
`randAlphaNum`, qu'un rendu sans cluster régénérerait à chaque synchronisation). Les
secrets du backend peuvent encore être créés depuis des valeurs passées à l'installation
(`secrets.create`) : la méthode existe, mais les secrets existants restent recommandés.

**Facultatif, recommandé : lecture du catalogue par un rôle en lecture seule.** Créer le
rôle sur l'instance PostgreSQL (le schéma des tables de métadonnées DuckLake est à
confirmer par `\dt`) :

```sql
CREATE ROLE trade_reader LOGIN PASSWORD '…';
GRANT CONNECT ON DATABASE serving TO trade_reader;
\c serving
GRANT USAGE ON SCHEMA public TO trade_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO trade_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO trade_reader;
```

Créer ensuite un secret `trade-reader-credentials` avec les clés `PGHOST`, `PGPORT`,
`PGUSER` et `PGPASSWORD`. L'installer enfin avec
`--set global.dashboard.readerSecret=trade-reader-credentials` (chart
`trade-analysis-dashboard`).

## Installation (cluster sans ArgoCD)

Deux releases dans le namespace : le backend en release **`trade`** (nom de l'actuelle
release, qui conserve le label `app.kubernetes.io/instance` des ressources Argo), le
frontend en release **`trade-dashboard`** (ses ressources sont nommées d'après la release :
service `trade-dashboard-superset`, Job `trade-dashboard-dashboard-import`).

Depuis le dépôt cloné, les dépendances sont reconstruites (`Chart.lock`) une fois, puis
après chaque changement de chart ; la bibliothèque est copiée dans le chart backend :

```bash
helm dependency build helm/trade-analysis-pipeline && helm dependency build helm/trade-analysis-dashboard
```

Après une montée de version d'`armature`, recopier ses fichiers dans le chart backend
(script de pré-vol, schéma de valeurs ; la CI contrôle qu'ils sont à jour) :

```bash
uv run armature chart sync helm/trade-analysis-pipeline
```

**Onyxia :**

```bash
helm upgrade --install trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-onyxia.yaml --set image.tag=sha-1a2b3c4
helm upgrade --install trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-onyxia.yaml --set dashboardImport.defaultYear=2023 \
  --set superset.ingress.hostname=user-qbollietdgddi-trade.user.lab.sspcloud.fr
```

**Onyxia, recette** (environnement `demo`, schéma `demo_dashboard`, planifications
suspendues) : ajouter `-f helm/<chart>/values-demo.yaml` à chacune des deux commandes.

**Hors Onyxia :**

```bash
helm upgrade --install trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-generic.yaml --set mlflow.url=http://mlflow.mlflow:5000
helm upgrade --install trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-generic.yaml \
  --set dashboardImport.supersetUrl=http://superset.superset:8088
```

**Depuis le registre OCI**, sans cloner le dépôt : les deux charts applicatifs (la
bibliothèque incluse dans le backend) sont publiés par `.github/workflows/helm.yml` à chaque
étiquette `charts-v*`.

```bash
helm upgrade --install trade oci://ghcr.io/qbolliet/charts/trade-analysis-pipeline \
  --version 0.1.0 -f values-onyxia.yaml
```

**Vérification :**

```bash
helm test trade --logs              # pré-vol : clés des secrets, MLflow /health, PostgreSQL, S3
helm test trade-dashboard --logs    # Superset /health
kubectl logs job/trade-dashboard-dashboard-import
```

Le pré-vol n'affiche **aucune valeur**, seulement `OK` ou `KO` par contrôle, avec un code
HTTP ou un type d'erreur. Sous ArgoCD, le même pod est un hook `PreSync` : il s'exécute
avant chaque synchronisation du backend et la bloque s'il échoue.

## Reprise des ressources existantes (première installation)

Une ressource créée par `kubectl apply` bloque `helm install` : « exists and cannot be
imported into the current release ». Au 2026-10-29, seul le **`WorkflowTemplate
trade-pipeline`** est concerné : environnement `demo`, appliqué depuis
`kubernetes/generated/`. Les `CronWorkflow trade-pipeline-daily` et `-weekly` n'existent
pas.

Deux options :

1. **Reprise par Helm (recommandée).** Le template ne disparaît à aucun moment, et une
   exécution en cours n'est pas touchée :

   ```bash
   kubectl annotate workflowtemplate trade-pipeline meta.helm.sh/release-name=trade meta.helm.sh/release-namespace=user-qbollietdgddi
   kubectl label workflowtemplate trade-pipeline app.kubernetes.io/managed-by=Helm
   ```

2. **Suppression préalable** : `kubectl delete workflowtemplate trade-pipeline`. Aucune
   exécution ne doit être en cours (`kubectl get wf`) : une exécution déjà lancée garde sa
   copie du template, mais une resoumission échouerait jusqu'à l'installation.

Le **workflow de transition** (`trade-pipeline-transition`, `CronWorkflow
trade-pipeline-transition-daily`) n'est **pas** géré par Helm. Il doit rester suspendu
jusqu'à son retrait (voir `kubernetes/transition/README.md`).

**Superset** : la release Onyxia `superset-899573` peut coexister avec celui du chart
(noms distincts). Une fois le nouveau tableau de bord vérifié, la supprimer depuis
l'interface Onyxia. Son volume de base de métadonnées est alors à supprimer à part. Les
comptes et tableaux de bord créés à la main dans l'ancien Superset ne sont pas repris : le
tableau de bord « Vulnérabilités » l'est, par l'import.

## Valeurs principales

Toutes les valeurs sont documentées dans `trade-analysis-pipeline/values.yaml` et
`trade-analysis-dashboard/values.yaml`, et validées par leur `values.schema.json` (celui du
backend est livré par `armature`).

**Backend** (`trade-analysis-pipeline`) :

| Valeur | Défaut | Rôle |
|---|---|---|
| `discovery.enabled` | `false` | découverte des services Onyxia par `lookup` (installation `helm` avec accès au cluster) |
| `labelPrefix` / `nameOverride` | `trade-analysis` / `pipeline` | préfixe des labels du projet ; nom de base des ressources |
| `kedroEnv` | `cloud` | environnement Kedro des pods et DAG utilisé (`files/dag-<env>.yaml`) |
| `image.repository` / `.tag` | `ghcr.io/qbolliet/trade-analysis` / appVersion | image ; `tag` est aussi la valeur par défaut du paramètre de workflow `image-tag` |
| `image.pullPolicy` | auto : `IfNotPresent` pour `sha-…` ou `X.Y.Z`, `Always` sinon | |
| `schedules.suspend` | `false` | suspend toutes les planifications |
| `schedules.entryPoints.<ep>.cron` | celle du fichier DAG (`0 1 * * *`, `0 2 * * 6`) | planification d'un point d'entrée |
| `schedules.entryPoints.<ep>.activeDeadlineSeconds` | 82800 (daily), 518400 (weekly) | durée maximale d'une exécution |
| `schedules.timezone` | `Europe/Paris` | fuseau des cron |
| `workflow.parallelism` / `runMutex` | `8` / `trade-pipeline-run` | tâches simultanées ; exclusion entre cadences |
| `serviceAccount.create` / `.name` | `false` / `workflow` | compte de service des pods |
| `argo.version` | `3.6` (requis sans découverte) | `schedules` ou `schedule` |
| `env`, `secretEnv` | point de terminaison Minio, clés S3 et Comtrade | variables des pods |
| `postgres.existingSecret`, `mlflow.existingSecret`, `mlflow.url` | `trade-postgres-credentials`, `trade-mlflow-credentials`, vide | secrets exposés en entier ; vide = découverte (si `discovery.enabled`), sinon échec pour PostgreSQL |
| `preflight.s3Path` | `s3://qbollietdgddi/trade` | préfixe listé par le pré-vol |

**Frontend** (`trade-analysis-dashboard`) :

| Valeur | Défaut | Rôle |
|---|---|---|
| `platform` | `generic` (`onyxia` dans le préréglage) | préréglages Superset d'Onyxia |
| `global.dashboard.readerSecret` / `s3Secret` / `credentialsSecret` | `trade-postgres-credentials` / `trade-s3-credentials` / `trade-superset-credentials` | secrets **existants** lus par Superset et par l'import (`readerSecret` : futur rôle `trade_reader`) |
| `superset.enabled` | `false` (`true` sur Onyxia) | Superset installé par le chart |
| `superset.ingress.hostname` | vide, **à fournir** sur Onyxia | adresse web de Superset |
| `dashboardImport.schema` | vide = `dashboard` (production) ; `demo_dashboard` en recette | schéma lu par les datasets |
| `dashboardImport.defaultYear` | vide = valeur de l'export (2021) | dernière année classée, défaut des filtres |
| `dashboardImport.menuDefaults` | `data` | `data` : menus « Produit à détailler », « Produits des courbes », « Pays des courbes » calculés sur les données après l'import (second import s'ils diffèrent de l'export) ; `export` : valeurs de l'export (demo) |
| `dashboardImport.supersetUrl` | service du Superset du chart | URL d'un Superset existant |
| `catalog.*` | `serving`, Minio du SSP Cloud | base, alias, point de terminaison S3 du catalogue |

## Opérations courantes

**Mettre à jour l'image.** Publier l'image par `image.yml` (étiquette immuable
`sha-<SHA court>`), puis :

```bash
helm upgrade trade helm/trade-analysis-pipeline --reuse-values --set image.tag=sha-1a2b3c4
```

Seul le `WorkflowTemplate` change ; le frontend, release distincte, n'est pas touché.
**Retour arrière** : `helm rollback trade <révision>` (`helm history trade`).

**Changer le DAG** (nœuds, tags, `machine_type`, `config/base/argo.yml` — dont le cron
`workflow.entry_points.<ep>.schedule` et le chart `workflow.chart` —,
`tracking.SYSTEM_METRICS`) :
1. `uv run kedro trade render-argo` régénère
   `helm/trade-analysis-pipeline/files/dag-<env>.yaml` ;
2. committer ces fichiers ;
3. lancer `helm upgrade`.

La CI échoue si ces fichiers ne correspondent plus au code (`render-argo --check`). C'est
la **source unique** du DAG : argo-kedro le calcule et Helm n'y ajoute que le déploiement.

Le cron du point d'entrée `weekly` répète `runtime.WEEKLY_DAY` (jour cron = `WEEKLY_DAY + 1`
modulo 7 : `WEEKLY_DAY: 5`, samedi, donne `0 2 * * 6`) : changer l'un impose de changer
l'autre, et `uv run kedro trade config-check` refuse leur désaccord.

**Changer le tableau de bord.**
1. Modifier ou exporter `superset/vulnerabilites/` (voir `superset/README.md`).
2. Lancer `python tools/sync_chart_files.py` : le chart lit sa copie dans
   `trade-analysis-dashboard/files/`, et un test échoue tant qu'elle diffère.
3. Lancer `helm upgrade trade-dashboard …`. L'import « assets » écrase connexion,
   datasets, graphiques et tableau de bord.

**Passer de la recette à la production.** Pipeline et tableau de bord ne diffèrent que par
des valeurs :

```bash
helm upgrade trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-onyxia.yaml --set image.tag=sha-1a2b3c4
helm upgrade trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-onyxia.yaml \
  --set dashboardImport.defaultYear=<dernière année classée> --set superset.ingress.hostname=…
```

Ce qui change, faute de `values-demo.yaml` :
- `kedroEnv` revient à `cloud` (sept millésimes BACI, catalogues de production) ;
- le schéma revient à `dashboard` ;
- les planifications sont actives.

**Exécution ponctuelle** (rattrapage, forçage) :

```bash
kubectl create -f - <<'YAML'
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata: {generateName: trade-pipeline-weekly-manual-}
spec:
  workflowTemplateRef: {name: trade-pipeline}
  entrypoint: weekly
  activeDeadlineSeconds: 518400
  arguments:
    parameters:
      - {name: force-steps, value: synthesis}
YAML
```

Paramètres de workflow :

| Paramètre | Rôle | Exemple |
|---|---|---|
| `image-tag` | étiquette d'image | |
| `force-steps` | étapes forcées | `partners;synthesis`, `all` |
| `force-metrics` | métriques forcées | `HHI;CDI2` |
| `force-methods` | méthodes de synthèse forcées | `critic_sum` |
| `extra-params` | paires `clé=valeur` séparées par `,` | `runtime.FORCE_SCOPE.VINTAGES=HS2017` |

Plusieurs valeurs d'un même paramètre se séparent par **`;`**, jamais par `,` : Kedro
découpe `--params` sur les virgules. Les `CronWorkflow` n'exposent aucun forçage.

Avec la CLI `argo` : `argo submit --from workflowtemplate/trade-pipeline --entrypoint weekly
-p force-steps=synthesis --watch`.

**Suspendre ou reprendre les planifications** :

```bash
helm upgrade trade helm/trade-analysis-pipeline --reuse-values --set schedules.suspend=true
```

Éviter `kubectl patch` : Helm rétablirait la valeur à la mise à jour suivante.

## Superset existant (`superset.enabled=false`)

Reporter une fois dans le Superset, par ses propres valeurs Helm ou sa configuration :
1. **montage** du ConfigMap `<release>-superset-serving` sur `/app/trade` (pods web, worker
   et init) ;
2. **à la fin de `superset_config.py`** :
   `exec(open("/app/trade/superset_serving.py", encoding="utf-8").read(), globals())` ;
3. **variables d'environnement** : `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` (lecture du
   catalogue), `S3_ACCESS_KEY` et `S3_SECRET_KEY` ;
4. **pilotes** `duckdb` et `duckdb-engine`, dans une version de DuckDB qui lit le
   catalogue.

Le Job d'import a besoin de `dashboardImport.supersetUrl` et d'un secret
`credentialsSecret` portant `ADMIN_USERNAME` et `ADMIN_PASSWORD`.

## Désinstallation

```bash
helm uninstall trade-dashboard
helm uninstall trade
```

Sont supprimés le `WorkflowTemplate`, les `CronWorkflow`, Superset (pods, Redis, base de
métadonnées), les ConfigMaps et l'Ingress.

Ne sont **pas** supprimés :
- les **données** : catalogues DuckLake (bases PostgreSQL `serving`, `trade_*`, `demo_*`)
  et fichiers S3 ;
- les **expériences MLflow** ;
- les **workflows déjà exécutés** (ils expirent selon leur TTL) ;
- les **secrets existants**, et les secrets créés par le chart (`helm.sh/resource-policy:
  keep`) ;
- le **volume de la base de métadonnées de Superset** (PVC
  `data-trade-dashboard-superset-db-0`),
  à supprimer à la main si Superset ne doit pas être réinstallé ;
- les **services Onyxia** (Argo Workflows, MLflow, PostgreSQL).

## Points de vigilance

- **DuckDB dans Superset.**
  - Le pipeline écrit le catalogue avec DuckDB 2.0.0 ; Superset 4.1.1 (Python 3.10) ne
    peut installer que DuckDB ≤ 1.5. Le `bootstrapScript` épingle `duckdb==1.5.6`, version
    du service actuel.
  - À vérifier en recette : la lecture par Superset d'un catalogue écrit en 2.0.
  - En cas d'échec : passer à une image Superset en Python ≥ 3.11
    (`superset.superset.image.tag`), et épingler `duckdb==2.0.0` dans
    `superset.superset.bootstrapScript`.
- **Nom d'hôte de l'Ingress** : le chart Superset d'Onyxia ne le calcule pas, il est à
  fournir.
- **Versions des charts.** La `version` de chaque chart (semver) est indépendante de celle
  de l'image ; `appVersion` est l'étiquette d'image par défaut. Publication : créer
  l'étiquette git `charts-vX.Y.Z` après avoir relevé les `version` des `Chart.yaml`. La
  bibliothèque `armature-pipeline` n'est pas publiée par ce dépôt.
