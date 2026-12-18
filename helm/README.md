# Charts Helm : déploiement de trade-analysis

Trois charts, rendus **sans accès au cluster** (`helm template`, ArgoCD) :

| Chart | Type | Rôle | Contenu |
|---|---|---|---|
| `armature-pipeline` | bibliothèque | socle backend, sans nom de domaine | templates nommés : `WorkflowTemplate` (un DAG par point d'entrée), un `CronWorkflow` par point d'entrée, compte de service facultatif, secrets facultatifs, pré-vol (`helm test` et hook `PreSync` d'ArgoCD), notes |
| `trade-analysis-pipeline` | applicatif | backend du projet | templates d'une ligne vers la bibliothèque (dépendance OCI épinglée), données du DAG `files/dag-<env>.yaml`, copies du socle `files/armature/` et `values.schema.json`, valeurs du commerce |
| `trade-analysis-dashboard` | applicatif | frontend du projet | configuration de Superset (lecture seule du catalogue DuckLake de service, gabarits Jinja), Superset facultatif (chart Superset d'Onyxia), Job d'import du tableau de bord après chaque installation ou mise à jour |

La bibliothèque est publiée par le dépôt `armature` (`oci://ghcr.io/qbolliet/charts`) et
épinglée dans `trade-analysis-pipeline/Chart.yaml`. Elle ne connaît que des valeurs : noms
(`workflow.name`, `serviceAccount.name`, `labelPrefix`, `image.repository`, `kedroEnv`) et
commande des pods (`workflow.command`) sont **requis**, tous les autres défauts sont
neutres (fuseau UTC, aucun secret, aucune variable).

Pourquoi deux charts applicatifs plutôt qu'un :
- **Cycles de vie distincts.** Le pipeline change à chaque image, le tableau de bord
  rarement.
- **Droits distincts.** Le pipeline écrit les catalogues, Superset ne fait que lire celui de
  service.
- **Pas de redémarrage croisé.** Une mise à jour du pipeline ne redémarre pas Superset.
- **Déploiement GitOps.** Une Application ArgoCD par chart et par environnement.

Les services partagés (contrôleur Argo Workflows, MLflow, PostgreSQL) ne sont pas installés
par ces charts : ils relèvent du dépôt plateforme, ou d'une installation à part hors
plateforme.

**Déploiement : par le dépôt plateforme**, depuis `deploy/platform/` (voir son
`README.md`) : deux environnements, `cloud` (production) et `demo` (recette permanente),
chacun avec une release du backend et une du frontend. Les commandes `helm` de ce document
servent un cluster **sans ArgoCD** (poste de développement, autre hébergement).

Chaque chart applicatif a ses préréglages : `values-onyxia.yaml` (SSP Cloud),
`values-generic.yaml` (cluster quelconque) et la surcouche de recette `values-demo.yaml`.

## Version des charts

L'image et les deux charts applicatifs portent **la version du projet**, celle du
`pyproject.toml` :
- **montée par release-please** : la PR de release relève aussi la `version` des deux
  `Chart.yaml`, l'`appVersion` du backend (étiquette d'image par défaut) et les versions de
  chart de `deploy/platform/project.yaml` (annotations `# x-release-please-version`) ;
- **publiée par l'étiquette `vX.Y.Z`** que crée la fusion de cette PR : `image.yml` publie
  l'image `X.Y.Z`, `helm.yml` (`tag-prefix: v`) compare l'étiquette au champ `version` de
  chaque `Chart.yaml`, échoue avant l'empaquetage au moindre écart, puis publie les deux
  charts ;
- **jamais réutilisée** : republier un chart, c'est publier une nouvelle release. Une version
  réécrite changerait ce qui est déjà déployé sans qu'aucun commit du dépôt plateforme ne le
  montre.

Une release se déploie par une PR du dépôt plateforme, qui y recopie `deploy/platform/`
(versions des charts comprises) et relève l'étiquette d'image de l'instance : `demo`
d'abord, `cloud` après la recette. `tests/deploy/test_platform_fragment.py` vérifie que les
versions du fragment, des `Chart.yaml` et du `pyproject.toml` concordent.

`appVersion` du frontend est la version de Superset (4.1.1), pas celle du projet.

## Instance : namespace, bucket, point d'accès S3

Ni l'image ni les charts ne fixent le namespace : c'est celui de la release. Le bucket et le
point d'accès S3 arrivent dans les pods par les variables `S3_BUCKET` et `AWS_S3_ENDPOINT`
(`env` du backend), que lit le résolveur `trade.env` de la configuration Kedro ; le
frontend reçoit le point d'accès par `catalog.s3Endpoint`. Les valeurs par défaut des charts
sont celles de la configuration (`tests/test_instance_storage.py` le vérifie) ; le dépôt
plateforme les remplace par celles de son instance (`instanceValues` de
`deploy/platform/project.yaml`).

Les empreintes de fraîcheur ne dépendent ni du bucket ni du point d'accès : changer
d'instance ne recalcule rien, à condition d'y recopier les données (voir
`deploy/platform/README.md`, « Changer de namespace »).

## Ce qu'Onyxia fournit

Sur le SSP Cloud, les services du namespace se lancent depuis le catalogue Onyxia :

| Service | Chart (dépôt) | Ce que le projet en utilise |
|---|---|---|
| Argo Workflows | `argo-workflows` (`inseefrlab/helm-charts-automation`, enveloppe d'argo-helm) | contrôleur 3.6 lancé avec `--namespaced` ; compte de service `workflow` créé par la release, avec Role et RoleBinding |
| MLflow | `mlflow` (`inseefrlab/helm-charts-automation`) | serveur de suivi, joint par son URL **interne** au cluster |
| PostgreSQL | `postgresql-cnpg` (`inseefrlab/helm-charts-databases`, CloudNativePG) | métadonnées des catalogues DuckLake |
| Superset | `superset` (`inseefrlab/helm-charts-datavisualization`) | dépendance facultative du chart `trade-analysis-dashboard` (0.1.13 = apache/superset 0.13.5, Superset 4.1.1) |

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
- `extraEnvRaw` (variables tirées de clés de secrets, **sans** `tpl` : les noms y sont
  littéraux) ;
- `discovery.*` (connexions importées depuis les Secrets de découverte).

L'enveloppe ajoute l'Ingress du library-chart (`ingress.hostname`, `ingressClassName`).

Des **NetworkPolicies** protègent Argo, MLflow et PostgreSQL : un pod du namespace atteint
MLflow et PostgreSQL, ce qui couvre les tâches du pipeline et le pré-vol.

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
- `Chart.lock` verrouillé sur 0.1.13 (Superset 4.1.1) ;
- condition `superset.enabled`, vraie dans `values-onyxia.yaml` et dans le fragment du
  dépôt plateforme.

Le Superset fait alors partie de la release. Sa configuration est portée par le chart, si
bien qu'**aucun correctif n'est perdu à un redéploiement**. Elle comprend :
- **le fragment Python** `files/superset_serving.py`. Il est monté depuis le ConfigMap
  `<release>-superset-serving` et exécuté à la fin de `superset_config.py` :
  - écouteur `connect` restreint aux connexions `duckdb_engine` ;
  - extensions `ducklake` et `httpfs` ;
  - secret S3 en mémoire ;
  - `ATTACH 'ducklake:postgres:dbname=<catalog.database> …' AS serving (READ_ONLY)` ;
  - `ENABLE_TEMPLATE_PROCESSING`.
- **la lecture par le rôle en lecture seule `trade_reader`** : `PGUSER` et `PGPASSWORD`
  viennent du secret `trade-reader-password` (clés `username`, `password`), seuls `PGHOST`
  et `PGPORT` du secret `trade-postgres-credentials` du pipeline (`superset.superset.extraEnvRaw`) ;
- **les secrets** `global.dashboard.s3Secret` et `credentialsSecret`, exposés en entier
  dans les pods ;
- **des pilotes épinglés** ;
- **la découverte désactivée** : sinon, la connexion PostgreSQL CNPG serait importée dans
  Superset avec ses identifiants ;
- **une base de métadonnées embarquée** nommée `<release>-superset-db`.

Hors Onyxia, ou pour un Superset existant (`superset.enabled: false`), le chart ne fait que
l'import et le ConfigMap. La configuration est alors à reporter une fois dans ce Superset
(voir « Superset existant »).

Dans `trade-analysis-dashboard/files/`, `dashboard/` et `superset_bundle.py` sont des
copies de `superset/vulnerabilites/` et de `tools/superset_bundle.py`
(`tools/sync_chart_files.py`, contrôlé par `tests/test_chart_files.py`) ;
`import_dashboard.py` et `superset_serving.py` sont propres au chart.

## Prérequis

Sous le dépôt plateforme, les bases, les rôles et leurs secrets de mot de passe sont créés
par la plateforme ; les autres secrets sont attendus avant la synchronisation (liste et clés :
`deploy/platform/README.md`). Hors plateforme :

1. **Accès au cluster** : `kubectl` et `helm` (version 3.8 ou plus, pour l'OCI), un rôle
   `admin` sur le namespace. Sur Onyxia, un service VSCode suffit.
2. **Services** :
   - **Onyxia** : lancer Argo Workflows, MLflow (persistance activée) et PostgreSQL depuis
     le catalogue ;
   - **ailleurs** : un contrôleur Argo Workflows, un PostgreSQL et, si le suivi est voulu,
     un serveur MLflow, installés à part.
3. **Secrets**, à créer une fois, jamais versionnés. Aucune valeur ne doit être recopiée
   dans un fichier du dépôt.

```bash
# Clés de l'API UN Comtrade (https://comtradedeveloper.un.org, Profile → subscriptions)
kubectl create secret generic comtrade-api-credentials \
  --from-literal=COMTRADE_FREE_SUBSCRIPTION_KEY='…' \
  --from-literal=COMTRADE_PREMIUM_INSTITUTIONNAL_SUBSCRIPTION_KEY='…'

# Stockage S3 : clés permanentes d'accès au bucket
kubectl create secret generic trade-s3-credentials \
  --from-literal=S3_ACCESS_KEY='…' --from-literal=S3_SECRET_KEY='…'

# PostgreSQL des catalogues DuckLake : compte d'écriture du pipeline
kubectl create secret generic trade-postgres-credentials \
  --from-literal=PGHOST='…' --from-literal=PGPORT='5432' \
  --from-literal=PGUSER='…' --from-literal=PGPASSWORD='…' \
  --from-literal=PGDATABASE='postgres' --from-literal=PGADMINUSER='…'

# PostgreSQL : compte en lecture seule du tableau de bord (rôle trade_reader)
kubectl create secret generic trade-reader-password \
  --from-literal=username='trade_reader' --from-literal=password="$(openssl rand -hex 24)"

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

Le chart ne crée pas le secret de Superset : une clé tirée au hasard au rendu changerait à
chaque synchronisation. Les secrets du backend peuvent encore être créés depuis des valeurs
passées à l'installation (`secrets.create`) : la méthode existe, mais les secrets existants
restent recommandés.

Hors plateforme, le rôle `trade_reader` se crée à la main, avec le mot de passe de son
secret, puis reçoit la lecture de chaque catalogue de service (`serving`, et `demo_serving`
pour la recette) :

```sql
CREATE ROLE trade_reader LOGIN PASSWORD '…';
GRANT CONNECT ON DATABASE serving TO trade_reader;
\c serving
GRANT USAGE ON SCHEMA public TO trade_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO trade_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE <compte d'écriture> IN SCHEMA public GRANT SELECT ON TABLES TO trade_reader;
```

## Installation (cluster sans ArgoCD)

Releases du namespace :

| Environnement | Backend | Frontend |
|---|---|---|
| `cloud` (production) | `trade` | `trade-dashboard` |
| `demo` (recette) | `trade-demo` | `trade-demo-dashboard` |

Les ressources du frontend sont nommées d'après la release (service
`trade-dashboard-superset`, Job `trade-dashboard-dashboard-import`). Les deux backends
partagent le namespace : celui de la recette prend d'autres noms de `WorkflowTemplate` et de
mutex (`workflow.name`, `workflow.runMutex`, comme `deploy/platform/values/pipeline-demo.yaml`).

Depuis le dépôt cloné, les dépendances sont reconstruites (`Chart.lock`) une fois, puis
après chaque changement de chart :

```bash
helm repo add inseefrlab-datavisualization https://inseefrlab.github.io/helm-charts-datavisualization
helm dependency build helm/trade-analysis-pipeline && helm dependency build helm/trade-analysis-dashboard
```

Après une montée de version d'`armature`, recopier ses fichiers dans le chart backend
(script de pré-vol, schéma de valeurs ; la CI contrôle qu'ils sont à jour) :

```bash
uv run armature chart sync helm/trade-analysis-pipeline
```

**Onyxia, production :**

```bash
helm upgrade --install trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-onyxia.yaml \
  --set image.tag=0.1.1 --set env.S3_BUCKET=<bucket>
helm upgrade --install trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-onyxia.yaml \
  --set superset.ingress.hostname=<nom d'hôte>
```

**Onyxia, recette** (environnement `demo`, catalogue `demo_serving`, schéma
`demo_dashboard`, planifications suspendues) :

```bash
helm upgrade --install trade-demo helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-onyxia.yaml -f helm/trade-analysis-pipeline/values-demo.yaml \
  --set workflow.name=trade-pipeline-demo --set workflow.runMutex=trade-pipeline-demo-run \
  --set image.tag=0.1.1 --set env.S3_BUCKET=<bucket> --set preflight.s3Path=s3://<bucket>/trade/demo
helm upgrade --install trade-demo-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-onyxia.yaml -f helm/trade-analysis-dashboard/values-demo.yaml \
  --set superset.ingress.hostname=<nom d'hôte>
```

**Hors Onyxia :**

```bash
helm upgrade --install trade helm/trade-analysis-pipeline \
  -f helm/trade-analysis-pipeline/values-generic.yaml --set mlflow.url=http://mlflow.mlflow:5000 \
  --set env.S3_BUCKET=<bucket> --set env.AWS_S3_ENDPOINT=<point d'accès>
helm upgrade --install trade-dashboard helm/trade-analysis-dashboard \
  -f helm/trade-analysis-dashboard/values-generic.yaml \
  --set dashboardImport.supersetUrl=http://superset.superset:8088 --set catalog.s3Endpoint=<point d'accès>
```

**Depuis le registre OCI**, sans cloner le dépôt : les deux charts applicatifs (la
bibliothèque incluse dans le backend) sont publiés par `.github/workflows/helm.yml` à chaque
étiquette `v*`.

```bash
helm upgrade --install trade oci://ghcr.io/qbolliet/charts/trade-analysis-pipeline \
  --version 0.1.1 -f values-onyxia.yaml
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
| `workflow.name` / `runMutex` | `trade-pipeline` / `trade-pipeline-run` | nom du `WorkflowTemplate` (préfixe des `CronWorkflow`) ; exclusion entre cadences d'un même environnement |
| `workflow.parallelism` | `8` | tâches simultanées |
| `serviceAccount.create` / `.name` | `false` / `workflow` | compte de service des pods |
| `argo.version` | `3.6` (requis sans découverte) | `schedules` ou `schedule` |
| `env.S3_BUCKET` / `env.AWS_S3_ENDPOINT` | valeurs par défaut de la configuration | bucket et point d'accès S3 de l'instance, lus par `trade.env` |
| `env`, `secretEnv` | région et URL S3 de MLflow, jeton de session vide ; clés S3 et Comtrade | autres variables des pods |
| `postgres.existingSecret`, `mlflow.existingSecret`, `mlflow.url` | `trade-postgres-credentials`, `trade-mlflow-credentials`, vide | secrets exposés en entier ; vide = découverte (si `discovery.enabled`), sinon échec pour PostgreSQL |
| `preflight.s3Path` | préfixe `trade` du bucket par défaut | préfixe listé par le pré-vol |

**Frontend** (`trade-analysis-dashboard`) :

| Valeur | Défaut | Rôle |
|---|---|---|
| `platform` | `generic` (`onyxia` dans le préréglage) | préréglages Superset d'Onyxia |
| `global.dashboard.s3Secret` / `credentialsSecret` | `trade-s3-credentials` / `trade-superset-credentials` | secrets **existants** lus par Superset et par l'import |
| `superset.superset.extraEnvRaw` | `PGHOST`/`PGPORT` de `trade-postgres-credentials`, `PGUSER`/`PGPASSWORD` de `trade-reader-password` | compte PostgreSQL de la lecture du catalogue |
| `superset.enabled` | `false` (`true` sur Onyxia) | Superset installé par le chart |
| `superset.ingress.hostname` | vide, **à fournir** sur Onyxia | adresse web de Superset |
| `catalog.database` / `alias` | `serving` / `serving` (`demo_serving` en recette) | base des métadonnées du catalogue de service, nom d'attachement |
| `catalog.s3Endpoint` / `s3Region` | point d'accès par défaut de la configuration, `us-east-1` | stockage des fichiers Parquet |
| `dashboardImport.schema` | vide = `dashboard` (production) ; `demo_dashboard` en recette | schéma lu par les datasets |
| `dashboardImport.defaultYear` | vide = valeur de l'export (2021) | dernière année classée, défaut des filtres |
| `dashboardImport.menuDefaults` | `data` | `data` : menus « Produit à détailler », « Produits des courbes », « Pays des courbes » calculés sur les données après l'import (second import s'ils diffèrent de l'export) ; `export` : valeurs de l'export |
| `dashboardImport.supersetUrl` | service du Superset du chart | URL d'un Superset existant |

## Opérations courantes

**Mettre à jour l'image.** Sous le dépôt plateforme, par une PR qui relève l'étiquette
d'image de l'instance (voir « Version des charts »). Hors plateforme :

```bash
helm upgrade trade helm/trade-analysis-pipeline --reuse-values --set image.tag=0.1.2
```

Seul le `WorkflowTemplate` change ; le frontend, release distincte, n'est pas touché.
**Retour arrière** : `helm rollback trade <révision>` (`helm history trade`).

**Changer le DAG** (nœuds, tags, `machine_type`, `config/base/argo.yml` — dont le cron
`workflow.entry_points.<ep>.schedule` et le chart `workflow.chart` —,
`tracking.SYSTEM_METRICS`) :
1. `uv run kedro trade render-argo` régénère
   `helm/trade-analysis-pipeline/files/dag-<env>.yaml` ;
2. committer ces fichiers ;
3. publier une release, puis la déployer.

La CI échoue si ces fichiers ne correspondent plus au code (`render-argo --check`). C'est
la **source unique** du DAG : argo-kedro le calcule et Helm n'y ajoute que le déploiement.

Le cron du point d'entrée `weekly` répète `runtime.WEEKLY_DAY` (jour cron = `WEEKLY_DAY + 1`
modulo 7 : `WEEKLY_DAY: 5`, samedi, donne `0 2 * * 6`) : changer l'un impose de changer
l'autre, et `uv run kedro trade config-check` refuse leur désaccord.

**Changer le tableau de bord.**
1. Modifier ou exporter `superset/vulnerabilites/` (voir `superset/README.md`).
2. Lancer `uv run python tools/sync_chart_files.py` : le chart lit sa copie dans
   `trade-analysis-dashboard/files/`, et un test échoue tant qu'elle diffère.
3. Publier une release, puis la déployer. L'import « assets » écrase connexion, datasets,
   graphiques et tableau de bord.

**Recette puis production.** Une release se vérifie d'abord sur `demo`, qui ne diffère de
`cloud` que par des valeurs :
- `kedroEnv: demo` : un millésime BACI, catalogues `demo_*` et `demo_serving`, fichiers
  sous `trade/demo/` ;
- noms de `WorkflowTemplate` et de mutex propres ;
- planifications suspendues, exécutions lancées à la main ;
- schéma `demo_dashboard` du tableau de bord.

**Exécution ponctuelle** (rattrapage, forçage ; `trade-pipeline-demo` pour la recette) :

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

**Suspendre ou reprendre les planifications** : sous le dépôt plateforme, par les valeurs
de l'environnement (`schedules.suspend`) ; hors plateforme :

```bash
helm upgrade trade helm/trade-analysis-pipeline --reuse-values --set schedules.suspend=true
```

Éviter `kubectl patch` : Helm ou ArgoCD rétablirait la valeur à la synchronisation suivante.

## Superset existant (`superset.enabled=false`)

Reporter une fois dans le Superset, par ses propres valeurs Helm ou sa configuration :
1. **montage** du ConfigMap `<release>-superset-serving` sur `/app/trade` (pods web, worker
   et init) ;
2. **à la fin de `superset_config.py`** :
   `exec(open("/app/trade/superset_serving.py", encoding="utf-8").read(), globals())` ;
3. **variables d'environnement** : `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` (lecture du
   catalogue, par le rôle `trade_reader`), `S3_ACCESS_KEY` et `S3_SECRET_KEY` ;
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
- les **données** : catalogues DuckLake (bases PostgreSQL `comtrade`, `eurostat`,
  `vulnerabilities`, `serving` et leurs équivalents `demo_*`) et fichiers S3 ;
- les **expériences MLflow** ;
- les **workflows déjà exécutés** (ils expirent selon leur TTL) ;
- les **secrets existants**, et les secrets créés par le chart (`helm.sh/resource-policy:
  keep`) ;
- le **volume de la base de métadonnées de Superset** (PVC
  `data-trade-dashboard-superset-db-0`),
  à supprimer à la main si Superset ne doit pas être réinstallé ;
- les **services partagés** (Argo Workflows, MLflow, PostgreSQL).

## Points de vigilance

- **DuckDB dans Superset.**
  - Le pipeline écrit le catalogue avec DuckDB 2.0.0 ; Superset 4.1.1 (Python 3.10) ne
    peut installer que DuckDB ≤ 1.5. Le `bootstrapScript` épingle `duckdb==1.5.6`.
  - À vérifier sur `demo` : la lecture par Superset d'un catalogue écrit en 2.0.
  - En cas d'échec : passer à une image Superset en Python ≥ 3.11
    (`superset.superset.image.tag`), et épingler `duckdb==2.0.0` dans
    `superset.superset.bootstrapScript`.
- **Nom d'hôte de l'Ingress** : le chart Superset d'Onyxia ne le calcule pas, il est à
  fournir (le dépôt plateforme le compose depuis `host` et le domaine de l'instance).
- **Noms littéraux dans `extraEnvRaw`** : le chart amont ne passe pas cette valeur par
  `tpl`. Un renommage des secrets `trade-postgres-credentials` ou `trade-reader-password`
  se reporte donc dans `superset.superset.extraEnvRaw`.
