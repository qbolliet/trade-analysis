# Déclaration de trade-analysis dans le dépôt plateforme

Ce dossier est un **fragment à reporter** dans le dépôt plateforme. Aucun outil du projet
ne l'applique. Il décrit ce que le backend (pipeline Kedro ordonnancé par Argo Workflows)
et le frontend (Superset) attendent du cluster.

Les noms des ressources sont ceux de la production actuelle :

- namespace `user-qbollietdgddi` ;
- release `trade` ;
- secrets existants ;
- bases des catalogues DuckLake.

L'adoption par ArgoCD ne renomme donc rien côté backend.

| Fichier | Destination dans le dépôt plateforme | Rôle |
|---|---|---|
| `application-pipeline.yaml` | `apps/trade-analysis/application-pipeline.yaml` | Application ArgoCD du backend : chart OCI `trade-analysis-pipeline`, `releaseName: trade`, valeurs `$values` |
| `application-dashboard.yaml` | `apps/trade-analysis/application-dashboard.yaml` | Application ArgoCD du frontend : chart OCI `trade-analysis-dashboard`, même release |
| `values-pipeline-cloud.yaml`, `values-pipeline-demo.yaml` | `apps/trade-analysis/` | valeurs du backend par environnement : environnement Kedro, version d'Argo, secrets, découverte désactivée |
| `values-dashboard-cloud.yaml`, `values-dashboard-demo.yaml` | `apps/trade-analysis/` | valeurs du frontend par environnement : nom d'hôte, schéma de service du tableau de bord |
| `external-secrets.yaml` | `apps/trade-analysis/external-secrets.yaml` | secrets alimentés par le coffre |
| `databases.yaml` | `postgres/databases/trade-analysis.yaml` | une base CloudNativePG par catalogue DuckLake (migration des services) |
| `roles.yaml` | fusionné dans `spec.managed.roles` du Cluster partagé | rôle d'écriture, rôle de lecture du frontend (migration des services) |

Chaque fichier de valeurs rend exactement les mêmes ressources que les préréglages
`values-onyxia.yaml` (et `values-demo.yaml`) des charts. Contrôle sans cluster, depuis la
racine du dépôt du projet, une fois les dépendances des charts téléchargées :

```bash
helm template trade helm/trade-analysis-pipeline -n user-qbollietdgddi -f deploy/platform/values-pipeline-cloud.yaml
helm template trade helm/trade-analysis-dashboard -n user-qbollietdgddi -f deploy/platform/values-dashboard-cloud.yaml
```

## Environnements

`cloud` (production) et `demo` (périmètre de présentation) partagent les noms des
ressources. **Un seul des deux est déployé dans un namespace.** Pour passer de l'un à
l'autre, les deux Applications désignent les fichiers `-demo` au lieu des fichiers
`-cloud`. En `demo` :

- les planifications sont suspendues ;
- le tableau de bord lit le schéma `demo_dashboard`.

## Secrets attendus

| Secret | Clés | Lu par |
|---|---|---|
| `trade-postgres-credentials` | `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, `PGADMINUSER` | backend (`postgres.existingSecret`), frontend (lecture du catalogue de service) |
| `trade-s3-credentials` | `S3_ACCESS_KEY`, `S3_SECRET_KEY` | backend (`secretEnv`), frontend |
| `trade-mlflow-credentials` | `MLFLOW_TRACKING_URI` (et identifiants du serveur s'il en demande) | backend (`mlflow.existingSecret`) |
| `comtrade-api-credentials` | `COMTRADE_FREE_SUBSCRIPTION_KEY`, `COMTRADE_PREMIUM_INSTITUTIONNAL_SUBSCRIPTION_KEY` | backend (`secretEnv`) |
| `trade-superset-credentials` | `SUPERSET_SECRET_KEY`, `ADMIN_USERNAME`, `ADMIN_PASSWORD`, `DB_PASS` | frontend |

`comtrade-api-credentials` garde le nom du secret existant, hors préfixe `trade-`.

Aucune valeur n'est versionnée. Avant chaque synchronisation, le contrôle de pré-vol du
backend (hook `PreSync`) vérifie la présence des secrets, sans jamais en afficher les
valeurs.

## Ressources partagées

Ressources du backend :

- compte de service `workflow` ;
- WorkflowTemplate `trade-pipeline` ;
- CronWorkflow `trade-pipeline-daily` et `trade-pipeline-weekly`.

Stockage et suivi :

- préfixe `s3://qbollietdgddi/trade/` ;
- expériences MLflow `trade-*`.

Bases :

- bases `comtrade`, `eurostat`, `vulnerabilities` et `serving` ;
- rôles `trade_writer` et `trade_reader` (lecture du catalogue de service).

## Bascule et promotion d'une version

1. La synchronisation reste manuelle jusqu'à la bascule. ArgoCD adopte alors les
   ressources de la release Helm actuelle, sous contrôle. On active `automated` ensuite.
2. Le tag `v<version>` du projet publie l'image et les charts à la même version.
3. Une PR du dépôt plateforme change `targetRevision` dans les Applications, et `image.tag`
   dans les valeurs du backend.
4. Pour revenir en arrière : `git revert` de la PR.
