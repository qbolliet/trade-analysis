# Déclaration de trade-analysis à un dépôt plateforme

Ce dossier déclare le projet à un dépôt plateforme réconcilié par ArgoCD (contrat de projet,
version 1). Il se copie **sans modification** dans `projects/trade-analysis/` de ce dépôt. Le
projet s'active ensuite dans le fichier d'instance (`projects.trade-analysis.environments`).

| Fichier | Contenu |
|---|---|
| `project.yaml` | composants `pipeline` (chart `trade-analysis-pipeline`) et `dashboard` (chart `trade-analysis-dashboard`, Superset), environnements `cloud` et `demo`, bases, rôles et secrets attendus |
| `values/pipeline.yaml`, `values/dashboard.yaml` | valeurs communes aux deux environnements |
| `values/pipeline-cloud.yaml`, `values/pipeline-demo.yaml` | environnement Kedro, noms propres à la recette, planifications suspendues en recette |
| `values/dashboard-demo.yaml` | catalogue de service et schéma de la recette, dernière année classée de son périmètre |

Aucune valeur d'instance n'y figure : l'image, la version d'Argo, le compte de service, le
bucket, le point d'accès et la région S3, la classe d'Ingress et le nom d'hôte arrivent par les
variables `${…}` des `instanceValues`, que la plateforme remplace. Le bucket et le point d'accès
parviennent aux pods par les variables `S3_BUCKET` et `AWS_S3_ENDPOINT`, que la configuration
Kedro lit au démarrage : l'image ne contient ni bucket ni namespace.

Contrôle, aussi lancé par la CI du projet (`tests/deploy/`) :

```bash
uv run armature platform check
```

## Environnements

Les deux environnements cohabitent dans le namespace de l'instance, avec des noms distincts.

| | `cloud` (production) | `demo` (recette permanente) |
|---|---|---|
| Releases | `trade`, `trade-dashboard` | `trade-demo`, `trade-demo-dashboard` |
| Nom d'hôte | `trade` | `trade-demo` |
| WorkflowTemplate, mutex | `trade-pipeline`, `trade-pipeline-run` | `trade-pipeline-demo`, `trade-pipeline-demo-run` |
| Bases | `comtrade`, `eurostat`, `vulnerabilities`, `serving` | `demo_comtrade`, `demo_eurostat`, `demo_vulnerabilities`, `demo_serving` |
| Données S3 | `trade/` du bucket, hors `trade/demo/` | `trade/demo/` |
| Planifications | actives | suspendues : la recette se lance à la main |

`demo` porte un périmètre réduit de données réelles (BACI HS2017, une centaine de produits,
Comtrade à partir de 2015). Il sert à recetter chaque version importante avant la production. Il
ne partage avec elle aucune base, aucun registre ni aucun préfixe S3. Son tableau de bord lit son
propre catalogue de service, `demo_serving`. Les fichiers CEPII d'entrée y sont une copie de
ceux de la production, déposée une fois sous `trade/demo/datasets/cepii/`.

## Exposition à l'API de lecture

Chaque environnement expose son catalogue de service à l'API de lecture de la plateforme, dans
son propre bloc `api` de `project.yaml` : `serving` pour `cloud`, `demo_serving` pour `demo`. Les
blocs sont générés, entre des marqueurs nommés d'après l'environnement, et se contrôlent en CI :

```bash
uv run kedro trade api-fragment            # réécrit les blocs de cloud et de demo
uv run kedro trade api-fragment --check    # échoue si un bloc est périmé
```

Chaque bloc liste les jeux de `serving.DATASETS` et nomme `trade-reader-password`, le mot de passe
du rôle `trade_reader` : l'API ne reçoit jamais le compte d'écriture. Après un nouveau jeu,
relancer la commande, puis recopier ce dossier dans le dépôt plateforme.

## Bases et rôles

Une base PostgreSQL par catalogue DuckLake, propriété du rôle `trade_writer`. Le rôle
`trade_reader` lit les catalogues de service (`serving`, `demo_serving`) : c'est le compte de
Superset et de l'API de lecture. Quand la plateforme ne déploie pas PostgreSQL elle-même, elle ne crée ni les bases ni
les rôles : la liste de `project.yaml` dit ce qu'il faut créer à la main, droits de lecture de
`trade_reader` sur les deux bases de service compris.

## Secrets attendus

| Secret | Clés | Lu par |
|---|---|---|
| `trade-postgres-credentials` | `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, `PGADMINUSER` | pipeline (`postgres.existingSecret`) ; tableau de bord : `PGHOST` et `PGPORT` seulement |
| `trade-writer-password`, `trade-reader-password` | `username`, `password` | mots de passe des rôles, tenus par l'opérateur PostgreSQL ; `trade-reader-password` est lu par Superset |
| `trade-s3-credentials` | `S3_ACCESS_KEY`, `S3_SECRET_KEY` | pipeline (`secretEnv`), Superset |
| `trade-mlflow-credentials` | `MLFLOW_TRACKING_URI`, `MLFLOW_TRACKING_USERNAME`, `MLFLOW_TRACKING_PASSWORD` | pipeline (`mlflow.existingSecret`) |
| `comtrade-api-credentials` | `COMTRADE_FREE_SUBSCRIPTION_KEY`, `COMTRADE_PREMIUM_INSTITUTIONNAL_SUBSCRIPTION_KEY` | pipeline (`secretEnv`) |
| `trade-superset-credentials` | `SUPERSET_SECRET_KEY`, `ADMIN_USERNAME`, `ADMIN_PASSWORD`, `DB_PASS` | Superset, Job d'import |

`comtrade-api-credentials` porte le nom fixé par le portail Comtrade, hors préfixe `trade-`.
Aucune valeur n'est versionnée. Avant chaque synchronisation, le contrôle de pré-vol du
pipeline (hook `PreSync`) vérifie la présence des secrets sans jamais en afficher une valeur.

## Ressources partagées

Toutes sont préfixées par `trade` :

- releases et ressources Argo du tableau ci-dessus ;
- préfixe `trade/` du bucket de l'instance ;
- expériences MLflow `trade-*`, communes aux deux environnements : les runs portent le tag
  `kedro_env`.

Le compte de service `workflow` est fourni par le service Argo Workflows. Les bases `comtrade`,
`eurostat`, `vulnerabilities` et `serving` gardent leur nom historique, sans préfixe.

## Publier une version

1. release-please tient une PR de release : la version du projet y monte dans `pyproject.toml`,
   dans les deux `Chart.yaml` et dans les versions de charts de `project.yaml`. Sa fusion crée
   l'étiquette `v<version>`.
2. L'étiquette publie l'image `trade-analysis:<version>` et les deux charts
   `trade-analysis-pipeline` et `trade-analysis-dashboard` à la même version, dans les
   registres du projet (`.github/workflows/image.yml` et `helm.yml`).
3. **Une release = une PR dans le dépôt plateforme.** Elle recopie ce dossier dans
   `projects/trade-analysis/` et change `imageTag` dans le fichier d'instance : d'abord pour
   `demo`, où la recette se lance à la main, puis pour `cloud`.
4. ArgoCD synchronise, à la main : pré-vol, puis WorkflowTemplate, CronWorkflow et tableau de
   bord. Pour revenir en arrière, `git revert` de la PR.

## Changer de namespace ou d'instance

Le namespace, le domaine, le bucket et les registres ne sont écrits que dans le fichier
d'instance du dépôt plateforme. Changer de namespace se fait en trois temps :

1. modifier ce fichier ;
2. recréer les secrets ci-dessus dans le nouveau namespace ;
3. déplacer les données : dump des bases PostgreSQL et copie du préfixe `trade/` du bucket.
   On peut aussi repartir de zéro. Un catalogue DuckLake garde l'emplacement de ses fichiers :
   changer de bucket sans copier les données fait échouer les runs.

Les empreintes de fraîcheur ne dépendent ni du bucket ni du point d'accès : une fois les
données copiées, rien n'est recalculé.
