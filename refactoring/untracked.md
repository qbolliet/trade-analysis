# Entrées non suivies par git

Relevé du 2026-12-03, établi uniquement à partir des métadonnées du système de fichiers
(nom, type, taille, nombre de fichiers, date de dernière modification) : **aucun contenu n'a
été ouvert ni affiché**. Ces entrées ne figurent pas dans le manifeste du découpage et ne
sont copiées vers aucun nouveau dépôt ; leur sort relève de l'utilisateur.

## Racine du dépôt

Aucun **fichier** non suivi à la racine. Seuls des dossiers non suivis s'y trouvent ; tous
sont ignorés par `.gitignore`, hormis `refactoring/`, créé par ce travail et inscrit au
manifeste.

| Entrée | Type | Taille | Fichiers | Dernière modification | Ignorée |
|---|---|---|---|---|---|
| `.claude/` | dossier | 125 o | 1 | 2026-08-25 22:16 | oui |
| `.mypy_cache/` | dossier | 66,0 Mo | 18 | 2026-10-11 15:19 | oui |
| `.pytest_cache/` | dossier | 138,2 Ko | 5 | 2026-10-15 21:28 | oui |
| `.ruff_cache/` | dossier | 18,8 Ko | 26 | 2026-10-15 21:28 | oui |
| `.venv/` | dossier | 864,9 Mo | 34 577 | 2026-12-03 16:28 | oui |
| `.viz/` | dossier | 2 o | 1 | 2026-10-15 21:08 | oui |
| `__pycache__/` | dossier | 1,6 Ko | 2 | 2026-09-10 15:44 | oui |
| `build/` | dossier | 10,9 Mo | 166 | 2026-10-11 23:23 | oui |
| `logs/` | dossier | 39,4 Mo | 5 | 2026-12-03 16:45 | oui |
| `macroforecast/` | dossier | 1,9 Mo | 59 | 2026-12-03 14:08 | oui (contenu entièrement ignoré) |
| `site/` | dossier | 15,0 Mo | 221 | 2026-10-11 23:23 | oui |

`macroforecast/` porte l'ancien nom du paquet ; il ne contient que des fichiers ignorés.

## Dans des dossiers suivis

Hors caches `__pycache__/` et hors fichiers créés par ce travail :

| Entrée | Fichiers | Taille | Dernière modification | Remarque |
|---|---|---|---|---|
| `docs/configuration.md` | 1 | 80,5 Ko | 2026-10-15 20:56 | page générée par `kedro trade docs-config` (ignorée) |
| `helm/trade-analysis/charts/` | 2 | 611,6 Ko | 2026-12-03 16:27 | archives des charts amont téléchargées pour les références (ignorées) |
| `helm/trade-dashboard/charts/` | 1 | 175,6 Ko | 2026-12-03 16:26 | archive du chart Superset téléchargée pour les références (ignorée) |

## Fichiers cités par l'architecture du découpage et absents

Les fichiers non suivis que l'architecture du découpage mentionnait (`AUDIT_WATERMARKS_AVAL.md`,
`EXTENSION_PARCIMONIE_AVAL.md`, `Trade deployment.md`, `TODO`, des `.tex`,
`sspcloud_access_script.txt`) n'existent plus dans l'arbre de travail. `CLAUDE.md` est
désormais suivi (manifeste : `tradestat`). Les documents retirés du suivi par le commit
`f5f06ec` (`PIPELINE_ARCHITECTURE.md`, `PIPELINE_PROMPTS.md`, `AGREGATION_*.md`,
`AUDIT_WATERMARKS_AVAL.md`, `EXTENSION_PARCIMONIE_AVAL.md`, les `.tex` et
`bibliography.bib`) restent consultables par `git show f5f06ec^:<fichier>`.
