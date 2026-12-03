# Rapport de couplage du découpage

Produit par `uv run python refactoring/check_manifest.py --write-report` à partir de
`refactoring/split-manifest.yml` et de l'analyse statique des imports. Ne pas éditer.

Règles : un fichier destiné au socle `armature` n'importe aucun fichier destiné au
projet, à `tradestat` ou non migré ; un fichier destiné à `tradestat` n'importe ni
`kedro*`, ni `mlflow`, ni `argo_kedro`, ni `kedro_pipeline`, ni `scripts`, ni aucun fichier
destiné ailleurs qu'à `tradestat`. Chaque couplage est attribué à la première étape, à
partir de R-02, qui déplace ou scinde le fichier importateur ou le fichier importé.

Total : 40 couplage(s) à supprimer, 157 couplage(s) informatif(s).

## R-02 — frontière de la méthodologie (suivi d'exécution, verrou méthodologique)

16 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `kedro_pipeline/io/tracking.py:39` (armature) | `tradestat.tracking:NULL_TRACKER` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/io/tracking.py:39` (armature) | `tradestat.tracking:RunTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/io/tracking.py:40` (armature) | `tradestat.tracking.base:MetricSeries` | `tradestat/tracking/base.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/io/tracking.py:330` (armature) | `tradestat.tracking:figures` | `tradestat/tracking/figures.py` (project) | armature must not import project code |
| `kedro_pipeline/pipelines/_common.py:44` (armature) | `tradestat.tracking:RunTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/steps/downloads.py:61` (armature) | `tradestat.tracking:RunTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/steps/maintenance.py:44` (armature) | `tradestat.tracking:RunTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/steps/result.py:29` (armature) | `tradestat.tracking:NULL_TRACKER` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `kedro_pipeline/steps/result.py:29` (armature) | `tradestat.tracking:RunTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `tests/test_baci_passes.py:26` (tradestat) | `tradestat.tracking:CapturingTracker` | `tradestat/tracking/__init__.py` (armature) | tradestat must not import armature code |
| `tests/tracking/test_active_run_tracking.py:25` (armature) | `tradestat.tracking:NULL_TRACKER` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `tests/tracking/test_base_tracking.py:10` (armature) | `tradestat.tracking:NullTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `tests/tracking/test_publish_run_report.py:17` (armature) | `tradestat.tracking:NullTracker` | `tradestat/tracking/__init__.py` (tradestat) | armature must not import tradestat code |
| `tradestat/tracking/mlflow.py:15` (armature) | `tradestat.tracking.base:MetricSeries` | `tradestat/tracking/base.py` (tradestat) | armature must not import tradestat code |
| `tradestat/tracking/mlflow.py:15` (armature) | `tradestat.tracking.base:NULL_TRACKER` | `tradestat/tracking/base.py` (tradestat) | armature must not import tradestat code |
| `tradestat/tracking/mlflow.py:15` (armature) | `tradestat.tracking.base:RunTracker` | `tradestat/tracking/base.py` (tradestat) | armature must not import tradestat code |

## R-03 — socle 1/3 (DuckLake, fraîcheur, curseurs, service, maintenance, résultat d'étape)

1 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `kedro_pipeline/io/mlflow_datasets.py:33` (armature) | `kedro_pipeline.io.tracking:vintage_step` | `kedro_pipeline/io/tracking.py` (project) | armature must not import project code |

## R-04 — socle 2/3 (intégration Kedro, MLflow, Argo, commandes d'administration)

18 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `kedro_pipeline/cli.py:115` (armature) | `kedro_pipeline.config_check:expected_datasets` | `kedro_pipeline/config_check.py` (project) | armature must not import project code |
| `kedro_pipeline/config.py:427` (armature) | `kedro_pipeline.settings:CONFIG_LOADER_ARGS` | `kedro_pipeline/settings.py` (project) | armature must not import project code |
| `kedro_pipeline/config.py:444` (armature) | `kedro_pipeline.settings:CONF_SOURCE` | `kedro_pipeline/settings.py` (project) | armature must not import project code |
| `kedro_pipeline/config.py:456` (armature) | `kedro_pipeline.settings:CONFIG_LOADER_ARGS` | `kedro_pipeline/settings.py` (project) | armature must not import project code |
| `kedro_pipeline/config_check.py:173` (armature) | `kedro_pipeline.io.datasets:ConcordanceCacheDataset` | `kedro_pipeline/io/datasets.py` (project) | armature must not import project code |
| `kedro_pipeline/deploy/render.py:596` (armature) | `kedro_pipeline.pipeline_registry:register_pipelines` | `kedro_pipeline/pipeline_registry.py` (project) | armature must not import project code |
| `kedro_pipeline/steps/serving.py:41` (armature) | `kedro_pipeline.config:nomenclature_macros_sql` | `kedro_pipeline/config.py` (project) | armature must not import project code |
| `tests/deploy/test_run_command.py:18` (armature) | `kedro_pipeline:cli` | `kedro_pipeline/cli.py` (project) | armature must not import project code |
| `tests/pipeline/test_node_plumbing.py:15` (armature) | `kedro_pipeline.io.datasets:ConcordanceCache` | `kedro_pipeline/io/datasets.py` (project) | armature must not import project code |
| `tests/pipeline/test_node_plumbing.py:15` (armature) | `kedro_pipeline.io.datasets:ConcordanceCacheDataset` | `kedro_pipeline/io/datasets.py` (project) | armature must not import project code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:STEPS` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:build_registry` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:build_scope` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:main` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:resolve_names` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:23` (armature) | `scripts.invalidate_freshness:step_names` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:127` (armature) | `scripts.compute_synthetic_scores:context_registry` | `scripts/compute_synthetic_scores.py` (not-migrated) | armature must not import not-migrated code |
| `tests/test_invalidate_freshness.py:137` (armature) | `scripts.invalidate_freshness:configured_methods` | `scripts/invalidate_freshness.py` (not-migrated) | armature must not import not-migrated code |

## R-05 — socle 3/3 (étapes génériques de téléchargement et de publication)

4 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `kedro_pipeline/steps/downloads.py:57` (armature) | `kedro_pipeline.io.registry_views:DownloadRegistryView` | `kedro_pipeline/io/registry_views.py` (project) | armature must not import project code |
| `kedro_pipeline/steps/downloads.py:58` (armature) | `kedro_pipeline.steps.coverage:audit_coverage` | `kedro_pipeline/steps/coverage.py` (project) | armature must not import project code |
| `kedro_pipeline/steps/downloads.py:59` (armature) | `kedro_pipeline.steps.reference:publish_reference` | `kedro_pipeline/steps/reference.py` (project) | armature must not import project code |
| `kedro_pipeline/steps/serving.py:44` (armature) | `kedro_pipeline.steps.reference:REFERENCE_COLUMNS` | `kedro_pipeline/steps/reference.py` (project) | armature must not import project code |

## Autres (création des dépôts, nettoyage final)

1 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `tests/vulnerabilities/test_partner_vintages.py:29` (tradestat) | `scripts.compute_trade_vulnerabilities:nomenclature_config` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | tradestat must not import scripts |

## Informatif — projet → code non migré

Fichiers du projet qui importent du code laissé dans l'état d'avant le découpage
(monde fictif, scripts) : à réécrire ou retirer à la création du dépôt du projet.

157 couplage(s).

| Fichier:ligne | Import | Cible | Règle |
|---|---|---|---|
| `tests/pipeline/fakes.py:33` (project) | `kedro_pipeline.synthetic.comext:ComextConfig` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:33` (project) | `kedro_pipeline.synthetic.comext:ComextTemplate` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:33` (project) | `kedro_pipeline.synthetic.comext:build_comext` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:34` (project) | `kedro_pipeline.synthetic.comtrade:CountryReference` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:34` (project) | `kedro_pipeline.synthetic.comtrade:ReportingConfig` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:34` (project) | `kedro_pipeline.synthetic.comtrade:SyntheticComtradeClient` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:39` (project) | `kedro_pipeline.synthetic.world:SyntheticWorld` | `kedro_pipeline/synthetic/world.py` (not-migrated) | project imports code that is not migrated |
| `tests/pipeline/fakes.py:39` (project) | `kedro_pipeline.synthetic.world:WorldConfig` | `kedro_pipeline/synthetic/world.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:23` (project) | `scripts.download_comtrade:build_split_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:_read_comtrade_fact_table` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:_share_min` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:completeness_by_year` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:eligible_years` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:is_provisional_scope` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_completeness.py:24` (project) | `scripts.process_baci_hs:resolve_target_start_years` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:baci_requested` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:baci_unit` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:compute_fit_id` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:requested_targets` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:select_targets` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_baci_steps.py:35` (project) | `scripts.process_baci_hs:with_year_written` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_config_profiles.py:75` (project) | `scripts.process_baci_hs:resolve_target_start_years` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_download_ordering.py:16` (project) | `scripts.download_comtrade:build_split_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_download_ordering.py:16` (project) | `scripts.download_comtrade:cap_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_download_ordering.py:16` (project) | `scripts.download_comtrade:plan_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_download_ordering.py:16` (project) | `scripts.download_comtrade:resolve_periods` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_download_ordering.py:22` (project) | `scripts.download_eurostat_comext:build_split_queries` | `scripts/download_eurostat_comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:34` (project) | `scripts.compute_network_vulnerabilities:network_registry` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:34` (project) | `scripts.compute_network_vulnerabilities:network_requested` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:34` (project) | `scripts.compute_network_vulnerabilities:network_upstream` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:34` (project) | `scripts.compute_network_vulnerabilities:plan_network_units` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:historical_requested` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:historical_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:partner_classification` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:partner_registry` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:partner_requested` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:partner_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:plan_partner_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:40` (project) | `scripts.compute_trade_vulnerabilities:record_computed_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:baci_registry` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:baci_requested` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:baci_unit` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:completed_entry` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:compute_fit_id` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:plan_baci_vintages` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:started_entry` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:vintage_mark` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_freshness_steps.py:50` (project) | `scripts.process_baci_hs:vintage_scopes` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_kedro_parameters.py:128` (project) | `scripts.compute_synthetic_scores:load_synthesis_config` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_kedro_parameters.py:129` (project) | `scripts.download_comtrade:load_config` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_kedro_parameters.py:129` (project) | `scripts.download_comtrade:load_runtime_config` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_kedro_parameters.py:130` (project) | `scripts.process_baci_hs:load_baci_config` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_kedro_parameters.py:153` (project) | `scripts._run_report:load_tracking_config` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_publish_serving_script.py:28` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_publish_serving_script.py:39` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_publish_serving_script.py:51` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_publish_serving_script.py:61` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence.py:21` (project) | `scripts.compute_synthesis_coherence:_aggregate_reports` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence.py:21` (project) | `scripts.compute_synthesis_coherence:_sql_literal` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence.py:21` (project) | `scripts.compute_synthesis_coherence:build_scores_query` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence.py:21` (project) | `scripts.compute_synthesis_coherence:coherence_config_from_params` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence.py:21` (project) | `scripts.compute_synthesis_coherence:distinct_contexts` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence_e2e.py:22` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence_e2e.py:22` (project) | `scripts.compute_synthetic_scores:run_from_connections` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_coherence_e2e.py:26` (project) | `scripts.compute_synthesis_coherence:run_from_connections` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_network_parallel_e2e.py:27` (project) | `scripts.compute_network_vulnerabilities:VintageTask` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_network_parallel_e2e.py:27` (project) | `scripts.compute_network_vulnerabilities:annotate_network_in_force` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_network_parallel_e2e.py:27` (project) | `scripts.compute_network_vulnerabilities:compute_vintage_task` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:26` (project) | `scripts.compute_trade_vulnerabilities:partner_registry` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:26` (project) | `scripts.compute_trade_vulnerabilities:partner_requested` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:26` (project) | `scripts.compute_trade_vulnerabilities:partner_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:26` (project) | `scripts.compute_trade_vulnerabilities:run_partner_step` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:239` (project) | `scripts.compute_trade_vulnerabilities:historical_conversions` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:239` (project) | `scripts.compute_trade_vulnerabilities:historical_requested` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_partners_e2e.py:239` (project) | `scripts.compute_trade_vulnerabilities:historical_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:19` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:19` (project) | `scripts.compute_synthetic_scores:load_synthesis_flows` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:19` (project) | `scripts.compute_synthetic_scores:synthesis_config_from_params` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:19` (project) | `scripts.compute_synthetic_scores:synthesis_requested` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:19` (project) | `scripts.compute_synthetic_scores:validate_flow_context` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis.py:243` (project) | `scripts.compute_synthetic_scores:read_source_metrics` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_e2e.py:20` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_e2e.py:20` (project) | `scripts.compute_synthetic_scores:run_from_connections` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_e2e.py:217` (project) | `scripts.compute_synthetic_scores:read_source_metrics` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_e2e.py:321` (project) | `scripts.compute_synthetic_scores:read_source_metrics` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:37` (project) | `scripts.compute_synthesis_coherence:coherence_requested` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:37` (project) | `scripts.compute_synthesis_coherence:run_incremental_coherence` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:IncrementalSettings` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:context_registry` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:read_source_metrics` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:run_incremental_synthesis` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_incremental_e2e.py:41` (project) | `scripts.compute_synthetic_scores:synthesis_context_requested` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:40` (project) | `scripts.compute_synthesis_coherence:coherence_requested` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:40` (project) | `scripts.compute_synthesis_coherence:run_incremental_coherence` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:44` (project) | `scripts.compute_synthetic_scores:IncrementalSettings` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:44` (project) | `scripts.compute_synthetic_scores:context_registry` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:44` (project) | `scripts.compute_synthetic_scores:run_incremental_synthesis` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_scripts_synthesis_parallel_e2e.py:44` (project) | `scripts.compute_synthetic_scores:synthesis_context_requested` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_statflows_options.py:21` (project) | `scripts.download_comtrade:registry_shard_key` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_statflows_options.py:22` (project) | `scripts.download_eurostat_comext:registry_shard_key` | `scripts/download_eurostat_comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:CONSENSUS_FINGERPRINT` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:INPUTS_FINGERPRINT` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:build_contexts_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:build_scores_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:cadence_check_requested` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:context_entry` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:context_registry` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:context_unit` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:expand_synthesis_names` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:incremental_settings` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:method_fingerprint_params` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:plan_methods` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:plan_pending_contexts` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:replacement_predicate` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:select_contexts` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:skipped_by_cadence` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/test_synthesis_planning.py:26` (project) | `scripts.compute_synthetic_scores:synthesis_context_requested` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:23` (project) | `scripts._run_report:flow_run_metrics` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:33` (project) | `scripts.compute_network_vulnerabilities` | `scripts/compute_network_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:34` (project) | `scripts.compute_synthesis_coherence` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:35` (project) | `scripts.compute_synthetic_scores` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:36` (project) | `scripts.compute_trade_vulnerabilities` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:37` (project) | `scripts.download_comtrade` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:38` (project) | `scripts.download_eurostat_comext` | `scripts/download_eurostat_comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:39` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:175` (project) | `kedro_pipeline.synthetic.comtrade:ReportingConfig` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:175` (project) | `kedro_pipeline.synthetic.comtrade:SyntheticComtradeClient` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:177` (project) | `scripts.download_comtrade:build_split_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:178` (project) | `scripts.process_baci_hs:_read_comtrade_fact_table` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:178` (project) | `scripts.process_baci_hs:coverage_metrics` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:258` (project) | `kedro_pipeline.synthetic.comext:ComextConfig` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:258` (project) | `kedro_pipeline.synthetic.comext:ComextTemplate` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:258` (project) | `kedro_pipeline.synthetic.comext:build_comext` | `kedro_pipeline/synthetic/comext.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:305` (project) | `scripts.compute_synthetic_scores:build_source_query` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:328` (project) | `scripts.compute_synthesis_coherence:run_from_connections` | `scripts/compute_synthesis_coherence.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:329` (project) | `scripts.compute_synthetic_scores:run_from_connections` | `scripts/compute_synthetic_scores.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_checks_target_emitted_metrics.py:330` (project) | `scripts._run_report:RunScope` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_process_baci_hs_e2e.py:57` (project) | `kedro_pipeline.synthetic.comtrade:ReportingConfig` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_process_baci_hs_e2e.py:57` (project) | `kedro_pipeline.synthetic.comtrade:SyntheticComtradeClient` | `kedro_pipeline/synthetic/comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_process_baci_hs_e2e.py:58` (project) | `scripts.download_comtrade:build_split_queries` | `scripts/download_comtrade.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_process_baci_hs_e2e.py:60` (project) | `scripts.process_baci_hs` | `scripts/process_baci_hs.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_publish_run_report.py:19` (project) | `scripts._run_report:RunScope` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_publish_run_report.py:19` (project) | `scripts._run_report:guarded_run` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_publish_run_report.py:19` (project) | `scripts._run_report:load_tracking_config` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_publish_run_report.py:19` (project) | `scripts._run_report:run_name` | `scripts/_run_report.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_scripts_report_e2e.py:30` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_scripts_report_e2e.py:48` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_scripts_report_e2e.py:69` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/tracking/test_scripts_report_e2e.py:87` (project) | `scripts.publish_serving` | `scripts/publish_serving.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:annotate_nomenclature` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:historical_conversions` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:historical_requested` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:historical_units` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:nomenclature_config` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
| `tests/vulnerabilities/test_partner_vintages.py:29` (project) | `scripts.compute_trade_vulnerabilities:prepare_vintage_flows` | `scripts/compute_trade_vulnerabilities.py` (not-migrated) | project imports code that is not migrated |
