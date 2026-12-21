"""Project commands of the trade pipeline, exposed by Kedro as ``kedro trade …``.

The commands are built by :func:`armature.kedro.cli.make_cli` from the
declarations of the project:

* ``config-check`` compares the catalog to the tables and registries the
  parameters designate (:func:`trade_analysis.config_check.expected_datasets`),
  then checks that the weekly cron of ``argo.yml`` runs on
  ``runtime.WEEKLY_DAY`` and that the datasets of ``serving.DATASETS`` are well
  declared;
* ``methodology`` checks or updates the methodological lock
  (:data:`trade_analysis.methodology.LOCK`);
* ``invalidate-freshness`` invalidates fingerprints of the steps declared in
  :data:`trade_analysis.invalidation.INVALIDATION`;
* ``api-fragment [--env <env>] [--check]`` writes, or checks, the blocks of
  ``deploy/platform/project.yaml`` that expose the serving catalog of each
  environment to the read API of the platform
  (:data:`trade_analysis.exposure.EXPOSURE`);
* ``run``, ``render-argo`` and ``docs-config`` need no declaration.

Kedro's ``find_run_command`` looks for a ``run`` attribute in this module to
execute ``python -m trade_analysis``, hence the import of the ``run`` command.
"""
# Importation des modules
# Commande `run` importée ici : `find_run_command` de Kedro la cherche dans ce module pour
# exécuter `python -m trade_analysis`
from armature.kedro.cli import make_cli, run  # noqa: F401
from trade_analysis.config_check import expected_datasets, serving_dataset_errors, weekly_schedule_mismatches
from trade_analysis.exposure import EXPOSURE
from trade_analysis.invalidation import INVALIDATION
from trade_analysis.methodology import LOCK

# Groupe des commandes projet (chargé par Kedro) : `kedro trade …`
cli = make_cli(
    "trade",
    expected_datasets=expected_datasets,
    extra_checks=(weekly_schedule_mismatches, serving_dataset_errors),
    lock=LOCK,
    invalidation=INVALIDATION,
    api_exposure=EXPOSURE,
)
