"""Project commands of the trade pipeline, exposed by Kedro as ``kedro trade …``.

The commands are built by :func:`armature.kedro.cli.make_cli` from the
declarations of the project:

* ``config-check`` compares the catalog to the tables and registries the
  parameters designate (:func:`kedro_pipeline.config_check.expected_datasets`),
  then checks that the weekly cron of ``argo.yml`` runs on
  ``runtime.WEEKLY_DAY``;
* ``methodology`` checks or updates the methodological lock
  (:data:`kedro_pipeline.methodology.LOCK`);
* ``invalidate-freshness`` invalidates fingerprints of the steps declared in
  :data:`kedro_pipeline.invalidation.INVALIDATION`;
* ``run``, ``render-argo`` and ``docs-config`` need no declaration.

Kedro's ``find_run_command`` looks for a ``run`` attribute in this module to
execute ``python -m kedro_pipeline``, hence the import of the ``run`` command.
"""
# Importation des modules
# Commande `run` importée ici : `find_run_command` de Kedro la cherche dans ce module pour
# exécuter `python -m kedro_pipeline`
from armature.kedro.cli import make_cli, run  # noqa: F401
from kedro_pipeline.config_check import expected_datasets, weekly_schedule_mismatches
from kedro_pipeline.invalidation import INVALIDATION
from kedro_pipeline.methodology import LOCK

# Groupe des commandes projet (chargé par Kedro) : `kedro trade …`
cli = make_cli(
    "trade",
    expected_datasets=expected_datasets,
    extra_checks=(weekly_schedule_mismatches,),
    lock=LOCK,
    invalidation=INVALIDATION,
)
