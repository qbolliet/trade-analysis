"""Tags and machine types of the trade pipeline nodes.

The tags have the form ``<family>.<value>``: Kedro only accepts letters,
digits, ``-``, ``_`` and ``.`` in a tag (``:`` is refused when the node is
created). Four families:

* ``experiment.<name>`` — MLflow experiment of the task (exactly one per node);
* ``cadence.<name>`` — scheduled entry point running the node, filtered by the
  pipeline registry into the ``daily`` and ``weekly`` pipelines, which
  ``config/base/argo.yml`` schedules (``workflow.entry_points``);
* ``mutex.<name>`` — Argo mutex shared by the nodes that must never run
  concurrently, even across workflow executions;
* ``onexit`` — exit handler of the workflow (the DuckLake maintenance).

The machine types are defined in ``config/base/argo.yml``
(``workflow.machine_types``).
"""

# Expériences MLflow des tâches, préfixées par l'ordre du flux de données
EXPERIMENT_DOWNLOADS = "experiment.trade-01-downloads"
EXPERIMENT_BACI = "experiment.trade-02-baci"
EXPERIMENT_VULNERABILITIES = "experiment.trade-03-vulnerabilities"
EXPERIMENT_SERVING = "experiment.trade-04-serving"
EXPERIMENT_MAINTENANCE = "experiment.trade-00-maintenance"

# Cadences d'exécution du projet : un tag par point d'entrée planifié
CADENCE_DAILY = "cadence.daily"
CADENCE_WEEKLY = "cadence.weekly"

# Sections critiques : publication du service et maintenance DuckLake
MUTEX_SERVING = "mutex.trade-serving"
MUTEX_MAINTENANCE = "mutex.trade-maintenance"

# Types de machine des tâches (définis dans la configuration d'ordonnancement)
IO_SMALL = "io-small"
DOWNLOAD = "download"
COMPUTE_MEDIUM = "compute-medium"
BACI_LARGE = "baci-large"
SYNTHESIS_CPU = "synthesis-cpu"
