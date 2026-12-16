"""Pytest setup for the DAG integrity tests."""

from __future__ import annotations

import os

# Set before anything imports Airflow, which reads its configuration once.
# Airflow's own example DAGs would otherwise be loaded next to ours.
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
# SparkNotebookOperator refuses to build a task without the platform's Spark image,
# which the platform sets on its Airflow pods. Any value will do to parse the DAGs.
os.environ.setdefault("DATAPROCESSING_IMAGE", "registry.invalid/dataprocessing:test")
# The operator resolves its notebook repository through the git_default connection when
# the DAG is parsed; the platform defines it. A placeholder without credentials suffices.
os.environ.setdefault(
    "AIRFLOW_CONN_GIT_DEFAULT", '{"conn_type": "git", "host": "https://git.example.invalid/org/dags.git"}'
)
