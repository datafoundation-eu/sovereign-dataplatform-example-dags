"""Load one day of (synthetic) orders into the bronze layer with a notebook.

The first step of the example sales pipeline: runs ``notebooks/bronze_orders.ipynb``
as a Spark job with ``SparkNotebookOperator`` and writes the day's orders to
``<catalog>.<schema>.bronze_orders``. When the notebook succeeds, Airflow records
an event on the ``examples.sales.bronze_orders`` asset, which starts
``example_silver_orders``.

The notebook generates its data with Spark instead of calling an external API,
so the pipeline also runs without internet access.

Run it with **Trigger DAG**; ``example_bronze_orders_on_demand`` does the same
with a form for the number of orders and the date.

Requirements:
    The job's identity (the team identity for a team bundle) needs
    ``CREATE SCHEMA``, ``CREATE TABLE``, ``MODIFY`` and ``SELECT`` on the
    catalog, granted in security-center.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

# In a team's DAG bundle the platform only accepts DAG ids that start with the team's
# Airflow name, e.g. "t_0123456789ab__". Set it here; it also prefixes the asset names,
# so two teams running these examples do not trigger each other's DAGs.
TEAM_PREFIX = "t_sovereign_examples__"

# Asset names are the contract between DAGs: the consumers in this repo schedule on
# exactly these names, so a rename here must happen there too.
BRONZE_ORDERS = Asset(name=f"{TEAM_PREFIX}examples.sales.bronze_orders")

# Empty: check the notebooks out from the repository of the git_default connection, the
# one the platform's DAG bundles come from. SparkNotebookOperator clones with
# git_default's credentials, so a URL on another git host would receive them. It adds
# those credentials when the DAG is parsed, so a templated URL would clone without them.
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_bronze_orders",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Unity Catalog catalog to write to."),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Schema inside the catalog."),
    },
    tags=["example", "notebook", "assets", "bronze"],
) as dag:
    dag.doc_md = __doc__

    load_bronze_orders = SparkNotebookOperator(
        task_id="load_bronze_orders",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/bronze_orders.ipynb",
        # Manual runs in Airflow 3 may have no logical date, so fall back to run_after.
        notebook_parameters=(
            '{{ {"CATALOG": params.catalog, "SCHEMA": params.schema,'
            ' "RUN_DATE": (dag_run.logical_date or dag_run.run_after).strftime("%Y-%m-%d"),'
            ' "ORDERS": 1000} | tojson }}'
        ),
        outlets=[BRONZE_ORDERS],
        doc_md="Writes one day of synthetic orders to `bronze_orders` and emits the bronze asset event.",
    )
