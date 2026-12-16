"""Load bronze orders on demand, with a form for the run's settings.

The same notebook as ``example_bronze_orders``, but **Trigger DAG** opens a form
(Airflow ``Param``\\ s) for the date, the number of orders and the target schema.
The values are validated before the run starts and passed to the notebook as
Papermill parameters, so one notebook serves both the scheduled and the ad-hoc
load.

Because this DAG updates the same ``examples.sales.bronze_orders`` asset, a
manual load also starts ``example_silver_orders``.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

# "t_<team>__" in a team's DAG bundle (see example_bronze_orders.py).
TEAM_PREFIX = "t_sovereign_examples__"

BRONZE_ORDERS = Asset(name=f"{TEAM_PREFIX}examples.sales.bronze_orders")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_bronze_orders_on_demand",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        # No date default: a value computed at parse time would change every day and
        # store a new DAG version each time. Empty means "the run's own date".
        "run_date": Param(
            None,
            type=["null", "string"],
            format="date",
            title="Order date",
            description="The day to (re)load; empty uses the run date. Existing rows of that day are replaced.",
        ),
        "orders": Param(
            1000,
            type="integer",
            minimum=1,
            maximum=1_000_000,
            title="Number of orders",
            description="How many synthetic orders to generate.",
        ),
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", title="Catalog"),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", title="Schema"),
    },
    tags=["example", "notebook", "assets", "params", "bronze"],
) as dag:
    dag.doc_md = __doc__

    load_bronze_orders = SparkNotebookOperator(
        task_id="load_bronze_orders",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/bronze_orders.ipynb",
        notebook_parameters=(
            '{{ {"CATALOG": params.catalog, "SCHEMA": params.schema,'
            ' "RUN_DATE": params.run_date or (dag_run.logical_date or dag_run.run_after).strftime("%Y-%m-%d"),'
            ' "ORDERS": params.orders} | tojson }}'
        ),
        # A bigger load needs more executors; the sizes are per task, not per platform.
        executor_instances=2,
        outlets=[BRONZE_ORDERS],
        doc_md="Writes the requested day of synthetic orders to `bronze_orders`.",
    )
