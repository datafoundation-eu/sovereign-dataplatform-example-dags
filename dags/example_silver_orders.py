"""Clean bronze orders into the silver layer whenever new bronze data lands.

Scheduled on the ``examples.sales.bronze_orders`` asset: every bronze load (from
``example_bronze_orders`` or ``example_bronze_orders_on_demand``) starts a run,
with no cron and no sensor polling. The notebook deduplicates the orders, adds
the amount including VAT and merges them into ``<catalog>.<schema>.silver_orders``
on ``order_id``, so a rerun or an out-of-order bronze load never creates
duplicates.

On success it emits ``examples.sales.silver_orders``, one of the two assets
``example_gold_daily_revenue`` waits for.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

# "t_<team>__" in a team's DAG bundle (see example_bronze_orders.py).
TEAM_PREFIX = "t_sovereign_examples__"

BRONZE_ORDERS = Asset(name=f"{TEAM_PREFIX}examples.sales.bronze_orders")
SILVER_ORDERS = Asset(name=f"{TEAM_PREFIX}examples.sales.silver_orders")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_silver_orders",
    schedule=[BRONZE_ORDERS],
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    # Each run merges everything new, so a second queued run would only repeat the work.
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Unity Catalog catalog to write to."),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Schema inside the catalog."),
    },
    tags=["example", "notebook", "assets", "silver"],
) as dag:
    dag.doc_md = __doc__

    merge_silver_orders = SparkNotebookOperator(
        task_id="merge_silver_orders",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/silver_orders.ipynb",
        notebook_parameters='{{ {"CATALOG": params.catalog, "SCHEMA": params.schema} | tojson }}',
        inlets=[BRONZE_ORDERS],
        outlets=[SILVER_ORDERS],
        doc_md="Merges new bronze orders into `silver_orders` on `order_id`.",
    )
