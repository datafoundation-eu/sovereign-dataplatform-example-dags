"""Build the daily revenue per region once both of its inputs have changed.

Scheduled on an asset **condition**: ``silver_orders & ref_regions`` starts a run
only after *both* assets have received an event since the last run. The ``|``
operator would start a run on either. This keeps the gold table from being
rebuilt against a half-updated set of inputs.

The notebook joins ``silver_orders`` with ``ref_regions`` and overwrites
``<catalog>.<schema>.gold_daily_revenue`` (revenue, order count and average order
value per day and region). The result emits ``examples.sales.gold_daily_revenue``,
which ``example_region_reports`` is scheduled on.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

SILVER_ORDERS = Asset(name="examples.sales.silver_orders")
REF_REGIONS = Asset(name="examples.sales.ref_regions")
GOLD_DAILY_REVENUE = Asset(name="examples.sales.gold_daily_revenue")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
NOTEBOOK_REPO_URL = ""
NOTEBOOK_REPO_BRANCH = "main"

with DAG(
    dag_id="example_gold_daily_revenue",
    schedule=(SILVER_ORDERS & REF_REGIONS),
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", description="Unity Catalog catalog to read and write."),
        "schema": Param("sales", type="string", description="Schema inside the catalog."),
    },
    tags=["example", "notebook", "assets", "gold"],
) as dag:
    dag.doc_md = __doc__

    build_daily_revenue = SparkNotebookOperator(
        task_id="build_daily_revenue",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/gold_daily_revenue.ipynb",
        notebook_parameters='{{ {"CATALOG": params.catalog, "SCHEMA": params.schema} | tojson }}',
        inlets=[SILVER_ORDERS, REF_REGIONS],
        outlets=[GOLD_DAILY_REVENUE],
        doc_md="Overwrites `gold_daily_revenue` from `silver_orders` joined with `ref_regions`.",
    )
