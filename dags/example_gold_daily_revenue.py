"""Rebuild the daily revenue per region whenever one of its inputs changes.

Scheduled on an asset **condition**: ``silver_orders | ref_regions`` starts a run
after an event on *either* asset, so new orders and changed reference data both
reach the gold table. ``&`` would wait until *both* have new events since the last
run; that fits inputs that always change together, not a reference table that is
refreshed by hand now and then.

The notebook joins ``silver_orders`` with ``ref_regions`` and overwrites
``<catalog>.<schema>.gold_daily_revenue`` (revenue, order count and average order
value per day and region). The result emits ``examples.sales.gold_daily_revenue``,
which ``example_region_reports`` is scheduled on.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

# "t_<team>__" in a team's DAG bundle (see example_bronze_orders.py).
TEAM_PREFIX = "t_sovereign_examples__"

SILVER_ORDERS = Asset(name=f"{TEAM_PREFIX}examples.sales.silver_orders")
REF_REGIONS = Asset(name=f"{TEAM_PREFIX}examples.sales.ref_regions")
GOLD_DAILY_REVENUE = Asset(name=f"{TEAM_PREFIX}examples.sales.gold_daily_revenue")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_gold_daily_revenue",
    schedule=(SILVER_ORDERS | REF_REGIONS),
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Unity Catalog catalog to read and write."),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Schema inside the catalog."),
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
