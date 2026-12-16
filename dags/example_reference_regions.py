"""Refresh the regions reference table.

A small dimension table (``<catalog>.<schema>.ref_regions``) that the gold layer
joins on. It changes rarely, so this DAG has no schedule: run it once, and again
when the reference data changes. Each successful run emits an event on the
``examples.sales.ref_regions`` asset, which ``example_gold_daily_revenue`` waits for
together with the silver orders.
"""

from __future__ import annotations

import datetime

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param

# "t_<team>__" in a team's DAG bundle (see example_bronze_orders.py).
TEAM_PREFIX = "t_sovereign_examples__"

REF_REGIONS = Asset(name=f"{TEAM_PREFIX}examples.sales.ref_regions")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_reference_regions",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Unity Catalog catalog to write to."),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Schema inside the catalog."),
    },
    tags=["example", "notebook", "assets", "reference"],
) as dag:
    dag.doc_md = __doc__

    refresh_regions = SparkNotebookOperator(
        task_id="refresh_regions",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/reference_regions.ipynb",
        notebook_parameters='{{ {"CATALOG": params.catalog, "SCHEMA": params.schema} | tojson }}',
        outlets=[REF_REGIONS],
        doc_md="Overwrites `ref_regions` with the current reference data.",
    )
