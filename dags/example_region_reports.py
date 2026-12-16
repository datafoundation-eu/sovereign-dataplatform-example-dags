"""Write one report per region, as parallel notebook runs (dynamic task mapping).

Scheduled on ``examples.sales.gold_daily_revenue``. The first task reads which
regions exist from the run's parameters and returns one Papermill parameter set
per region; ``SparkNotebookOperator.partial(...).expand(...)`` then starts one
Spark job per region at runtime. The graph shows them as mapped task instances
of ``build_region_report``, each with its own log and retry button.

``max_active_tis_per_dagrun`` caps how many of those jobs run at the same time,
so a long region list does not take the namespace's whole CPU quota.
"""

from __future__ import annotations

import datetime
import json

from airflow.providers.notebook.operators.spark_notebook import SparkNotebookOperator
from airflow.sdk import DAG, Asset, Param, task

# "t_<team>__" in a team's DAG bundle (see example_bronze_orders.py).
TEAM_PREFIX = "t_sovereign_examples__"

GOLD_DAILY_REVENUE = Asset(name=f"{TEAM_PREFIX}examples.sales.gold_daily_revenue")

# Empty: the repository of the git_default connection (see example_bronze_orders.py).
# Deploy branch for dataprocessing internal: its git_default is a placeholder without a
# password, so the notebooks come from this public repository and no credential leaves.
NOTEBOOK_REPO_URL = "https://github.com/datafoundation-eu/sovereign-dataplatform-example-dags.git"
NOTEBOOK_REPO_BRANCH = "deploy/dataprocessing-internal"

with DAG(
    dag_id=f"{TEAM_PREFIX}example_region_reports",
    schedule=[GOLD_DAILY_REVENUE],
    start_date=datetime.datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "catalog": Param("examples", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Unity Catalog catalog to read and write."),
        "schema": Param("sales", type="string", pattern=r"^[A-Za-z0-9_]+$", description="Schema inside the catalog."),
        "regions": Param(
            ["NH", "ZH", "UT", "NB", "GE"],
            type="array",
            items={"type": "string", "pattern": r"^[A-Za-z0-9_]+$"},
            description="Region codes to write a report for (codes from ref_regions).",
        ),
    },
    tags=["example", "notebook", "assets", "dynamic-task-mapping"],
) as dag:
    dag.doc_md = __doc__

    @task
    def region_parameters(params: dict | None = None) -> list[str]:
        """Build one Papermill parameter set per region.

        Airflow passes the run's validated ``params`` in by name. Reading them
        here, rather than through templated arguments, keeps ``regions`` a list:
        templates always render to strings.

        Args:
            params: `dict | None`, the run's parameters (``catalog``, ``schema``,
                ``regions``), injected by Airflow.

        Returns:
            `list[str]`: one JSON object per region, in the form
            ``SparkNotebookOperator``'s ``notebook_parameters`` expects.

        Example::

            region_parameters(params={"catalog": "examples", "schema": "sales", "regions": ["NH", "UT"]})
            # ['{"CATALOG": "examples", "SCHEMA": "sales", "REGION_CODE": "NH"}',
            #  '{"CATALOG": "examples", "SCHEMA": "sales", "REGION_CODE": "UT"}']
        """
        params = params or {}
        return [
            json.dumps({"CATALOG": params["catalog"], "SCHEMA": params["schema"], "REGION_CODE": code})
            for code in params["regions"]
        ]

    parameter_sets = region_parameters()

    SparkNotebookOperator.partial(
        task_id="build_region_report",
        repo_url=NOTEBOOK_REPO_URL,
        repo_branch=NOTEBOOK_REPO_BRANCH,
        notebook_path="notebooks/region_report.ipynb",
        max_active_tis_per_dagrun=2,
        inlets=[GOLD_DAILY_REVENUE],
        doc_md="Writes the report rows of one region to `region_reports`.",
    ).expand(notebook_parameters=parameter_sets)
