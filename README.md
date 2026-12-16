# Sovereign Dataplatform: example DAGs

Example Airflow DAGs for the Airflow of the Sovereign Dataplatform. They show how
notebooks become scheduled Spark jobs with `SparkNotebookOperator`, and how DAGs pass
work on to each other with **assets** instead of fixed times.

Requires Airflow 3 with `apache-airflow-providers-notebook`, as installed on the
platform.

## The example pipeline

A small sales pipeline in the medallion style: bronze (raw), silver (cleaned), gold
(aggregated). Every step is a notebook in [`notebooks/`](notebooks/); every DAG in
[`dags/`](dags/) runs one of them.

```mermaid
flowchart LR
    A[example_bronze_orders] -->|examples.sales.bronze_orders| C[example_silver_orders]
    B[example_bronze_orders_on_demand] -->|examples.sales.bronze_orders| C
    C -->|examples.sales.silver_orders| E[example_gold_daily_revenue]
    D[example_reference_regions] -->|examples.sales.ref_regions| E
    E -->|examples.sales.gold_daily_revenue| F[example_region_reports]
```

| DAG | Shows | Starts when |
|---|---|---|
| `example_bronze_orders` | a notebook task that updates an asset (`outlets`) | you trigger it |
| `example_bronze_orders_on_demand` | a trigger form with validated `Param`s, passed to the notebook | you trigger it |
| `example_reference_regions` | a reference table refreshed on demand | you trigger it |
| `example_silver_orders` | a DAG scheduled on an asset; an idempotent `MERGE` | bronze has a new event |
| `example_gold_daily_revenue` | an asset **condition** (`silver \| regions`) | either input has a new event |
| `example_region_reports` | dynamic task mapping: one Spark job per region, at most 2 at a time | gold has a new event |

To see it work: trigger `example_reference_regions` once, then `example_bronze_orders`.
Silver, gold and the region reports follow by themselves.

The notebooks generate their data with Spark. The pipeline needs no internet access and
no source system, so it also runs in an environment without outbound traffic.

## How the pieces fit

**Notebooks as jobs.** `SparkNotebookOperator` checks the notebook out from git, runs
it with Papermill as a Spark job on the platform image, and waits for it. Its
`notebook_parameters` (a JSON object) replace the values in the notebook's cell tagged
`parameters`. The DAGs build that JSON with Jinja from the run's `params`, so the same
notebook serves a scheduled run, a manual run with other values, and a run in
JupyterHub with the defaults.

**Assets instead of schedules.** A task with `outlets=[asset]` records an event on that
asset when it succeeds. A DAG with `schedule=[asset]` runs after each event,
`schedule=(a | b)` after an event on either, and `schedule=(a & b)` once *both* have new
events since its last run. There is no polling
and no guessing how long the previous step takes. Assets are matched by **name**: keep
the names in the DAGs in step when you copy or rename them.

**Documentation in the code.** Each DAG file starts with a docstring that explains what
the DAG does and why. `dag.doc_md = __doc__` shows it on the DAG's page in the Airflow
UI, and each task has its own `doc_md`. Python functions have Google-style docstrings
(`Args:`, `Returns:`, `Example::`), and comments explain *why*, not *what*.

## Using these examples

1. **Where the notebooks come from.** `repo_url=""` checks the notebooks out from the
   repository of the `git_default` connection, the repository your DAG bundle comes
   from, on branch `main`. Copy `dags/` and `notebooks/` into that repository.
   `SparkNotebookOperator` clones with `git_default`'s credentials, so only set
   `repo_url` to a repository on the same git host: any other host would receive that
   credential. Use a literal URL there: the operator adds the credentials when the DAG
   is parsed, so a templated `repo_url` clones without them.
2. **Where the data goes.** The tables land in catalog `examples`, schema `sales` (the
   `catalog` and `schema` params of every DAG). The job's identity needs `CREATE
   SCHEMA`, `CREATE TABLE`, `MODIFY` and `SELECT` on that catalog: grant them in the
   platform's security center, or change the params to a catalog where it already has
   them.
3. **In a team's DAG bundle.** With multiple teams, every DAG id in a team's bundle must
   start with that team's Airflow name and two underscores, for example
   `t_0123456789ab__example_bronze_orders`; the platform rejects other DAG ids in that
   bundle. Set `TEAM_PREFIX` at the top of each DAG file to that prefix: it prefixes the
   DAG id and the asset names, so two teams' pipelines do not trigger each other.

## Repository layout

```
dags/          the example DAGs (the platform parses only this repository's .py files)
notebooks/     the notebooks the DAGs run; open them in JupyterHub to run them by hand
tests/         DAG integrity tests: pytest, outside Airflow
.airflowignore keeps notebooks/ and tests/ out of DAG parsing
```

## Tests

```bash
pip install "apache-airflow>=3" apache-airflow-providers-notebook pytest
pytest tests/
```

The tests load every DAG the way the scheduler does and check that it imports without
errors and follows the conventions above: documentation, tags, `catchup=False`, and no
retries set by default. Retries are a choice per task, because a notebook that writes
data is not always safe to run twice.
