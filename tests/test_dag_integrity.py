"""Integrity tests for the example DAGs: they load, and they follow the repo's conventions.

Run with ``pytest tests/`` from the repository root. The DAGs are loaded with
``DagBag``, the same way the dag-processor parses them, so an import error here is an
import error on the platform.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

try:
    from airflow.dag_processing.dagbag import DagBag  # Airflow 3.4 and later
except ImportError:  # Airflow 3.0 to 3.3
    from airflow.models.dagbag import DagBag

REPO_ROOT = Path(__file__).resolve().parent.parent
DAGS_DIR = REPO_ROOT / "dags"
NOTEBOOKS_DIR = REPO_ROOT / "notebooks"


@pytest.fixture(scope="session")
def dag_bag() -> DagBag:
    """Load every DAG in ``dags/`` once per test session.

    Returns:
        `DagBag`: the parsed DAGs and any import errors.
    """
    return DagBag(dag_folder=str(DAGS_DIR))


def _dag_ids() -> list[str]:
    """List the DAG ids in ``dags/``, for parametrizing the per-DAG tests.

    Returns:
        `list[str]`: every DAG id the folder defines.
    """
    return sorted(DagBag(dag_folder=str(DAGS_DIR)).dag_ids)


def _notebooks() -> list[Path]:
    """List the notebooks in ``notebooks/``.

    Returns:
        `list[Path]`: every ``.ipynb`` file.
    """
    return sorted(NOTEBOOKS_DIR.glob("*.ipynb"))


def test_dags_import_without_errors(dag_bag: DagBag) -> None:
    assert dag_bag.import_errors == {}


def test_every_dag_file_defines_a_dag(dag_bag: DagBag) -> None:
    assert len(dag_bag.dag_ids) == len(list(DAGS_DIR.glob("*.py")))


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_has_documentation(dag_bag: DagBag, dag_id: str) -> None:
    assert dag_bag.get_dag(dag_id).doc_md


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_is_tagged_example(dag_bag: DagBag, dag_id: str) -> None:
    assert "example" in dag_bag.get_dag(dag_id).tags


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_does_not_catch_up(dag_bag: DagBag, dag_id: str) -> None:
    assert dag_bag.get_dag(dag_id).catchup is False


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_dag_sets_no_default_retries(dag_bag: DagBag, dag_id: str) -> None:
    assert "retries" not in dag_bag.get_dag(dag_id).default_args


@pytest.mark.parametrize("dag_id", _dag_ids())
def test_every_task_is_documented(dag_bag: DagBag, dag_id: str) -> None:
    undocumented = [t.task_id for t in dag_bag.get_dag(dag_id).tasks if not (t.doc_md or t.doc)]
    assert undocumented == []


@pytest.mark.parametrize("notebook", _notebooks(), ids=lambda p: p.name)
def test_notebook_has_one_parameters_cell(notebook: Path) -> None:
    cells = json.loads(notebook.read_text())["cells"]
    tagged = [c for c in cells if "parameters" in c.get("metadata", {}).get("tags", [])]
    assert len(tagged) == 1


@pytest.mark.parametrize("dag_file", sorted(DAGS_DIR.glob("*.py")), ids=lambda p: p.name)
def test_dag_notebooks_exist(dag_file: Path) -> None:
    source = dag_file.read_text()
    referenced = [part.split('"')[0] for part in source.split('notebook_path="')[1:]]
    missing = [path for path in referenced if not (REPO_ROOT / path).is_file()]
    assert missing == []
