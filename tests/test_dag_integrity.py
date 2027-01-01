"""Smoke tests for Airflow DAG structure and syntax."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

DAG_FILE = Path(__file__).resolve().parent.parent / "dags" / "commercelake_dag.py"


def test_dag_file_parses_as_valid_python():
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(DAG_FILE))
    assert tree is not None


def test_dag_loads_in_airflow_dagbag():
    airflow_models = pytest.importorskip("airflow.models")
    dag_bag = airflow_models.DagBag(
        dag_folder=str(DAG_FILE.parent), include_examples=False
    )
    assert not dag_bag.import_errors, f"DAG import errors: {dag_bag.import_errors}"
    assert "commercelake_dag" in dag_bag.dags

    dag = dag_bag.dags["commercelake_dag"]
    expected_tasks = {
        "task_validate_landing",
        "task_bronze_ingest",
        "task_silver_transform",
        "task_quality_gate",
        "task_gold_star_schema",
        "task_load_postgres",
        "task_sync_s3",
    }
    assert set(dag.task_ids) == expected_tasks
