"""Pruebas de carga y configuración del DAG GenreML."""

from pathlib import Path

import pytest
from airflow.models import DagBag


DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"
PIPELINE_TASKS = (
    "resolve_source_revision",
    "land_bronze",
    "inspect_bronze",
    "build_silver",
    "validate_silver",
    "publish_dataset",
)


@pytest.fixture(scope="module")
def genreml_dag():
    dag_bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
    assert "GenreML" in dag_bag.dags
    return dag_bag.dags["GenreML"]


def test_pipeline_task_order(genreml_dag):
    assert set(genreml_dag.task_ids) == set(PIPELINE_TASKS)
    assert not genreml_dag.get_task(PIPELINE_TASKS[0]).upstream_task_ids
    for upstream, downstream in zip(PIPELINE_TASKS, PIPELINE_TASKS[1:]):
        assert genreml_dag.get_task(downstream).upstream_task_ids == {upstream}


def test_manual_trigger_configuration(genreml_dag):
    assert not genreml_dag.timetable.can_be_scheduled
    assert genreml_dag.catchup is False
    assert genreml_dag.params["force"] is False


def test_download_retries(genreml_dag):
    download = genreml_dag.get_task("land_bronze")
    assert download.retries == 2
    assert download.retry_delay.total_seconds() == 30
