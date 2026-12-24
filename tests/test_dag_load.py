"""모든 DAG 파일이 가짜 Airflow 위에서 끝까지 실행되는지.

CI 의 "DAG 파싱" 은 ``ast.parse`` 라 문법만 본다 — ``from _common import 없는이름`` 이 초록으로 머지되면 07:50 pull 뒤
그 DAG 가 사라지고, 11:35 import error 점검까지 아무도 모른다. 여기서는 import 와 ``@dag`` 본문까지 돈다.
"""

from __future__ import annotations

import pathlib

import pytest

DAGS = pathlib.Path(__file__).resolve().parents[1] / "dags"


@pytest.mark.parametrize("dag_file", sorted(p.name for p in DAGS.glob("*.py") if not p.name.startswith("_")))
def test_dag_file_loads_and_builds_tasks(load_dag, dag_file):
    _, instantiated, _ = load_dag(dag_file)
    assert instantiated   # DAG 함수를 부르는 마지막 줄이 빠지면 태스크가 0개다
