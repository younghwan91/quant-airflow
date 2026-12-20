"""Puts the repo root on sys.path so tests can ``import collectors`` — mirrors
how the Airflow container reaches it (``sys.path.insert(0, "/opt/airflow")``
in dags/, cwd=/opt/airflow for collector subprocess calls), without needing
collectors/ installed as a package.

``load_dag`` 는 DAG 파일을 가짜 Airflow 위에서 실행하는 픽스처다(``test_dag_*.py`` 가 쓴다).
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DAGS = Path(__file__).resolve().parents[1] / "dags"


class _Node:
    """태스크·센서 자리 — ``a >> b`` 만 받는다."""

    def __rshift__(self, other):
        return other


def _load(name: str, path: Path) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def load_dag(monkeypatch):
    """``load(dag_file) -> (태스크 이름→함수, DAG 본문이 만든 태스크 이름들, _common 모듈)``.

    DAG 파일을 가짜 Airflow 위에서 실행한다.
    """
    tasks = {}
    instantiated = []

    def dag(**kwargs):
        return lambda fn: fn   # 파일 끝의 ``<dag_id>()`` 호출이 본문을 그대로 실행한다

    def task(**kwargs):   # 쓰는 DAG 파일은 모두 ``@task(...)`` 꼴이다 — 맨 ``@task`` 가 생기면 TypeError 로 드러난다
        def deco(fn):
            tasks[fn.__name__] = fn

            def instantiate():
                instantiated.append(fn.__name__)
                return _Node()
            return instantiate
        return deco

    stubs = {
        "airflow": {},
        "airflow.models": {"Variable": object()},   # 부르면 터진다 — 부르는 태스크의 테스트가 ``common.Variable`` 을 갈아 끼운다
        "airflow.decorators": {"dag": dag, "task": task},
        "airflow.sensors": {},
        "airflow.sensors.external_task": {"ExternalTaskSensor": lambda **kwargs: _Node()},
        "pendulum": {"datetime": lambda *args, **kwargs: None},
    }
    for name, attrs in stubs.items():
        mod = types.ModuleType(name)
        mod.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.setattr(sys, "path", list(sys.path))   # _common 의 sys.path.insert 를 되돌린다
    common = _load("_common", DAGS / "_common.py")
    monkeypatch.setitem(sys.modules, "_common", common)   # DAG 파일의 ``from _common import ...`` 가 찾는 이름

    def load(dag_file: str):
        _load(f"_dag_under_test_{dag_file.removesuffix('.py')}", DAGS / dag_file)
        return tasks, instantiated, common

    return load


@pytest.fixture
def run_dag_task(load_dag, monkeypatch):
    """``run(dag_file, task_name, variables=None) -> (argv, env, cwd, _common 모듈)``.

    가짜 ``TIMESCALE_*`` 환경에서 DAG 파일을 싣고, 그 태스크가 DAG 에 걸렸는지 본 뒤 태스크 함수를 불러
    ``stream_subprocess`` 에 닿은 호출 하나를 돌려준다. ``variables`` 를 주면 Airflow ``Variable`` 을 그 dict 로
    바꿔 끼운다(없는 이름은 ``default_var`` 가 없으면 ``KeyError``).
    """

    def run(dag_file: str, task_name: str, variables: dict[str, str] | None = None):
        for key, value in {"TIMESCALE_USER": "u", "TIMESCALE_PASSWORD": "pw", "TIMESCALE_HOST": "h",
                           "TIMESCALE_DB": "kr_quant"}.items():
            monkeypatch.setenv(key, value)
        tasks, instantiated, common = load_dag(dag_file)
        assert task_name in instantiated   # 정의만 하고 DAG 에 안 건 태스크는 Airflow 가 버린다
        if variables is not None:
            def get(name, **kw):
                return variables.get(name, kw["default_var"]) if "default_var" in kw else variables[name]
            monkeypatch.setattr(common, "Variable", types.SimpleNamespace(get=get))
        calls = []

        def fake_stream(cmd, *, env=None, cwd=None, prefix=""):
            calls.append((cmd, env, cwd))
            return 0

        monkeypatch.setattr(common, "stream_subprocess", fake_stream)
        tasks[task_name]()
        ((cmd, env, cwd),) = calls
        return cmd, env, cwd, common

    return run
