"""조정주가 재생성 태스크(``rebuild_adjusted``)가 띄우는 명령 고정 — 세 DAG 가 같은 명령을 낸다.

CI 에는 Airflow 가 없다 — ``airflow``·``pendulum`` 을 가짜 모듈로 끼워 DAG 파일을 **실제로 실행하고**
(``@dag`` 본문까지), 태스크 함수를 불러 ``stream_subprocess`` 에 닿는 argv·env·cwd 를 본다.
CI 의 "DAG 파싱" 은 문법만 보므로, 이 세 파일의 이름 오타·빠진 import 는 여기서 잡힌다.

보지 않는 것: 데코레이터·센서 인자가 맞는지, ``>>`` 순서, 스케줄 — 가짜는 아무 인자나 받는다.
그건 실제 Airflow(컨테이너의 ``airflow dags list-import-errors``)만 잡는다.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import types
from pathlib import Path

import pytest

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

    def task(**kwargs):   # 세 파일 모두 ``@task(...)`` 꼴이다 — 맨 ``@task`` 가 생기면 TypeError 로 드러난다
        def deco(fn):
            tasks[fn.__name__] = fn

            def instantiate():
                instantiated.append(fn.__name__)
                return _Node()
            return instantiate
        return deco

    stubs = {
        "airflow": {},
        "airflow.models": {"Variable": object()},   # 이 태스크는 Variable 을 부르지 않는다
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


@pytest.mark.parametrize("dag_file", ["daily_price_adjust.py", "weekly_price_adjust.py", "daily_finalize.py"])
def test_rebuild_adjusted_runs_swing_it_price_adjust(load_dag, monkeypatch, capsys, dag_file):
    for key, value in {"TIMESCALE_USER": "u", "TIMESCALE_PASSWORD": "pw", "TIMESCALE_HOST": "h",
                       "TIMESCALE_DB": "kr_quant"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("PYTHONPATH", "/somewhere/else")   # 태스크가 덮어쓴다
    tasks, instantiated, common = load_dag(dag_file)
    assert "rebuild_adjusted" in instantiated   # 정의만 하고 DAG 에 안 건 태스크는 Airflow 가 버린다
    calls = []

    def fake_stream(cmd, *, env=None, cwd=None, prefix=""):
        calls.append((cmd, env, cwd))
        return 0

    monkeypatch.setattr(common, "stream_subprocess", fake_stream)

    tasks["rebuild_adjusted"]()

    ((cmd, env, cwd),) = calls
    # swing_it 는 다른 레포 코드라 DSN 센티널을 모른다 — argv 로 그대로 받는다(proc.hide_db_dsn).
    assert cmd == [sys.executable, "-m", "swing_it.price_adjust", "--rebuild-db", "--db", common.timescale_dsn()]
    # editable install 없이 swing_it 를 찾게 하는 PYTHONPATH — 나머지 환경은 그대로 물려준다.
    assert env == {**os.environ, "PYTHONPATH": "/opt/swing-it/src"}
    assert cwd == "/opt/swing-it"
    # 태스크 로그에는 이 한 줄만 — DSN 은 가려진다.
    assert capsys.readouterr().out == f"$ {sys.executable} -m swing_it.price_adjust --rebuild-db --db ***\n"
