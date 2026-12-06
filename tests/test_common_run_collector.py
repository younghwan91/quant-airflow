"""dags/_common.run_collector — 자식 argv 에 DSN 을 싣지 않고 env 로 넘기는지(AUDIT M-03).

CI 에는 Airflow 가 없다 — ``airflow.models.Variable`` 만 가짜 모듈로 끼워 ``_common`` 을 읽는다.
자식 프로세스는 띄우지 않는다(``stream_subprocess`` 를 가로챈다).
"""

from __future__ import annotations

import importlib.util
import subprocess
import sys
import types
from pathlib import Path

import pytest

_COMMON = Path(__file__).resolve().parents[1] / "dags" / "_common.py"
_DSN = "postgresql://u:Zq9xK@h:5432/kr_quant"


@pytest.fixture
def common(monkeypatch):
    airflow = types.ModuleType("airflow")
    models = types.ModuleType("airflow.models")
    models.Variable = object()  # 이 테스트는 Variable 을 부르지 않는다
    airflow.models = models
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.models", models)
    monkeypatch.setattr(sys, "path", list(sys.path))  # _common 의 sys.path.insert 를 되돌린다
    spec = importlib.util.spec_from_file_location("_common_under_test", _COMMON)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _capture(monkeypatch, mod, rc=0):
    calls = []

    def fake_stream(cmd, *, env=None, cwd=None, prefix=""):
        calls.append({"cmd": cmd, "env": env, "cwd": cwd})
        return rc

    monkeypatch.setattr(mod, "stream_subprocess", fake_stream)
    return calls


def test_run_collector_puts_dsn_in_env_not_argv(common, monkeypatch, capsys):
    calls = _capture(monkeypatch, common)
    env = {"KIWOOM_APP_KEY": "k"}
    common.run_collector([sys.executable, "-m", "collectors.wics", "--db", _DSN], env=env)

    (call,) = calls
    assert call["cmd"] == [sys.executable, "-m", "collectors.wics", "--db", "env:KR_QUANT_DB"]
    assert not any("Zq9xK" in a for a in call["cmd"])
    assert call["env"] == {"KIWOOM_APP_KEY": "k", "KR_QUANT_DB": _DSN}
    assert call["cwd"] == "/opt/airflow"
    # 태스크 로그 줄은 예전과 같은 모양(--db ***)이고 DSN 이 없다.
    out = capsys.readouterr().out
    assert f"$ {sys.executable} -m collectors.wics --db ***" in out
    assert "Zq9xK" not in out


def test_run_collector_env_none_inherits_process_env_plus_dsn(common, monkeypatch):
    monkeypatch.setenv("TIMESCALE_HOST", "h")
    calls = _capture(monkeypatch, common)
    common.run_collector(["py", "-m", "collectors.sector_index", "--db", _DSN])
    (call,) = calls
    assert call["env"]["TIMESCALE_HOST"] == "h"
    assert call["env"]["KR_QUANT_DB"] == _DSN


def test_run_collector_leaves_other_repo_module_argv_alone(common, monkeypatch):
    # swing_it.price_adjust 는 센티널을 모른다 — 예전처럼 DSN 을 argv 로 받는다.
    calls = _capture(monkeypatch, common)
    cmd = ["py", "-m", "swing_it.price_adjust", "--rebuild-db", "--db", _DSN]
    common.run_collector(cmd)
    (call,) = calls
    assert call["cmd"] == cmd
    assert call["env"] is None


def test_run_collector_failure_message_has_no_dsn(common, monkeypatch):
    _capture(monkeypatch, common, rc=2)
    with pytest.raises(subprocess.CalledProcessError) as e:
        common.run_collector(["py", "-m", "collectors.wics", "--db", _DSN])
    assert e.value.returncode == 2
    assert "Zq9xK" not in str(e.value)
    assert "--db ***" in str(e.value)
