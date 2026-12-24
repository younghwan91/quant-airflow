"""조정주가 재생성 태스크(``rebuild_adjusted``)가 띄우는 명령 고정 — 세 DAG 가 같은 명령을 낸다.

CI 에는 Airflow 가 없다 — ``airflow``·``pendulum`` 을 가짜 모듈로 끼워 DAG 파일을 **실제로 실행하고**
(``@dag`` 본문까지), 태스크 함수를 불러 ``stream_subprocess`` 에 닿는 argv·env·cwd 를 본다
(가짜 Airflow 는 ``conftest.load_dag``·``run_dag_task``). CI 의 "DAG 파싱" 은 문법만 보므로, 이 세 파일의 이름 오타·빠진
import 는 여기서 잡힌다.

보지 않는 것: 데코레이터·센서 인자가 맞는지, ``>>`` 순서, 스케줄 — 가짜는 아무 인자나 받는다.
그건 실제 Airflow(컨테이너의 ``airflow dags list-import-errors``)만 잡는다.
"""

from __future__ import annotations

import os
import sys

import pytest


@pytest.mark.parametrize("dag_file", ["daily_price_adjust.py", "weekly_price_adjust.py", "daily_finalize.py"])
def test_rebuild_adjusted_runs_swing_it_price_adjust(run_dag_task, monkeypatch, capsys, dag_file):
    monkeypatch.setenv("PYTHONPATH", "/somewhere/else")   # 태스크가 덮어쓴다
    cmd, env, cwd, common = run_dag_task(dag_file, "rebuild_adjusted")   # Variable 은 부르지 않는다

    # DSN 은 argv 에 없다(ps 에 비밀번호가 보인다) — swing_it 의 --db 기본값이 KR_QUANT_DB 를 읽는다.
    assert cmd == [sys.executable, "-m", "swing_it.price_adjust", "--rebuild-db"]
    # editable install 없이 swing_it 를 찾게 하는 PYTHONPATH — 나머지 환경은 그대로 물려준다.
    assert env == {**os.environ, "PYTHONPATH": "/opt/swing-it/src", "KR_QUANT_DB": common.timescale_dsn()}
    assert cwd == "/opt/swing-it"
    # 태스크 로그에는 이 한 줄만 — DSN 은 어디에도 없다.
    assert capsys.readouterr().out == f"$ {sys.executable} -m swing_it.price_adjust --rebuild-db\n"
