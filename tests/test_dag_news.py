"""공시 수집·판정 태스크가 띄우는 명령 고정 — ``daily_news``·``premarket_news_judgment`` 가 같은 명령을 낸다.

두 DAG 파일을 가짜 Airflow(``conftest.run_dag_task``) 위에서 실행하고, ``collect_dart_disclosures``·``judge_news``
를 불러 ``stream_subprocess`` 에 닿는 argv·env 와 태스크 로그 줄을 본다. 트리거 규칙(``judge_news`` 는
``all_done``)은 ``test_dag_trigger_rules`` 가 고정한다.
"""

from __future__ import annotations

import sys

import pytest

from collectors.config import DART_KEY_ENV_VARS

_VARIABLES = {"DART_API_KEY": "dart-1", "DART_API_KEY_3": "dart-3", "ANTHROPIC_API_KEY": "claude-key"}
_NEWS_DAGS = ["daily_news.py", "premarket_news_judgment.py"]


@pytest.fixture(autouse=True)
def _no_keys_in_env(monkeypatch):
    """키는 Variables 에서만 온다 — 테스트를 돌리는 셸의 키가 자식 환경에 섞이지 않게 지운다."""
    for key in (*DART_KEY_ENV_VARS, "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(key, raising=False)


@pytest.mark.parametrize("dag_file", _NEWS_DAGS)
def test_collect_dart_disclosures_runs_news_dart_with_dart_keys(run_dag_task, capsys, dag_file):
    cmd, env, cwd, common = run_dag_task(dag_file, "collect_dart_disclosures", _VARIABLES)

    # DSN 은 argv 가 아니라 자식 환경으로 간다(proc.hide_db_dsn)
    assert cmd == [sys.executable, "-m", "collectors.news_dart", "--db", "env:KR_QUANT_DB"]
    assert env["KR_QUANT_DB"] == common.timescale_dsn()
    # 필수 키 + 값이 있는 보조 키만 — 없는 보조 키(_2·_4)는 넣지 않는다
    assert {k: env.get(k) for k in ("DART_API_KEY", "DART_API_KEY_2", "DART_API_KEY_3", "DART_API_KEY_4")} == {
        "DART_API_KEY": "dart-1", "DART_API_KEY_2": None, "DART_API_KEY_3": "dart-3", "DART_API_KEY_4": None}
    assert "ANTHROPIC_API_KEY" not in env
    assert cwd == "/opt/airflow"
    assert capsys.readouterr().out == f"$ {sys.executable} -m collectors.news_dart --db ***\n"


@pytest.mark.parametrize("dag_file", _NEWS_DAGS)
def test_judge_news_runs_news_judge_with_claude_key(run_dag_task, capsys, dag_file):
    cmd, env, cwd, common = run_dag_task(dag_file, "judge_news", _VARIABLES)

    assert cmd == [sys.executable, "-m", "collectors.news_judge", "--db", "env:KR_QUANT_DB"]
    assert env["KR_QUANT_DB"] == common.timescale_dsn()
    assert env["ANTHROPIC_API_KEY"] == "claude-key"
    assert "DART_API_KEY" not in env
    assert cwd == "/opt/airflow"
    assert capsys.readouterr().out == f"$ {sys.executable} -m collectors.news_judge --db ***\n"
