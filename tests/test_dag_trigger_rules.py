"""DAG 태스크 trigger_rule 고정 — Airflow 를 import 하지 않고 ``ast`` 로 데코레이터만 읽는다.

CI 의 "DAG 파싱" 은 문법만 본다. 토스 차단(2026-10-30~)으로 ``collect_toss_news`` 가 매일 실패해도
DART 공시·남은 기사 판정은 돌아야 하므로, 두 DAG 의 ``judge_news`` 는 ``all_done`` 이어야 한다
(기본 ``all_success`` 면 ``upstream_failed`` 로 판정이 0건 — premarket_news_judgment 리뷰 N-01).
"""

from __future__ import annotations

import ast
import pathlib

import pytest

DAGS = pathlib.Path(__file__).resolve().parents[1] / "dags"


def _trigger_rule(dag_file: str, task_name: str) -> str | None:
    """``task_name`` 함수의 ``@task(...)`` 데코레이터가 넘기는 trigger_rule(없으면 None).

    ``@task(trigger_rule="...")`` 와 ``@task(**{**DEFAULT_TASK_KW, "trigger_rule": "..."})`` 둘 다 읽는다.
    뒤에 오는 값이 앞을 덮는 파이썬 규칙대로 마지막 값을 돌려준다.
    """
    tree = ast.parse((DAGS / dag_file).read_text(encoding="utf-8"))
    fns = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == task_name]
    assert len(fns) == 1, f"{dag_file}: {task_name} 함수가 {len(fns)}개"
    rule = None
    for deco in fns[0].decorator_list:
        if not isinstance(deco, ast.Call):
            continue
        for kw in deco.keywords:
            if kw.arg == "trigger_rule":
                rule = ast.literal_eval(kw.value)
            elif kw.arg is None and isinstance(kw.value, ast.Dict):
                for key, val in zip(kw.value.keys, kw.value.values):
                    if isinstance(key, ast.Constant) and key.value == "trigger_rule":
                        rule = ast.literal_eval(val)
    return rule


@pytest.mark.parametrize("dag_file", ["daily_news.py", "premarket_news_judgment.py"])
def test_judge_news_runs_even_if_collectors_fail(dag_file):
    assert _trigger_rule(dag_file, "judge_news") == "all_done"


def test_collectors_keep_default_trigger_rule():
    """수집 태스크는 기본(all_success) 그대로 — 실패가 런을 빨갛게 남겨 알림이 간다."""
    for name in ("collect_toss_news", "collect_dart_disclosures"):
        assert _trigger_rule("premarket_news_judgment.py", name) is None
