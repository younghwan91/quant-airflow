"""DART 실적 공시 접수일 증분 수집 → earnings_disclosures (collectors/dart_filing_dates.py, migrations/020) — 평일 20:10.

2026-10-12 백필 뒤 **정기 수집이 없었다** — max(rcept_dt) 가 10-12 에 멈춰 swing-it 전진 팔(pead_rank_F1)이
정기보고서 행이 없는 2026Q3 을 통째로 버리고 Q2 로 순위를 매겼다(경고 없음, 2026-11-02 발견·12-06 수정).
백필 모드는 다 훑은 종목을 마커로 건너뛰어 매일 돌려도 새 공시를 못 본다 — 그래서 corp_code 없이 접수일 창을
훑는 ``--recent-days`` 모드를 쓴다.

창 14일: 하루 이틀 실패하거나 DAG 가 며칠 멈춰도 다음 런이 그대로 메운다. 짧은 창은 같은 분기의 늦은 잠정
(삼성전자 말일 확정치)만 볼 수 있지만, 이른 원본은 그 전 런이 이미 넣었고 insert 는 기존 행을 덮지 않는다.
2주 넘게 멈췄으면 ``--window-since`` 로 손으로 메운다.

호출 수: 창 안 공시 수 / 100. 2026-12-06 실측 — 성수기 14일 창(11-03~11-16) A 33·I 21 = 54호출,
비수기(11-23~12-06) 19호출, 두 달 빈 구간(10-06~12-06) 116호출. 상한 400 은 DART 키 3개의
일한도(각 2만)를 daily_earnings(16:00)·daily_news(10:05·16:05) 와 나눠 쓰는 몫으로 충분히 작다.

20:10 인 이유: 정기보고서 마감일엔 저녁까지 제출이 몰린다. 그날 늦게 낸 것은 다음 날 창이 받는다. DART 는
키움이 아니라 키움 토큰 간격 규약과 무관하고, 이 시각엔 다른 DAG 가 없다.
"""

from __future__ import annotations

import sys

import pendulum
from airflow.decorators import dag, task

from _common import DAG_DEFAULT_ARGS, DEFAULT_TASK_KW, dart_env, run_collector, timescale_dsn


@dag(
    dag_id="daily_dart_filing_dates",
    default_args=DAG_DEFAULT_ARGS,
    schedule="10 20 * * 1-5",  # 평일 20:10 KST
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Seoul"),
    catchup=False,
    max_active_runs=1,
    tags=["kr-quant", "collection", "earnings"],
)
def daily_dart_filing_dates() -> None:
    """DART 실적 공시 접수일 증분 수집 DAG."""

    @task(**DEFAULT_TASK_KW)
    def collect_filing_dates() -> None:
        """최근 14일 접수일 창을 훑어 ``earnings_disclosures`` 에 넣는다."""
        run_collector(
            [
                sys.executable, "-m", "collectors.dart_filing_dates",
                "--recent-days", "14",
                "--max-calls", "400",
                "--db", timescale_dsn(),
            ],
            env=dart_env(),
        )

    collect_filing_dates()


daily_dart_filing_dates()
