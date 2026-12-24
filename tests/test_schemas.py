"""collectors/schemas.py — 타입이 실제 저장 계층의 컬럼·키와 한 글자도 어긋나지 않는지.

행 NamedTuple 은 upsert 컬럼 순서를 이름으로 적은 것이다. 순서가 어긋나면 값이 엉뚱한 컬럼에
들어가므로(튜플 위치 = 컬럼), ``storage`` 의 컬럼 목록과 필드를 그대로 비교한다.
"""

from __future__ import annotations

from collectors import news_judge, storage
from collectors.kiwoom_cli import sweep_exit_code
from collectors.schemas import (
    CorporateActionRow,
    DailyBarRow,
    NewsItem,
    NewsJudgeStats,
    NewsJudgmentRow,
    PriorJudgment,
    StockRecord,
    SupplyDemandRow,
    SweepStats,
)


def test_row_fields_match_storage_columns():
    assert list(DailyBarRow._fields) == storage.DAILY_BAR_COLUMNS
    assert list(SupplyDemandRow._fields) == storage.SUPPLY_DEMAND_COLUMNS
    assert list(CorporateActionRow._fields) == storage.CORPORATE_ACTION_COLUMNS
    assert list(NewsJudgmentRow._fields) == storage._NEWS_JUDGMENTS_COLS


def test_stock_record_keys_match_stocks_cols():
    assert list(StockRecord.__annotations__) == storage._STOCKS_COLS
    assert StockRecord.__total__ is False


def test_sweep_stats_covers_judged_keys():
    assert {"done", "failed", "skipped"} <= SweepStats.__optional_keys__
    assert SweepStats.__required_keys__ == frozenset()


def test_news_judge_stats_keys_match_collect():
    expected = {"target", "judged", "parse_failures", "api_failures", "batch_errors", "in_flight",
                *news_judge.USAGE_FIELDS}
    assert set(NewsJudgeStats.__annotations__) == expected


def test_news_item_and_prior_keys():
    assert set(NewsItem.__annotations__) == {"ticker", "title", "content", "published_at"}
    assert set(PriorJudgment.__annotations__) == {"date", "rationale"}


def test_typeddicts_are_plain_dicts_at_runtime():
    stats: SweepStats = {"done": 3, "failed": 0}
    assert type(stats) is dict
    assert sweep_exit_code(stats) == 0
    assert sweep_exit_code(SweepStats(done=0, failed=0)) == 1


def test_row_namedtuple_is_a_plain_tuple():
    row = DailyBarRow("005930", "20261204", 1, 2, 0, 1, 10, 5)
    assert isinstance(row, tuple) and len(row) == len(storage.DAILY_BAR_COLUMNS)
    assert tuple(row) == ("005930", "20261204", 1, 2, 0, 1, 10, 5)
