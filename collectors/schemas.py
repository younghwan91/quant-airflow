"""수집기 사이를 오가는 dict·튜플의 모양을 적은 타입 — 런타임 비용 없음.

``TypedDict`` 는 런타임에 평범한 ``dict`` 다. 그래서 만드는 쪽(``stats = {"done": 0, ...}``)을
바꾸지 않고 함수 시그니처에만 붙였다. ``NamedTuple`` 행 타입은 ``storage`` 의 upsert 컬럼 순서를
**이름으로** 적은 것이다 — 수집기는 지금도 평범한 튜플을 만들고, 이 타입은
``tests/test_schemas.py`` 가 ``storage`` 컬럼 목록과 한 글자도 다르지 않은지 확인하는 기준이다
(튜플 위치가 컬럼이므로 순서가 어긋나면 값이 엉뚱한 컬럼에 들어간다).

stdlib 만 쓰고 ``collectors`` 의 다른 모듈을 import 하지 않는다(잎 모듈). 설계는
``docs/design/typed-config.md``.
"""

from __future__ import annotations

from typing import NamedTuple, TypedDict

# ───────────────────────────────────────────────────────────── 스윕·통계


class SweepStats(TypedDict, total=False):
    """키움 전종목·업종 스윕의 집계 — ``kiwoom_cli.sweep_exit_code``·``storage.progress_line`` 입력.

    수집기마다 쓰는 키가 조금씩 다르다(``daily_bars`` 는 ``events``, ``short_credit`` 은
    ``ss_rows``·``cb_rows``, ``combined`` 은 ``unpaired``·``empty``). 판정은 ``done``·``failed``·``skipped``·
    ``unpaired``·``empty`` 만 보고 없는 키는 0 이다.
    """

    done: int
    failed: int
    skipped: int
    unpaired: int
    empty: int
    rows: int
    events: int
    ss_rows: int
    cb_rows: int


class NewsJudgeStats(TypedDict):
    """``news_judge.collect`` 가 돌려주는 집계. 토큰 키 넷은 ``news_judge.USAGE_FIELDS`` 와 같다."""

    target: int
    judged: int
    parse_failures: int
    api_failures: int
    batch_errors: int
    in_flight: int
    input_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int
    output_tokens: int


# ───────────────────────────────────────────────────────────── 레코드 dict


class StockRecord(TypedDict, total=False):
    """``stocks`` 마스터 한 종목 — ``supply_demand.fetch_stock_list`` 가 만들고 ``storage.upsert_stocks`` 가 쓴다.

    ``upsert_stocks`` 는 없는 키를 NULL 로 넣으므로 ``total=False`` 다. 키 목록은
    ``storage._STOCKS_COLS`` 와 같다.
    """

    code: str
    name: str
    market: str
    sector: str
    kind: str


class NewsItem(TypedDict):
    """LLM 판정 대상 한 건 — ``news_judge._pending_items`` 가 만들고 ``build_prompt`` 가 읽는다."""

    ticker: str
    title: str
    content: str
    published_at: str


class PriorJudgment(TypedDict):
    """같은 종목의 이전 판단(재탕 판별 맥락) — ``news_judge._prior_context`` 의 원소."""

    date: str
    rationale: str


# ───────────────────────────────────────────────────────────── upsert 행(컬럼 순서)


class DailyBarRow(NamedTuple):
    """``daily_bars``(·``daily_bars_raw``) 한 행 — ``storage.DAILY_BAR_COLUMNS`` 순서.

    ``trade_value`` 는 **백만원**이다(``minute_bars`` 는 원, CLAUDE.md §3).
    """

    code: str
    date: str
    open: int
    high: int
    low: int
    close: int
    volume: int
    trade_value: int


class SupplyDemandRow(NamedTuple):
    """``supply_demand`` 한 행 — ``storage.SUPPLY_DEMAND_COLUMNS`` 순서. 투자자 컬럼은 순매매 **수량(주)**.

    ``individual`` 등은 네이버 원천이면 NULL 일 수 있다(NULL ≠ 0, CLAUDE.md §3).
    """

    code: str
    date: str
    close: int
    flu_rt: float
    acc_trde_qty: int
    individual: int | None
    foreign_: int | None
    institution: int | None
    fnnc_invt: int | None
    insrnc: int | None
    invtrt: int | None
    bank: int | None
    penfnd_etc: int | None
    samo_fund: int | None
    natn: int | None
    etc_corp: int | None


class CorporateActionRow(NamedTuple):
    """``corporate_actions`` 한 행 — ``storage.CORPORATE_ACTION_COLUMNS`` 순서."""

    code: str
    date: str
    upd_stkpc_tp: str
    upd_rt: float | None
    kind: str | None


class NewsJudgmentRow(NamedTuple):
    """``news_judgments`` 한 행 — ``storage._NEWS_JUDGMENTS_COLS`` 순서(``news_judge._collect_ended`` 가 만든다)."""

    source_type: str
    source_id: str
    ticker: str
    event_type: str
    sentiment_direction: int
    related_codes: str
    is_stale_repeat: bool
    first_seen_date: str | None
    price_impact_likely: bool
    rationale: str
    model_id: str
    prompt_version: str
    knowledge_date: str
    confidence: int
    judged_at: str
