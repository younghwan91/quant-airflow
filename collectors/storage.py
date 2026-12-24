"""Storage layer for collected datasets — sqlite or Postgres/TimescaleDB (write side).

Defines the schema and upsert helpers used by ``collectors/*.py``. Collectors
produce plain records; this module persists them idempotently on natural
keys. ``connect()`` dispatches on the connection string: a
``postgresql://``/``postgres://`` DSN opens Postgres (psycopg2, imported
lazily so sqlite-only use never needs it installed); anything else opens a
local sqlite file exactly as before.

This is an intentionally independent copy of the write-side half of
kr-quant's ``kr_quant/storage.py`` (kr-quant keeps the read-side half:
``connect``/``market_cap_asof``/``market_cap_asof_bulk``) — small enough that
duplicating it is simpler than introducing a shared package between the two
repos.
"""

from __future__ import annotations

import os
import sqlite3
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from .schemas import StockRecord, SweepStats
from .settings import DB_ENV_REF_PREFIX, LIMITS

_PG_PREFIXES = ("postgresql://", "postgres://")

# ka10059 (투자자기관별종목별) net-buy fields → DB columns.
# Order matters: it defines the column order for ``supply_demand`` inserts.
#
# **단위: 순매매 수량(주). 금액이 아니다.** 수집기가 amt_qty_tp="2"(수량)로
# 부르기 때문이다. 금액으로 쓰려면 종가를 곱하되, 참값은 VWAP 가중이므로 근사다.
#
# ``natn``(국가)은 실측상 값이 들어온 적이 없다 — 최근 90일 157,532행 전부 0이다
# (2026-08-27). 컬럼은 벤더 응답 모양을 보존하려고 남겨두지만, 이걸 화면에 그리면
# 항상 빈 값이다.
INVESTOR_COLUMNS: dict[str, str] = {
    "individual": "ind_invsr",   # 개인
    "foreign_": "frgnr_invsr",   # 외국인
    "institution": "orgn",       # 기관계
    "fnnc_invt": "fnnc_invt",    # 금융투자
    "insrnc": "insrnc",          # 보험
    "invtrt": "invtrt",          # 투신
    "bank": "bank",              # 은행
    "penfnd_etc": "penfnd_etc",  # 연기금 등
    "samo_fund": "samo_fund",    # 사모펀드
    "natn": "natn",              # 국가
    "etc_corp": "etc_corp",      # 기타법인
}

SUPPLY_DEMAND_COLUMNS: list[str] = [
    "code",
    "date",
    "close",
    "flu_rt",
    "acc_trde_qty",
    *INVESTOR_COLUMNS.keys(),
]

# ka10081 (주식일봉차트) candle fields → DB columns. Order defines insert order.
DAILY_BAR_COLUMNS: list[str] = [
    "code",
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trade_value",
]

_INVESTOR_COL_DDL = ",\n            ".join(f"{c} INTEGER" for c in INVESTOR_COLUMNS)

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS stocks (
    code   TEXT PRIMARY KEY,
    name   TEXT,
    market TEXT,
    sector TEXT,
    kind   TEXT
);
CREATE TABLE IF NOT EXISTS supply_demand (
    code         TEXT NOT NULL,
    date         TEXT NOT NULL,
    close        INTEGER,
    -- 등락률 × 100 (bp). 175 = +1.75%, -309 = -3.09% — **백분율이 아니다.**
    -- 벤더(ka10059) 표기를 그대로 저장한다. 그대로 % 로 읽으면 100배가 되고,
    -- 실제로 하류에서 +1301% 가 찍힌 적이 있다(2026-08-27, kr-quant 뷰어).
    flu_rt       REAL,
    acc_trde_qty INTEGER,       -- 거래량(주). daily_bars.volume 과 같은 값이다.
    -- 아래 투자자별 순매매는 전부 **수량(주)** 이지 금액이 아니다 — 수집기가
    -- ka10059 를 amt_qty_tp="2"(수량)로 부른다. 금액이 필요하면 종가를 곱해야
    -- 하고, 참값은 VWAP 가중이라 그 환산은 근사다.
    {_INVESTOR_COL_DDL},
    source       TEXT NOT NULL DEFAULT 'kiwoom',  -- kiwoom(전체) / naver(폐지 부분: 기관·외국인만)
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_sd_date ON supply_demand(date);
-- source: 'kiwoom' = 상장 종목(ka10081, trade_value 는 보고된 거래대금),
--         'naver'  = 상장폐지 종목 백필(siseJson, trade_value 는 close*volume/1e6 근사).
-- 폐지 종목이 이 테이블에 들어오는 이유는 생존편향이다 — 수집 소스가 현재 상장 종목만
-- 돌려주므로, 그냥 두면 백테스트가 살아남은 회사만 보고 성적을 잰다.
CREATE TABLE IF NOT EXISTS daily_bars (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    open        INTEGER,
    high        INTEGER,
    low         INTEGER,
    close       INTEGER,
    volume      INTEGER,
    trade_value INTEGER,
    source      TEXT NOT NULL DEFAULT 'kiwoom',
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_db_date ON daily_bars(date);
CREATE TABLE IF NOT EXISTS daily_bars_raw (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    open        INTEGER,
    high        INTEGER,
    low         INTEGER,
    close       INTEGER,
    volume      INTEGER,
    trade_value INTEGER,
    source      TEXT NOT NULL DEFAULT 'kiwoom_raw',   -- upd_stkpc_tp=0 무수정(026)
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS daily_bars_delisted_naver (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    open        INTEGER,
    high        INTEGER,
    low         INTEGER,
    close       INTEGER,
    volume      INTEGER,
    trade_value INTEGER,                                 -- 백만원, close×volume 근사
    source      TEXT NOT NULL DEFAULT 'naver_adj',       -- 폐지 종목 수정가격(028)
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS daily_bars_listed_naver (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    open        INTEGER,
    high        INTEGER,
    low         INTEGER,
    close       INTEGER,
    volume      INTEGER,
    trade_value INTEGER,
    source      TEXT NOT NULL DEFAULT 'naver_adj',       -- 상장 종목 수정가격, v2 이벤트 추정 기준(037)
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS program_trading (
    code         TEXT NOT NULL,
    date         TEXT NOT NULL,
    close        INTEGER,
    volume       INTEGER,
    prm_sell_amt INTEGER,     -- 백만원
    prm_buy_amt  INTEGER,
    prm_net_amt  INTEGER,
    prm_sell_qty INTEGER,     -- 주
    prm_buy_qty  INTEGER,
    prm_net_qty  INTEGER,
    stex_tp      TEXT,
    source       TEXT NOT NULL DEFAULT 'kiwoom_ka90013',   -- 033
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS naver_investor_trend (
    code               TEXT NOT NULL,
    date               TEXT NOT NULL,
    close              INTEGER,
    volume             INTEGER,
    foreign_hold_ratio REAL,
    foreign_net        INTEGER,
    institution_net    INTEGER,
    individual_net     INTEGER,
    source             TEXT NOT NULL DEFAULT 'naver_mstock',     -- 032
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS naver_research_reports (
    research_id     INTEGER PRIMARY KEY,
    code            TEXT,
    item_name       TEXT,
    broker          TEXT,
    write_date      TEXT,
    title           TEXT,
    category        TEXT,
    opinion         TEXT,
    goal_price      INTEGER,
    prev_goal_price INTEGER,
    price_at_write  INTEGER,
    attach_url      TEXT,
    source          TEXT NOT NULL DEFAULT 'naver_research'    -- 032
);
CREATE TABLE IF NOT EXISTS kind_delistings (
    code        TEXT NOT NULL,
    delist_date TEXT NOT NULL,
    name        TEXT,
    reason      TEXT,
    PRIMARY KEY (code, delist_date)
);
CREATE TABLE IF NOT EXISTS corporate_actions (
    code         TEXT NOT NULL,
    date         TEXT NOT NULL,
    upd_stkpc_tp TEXT NOT NULL,     -- ka10081 수정주가구분(비트 합, 027)
    upd_rt       REAL,              -- 수정비율 % — 그날 이전 가격 × (1 + upd_rt/100)
    kind         TEXT,
    source       TEXT NOT NULL DEFAULT 'kiwoom_ka10081',
    fetched_at   TEXT DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS short_selling (
    code            TEXT NOT NULL,
    date            TEXT NOT NULL,
    close           INTEGER,
    volume          INTEGER,
    short_qty       INTEGER,   -- 당일 공매도 수량 (shrts_qty)
    short_balance   INTEGER,   -- 요청 시작일부터 누적 공매도량, 잔고가 아니다 (ovr_shrts_qty)
    short_ratio     REAL,      -- 공매도 비중 % (trde_wght)
    short_avg_price INTEGER,   -- 공매도 평균가 (shrts_avg_pric)
    short_value     INTEGER,   -- 공매도 거래대금 (shrts_trde_prica)
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_ss_date ON short_selling(date);
CREATE TABLE IF NOT EXISTS credit_balance (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    close       INTEGER,
    new_qty     INTEGER,   -- 신규 신용매수 (new)
    repay_qty   INTEGER,   -- 상환 (rpya)
    balance_qty INTEGER,   -- 신용잔고 수량 (remn)
    balance_amt INTEGER,   -- 신용잔고 금액 (amt)
    balance_rt  REAL,      -- 신용잔고율 % (remn_rt)
    credit_rt   REAL,      -- 신용비율 % (shr_rt)
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_cb_date ON credit_balance(date);
CREATE TABLE IF NOT EXISTS sector_index (
    code        TEXT NOT NULL,  -- 업종코드 (001=KOSPI 종합, 101=KOSDAQ 종합 등)
    name        TEXT,
    date        TEXT NOT NULL,
    open        INTEGER,
    high        INTEGER,
    low         INTEGER,
    close       INTEGER,
    volume      INTEGER,
    trade_value INTEGER,
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_si_date ON sector_index(date);
CREATE TABLE IF NOT EXISTS shares_outstanding_history (
    code               TEXT NOT NULL,
    date               TEXT NOT NULL,
    shares_outstanding INTEGER,  -- sqlite INTEGER is dynamically 64-bit already;
    source             TEXT NOT NULL DEFAULT 'kiwoom',  -- kiwoom/krx/dart(폐지 백필)
    knowledge_date     TEXT,     -- DART 는 기준일(date)과 공시 접수일이 다르다
    PRIMARY KEY (code, date)     -- Postgres side (init_timescale.sql) must use BIGINT, not INTEGER(32bit) — 삼성전자(58억주) overflows it
);
CREATE INDEX IF NOT EXISTS idx_sh_date ON shares_outstanding_history(date);
CREATE TABLE IF NOT EXISTS shares_original_filing (   -- migration 039, dart_shares --original
    code              TEXT NOT NULL,
    date              TEXT NOT NULL,      -- shares_outstanding_history.date 와 같은 기준일
    first_public_date TEXT NOT NULL,      -- 원본 정기보고서 접수일
    rcept_no          TEXT NOT NULL,      -- 원본 접수번호
    shares_original   INTEGER NOT NULL,   -- 원본 원문의 발행주식총수(보통주)
    PRIMARY KEY (code, date)
);
CREATE TABLE IF NOT EXISTS earnings (
    code            TEXT NOT NULL,
    period          TEXT NOT NULL,   -- e.g. '2020Q1'
    avail_date      TEXT,            -- lookahead-safe availability date (period-end + filing lag)
    knowledge_date  TEXT NOT NULL,   -- 이 값을 우리가 알게 된 날 (수집일). 정정공시는 새 행으로 쌓인다.
    netinc          REAL,
    netinc_prior    REAL,
    revenue         REAL,
    revenue_prior   REAL,
    op_income       REAL,
    op_income_prior REAL,
    PRIMARY KEY (code, period, knowledge_date)
);
CREATE INDEX IF NOT EXISTS idx_earnings_avail_date ON earnings(avail_date);
CREATE INDEX IF NOT EXISTS idx_earnings_asof ON earnings(code, period, knowledge_date DESC);
CREATE TABLE IF NOT EXISTS consensus (
    code         TEXT NOT NULL,
    date         TEXT NOT NULL,   -- 스냅샷 수집일 (오늘)
    target_mean  REAL,            -- 목표주가 평균
    recomm_mean  REAL,            -- 투자의견 평균 (1~5, 5=강력매수)
    base_date    TEXT,            -- 컨센서스 기준일(네이버 createDate)
    fwd_eps      REAL,            -- 향후 컨센서스 EPS
    prev_eps     REAL,            -- 직전 확정 EPS
    est_year     TEXT,            -- fwd_eps가 가리키는 연도(예: '202612')
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_consensus_date ON consensus(date);
CREATE TABLE IF NOT EXISTS daily_bars_adjusted (
    code        TEXT NOT NULL,
    date        TEXT NOT NULL,
    open        REAL,   -- price_adjust.adjust_prices()의 back-adjust 배수 적용 후이므로
    high        REAL,   -- daily_bars(원자료, INTEGER)와 달리 REAL — 분할비율이 실수라 정수로
    low         REAL,   -- 안 떨어짐(예: 1주→4주 분할이면 종가가 1/4배가 됨)
    close       REAL,
    volume      INTEGER,      -- 기본은 미조정 원본 거래량 그대로(adjust_volume=False)
    trade_value INTEGER,      -- 거래대금은 가격조정과 무관(가격×수량이 아니라 원 보고값)
    source      TEXT NOT NULL DEFAULT 'kiwoom',  -- daily_bars.source 전파(근사 거래대금 식별)
    PRIMARY KEY (code, date)
);
CREATE INDEX IF NOT EXISTS idx_dba_date ON daily_bars_adjusted(date);
-- 백필 소스가 "이 코드는 조회해봤고 자료가 없더라"를 기록하는 곳.
-- **소스마다 컬럼을 늘리지 않는다.** 예전엔 delisted_stocks 에 naver_checked(004)
-- → dart_checked·naver_sd_checked(007) 로 컬럼을 붙여갔고, 007 주석이 스스로
-- "004 와 같은 병, 같은 약"이라고 적고 있다. 소스가 하나 늘 때마다 마이그레이션 +
-- 컬럼 + 함수 사본 + 대상쿼리의 NOT EXISTS 절이 같이 늘었다.
-- 게다가 그 컬럼들은 delisted_stocks 에 있어서 **상장 종목에는 쓸 수가 없었다** —
-- dart_shares --listed 가 자료 없는 60종목을 매번 다시 조회하던 이유다.
-- 여기서는 (code, source) 한 쌍이라 새 소스가 문자열 하나로 끝난다.
CREATE TABLE IF NOT EXISTS backfill_markers (
    code         TEXT NOT NULL,
    source       TEXT NOT NULL,   -- storage.CHECKED_* 상수
    checked_date TEXT NOT NULL,   -- 조회해봤고 자료가 없던 날
    PRIMARY KEY (code, source)
);
CREATE TABLE IF NOT EXISTS delisted_stocks (
    code            TEXT NOT NULL,
    name            TEXT,
    market          TEXT,
    last_trade_date TEXT,   -- daily_bars 기준 마지막 거래일(상장폐지일 근사), 이력 없으면 NULL
    naver_checked   TEXT,   -- 네이버 조회했으나 우리 구간 내 데이터 없던 날(NULL=미확인)
    dart_checked    TEXT,   -- DART 조회했으나 주식수 자료가 없던 날(NULL=미확인)
    naver_sd_checked TEXT,  -- 네이버 수급을 조회했으나 빈 응답이던 날(NULL=미확인)
    PRIMARY KEY (code)
);
-- krx-news-client(pip)로 수집한 뉴스 히스토리 — 백테스팅+실매매, 추후 LLM
-- 매매판단용(migrations/010 참고). id 는 make_article_id(source, url)라 안정적이라
-- 같은 기사가 여러 피드/크롤링 주기에서 다시 들어와도 upsert가 같은 행을 갱신한다.
-- Postgres 쪽(init_timescale.sql)은 published_at 이 하이퍼테이블 파티션 컬럼이라
-- PK 에 포함하지만, sqlite 는 하이퍼테이블 제약이 없으므로 id 하나만 PK로 둔다.
CREATE TABLE IF NOT EXISTS news_articles (
    id           TEXT NOT NULL,
    source       TEXT NOT NULL,
    category     TEXT,
    title        TEXT NOT NULL,
    url          TEXT NOT NULL,
    content      TEXT,
    summary      TEXT,
    author       TEXT,
    published_at TEXT NOT NULL,
    collected_at TEXT NOT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS idx_news_articles_published_at ON news_articles(published_at);
CREATE TABLE IF NOT EXISTS news_article_tickers (
    article_id TEXT NOT NULL,
    ticker     TEXT NOT NULL,
    PRIMARY KEY (article_id, ticker)
);
CREATE INDEX IF NOT EXISTS idx_nat_ticker ON news_article_tickers(ticker);
-- 토스 종목별 뉴스 피드(migrations/015) — "어느 종목 피드에 떴나" 와 종목별 수집 원장.
CREATE TABLE IF NOT EXISTS news_company_feed (
    article_id       TEXT NOT NULL,
    code             TEXT NOT NULL,
    first_seen_at    TEXT NOT NULL,
    source           TEXT NOT NULL,
    inserted_article INTEGER NOT NULL,
    PRIMARY KEY (article_id, code)
);
CREATE INDEX IF NOT EXISTS idx_ncf_code ON news_company_feed(code);
CREATE TABLE IF NOT EXISTS news_company_feed_fetches (
    code        TEXT NOT NULL,
    run_started TEXT NOT NULL,
    since       TEXT NOT NULL,
    status      TEXT NOT NULL,
    oldest_at   TEXT,
    n_rows      INTEGER NOT NULL,
    finished_at TEXT NOT NULL,
    source      TEXT NOT NULL,
    PRIMARY KEY (code, run_started)
);
-- krx-news-client(pip)의 DartScraper.scrape_disclosures()로 수집한 DART 공시
-- (migrations/011 참고). NewsArticle과 필드가 달라(회사·티커·공시유형) 별도 테이블로
-- 둔다 — ticker가 DART API의 stock_code를 그대로 쓰므로 news_articles와 달리
-- 정규화 없이 컬럼 하나로 충분하다(공시 1건=발행사 1곳).
CREATE TABLE IF NOT EXISTS disclosures (
    id              TEXT NOT NULL,
    source          TEXT NOT NULL,
    title           TEXT NOT NULL,
    url             TEXT NOT NULL,
    company         TEXT,
    ticker          TEXT,
    disclosure_type TEXT,
    published_at    TEXT NOT NULL,
    collected_at    TEXT NOT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS idx_disclosures_ticker ON disclosures(ticker);
CREATE INDEX IF NOT EXISTS idx_disclosures_published_at ON disclosures(published_at);
CREATE TABLE IF NOT EXISTS news_judgments (
    source_type         TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    ticker              TEXT NOT NULL,
    event_type          TEXT NOT NULL,
    sentiment_direction INTEGER NOT NULL,
    related_codes       TEXT NOT NULL DEFAULT '[]',
    is_stale_repeat     BOOLEAN NOT NULL DEFAULT 0,
    first_seen_date     TEXT,
    price_impact_likely BOOLEAN NOT NULL DEFAULT 0,
    rationale           TEXT NOT NULL DEFAULT '',
    model_id            TEXT NOT NULL,
    prompt_version      TEXT NOT NULL,
    knowledge_date      TEXT NOT NULL,
    confidence          INTEGER,          -- LLM 자체 확신도 0~100 (013, NULL=013 이전 행)
    judged_at           TEXT,             -- generate() 응답 시각 UTC ISO (013, NULL=013 이전 행)
    PRIMARY KEY (source_type, source_id, ticker, prompt_version)
);
CREATE INDEX IF NOT EXISTS idx_news_judgments_ticker ON news_judgments(ticker);
CREATE INDEX IF NOT EXISTS idx_news_judgments_knowledge_date ON news_judgments(knowledge_date);
CREATE TABLE IF NOT EXISTS news_judge_batches (
    batch_id        TEXT PRIMARY KEY,   -- Message Batches id — create 직후 곧바로 기록(019)
    model_id        TEXT NOT NULL,
    prompt_version  TEXT NOT NULL,
    submitted_at    TEXT NOT NULL,      -- UTC ISO
    items           TEXT NOT NULL,      -- JSON [[source_type, source_id, ticker], ...] — custom_id r0, r1, … 순서
    collected_at    TEXT                -- NULL = 아직 수거 안 함
);
CREATE TABLE IF NOT EXISTS earnings_disclosures (
    code       TEXT NOT NULL,
    period     TEXT NOT NULL,      -- earnings.period 와 같은 'YYYYQn'
    kind       TEXT NOT NULL,      -- prelim | pl_change | periodic (020)
    rcept_dt   TEXT NOT NULL,
    rcept_no   TEXT NOT NULL,
    report_nm  TEXT NOT NULL,
    PRIMARY KEY (code, period, kind)
);
-- DART 정기보고서 원문 파싱 실적 2007~2015(034, collectors/dart_doc·dart_doc_run). 레코드 = 공시 한 건,
-- knowledge_date = 접수일(정정은 정정본 접수일 — 새 행). 불리언은 0/1, flags·src 는 JSON 문자열(Postgres 는 TEXT[]·JSONB).
CREATE TABLE IF NOT EXISTS earnings_dart_doc (
    code                  TEXT NOT NULL,
    period                TEXT NOT NULL,
    knowledge_date        TEXT NOT NULL,
    rcept_no              TEXT NOT NULL,
    is_correction         INTEGER NOT NULL,
    basis                 TEXT,
    netinc                REAL,
    derived               INTEGER NOT NULL DEFAULT 0,
    basis_ctrl            TEXT,
    netinc_ctrl           REAL,
    derived_ctrl          INTEGER NOT NULL DEFAULT 0,
    ctrl_q                REAL,
    ctrl_ytd              REAL,
    ctrl_q_derived        INTEGER NOT NULL DEFAULT 0,
    cfs_q                 REAL,
    cfs_ytd               REAL,
    cfs_q_derived         INTEGER NOT NULL DEFAULT 0,
    ofs_q                 REAL,
    ofs_ytd               REAL,
    ofs_q_derived         INTEGER NOT NULL DEFAULT 0,
    ytd_start             TEXT,
    netinc_prior          REAL,
    netinc_ctrl_prior     REAL,
    ctrl_prior_q          REAL,
    cfs_prior_q           REAL,
    ofs_prior_q           REAL,
    prior_basis_note      TEXT,
    shares_common         INTEGER,
    shares_preferred      INTEGER,
    shares_total          INTEGER,
    shares_asof           TEXT,
    shares_asof_inferred  INTEGER NOT NULL DEFAULT 0,
    shares_method         TEXT,
    src                   TEXT,
    flags                 TEXT NOT NULL DEFAULT '[]',
    source                TEXT NOT NULL DEFAULT 'dart_doc',
    PRIMARY KEY (code, period, knowledge_date)
);
CREATE TABLE IF NOT EXISTS wics_membership (
    date         TEXT NOT NULL,
    code         TEXT NOT NULL,
    sector_cd    TEXT NOT NULL,
    sector_nm    TEXT,
    industry_cd  TEXT,
    industry_nm  TEXT,
    wi26_cd      TEXT,
    wi26_nm      TEXT,
    source       TEXT NOT NULL DEFAULT 'wiseindex',
    PRIMARY KEY (date, code)
);
CREATE TABLE IF NOT EXISTS index_notices (
    bbs_seq      INTEGER PRIMARY KEY,
    posted_date  TEXT NOT NULL,
    title        TEXT NOT NULL,
    body         TEXT,
    attachments  TEXT,
    fetched_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS index_changes (
    index_name      TEXT NOT NULL,
    effective_date  TEXT NOT NULL,
    action          TEXT NOT NULL,      -- add | drop (021)
    code            TEXT NOT NULL,
    isin            TEXT,
    name            TEXT,
    announce_date   TEXT NOT NULL,
    bbs_seq         INTEGER NOT NULL,
    PRIMARY KEY (index_name, effective_date, action, code)
);
CREATE TABLE IF NOT EXISTS index_constituents (
    index_name      TEXT NOT NULL,
    effective_date  TEXT NOT NULL,
    code            TEXT NOT NULL,
    isin            TEXT,
    name            TEXT,
    announce_date   TEXT NOT NULL,
    bbs_seq         INTEGER NOT NULL,
    PRIMARY KEY (index_name, effective_date, code)
);
"""


def default_db_path() -> Path:
    """Default DB location: ``<repo>/data/kr_quant.db`` (gitignored).

    Returns:
        로컬 sqlite 기본 경로(존재 여부는 보지 않는다).
    """
    return Path(__file__).resolve().parents[1] / "data" / "kr_quant.db"


def resolve_db_ref(db_path: str | Path | None) -> str | Path | None:
    """``env:<이름>`` 센티널이면 그 환경변수 값으로 바꾸고, 아니면 그대로 돌려준다.

    ``dags/_common.run_collector`` 는 DSN 을 argv 에 싣지 않으려고 ``--db env:KR_QUANT_DB``
    를 넘기고 DSN 은 환경변수 ``KR_QUANT_DB`` 로 준다(AUDIT M-03, ``collectors.proc.hide_db_dsn``).
    직접 실행에서 ``--db postgresql://...``·sqlite 경로를 주는 쓰임은 그대로다.

    Args:
        db_path: ``--db`` 값(DSN·sqlite 경로·센티널) 또는 ``None``.

    Returns:
        센티널이면 환경변수 값, 아니면 ``db_path`` 그대로.

    Raises:
        RuntimeError: 센티널이 가리키는 환경변수가 없거나 비었을 때. 조용히 sqlite
            파일 ``env:KR_QUANT_DB`` 를 만들어 빈 DB 를 보는 것보다 크게 죽는 게 낫다(CLAUDE.md §5).
            메시지에는 변수 이름만 담는다(DSN 은 담지 않는다).
    """
    if not (isinstance(db_path, str) and db_path.startswith(DB_ENV_REF_PREFIX)):
        return db_path
    name = db_path[len(DB_ENV_REF_PREFIX):]
    value = os.environ.get(name) if name else None
    if not value:
        raise RuntimeError(
            f"--db {db_path}: 환경변수 {name or '(이름 없음)'} 가 없거나 비어 있다 — "
            "DAG 에선 run_collector 가 넣는다. 직접 실행이면 DSN·sqlite 경로를 --db 에 주거나 그 변수를 export 한다"
        )
    return value


def connect(db_path: str | Path | None = None) -> Any:
    """Open a connection with row access.

    ``db_path`` starting with ``postgresql://``/``postgres://`` opens Postgres
    (e.g. TimescaleDB) via psycopg2. Anything else is treated as a sqlite file
    path (default: ``<repo>/data/kr_quant.db``, dirs created as needed).
    ``env:<NAME>`` (e.g. ``env:KR_QUANT_DB``) is first replaced by that
    environment variable's value — see :func:`resolve_db_ref`.

    Args:
        db_path: Postgres DSN, sqlite 파일 경로, 또는 ``env:<이름>`` 센티널.
            비우면 :func:`default_db_path`.

    Returns:
        psycopg2 connection(Postgres) 또는 ``row_factory=sqlite3.Row`` 이고
        ``SCHEMA`` 가 적용된 ``sqlite3.Connection``.

    Raises:
        RuntimeError: ``env:`` 센티널의 환경변수가 없을 때(:func:`resolve_db_ref`).
    """
    db_path = resolve_db_ref(db_path)
    if isinstance(db_path, str) and db_path.startswith(_PG_PREFIXES):
        import psycopg2  # noqa: PLC0415 — optional dep, only needed for this path

        con = psycopg2.connect(db_path)
        # Schema (tables, hypertables, compression policy) is provisioned by
        # sql/init_timescale.sql, not here — init_db() only applies to the
        # sqlite path.
        return con

    path = Path(db_path) if db_path else default_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    init_db(con)
    return con


def init_db(con: sqlite3.Connection) -> None:
    """sqlite 연결에 ``SCHEMA`` 를 적용하고 커밋한다(``IF NOT EXISTS`` 라 멱등).

    Postgres 스키마는 ``sql/init_timescale.sql`` + 마이그레이션이 정본이라 여기서 만들지 않는다.

    Args:
        con: sqlite 연결.
    """
    con.executescript(SCHEMA)
    con.commit()


def _is_pg(con: Any) -> bool:
    """연결이 Postgres(psycopg2) 쪽인지 판정한다.

    Args:
        con: sqlite3 또는 psycopg2 연결.

    Returns:
        ``sqlite3.Connection`` 이 아니면 ``True``.
    """
    return not isinstance(con, sqlite3.Connection)


def fetchone(con: Any, sql: str, params: tuple) -> tuple | None:
    """sqlite3/psycopg2 양쪽에서 한 행을 읽는다 (``?`` 파라미터로 통일).

    sqlite3 는 ``con.execute()`` 와 ``?`` 를, psycopg2 는 ``con.cursor().execute()``
    와 ``%s`` 를 쓴다. **이 차이가 이 레포에서 반복해서 사고를 냈다** — 콜렉터마다
    sqlite 전용 헬퍼를 따로 쓰다가 Postgres 에서 `AttributeError: 'connection'
    object has no attribute 'execute'` 로 죽는 패턴이다:

    - `daily_bars` 의 `--update` 경로 (2026-07-17, `daily_collection_catchup` 이
      paused 로 방치돼 있던 원인)
    - `supply_demand._has_recent_rows` (잠복이었다 — 두 DAG 가 `--resume` 을 안
      넘겨서 안 터졌을 뿐이고, `combined --resume` 은 Postgres 로 이걸 부른다.
      지금은 이 함수를 쓴다)

    그래서 구현을 여기 하나로 모은다. 새 콜렉터는 이걸 쓴다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        sql: ``?`` 자리표시자를 쓴 SQL. Postgres 에선 ``%s`` 로 바꿔 실행한다.
        params: 자리표시자 값.

    Returns:
        첫 행, 없으면 ``None``.
    """
    if _is_pg(con):
        with con.cursor() as cur:
            cur.execute(sql.replace("?", "%s"), params)
            return cur.fetchone()
    return con.execute(sql, params).fetchone()


def fetchall(con: Any, sql: str, params: tuple = ()) -> list[tuple]:
    """:func:`fetchone` 의 다행 짝 — 여러 행을 sqlite3/psycopg2 양쪽에서 읽는다.

    ``fetchone`` 만 있던 동안 콜렉터들은 다행 조회를 만날 때마다 ``if _is_pg(con):
    with con.cursor() ...`` 분기를 손으로 다시 썼다(daily_bars·dart_shares·
    naver_delisted_bars·naver_supply_demand·krx_delisted). ``krx_shares`` 는 아예
    **네 번째 백엔드 판정식**(``con.__class__.__module__.startswith("psycopg")``)까지
    직접 만들었다 — ``fetchone`` 의 docstring 이 막으려던 드리프트가 다행 쪽에서
    그대로 재발한 것이다. 그래서 여기 하나로 모은다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        sql: ``?`` 자리표시자를 쓴 SQL. Postgres 에선 ``%s`` 로 바꿔 실행한다.
        params: 자리표시자 값.

    Returns:
        결과 행 목록(없으면 빈 목록).
    """
    if _is_pg(con):
        with con.cursor() as cur:
            cur.execute(sql.replace("?", "%s"), params)
            return cur.fetchall()
    return con.execute(sql, params).fetchall()


def execute(con: Any, sql: str, params: tuple = ()) -> None:
    """행을 돌려주지 않는 문장을 실행하고 커밋한다 (``?`` 파라미터로 통일).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        sql: ``?`` 자리표시자를 쓴 SQL. Postgres 에선 ``%s`` 로 바꿔 실행한다.
        params: 자리표시자 값.
    """
    if _is_pg(con):
        with con.cursor() as cur:
            cur.execute(sql.replace("?", "%s"), params)
    else:
        con.execute(sql, params)
    con.commit()


#: ``backfill_markers.source`` 값들 — "이 소스로 조회해봤고 자료가 없더라".
#: 새 백필 소스는 여기에 문자열 하나만 더하면 된다(스키마 변경 없음).
CHECKED_NAVER_BARS = "naver_bars"
CHECKED_NAVER_FLOW = "naver_flow"
CHECKED_DART_SHARES = "dart_shares_delisted"
CHECKED_DART_SHARES_LISTED = "dart_shares_listed"
CHECKED_DART_SHARES_YEAR = "dart_shares_013"   # + ":<연도>" — 그 해 보고서 넷 다 DART 013(dart_shares.year_marker)
CHECKED_LISTED_NAVER = "listed_naver_ref"   # 037: 상장 종목 네이버 수정가 2007-11~2016-09 를 받아 봤다
CHECKED_DELISTED_HIST = "delisted_hist_2006"   # 028: 2006~ 네이버 폐지 일봉을 받아 봤다(자료 유무 무관)
CHECKED_DART_FILING_DATES = "dart_filing_dates"   # 2019~ 접수일을 다 훑었다(earnings_disclosures)


def mark_checked(con: Any, source: str, codes: list[str], today: str) -> None:
    """``codes`` 에 "이 소스로 조회해봤고 자료가 없더라" 마커를 남긴다.

    마커가 없으면 자료가 없는 코드는 결과 행이 안 생겨 제외 조건에도 안 걸리고
    **영원히 재조회된다.** 상장폐지는 과거 사실이라 한 번 없으면 영원히 없고,
    상장 종목의 상장 이전 연도도 마찬가지다.

    ``(code, source)`` 키라 새 소스가 문자열 하나로 끝난다 — 예전처럼
    ``delisted_stocks`` 에 컬럼을 붙이지 않는다. 그 방식은 소스마다 마이그레이션·
    컬럼·함수 사본·대상쿼리 절이 같이 늘었고, 무엇보다 **상장 종목에는 쓸 수가
    없었다**(그 테이블에 상장 종목이 없다).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        source: ``CHECKED_*`` 상수 중 하나.
        codes: 마커를 남길 종목코드. 비면 아무것도 하지 않는다.
        today: ``checked_date`` 로 쓸 날짜 문자열.
    """
    if not codes:
        return
    ph = "%s" if _is_pg(con) else "?"
    rows = [(c, source, today) for c in codes]
    if _is_pg(con):
        import psycopg2.extras  # noqa: PLC0415

        with con.cursor() as cur:
            psycopg2.extras.execute_values(
                cur,
                "INSERT INTO backfill_markers(code,source,checked_date) VALUES %s "
                "ON CONFLICT (code,source) DO UPDATE SET checked_date=EXCLUDED.checked_date",
                rows, page_size=max(len(rows), 100))
    else:
        con.executemany(
            f"INSERT OR REPLACE INTO backfill_markers(code,source,checked_date) "
            f"VALUES({ph},{ph},{ph})", rows)
    con.commit()


def checked_codes(con: Any, source: str) -> set[str]:
    """``source`` 로 이미 조회해봤고 자료가 없던 코드 집합.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        source: ``CHECKED_*`` 상수 중 하나.

    Returns:
        마커가 있는 종목코드 집합.
    """
    return {r[0] for r in fetchall(
        con, "SELECT code FROM backfill_markers WHERE source=?", (source,))}


def universe_query(*, all_codes: bool, top_n: int) -> tuple[str, dict]:
    """수집 대상 종목 유니버스를 고르는 SQL(+파라미터).

    ``all_codes`` 는 ``daily_bars`` 전 종목을 되돌린다 — 최근성 창이 없으므로 오늘
    상장한 종목도 첫날부터 포함된다(신규 상장 특수처리가 필요 없는 이유).
    아니면 최근 90일 평균 거래대금 상위 ``top_n``.

    ``dart_earnings`` 와 ``naver_consensus`` 가 이 문자열을 각자 한 벌씩 들고 있었다.
    유동성 창(90일)과 ADV 정의는 연구 결정이라 한 군데에만 있어야 한다.

    Args:
        all_codes: ``True`` 면 ``daily_bars`` 전 종목.
        top_n: ``all_codes`` 가 아닐 때 고를 상위 종목 수.

    Returns:
        ``(sql, params)`` — ``params`` 는 ``%(n)s`` 이름 자리표시자용 dict(전 종목이면 빈 dict).
    """
    if all_codes:
        return "SELECT DISTINCT code FROM daily_bars ORDER BY code", {}
    return (
        "SELECT code FROM daily_bars "
        "WHERE date >= (SELECT MAX(date) FROM daily_bars) - INTERVAL '90 days' "
        "GROUP BY code ORDER BY AVG(trade_value) DESC LIMIT %(n)s",
        {"n": top_n},
    )


#: 한 INSERT 문에 담을 최대 행 수. execute_values 는 페이지 하나를 통째로 하나의
#: SQL 문자열로 mogrify 하므로, 이 값이 곧 클라이언트 메모리의 상한이다.
_UPSERT_PAGE_SIZE = LIMITS.storage.upsert_page_size  # 1000


def _upsert(
    con: Any,
    table: str,
    cols: list[str],
    records: list[tuple],
    *,
    pk_cols: tuple[str, ...] = ("code", "date"),
    on_conflict: str = "update",
) -> int:
    """Insert/replace ``records`` (tuples ordered by ``cols``) into ``table``.

    sqlite: ``INSERT OR REPLACE``. Postgres: ``INSERT ... ON CONFLICT DO
    UPDATE`` on ``pk_cols`` — same natural-key upsert semantics either way.

    ``on_conflict="nothing"`` 은 기존 행을 보존한다. 폐지 종목 시세 백필처럼
    "이미 있으면 그게 더 신뢰할 수 있는 값"인 경우에 쓴다 — 키움 실측 거래대금을
    네이버 근사치로 덮어쓰지 않기 위함(``naver_delisted_bars``).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        table: 대상 테이블 이름.
        cols: ``records`` 튜플의 컬럼 순서.
        records: 넣을 행들. 비면 0 을 돌려준다.
        pk_cols: Postgres ``ON CONFLICT`` 충돌 키(sqlite 는 테이블의 실제 PK 를 쓴다).
        on_conflict: ``"update"``(덮어쓰기) 또는 ``"nothing"``(기존 행 보존).

    Returns:
        ``"update"`` 면 넘긴 행 수(Postgres 는 배치 안 중복 키를 합친 뒤의 수),
        ``"nothing"`` 이면 실제로 삽입된 행 수.

    Raises:
        ValueError: ``on_conflict`` 가 ``"update"``/``"nothing"`` 이 아닐 때.
        Exception: Postgres 실행 실패는 롤백한 뒤 그대로 다시 올린다.
    """
    if on_conflict not in ("update", "nothing"):
        raise ValueError(f"on_conflict must be 'update' or 'nothing', got {on_conflict!r}")
    if not records:
        return 0
    if _is_pg(con):
        import psycopg2.extras  # noqa: PLC0415 — optional dep, only needed for this path

        # 한 배치에 같은 충돌키가 두 번 들어오면 Postgres 는 그 문장 전체를
        # 거절한다 — "ON CONFLICT DO UPDATE command cannot affect row a second
        # time"(CardinalityViolation). 행 하나가 배치 전체를 날리고, 소스가 같은
        # 응답을 주는 동안엔 재시도도 똑같이 터진다: 2026-09-29 16:05
        # daily_news.collect_dart_disclosures 가 attempt 1·2 를 같은 예외로
        # 실패했다(DART list.json 이 같은 rcept_no 를 한 응답에 두 번 줬다 —
        # published_at 은 날짜 단위라 (id, published_at) 이 그대로 겹친다).
        #
        # 뒤에 온 행을 살린다 — DO UPDATE/INSERT OR REPLACE 의 "나중 값이 이긴다"
        # 와 같은 규약이라 배치를 쪼개 넣었을 때와 결과가 같다.
        #
        # 왜 콜렉터가 아니라 여기인가: 중복을 줄 수 있는 건 DART 뿐이 아니고
        # (키움 전종목 스윕도 같은 종목을 두 번 담을 수 있다), 한 군데서 막으면
        # 새 콜렉터가 이 함정을 다시 밟지 않는다. sqlite 경로는 손대지 않는다 —
        # executemany 는 중복을 그냥 받고, 테이블마다 실제 PK 가 pk_cols 와
        # 다를 수 있다(disclosures 는 sqlite 에서 id 단독 PK).
        pk_idx = [cols.index(c) for c in pk_cols if c in cols]
        if pk_idx:
            by_key = {tuple(r[i] for i in pk_idx): r for r in records}
            if len(by_key) != len(records):
                print(f"⚠️ {table}: 배치 안 중복 충돌키 {len(records) - len(by_key)}건"
                      " — 나중 값으로 합쳤다", flush=True)
                records = list(by_key.values())

        update_cols = [c for c in cols if c not in pk_cols]
        if on_conflict == "nothing" or not update_cols:
            # update_cols가 비면(모든 컬럼이 pk_cols인 순수 연결 테이블, 예:
            # news_article_tickers) "DO UPDATE SET " 뒤에 대입식이 하나도 안
            # 남아 SQL 자체가 깨진다("syntax error at end of input", 2026-09-06
            # daily_news collect_toss_news 실측) — 갱신할 컬럼이 없으니
            # DO NOTHING이 의미상으로도 맞다.
            action = "DO NOTHING"
        else:
            action = "DO UPDATE SET " + ",".join(f"{c}=EXCLUDED.{c}" for c in update_cols)
        sql = (
            f"INSERT INTO {table}({','.join(cols)}) VALUES %s "
            f"ON CONFLICT ({','.join(pk_cols)}) {action}"
        )
        try:
            with con.cursor() as cur:
                # 페이지마다 rowcount 를 **누적**한다. execute_values 에 전체를 한
                # 문장으로 넘기면(page_size=len(records)) rowcount 는 정확하지만
                # 클라이언트가 records 전체를 하나의 SQL 문자열로 mogrify 하므로,
                # 큰 백필(예: 수년치 전종목 일괄 적재)에서 수 GB 짜리 문장이
                # 만들어진다. 페이지를 두되 각 페이지의 rowcount 를 더하면 둘 다
                # 지킨다 — 기본값(100)에 그냥 맡기면 마지막 배치만 반영돼
                # "13,316행 기록"이라 보고해놓고 실제로는 0행인 일이 생긴다(실측).
                affected = 0
                for start in range(0, len(records), _UPSERT_PAGE_SIZE):
                    page = records[start:start + _UPSERT_PAGE_SIZE]
                    psycopg2.extras.execute_values(cur, sql, page, page_size=len(page))
                    affected += cur.rowcount
        except Exception:
            # A failed statement leaves the whole Postgres transaction aborted
            # until rolled back — without this, every later upsert on this
            # connection fails with InFailedSqlTransaction even for unrelated,
            # valid records (cascading one bad row into the entire run).
            con.rollback()
            raise
    else:
        placeholders = ",".join(["?"] * len(cols))
        verb = "INSERT OR IGNORE" if on_conflict == "nothing" else "INSERT OR REPLACE"
        sql = f"{verb} INTO {table}({','.join(cols)}) VALUES({placeholders})"
        cur = con.executemany(sql, records)
        affected = cur.rowcount
    con.commit()
    # DO NOTHING/IGNORE 에서는 실제 삽입 수가 len(records) 보다 적다. len 을 돌려주면
    # "13,316행 기록"이라 보고해놓고 실제로는 0행인 일이 생긴다(실측).
    return affected if on_conflict == "nothing" else len(records)


def _kiwoom_number(s: object) -> str:
    """키움 숫자 문자열에서 ``+`` 를 떼고 겹친 음수 부호 ``--`` 를 ``-`` 로 줄인다. 빈 값은 ``"0"``.

    프로그램 매매 TR 은 음수를 ``"--4756"`` 으로 준다(ka90005 는 scalp-it 실측, ka90013 은 DB 로 추정). ``int()`` 가
    못 읽는 것을 0 으로 삼키던 동안 ``program_trading`` 순매도일 2,747일(005930·000660)이 전부 순매수 0 으로 들어갔다.

    Args:
        s: 부호 붙은 숫자 문자열(또는 아무 값).

    Returns:
        ``int()``·``float()`` 에 넣을 문자열.
    """
    text = str(s or "").replace("+", "").strip()
    return (text[1:] if text.startswith("--") else text) or "0"


def to_int(s: object) -> int:
    """Kiwoom numeric strings (``'+322500'``, ``'-1979879'``, ``'--4756'``, ``''``) → int.

    못 읽는 글자를 0 으로 바꾸지 않는다 — 0 은 "없음" 이지 "모름" 이 아니다(CLAUDE.md §3). NULL 로도 넘기지 않는다:
    upsert 가 이미 있는 맞는 값을 NULL 로 덮고 런은 초록으로 끝난다. 예외면 그 종목만 실패로 세고 기존 행이 남는다.

    Args:
        s: 부호 붙은 숫자 문자열(또는 아무 값).

    Returns:
        정수 값. 빈 값(``None``·``""``)은 0.

    Raises:
        ValueError: 비어 있지 않은데 정수로 읽을 수 없을 때.
    """
    return int(_kiwoom_number(s))


def to_float(s: object) -> float:
    """Kiwoom numeric strings (``'+1.75'``, ``'-3.09'``, ``'--3.09'``, ``''``) → float.

    Args:
        s: 부호 붙은 숫자 문자열(또는 아무 값).

    Returns:
        실수 값. 빈 값은 0.0 — "없음" 을 구분해야 하면 :func:`to_float_or_none`.

    Raises:
        ValueError: 비어 있지 않은데 실수로 읽을 수 없을 때(:func:`to_int` 와 같은 이유).
    """
    return float(_kiwoom_number(s))


def to_float_or_none(s: object) -> float | None:
    """콤마 섞인 숫자 문자열 → float, 파싱 불가면 ``None``.

    :func:`to_float` 와 달리 빈 값·실패를 ``None`` 으로 돌려준다 —
    "값이 0" 과 "값이 없음" 이 다른 재무·컨센서스 필드용이다(0.0 으로 뭉개면
    커버리지 없는 종목이 목표주가 0원으로 보인다). dart_earnings 와
    naver_consensus 가 같은 6줄을 한 벌씩 들고 있었다.

    Args:
        s: 콤마가 섞일 수 있는 숫자 문자열(또는 아무 값).

    Returns:
        실수 값, 파싱할 수 없으면 ``None``. 거짓 값(``None``·``""``·``0``)은
        빈 문자열로 바뀌므로 ``None`` 이 된다.
    """
    text = str(s or "").replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return None


def date_days_ago(days: int) -> str:
    """``days`` 일 전 날짜를 ``YYYYMMDD`` 로 — **항상 날짜를 돌려준다**.

    콜렉터 대여섯 곳이 ``time.strftime("%Y%m%d", time.localtime(time.time() -
    days * 86400))`` 을 각자 썼다. ``date`` 산술로 바꾸면 86400 고정 곱에 있던
    DST 인접 오차도 사라진다.

    ``days == 0`` 은 오늘이다. "창 없음" 을 빈 문자열로 신호하고 싶으면
    :func:`days_ago` 를 쓴다 — **두 규약을 섞으면 안 된다.** 원래 호출부 여섯 곳
    중 넷은 ``if days > 0 else ""`` 로 감싸고 있었고 둘(`short_credit.cutoff`,
    `combined.sd_cutoff`)은 감싸지 않았다. 그 둘에 빈 문자열 규약을 잘못 적용하면
    ``--days 0`` 에서 창 필터가 통째로 풀리고, Postgres 는 ``date >= ''`` 를
    ``invalid input syntax for type date`` 로 거절한다.

    Args:
        days: 며칠 전인지(0 이면 오늘).

    Returns:
        ``YYYYMMDD`` 날짜 문자열.
    """
    return (date.today() - timedelta(days=days)).strftime("%Y%m%d")


def days_ago(days: int) -> str:
    """``days`` 일 전 날짜, 단 ``days <= 0`` 이면 빈 문자열(=창 없음).

    "N일치만 보관" 처럼 0 을 "전량"으로 읽는 호출부용이다. 항상 날짜가 필요하면
    :func:`date_days_ago` 를 쓴다.

    Args:
        days: 며칠 전인지. 0 이하면 창 없음.

    Returns:
        ``YYYYMMDD`` 날짜 문자열, ``days <= 0`` 이면 빈 문자열.
    """
    return date_days_ago(days) if days > 0 else ""


def progress_line(i: int, total: int, started: float, stats: SweepStats, detail: str) -> str:
    """전종목 스윕의 진행 로그 한 줄 — ``[i/n] done= skip= fail= | detail | 속도 | ETA``.

    여섯 콜렉터가 같은 elapsed/rate/ETA 산술을 한 벌씩 들고 있었고 다른 건 가운데
    ``detail`` 조각뿐이었다. ``started`` 는 ``time.monotonic()`` 기준값이다.

    Args:
        i: 지금까지 처리한 종목 수.
        total: 전체 종목 수.
        started: 스윕 시작 시각(``time.monotonic()``).
        stats: ``done``·``skipped``·``failed`` 키를 가진 집계.
        detail: 가운데에 넣을 종목별 설명.

    Returns:
        들여쓰기된 진행 로그 한 줄.
    """
    elapsed = time.monotonic() - started
    rate = i / elapsed if elapsed else 0
    eta = (total - i) / rate / 60 if rate else 0
    return (f"  [{i}/{total}] done={stats['done']} skip={stats['skipped']} "
            f"fail={stats['failed']} | {detail} | {rate:.1f} stk/s | ETA {eta:.1f}m")


_STOCKS_COLS = ["code", "name", "market", "sector", "kind"]


def upsert_stocks(con: Any, stocks: list[StockRecord]) -> int:
    """Insert/replace stock master rows. Returns the number written.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        stocks: ``code``·``name``·``market``·``sector``·``kind`` 키를 가진 dict 들(없는 키는 NULL).

    Returns:
        넘긴 행 수.
    """
    records = [tuple(s.get(c) for c in _STOCKS_COLS) for s in stocks]
    return _upsert(con, "stocks", _STOCKS_COLS, records, pk_cols=("code",))


def upsert_supply_demand(con: Any, records: list[tuple]) -> int:
    """Insert/replace supply_demand rows (tuples ordered by SUPPLY_DEMAND_COLUMNS).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``SUPPLY_DEMAND_COLUMNS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "supply_demand", SUPPLY_DEMAND_COLUMNS, records)


def upsert_daily_bars(con: Any, records: list[tuple], table: str = "daily_bars") -> int:
    """Insert/replace daily_bars rows (tuples ordered by DAILY_BAR_COLUMNS).

    ``table="daily_bars_raw"`` 는 무수정 주가(026) — 같은 컬럼, source 기본값만 다르다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``DAILY_BAR_COLUMNS`` 순서의 행들.
        table: ``"daily_bars"`` 또는 ``"daily_bars_raw"``.

    Returns:
        기록한 행 수.

    Raises:
        ValueError: ``table`` 이 위 둘이 아닐 때.
    """
    if table not in ("daily_bars", "daily_bars_raw"):
        raise ValueError(f"unexpected table {table!r}")
    return _upsert(con, table, DAILY_BAR_COLUMNS, records)


CORPORATE_ACTION_COLUMNS = ["code", "date", "upd_stkpc_tp", "upd_rt", "kind"]


def upsert_corporate_actions(con: Any, records: list[tuple]) -> int:
    """Insert/replace corporate_actions rows (027, tuples ordered by CORPORATE_ACTION_COLUMNS).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``CORPORATE_ACTION_COLUMNS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "corporate_actions", CORPORATE_ACTION_COLUMNS, records)


_SHORT_SELLING_COLS = [
    "code", "date", "close", "volume",
    "short_qty", "short_balance", "short_ratio", "short_avg_price", "short_value",
]

_CREDIT_BALANCE_COLS = [
    "code", "date", "close",
    "new_qty", "repay_qty", "balance_qty", "balance_amt", "balance_rt", "credit_rt",
]


def upsert_short_selling(con: Any, records: list[tuple]) -> int:
    """Insert/replace short_selling rows.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_SHORT_SELLING_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "short_selling", _SHORT_SELLING_COLS, records)


def upsert_credit_balance(con: Any, records: list[tuple]) -> int:
    """Insert/replace credit_balance rows.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_CREDIT_BALANCE_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "credit_balance", _CREDIT_BALANCE_COLS, records)


_SECTOR_INDEX_COLS = [
    "code", "name", "date", "open", "high", "low", "close", "volume", "trade_value",
]


def upsert_sector_index(con: Any, records: list[tuple]) -> int:
    """Insert/replace sector_index rows.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_SECTOR_INDEX_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "sector_index", _SECTOR_INDEX_COLS, records)


_SHARES_OUTSTANDING_COLS = ["code", "date", "shares_outstanding"]
_SHARES_OUTSTANDING_COLS_SOURCED = [*_SHARES_OUTSTANDING_COLS, "source"]
_SHARES_OUTSTANDING_COLS_KNOWN = [*_SHARES_OUTSTANDING_COLS_SOURCED, "knowledge_date"]


def upsert_shares_outstanding(
    con: Any, records: list[tuple], *, source: str | None = None
) -> int:
    """Insert/replace shares_outstanding_history rows.

    ``source`` 를 주면 4번째 컬럼으로 함께 쓴다. 안 주면 DDL 기본값
    ``'kiwoom'`` 이 박힌다 — **그래서 KRX 로 받은 행이 kiwoom 으로 기록됐다.**
    실측: `SELECT source, count(*)` 가 `kiwoom 28,892 / dart 2,013 / krx 0` 인데
    krx 수집기는 분명히 이 함수를 부르고 있었다. 어느 소스에서 왔는지 모르면
    소스별 신뢰도·백필 범위를 구분할 수 없다.

    키움 행은 그날 받은 스냅숏이라 ``knowledge_date`` = ``date`` 로 넣는다(2026-11-02~). 그 전 키움 행은 NULL 그대로다
    — 읽는 쪽이 ``coalesce(knowledge_date, date)`` 로 본다(``knowledge_date <= x`` 로 거르면 키움 행이 통째로 빠진다).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``(code, date, shares_outstanding)`` 행들.
        source: ``kiwoom``/``krx``/``dart`` 등. ``"kiwoom"`` 이면 ``knowledge_date`` 도 함께 쓴다.

    Returns:
        기록한 행 수.
    """
    if source == "kiwoom":
        return _upsert(
            con, "shares_outstanding_history", _SHARES_OUTSTANDING_COLS_KNOWN,
            [(*r, source, r[1]) for r in records],
        )
    if source is not None:
        return _upsert(
            con, "shares_outstanding_history", _SHARES_OUTSTANDING_COLS_SOURCED,
            [(*r, source) for r in records],
        )
    return _upsert(con, "shares_outstanding_history", _SHARES_OUTSTANDING_COLS, records)


_EARNINGS_COLS = [
    "code", "period", "avail_date", "knowledge_date",
    "netinc", "netinc_prior", "revenue", "revenue_prior", "op_income", "op_income_prior",
]


_EARNINGS_KEY_COLS = ("code", "period", "knowledge_date")
#: 버전 판단(upsert_earnings)에 쓰는 수치 컬럼. avail_date 는 뺀다 — period 에서
#: 결정되는 파생값이고, Postgres 는 date 객체로·수집기는 "YYYYMMDD" 로 들고 와서
#: 넣어두면 운영 DB 에선 항상 '바뀜' 이 된다(2026-09-15, 동일값 107건이 새 버전으로).
_EARNINGS_VALUE_COLS = [c for c in _EARNINGS_COLS if c not in (*_EARNINGS_KEY_COLS, "avail_date")]


def _latest_earnings(con: Any, periods: set[str]) -> dict[tuple[str, str], tuple]:
    """``{(code, period): value tuple}`` for the newest knowledge_date of each key.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        periods: 조회할 ``'YYYYQn'`` 분기들. 비면 빈 dict.

    Returns:
        ``(code, period)`` → ``_EARNINGS_VALUE_COLS`` 순서 값 튜플.
    """
    if not periods:
        return {}
    ph = ",".join(["%s" if _is_pg(con) else "?"] * len(periods))
    sql = (
        f"SELECT code, period, {','.join(_EARNINGS_VALUE_COLS)} FROM earnings e "
        f"WHERE period IN ({ph}) AND knowledge_date = "
        "(SELECT MAX(knowledge_date) FROM earnings x WHERE x.code = e.code AND x.period = e.period)"
    )
    params = tuple(sorted(periods))
    if _is_pg(con):
        with con.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    else:
        rows = con.execute(sql, params).fetchall()
    return {(r[0], r[1]): tuple(r[2:]) for r in rows}


def upsert_earnings(con: Any, records: list[tuple]) -> int:
    """Insert earnings rows (tuples ordered by _EARNINGS_COLS), versioned by knowledge_date.

    The key includes ``knowledge_date``, so a DART restatement collected later lands
    as a new row instead of overwriting what was known at the time — a backtest can
    then ask what was knowable on a given date rather than what is known now.

    Only *changed* figures are versioned: daily_earnings re-fetches the two most
    recent quarters for every code each weekday, and versioning those unchanged
    re-reads would add ~2,600 identical rows per quarter per day. Returns the number
    of rows actually written.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_EARNINGS_COLS`` 순서의 행들.

    Returns:
        최신 버전과 값이 달라 실제로 기록한 행 수.
    """
    if not records:
        return 0
    idx = {c: i for i, c in enumerate(_EARNINGS_COLS)}
    latest = _latest_earnings(con, {r[idx["period"]] for r in records})
    fresh = [
        r for r in records
        if latest.get((r[idx["code"]], r[idx["period"]]))
        != tuple(r[idx[c]] for c in _EARNINGS_VALUE_COLS)
    ]
    return _upsert(con, "earnings", _EARNINGS_COLS, fresh, pk_cols=_EARNINGS_KEY_COLS)


_CONSENSUS_COLS = [
    "code", "date", "target_mean", "recomm_mean", "base_date", "fwd_eps", "prev_eps", "est_year",
]


def upsert_consensus(con: Any, records: list[tuple]) -> int:
    """Insert/replace consensus rows (tuples ordered by _CONSENSUS_COLS).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_CONSENSUS_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "consensus", _CONSENSUS_COLS, records)


_DELISTED_STOCKS_COLS = ["code", "name", "market", "last_trade_date"]


def upsert_delisted_stocks(con: Any, records: list[tuple]) -> int:
    """Insert/replace delisted_stocks rows (tuples ordered by _DELISTED_STOCKS_COLS).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_DELISTED_STOCKS_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "delisted_stocks", _DELISTED_STOCKS_COLS, records, pk_cols=("code",))


_NEWS_ARTICLE_COLS = [
    "id", "source", "category", "title", "url",
    "content", "summary", "author", "published_at", "collected_at",
]


def upsert_news_articles(con: Any, records: list[tuple]) -> int:
    """Insert/replace news_articles rows (tuples ordered by _NEWS_ARTICLE_COLS).

    ``id`` (source + url hash) is globally unique already, but Postgres side
    (init_timescale.sql) needs ``published_at`` in the PK too — it's the
    hypertable partition column and Timescale rejects a unique constraint that
    excludes it. Passing both here keeps sqlite/Postgres behavior identical:
    the same article re-scraped (same id) always updates the same row instead
    of piling up duplicates, which is the bug this table exists to avoid
    (krx-news-rest-api's Redis cache used the full article JSON as the dedup
    key, so ``collected_at`` alone made every re-crawl look like a new row).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_NEWS_ARTICLE_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "news_articles", _NEWS_ARTICLE_COLS, records, pk_cols=("id", "published_at"))


_NEWS_ARTICLE_TICKERS_COLS = ["article_id", "ticker"]


def upsert_news_article_tickers(con: Any, records: list[tuple]) -> int:
    """Insert/replace news_article_tickers rows (tuples ordered by (article_id, ticker)).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``(article_id, ticker)`` 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(
        con, "news_article_tickers", _NEWS_ARTICLE_TICKERS_COLS, records,
        pk_cols=("article_id", "ticker"),
    )


_NEWS_COMPANY_FEED_COLS = ["article_id", "code", "first_seen_at", "source", "inserted_article"]


def insert_news_company_feed(con: Any, records: list[tuple]) -> int:
    """news_company_feed 쌍을 넣는다 — 이미 있는 쌍은 그대로 둔다(처음 본 시각을 지킨다).

    tuples ordered by ``_NEWS_COMPANY_FEED_COLS``. 반환값은 실제로 새로 들어간 행 수.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_NEWS_COMPANY_FEED_COLS`` 순서의 행들.

    Returns:
        새로 삽입된 행 수.
    """
    return _upsert(
        con, "news_company_feed", _NEWS_COMPANY_FEED_COLS, records,
        pk_cols=("article_id", "code"), on_conflict="nothing",
    )


_NEWS_COMPANY_FEED_FETCHES_COLS = [
    "code", "run_started", "since", "status", "oldest_at", "n_rows", "finished_at", "source",
]


def upsert_news_company_feed_fetches(con: Any, records: list[tuple]) -> int:
    """종목별 수집 원장 행(tuples ordered by ``_NEWS_COMPANY_FEED_FETCHES_COLS``).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_NEWS_COMPANY_FEED_FETCHES_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(
        con, "news_company_feed_fetches", _NEWS_COMPANY_FEED_FETCHES_COLS, records,
        pk_cols=("code", "run_started"),
    )


_DISCLOSURES_COLS = [
    "id", "source", "title", "url", "company", "ticker",
    "disclosure_type", "published_at", "collected_at",
]


def upsert_disclosures(con: Any, records: list[tuple]) -> int:
    """Insert/replace disclosures rows (tuples ordered by _DISCLOSURES_COLS).

    ``pk_cols`` includes ``published_at`` for the Postgres path — Timescale's
    hypertable partition column (migrations/011) can't be excluded from the
    upsert's conflict target. sqlite ignores ``pk_cols`` here and upserts on
    the table's own ``id``-only PRIMARY KEY (see SCHEMA above), matching
    :func:`upsert_news_articles`.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_DISCLOSURES_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "disclosures", _DISCLOSURES_COLS, records, pk_cols=("id", "published_at"))


_NEWS_JUDGMENTS_COLS = [
    "source_type", "source_id", "ticker", "event_type", "sentiment_direction",
    "related_codes", "is_stale_repeat", "first_seen_date", "price_impact_likely",
    "rationale", "model_id", "prompt_version", "knowledge_date",
    "confidence", "judged_at",
]


def upsert_news_judgments(con: Any, records: list[tuple]) -> int:
    """Insert news_judgments rows (tuples ordered by _NEWS_JUDGMENTS_COLS).

    ``on_conflict="nothing"`` — 판단은 한 번 쓰면 불변이다. 재실행 시 같은
    (source_type, source_id, ticker, prompt_version)는 기존 값을 그대로
    보존한다(LLM 출력이 확률적이라 재실행마다 값이 달라질 수 있는데, 그걸
    덮어쓰면 "그 시점에 실제로 어떤 판단이 있었는지"라는 point-in-time
    기록이 흔들린다).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_NEWS_JUDGMENTS_COLS`` 순서의 행들.

    Returns:
        새로 삽입된 행 수.
    """
    return _upsert(con, "news_judgments", _NEWS_JUDGMENTS_COLS, records,
                   pk_cols=("source_type", "source_id", "ticker", "prompt_version"),
                   on_conflict="nothing")



_EARNINGS_DISCLOSURES_COLS = ["code", "period", "kind", "rcept_dt", "rcept_no", "report_nm"]


def insert_earnings_disclosures(con: Any, records: list[tuple]) -> int:
    """earnings_disclosures 행(_EARNINGS_DISCLOSURES_COLS 순서)을 넣는다 — 이미 있으면 그대로.

    ``on_conflict="nothing"`` — 행은 그 (code, period, kind) 의 **가장 이른** 원본 공시다.
    짧은 창으로 다시 훑으면 같은 분기의 두 번째 잠정(삼성전자의 말일 확정치)만 보일 수 있는데,
    그걸로 덮으면 "알려진 날" 이 늦어진다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_EARNINGS_DISCLOSURES_COLS`` 순서의 행들.

    Returns:
        새로 삽입된 행 수.
    """
    return _upsert(con, "earnings_disclosures", _EARNINGS_DISCLOSURES_COLS, records,
                   pk_cols=("code", "period", "kind"), on_conflict="nothing")


EARNINGS_DART_DOC_COLS = [
    "code", "period", "knowledge_date", "rcept_no", "is_correction",
    "basis", "netinc", "derived", "basis_ctrl", "netinc_ctrl", "derived_ctrl",
    "ctrl_q", "ctrl_ytd", "ctrl_q_derived", "cfs_q", "cfs_ytd", "cfs_q_derived", "ofs_q", "ofs_ytd", "ofs_q_derived",
    "ytd_start", "netinc_prior", "netinc_ctrl_prior", "ctrl_prior_q", "cfs_prior_q", "ofs_prior_q", "prior_basis_note",
    "shares_common", "shares_preferred", "shares_total", "shares_asof", "shares_asof_inferred",
    "shares_method", "src", "flags", "source",
]


def upsert_earnings_dart_doc(con: Any, records: list[tuple]) -> int:
    """``earnings_dart_doc`` upsert(034). PK (code, period, knowledge_date).

    같은 PK 가 한 배치에 둘이면 접수번호가 늦은 행이 남도록 정렬해 넘긴다 — ``_upsert`` 의 Postgres 경로는
    배치 안 중복 키에서 뒤에 온 행을 살린다(CardinalityViolation 방지, 4e2de05).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``EARNINGS_DART_DOC_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    i = EARNINGS_DART_DOC_COLS.index("rcept_no")
    return _upsert(con, "earnings_dart_doc", EARNINGS_DART_DOC_COLS, sorted(records, key=lambda r: r[i]),
                   pk_cols=("code", "period", "knowledge_date"))


_WICS_MEMBERSHIP_COLS = ["date", "code", "sector_cd", "sector_nm", "industry_cd", "industry_nm",
                         "wi26_cd", "wi26_nm", "source"]


def upsert_wics_membership(con: Any, records: list[tuple]) -> int:
    """wics_membership 행(_WICS_MEMBERSHIP_COLS 순서) upsert — (date, code) 스냅샷이라 재실행 멱등.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_WICS_MEMBERSHIP_COLS`` 순서의 행들.

    Returns:
        기록한 행 수.
    """
    return _upsert(con, "wics_membership", _WICS_MEMBERSHIP_COLS, records, pk_cols=("date", "code"))


_INDEX_CHANGES_COLS = ["index_name", "effective_date", "action", "code", "isin", "name", "announce_date", "bbs_seq"]
_INDEX_CONSTITUENTS_COLS = ["index_name", "effective_date", "code", "isin", "name", "announce_date", "bbs_seq"]


def insert_index_changes(con: Any, records: list[tuple]) -> int:
    """index_changes 행(_INDEX_CHANGES_COLS 순서) — 공지가 근거라 이미 있으면 그대로 둔다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_INDEX_CHANGES_COLS`` 순서의 행들.

    Returns:
        새로 삽입된 행 수.
    """
    return _upsert(con, "index_changes", _INDEX_CHANGES_COLS, records,
                   pk_cols=("index_name", "effective_date", "action", "code"), on_conflict="nothing")


def insert_index_constituents(con: Any, records: list[tuple]) -> int:
    """index_constituents 행(_INDEX_CONSTITUENTS_COLS 순서) — 이미 있으면 그대로 둔다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``_INDEX_CONSTITUENTS_COLS`` 순서의 행들.

    Returns:
        새로 삽입된 행 수.
    """
    return _upsert(con, "index_constituents", _INDEX_CONSTITUENTS_COLS, records,
                   pk_cols=("index_name", "effective_date", "code"), on_conflict="nothing")
