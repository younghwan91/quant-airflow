"""Collect quarterly net income (당기순이익) YoY from DART — the input to the
validated PEAD⊕value alpha (see :mod:`kr_quant.strategies.pead`).

DART's ``fnlttSinglAcnt``/``fnlttMultiAcnt`` return ``thstrm_amount`` (current
period) and ``frmtrm_amount`` (prior-year same period); ``krx-fundamentals-client``
(pip, https://github.com/younghwan91/krx-fundamentals-client)'s ``DartScraper``
parses both into ``FinancialStatement.{net_income,revenue,operating_income}``
and their ``*_prior`` twins, so YoY earnings growth — the PEAD surprise proxy —
comes straight from one call. Each figure is stamped with a lookahead-safe
``avail_date`` = period-end + filing lag (see :func:`_available_date`), so
downstream use never peeks at a report before it was public.

DART API keys are pooled (see :func:`collect_keys`) and rotated on
``DartQuotaExceededError`` (status 020, daily quota) by this module's own
async helpers (:func:`_load_corp_map_with_rotation`, :func:`_fetch_with_rotation`,
:func:`_fetch_multi_with_rotation`, :func:`_corrected_filings`). The old
payload/sync-based ``collectors/dart.py`` utilities were deleted (c874c52);
``dart_shares.py``'s ``_fetch_shares_with_rotation`` and ``news_dart.py``'s
``_scrape_with_rotation`` follow the same pattern.

``main`` (``kq-collect-earnings``) wires fetching + the liquid universe and
writes the CSV/DB rows that ``kq-pead`` consumes.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
import re
import sys
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
from krx_fundamentals_client import DartQuotaExceededError, DartScraper, FinancialStatement, ReportType

from .settings import DartSettings
from .storage import CHECKED_DART_FILING_DATES, universe_query

# reprt_code: Q1, half-year(=Q2 cumulative), Q3, annual.
QUARTER_REPORT_TYPE: dict[int, ReportType] = {
    1: ReportType.Q1, 2: ReportType.HALF, 3: ReportType.Q3, 4: ReportType.ANNUAL,
}
QUARTER_END = {1: "0331", 2: "0630", 3: "0930", 4: "1231"}

#: fnlttMultiAcnt 1회 호출당 종목 상한과 같은 값 — 우리 쪽 배치도 이 크기로
#: 나눠 부르므로, DartScraper.fetch_financials_batch 내부 청크(라이브러리
#: 자체도 100개씩 쪼갠다)는 매번 정확히 1회만 돈다. 그래야 020(일한도)이 배치
#: 중간에 나도 "이 배치까지는 성공"이라는 재개 단위가 유지된다 — 우리가 한
#: 호출에 몇백 종목을 몰아넣고 라이브러리가 내부에서 여러 청크로 쪼개면, 첫
#: 청크만 성공한 상태에서 020 예외가 나도 그 부분 성공분을 돌려받을 방법이
#: 없다(라이브러리의 for 루프 도중 예외가 그대로 전파돼 함수 전체가 빈손으로
#: 끝난다).
MULTI_BATCH_SIZE = 100

# kr_quant.features.fundamentals.available_date의 인라인 복제 — 원래 kr-quant의
# features 모듈에 있었으나, dart_earnings.py가 quant-airflow로 이전되면서
# features 전체를 끌어올 이유 없이 이 5줄짜리 순수함수만 복제(중복이 공유패키지보다 단순).
QUARTER_LAG_DAYS = 45
ANNUAL_LAG_DAYS = 90


def _available_date(period_end: pd.Timestamp | str, *, is_annual: bool) -> pd.Timestamp:
    """period_end + 공시 지연(분기 45일/연간 90일) — lookahead-safe 가용일.

    Args:
        period_end: 분기말(``Timestamp`` 또는 ``"YYYY-MM-DD"``).
        is_annual: 참이면 연간(4분기) 지연 90일, 아니면 45일.

    Returns:
        가용일 ``Timestamp``.
    """
    lag = ANNUAL_LAG_DAYS if is_annual else QUARTER_LAG_DAYS
    return pd.Timestamp(period_end) + pd.Timedelta(days=lag)


def yoy_growth(netinc: float | None, prior: float | None) -> float | None:
    """YoY net-income growth = (curr - prior) / |prior|, or None if not computable.

    Args:
        netinc: 당기 순이익.
        prior: 전년 동기 순이익.

    Returns:
        증가율, 어느 쪽이 ``None`` 이거나 ``prior`` 가 0 이면 ``None``.
    """
    if netinc is None or prior in (None, 0):
        return None
    return (netinc - prior) / abs(prior)


def _statement_to_tuple(
    stmt: FinancialStatement | None,
) -> tuple[float | None, float | None, float | None, float | None, float | None, float | None]:
    """``FinancialStatement`` → ``(ni, nip, rev, revp, oi, oip)``. ``None`` → all-``None``.

    Args:
        stmt: 라이브러리가 돌려준 재무제표, 없으면 ``None``.

    Returns:
        순이익·전년, 매출·전년, 영업이익·전년 6-튜플.
    """
    if stmt is None:
        return (None, None, None, None, None, None)
    return (
        stmt.net_income, stmt.net_income_prior,
        stmt.revenue, stmt.revenue_prior,
        stmt.operating_income, stmt.operating_income_prior,
    )


def _has_figures(values: tuple[float | None, ...]) -> bool:
    """저장할 값이 하나라도 있는가.

    예전 기준은 ``net_income is not None`` 이었다. 그런데 주요계정 API 에 당기순이익
    계정 자체가 없는 회사가 있다(2026-09-15 실측: 036480·073640·308100·394420 은
    반기보고서를 냈지만 IS 계정이 매출액·영업이익·법인세차감전 순이익·총포괄손익
    뿐). 그 기준으로는 매출·영업이익까지 통째로 버려졌고, done_periods 에도 안
    들어가 매일 다시 묻고 매일 버렸다. 순이익은 NULL(모름)로 남긴다 — 총포괄손익
    등으로 대신 채우지 않는다(정의가 다르다). all-None(013 미제출·실패)은 여전히 버린다.

    Args:
        values: ``_statement_to_tuple`` 6-튜플.

    Returns:
        ``None`` 이 아닌 값이 하나라도 있으면 참.
    """
    return any(v is not None for v in values)


def collect_keys() -> list[str]:
    """DART keys from env in priority order: ``DART_API_KEY``, ``DART_API_KEY_2/3/...``.

    Each key has its own 20,000-call/day quota (per-key, not per-IP), so listing
    several lets collection roll over to the next when one hits the daily cap.

    Returns:
        ``DART_KEY_ENV_VARS`` 순서로 값이 있는 키 리스트(없으면 빈 리스트).
    """
    return list(DartSettings.from_env(os.environ).api_keys)


async def _load_corp_map_with_rotation(
    scrapers: dict[str, DartScraper], keys: list[str],
) -> dict[str, str]:
    """``DartScraper.load_corp_codes()`` with key rotation on daily-limit (020).

    Same rotation contract as ``news_dart._scrape_with_rotation`` (formerly
    ``rotate_on_quota_raising`` in the deleted ``collectors/dart.py``): try each key in
    order, skip past ``DartQuotaExceededError``, re-raise the last one if every
    key is exhausted. Without this, a single exhausted ``keys[0]`` kills the
    whole run even when ``keys[1..]`` still have quota (real incident: a 14.5h
    overnight backfill legitimately stopped for the day via 020 mid-run, and the
    very next retry died instantly on ``keys[0]`` alone despite a second key
    being available).

    **빈 매핑은 실패다(2026-10-09 실측).** DART 가 corpCode.xml 대신 ZIP 이 아닌 응답
    (``status=, message=unknown error``)을 주자 라이브러리는 빈 dict 를 돌려줬고, 그대로
    ``corp_map 0`` → ``DONE rows=0`` → exit 0 으로 **성공** 처리됐다(CLAUDE.md §5 의 빈 응답
    =성공 패턴). 다음 키로 넘기고, 전부 비면 예외 — 태스크가 실패해야 retries 가 돈다.

    Args:
        scrapers: ``{key: DartScraper(key)}``.
        keys: 시도할 키 순서.

    Returns:
        ``{stock_code: corp_code}`` (비어 있지 않다).

    Raises:
        DartQuotaExceededError: 마지막으로 만난 020 — 일한도가 아닌 키는 모두 빈 매핑이었다.
        RuntimeError: 020 없이 모든 키가 빈 매핑을 줬을 때.
    """
    last: DartQuotaExceededError | None = None
    for key in keys:
        try:
            got = await scrapers[key].load_corp_codes()
        except DartQuotaExceededError as e:
            last = e
            continue
        if got:
            return got
        print("⚠️ DART corp_codes 가 비었다 — 다음 키로", flush=True)
    if last:
        raise last
    raise RuntimeError("DART corp_codes 가 모든 키에서 비었다(벤더 장애?) — 0행 성공으로 넘기지 않는다")


async def _fetch_with_rotation(
    scrapers: dict[str, DartScraper], keys: list[str], ki: list[int],
    ticker: str, year: int, quarter: int,
) -> tuple[float | None, float | None, float | None, float | None, float | None, float | None]:
    """Fetch one company's financials, rotating key on DART daily-limit (020).

    ``ki`` is a one-element list holding the current key index, mutated in place
    so the rotation persists across calls (once a key is exhausted it stays
    skipped) — the contract the deleted ``collectors/dart.py``'s ``rotate_on_quota``
    had; :func:`_fetch_multi_with_rotation` and :func:`_corrected_filings` share ``ki`` the same way.

    Args:
        scrapers: ``{key: DartScraper(key)}``.
        keys: DART API 키 순서.
        ki: 현재 키 인덱스를 담은 원소 1개 리스트(제자리 갱신).
        ticker: 6자리 종목코드.
        year: 사업연도.
        quarter: 1~4 분기.

    Returns:
        ``(ni, nip, rev, revp, oi, oip)``. all-``None`` 은 미제출(013)뿐이다.

    Raises:
        DartQuotaExceededError: 모든 키가 020 일 때 — all-``None`` 으로 돌려주면 "안 낸 회사"와 구분이 안 돼
            남은 종목 전부가 조용히 빠진 채 ``DONE``·exit 0 이 된다.
    """
    report_type = QUARTER_REPORT_TYPE[quarter]
    while True:
        scraper = scrapers[keys[ki[0]]]
        try:
            stmt = await scraper.fetch_financials(ticker, year, report_type)
            return _statement_to_tuple(stmt)
        except DartQuotaExceededError:
            if ki[0] + 1 >= len(keys):
                raise
            ki[0] += 1
            print(f"DART 키 일한도(020) 도달 → 키{ki[0] + 1}로 로테이션 (fnlttSinglAcnt)", flush=True)


#: DART 가 아무 status 도 안 줬는데 배치가 통째로 빈 경우의 실패 사유(:func:`_fetch_multi_with_rotation`).
NO_RESPONSE = "응답없음"


async def _fetch_multi_with_rotation(
    scrapers: dict[str, DartScraper], keys: list[str], ki: list[int],
    tickers: list[str], year: int, quarter: int,
) -> tuple[dict[str, tuple[float | None, float | None, float | None, float | None, float | None, float | None]], str | None]:
    """``_fetch_with_rotation``'s batch counterpart — same key-rotation-on-020 logic.

    Returns ``(결과, 실패 사유 또는 None)``. The reason distinguishes "no filing
    this quarter" (DART status 013, normal) from a real failure (010/100/800/900)
    via ``DartScraper``'s ``on_status`` callback — without it, both collapse into
    an indistinguishable all-``None`` result and a real vendor outage would be
    reported as a quiet success (see :func:`collect_all_financials_batched`'s
    docstring for the incident this guards against).

    **통신 실패도 실패로 센다.** 설치된 클라이언트(핀 0f2a1ad)는 타임아웃·연결 오류를 삼키고 ``on_status`` 를 안 부른다 —
    배치 하나(100종목)가 빠져도 ``DONE``·exit 0 이었다. 미제출이면 013 이 오므로, 013 없이 전부 ``None`` 인 배치는
    :data:`NO_RESPONSE` 다. 값이 아니라 재무제표 객체로 본다 — 000 인데 아는 계정이 없는 배치는 정상이다.

    Args:
        scrapers: ``{key: DartScraper(key)}``.
        keys: DART API 키 순서.
        ki: 현재 키 인덱스를 담은 원소 1개 리스트(제자리 갱신).
        tickers: 한 배치의 종목코드(최대 ``MULTI_BATCH_SIZE``).
        year: 사업연도.
        quarter: 1~4 분기.

    Returns:
        ``({종목코드: 6-튜플}, 첫 실패 status 또는 None)``. 모든 키가 020 이면 all-``None`` 과 ``"020"``,
        status 없이 all-``None`` 이면 :data:`NO_RESPONSE`.
    """
    report_type = QUARTER_REPORT_TYPE[quarter]
    statuses: list[str] = []

    def on_status(status: str, _context: str) -> None:
        """000 이 아닌 DART status 를 모은다(013 은 미제출, 정상)."""
        statuses.append(status)

    while True:
        scraper = scrapers[keys[ki[0]]]
        try:
            result = await scraper.fetch_financials_batch(tickers, year, report_type, on_status=on_status)
            break
        except DartQuotaExceededError:
            if ki[0] + 1 >= len(keys):
                result = dict.fromkeys(tickers, None)
                statuses = ["020"]
                break
            ki[0] += 1
            print(f"DART 키 일한도(020) 도달 → 키{ki[0] + 1}로 로테이션 (fnlttMultiAcnt)", flush=True)
            statuses = []

    failure = next((status for status in statuses if status != "013"), None)
    if not statuses and all(stmt is None for stmt in result.values()):
        failure = NO_RESPONSE
    six_tuples = {ticker: _statement_to_tuple(stmt) for ticker, stmt in result.items()}
    return six_tuples, failure


#: 정기보고서 종류 → 12월 결산사의 {기준월: 분기}. 기준월이 여기 없으면 비12월 결산사다(:func:`_december_year_ends`).
_REPORT_KIND_QUARTERS: dict[str, dict[str, int]] = {
    "분기보고서": {"03": 1, "09": 3},
    "반기보고서": {"06": 2},
    "사업보고서": {"12": 4},
}
_CORRECTED_REPORT_RE = re.compile(r"^\[[^\]]*정정\]\s*(분기보고서|반기보고서|사업보고서)\s*\((\d{4})\.(\d{2})\)")


#: 정기보고서 종류 → 회계연도 안에서의 순서. 분기보고서는 이름만으로 1분기인지 3분기인지 모른다.
_REPORT_KIND_ORDER = {"분기보고서": (1, 3), "반기보고서": (2,), "사업보고서": (4,)}


def _corrected_periods(report_nm: str) -> set[str]:
    """정정된 정기보고서가 고쳤을 수 있는 ``period`` 들. ``[기재정정]반기보고서 (2026.06)`` → ``{"2026Q2"}``.

    DART 의 ``bsns_year`` 는 **기준월의 연도**, 분기는 회계연도 안의 순서다(2026-12-24 ``fnlttMultiAcnt`` 의 ``thstrm_dt`` 로
    확인). 6월 결산 001080 은 2026.03 분기보고서 = 2026Q3 · 2026.06 사업 = 2026Q4 · 2026.09 분기 = 2026Q1, 3월 결산 021880 은
    2026.09 반기 = 2026Q2, 9월 결산 003610 은 2025.12 분기 = 2025Q1. 12월 결산 기준월로만 옮기던 때는 비12월 결산사의
    정정이 버려지거나(반기·사업보고서) 엉뚱한 분기를 다시 물었다(950210 의 2026.09 분기보고서는 2026Q3 이 아니라 2026Q1).

    분기보고서는 결산월을 모르면 1분기인지 3분기인지 갈리지 않으므로 둘 다 준다 — 안 고쳐진 쪽은 다시 받아도 값이 같아
    ``upsert_earnings`` 가 쓰지 않는다.

    Args:
        report_nm: DART ``report_nm``.

    Returns:
        ``"YYYYQn"`` 집합, 정정 정기보고서가 아니면 빈 집합.
    """
    m = _CORRECTED_REPORT_RE.match(report_nm.strip())
    if not m:
        return set()
    kind, year, _month = m.groups()
    return {f"{year}Q{q}" for q in _REPORT_KIND_ORDER[kind]}


async def _corrected_filings(
    scrapers: dict[str, DartScraper], keys: list[str], ki: list[int],
    periods: set[str], *, days: int, today: str,
) -> tuple[set[tuple[str, str]], str | None]:
    """최근 ``days``일 DART 정기공시(``list.json``, pblntf_ty=A) 중 정정분의 ``{(code, period)}``.

    **왜 필요한가:** 수집은 ``done_periods`` 로 이미 있는 (code, period) 를 건너뛴다.
    그래서 정정공시로 DART 값이 바뀌어도 다시 묻지 않았고, ``upsert_earnings`` 의
    '바뀐 값만 새 knowledge_date 로 쌓는다' 가 발동할 기회가 없었다(2026-09-15
    실측: 이번 반기 시즌 상장사 정정 110건, 엠디바이스 226590 은 전년동기 순이익이
    실제로 바뀌었는데 DB 는 원본 그대로). 여기서 뽑은 조합을 done_periods 에서
    빼서 다시 받게 한다 — 값이 같으면 upsert 가 쓰지 않는다.

    창을 넓게(DAG 는 45일) 두는 이유: 하루 실패해도 다음 날 같은 정정이 다시
    잡힌다. 조회 비용은 정기공시만 필터해 성수기에도 ~30페이지(콜)다.

    Args:
        scrapers: ``{key: DartScraper(key)}``.
        keys: DART API 키 순서.
        ki: 현재 키 인덱스를 담은 원소 1개 리스트(020 이면 제자리 갱신).
        periods: 관심 분기 ``"YYYYQn"`` 집합 — 이 밖의 정정은 버린다.
        days: 오늘부터 거슬러 볼 접수일 창(일).
        today: 창 끝 ``"YYYYMMDD"``.

    Returns:
        ``(정정 조합, 실패 status 또는 None)``. 013(해당 기간 공시 없음)은 정상.
        그 외 실패는 호출부가 exit 1 로 올린다 — 목록을 못 받았는데 성공으로
        기록되면 정정 누락이 다시 조용해진다.
    """
    bgn = (datetime.strptime(today, "%Y%m%d") - timedelta(days=days)).strftime("%Y%m%d")
    out: set[tuple[str, str]] = set()
    page = 1
    while True:
        scraper = scrapers[keys[ki[0]]]
        resp = await scraper.fetch(f"{scraper.base_url}/list.json", params={
            "crtfc_key": scraper.api_key, "bgn_de": bgn, "end_de": today,
            "pblntf_ty": "A", "page_no": str(page), "page_count": "100",
        })
        data = resp.json()
        status = data.get("status")
        if status == "013":
            return out, None
        if status == "020":
            if ki[0] + 1 >= len(keys):
                return out, "020"
            ki[0] += 1
            print(f"DART 키 일한도(020) 도달 → 키{ki[0] + 1}로 로테이션 (list.json)", flush=True)
            continue
        if status != "000":
            return out, str(status)
        for item in data.get("list", []):
            code = (item.get("stock_code") or "").strip()
            if code:
                out |= {(code, p) for p in _corrected_periods(item.get("report_nm") or "") if p in periods}
        if page >= int(data.get("total_page", 1)):
            return out, None
        page += 1


#: 정정 재조회가 보는 첫 연도 — ``earnings`` 이력의 시작(earnings_backfill ``--from-year`` 와 같다).
CORRECTIONS_FROM_YEAR = 2016
#: 이번 실행 분기 밖의 정정 재조회에 쓸 ``fnlttMultiAcnt`` 호출 상한 — 키 하루 한도 20,000 의 1%. 분기마다 최소 1콜이라
#: 평소엔 정정이 걸친 분기 수(45일 창에 많아야 수십)다.
MAX_CORRECTION_CALLS = 200


def _cap_corrections(pairs: set[tuple[str, str]], max_calls: int) -> tuple[set[tuple[str, str]], int]:
    """최근 분기부터 ``max_calls`` 배치 안에 드는 정정 조합만 남긴다.

    Args:
        pairs: ``{(code, "YYYYQn")}``.
        max_calls: ``fnlttMultiAcnt`` 호출 상한(한 호출 = 한 분기 ``MULTI_BATCH_SIZE`` 종목).

    Returns:
        ``(남긴 조합, 상한에 걸려 뺀 건수)``.
    """
    by_period: dict[str, list[tuple[str, str]]] = {}
    for pair in sorted(pairs):
        by_period.setdefault(pair[1], []).append(pair)
    kept: set[tuple[str, str]] = set()
    left = max_calls
    for period in sorted(by_period, reverse=True):
        take = by_period[period][:left * MULTI_BATCH_SIZE]
        kept.update(take)
        left -= -(-len(take) // MULTI_BATCH_SIZE)
    return kept, len(pairs) - len(kept)


async def collect_all_financials_batched(
    scrapers: dict[str, DartScraper],
    keys: list[str],
    corp_map: dict[str, str],
    periods: list[tuple[int, int]],
    *,
    sleep: float = 0.25,
    batch_size: int = MULTI_BATCH_SIZE,
    done_periods: set[tuple[str, str]] | None = None,
    refetch: set[tuple[str, str]] | None = None,
    today: str | None = None,
    knowledge_date: str = "today",
    failures: list[tuple[str, str]] | None = None,
    filed_dates: dict[tuple[str, str], str] | None = None,
    december: dict[str, str | None] | None = None,
) -> "list[tuple[str, str, str, str, float | None, float | None, float | None, float | None, float | None, float | None]]":
    """Collect every (code, period) via ``fnlttMultiAcnt`` batches of ``batch_size``.

    ~27 batches × len(periods) calls total for the full universe, vs. one call per
    (code, period) in the original per-company path.

    Args:
        scrapers: ``{key: DartScraper(key)}`` — one persistent scraper per API key
            (reused across periods/batches so corp_code caching and HTTP
            connections aren't rebuilt every call).
        keys: DART API keys (rotated on 020, see :func:`collect_keys`).
        corp_map: ``{stock_code: corp_code}`` (from :func:`_load_corp_map_with_rotation`)
            — used here only to define the universe; the corp_code lookup for
            each fetch happens inside ``DartScraper`` itself.
        periods: ``(year, quarter)`` pairs to collect, oldest-safe order doesn't matter.
        sleep: Delay between batch calls (politeness, not needed for the quota itself).
        batch_size: Companies per call (frozen at the DART-documented cap of 100).
        done_periods: ``{(code, period)}`` already collected — skipped (resume support).
        refetch: ``{(code, period)}`` to fetch even if in ``done_periods`` — 정정공시분
            (:func:`_corrected_filings`).
        today: ``YYYYMMDD`` for the avail_date look-ahead guard (defaults to now).
        failures: 배치 실패 ``(period, status)`` 를 덧붙일 리스트(호출부가 넘겨 받아 본다).
            ``None`` 이면 내부 리스트를 써서 버린다.
        knowledge_date: ``"today"`` (기본) 또는 ``"avail"``.

            일간 수집에서는 ``today`` 가 맞다 — 그 값을 실제로 오늘 알게 됐고,
            정정공시라면 새 버전으로 쌓여야 한다.

            **과거 백필에는 ``avail`` 을 써야 한다.** 오래전에 공시돼 계속 공개돼
            있던 값을 이제서야 수집하는 경우, ``today`` 를 박으면 "2026년에 알게 된
            2018년 실적"이 되어 ``knowledge_date <= asof`` 로 읽는 과거 시점
            백테스트에서 **통째로 안 보인다**. migration 001 이 기존 행을
            ``knowledge_date = avail_date`` 로 채운 것과 같은 규약이다.

            ``avail`` 은 법정 마감 근사라 마감 뒤에 낸 실적엔 너무 이르다(226340 2026Q2:
            avail 08-14, 실제 접수 10-07). 그래서 ``filed_dates`` 에 정기보고서 접수일이
            있으면 ``max(avail, 접수일)`` 을 찍는다(AUDIT M-01).
        filed_dates: ``{(code, "YYYYQn"): "YYYYMMDD"}`` — ``earnings_disclosures`` periodic
            접수일(:func:`_filed_dates`). ``knowledge_date="avail"`` 일 때만 쓴다. 없는 (종목, 분기)는 ``avail``.
        december: ``{code: 12월 결산인 첫 분기}``(:func:`_december_year_ends`). ``knowledge_date="avail"`` 일 때만 쓴다.
            비12월 결산사, 그리고 결산월 근거도 그 분기 접수일도 없는 종목은 ``today`` 를 찍는다 — 늦은 도장은
            안전하고 이른 도장은 lookahead 다. ``None`` 이면 모두 12월 결산으로 본다.

    Returns:
        Rows ready for :func:`.storage.upsert_earnings` — one per (code, period)
        with at least one non-``None`` figure (:func:`_has_figures`),
        ``avail_date`` ≤ ``today``.
    """
    today = today or datetime.now().strftime("%Y%m%d")
    done_periods = (done_periods or set()) - (refetch or set())
    filed_dates = filed_dates or {}
    stock_codes = list(corp_map.keys())
    ki = [0]
    rows: list[tuple] = []
    failures = [] if failures is None else failures
    stamped_today: set[str] = set()
    for year, q in periods:
        avail = _available_date(f"{year}-{QUARTER_END[q][:2]}-{QUARTER_END[q][2:]}",
                               is_annual=(q == 4)).strftime("%Y%m%d")
        if avail > today:
            continue
        period = f"{year}Q{q}"
        pending = [sc for sc in stock_codes if (sc, period) not in done_periods]
        for b0 in range(0, len(pending), batch_size):
            batch_codes = pending[b0:b0 + batch_size]
            result, failure = await _fetch_multi_with_rotation(scrapers, keys, ki, batch_codes, year, q)
            if failure:
                failures.append((period, failure))
            for sc in batch_codes:
                ni, nip, rev, revp, oi, oip = result[sc]
                if not _has_figures(result[sc]):
                    continue
                if knowledge_date == "avail":
                    filed = filed_dates.get((sc, period))
                    dec = _is_december(december, sc, period)
                    if dec is False or (dec is None and not filed):
                        kd = today   # 회계분기 라벨이라 avail·접수일이 다른 분기 것일 수 있다
                        stamped_today.add(sc)
                    else:
                        kd = max(avail, filed) if filed else avail   # 늦게 낸 실적은 접수일(M-01)
                else:
                    kd = today
                rows.append((sc, period, avail, kd, ni, nip, rev, revp, oi, oip))
            await asyncio.sleep(sleep)
        print(f"[{period}] 누적 rows={len(rows)}", flush=True)
    if stamped_today:
        print(f"비12월 결산·결산월 미상 {len(stamped_today)}종목은 knowledge_date={today}: "
              f"{' '.join(sorted(stamped_today))}", flush=True)
    return rows


def _write_row_csv(w: Any, code: str, period: str, avail: str,
                    ni: float | None, nip: float | None, rev: float | None,
                    revp: float | None, oi: float | None, oip: float | None) -> None:
    """첫 6컬럼(code,period,avail,netinc,prior,yoy)은 기존 스키마 불변 —
    매출·영업이익 4컬럼을 뒤에 append (하위호환: 기존 리더는 앞 6개만 읽음).

    Args:
        w: ``csv.writer`` 객체.
        code: 6자리 종목코드.
        period: ``"YYYYQn"``.
        avail: 가용일 ``"YYYYMMDD"``.
        ni: 당기 순이익.
        nip: 전년 동기 순이익.
        rev: 매출.
        revp: 전년 동기 매출.
        oi: 영업이익.
        oip: 전년 동기 영업이익.
    """
    def _c(x: float | None) -> float | str:
        """``None`` 을 빈 칸으로."""
        return x if x is not None else ""
    w.writerow([code, period, avail, ni, _c(nip),
                _c(yoy_growth(ni, nip)), _c(rev), _c(revp), _c(oi), _c(oip)])


def _write_row_db(con: Any, code: str, period: str, avail: str, known: str,
                   ni: float | None, nip: float | None, rev: float | None,
                   revp: float | None, oi: float | None, oip: float | None) -> None:
    """한 (code, period) 행을 ``earnings`` 에 upsert 한다(per-company 경로).

    Args:
        con: ``storage.connect()`` 연결.
        code: 6자리 종목코드.
        period: ``"YYYYQn"``.
        avail: 가용일 ``"YYYYMMDD"``.
        known: ``knowledge_date`` ``"YYYYMMDD"``.
        ni: 당기 순이익.
        nip: 전년 동기 순이익.
        rev: 매출.
        revp: 전년 동기 매출.
        oi: 영업이익.
        oip: 전년 동기 영업이익.
    """
    from .storage import upsert_earnings
    upsert_earnings(con, [(code, period, avail, known, ni, nip, rev, revp, oi, oip)])


#: 이 분기부터 줄곧 원화가 아닌 단위로 들어오는 종목(migration 025) — 다시 받아도 같은 값이라 받지 않는다.
#: 008700 은 천 원 단위로 추정(×1/1,000), 241560 은 달러 보고 전환(×1/1,300, 환율 비).
SCALE_SHIFT_FROM: dict[str, str] = {"008700": "2019Q1", "241560": "2023Q4"}


def _known_bad(con: Any, periods: list[tuple[int, int]]) -> set[tuple[str, str]]:
    """다시 넣으면 안 되는 (code, period) — 단위 오류로 legacy 에 옮긴 행(023·025) + 장기 단위 오류 종목.

    지운 행은 ``done_periods`` 에 없으므로 그대로 두면 daily_earnings(최근 분기)·earnings_backfill(과거)
    이 "없는 분기" 로 보고 같은 틀린 값을 다시 넣는다. legacy 테이블은 Postgres 에만 있다.

    Args:
        con: ``storage.connect()`` 연결.
        periods: 이번 실행의 ``(year, quarter)`` 목록 — 이 밖의 행은 무시한다.

    Returns:
        건너뛸 ``(code, "YYYYQn")`` 집합.
    """
    wanted = {f"{y}Q{q}" for y, q in periods}
    bad = {(c, p) for c, start in SCALE_SHIFT_FROM.items() for p in wanted if p >= start}
    from .storage import _is_pg, fetchall
    if _is_pg(con):
        for table in ("legacy.earnings_unit_errors", "legacy.earnings_scale_shift"):
            try:
                bad |= {(c, p) for c, p in fetchall(con, f"SELECT code, period FROM {table}", ()) if p in wanted}  # noqa: S608 — 고정 테이블명
            except Exception:  # noqa: BLE001 — 그 마이그레이션 전 DB
                con.rollback()
    return bad


#: 그 종목 다른 분기 규모의 중앙값에서 이 배수를 벗어나면 단위 오류로 본다(023·``dart_shares.UNIT_ERROR_RATIO`` 와 같은 값).
SCALE_ERROR_RATIO = 500
#: 이미 아는 같은 숫자의 정확히 1,000^k 배로 확인된 행은 이만큼만 벗어나도 단위 오류다(096040 2025Q3, 매출이 준 해의 ×1,000).
CONFIRMED_SCALE_RATIO = 30
#: 비교할 다른 분기가 이보다 적으면 판정하지 않는다 — 그중 하나가 틀린 값이면 맞는 행을 버린다(323350, 2행일 때 실측).
MIN_SCALE_REFS = 3


def _thousands(new: list[float | None], old: list[float | None]) -> float | None:
    """같은 숫자여야 할 두 벌이 모두 같은 1,000^k 배(±10%)면 그 배수, 아니면 ``None``.

    Args:
        new: 이번에 받은 값들.
        old: 이미 아는 같은 항목 값들.

    Returns:
        1e3·1e6·1e-3·1e-6 중 하나, 배수가 아니거나 견줄 값이 없으면 ``None``.
    """
    ratios = [abs(n / o) for n, o in zip(new, old) if n and o]
    return next((k for k in (1e3, 1e6, 1e-3, 1e-6) if ratios and all(0.9 <= r / k <= 1.1 for r in ratios)), None)


def _scale_error(period: str, values: tuple[float | None, ...],
                 known: dict[str, tuple[float | None, ...]]) -> float | None:
    """단위 오류로 보이는 행이면 평소 규모 대비 배수, 아니면 ``None``.

    규모 = 당기 순이익·매출·영업이익 절대값 중 최대 — 매출이 거의 없던 회사의 첫 매출이나 적자 전환처럼 한 항목만
    튀는 진짜 변화는 안 걸린다. **매출이 있는 분기끼리, 없는 분기끼리** 견준다: 스팩은 합병하면 규모가 1,000배로 뛴다.
    위로는 모든 값이 1,000 의 배수일 때만, 아래로는 매출이 있을 때만 본다(스팩의 몇백만 원은 진짜다).

    Args:
        period: ``"YYYYQn"``.
        values: 순이익·전년, 매출·전년, 영업이익·전년 6-튜플.
        known: 그 종목의 ``{period: 6-튜플}``. 같은 분기가 있으면 이전 판으로 본다.

    Returns:
        규모 / 중앙값, 단위 오류가 아니거나 판정할 수 없으면 ``None``.
    """
    current, prior = list(values[0::2]), list(values[1::2])
    size = max((abs(v) for v in current if v), default=0.0)
    has_revenue = bool(values[2])
    refs = sorted(
        s for p, old in known.items() if p != period and bool(old[2]) == has_revenue
        and (s := max((abs(v) for v in old[0::2] if v), default=0.0)))
    if not size or len(refs) < MIN_SCALE_REFS:
        return None
    ratio = size / refs[len(refs) // 2]
    up = ratio > 1 and all(v % 1000 == 0 for v in current if v)
    if not up and not (ratio < 1 and has_revenue):
        return None
    off = max(ratio, 1 / ratio)
    if off >= SCALE_ERROR_RATIO:
        return ratio
    year, quarter = int(period[:4]), period[4:]
    same, before, after = (known.get(p) for p in (period, f"{year - 1}{quarter}", f"{year + 1}{quarter}"))
    confirmed = (
        _thousands(current, list(same[0::2])) if same else None,        # 같은 분기의 이전 판
        _thousands(prior, list(before[0::2])) if before else None,      # 이 공시의 전년 동기 = 작년 행의 당기
        _thousands(current, list(after[1::2])) if after else None)      # 이 공시의 당기 = 내년 행의 전년 동기
    if off >= CONFIRMED_SCALE_RATIO and any(k and (k > 1) == (ratio > 1) for k in confirmed):
        return ratio
    return None


def drop_scale_errors(
    rows: list[tuple], known: dict[str, dict[str, tuple[float | None, ...]]],
) -> tuple[list[tuple], list[tuple[tuple, float]]]:
    """(남길 행, 버린 (행, 배수)) — 회사가 단위를 잘못 적어 낸 공시를 적재 전에 뺀다.

    2026-10-12·15 정정 재조회가 002880·250030 2026Q2 를 ×1,000 으로 넣었고 다음 정정까지 한 달 넘게 최신 판이었다.
    나눠서 고치지 않는다(023 과 같은 이유 — 틀린 값보다 없는 값). 버린 분기는 다음 실행이 다시 묻는다.
    실측(2026-12-24): 기존 96,615행에 걸면 8행(전부 단위 오류). 023 이 손으로 가려낸 20행은 뒤 분기까지 견주면 모두, 매일
    수집처럼 앞 분기만 있으면 16행을 잡는다. 버린 행은 기준이 되지 않으므로 **진짜로 500배 넘게 큰 회사가 되면 계속 버린다** —
    이력의 최대 도약은 358배(034810 2021Q4)라 아직 없다. 같은 종목의 ⚠️ 줄이 분기를 넘겨 이어지면 이 경우를 의심한다.

    Args:
        rows: ``(code, period, avail, knowledge_date, *6값)`` 행들.
        known: ``{code: {period: 6-튜플}}``(:func:`_known_figures`). 같은 묶음의 다른 분기도 함께 견준다.

    Returns:
        ``(남길 행, [(버린 행, 평소 규모 대비 배수)])`` — 입력 순서 유지.
    """
    batch: dict[str, dict[str, tuple[float | None, ...]]] = {}
    for r in rows:
        batch.setdefault(r[0], {})[r[1]] = r[4:]
    keep, dropped = [], []
    for r in rows:
        code, period = r[0], r[1]
        have = known.get(code, {})
        refs = {**{p: v for p, v in batch[code].items() if p != period}, **have}
        ratio = _scale_error(period, r[4:], refs)
        if ratio is None:
            keep.append(r)
        else:
            dropped.append((r, ratio))
    return keep, dropped


def _known_figures(con: Any, codes: set[str]) -> dict[str, dict[str, tuple[float | None, ...]]]:
    """``earnings`` 에 있는 그 종목들의 분기별 최신 판 6값.

    Args:
        con: ``storage.connect()`` 연결.
        codes: 종목코드 집합.

    Returns:
        ``{code: {period: (순이익, 전년, 매출, 전년, 영업이익, 전년)}}``.
    """
    if not codes:
        return {}
    from .storage import fetchall
    out: dict[str, dict[str, tuple[float | None, ...]]] = {}
    for code, period, *values in fetchall(
            con, "SELECT code, period, netinc, netinc_prior, revenue, revenue_prior, op_income, op_income_prior "
                 "FROM earnings ORDER BY knowledge_date"):
        if code in codes:
            out.setdefault(code, {})[period] = tuple(values)   # 뒤에 오는 늦은 판이 이긴다
    return out


def _filed_dates(con: Any, periods: list[tuple[int, int]]) -> dict[tuple[str, str], str]:
    """``earnings_disclosures`` periodic(사업·반기·분기보고서) 원본 접수일 — ``--knowledge-date avail`` 의 하한.

    같은 (code, period, kind) 는 가장 이른 원본 한 행이다(``storage.insert_earnings_disclosures``).
    ``rcept_dt`` 는 Postgres ``DATE``·sqlite ``"YYYY-MM-DD"`` 문자열 — 둘 다 ``"YYYYMMDD"`` 로 맞춘다
    (``avail`` 과 문자열로 ``max`` 를 잡는다). 자리표시자 없이 읽고 분기는 파이썬에서 거른다(양 백엔드 공용).

    Args:
        con: ``storage.connect()`` 연결.
        periods: 이번 실행의 ``(year, quarter)`` 목록 — 이 밖의 행은 무시한다.

    Returns:
        ``{(code, "YYYYQn"): "YYYYMMDD"}``.
    """
    from .storage import fetchall
    wanted = {f"{y}Q{q}" for y, q in periods}
    rows = fetchall(con, "SELECT code, period, rcept_dt FROM earnings_disclosures WHERE kind = 'periodic'")
    return {(c, p): str(dt).replace("-", "")[:8] for c, p, dt in rows if p in wanted}


#: 정기보고서 보고서명(괄호 접두 허용) → 종류·기준월. '회계법인사업보고서'·'사업보고서(유동화전문회사)' 는 안 맞는다.
_PERIODIC_TITLE_RE = re.compile(r"^(?:\[[^\]]*\]\s*)?(분기보고서|반기보고서|사업보고서)\s*\(\d{4}\.(\d{2})\)")
#: ``earnings_disclosures`` 정기보고서가 온전히 있는 첫 분기(백필이 접수일 2019-01-01 부터).
DISCLOSURES_FROM = "2019Q1"
#: 12월 결산이면 있어야 할 보고서가 이만큼 비어야 비12월 결산으로 본다. 1~2건은 보고서를 못 낸 회사나
#: 접수일 수집이 밀린 분기에서도 나온다(007630·028040·030790·045890·080440 이 2건, 실측 2026-12-24).
MIN_MISSING_REPORTS = 3


def _is_december(december: dict[str, str | None] | None, code: str, period: str) -> bool | None:
    """그 종목의 그 분기가 12월 결산 회계연도의 것인가.

    Args:
        december: :func:`_december_year_ends` 결과. ``None`` 이면 가리지 않는다(전부 12월로 본다).
        code: 종목코드.
        period: ``"YYYYQn"``.

    Returns:
        참·거짓, 근거가 없는 종목이면 ``None``.
    """
    if december is None:
        return True
    if code not in december:
        return None
    start = december[code]
    return start is not None and period >= start


def _half_years(period: str) -> int:
    """반기 단위 순번(``"2026Q2"`` 다음이 ``"2026Q4"``).

    Args:
        period: ``"YYYYQ2"`` 또는 ``"YYYYQ4"``.

    Returns:
        이웃한 반기끼리 1 차이 나는 정수.
    """
    return int(period[:4]) * 2 + (period[-1] == "4")


def _december_year_ends(con: Any) -> dict[str, str | None]:
    """종목 → 12월 결산인 첫 분기(``""`` = 이력 전체, ``None`` = 비12월). 근거가 없으면 키가 없다 —
    ``--knowledge-date avail`` 도장이 쓴다.

    ``period`` 는 회계분기 라벨이라 비12월 결산사에선 달력 분기말 + 45일이 실제 공시보다 이르다(6월 결산
    001080 의 2026Q1 = 7~9월, 접수 2026-11-11, avail 05-15). ``fnlttMultiAcnt`` 의 ``rcept_no`` 를 설치된
    클라이언트가 버리므로 DB 에 있는 것으로 가린다. 비12월 결산의 근거:

    - ``disclosures`` 보고서명의 기준월이 종류와 안 맞는다(``사업보고서 (2026.06)``).
    - ``earnings_disclosures``(12월 결산 기준월만 담는다)에 마지막 반기·사업보고서 뒤로 분기보고서만
      ``MIN_MISSING_REPORTS`` 건 이상 — 6월 결산사는 분기보고서 월(3·9월)만 12월 결산사와 같다.
    - 접수일 백필을 마친 종목인데 마지막 정기보고서 행 뒤로 ``earnings`` 분기가 그만큼 더 있다(3·9월 결산사 등).

    12월 결산의 근거는 반기(06)·사업(12)보고서 행이다. 둘 다면 비12월이 이긴다(6월 결산으로 바꾼 032800·334970).
    **12월로 바꾼 회사**는 바꾼 뒤 첫 반기·사업보고서 행부터만 12월이다. 그 앞에 분기보고서 행이나 (접수일 백필을 마친 종목의)
    ``earnings`` 분기가 ``MIN_MISSING_REPORTS`` 건 이상 있거나, 반기·사업보고서 행 사이가 그만큼 비었으면(12월 → 6월 → 12월로
    두 번 바꾼 131100·227950) 바꾸기 전 이력이다. 033250 은 2023년까지 6월 결산이라 2019Q1 = 2019년 7~9월인데, 종목
    단위로 12월이라 하던 때는 05-15 로 도장 찍었다. 이런 종목 14.
    실측 2026-12-24: ``earnings`` 3,035종목 중 비12월 45, 근거 없음 77(신규 상장·2019 전 폐지). DART 의 실제 회계기간
    (``fnlttMultiAcnt`` 반기 ``thstrm_dt``, 2019~2026, 2,927종목)과 맞추면 비12월을 12월로 본 것 0, 반대로 본 것 5종목
    10개 해(023960·032800·066110·160600·334970 — 늦은 도장이라 미래를 당겨 보지는 않는다).

    Args:
        con: ``storage.connect()`` 연결.

    Returns:
        ``{code: 12월 결산인 첫 "YYYYQn" | "" | None}``.
    """
    from .storage import checked_codes, fetchall
    periodic: dict[str, set[str]] = {}
    for code, period in fetchall(con, "SELECT code, period FROM earnings_disclosures WHERE kind = 'periodic'"):
        periodic.setdefault(code, set()).add(period)
    scanned = checked_codes(con, CHECKED_DART_FILING_DATES)
    reported: dict[str, set[str]] = {}
    for code, period in fetchall(con, "SELECT DISTINCT code, period FROM earnings WHERE period >= ?",
                                 (DISCLOSURES_FROM,)):
        if code in scanned:
            reported.setdefault(code, set()).add(period)

    out: dict[str, str | None] = {}
    for code in periodic.keys() | reported.keys():
        have, quarters = periodic.get(code, set()), reported.get(code, set())
        half_or_annual = sorted(p for p in have if p[-1] in "24")
        if half_or_annual:
            first = half_or_annual[0]
            out[code] = first if sum(p < first for p in have | quarters) >= MIN_MISSING_REPORTS else ""
            for before, after in zip(half_or_annual, half_or_annual[1:]):
                if _half_years(after) - _half_years(before) > MIN_MISSING_REPORTS:
                    out[code] = after
        last = half_or_annual[-1] if half_or_annual else ""
        if (sum(p > last for p in have) >= MIN_MISSING_REPORTS
                or sum(p > max(have, default="") for p in quarters) >= MIN_MISSING_REPORTS):
            out[code] = None
    for code, title in fetchall(con, "SELECT DISTINCT ticker, title FROM disclosures "
                                     "WHERE source = 'dart' AND ticker <> '' AND title LIKE ?", ("%보고서 (%",)):
        m = _PERIODIC_TITLE_RE.match(title.strip())
        if m and m.group(2) not in _REPORT_KIND_QUARTERS[m.group(1)]:
            out[code] = None
    return out


def _recent_quarters(n: int, today: datetime | None = None) -> list[tuple[int, int]]:
    """가용일(:func:`_available_date`)이 ``today`` 이전인 가장 최근 N개 분기.

    **현재 분기부터 세던 예전 정의는 1년에 두 번 통째로 비었다(2026-10-12 실측).** 10/8 의
    ``--recent-quarters 2`` 는 (2026Q4, 2026Q3) 였고 둘 다 가용일 전이라 건너뛰어 10/1~11/13
    동안 ``DONE rows=0`` 만 찍었다 — 2026Q2 를 늦게 낸 회사(226340, 10/7 반기보고서)는 그 뒤로도
    창 밖이라 영영 안 들어왔다. 7/1~8/13·1/1~3/30 도 같은 구멍이다. 가용일이 지난 분기만 센다.

    Args:
        n: 셀 분기 수.
        today: 기준 시각. ``None`` 이면 지금.

    Returns:
        최근 분기부터 ``(year, quarter)`` N개.
    """
    today = today or datetime.now()
    year, q = today.year, (today.month - 1) // 3 + 1
    out: list[tuple[int, int]] = []
    while len(out) < n:
        end = f"{year}-{QUARTER_END[q][:2]}-{QUARTER_END[q][2:]}"
        if _available_date(end, is_annual=(q == 4)) <= pd.Timestamp(today.date()):
            out.append((year, q))
        q -= 1
        if q == 0:
            q, year = 4, year - 1
    return out


def _universe_query(args: argparse.Namespace) -> tuple[str, dict]:
    """SQL (+ params) selecting the code universe: all ``daily_bars`` codes or top-N liquid.

    Args:
        args: ``all_codes``·``top_n`` 이 있는 CLI 인자.

    Returns:
        ``storage.universe_query`` 의 ``(sql, params)``.
    """
    return universe_query(all_codes=args.all_codes, top_n=args.top_n)


def _period_placeholders(periods: list[tuple[int, int]]) -> tuple[str, dict[str, str]]:
    """``period IN (...)`` 의 자리표시자 문자열과 파라미터 dict.

    pyformat(``%(name)s``) 이다 — 이 경로는 psycopg2 전용이다(``universe_query`` 도
    같은 스타일을 쓴다).

    **함수로 뽑아둔 이유가 있다.** 원래 이 두 줄은 ``main()`` 안에 인라인이었고,
    자리표시자를 ``",".join(["%(p%d)s" % i for i in ...])`` 로 만들었다. 그런데
    ``"%(p%d)s"`` 를 ``%`` 연산자에 넘기면 파이썬은 ``%(...)s`` 를 **매핑 키**로
    읽어 ``TypeError: format requires a mapping`` 을 던진다. 문자열 안에 리터럴
    ``%`` 를 남기려면 ``%%`` 여야 한다.

    그 코드는 `daily_earnings` 를 2026-08-27 에 두 번(재시도 포함) 실패시켰다.
    ``main()`` 안에 있어서 단위 테스트가 닿지 않았고, 검증할 때 표현식을 **손으로
    옮겨 적어** 돌리는 바람에 옮기면서 ``%%`` 로 고쳐 써서 통과했다 — 실행되는
    코드가 아니라 사본을 시험한 것이다. 이제 그 사본이 존재할 수 없다.

    ``%`` 연산자를 아예 안 쓰고 f-string 으로 만든다.

    Args:
        periods: ``(year, quarter)`` 목록(중복 허용).

    Returns:
        ``("%(p0)s,%(p1)s,...", {"p0": "YYYYQn", ...})`` — 분기는 정렬·중복 제거된다.
    """
    want = sorted({f"{year}Q{q}" for year, q in periods})
    ph = ",".join(f"%(p{i})s" for i in range(len(want)))
    return ph, {f"p{i}": v for i, v in enumerate(want)}


async def _run(args: argparse.Namespace, keys: list[str], con: Any,
                codes: list[str], periods: list[tuple[int, int]], today: str) -> int:
    """수집 본체 — 정정공시 재조회 대상을 고르고 multi-batch 또는 종목별 경로로 받아 쓴다.

    Args:
        args: CLI 인자(``db_table``·``out``·``multi_batch``·``corrections_days``·``sleep``·``knowledge_date``).
        keys: DART API 키 순서.
        con: ``storage.connect()`` 연결(이 함수가 닫는다).
        codes: 대상 종목코드.
        periods: 받을 ``(year, quarter)`` 목록.
        today: ``"YYYYMMDD"``.

    Returns:
        종료 코드 — 0 성공, 1 배치·정정공시 목록 조회 실패가 있었거나 종목별 경로가 일한도로 멈췄을 때.

    Raises:
        DartQuotaExceededError: corp_code 매핑에서 모든 키가 일한도일 때.
        RuntimeError: corp_code 매핑이 모든 키에서 비었을 때.
    """
    scrapers = {key: DartScraper(api_key=key) for key in keys}
    try:
        # done_periods는 multi-batch/per-company 두 경로가 공유한다 — DISTINCT +
        # 이번 실행이 실제로 볼 분기로 제한한다. 예전엔 `SELECT code, period FROM
        # earnings`로 테이블 전체를 pandas로 끌어와 파이썬에서 중복을 버렸는데,
        # 키가 (code, period, knowledge_date)라 정정공시 버전까지 전부 딸려온다.
        done_periods: set[tuple[str, str]] = set()
        filed_dates: dict[tuple[str, str], str] = {}
        december: dict[str, str | None] | None = None
        if args.db_table and periods:
            ph, ph_params = _period_placeholders(periods)
            existing = pd.read_sql_query(
                f"SELECT DISTINCT code, period FROM earnings WHERE period IN ({ph})",  # noqa: S608 — 자리표시자만 조립
                con, params=ph_params)
            done_periods = set(zip(existing["code"], existing["period"]))
            done_periods |= _known_bad(con, periods)   # 단위 오류로 뺀 분기는 다시 받지 않는다(023·025)
            if args.knowledge_date == "avail":
                # 늦게 낸 실적에 법정 마감일(avail)을 찍지 않도록 실제 접수일을 하한으로(M-01)
                filed_dates = _filed_dates(con, periods)
                december = _december_year_ends(con)
                print(f"정기보고서 접수일 {len(filed_dates)}건 (earnings_disclosures periodic), "
                      f"비12월 결산 {sum(d is None for d in december.values())}종목, 12월로 바꾼 {sum(bool(d) for d in december.values())}종목", flush=True)
        else:
            con.close()

        # 정정공시분은 done_periods 에 있어도 다시 받는다 — _corrected_filings 참고.
        # 이번 실행의 분기 밖(2016~)도 본다 — 최근 2분기만 보던 때는 list.json 이 이미 준 2025Q4 등의 정정을 버렸고,
        # 일요일 백필도 done 이라 건너뛰어 원본 값이 영영 최신이었다(2026-09-07~12-23 에 82건).
        refetch: set[tuple[str, str]] = set()
        older: set[tuple[str, str]] = set()
        corrections_failure: str | None = None
        if args.db_table and periods and args.corrections_days:
            since = [(y, q) for y in range(CORRECTIONS_FROM_YEAR, int(today[:4]) + 1) for q in (1, 2, 3, 4)]
            corrected, corrections_failure = await _corrected_filings(
                scrapers, keys, [0], {f"{y}Q{q}" for y, q in since},
                days=args.corrections_days, today=today)
            blocked = corrected & _known_bad(con, since)   # 정정공시도 같은 틀린 단위로 온다(008700 2026Q2, 2026-10-12 재유입)
            corrected -= blocked
            if blocked:   # 정정이 단위를 바로잡았을 수도 있다 — 사람이 확인하고 legacy 행을 지워야 다시 받는다
                print("⚠️ 단위 오류로 막아 둔 분기에 정정공시가 있다(받지 않음): "
                      + " ".join(f"{c}/{p}" for c, p in sorted(blocked)), flush=True)
            this_run = {f"{y}Q{q}" for y, q in periods}
            refetch = {pair for pair in corrected if pair[1] in this_run}
            older = corrected - refetch
            print(f"정정공시 {len(refetch)}건 재조회 (최근 {args.corrections_days}일, "
                  f"이미 수집분 {len(refetch & done_periods)}건), 이전 분기 {len(older)}건", flush=True)
            done_periods -= refetch

        done: set[str] = set()
        if args.out and os.path.exists(args.out):
            for r in csv.reader(open(args.out, encoding="utf-8")):
                if r:
                    done.add(r[0])

        corp = await _load_corp_map_with_rotation(scrapers, keys)
        print(f"corp_map {len(corp)} | universe {len(codes)} | keys {len(keys)} | already done {len(done)}", flush=True)

        if args.multi_batch:
            corp_universe = {sc: cc for sc, cc in corp.items() if sc in set(codes)}
            failures: list[tuple[str, str]] = []
            rows = await collect_all_financials_batched(
                scrapers, keys, corp_universe, periods, sleep=args.sleep,
                done_periods=done_periods, today=today,
                knowledge_date=args.knowledge_date, failures=failures, filed_dates=filed_dates,
                december=december)
            older, over = _cap_corrections({p for p in older if p[0] in corp_universe}, MAX_CORRECTION_CALLS)
            if over:
                failures.append(("이전 분기 정정", f"상한 {MAX_CORRECTION_CALLS}콜 밖 {over}건"))
            if older:
                old_periods = {p for _, p in older}
                rows += await collect_all_financials_batched(
                    scrapers, keys, corp_universe, [(int(p[:4]), int(p[5])) for p in sorted(old_periods)],
                    sleep=args.sleep, today=today, failures=failures,
                    done_periods={(sc, p) for sc in corp_universe for p in old_periods} - older)
            from .storage import upsert_earnings
            rows, dropped = drop_scale_errors(rows, _known_figures(con, {r[0] for r in rows}))
            for r, ratio in dropped:
                print(f"⚠️ {r[0]} {r[1]}: 순이익 {r[4]} 매출 {r[6]} 영업이익 {r[8]} — 평소 규모의 {ratio:.3g}배, "
                      "단위 오류로 보고 버린다", flush=True)
            # rows=받아온 행(단위 오류 뺀), written=실제로 쓴 행(값이 같은 재조회분은 upsert 가 건너뜀)
            written = upsert_earnings(con, rows)
            con.close()
            print(f"DONE rows={len(rows)} written={written} (multi-batch)", flush=True)
            if corrections_failure:
                failures.append(("list.json", corrections_failure))
            if failures:
                # **실패를 성공으로 보고하지 않는다.** 예전엔 네트워크/한도 실패가
                # 조용히 all-None 을 만들고 → `if ni is None: continue` 가 조용히
                # 버려서, 일한도 소진이든 벤더 장애든 `DONE rows=...` 로 exit 0 이었다.
                # Airflow 는 성공으로 기록했고 retries 도 발동하지 않았다.
                kinds = ", ".join(sorted({f"{p}:{s}" for p, s in failures})[:8])
                print(f"❌ DART 배치 {len(failures)}건 실패 (status={kinds})",
                      file=sys.stderr, flush=True)
                return 1
            return 0

        ki = [0]
        f = open(args.out, "a", newline="", encoding="utf-8") if args.out else None
        w = csv.writer(f) if f else None
        n = 0
        quota_stop = ""
        for i, code in enumerate(codes, 1):
            if quota_stop:
                break
            if not args.db_table and (code in done or code not in corp):
                continue
            if args.db_table and code not in corp:
                continue
            for year, q in periods:
                avail = _available_date(f"{year}-{QUARTER_END[q][:2]}-{QUARTER_END[q][2:]}",
                                       is_annual=(q == 4)).strftime("%Y%m%d")
                if avail > today:
                    continue
                period = f"{year}Q{q}"
                if args.db_table and (code, period) in done_periods:
                    continue
                try:
                    ni, nip, rev, revp, oi, oip = await _fetch_with_rotation(scrapers, keys, ki, code, year, q)
                except DartQuotaExceededError:
                    quota_stop = f"{code} {period} ({i}/{len(codes)} 종목)"
                    break
                await asyncio.sleep(args.sleep)
                if not _has_figures((ni, nip, rev, revp, oi, oip)):
                    continue
                if args.db_table:
                    _write_row_db(con, code, period, avail, today, ni, nip, rev, revp, oi, oip)
                else:
                    _write_row_csv(w, code, period, avail, ni, nip, rev, revp, oi, oip)
                n += 1
            if f:
                f.flush()
            if i % 25 == 0:
                print(f"[{i}/{len(codes)}] rows={n}", flush=True)
        if f:
            f.close()
        if args.db_table:
            con.close()
        print(f"DONE rows={n}", flush=True)
        if quota_stop:
            print(f"❌ 모든 DART 키 일한도(020) — {quota_stop} 에서 멈췄다, 그 뒤는 못 받았다", file=sys.stderr, flush=True)
            return 1
        if corrections_failure:
            print(f"❌ DART 정정공시 목록 조회 실패 (status={corrections_failure})", file=sys.stderr, flush=True)
            return 1
        return 0
    finally:
        for scraper in scrapers.values():
            await scraper.close()


def main() -> int:
    """CLI 진입점 — 인자를 검사하고 유니버스·분기를 정해 ``_run`` 을 돌린다.

    Returns:
        ``_run`` 의 종료 코드.

    Raises:
        SystemExit: DART 키가 없거나 인자 조합이 잘못됐을 때(``ap.error``).
    """
    ap = argparse.ArgumentParser(description="DART 분기 순이익 YoY 수집 (PEAD 입력)")
    ap.add_argument("--out", required=False, default=None, help="출력 CSV 경로")
    ap.add_argument("--top-n", type=int, default=800, help="유동성 상위 N종목")
    ap.add_argument("--from-year", type=int, default=2018)
    ap.add_argument("--to-year", type=int, default=datetime.now().year)
    ap.add_argument("--db", default=None)
    ap.add_argument("--sleep", type=float, default=0.25)
    ap.add_argument("--db-table", action="store_true", help="CSV 대신 earnings 테이블에 직접 upsert")
    ap.add_argument("--all-codes", action="store_true", help="유동성 상위 N 대신 daily_bars 전종목 사용")
    ap.add_argument("--knowledge-date", choices=("today", "avail"), default="today",
                    help="수집분의 knowledge_date. 일간 수집=today(기본), "
                         "과거 백필=avail (안 그러면 과거 as-of 조회에서 안 보임)")
    ap.add_argument("--recent-quarters", type=int, default=None,
                    help="전체 이력 대신 최근 N개 분기만 수집 (현재+직전, 일일 증분용)")
    ap.add_argument("--multi-batch", action="store_true",
                    help="fnlttMultiAcnt로 최대 100개씩 묶어 수집 (전종목 백필용, "
                         "회사당 1콜 대신 ~1/100로 콜 수 절감). --db-table과 함께 사용.")
    ap.add_argument("--corrections-days", type=int, default=None,
                    help="최근 N일 정정 정기보고서의 (종목, 분기)는 이미 수집됐어도 다시 받는다 "
                         "(값이 바뀐 경우만 새 knowledge_date 로 쌓임). --db-table 전용.")
    args = ap.parse_args()
    if not args.db_table and not args.out:
        ap.error("--out is required unless --db-table is set")
    if args.multi_batch and not args.db_table:
        ap.error("--multi-batch requires --db-table (batched rows are upserted directly)")
    if args.corrections_days and args.knowledge_date == "avail":
        # 정정값에 avail(원 공시 기준 가용일)을 찍으면 정정 전 시점 as-of 조회에 정정값이 보인다.
        ap.error("--corrections-days 는 --knowledge-date avail 과 함께 쓸 수 없다 (lookahead)")

    keys = collect_keys()
    if not keys:
        raise SystemExit("환경변수 DART_API_KEY 필요")

    from .storage import connect, default_db_path
    con = connect(args.db or str(default_db_path()))
    q_sql, q_params = _universe_query(args)
    top = pd.read_sql_query(q_sql, con, params=q_params)
    codes = top["code"].tolist()

    today = datetime.now().strftime("%Y%m%d")
    if args.recent_quarters is not None:
        periods = _recent_quarters(args.recent_quarters)
    else:
        periods = [(year, q) for year in range(args.from_year, args.to_year + 1) for q in (1, 2, 3, 4)]

    return asyncio.run(_run(args, keys, con, codes, periods, today))


if __name__ == "__main__":
    raise SystemExit(main())
