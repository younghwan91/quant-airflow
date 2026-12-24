"""DART earnings collection via krx-fundamentals-client's ``DartScraper``.

Network is faked by monkeypatching ``DartScraper`` methods directly (no real
HTTP) — the rotation/failure-detection logic is what's under test here, not
DART's wire format (that lives in krx-fundamentals-client's own test suite).
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime

import pandas as pd
import pytest
from krx_fundamentals_client import DartQuotaExceededError, DartScraper, FinancialStatement, ReportType

from collectors import dart_earnings, storage
from collectors.dart_earnings import (
    _fetch_multi_with_rotation,
    _fetch_with_rotation,
    _load_corp_map_with_rotation,
    _period_placeholders,
    _recent_quarters,
    _statement_to_tuple,
    _universe_query,
    collect_all_financials_batched,
    collect_keys,
    yoy_growth,
)


def _stmt(ticker="005930", year=2023, report_type=ReportType.Q1, **kw) -> FinancialStatement:
    return FinancialStatement(ticker=ticker, year=year, report_type=report_type, **kw)


def _run(coro):
    return asyncio.run(coro)


def test_yoy_growth_math_and_guards():
    assert yoy_growth(200.0, 100.0) == 1.0            # +100%
    assert yoy_growth(50.0, 100.0) == -0.5            # -50%
    assert yoy_growth(10.0, -20.0) == 1.5             # divides by |prior|
    assert yoy_growth(10.0, 0) is None                # no divide-by-zero
    assert yoy_growth(None, 100.0) is None


def test_statement_to_tuple_extracts_current_and_prior():
    stmt = _stmt(net_income=200.0, net_income_prior=100.0,
                 revenue=1000.0, revenue_prior=900.0,
                 operating_income=300.0, operating_income_prior=250.0)
    assert _statement_to_tuple(stmt) == (200.0, 100.0, 1000.0, 900.0, 300.0, 250.0)


def test_statement_to_tuple_none_is_all_none():
    assert _statement_to_tuple(None) == (None,) * 6


def test_collect_keys_priority_order(monkeypatch):
    monkeypatch.setenv("DART_API_KEY", "k1")
    monkeypatch.setenv("DART_API_KEY_2", "k2")
    monkeypatch.delenv("DART_API_KEY_3", raising=False)
    assert collect_keys() == ["k1", "k2"]
    monkeypatch.delenv("DART_API_KEY", raising=False)
    monkeypatch.delenv("DART_API_KEY_2", raising=False)
    assert collect_keys() == []          # 키 없으면 빈 리스트


def test_fetch_rotates_to_next_key_on_daily_limit(monkeypatch):
    # 키1은 일한도(020), 키2는 정상 → 로테이션 후 키2 데이터 반환.
    calls = []
    good = _stmt(net_income=200.0, net_income_prior=100.0, revenue=1000.0, revenue_prior=900.0)

    async def fake_fetch_financials(self, ticker, year, report_type):
        calls.append(self.api_key)
        if self.api_key == "k1":
            raise DartQuotaExceededError("한도초과")
        return good

    monkeypatch.setattr(DartScraper, "fetch_financials", fake_fetch_financials)
    scrapers = {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}
    ki = [0]
    ni, nip, rev, revp, oi, oip = _run(
        _fetch_with_rotation(scrapers, ["k1", "k2"], ki, "005930", 2023, 1))
    assert ki[0] == 1                    # 키2로 로테이션됨
    assert calls == ["k1", "k2"]         # k1(020) 후 k2 재시도
    assert (ni, rev) == (200.0, 1000.0)  # 키2 데이터 파싱됨


def test_fetch_raises_when_every_key_is_limited(monkeypatch):
    # 키 하나뿐인데 020이면 로테이션 불가 → 예외. all-None 이면 "안 낸 회사"(013)와 구분이 안 된다.
    async def always_exhausted(self, ticker, year, report_type):
        raise DartQuotaExceededError("한도초과")

    monkeypatch.setattr(DartScraper, "fetch_financials", always_exhausted)
    scrapers = {"only": DartScraper(api_key="only")}
    ki = [0]
    with pytest.raises(DartQuotaExceededError):
        _run(_fetch_with_rotation(scrapers, ["only"], ki, "005930", 2023, 1))
    assert ki[0] == 0


def test_per_company_run_stops_and_fails_when_quota_runs_out(tmp_path, monkeypatch, capsys):
    """일한도로 뒤 종목을 못 받았으면 DONE·exit 0 이 아니라 exit 1 — 그 뒤 종목은 묻지도 않는다."""
    asked = []

    async def corp_codes(self):
        return {"000010": "1", "000020": "2", "000030": "3"}

    async def fetch(self, ticker, year, report_type):
        asked.append(ticker)
        if ticker == "000020":
            raise DartQuotaExceededError("한도초과")
        return _stmt(ticker=ticker, net_income=2.0, net_income_prior=1.0)

    monkeypatch.setattr(DartScraper, "load_corp_codes", corp_codes)
    monkeypatch.setattr(DartScraper, "fetch_financials", fetch)
    out = tmp_path / "e.csv"
    args = argparse.Namespace(db_table=False, out=str(out), multi_batch=False, corrections_days=None,
                              sleep=0, knowledge_date="today")
    rc = _run(dart_earnings._run(args, ["only"], storage.connect(tmp_path / "t.db"),
                                 ["000010", "000020", "000030"], [(2023, 1)], "20240101"))
    assert rc == 1 and asked == ["000010", "000020"]
    assert "000020 2023Q1 (2/3 종목)" in capsys.readouterr().err
    assert out.read_text(encoding="utf-8").startswith("000010")


def test_write_row_db_upserts_correct_tuple_shape(monkeypatch):
    # --db-table 모드는 CSV 대신 storage.upsert_earnings를 호출해야 하고,
    # 튜플 순서는 _EARNINGS_COLS(code,period,avail_date,knowledge_date,netinc,
    # netinc_prior,revenue,revenue_prior,op_income,op_income_prior)와 정확히 일치해야 한다.
    calls = []
    monkeypatch.setattr(
        "collectors.storage.upsert_earnings",
        lambda con, records: calls.append((con, records)),
    )
    dart_earnings._write_row_db(
        "fake_con", "005930", "2023Q1", "20230515", "20230515",
        200.0, 100.0, 1000.0, 900.0, 300.0, 250.0,
    )
    assert len(calls) == 1
    con, records = calls[0]
    assert con == "fake_con"
    assert records == [("005930", "2023Q1", "20230515", "20230515",
                        200.0, 100.0, 1000.0, 900.0, 300.0, 250.0)]


def test_write_row_db_passes_none_through_without_coercion(monkeypatch):
    # DB 경로는 CSV 경로(_c)와 달리 빈 값을 ""로 바꾸지 않고 None 그대로 넘겨야 한다
    # (psycopg2/sqlite가 NULL을 네이티브로 처리하므로).
    calls = []
    monkeypatch.setattr(
        "collectors.storage.upsert_earnings",
        lambda con, records: calls.append(records),
    )
    dart_earnings._write_row_db(
        "fake_con", "005930", "2023Q1", "20230515", "20230515",
        -50.0, None, None, None, None, None,
    )
    assert calls == [[("005930", "2023Q1", "20230515", "20230515",
                       -50.0, None, None, None, None, None)]]


def test_recent_quarters_counts_only_available_quarters():
    # 7/11: 2026Q3·Q2 는 가용일(11/14·8/14) 전 — 예전엔 이 둘을 세서 7/1~8/13 내내 0행이었다
    assert _recent_quarters(2, today=datetime(2026, 7, 11)) == [(2026, 1), (2025, 4)]
    # 10/8: 예전 (2026Q4, Q3) → 둘 다 건너뛰어 226340 의 10/7 반기보고서를 못 받았다
    assert _recent_quarters(2, today=datetime(2026, 10, 8)) == [(2026, 2), (2026, 1)]
    # 가용일 당일은 포함
    assert _recent_quarters(1, today=datetime(2026, 8, 14)) == [(2026, 2)]


def test_recent_quarters_crosses_year_boundary():
    # 2/1: 2026Q1·2025Q4(3/31) 는 아직 — 2025Q3 부터
    assert _recent_quarters(3, today=datetime(2026, 2, 1)) == [(2025, 3), (2025, 2), (2025, 1)]


def test_universe_query_all_codes_has_no_limit():
    args = argparse.Namespace(all_codes=True, top_n=800)
    sql, params = _universe_query(args)
    assert "LIMIT" not in sql
    assert "DISTINCT" in sql
    assert params == {}


def test_universe_query_default_uses_top_n_limit():
    args = argparse.Namespace(all_codes=False, top_n=800)
    sql, params = _universe_query(args)
    assert "LIMIT %(n)s" in sql
    assert params == {"n": 800}


def test_all_codes_universe_includes_newly_listed_stock():
    # 신규상장(IPO) 종목은 daily_bars에 최근 며칠치만 있고 과거 이력이 없다 —
    # --all-codes 유니버스 쿼리가 이런 종목도 상장 첫날부터 바로 포함하는지 검증.
    con = storage.connect(":memory:")
    storage.upsert_daily_bars(con, [
        ("005930", "2026-07-10", 70000, 71000, 69500, 70500, 1000000, 70000000000),
        ("999999", "2026-07-10", 10000, 10500, 9800, 10200, 50000, 500000000),  # 오늘 상장한 신규종목
    ])
    args = argparse.Namespace(all_codes=True, top_n=800)
    sql, params = _universe_query(args)

    import pandas as pd
    codes = pd.read_sql_query(sql, con, params=params)["code"].tolist()
    assert "999999" in codes
    assert "005930" in codes


def test_new_stock_with_no_prior_earnings_is_never_skipped():
    # 신규상장 종목은 earnings 테이블에 (code, period) 이력이 전혀 없다 —
    # done_periods 조회에서 빈 집합이 나와야 하고, 그 종목의 모든 분기가
    # (기존 종목의 새 분기와 마찬가지로) 정상적으로 fetch 대상이어야 한다.
    con = storage.connect(":memory:")
    storage.upsert_earnings(con, [
        ("005930", "2023Q1", "20230515", "20230515", 200.0, 100.0, 1000.0, 900.0, 300.0, 250.0),
    ])

    import pandas as pd
    existing = pd.read_sql_query("SELECT code, period FROM earnings", con)
    done_periods = set(zip(existing["code"], existing["period"]))

    new_code = "999999"
    assert not any(code == new_code for code, _ in done_periods)
    assert (new_code, "2023Q1") not in done_periods  # 스킵 대상 아님 → fetch 진행


def test_load_corp_map_rotates_past_key_with_daily_limit(monkeypatch):
    # 키1이 020(한도초과)이면 키2로 넘어가서 정상 로드되어야 한다 — 실제 장애 재현:
    # 14.5시간 백필 중 키1이 한도에 걸려 정상 종료됐는데, 바로 재트리거하니
    # 키1만 써서 로테이션 없이 즉시 죽었던 버그.
    calls = []

    async def fake_load_corp_codes(self):
        calls.append(self.api_key)
        if self.api_key == "k1":
            raise DartQuotaExceededError("한도초과")
        return {"005930": "00126380"}

    monkeypatch.setattr(DartScraper, "load_corp_codes", fake_load_corp_codes)
    scrapers = {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}
    result = _run(_load_corp_map_with_rotation(scrapers, ["k1", "k2"]))
    assert calls == ["k1", "k2"]
    assert result == {"005930": "00126380"}


def test_load_corp_map_rotation_raises_after_all_keys_exhausted(monkeypatch):
    async def always_exhausted(self):
        raise DartQuotaExceededError("한도초과")

    monkeypatch.setattr(DartScraper, "load_corp_codes", always_exhausted)
    scrapers = {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}
    with pytest.raises(DartQuotaExceededError):
        _run(_load_corp_map_with_rotation(scrapers, ["k1", "k2"]))


def test_load_corp_map_empty_payload_is_a_failure_not_zero_rows(monkeypatch):
    # 2026-10-09 실측: corpCode 가 ZIP 이 아닌 응답 → 빈 dict → corp_map 0 → DONE rows=0 → 성공 처리.
    calls = []

    async def empty_then_ok(self):
        calls.append(self.api_key)
        return {} if self.api_key == "k1" else {"005930": "00126380"}

    monkeypatch.setattr(DartScraper, "load_corp_codes", empty_then_ok)
    scrapers = {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}
    assert _run(_load_corp_map_with_rotation(scrapers, ["k1", "k2"])) == {"005930": "00126380"}

    async def always_empty(self):
        return {}

    monkeypatch.setattr(DartScraper, "load_corp_codes", always_empty)
    with pytest.raises(RuntimeError, match="비었다"):
        _run(_load_corp_map_with_rotation(scrapers, ["k1", "k2"]))


def test_fetch_multi_rotates_to_next_key_on_daily_limit(monkeypatch):
    good = {"005930": _stmt(net_income=200.0, net_income_prior=100.0)}
    calls = []

    async def fake_fetch_batch(self, tickers, year, report_type, on_status=None):
        calls.append(self.api_key)
        if self.api_key == "k1":
            raise DartQuotaExceededError("한도초과")
        return good

    monkeypatch.setattr(DartScraper, "fetch_financials_batch", fake_fetch_batch)
    scrapers = {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}
    ki = [0]
    out, failure = _run(_fetch_multi_with_rotation(scrapers, ["k1", "k2"], ki, ["005930"], 2023, 1))
    assert ki[0] == 1
    assert calls == ["k1", "k2"]
    assert out["005930"][:2] == (200.0, 100.0)
    assert failure is None, "로테이션이 성공했으면 실패로 세면 안 된다"


def test_fetch_multi_no_rotation_when_all_keys_exhausted(monkeypatch):
    async def always_exhausted(self, tickers, year, report_type, on_status=None):
        raise DartQuotaExceededError("한도초과")

    monkeypatch.setattr(DartScraper, "fetch_financials_batch", always_exhausted)
    scrapers = {"only": DartScraper(api_key="only")}
    ki = [0]
    out, failure = _run(_fetch_multi_with_rotation(scrapers, ["only"], ki, ["005930"], 2023, 1))
    assert out == {"005930": (None,) * 6}
    assert failure == "020"


@pytest.mark.parametrize(("statuses", "stmt", "expected"), [
    ([], None, dart_earnings.NO_RESPONSE),     # 타임아웃 — 클라이언트가 삼키고 아무 status 도 안 준다
    (["013"], None, None),                     # 이 배치엔 낸 회사가 없다
    ([], _stmt(), None),                       # 000 인데 아는 계정이 없다(2016Q3 등 백필에서 흔하다)
    (["800"], None, "800"),
])
def test_fetch_multi_reports_a_silent_batch_as_a_failure(monkeypatch, statuses, stmt, expected):
    async def fake(self, tickers, year, report_type, on_status=None):
        for status in statuses:
            on_status(status, "ctx")
        return {"005930": stmt, "000660": None}

    monkeypatch.setattr(DartScraper, "fetch_financials_batch", fake)
    out, failure = _run(_fetch_multi_with_rotation(
        {"k1": DartScraper(api_key="k1")}, ["k1"], [0], ["005930", "000660"], 2023, 1))
    assert out == {"005930": (None,) * 6, "000660": (None,) * 6}
    assert failure == expected


def test_collect_all_financials_batched_chunks_by_batch_size_and_skips_done_periods():
    # 4개 종목 중 1개는 done_periods라 배치대상에서 먼저 빠지고, 남은 3개가
    # batch_size=2로 2개 배치(2+1)로 분할돼야 한다. 레주메(완료분 재수집 안 함)도 확인.
    corp_map = {
        "005930": "00126380", "000660": "00164779",
        "035420": "00266961", "051910": "00356361",
    }
    calls = []

    async def fake_fetch_multi_with_rotation(scrapers, keys, ki, tickers, year, quarter):
        calls.append(list(tickers))
        return {t: (100.0, 50.0, None, None, None, None) for t in tickers}, None

    orig = dart_earnings._fetch_multi_with_rotation
    dart_earnings._fetch_multi_with_rotation = fake_fetch_multi_with_rotation
    try:
        rows = _run(collect_all_financials_batched(
            {"k1": None}, ["k1"], corp_map, [(2023, 1)], batch_size=2, sleep=0.0,
            done_periods={("000660", "2023Q1")}, today="20991231"))
    finally:
        dart_earnings._fetch_multi_with_rotation = orig

    assert len(calls) == 2                       # 3종목(1개 제외) → 배치 2개(2+1)
    assert sum(len(c) for c in calls) == 3        # 000660은 done_periods라 배치 대상에서 빠짐
    codes_seen = {r[0] for r in rows}
    assert codes_seen == {"005930", "035420", "051910"}
    assert "000660" not in codes_seen             # 레주메: 이미 완료분 재수집 안 함
    row = next(r for r in rows if r[0] == "005930")
    assert row[1] == "2023Q1"
    assert row[4:6] == (100.0, 50.0)              # netinc, netinc_prior


def test_a_quota_exhausted_batch_is_reported_not_swallowed():
    """일한도 소진이 `DONE rows=0` 으로 조용히 성공 보고되던 경로.

    예전엔 네트워크/한도 실패가 조용히 all-None을 만들고 → 호출부의
    `if ni is None: continue`가 버려서, Airflow는 성공으로 기록하고 retries도
    발동하지 않았다.
    """
    async def exhausted(scrapers, keys, ki, tickers, year, quarter):
        return {t: (None,) * 6 for t in tickers}, "020"

    orig = dart_earnings._fetch_multi_with_rotation
    dart_earnings._fetch_multi_with_rotation = exhausted
    try:
        failures: list[tuple[str, str]] = []
        rows = _run(dart_earnings.collect_all_financials_batched(
            {"k1": None}, ["k1"], {"005930": "00126380"}, [(2023, 1)], sleep=0.0,
            today="20991231", failures=failures))
    finally:
        dart_earnings._fetch_multi_with_rotation = orig

    assert rows == []
    assert failures == [("2023Q1", "020")]


def test_a_quarter_with_no_filing_is_not_a_failure():
    """013 = '조회된 데이터가 없습니다' 는 정상이다 — 이걸 실패로 세면 매일 죽는다."""
    async def no_data(scrapers, keys, ki, tickers, year, quarter):
        return {t: (None,) * 6 for t in tickers}, None

    orig = dart_earnings._fetch_multi_with_rotation
    dart_earnings._fetch_multi_with_rotation = no_data
    try:
        failures: list[tuple[str, str]] = []
        _run(dart_earnings.collect_all_financials_batched(
            {"k1": None}, ["k1"], {"005930": "00126380"}, [(2023, 1)], sleep=0.0,
            today="20991231", failures=failures))
    finally:
        dart_earnings._fetch_multi_with_rotation = orig

    assert failures == []


def _patch_multi(monkeypatch, fn):
    monkeypatch.setattr(dart_earnings, "_fetch_multi_with_rotation", fn)


def test_filing_without_net_income_keeps_revenue_and_op_income(monkeypatch):
    """주요계정(fnlttMultiAcnt)에 당기순이익 계정이 아예 없는 회사가 있다.

    2026-09-15 실측: 대성미생물(036480)·테라사이언스(073640)·형지글로벌(308100)·
    리센스메디컬(394420)은 08-14 에 반기보고서를 냈지만 응답 IS 계정이 매출액·
    영업이익·법인세차감전 순이익·총포괄손익뿐이었다. 예전엔 ``ni is None`` 이면
    행 전체를 버려서 매출·영업이익까지 사라졌고, done_periods 에도 안 들어가
    매일 다시 묻고 매일 버렸다. 순이익은 NULL(모름)로 두고 나머지는 남긴다.
    """
    async def revenue_only(scrapers, keys, ki, tickers, year, quarter):
        return {t: (None, None, 6.0, 7.0, -1.0, 2.0) for t in tickers}, None

    _patch_multi(monkeypatch, revenue_only)
    rows = _run(collect_all_financials_batched(
        {"k1": None}, ["k1"], {"036480": "00177320"}, [(2026, 2)], sleep=0.0, today="20991231"))
    assert len(rows) == 1
    assert rows[0][4:] == (None, None, 6.0, 7.0, -1.0, 2.0)


def test_corrected_filing_is_refetched_even_if_already_done(monkeypatch):
    """정정공시가 난 (code, period) 는 done_periods 에 있어도 다시 받아야 한다.

    예전엔 done_periods 스킵 때문에 한 번 수집된 분기는 DART 에 다시 묻지 않았다 —
    ``upsert_earnings`` 의 '바뀐 값만 새 knowledge_date 로 쌓는다' 가 발동할 기회가
    없었다. 2026-09-15 실측: 엠디바이스(226590) 09-08 기재정정으로 전년동기
    순이익이 1,134,731,569 → 1,392,881,023 으로 바뀌었는데 DB 는 원본 그대로였다.
    """
    calls = []

    async def fake(scrapers, keys, ki, tickers, year, quarter):
        calls.extend(tickers)
        return {t: (1.0, 2.0, 3.0, 4.0, 5.0, 6.0) for t in tickers}, None

    _patch_multi(monkeypatch, fake)
    rows = _run(collect_all_financials_batched(
        {"k1": None}, ["k1"], {"226590": "x", "005930": "y"}, [(2026, 2)], sleep=0.0,
        done_periods={("226590", "2026Q2"), ("005930", "2026Q2")},
        refetch={("226590", "2026Q2")}, today="20991231"))
    assert calls == ["226590"]
    assert [r[0] for r in rows] == ["226590"]


@pytest.mark.parametrize(("report_nm", "expected"), [
    ("[기재정정]반기보고서 (2026.06)", {"2026Q2"}),
    ("[첨부정정]분기보고서 (2026.03)", {"2026Q1", "2026Q3"}),   # 12월 결산 1분기 · 6월 결산 3분기(001080)
    ("[기재정정]분기보고서 (2026.09)", {"2026Q1", "2026Q3"}),   # 6월 결산 1분기(950210) · 12월 결산 3분기
    ("[기재정정]분기보고서 (2025.12)", {"2025Q1", "2025Q3"}),   # 9월 결산 1분기(003610) · 3월 결산 3분기(021880)
    ("[기재정정]사업보고서 (2025.12)", {"2025Q4"}),
    ("[기재정정]사업보고서 (2026.06)", {"2026Q4"}),             # 6월 결산 001080 — DART bsns_year 2026
    ("[기재정정]반기보고서 (2026.09)", {"2026Q2"}),             # 3월 결산 021880
    ("반기보고서 (2026.06)", set()),                            # 원본은 정정이 아니다
    ("[기재정정]증권신고서(지분증권)", set()),
])
def test_corrected_periods_from_report_name(report_nm, expected):
    """기대값은 2026-12-24 ``fnlttMultiAcnt`` 의 (bsns_year, reprt_code) → ``thstrm_dt`` 실측."""
    assert dart_earnings._corrected_periods(report_nm) == expected


class _Resp:
    def __init__(self, data):
        self._data = data

    def json(self):
        return self._data


def _list_page(items, total_page=1, status="000"):
    return {"status": status, "total_page": total_page, "list": items}


def test_corrected_filings_pages_and_filters(monkeypatch):
    pages = {
        "1": _list_page([
            {"stock_code": "226590", "report_nm": "[기재정정]반기보고서 (2026.06)"},
            {"stock_code": "005930", "report_nm": "반기보고서 (2026.06)"},
            {"stock_code": " ", "report_nm": "[기재정정]반기보고서 (2026.06)"},  # 비상장
        ], total_page=2),
        "2": _list_page([
            {"stock_code": "001680", "report_nm": "[기재정정]반기보고서 (2026.06)"},
            {"stock_code": "000020", "report_nm": "[기재정정]사업보고서 (2025.12)"},  # 이번 periods 밖
        ], total_page=2),
    }
    seen = []

    async def fake_fetch(self, url, params=None, **kw):
        seen.append((url.rsplit("/", 1)[-1], params["pblntf_ty"], params["bgn_de"], params["end_de"]))
        return _Resp(pages[params["page_no"]])

    monkeypatch.setattr(DartScraper, "fetch", fake_fetch)
    scrapers = {"k1": DartScraper(api_key="k1")}
    out, failure = _run(dart_earnings._corrected_filings(
        scrapers, ["k1"], [0], {"2026Q2", "2026Q3"}, days=45, today="20260915"))
    assert failure is None
    assert out == {("226590", "2026Q2"), ("001680", "2026Q2")}
    assert seen == [("list.json", "A", "20260801", "20260915")] * 2


def test_corrected_filings_no_data_is_not_failure(monkeypatch):
    async def fake_fetch(self, url, params=None, **kw):
        return _Resp({"status": "013", "message": "조회된 데이타가 없습니다."})

    monkeypatch.setattr(DartScraper, "fetch", fake_fetch)
    out, failure = _run(dart_earnings._corrected_filings(
        {"k1": DartScraper(api_key="k1")}, ["k1"], [0], {"2026Q2"}, days=7, today="20260915"))
    assert out == set() and failure is None


def test_corrected_filings_rotates_on_quota_and_reports_other_errors(monkeypatch):
    calls = []

    async def fake_fetch(self, url, params=None, **kw):
        calls.append(self.api_key)
        if self.api_key == "k1":
            return _Resp({"status": "020", "message": "한도 초과"})
        return _Resp({"status": "800", "message": "시스템 점검"})

    monkeypatch.setattr(DartScraper, "fetch", fake_fetch)
    ki = [0]
    out, failure = _run(dart_earnings._corrected_filings(
        {"k1": DartScraper(api_key="k1"), "k2": DartScraper(api_key="k2")}, ["k1", "k2"], ki,
        {"2026Q2"}, days=7, today="20260915"))
    assert calls == ["k1", "k2"] and ki[0] == 1
    assert out == set()
    assert failure == "800", "정정 목록을 못 받았으면 조용히 성공으로 넘기면 안 된다"


def test_period_placeholders_are_valid_pyformat():
    """2026-08-27 daily_earnings 를 두 번 죽인 회귀.

    자리표시자를 ``"%(p%d)s" % i`` 로 만들면 파이썬이 ``%(...)s`` 를 매핑 키로 읽어
    ``TypeError: format requires a mapping`` 이 난다. 이 테스트는 ``main()`` 이
    실제로 부르는 함수를 그대로 부른다 — 표현식을 손으로 옮겨 적으면 옮기면서
    고쳐 써서 통과해버린다(그게 원래 사고의 원인이었다).
    """
    ph, params = _period_placeholders([(2026, 2), (2026, 1)])
    assert ph == "%(p0)s,%(p1)s"
    assert params == {"p0": "2026Q1", "p1": "2026Q2"}
    # psycopg2 가 실제로 바인딩하는 모양인지 — 문자열 보간이 성립해야 한다.
    assert f"period IN ({ph})" % params == "period IN ('2026Q1','2026Q2')".replace("'", "")


def test_period_placeholders_dedupe_and_sort():
    ph, params = _period_placeholders([(2025, 4), (2026, 1), (2025, 4)])
    assert ph == "%(p0)s,%(p1)s"
    assert list(params.values()) == ["2025Q4", "2026Q1"]


def test_period_placeholders_empty_is_caller_guarded():
    """빈 periods 는 `IN ()` 를 만든다 — main() 이 `and periods` 로 막는다."""
    ph, params = _period_placeholders([])
    assert ph == "" and params == {}



def test_known_bad_blocks_scale_shift_codes_from_their_start(tmp_path):
    from collectors.dart_earnings import _known_bad
    from collectors.storage import connect

    con = connect(tmp_path / "t.db")          # sqlite: legacy 테이블 없음 → 장기 단위 오류 규칙만
    bad = _known_bad(con, [(2026, 2), (2018, 4), (2023, 3), (2023, 4)])
    assert ("008700", "2026Q2") in bad and ("008700", "2018Q4") not in bad
    assert ("241560", "2023Q4") in bad and ("241560", "2023Q3") not in bad


# ── 단위 오류(×1,000) — 적재 전 가드와 정정 재조회 ──────────────────────────────────


def _q(ni, rev, oi, *, nip=None, revp=None, oip=None):
    """(순이익, 전년, 매출, 전년, 영업이익, 전년) — ``earnings`` 값 6개 순서."""
    return (ni, nip, rev, revp, oi, oip)


#: 002880 의 실제 값(2026-12-24).
_002880 = {
    "2025Q2": _q(2706577013.0, 152948442879.0, 10277439353.0),
    "2025Q3": _q(4720977028.0, 159276444091.0, 5977650211.0),
    "2025Q4": _q(-651589067.0, 633397608367.0, 30205846731.0),
    "2026Q1": _q(3531766853.0, 189277522855.0, 7288600471.0),
}
_002880_Q2 = _q(14468219968.0, 252999996254.0, 13495638433.0, nip=2706577013.0, revp=152948442879.0, oip=10277439353.0)


def _times(values, k):
    return tuple(None if v is None else v * k for v in values)


def _judge(values, known, period="2026Q2"):
    row = ("002880", period, "20260814", "20261012", *values)
    keep, dropped = dart_earnings.drop_scale_errors([row], {"002880": known})
    assert len(keep) + len(dropped) == 1
    return "drop" if dropped else "keep"


def test_scale_guard_drops_thousandfold_rows_in_both_directions():
    assert _judge(_002880_Q2, _002880) == "keep"
    assert _judge(_times(_002880_Q2, 1000), _002880) == "drop"            # 2026-10-12 에 실제로 들어간 값
    assert _judge(_times(_002880_Q2, 1e-6), _002880) == "drop"            # 001740 2017Q3 — 백만원 단위
    # 틀린 판이 최신이어도 맞는 정정은 버리지 않는다
    assert _judge(_002880_Q2, {**_002880, "2026Q2": _times(_002880_Q2, 1000)}) == "keep"


def test_scale_guard_confirms_smaller_jumps_with_the_prior_year_column():
    """매출이 준 해의 ×1,000 은 중앙값의 500배가 안 된다 — 전년 동기 열이 작년 행의 정확히 1,000배면 버린다."""
    shrunk = _q(-386456826000.0, 12143634010000.0, -2207842650000.0, nip=2706577013000.0, revp=152948442879000.0,
                oip=10277439353000.0)
    assert _judge(shrunk, _002880) == "drop"
    unconfirmed = _q(-386456826000.0, 12143634010000.0, -2207842650000.0, nip=2706577013.0, revp=152948442879.0,
                     oip=10277439353.0)
    assert _judge(unconfirmed, _002880) == "keep"


def test_scale_guard_keeps_real_jumps():
    bio = {f"2025Q{q}": _q(-5e9 + q, 2e6 + q, -4.8e9 + q) for q in (1, 2, 3, 4)}
    assert _judge(_q(41_000_000_000.0, 50_000_000_000.0, 40_000_000_000.0), bio) == "keep"   # 첫 기술료 — 매출만 25,000배
    assert _judge(_q(-5_100_000_000.0, 0.0, -4_900_000_000.0), bio) == "keep"                # 매출 0
    spac = {f"2025Q{q}": _q(9e6 + q, None, -4e6 + q) for q in (1, 2, 3, 4)}
    assert _judge(_q(9_000_000_000.0, 80_000_000_000.0, 7_000_000_000.0), spac) == "keep"    # 스팩 합병
    assert _judge(_q(738_587.0, None, -11_829.0), {p: _q(4e9, None, 3e9) for p in bio}) == "keep"   # 매출 없는 작은 분기
    assert _judge(_times(_002880_Q2, 1000), dict(list(_002880.items())[:2])) == "keep"      # 견줄 분기가 둘뿐 — 모른다


def test_scale_guard_uses_the_same_batch_for_a_new_company():
    """DB 에 행이 없는 신규 종목의 과거 백필 — 같은 묶음의 다른 분기가 기준이 된다."""
    rows = [("002880", p, "20260101", "20260101", *v) for p, v in _002880.items()]
    bad = ("002880", "2026Q2", "20260814", "20260814", *_times(_002880_Q2, 1000))
    keep, dropped = dart_earnings.drop_scale_errors([*rows, bad], {})
    assert keep == rows and [r for r, _ in dropped] == [bad]


def _run_batched(monkeypatch, path, *, statements, periods=((2026, 2),), done=(), corrected=(), today="20261224",
                 knowledge_date="today"):
    """``--db-table --multi-batch --corrections-days 45`` 를 sqlite 로 끝까지 돌린다 — ``(종료 코드, 물어본 (종목, 연도, 종류))``.

    바꿔 끼우는 것은 네트워크와 psycopg2 전용(pyformat) 조회 하나뿐이다. ``statements``: ``{(종목, 연도, 종류): 값 6개}``,
    없는 조합은 DART 처럼 013. ``corrected``: ``list.json`` 이 줄 ``(종목, 보고서명)``.
    """
    asked = []
    codes = sorted({code for code, *_ in statements} | {code for code, _ in done})

    async def corp_codes(self):
        return {code: code for code in codes}

    async def batch(self, tickers, year, report_type, on_status=None):
        asked.extend((t, year, report_type) for t in tickers)
        out = {}
        for t in tickers:
            v = statements.get((t, year, report_type))
            out[t] = v and _stmt(ticker=t, year=year, report_type=report_type, net_income=v[0], net_income_prior=v[1],
                                 revenue=v[2], revenue_prior=v[3], operating_income=v[4], operating_income_prior=v[5])
        if not any(out.values()):
            on_status("013", "ctx")
        return out

    async def fetch(self, url, params=None, **kw):
        assert url.endswith("/list.json")
        return _Resp(_list_page([{"stock_code": c, "report_nm": nm} for c, nm in corrected]))

    monkeypatch.setattr(DartScraper, "load_corp_codes", corp_codes)
    monkeypatch.setattr(DartScraper, "fetch_financials_batch", batch)
    monkeypatch.setattr(DartScraper, "fetch", fetch)
    monkeypatch.setattr(dart_earnings.pd, "read_sql_query",
                        lambda sql, con, params=None: pd.DataFrame(list(done), columns=["code", "period"]))
    args = argparse.Namespace(db_table=True, out=None, multi_batch=True, corrections_days=45, sleep=0,
                              knowledge_date=knowledge_date)
    rc = _run(dart_earnings._run(args, ["k1"], storage.connect(path), codes, list(periods), today))
    return rc, asked


def _stored(path, code):
    con = storage.connect(path)
    rows = con.execute("SELECT period, knowledge_date, revenue FROM earnings WHERE code=? ORDER BY 1, 2", (code,)).fetchall()
    con.close()
    return [tuple(r) for r in rows]


def test_avail_run_uses_the_stored_year_ends(tmp_path, monkeypatch):
    """``--knowledge-date avail`` 이 결산월 표를 실제로 넘기는가 — 6월 결산사의 2019Q1(7~9월)에 05-15 를 찍지 않는다."""
    path = tmp_path / "t.db"
    con = storage.connect(path)
    storage.insert_earnings_disclosures(con, [
        (code, p, "periodic", "2020-01-01", f"{code}{p}", "보고서") for code, periods in {
            "000030": ("2018Q4", "2019Q2"),
            "033250": ("2019Q1", "2019Q3", "2020Q1", "2020Q3", "2020Q4", "2021Q1"),   # 2020Q4 부터 12월 결산
        }.items() for p in periods])
    con.close()
    figures = _q(1.0, 100.0, 5.0)
    rc, _ = _run_batched(monkeypatch, path, knowledge_date="avail", periods=((2019, 1), (2021, 1)), statements={
        ("000030", 2019, ReportType.Q1): figures,
        ("033250", 2019, ReportType.Q1): figures, ("033250", 2021, ReportType.Q1): figures})
    assert rc == 0
    assert _stored(path, "000030") == [("2019Q1", "20190515", 100.0)]
    assert _stored(path, "033250") == [("2019Q1", "20261224", 100.0), ("2021Q1", "20210515", 100.0)]


def test_corrected_filing_does_not_cancel_the_known_bad_block(tmp_path, monkeypatch, capsys):
    """008700 2026Q2 는 legacy 로 옮긴 천 원 단위 행인데 09-29 기재정정으로 2026-10-12 에 다시 들어왔다(N-3)."""
    path = tmp_path / "t.db"
    rc, asked = _run_batched(
        monkeypatch, path, done=[("226590", "2026Q2")],
        statements={("008700", 2026, ReportType.HALF): _q(1466223.0, 45462488.0, 1130847.0),
                    ("226590", 2026, ReportType.HALF): _q(1.0, 3.0, 5.0)},
        corrected=[("008700", "[기재정정]반기보고서 (2026.06)"), ("226590", "[기재정정]반기보고서 (2026.06)")])
    assert rc == 0
    assert asked == [("226590", 2026, ReportType.HALF)]
    assert _stored(path, "008700") == []
    assert "008700/2026Q2" in capsys.readouterr().out   # 정정이 단위를 바로잡았을 수도 있다 — 조용히 버리지 않는다


def test_corrected_filing_with_wrong_unit_is_not_stored(tmp_path, monkeypatch, capsys):
    path = tmp_path / "t.db"
    con = storage.connect(path)
    storage.upsert_earnings(con, [("002880", p, "20260814", "20260814", *v)
                                  for p, v in {**_002880, "2026Q2": _002880_Q2}.items()])
    con.close()
    rc, _ = _run_batched(monkeypatch, path, done=[("002880", "2026Q2")],
                         statements={("002880", 2026, ReportType.HALF): _times(_002880_Q2, 1000)},
                         corrected=[("002880", "[기재정정]반기보고서 (2026.06)")])
    assert rc == 0
    assert [r for r in _stored(path, "002880") if r[0] == "2026Q2"] == [("2026Q2", "20260814", 252999996254.0)]
    assert "002880 2026Q2" in capsys.readouterr().out


def test_correction_of_an_old_quarter_is_fetched_and_versioned_today(tmp_path, monkeypatch):
    """최근 2분기 밖의 정정(사업보고서 2025.12 를 가을에 고침)도 그 종목·분기만 다시 받아 오늘 날짜 새 판으로 쌓는다."""
    path = tmp_path / "t.db"
    con = storage.connect(path)
    storage.upsert_earnings(con, [("000020", "2025Q4", "20260331", "20260331", *_q(1.0, 100.0, 5.0)),
                                  ("000030", "2025Q4", "20260331", "20260331", *_q(1.0, 100.0, 5.0))])
    con.close()
    rc, asked = _run_batched(
        monkeypatch, path, done=[("000020", "2026Q2"), ("000030", "2026Q2")],
        statements={("000020", 2025, ReportType.ANNUAL): _q(1.0, 120.0, 5.0),
                    ("000030", 2025, ReportType.ANNUAL): _q(9.0, 900.0, 9.0),
                    ("008700", 2020, ReportType.ANNUAL): _q(1.0, 2.0, 3.0)},
        corrected=[("000020", "[기재정정]사업보고서 (2025.12)"), ("999999", "[기재정정]사업보고서 (2025.12)"),
                   ("008700", "[기재정정]사업보고서 (2020.12)"), ("000030", "[기재정정]사업보고서 (2015.12)")])
    assert rc == 0
    assert asked == [("000020", 2025, ReportType.ANNUAL)]   # 008700 은 단위 오류 차단, 2015 는 범위 밖
    assert _stored(path, "000020") == [("2025Q4", "20260331", 100.0), ("2025Q4", "20261224", 120.0)]
    assert _stored(path, "000030") == [("2025Q4", "20260331", 100.0)]


def test_old_corrections_are_capped_newest_first_and_the_rest_is_a_failure(tmp_path, monkeypatch, capsys):
    pairs = {(f"{i:06d}", "2024Q4") for i in range(150)} | {("000001", "2020Q1"), ("000001", "2025Q4")}
    kept, over = dart_earnings._cap_corrections(pairs, 2)
    assert over == 51 and ("000001", "2025Q4") in kept and ("000001", "2020Q1") not in kept
    assert dart_earnings._cap_corrections(pairs, 4) == (pairs, 0)

    monkeypatch.setattr(dart_earnings, "MAX_CORRECTION_CALLS", 1)
    rc, asked = _run_batched(
        monkeypatch, tmp_path / "t.db", done=[("000020", "2026Q2")],
        statements={("000020", 2025, ReportType.ANNUAL): _q(1.0, 120.0, 5.0)},
        corrected=[("000020", "[기재정정]사업보고서 (2025.12)"), ("000020", "[기재정정]사업보고서 (2024.12)")])
    assert asked == [("000020", 2025, ReportType.ANNUAL)]
    assert rc == 1 and "이전 분기 정정" in capsys.readouterr().err
