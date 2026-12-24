"""네이버 m.stock 외국인 보유율·순매수·리포트 — 032 (네트워크 불요)."""

from __future__ import annotations

from collectors import naver_mstock as nm
from collectors.storage import connect


def _item(bd, close="1,802,000", ratio="50.76%", indiv="+20,517"):
    return {"itemCode": "005930", "bizdate": bd, "foreignerPureBuyQuant": "+27,137", "foreignerHoldRatio": ratio,
            "organPureBuyQuant": "-48,134", "individualPureBuyQuant": indiv, "closePrice": close,
            "accumulatedTradingVolume": "150,329"}


def test_parse_trend_keeps_unknown_as_null_and_drops_priceless_rows():
    rows = nm.parse_trend([_item("20161229"), _item("20071012", indiv="-"),
                           _item("20161031", close="-", ratio="-")], "005930")
    assert rows == [("005930", "2016-12-29", 1802000, 150329, 50.76, 27137, -48134, 20517, "naver_mstock"),
                    ("005930", "2007-10-12", 1802000, 150329, 50.76, 27137, -48134, None, "naver_mstock")]


def test_fetch_trend_walks_back_with_oldest_bizdate_until_since():
    calls = []

    def get(path):
        calls.append(path)
        if "bizdate" not in path:
            return [_item(f"2008{m:02d}15") for m in (3, 2)] + [_item("20080115")] * 57 + [_item("20080110")]
        return [_item("20080105"), _item("20071228")] + [_item("20071201")] * 58

    rows = nm.fetch_trend("005930", get=get, sleep=0)
    assert calls[1].endswith("bizdate=20080110") and len(calls) == 2
    assert min(r[1] for r in rows) == "2008-01-05"          # 2008 이전 행은 버린다


def test_fetch_trend_stops_on_short_or_empty_page():
    assert nm.fetch_trend("000000", get=lambda p: [], sleep=0) == []
    assert len(nm.fetch_trend("005930", get=lambda p: [_item("20200102")], sleep=0)) == 1


def test_fetch_research_skips_known_and_reads_goal_price():
    lst = [{"researchId": 2, "itemCode": "005930", "itemName": "삼성전자", "brokerName": "DS", "writeDate": "2026-10-12",
            "title": "t", "category": "종목분석"},
           {"researchId": 1, "itemCode": "005930", "writeDate": "2026-10-01"}]
    detail = {"researchContent": {"opinion": "매수", "goalPrice": "530000", "prevGoalPrice": "268500", "priceAtWriteDate": "268500",
                                  "attachUrl": "u"}}

    def get(path):
        return lst if "page=1" in path else (detail if path.endswith("/2") else None)

    out = nm.fetch_research("005930", {1}, get=get, sleep=0)
    assert out == [(2, "005930", "삼성전자", "DS", "2026-10-12", "t", "종목분석", "매수", 530000, None, 268500, "u",
                    "naver_research")]


def test_run_marks_codes_and_resumes(tmp_path, monkeypatch):
    con = connect(tmp_path / "t.db")
    monkeypatch.setattr(nm, "fetch_trend", lambda code, sleep: nm.parse_trend([_item("20200102")], code))
    assert nm.run(con, "trend", ["005930", "000660"], sleep=0)["rows"] == 2
    assert nm.run(con, "trend", ["005930", "000660"], sleep=0)["skipped"] == 2
    assert con.execute("SELECT foreign_hold_ratio FROM naver_investor_trend WHERE code='000660'").fetchone()[0] == 50.76


def test_prev_goal_price_is_never_stored_because_source_sends_prior_close():
    # 원천 prevGoalPrice = priceAtWriteDate(전 거래일 종가) — 직전 목표가로 오해되지 않게 NULL(035)
    row = nm.parse_research({"researchId": 74557, "itemCode": "005930", "writeDate": "2024-06-05"},
                            {"researchContent": {"goalPrice": "110000", "prevGoalPrice": "75300",
                                                 "priceAtWriteDate": "75300"}})
    assert row[nm.RESEARCH_COLUMNS.index("prev_goal_price")] is None
    assert row[nm.RESEARCH_COLUMNS.index("price_at_write")] == 75300


def _company(rid, wd, code="005930"):
    return {"researchId": rid, "itemCode": code, "itemName": "n", "brokerName": "b", "writeDate": wd,
            "title": "t", "category": "종목분석"}


def test_fetch_recent_research_pages_until_since_and_skips_known():
    pages = {1: [_company(10 + i, "2026-10-13") for i in range(98)] + [_company(9, "2026-10-12"), _company(8, "2026-10-12")],
             2: [_company(7, "2026-10-12"), _company(6, "2026-10-01", code="KR0001")] + [_company(5, "2026-09-01")] * 98}
    calls = []

    def get(path):
        calls.append(path)
        if path.startswith("/research/company"):
            return pages.get(int(path.split("page=")[1]))
        return {"researchContent": {"goalPrice": "1"}}

    recs, listed, transient = nm.fetch_recent_research({9}, "2026-10-02", get=get, sleep=0)
    assert listed == 200 and transient == 0 and sum(c.startswith("/research/company") for c in calls) == 2
    ids = {r[0] for r in recs}
    assert 9 not in ids and 8 in ids and 7 in ids and 6 not in ids and 5 not in ids and len(ids) == 100


def test_alphanumeric_codes_are_collected(tmp_path):
    """2024년부터 새 상장은 ``0009K0`` 꼴이다 — ``isdigit()`` 로 거르면 리포트·수급에서 통째로 빠진다."""
    out, _, _ = nm.fetch_recent_research(set(), "2026-10-01", get=lambda path: (
        [_company(1, "2026-10-12", code="0009K0"), _company(2, "2026-10-12", code="02313A")]
        if path.startswith("/research/company") else None), sleep=0)
    assert [r[1] for r in out] == ["0009K0"]   # 글자로 끝나는 것은 옛 우선주 코드다

    con = connect(tmp_path / "t.db")
    con.executemany("INSERT INTO stocks (code, name) VALUES (?, ?)", [("005930", "a"), ("0009K0", "b")])
    assert nm.universe(con) == ["0009K0", "005930"]


def test_run_daily_raises_on_empty_list_and_upserts(tmp_path):
    import pytest
    con = connect(tmp_path / "t.db")
    with pytest.raises(SystemExit):
        nm.run_daily(con, sleep=0, get=lambda p: [])
    today = __import__("datetime").date.today().isoformat()

    def get(path):
        return [_company(1, today)] if path.startswith("/research/company") else {"researchContent": {"goalPrice": "5"}}

    assert nm.run_daily(con, sleep=0, get=get)["rows"] == 1
    assert nm.run_daily(con, sleep=0, get=get)["new"] == 0          # 이미 있는 id 는 상세를 다시 받지 않는다


# ── 감사 M-02: 408·429·5xx 는 "자료 없음" 이 아니라 일시 실패 ─────────────────────────────

def _http_error(code):
    import urllib.error
    return urllib.error.HTTPError("https://m.stock.naver.com/api/x", code, "err", {}, None)


def test_get_json_retries_429_and_5xx_then_raises_transient_but_404_is_none(monkeypatch):
    import pytest
    calls = []
    monkeypatch.setattr(nm.time, "sleep", lambda s: None)
    for code in (408, 429, 503):
        calls.clear()

        def urlopen(req, timeout, code=code):
            calls.append(code)
            raise _http_error(code)

        monkeypatch.setattr(nm.urllib.request, "urlopen", urlopen)
        with pytest.raises(nm.NaverTransientError):
            nm.get_json("/x", retries=3)
        assert len(calls) == 3                                  # 재시도했다
    calls.clear()

    def not_found(req, timeout):
        calls.append(404)
        raise _http_error(404)

    monkeypatch.setattr(nm.urllib.request, "urlopen", not_found)
    assert nm.get_json("/x", retries=3) is None and calls == [404]   # 진짜 자료 없음은 그대로 None, 재시도 없음


def test_get_json_treats_refusal_as_failure_not_as_missing_data(monkeypatch):
    """400·401·403 을 None 으로 넘기면 목표가 NULL 행·마커로 굳는다 — 재시도 없이 바로 예외."""
    import pytest
    for code in (400, 401, 403):
        calls = []

        def refuse(req, timeout, code=code, calls=calls):
            calls.append(code)
            raise _http_error(code)

        monkeypatch.setattr(nm.urllib.request, "urlopen", refuse)
        with pytest.raises(nm.NaverTransientError, match=str(code)):
            nm.get_json("/x", retries=3)
        assert len(calls) == 1


def _transient_for(*ids):
    def get(path):
        if path.startswith("/research/company"):
            return [_company(i, __import__("datetime").date.today().isoformat()) for i in (1, 2, 3, 4, 5)]
        rid = int(path.rsplit("/", 1)[1])
        if rid in ids:
            raise nm.NaverTransientError(f"HTTP 429 {path}")
        return {"researchContent": {"opinion": "매수", "goalPrice": "100"}}
    return get


def test_fetch_recent_research_skips_transient_detail_instead_of_storing_null():
    recs, listed, transient = nm.fetch_recent_research(set(), "2000-01-01", get=_transient_for(2), sleep=0)
    assert listed == 5 and transient == 1
    assert {r[0] for r in recs} == {1, 3, 4, 5}                 # NULL 목표가 행을 만들지 않는다
    assert all(r[nm.RESEARCH_COLUMNS.index("goal_price")] == 100 for r in recs)


def test_run_daily_retries_transient_next_run_and_fails_on_high_ratio(tmp_path):
    import pytest
    con = connect(tmp_path / "t.db")
    out = nm.run_daily(con, sleep=0, get=_transient_for(2))     # 1/5 = 20% — 문턱(초과) 안
    assert out["transient"] == 1 and out["rows"] == 4
    out = nm.run_daily(con, sleep=0, get=_transient_for())      # 다음 실행이 2 만 다시 받는다
    assert out["new"] == 1 and out["transient"] == 0
    assert con.execute("SELECT goal_price FROM naver_research_reports WHERE research_id=2").fetchone()[0] == 100

    con2 = connect(tmp_path / "t2.db")
    with pytest.raises(SystemExit):
        nm.run_daily(con2, sleep=0, get=_transient_for(1, 2))   # 2/5 > 20% → 비정상 종료
    assert con2.execute("SELECT COUNT(*) FROM naver_research_reports").fetchone()[0] == 3   # 받은 것은 저장


def test_run_does_not_mark_transient_codes(tmp_path, monkeypatch):
    con = connect(tmp_path / "t.db")

    def flaky(code, sleep):
        if code == "000660":
            raise nm.NaverTransientError("HTTP 429")
        return nm.parse_trend([_item("20200102")], code)

    monkeypatch.setattr(nm, "fetch_trend", flaky)
    stats = nm.run(con, "trend", ["005930", "000660"], sleep=0)
    assert stats["codes"] == 1 and stats["transient"] == 1
    monkeypatch.setattr(nm, "fetch_trend", lambda code, sleep: nm.parse_trend([_item("20200102")], code))
    stats = nm.run(con, "trend", ["005930", "000660"], sleep=0)
    assert stats["skipped"] == 1 and stats["codes"] == 1       # 000660 은 마커가 없어 다시 받는다


def test_check_transient_ratio():
    import pytest
    nm.check_transient(0, 0)
    nm.check_transient(1, 5)                                    # 20% 는 문턱 이하
    with pytest.raises(SystemExit):
        nm.check_transient(2, 5)
    with pytest.raises(SystemExit):
        nm.check_transient(3, 3)                                # 전부 일시 실패
