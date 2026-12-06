"""DART 실적 공시일 수집 — 분류·가장 이른 원본·재개·키 순환 (네트워크 불요)."""

from __future__ import annotations

import datetime as dt

import pytest

from collectors.dart_filing_dates import (
    WINDOW_CHUNK_DAYS,
    Lister,
    QuotaExhausted,
    classify,
    collect,
    collect_window,
    earliest,
    quarter_before,
)
from collectors.storage import (
    CHECKED_DART_FILING_DATES,
    checked_codes,
    connect,
    insert_earnings_disclosures,
    upsert_earnings,
)

D = dt.date


@pytest.mark.parametrize(("day", "period"), [
    (D(2020, 4, 7), "2020Q1"),
    (D(2020, 1, 30), "2019Q4"),
    (D(2020, 3, 31), "2019Q4"),     # 분기말 당일은 그 전 분기
    (D(2020, 7, 1), "2020Q2"),
    (D(2020, 12, 31), "2020Q3"),
])
def test_quarter_before(day, period):
    assert quarter_before(day) == period


@pytest.mark.parametrize(("name", "day", "want"), [
    ("연결재무제표기준영업(잠정)실적(공정공시)", D(2020, 4, 7), ("prelim", "2020Q1")),
    ("영업(잠정)실적(공정공시)", D(2021, 2, 10), ("prelim", "2020Q4")),
    ("매출액또는손익구조30%(대규모법인은15%)이상변경", D(2020, 1, 30), ("pl_change", "2019Q4")),
    ("매출액또는손익구조30%(대규모법인은15%)이상변동", D(2021, 4, 2), ("pl_change", "2020Q4")),
    ("매출액또는손익구조30%(대규모법인은15%)이상변경", D(2020, 9, 1), None),   # 비12월 결산
    ("분기보고서 (2020.03)", D(2020, 5, 15), ("periodic", "2020Q1")),
    ("반기보고서 (2020.06)", D(2020, 8, 14), ("periodic", "2020Q2")),
    ("사업보고서 (2019.12)", D(2020, 3, 30), ("periodic", "2019Q4")),
    ("[기재정정]연결재무제표기준영업(잠정)실적(공정공시)", D(2020, 4, 29), None),
    # [첨부추가] 는 원본 공시의 이름만 바뀐 것(접수번호·접수일 그대로) — 원본으로 센다
    ("[첨부추가]분기보고서 (2020.03)", D(2020, 5, 15), ("periodic", "2020Q1")),
    ("[첨부추가]반기보고서 (2026.06)", D(2026, 8, 14), ("periodic", "2026Q2")),
    ("[첨부추가]영업(잠정)실적(공정공시)", D(2026, 7, 9), ("prelim", "2026Q2")),
    ("[첨부정정]사업보고서 (2025.12)", D(2026, 5, 15), None),   # 다른 접수번호의 뒤늦은 별 공시
    ("[첨부추가]사업보고서 (2020.06)", D(2020, 9, 28), None),   # 접두를 떼도 비12월 결산은 뺀다
    ("영업(잠정)실적(공정공시)(자회사의 주요경영사항)", D(2020, 4, 20), None),
    ("사업보고서 (2020.06)", D(2020, 9, 28), None),      # 6월 결산 — earnings period 규약과 안 맞는다
    ("분기보고서 (2020.06)", D(2020, 8, 14), None),
    ("감사보고서제출", D(2020, 2, 24), None),
])
def test_classify(name, day, want):
    assert classify(name, day) == want


def _f(day: str, name: str, no: str) -> dict:
    return {"rcept_dt": day, "report_nm": name, "rcept_no": no}


def test_earliest_keeps_first_original_per_period_and_kind():
    filings = [
        _f("20200429", "연결재무제표기준영업(잠정)실적(공정공시)", "20200429000002"),   # 말일 확정치
        _f("20200407", "연결재무제표기준영업(잠정)실적(공정공시)", "20200407000001"),   # 초순 가이던스
        _f("20200429", "[기재정정]연결재무제표기준영업(잠정)실적(공정공시)", "20200429000003"),
        _f("20200515", "분기보고서 (2020.03)", "20200515000004"),
        _f("20200224", "감사보고서제출", "20200224000005"),
        _f("20200814", "[첨부추가]반기보고서 (2020.06)", "20200814000006"),
    ]
    assert earliest("005930", filings) == [
        ("005930", "2020Q1", "periodic", "2020-05-15", "20200515000004", "분기보고서 (2020.03)"),
        ("005930", "2020Q1", "prelim", "2020-04-07", "20200407000001", "연결재무제표기준영업(잠정)실적(공정공시)"),
        # 보고서명은 DART 가 지금 보여주는 그대로 남긴다
        ("005930", "2020Q2", "periodic", "2020-08-14", "20200814000006", "[첨부추가]반기보고서 (2020.06)"),
    ]


def test_insert_never_moves_known_date_later(tmp_path):
    con = connect(tmp_path / "t.db")
    first = ("005930", "2020Q1", "prelim", "2020-04-07", "a", "x")
    later = ("005930", "2020Q1", "prelim", "2020-04-29", "b", "x")
    insert_earnings_disclosures(con, [first])
    insert_earnings_disclosures(con, [later])
    assert con.execute("SELECT rcept_dt FROM earnings_disclosures").fetchall()[0][0] == "2020-04-07"


class _Resp:
    def __init__(self, body: dict) -> None:
        self._body = body

    def raise_for_status(self) -> None:
        pass

    def json(self) -> dict:
        return self._body


class _FakeDart:
    """corp_code·pblntf_ty·page 별 응답. 키 'dead' 는 늘 020."""

    def __init__(self, pages: dict[tuple[str, str], list[list[dict]]]) -> None:
        self.pages, self.calls = pages, []

    def __call__(self, url, params):
        self.calls.append(params)
        if params["crtfc_key"] == "dead":
            return _Resp({"status": "020", "message": "한도"})
        got = self.pages.get((params.get("corp_code"), params["pblntf_ty"]))
        if not got:
            return _Resp({"status": "013", "message": "없음"})
        return _Resp({"status": "000", "total_page": len(got), "list": got[params["page_no"] - 1]})


def _lister(fake, keys=("k1",), max_calls=1000) -> Lister:
    return Lister(list(keys), max_calls=max_calls, get=fake, sleep=lambda s: None, clock=lambda: 0.0)


def _earnings(con, *codes):
    upsert_earnings(con, [(c, "2020Q1", "2020-05-15", "2020-05-15", 1.0, 1.0, 1.0, 1.0, 1.0, 1.0) for c in codes])


def test_collect_pages_rotates_keys_and_marks_done(tmp_path):
    con = connect(tmp_path / "t.db")
    _earnings(con, "005930", "000660")
    fake = _FakeDart({
        ("C1", "I"): [[_f("20200407", "영업(잠정)실적(공정공시)", "1")], [_f("20200130", "영업(잠정)실적(공정공시)", "2")]],
        ("C1", "A"): [[_f("20200515", "분기보고서 (2020.03)", "3")]],
    })
    stats = collect(con, _lister(fake, keys=("dead", "k1")), {"005930": "C1", "000660": "C2"},
                    since=D(2019, 1, 1), until=D(2026, 10, 12), today="2026-10-12")
    rows = con.execute("SELECT code, period, kind, rcept_dt FROM earnings_disclosures ORDER BY 1,2,3").fetchall()
    assert [tuple(r) for r in rows] == [
        ("005930", "2019Q4", "prelim", "2020-01-30"),
        ("005930", "2020Q1", "periodic", "2020-05-15"),
        ("005930", "2020Q1", "prelim", "2020-04-07"),
    ]
    assert stats["scanned"] == 2 and stats["stopped"] == 0
    assert checked_codes(con, CHECKED_DART_FILING_DATES) == {"005930", "000660"}
    # 다 훑은 종목은 다음 실행에서 다시 안 부른다
    n = len(fake.calls)
    again = collect(con, _lister(fake), {"005930": "C1", "000660": "C2"},
                    since=D(2019, 1, 1), until=D(2026, 10, 12), today="2026-10-13")
    assert len(fake.calls) == n and again["already"] == 2


def test_collect_stops_at_max_calls_without_marking_partial_code(tmp_path):
    con = connect(tmp_path / "t.db")
    _earnings(con, "005930", "000660")
    fake = _FakeDart({})
    # 종목당 2호출(A·I, 둘 다 013) — 3호출이면 두 번째 종목 중간에서 멈춘다
    stats = collect(con, _lister(fake, max_calls=3), {"005930": "C1", "000660": "C2"},
                    since=D(2019, 1, 1), until=D(2026, 10, 12), today="2026-10-12")
    assert stats["stopped"] == 1 and stats["scanned"] == 1
    assert checked_codes(con, CHECKED_DART_FILING_DATES) == {"000660"}   # 정렬순 첫 종목만


def test_all_keys_exhausted_raises_quota():
    lister = _lister(_FakeDart({}), keys=("dead",))
    with pytest.raises(QuotaExhausted):
        lister.filings("C1", D(2019, 1, 1), D(2026, 10, 12))


def _w(day: str, code: str, name: str, no: str) -> dict:
    return {"rcept_dt": day, "report_nm": name, "rcept_no": no, "stock_code": code}


def test_window_ignores_markers_and_keeps_earliest_per_code(tmp_path):
    con = connect(tmp_path / "t.db")
    _earnings(con, "005930", "000660")
    # 백필 마커가 있어도 창 모드는 본다 — 매일 도는 정기 수집이 마커에 막히던 게 이 모드의 이유다
    from collectors.storage import mark_checked
    mark_checked(con, CHECKED_DART_FILING_DATES, ["005930", "000660"], "2026-10-12")
    fake = _FakeDart({
        (None, "I"): [[_w("20261030", "005930", "연결재무제표기준영업(잠정)실적(공정공시)", "20261030800002"),
                       _w("20261031", "999999", "영업(잠정)실적(공정공시)", "20261031800009")],     # earnings 밖
                      [_w("20261008", "005930", "연결재무제표기준영업(잠정)실적(공정공시)", "20261008800001")]],
        (None, "A"): [[_w("20261116", "000660", "[첨부추가]분기보고서 (2026.09)", "20261116000003"),
                       _w("20261116", "", "분기보고서 (2026.09)", "20261116000004"),               # 비상장
                       _w("20261120", "000660", "[기재정정]분기보고서 (2026.09)", "20261120000005")]],
    })
    stats = collect_window(con, _lister(fake), since=D(2026, 10, 6), until=D(2026, 12, 6))
    rows = con.execute("SELECT code, period, kind, rcept_dt, rcept_no FROM earnings_disclosures ORDER BY 1,2,3").fetchall()
    assert [tuple(r) for r in rows] == [
        ("000660", "2026Q3", "periodic", "2026-11-16", "20261116000003"),
        ("005930", "2026Q3", "prelim", "2026-10-08", "20261008800001"),
    ]
    assert stats["rows"] == 2 and stats["codes"] == 2 and stats["listed"] == 6
    assert all("corp_code" not in c for c in fake.calls)
    # 다시 돌려도 그대로(멱등)
    again = collect_window(con, _lister(fake), since=D(2026, 10, 6), until=D(2026, 12, 6))
    assert again["rows"] == 0


def test_window_chunks_long_ranges_under_dart_three_month_limit():
    fake = _FakeDart({(None, "A"): [[_w("20260814", "005930", "반기보고서 (2026.06)", "1")]]})
    lister = _lister(fake)
    lister.window(D(2026, 7, 1), D(2026, 12, 6), types=("A",))
    spans = [(dt.datetime.strptime(c["bgn_de"], "%Y%m%d").date(), dt.datetime.strptime(c["end_de"], "%Y%m%d").date())
             for c in fake.calls]
    assert spans[0][0] == D(2026, 7, 1) and spans[-1][1] == D(2026, 12, 6)
    assert all((b - a).days < WINDOW_CHUNK_DAYS for a, b in spans)
    assert all(spans[i + 1][0] == spans[i][1] + dt.timedelta(days=1) for i in range(len(spans) - 1))


def test_window_empty_listing_is_failure(tmp_path):
    con = connect(tmp_path / "t.db")
    _earnings(con, "005930")
    with pytest.raises(RuntimeError, match="하나도"):
        collect_window(con, _lister(_FakeDart({})), since=D(2026, 11, 23), until=D(2026, 12, 6))


def test_window_quota_stop_writes_nothing(tmp_path):
    con = connect(tmp_path / "t.db")
    _earnings(con, "005930")
    # 첫 페이지(최신 — 말일 확정치)만 받고 멈추면 늦은 날짜를 넣게 된다 → 아무것도 안 쓴다
    fake = _FakeDart({(None, "I"): [[_w("20261030", "005930", "영업(잠정)실적(공정공시)", "2")],
                                    [_w("20261008", "005930", "영업(잠정)실적(공정공시)", "1")]]})
    with pytest.raises(QuotaExhausted):
        collect_window(con, _lister(fake, max_calls=1), since=D(2026, 10, 6), until=D(2026, 12, 6), types=("I",))
    assert con.execute("SELECT COUNT(*) FROM earnings_disclosures").fetchone()[0] == 0
