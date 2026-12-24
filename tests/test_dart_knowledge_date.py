"""``collect_all_financials_batched`` 의 knowledge_date 모드.

과거 백필에 ``today`` 를 박으면 "2026년에 알게 된 2018년 실적"이 되어
``knowledge_date <= asof`` 로 읽는 과거 시점 백테스트에서 통째로 사라진다 —
백필의 목적 자체가 무효가 되는데, 터지지 않고 조용히 비어 보인다.
"""

from __future__ import annotations

import asyncio

import pytest

import collectors.dart_earnings as de

CORP = {"000020": "00100001", "000030": "00100002"}
PERIODS = [(2018, 1)]
TODAY = "20260815"


def _stub_fetch(monkeypatch):
    """DART 호출을 고정 응답으로 대체 — 네트워크·키 불요."""
    async def fake(scrapers, keys, ki, tickers, year, q):
        return {t: (100.0, 90.0, 1000.0, 900.0, 50.0, 45.0) for t in tickers}, None
    monkeypatch.setattr(de, "_fetch_multi_with_rotation", fake)


def _rows(monkeypatch, **kw):
    _stub_fetch(monkeypatch)
    return asyncio.run(de.collect_all_financials_batched(
        {"k": None}, ["k"], CORP, PERIODS, sleep=0, today=TODAY, **kw))


def test_default_mode_stamps_today(monkeypatch):
    """일간 수집: 오늘 알게 된 값이므로 today 가 맞다."""
    rows = _rows(monkeypatch)
    assert rows, "고정 응답이면 행이 나와야 한다"
    for r in rows:
        assert r[3] == TODAY


def test_avail_mode_stamps_avail_date(monkeypatch):
    """과거 백필: 공시된 날 알 수 있었던 값이므로 avail_date."""
    rows = _rows(monkeypatch, knowledge_date="avail")
    assert rows
    for r in rows:
        avail, kd = r[2], r[3]
        assert kd == avail
        assert kd != TODAY


def test_avail_mode_survives_a_point_in_time_read(monkeypatch):
    """avail 모드로 넣은 2018 행은 2019 시점 as-of 조회에 잡혀야 한다."""
    rows = _rows(monkeypatch, knowledge_date="avail")
    asof = "20190101"
    visible = [r for r in rows if r[3] <= asof]
    assert visible, "avail 모드인데 과거 시점에서 안 보이면 백필이 무의미하다"

    stamped_today = _rows(monkeypatch)
    assert not [r for r in stamped_today if r[3] <= asof], (
        "today 모드는 과거 시점에서 안 보이는 게 정상 — 이 대비가 플래그의 존재 이유"
    )


def test_done_periods_still_skips(monkeypatch):
    """이미 수집한 (code, period)는 모드와 무관하게 건너뛴다."""
    rows = _rows(monkeypatch, knowledge_date="avail",
                 done_periods={("000020", "2018Q1")})
    assert [r[0] for r in rows] == ["000030"]


# ── 늦게 낸 실적: avail 하한 = 실제 접수일(AUDIT M-01) ─────────────────────────
# 2018Q1 avail = 03-31 + 45일 = 2018-05-15.


def test_avail_mode_uses_filing_date_when_filed_after_deadline(monkeypatch):
    """마감(avail) 뒤에 접수된 분기는 접수일로 — 마감일을 찍으면 공시 전 as-of 에 보인다."""
    rows = _rows(monkeypatch, knowledge_date="avail",
                 filed_dates={("000020", "2018Q1"): "20180620", ("000030", "2018Q1"): "20180510"})
    kd = {r[0]: (r[2], r[3]) for r in rows}
    assert kd["000020"] == ("20180515", "20180620")   # 늦게 냄 → 접수일
    assert kd["000030"] == ("20180515", "20180515")   # 제때 냄 → avail 그대로(보수적)


def test_avail_mode_without_disclosure_row_keeps_avail(monkeypatch):
    """접수일 행이 없는 (종목, 분기)는 기존 규칙(avail)."""
    rows = _rows(monkeypatch, knowledge_date="avail", filed_dates={("000020", "2017Q4"): "20180620"})
    assert rows and all(r[3] == r[2] == "20180515" for r in rows)


def test_today_mode_ignores_filing_dates(monkeypatch):
    """일간 수집(today)은 접수일과 무관하게 today."""
    rows = _rows(monkeypatch, filed_dates={("000020", "2018Q1"): "20180620"})
    assert rows and all(r[3] == TODAY for r in rows)


def test_filed_dates_reads_periodic_rows_from_sqlite(tmp_path, monkeypatch):
    """``_filed_dates`` — periodic 만, 이번 분기만, ``YYYY-MM-DD`` → ``YYYYMMDD``. 그대로 백필 도장에 물린다."""
    from collectors.storage import connect, insert_earnings_disclosures

    con = connect(tmp_path / "t.db")
    insert_earnings_disclosures(con, [
        ("000020", "2018Q1", "periodic", "2018-06-20", "20180620000001", "분기보고서 (2018.03)"),
        ("000020", "2018Q1", "prelim", "2018-04-05", "20180405000001", "영업(잠정)실적(공정공시)"),
        ("000030", "2018Q1", "periodic", "2018-05-10", "20180510000001", "분기보고서 (2018.03)"),
        ("000030", "2017Q4", "periodic", "2018-03-30", "20180330000001", "사업보고서 (2017.12)"),
    ])
    filed = de._filed_dates(con, PERIODS)
    con.close()
    assert filed == {("000020", "2018Q1"): "20180620", ("000030", "2018Q1"): "20180510"}

    rows = _rows(monkeypatch, knowledge_date="avail", filed_dates=filed)
    assert {r[0]: r[3] for r in rows} == {"000020": "20180620", "000030": "20180515"}


# ── 비12월 결산: period 는 회계분기 라벨이라 avail 이 분기가 끝나기도 전이다 ──────────
# 6월 결산사의 2018Q1 = 2018-07~09월(접수 11월)인데 avail 은 2018-05-15.


def test_avail_mode_never_backdates_a_non_december_company(monkeypatch):
    """접수일 행이 있어도 쓰지 않는다 — 6월 결산사의 (code, 2018Q1) 행은 다른 회계분기 보고서다."""
    rows = _rows(monkeypatch, knowledge_date="avail", december={"000020": None, "000030": ""},
                 filed_dates={("000020", "2018Q1"): "20180514"})
    assert {r[0]: r[3] for r in rows} == {"000020": TODAY, "000030": "20180515"}   # 12월 결산사는 그대로


def test_avail_mode_unknown_year_end_needs_its_own_filing_date(monkeypatch):
    """결산월 근거가 없으면 그 분기 접수일이 있을 때만 12월 규칙, 없으면 today."""
    rows = _rows(monkeypatch, knowledge_date="avail", december={}, filed_dates={("000020", "2018Q1"): "20180620"})
    assert {r[0]: r[3] for r in rows} == {"000020": "20180620", "000030": TODAY}


@pytest.mark.parametrize(("start", "expected"), [("2018Q2", TODAY), ("2018Q1", "20180515")])
def test_avail_mode_treats_quarters_before_the_switch_as_non_december(monkeypatch, start, expected):
    rows = _rows(monkeypatch, knowledge_date="avail", december={"000020": start, "000030": ""})
    assert {r[0]: r[3] for r in rows} == {"000020": expected, "000030": "20180515"}


def test_december_year_ends_from_db_evidence(tmp_path):
    """보고서명 기준월·빠진 반기/사업보고서·정기보고서 없는 실적으로 가린다. 1~2건 빠진 회사는 12월 그대로."""
    from collectors.storage import CHECKED_DART_FILING_DATES, connect, insert_earnings_disclosures, mark_checked

    con = connect(tmp_path / "t.db")

    def periodic(code, *periods):
        insert_earnings_disclosures(con, [
            (code, p, "periodic", "2020-01-01", f"{code}{p}", "보고서") for p in periods])

    def earnings(code, *periods):
        con.executemany("INSERT INTO earnings(code, period, knowledge_date) VALUES(?,?,'2020-01-01')",
                        [(code, p) for p in periods])

    def title(code, name):
        con.execute("INSERT INTO disclosures(id,source,title,url,ticker,published_at,collected_at) "
                    "VALUES(?,'dart',?,'u',?,'2026-11-11','2026-11-11')", (f"{code}{name}", name, code))

    periodic("DEC", "2025Q3", "2025Q4", "2026Q1", "2026Q2", "2026Q3")
    title("DEC", "분기보고서 (2026.09)")
    title("DEC", "[기재정정]사업보고서 (2025.12)")
    periodic("GAP", "2021Q4", "2022Q1", "2022Q3")                        # 반기보고서 하나를 못 낸 12월 결산사(007630)
    periodic("JUN", "2025Q1", "2025Q3", "2026Q1", "2026Q3")              # 6월 결산 — 분기보고서 월만 12월과 같다
    periodic("MOVED", "2021Q2", "2021Q4", "2022Q1", "2022Q3", "2023Q1")  # 6월 결산으로 바꿨다(032800)
    earnings("MAR", "2025Q3", "2025Q4", "2026Q1")                        # 3월 결산 — 정기보고서 행이 없다
    earnings("NEW", "2023Q4", "2024Q4", "2025Q4")                        # 접수일 백필 전 신규 상장 — 모른다
    mark_checked(con, CHECKED_DART_FILING_DATES, ["DEC", "GAP", "JUN", "MOVED", "MAR", "MARDEC"], "2026-10-12")
    title("SEP", "[기재정정]사업보고서 (2026.09)")
    periodic("TODEC", "2019Q1", "2019Q3", "2020Q1", "2020Q3", "2020Q4", "2021Q1", "2021Q2")   # 6월 → 12월(033250)
    earnings("MARDEC", "2019Q1", "2019Q2", "2019Q3")                     # 3월 → 12월 — 바꾸기 전엔 보고서 행이 없다(019570)
    periodic("MARDEC", "2019Q4", "2020Q1", "2020Q2")
    periodic("TWICE", "2018Q4", "2019Q1", "2019Q3", "2020Q1", "2020Q3", "2020Q4", "2021Q2")   # 12월 → 6월 → 12월(131100)
    periodic("HOLE", "2018Q4", "2019Q1", "2019Q3", "2020Q1", "2020Q2", "2020Q4")   # 반기·사업보고서 둘을 못 낸 12월 결산사
    title("ABS", "사업보고서(유동화전문회사) (2026.06)")
    con.commit()
    got = de._december_year_ends(con)
    con.close()
    assert got == {"DEC": "", "GAP": "", "HOLE": "", "JUN": None, "MOVED": None, "MAR": None, "SEP": None,
                   "TODEC": "2020Q4", "MARDEC": "2019Q4", "TWICE": "2020Q4"}
