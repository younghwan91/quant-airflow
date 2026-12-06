"""``collect_all_financials_batched`` 의 knowledge_date 모드.

과거 백필에 ``today`` 를 박으면 "2026년에 알게 된 2018년 실적"이 되어
``knowledge_date <= asof`` 로 읽는 과거 시점 백테스트에서 통째로 사라진다 —
백필의 목적 자체가 무효가 되는데, 터지지 않고 조용히 비어 보인다.
"""

from __future__ import annotations

import asyncio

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
