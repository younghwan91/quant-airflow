"""daily_bars_adj_v2 계산 — 029 (DB 불요 — 순수 함수, collect 는 가짜 fetch/upsert)."""

from __future__ import annotations

from datetime import date, time

import pytest

from collectors import adjusted_v2 as av

D = date


def test_adjust_multiplies_only_days_before_event():
    # 005930 2018-05-04 50:1 분할(−98%) — 그 전날까지 × 0.02, 그날부터 그대로
    rows = [(D(2018, 5, 3), 2650000, 2660000, 2600000, 2650000, 1000, 10),
            (D(2018, 5, 4), 53000, 53900, 51800, 51900, 39565391, 20)]
    out = av.adjust(rows, {D(2018, 5, 4): -98.0})
    assert out[0][4] == pytest.approx(53000) and out[0][5] == 50000 and out[0][7] == 2650000
    assert out[0][8] == pytest.approx(0.02)
    assert out[1][4] == 51900 and out[1][8] == 1.0 and out[1][6] == 20


def test_adjust_compounds_later_events_and_skips_broken_rate():
    rows = [(D(2020, 1, d), 100, 100, 100, 100, 10, 1) for d in (1, 2, 3)]
    out = av.adjust(rows, {D(2020, 1, 2): 400.0, D(2020, 1, 3): -50.0, D(2020, 1, 1): -100.0})
    assert [r[8] for r in out] == [pytest.approx(2.5), pytest.approx(0.5), 1.0]


def test_krx_patch_uses_minute_when_basis_matches():
    row = (D(2026, 10, 8), 269500 * 0.5, 0, 0, 263000 * 0.5, 0, 0, 263000, 0.5)
    r, src = av.krx_patch(row, (269500.0, 270000.0, 263000.0, 262000.0, 19_000_000, 5.0e12))
    assert src == "minute_krx"
    assert r[4] == pytest.approx(131000) and r[7] == 262000 and r[5] == 38_000_000 and r[6] == 5_000_000


def test_krx_patch_nulls_instead_of_guessing():
    row = (D(2026, 10, 8), 1000.0, 0, 0, 1000.0, 5, 1, 1000, 1.0)
    r, src = av.krx_patch(row, None)
    assert src == "no_krx_source" and r[1:8] == (None,) * 7
    r, src = av.krx_patch(row, (5000.0, 5000.0, 5000.0, 5000.0, 1, 1.0))   # 분봉이 병합 뒤 기준
    assert src == "minute_basis_mismatch" and r[4] is None


def test_build_code_patches_only_from_krx_only_date():
    rows = [(D(2026, 9, 11), 100, 110, 90, 105, 10, 1), (D(2026, 9, 14), 100, 120, 90, 111, 10, 1)]
    out = av.build_code("000001", rows, {}, {("000001", D(2026, 9, 14)): (100.0, 110.0, 95.0, 104.0, 9, 1e6)})
    assert [(r[1], r[5], r[10]) for r in out] == [(D(2026, 9, 11), 105, "kiwoom_raw"),
                                                   (D(2026, 9, 14), 104.0, "minute_krx")]
    assert len(out[0]) == len(av.COLUMNS)


def test_delisted_rows_keep_naver_adjusted_prices_without_factor():
    out = av.delisted_rows("003450", [(D(2016, 9, 9), 10, 11, 9, 10, 5, 1)], {})
    assert out == [("003450", D(2016, 9, 9), 10, 11, 9, 10, 5, 1, None, None, "naver_adj", "naver_adj")]


def test_infer_events_from_kiwoom_ratio_step():
    # 001530 2022-04-19: 원주가 284,500 → 27,550(10:1 분할), 키움 수정주가는 27,483 → 26,761 — 이벤트 행 없음
    rows = [(D(2022, 4, 18), 284500, 0, 0, 284500, 0, 0), (D(2022, 4, 19), 27550, 0, 0, 27700, 5, 1)]
    adj = {D(2022, 4, 18): 27483.0, D(2022, 4, 19): 26761.0}
    assert av.infer_events(rows, adj, {}) == {D(2022, 4, 19): pytest.approx(-90.0, abs=0.01)}
    assert av.infer_events(rows, adj, {D(2022, 4, 19): -90.0}) == {}        # 키움이 준 값이 있으면 그대로


def test_infer_events_ignores_seam_and_real_moves():
    rows = [(D(2020, 1, 1), 100, 0, 0, 100, 1, 1), (D(2020, 1, 2), 100, 0, 0, 200, 1, 1)]
    assert av.infer_events(rows, {D(2020, 1, 1): 100.0, D(2020, 1, 2): 200.0}, {}) == {}   # 키움도 같이 뛴다
    assert av.infer_events(rows, {D(2020, 1, 1): 10.0, D(2020, 1, 2): 200.0}, {}) == {}    # 수집 이음매(키움 +1900%)


def test_krx_patch_keeps_halted_day_without_minutes():
    row = (D(2026, 10, 8), 1000.0, 1000.0, 1000.0, 1000.0, 0, 0, 1000, 1.0)
    assert av.krx_patch(row, None) == (row, "halted")


def test_listing_start_cuts_only_when_raw_starts_a_week_before_krx():
    raw = [D(2014, 8, 25), D(2014, 11, 14)]
    assert av.listing_start(raw, [D(2014, 11, 14)]) == D(2014, 11, 14)       # 018260 삼성SDS K-OTC
    assert av.listing_start(raw, [D(2014, 8, 27)]) is None                   # 일주일 안 — 같은 시작으로 본다
    assert av.listing_start(raw, []) is None                                 # 네이버 기준 없음 — 자르지 않는다


def test_build_code_nulls_pre_listing_rows_and_keeps_them():
    rows = [(D(2014, 8, 25), 50, 50, 50, 50, 10, 1), (D(2014, 11, 14), 300, 330, 290, 320, 1000, 300)]
    out = av.build_code("018260", rows, {}, {}, start=D(2014, 11, 14))
    assert out[0] == ("018260", D(2014, 8, 25), *([None] * 8), "pre_listing", "kiwoom_raw")
    assert out[1][5] == 320 and out[1][-2] == "kiwoom_raw"


def test_collect_delisted_query_uses_global_start_after_listed_loop(monkeypatch):
    # N-01: 상장 종목 루프가 listing_start 결과(장외 시세 없으면 None)로 전역 start 를 덮어써
    # 폐지 종목 쿼리가 date >= NULL → 0행이 됐다. 상장 1종목(장외 시세 없음) + 폐지 1종목으로 돈다.
    first_raw = D(2010, 1, 4)
    calls: list[tuple[str, tuple]] = []
    upserts: dict[str, list[tuple]] = {}

    def fake_fetchall(con, sql, params=()):
        calls.append((sql, params))
        if sql is av.MINUTE_DAILY_SQL:
            return [("000001", D(2026, 9, 14), 100, 110, 90, 105, 1000, 1.0e8)]
        if "DISTINCT code FROM daily_bars_raw" in sql:
            return [("000001",)]
        if "DISTINCT code FROM daily_bars_delisted_naver" in sql:
            return [("000002",)]
        if "FROM daily_bars_raw WHERE code" in sql:
            return [(D(2020, 1, 2), 100, 110, 90, 105, 1000, 10),
                    (D(2020, 1, 3), 105, 112, 100, 110, 1200, 12)]
        if "FROM daily_bars_delisted_naver WHERE code" in sql:
            since = params[1]
            rows = [(D(2015, 3, 2), 50, 55, 45, 52, 300, 3), (D(2015, 3, 3), 52, 54, 50, 53, 310, 3)]
            return [r for r in rows if since is not None and r[0] >= since]   # SQL: date >= NULL → 0행
        return []   # corporate_actions·daily_bars·daily_bars_listed_naver — 없음(listing_start → None)

    def fake_upsert(con, table, cols, recs, **kw):
        for r in recs:
            upserts.setdefault(r[0], []).append(r)
        return len(recs)

    monkeypatch.setattr(av, "fetchone", lambda con, sql, params: (first_raw,))
    monkeypatch.setattr(av, "fetchall", fake_fetchall)
    monkeypatch.setattr(av, "_upsert", fake_upsert)

    stats = av.collect(object())

    delisted_q = [p for s, p in calls if "FROM daily_bars_delisted_naver WHERE code" in s]
    assert delisted_q == [("000002", first_raw)]
    assert [r[1] for r in upserts["000002"]] == [D(2015, 3, 2), D(2015, 3, 3)]
    assert all(r[10] == "naver_adj" for r in upserts["000002"])
    assert stats["listed"] == 1 and stats["delisted"] == 1 and stats["pre_listing"] == 0
    assert stats["rows"] == len(upserts["000001"]) + 2


def _session(first, last, n=2000):
    """``first``~``last`` 연속매매 분마다 ``n`` 봉 — (시각, 봉 수)."""
    lo, hi = (t.hour * 60 + t.minute for t in (first, last))
    return [(time(m // 60, m % 60), n) for m in range(lo, hi + 1)]


def test_delayed_close_days_picks_only_the_late_close():
    bars = {
        D(2026, 11, 18): _session(time(9, 0), time(15, 19)) + [(time(15, 24), 1), (time(15, 30), 2400)],   # 평일
        D(2026, 11, 19): _session(time(10, 0), time(15, 32)),                                             # 수능
        D(2027, 1, 4): _session(time(10, 0), time(15, 19)) + [(time(15, 30), 2400)],                      # 개장만 지연
    }
    assert av.delayed_close_days([(d, t, n) for d, rows in bars.items() for t, n in rows]) == [D(2026, 11, 19)]
    assert av.delayed_close_days([]) == []


def test_collect_uses_the_late_close_on_a_delayed_day(monkeypatch):
    # 005930 2026-11-19(수능, 10:00~16:30): 15:32 로 자르면 장중가 194,900 이 종가가 된다 — 종가는 196,900
    day = D(2026, 11, 19)
    written = []

    def fake_fetchall(con, sql, params=()):
        if "count(*)" in sql and "minute_bars" in sql:
            return [(day, t, n) for t, n in _session(time(10, 0), time(15, 32))]
        if sql is av.MINUTE_DAILY_SQL:
            late = len(params) > 1 and day in params[1]
            return [("005930", day, 195000, 197500, 194000, 196900 if late else 194900, 1000, 1.0e8)]
        if "DISTINCT code FROM daily_bars_raw" in sql:
            return [("005930",)]
        if "FROM daily_bars_raw WHERE code" in sql:
            return [(day, 195000, 198000, 194000, 197200, 1500, 300)]
        return []

    monkeypatch.setattr(av, "fetchone", lambda con, sql, params: (D(2007, 11, 22),))
    monkeypatch.setattr(av, "fetchall", fake_fetchall)
    monkeypatch.setattr(av, "_upsert", lambda con, table, cols, recs, **kw: written.extend(recs) or len(recs))

    av.collect(object())

    assert [(r[5], r[8], r[10]) for r in written] == [(196900, 196900, "minute_krx")]
