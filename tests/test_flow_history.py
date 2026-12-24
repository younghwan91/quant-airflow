"""키움 공매도·신용·프로그램 과거 백필 — 033 (네트워크 불요)."""

from __future__ import annotations

import pytest
from kiwoom_client.base import KiwoomAPIError

from collectors import flow_history as fh
from collectors.storage import checked_codes, connect, mark_checked, upsert_daily_bars, upsert_short_selling


def test_short_windows_cover_range_newest_first_without_gaps():
    w = fh.short_windows("20160901", "20180101", days=300)
    assert w[0][1] == "20180101" and w[-1][0] == "20160901"
    for (lo, _hi), (_lo2, hi2) in zip(w, w[1:]):
        assert fh._prev_day(lo) == hi2


def test_walk_back_moves_anchor_to_day_before_oldest_and_stops_at_since():
    pages = {"20170110": [{"dt": "20170109"}, {"dt": "20170105"}],
             "20170104": [{"dt": "20170103"}, {"dt": "20161228"}, {"dt": "20161201"}]}
    calls = []

    def call(dt):
        calls.append(dt)
        return pages.get(dt, [])

    rows = fh.walk_back(call, "20161215", "20170110")
    assert calls == ["20170110", "20170104"]
    assert [r["dt"] for r in rows] == ["20170109", "20170105", "20170103", "20161228"]


def test_walk_back_stops_when_listing_start_reached():
    assert fh.walk_back(lambda dt: [{"dt": "20200102"}] if dt == "20200110" else [], "20160901", "20200110") \
        == [{"dt": "20200102"}]


def test_build_program_records_parses_signed_and_skips_today():
    rows = [{"dt": "20161229", "cur_prc": "+1802000", "trde_qty": "150329", "prm_sell_amt": "70453",
             "prm_buy_amt": "86484", "prm_netprps_amt": "+16031", "prm_sell_qty": "39309", "prm_buy_qty": "48155",
             "prm_netprps_qty": "--8846", "stex_tp": "KRX"},   # 키움은 이 TR 음수를 부호 둘로 준다
            {"dt": "20261013", "cur_prc": "1"}]
    assert fh.build_program_records("005930", rows, "20261013") == [
        ("005930", "20161229", 1802000, 150329, 70453, 86484, 16031, 39309, 48155, -8846, "KRX", "kiwoom_ka90013")]


class _ShortApi:
    """ka10014 흉내 — ``days`` 중 구간 안 날짜만 준다(공매도가 0 인 날은 행이 없다)."""

    def __init__(self, days, fail_at=None):
        self.days, self.fail_at, self.windows = days, fail_at, []
        self.short_selling = self

    def short_selling_trend(self, stk_cd, tm_tp, strt_dt, end_dt):
        self.windows.append((strt_dt, end_dt))
        if len(self.windows) == self.fail_at:
            raise KiwoomAPIError(1, "일시 오류")
        return {"shrts_trnsn": [{"dt": d, "close_pric": "+100", "trde_qty": "10", "shrts_qty": "1"}
                                for d in self.days if strt_dt <= d <= end_dt]}


def _short_db(first_raw):
    """065450 꼴 — 원주가는 ``first_raw`` 부터, 공매도는 금지가 풀린 2025-04-02 부터만 있다. 옛 마커도 찍혀 있다."""
    con = connect(":memory:")
    upsert_daily_bars(con, [("065450", first_raw, 1, 1, 1, 1, 1, 1)], "daily_bars_raw")
    upsert_short_selling(con, [("065450", "20250402", 100, 10, 1, 1, 0.1, 100, 0)])
    mark_checked(con, "kiwoom_short_2016", ["065450"], "20261014")
    return con


def test_short_walk_crosses_the_ban_window_and_stops_at_first_raw_bar():
    # 2023-11-06~2025-03-30 공매도 금지는 300일 창 하나를 통째로 비운다. 거기서 멈추고 마커를 찍어 2016~2023 을 잃었다.
    con = _short_db("20180102")
    api = _ShortApi(["20180105", "20190610", "20231103"])

    stats = fh.collect(api, con, ["065450"], ["short"])

    got = {r[0] for r in con.execute("SELECT date FROM short_selling")}
    assert got == {"20180105", "20190610", "20231103", "20250402"}
    assert api.windows[0][1] == "20250401" and api.windows[-1][0] == "20180102"   # 상장 전은 부르지 않는다
    assert stats["short"] == 3 and checked_codes(con, fh.MARKERS["short"]) == {"065450"}


def test_short_marker_waits_until_the_walk_reaches_the_bound():
    con = _short_db("20180102")
    stats = fh.collect(_ShortApi(["20231103"], fail_at=3), con, ["065450"], ["short"])
    assert stats["failed"] == 1 and checked_codes(con, fh.MARKERS["short"]) == set()


def test_short_rerun_costs_no_call_when_history_already_reaches_the_bound():
    con = _short_db("20250402")
    api = _ShortApi([])
    fh.collect(api, con, ["065450"], ["short"])
    assert api.windows == [] and checked_codes(con, fh.MARKERS["short"]) == {"065450"}


def test_unreadable_number_fails_the_code_without_a_marker():
    """못 읽는 값이 0 으로 적재되고 마커까지 찍히면 그 종목은 다시 받지 않는다 — 다음 종목은 계속 돈다."""
    con = connect(":memory:")

    class _Api:
        def program_trading_by_stock_day(self, amt_qty_tp, stk_cd, date):
            qty = "?" if stk_cd == "000001" else "--5"
            return {"stk_daly_prm_trde_trnsn": [{"dt": "20160901", "cur_prc": "100", "prm_netprps_qty": qty}]}

    api = _Api()
    api.market = api
    stats = fh.collect(api, con, ["000001", "000002"], ["program"])

    assert [tuple(r) for r in con.execute("SELECT code, prm_net_qty FROM program_trading")] == [("000002", -5)]
    assert (stats["codes"], stats["failed"]) == (1, 1)
    assert checked_codes(con, fh.MARKERS["program"]) == {"000002"}


def test_main_exits_nonzero_when_every_code_failed(monkeypatch):
    class _Session:
        def close(self):
            pass

    monkeypatch.setattr(fh, "open_session", lambda args: (None, _Session()))
    monkeypatch.setattr(fh, "collect", lambda *a, **k: {"codes": 0, "failed": 2, "short": 0, "credit": 0, "program": 0})
    monkeypatch.setattr("sys.argv", ["flow_history", "--codes", "000001,000002", "--db", ":memory:"])
    with pytest.raises(SystemExit, match="0행"):
        fh.main()
