"""06:30 daily_finalize must not write a row dated today.

Since the Airflow containers switched to KST (4e84632, 2026-12-07) the finalize run's base date
became today's KST date, and Kiwoom answers before the open with a bar dated today (previous
close, zero change). The non-``--update`` paths had no today guard, so ``daily_bars``,
``supply_demand`` and ``sector_index`` got a today row every Tue-Fri morning; the 07:43 swing-it
paper run read it as the latest session and stamped 2026-12-08..11 ledgers with today's date and
a 0.0 index return. These tests pin "no today row before the 15:40 close" for both collectors.
"""

from __future__ import annotations

import datetime as dt
import time

import pytest

from collectors.storage import connect

_real_strftime = time.strftime


def _clock(monkeypatch, hhmm: str) -> None:
    """Pin only the wall-clock HHMM; dates stay real so the collectors' day windows line up."""
    monkeypatch.setattr(time, "strftime", lambda fmt, *a: hhmm if fmt == "%H%M" else _real_strftime(fmt, *a))


def _ymd(days_back: int) -> str:
    return (dt.date.today() - dt.timedelta(days=days_back)).strftime("%Y%m%d")


@pytest.mark.parametrize(("hhmm", "expected"), [("0630", "20261207"), ("1539", "20261207"),
                                                 ("1540", "20261208"), ("1600", "20261208")])
def test_last_complete_date(hhmm, expected):
    from collectors.daily_bars import last_complete_date

    assert last_complete_date(today="20261208", now_hhmm=hhmm) == expected


class _Chart:
    def __init__(self, dates):
        self.dates = dates

    def stock_daily_chart(self, **kwargs):
        return {"stk_dt_pole_chart_qry": [
            {"dt": d, "open_pric": "1", "high_pric": "1", "low_pric": "1", "cur_prc": "1",
             "trde_qty": "1", "trde_prica": "1"} for d in self.dates]}

    def industry_daily_chart(self, inds_cd, base_dt):
        return {"inds_dt_pole_qry": [{"dt": d, "cur_prc": "100"} for d in self.dates]}


class _StockInfo:
    def __init__(self, dates):
        self.dates = dates

    def investor_institution_by_stock(self, **kwargs):
        return {"stk_invsr_orgn": [
            {"dt": d, "cur_prc": "100", "flu_rt": "+0.00", "acc_trde_qty": "1",
             "ind_invsr": "1", "frgnr_invsr": "1", "orgn": "1"} for d in self.dates]}


class _Api:
    def __init__(self, dates):
        self.chart = _Chart(dates)
        self.stock_info = _StockInfo(dates)


def _run_combined(tmp_path, monkeypatch, hhmm):
    import collectors.combined as cb

    _clock(monkeypatch, hhmm)
    con = connect(str(tmp_path / "t.db"))
    dates = [_ymd(0), _ymd(1), _ymd(2)]  # today first, like Kiwoom
    cb.collect(_Api(dates), con, [{"code": "005930", "name": "x"}], daily_days=3, sd_days=3)
    bars = {r[0] for r in con.execute("SELECT date FROM daily_bars")}
    sd = {r[0] for r in con.execute("SELECT date FROM supply_demand")}
    return bars, sd


def test_finalize_0630_writes_no_today_row(tmp_path, monkeypatch):
    bars, sd = _run_combined(tmp_path, monkeypatch, "0630")
    assert _ymd(0) not in bars, "06:30 finalize wrote today's pre-open daily bar"
    assert _ymd(0) not in sd, "06:30 finalize wrote today's pre-open supply row"
    assert _ymd(1) in bars and _ymd(1) in sd, "previous day must still be finalized"


def test_after_close_collection_keeps_today(tmp_path, monkeypatch):
    bars, sd = _run_combined(tmp_path, monkeypatch, "1600")
    assert _ymd(0) in bars and _ymd(0) in sd


@pytest.mark.parametrize(("hhmm", "today_kept"), [("0630", False), ("1600", True)])
def test_sector_index_today_row(monkeypatch, hhmm, today_kept):
    from collectors.sector_index import collect

    _clock(monkeypatch, hhmm)
    con = connect(":memory:")
    collect(_Api([_ymd(0), _ymd(1), _ymd(2)]), con, [{"code": "001", "name": "KOSPI"}], days=3)
    dates = {r[0] for r in con.execute("SELECT date FROM sector_index")}
    assert (_ymd(0) in dates) is today_kept
    assert _ymd(1) in dates


@pytest.mark.parametrize(("hhmm", "today_kept"), [("0830", False), ("1600", True)])
@pytest.mark.parametrize("raw", [True, False])
def test_standalone_daily_bars_today_row(tmp_path, monkeypatch, hhmm, today_kept, raw):
    """A failed 16:xx ``--raw --days 5`` run cleared the next morning must not store the pre-open bar."""
    from collectors.daily_bars import collect

    _clock(monkeypatch, hhmm)
    con = connect(str(tmp_path / "t.db"))
    collect(_Api([_ymd(0), _ymd(1), _ymd(2)]), con, [{"code": "005930", "name": "x"}], days=5, raw=raw)
    table = "daily_bars_raw" if raw else "daily_bars"
    dates = {r[0] for r in con.execute(f"SELECT date FROM {table}")}  # noqa: S608
    assert (_ymd(0) in dates) is today_kept
    assert {_ymd(1), _ymd(2)} <= dates


@pytest.mark.parametrize(("hhmm", "today_kept"), [("0830", False), ("1600", True)])
def test_standalone_supply_demand_today_row(tmp_path, monkeypatch, hhmm, today_kept):
    import collectors.supply_demand as sd

    _clock(monkeypatch, hhmm)
    rows = _StockInfo([_ymd(0), _ymd(1)]).investor_institution_by_stock()["stk_invsr_orgn"]
    monkeypatch.setattr(sd, "_fetch_investor_flow_pages", lambda *a, **k: rows)
    con = connect(str(tmp_path / "t.db"))
    sd.collect(None, con, [{"code": "005930", "name": "x"}], days=5)
    dates = {r[0] for r in con.execute("SELECT date FROM supply_demand")}
    assert (_ymd(0) in dates) is today_kept
    assert _ymd(1) in dates
