"""collectors/combined.py + daily_bars.py — 증분 경계가 실제로 걸리는가.

`daily_collection_catchup` 은 "전종목이 이미 최신이면 몇 초 안에 끝난다" 는
전제로 매일 10:05 에 돈다. 2026-08-24 실측은 정반대였다 — 2,924초, 즉 16:00
본 수집(2,918초)의 완전한 중복. 원인이 둘이고 여기서 둘 다 막는다:

1. `_market_latest_date` 가 장중 **진행 중인 오늘 캔들**을 최신 거래일로 잡아,
   전날 수집분이 전 종목에서 "낡음" 판정을 받았다(skip=0).
2. 수급(ka10059)에 증분 가드가 아예 없어, 새 데이터가 존재할 수 없는 일요일에도
   175,266행을 다시 썼다.
"""

from __future__ import annotations

import sqlite3

import pytest


# --------------------------------------------------- 진행 중 캔들을 세지 않는다


class _FakeChart:
    """ka10081 흉내 — 첫 행이 오늘(진행 중), 그 다음이 완료된 거래일."""

    def __init__(self, rows):
        self._rows = rows
        self.calls = 0

    def stock_daily_chart(self, **kwargs):
        self.calls += 1
        return {"stk_dt_pole_chart_qry": self._rows}


class _FakeApi:
    def __init__(self, chart):
        self.chart = chart


def _rows(*dates):
    return [{"dt": d, "open_pric": "1", "high_pric": "1", "low_pric": "1",
             "cur_prc": "1", "trde_qty": "1", "trde_prica": "1"} for d in dates]


def test_intraday_probe_ignores_todays_unfinished_candle(monkeypatch):
    """10:05 에 도는 catchup 이 오늘 봉을 최신 거래일로 삼으면 스킵이 안 걸린다."""
    import collectors.daily_bars as db

    monkeypatch.setattr(db.time, "strftime", lambda fmt: {
        "%Y%m%d": "20260824", "%H%M": "1005"}[fmt])
    api = _FakeApi(_FakeChart(_rows("20260824", "20260821")))

    assert db._market_latest_date(api, "20260824") == "20260821"


def test_after_the_close_todays_bar_counts(monkeypatch):
    """16:00 본 수집은 오늘 봉이 확정이므로 그대로 최신 거래일이다."""
    import collectors.daily_bars as db

    monkeypatch.setattr(db.time, "strftime", lambda fmt: {
        "%Y%m%d": "20260824", "%H%M": "1600"}[fmt])
    api = _FakeApi(_FakeChart(_rows("20260824", "20260821")))

    assert db._market_latest_date(api, "20260824") == "20260824"


class _Boom:
    def stock_daily_chart(self, **kwargs):
        raise RuntimeError("vendor down")


@pytest.mark.parametrize("chart", [_Boom(), _FakeChart([])], ids=["probe raises", "empty response"])
@pytest.mark.parametrize(("hhmm", "expected"), [("1005", "20260823"), ("1600", "20260824")])
def test_failed_probe_never_calls_todays_open_session_complete(monkeypatch, chart, hhmm, expected):
    """모르면 전부 받되, 장중엔 오늘을 완료된 날로 보지 않는다 — 가드가 열려 미완성 봉이 들어간다."""
    import collectors.daily_bars as db

    real = db.time.strftime   # datetime.strftime 도 속으로 time.strftime(fmt, tuple) 을 부른다
    monkeypatch.setattr(db.time, "strftime", lambda fmt, *a: real(fmt, *a) if a else {
        "%Y%m%d": "20260824", "%H%M": hhmm}[fmt])

    assert db._market_latest_date(_FakeApi(chart), "20260824") == expected


# ------------------------------------------------------------ 수급 증분 경계


@pytest.fixture
def con():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE daily_bars (code TEXT, date TEXT, open INT, high INT,"
              " low INT, close INT, volume INT, trade_value INT,"
              " PRIMARY KEY (code, date))")
    c.execute("CREATE TABLE supply_demand (code TEXT, date TEXT,"
              " PRIMARY KEY (code, date))")
    return c


def test_sd_latest_date_reads_the_supply_demand_table(con):
    from collectors.supply_demand import _latest_sd_date as _sd_latest_date

    con.execute("INSERT INTO supply_demand VALUES ('005930', '20260821')")

    assert _sd_latest_date(con, "005930") == "20260821"
    assert _sd_latest_date(con, "000660") is None


def test_a_stock_current_in_both_tables_costs_zero_api_calls(con, monkeypatch):
    """일요일 catchup 이 48.6분을 태우던 경로 — 이제 요청이 0이어야 한다."""
    import collectors.combined as cb

    con.execute("INSERT INTO daily_bars VALUES"
                " ('005930','20260821',1,1,1,1,1,1)")
    con.execute("INSERT INTO supply_demand VALUES ('005930','20260821')")

    chart = _FakeChart(_rows("20260821"))
    sd_calls = []

    class _StockInfo:
        def investor_institution_by_stock(self, **kwargs):
            sd_calls.append(kwargs)
            return {"stk_invsr_orgn": []}

    api = _FakeApi(chart)
    api.stock_info = _StockInfo()
    monkeypatch.setattr(cb, "_market_latest_date", lambda *a, **k: "20260821")

    stats = cb.collect(api, con, [{"code": "005930", "name": "삼성전자"}], update=True)

    assert stats["skipped"] == 1
    assert chart.calls == 0, "일봉을 다시 받았다"
    assert sd_calls == [], "수급을 다시 받았다 — 가드가 안 걸렸다"


def test_a_stock_stale_only_in_supply_demand_fetches_only_that_tr(con, monkeypatch):
    """한쪽만 낡았으면 그쪽 TR 만 부른다 — 둘을 묶으면 절반이 낭비다."""
    import collectors.combined as cb

    con.execute("INSERT INTO daily_bars VALUES"
                " ('005930','20260821',1,1,1,1,1,1)")  # 일봉은 최신, 수급은 없음

    chart = _FakeChart(_rows("20260821"))
    sd_calls = []

    class _StockInfo:
        def investor_institution_by_stock(self, **kwargs):
            sd_calls.append(kwargs)
            return {"stk_invsr_orgn": []}

    api = _FakeApi(chart)
    api.stock_info = _StockInfo()
    monkeypatch.setattr(cb, "_market_latest_date", lambda *a, **k: "20260821")

    cb.collect(api, con, [{"code": "005930", "name": "삼성전자"}], update=True)

    assert chart.calls == 0
    assert len(sd_calls) == 1


def test_an_unfinished_candle_never_reaches_daily_bars(con, monkeypatch):
    """부분 봉이 확정 일봉으로 적재되면 16:00 전까지 읽는 쪽이 그걸 믿는다."""
    import collectors.combined as cb

    chart = _FakeChart(_rows("20260824", "20260821"))  # 첫 행이 진행 중

    class _StockInfo:
        def investor_institution_by_stock(self, **kwargs):
            return {"stk_invsr_orgn": []}

    api = _FakeApi(chart)
    api.stock_info = _StockInfo()
    monkeypatch.setattr(cb, "_market_latest_date", lambda *a, **k: "20260821")

    cb.collect(api, con, [{"code": "005930", "name": "삼성전자"}], update=True)

    stored = [r[0] for r in con.execute("SELECT date FROM daily_bars").fetchall()]
    assert "20260824" not in stored, "진행 중 캔들이 적재됐다"
    assert "20260821" in stored


def test_currency_check_costs_two_queries_not_two_per_stock(con, monkeypatch):
    """종목별 MAX(date) 는 건당 845ms 다 — 청크 515개를 가로지른다.

    실측 2026-08-26 catchup: `done=0 skip=2628` 로 API 호출이 0이었는데도
    16분이 걸렸다. 그 16분이 전부 이 조회였다. 집합 두 개로 받으면 47ms 다.
    """
    import collectors.combined as cb

    stocks = [{"code": f"{i:06d}", "name": f"종목{i}"} for i in range(300)]
    for s in stocks:
        con.execute("INSERT INTO daily_bars VALUES (?,'20260821',1,1,1,1,1,1)", (s["code"],))
        con.execute("INSERT INTO supply_demand VALUES (?,'20260821')", (s["code"],))
    con.commit()

    # 프록시로 감싸면 `_is_pg` 가 sqlite 를 Postgres 로 오인한다(isinstance 판정).
    # sqlite3 의 trace 콜백으로 실제 실행된 SQL 만 센다.
    seen: list[str] = []
    con.set_trace_callback(seen.append)
    monkeypatch.setattr(cb, "_market_latest_date", lambda *a, **k: "20260821")

    class _StockInfo:
        def investor_institution_by_stock(self, **kw):
            raise AssertionError("최신인데 API 를 불렀다")

    api = _FakeApi(_FakeChart(_rows("20260821")))
    api.stock_info = _StockInfo()

    stats = cb.collect(api, con, stocks, update=True)
    con.set_trace_callback(None)

    assert stats["skipped"] == 300
    lookups = [q for q in seen if "SELECT DISTINCT code" in q]
    assert len(lookups) == 2, f"종목 수와 무관하게 2회여야 한다 (실제 {len(lookups)}회)"
    assert not [q for q in seen if "MAX(date)" in q], "종목별 MAX(date) 가 남아 있다"


def test_update_does_not_write_todays_in_progress_supply_row(tmp_path, monkeypatch):
    """10:05 catchup 이 첫 거래일 종목(359410 2026-11-02)의 진행 중인 오늘 행을 수급 0 으로 적었다.

    일봉 경로에는 ``dt <= market_latest`` 가드가 있는데 수급 경로에 없었다. 그 행 때문에 16:00 까지
    ``MAX(date)`` 가 오늘이 되어 전 종목 리포트가 표본 1개로 돌았다."""
    import datetime as dt

    import collectors.combined as cb
    from collectors.storage import connect

    con = connect(str(tmp_path / "t.db"))  # 실제 스키마 — 위 fixture 의 표는 열이 없다
    today = dt.date.today()
    done_day = (today - dt.timedelta(days=3)).strftime("%Y%m%d")  # sd_cutoff(최근 100일) 안
    live_day = today.strftime("%Y%m%d")

    class _StockInfo:
        def investor_institution_by_stock(self, **kwargs):
            return {"stk_invsr_orgn": [
                {"dt": live_day, "cur_prc": "32500", "flu_rt": "+91.18", "acc_trde_qty": "16171609",
                 "ind_invsr": "0", "frgnr_invsr": "0", "orgn": "0"},
                {"dt": done_day, "cur_prc": "17000", "flu_rt": "+1.00", "acc_trde_qty": "100",
                 "ind_invsr": "1", "frgnr_invsr": "2", "orgn": "3"},
            ]}

    api = _FakeApi(_FakeChart(_rows(done_day)))
    api.stock_info = _StockInfo()
    monkeypatch.setattr(cb, "_market_latest_date", lambda *a, **k: done_day)

    cb.collect(api, con, [{"code": "359410", "name": "영광"}], update=True)

    dates = [r[0] for r in con.execute("SELECT date FROM supply_demand WHERE code = '359410'").fetchall()]
    assert live_day not in dates, "진행 중인 오늘 행을 썼다"
    assert done_day in dates, "완료된 거래일 행까지 버렸다"


# ------------------------------------------------- 일봉·수급 날짜가 어긋나면 실패


class _PairApi:
    """종목코드 → (일봉 날짜들, 수급 날짜들) 을 주는 가짜 API."""

    def __init__(self, by_code):
        self.by_code = by_code
        self.chart = self.stock_info = self

    def stock_daily_chart(self, stk_cd, **kwargs):
        return {"stk_dt_pole_chart_qry": _rows(*self.by_code[stk_cd][0])}

    def investor_institution_by_stock(self, stk_cd, **kwargs):
        return {"stk_invsr_orgn": [{"dt": d, "cur_prc": "100", "acc_trde_qty": "1"} for d in self.by_code[stk_cd][1]]}


def _ago(n):
    import datetime as dt

    return (dt.date.today() - dt.timedelta(days=n)).strftime("%Y%m%d")


def _sweep(monkeypatch, tmp_path, by_code, **kwargs):
    """06:30 확정치 런 모양(오늘 행 버림)으로 ``collect`` 를 돌린다. ``(집계, 연결)``."""
    import collectors.combined as cb
    from collectors.storage import connect

    monkeypatch.setattr(cb, "last_complete_date", lambda: _ago(1))
    con = connect(str(tmp_path / "pair.db"))
    stocks = [{"code": c, "name": f"종목{c}"} for c in by_code]
    return cb.collect(_PairApi(by_code), con, stocks, **{"daily_days": 3, "sd_days": 3, **kwargs}), con


@pytest.mark.parametrize("supply", [[0], [1], []], ids=["오늘 행뿐", "하루뿐", "빈 응답"])
def test_short_supply_response_is_counted_and_keeps_the_bars(monkeypatch, tmp_path, supply):
    """2026-12-18 06:30: 일봉 10,549행 · 수급 2,638행(종목당 하루)인데 done=2638 로 초록이었다."""
    from collectors.kiwoom_cli import sweep_exit_code

    stats, con = _sweep(monkeypatch, tmp_path, {"005930": ([_ago(0), _ago(1), _ago(2)], [_ago(n) for n in supply])})

    assert (stats["done"], stats["failed"], stats["unpaired"], stats["empty"]) == (1, 0, 1, 0)
    assert sweep_exit_code(stats) == 1, "수급이 전 종목에서 빠졌는데 초록이다"
    assert {r[0] for r in con.execute("SELECT date FROM daily_bars")} == {_ago(1), _ago(2)}, "받은 일봉까지 버렸다"


@pytest.mark.parametrize("bars", [[0], []], ids=["오늘 행뿐", "빈 응답"])
def test_missing_bars_fail_the_stock(monkeypatch, tmp_path, bars):
    stats, _ = _sweep(monkeypatch, tmp_path, {"005930": ([_ago(n) for n in bars], [_ago(0), _ago(1)])})
    assert (stats["done"], stats["failed"], stats["unpaired"]) == (0, 1, 0)


@pytest.mark.parametrize("supply, flag, expected", [
    ([], [], 1), ([], ["--supply-gaps-ok"], 0), ([0], ["--supply-gaps-ok"], 0),
], ids=["16:00 런", "06:30 런·빈 응답", "06:30 런·오늘 행뿐"])
def test_supply_gaps_only_pass_when_the_caller_says_so(monkeypatch, tmp_path, capsys, supply, flag, expected):
    """06:30 은 수급이 빠져도 조정주가를 만들어야 한다(07:43 모의매매) — 빠진 수급은 data_checks 가 잡는다."""
    import collectors.combined as cb
    from collectors.storage import connect

    api = _PairApi({"005930": ([_ago(1), _ago(2)], [_ago(n) for n in supply])})
    api.close = lambda: None
    monkeypatch.setattr(cb, "last_complete_date", lambda: _ago(1))
    monkeypatch.setattr(cb, "open_session", lambda args: (connect(str(tmp_path / "m.db")), api))
    monkeypatch.setattr(cb, "build_universe", lambda *a: [{"code": "005930", "name": "삼성전자"}])
    monkeypatch.setattr("sys.argv", ["combined", "--daily-days", "3", "--sd-days", "3", *flag])
    assert cb.main() == expected
    assert "수급누락 1종목" in capsys.readouterr().out


def test_missing_bars_fail_even_when_supply_gaps_are_ok(monkeypatch, tmp_path):
    import collectors.combined as cb
    from collectors.storage import connect

    api = _PairApi({"005930": ([], [_ago(1)])})
    api.close = lambda: None
    monkeypatch.setattr(cb, "last_complete_date", lambda: _ago(1))
    monkeypatch.setattr(cb, "open_session", lambda args: (connect(str(tmp_path / "m.db")), api))
    monkeypatch.setattr(cb, "build_universe", lambda *a: [{"code": "005930", "name": "삼성전자"}])
    monkeypatch.setattr("sys.argv", ["combined", "--daily-days", "3", "--sd-days", "3", "--supply-gaps-ok"])
    assert cb.main() == 1


def test_normal_shapes_are_not_failures(monkeypatch, tmp_path):
    """신규 상장(양쪽에 오늘 행뿐·상장일부터), 창 밖의 오래된 일봉, 연휴로 창에 거래일이 없는 종목."""
    from collectors.kiwoom_cli import sweep_exit_code

    stats, _ = _sweep(monkeypatch, tmp_path, {
        "000010": ([_ago(0)], [_ago(0)]),                            # 오늘이 첫 거래일
        "000020": ([_ago(0), _ago(1)], [_ago(0), _ago(1)]),          # 어제가 첫 거래일
        "000030": ([_ago(1), _ago(2), _ago(300)], [_ago(1), _ago(2)]),
        "000040": ([_ago(8), _ago(9)], [_ago(8), _ago(9)]),          # 최근 3일이 전부 휴장
    })
    assert (stats["done"], stats["failed"], stats["empty"]) == (4, 0, 0) and sweep_exit_code(stats) == 0


def test_bars_older_than_one_supply_page_are_not_compared(monkeypatch, tmp_path):
    """``--daily-days 0 --sd-days 400`` — 일봉은 ~600봉, ka10059 는 100행이라 더 오래된 날은 원래 일봉에만 있다."""
    stats, _ = _sweep(monkeypatch, tmp_path, {"005930": ([_ago(1), _ago(200)], [_ago(1)])}, daily_days=0, sd_days=400)
    assert (stats["done"], stats["failed"]) == (1, 0)


def test_empty_responses_are_counted_and_fail_a_full_sweep(monkeypatch, tmp_path):
    from collectors.kiwoom_cli import sweep_exit_code

    stats, _ = _sweep(monkeypatch, tmp_path, {"000010": ([], []), "000020": ([], [])})
    assert (stats["done"], stats["empty"]) == (2, 2) and sweep_exit_code(stats) == 1


def test_mismatched_stocks_still_flush_in_chunks(monkeypatch, tmp_path):
    """전 종목이 어긋난 날 done 이 0 에 머물면 ``done % 100 == 0`` 이 늘 참이라 종목마다 커밋했다."""
    import collectors.combined as cb

    monkeypatch.setattr(cb, "_CHUNK_SIZE", 2)
    writes = []
    real = cb.upsert_daily_bars
    monkeypatch.setattr(cb, "upsert_daily_bars", lambda con, recs: writes.append(len(recs)) or real(con, recs))
    stats, _ = _sweep(monkeypatch, tmp_path, {f"0000{i}0": ([_ago(2)], [_ago(1), _ago(2)]) for i in range(1, 6)})
    assert stats["failed"] == 5 and writes == [2, 2, 1]
