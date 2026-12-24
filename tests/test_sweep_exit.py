"""키움 전종목 스윕의 종료코드와 빈 유니버스 — 감사 H-01·H-02 (CLAUDE.md §5).

종목별 예외를 ``stats["failed"]`` 로 격리하는 스윕 다섯 개(``short_credit``·``sector_index``·
``daily_bars``·``listed_shares``·``supply_demand``)가 끝에서 무조건 ``return 0`` 이었다 —
로그인은 됐는데 요청마다 ``8005`` 면 ``done=0 fail=2638`` 이 초록불이었다. 실패율 가드는
``combined`` 에만 있었다. 이제 전부 ``kiwoom_cli.sweep_exit_code`` 를 거친다.
"""

from __future__ import annotations

import argparse

import pytest
from kiwoom_client.base import KiwoomAPIError

from collectors import (
    combined,
    daily_bars,
    kiwoom_cli,
    listed_shares,
    sector_index,
    short_credit,
    supply_demand,
)
from collectors.kiwoom_cli import sweep_exit_code
from collectors.storage import connect

_STOCKS = [{"code": f"00{i:03d}0", "name": f"종목{i}", "market": "거래소"} for i in range(10)]
_SECTORS = [{"code": "001", "name": "종합(KOSPI)"}, {"code": "101", "name": "종합(KOSDAQ)"}]


# ------------------------------------------------------------- sweep_exit_code


@pytest.mark.parametrize("stats, expected", [
    ({"done": 2638, "skipped": 0, "failed": 0}, 0),
    ({"done": 2633, "skipped": 0, "failed": 6}, 0),      # 실측 최대(11-28 공매도·신용)
    ({"done": 0, "skipped": 0, "failed": 2638}, 1),      # 전 종목 8005
    ({"done": 79, "skipped": 0, "failed": 21}, 1),       # 21% > 20%
    ({"done": 80, "skipped": 0, "failed": 20}, 0),       # 정확히 20% 는 통과(combined 원래 규칙)
    ({"done": 0, "skipped": 2638, "failed": 0}, 0),      # catchup: 전부 이미 최신
    ({"done": 153, "skipped": 2485, "failed": 0}, 0),    # 주간 깊이 백필
    ({"done": 0, "skipped": 0, "failed": 0}, 1),         # 아무것도 안 했다
    ({"done": 0, "failed": 0, "rows": 0}, 1),            # skipped 키가 없는 수집기(sector_index·listed_shares)
    ({"done": 65, "failed": 0, "rows": 455}, 0),
    ({"done": 2638, "skipped": 0, "failed": 1, "empty": 2638}, 1),   # 응답이 전부 비었다(원천 장애·키 변경)
    ({"done": 2, "skipped": 2636, "failed": 0, "empty": 2}, 0),      # catchup: 상장 직후 2종목만 불렀다
    ({"done": 2638, "skipped": 0, "failed": 0, "unpaired": 2638}, 1),  # 일봉만 오고 수급이 전부 빠졌다
    ({"done": 2638, "skipped": 0, "failed": 1, "unpaired": 3}, 0),
    ({"done": 2, "skipped": 0, "failed": 1}, 1),         # ETF 3종목 중 하나가 빠짐 — 의도한 빨강
])
def test_sweep_exit_code(stats, expected):
    assert sweep_exit_code(stats) == expected


# ------------------------------------------------------- main() 이 1 을 돌려준다


def _raising_api(make_exc):
    """어떤 TR 을 불러도 ``make_exc()`` 를 던지는 가짜 API."""

    class _TR:
        def __getattr__(self, name):
            def _raise(**kwargs):
                raise make_exc()
            return _raise

    class _Api:
        def __getattr__(self, name):
            return _TR()

        def close(self):
            pass

    return _Api()


def _dead_api():
    """어떤 TR 을 불러도 8005(토큰 무효) — 로그인은 됐는데 요청마다 거절되는 상황."""
    return _raising_api(lambda: KiwoomAPIError(3, "[8005:Token이 유효하지 않습니다]"))


def _patch_sweep(monkeypatch, module, api, argv, con=None):
    con = con or connect(":memory:")
    monkeypatch.setattr(module, "open_session", lambda args: (con, api))
    monkeypatch.setattr(module, "build_universe", lambda api, con, args: list(_STOCKS))
    monkeypatch.setattr("sys.argv", [module.__name__, *argv])


def _patch_sector_sweep(monkeypatch, api, con=None):
    con = con or connect(":memory:")
    monkeypatch.setattr(sector_index, "open_session", lambda args: (con, api))
    monkeypatch.setattr(sector_index, "fetch_sector_list", lambda api: list(_SECTORS))
    monkeypatch.setattr("sys.argv", ["sector_index", "--db", ":memory:"])


@pytest.mark.parametrize("module", [short_credit, daily_bars, listed_shares, supply_demand, combined])
def test_stock_sweep_main_returns_1_when_every_request_fails(monkeypatch, module):
    _patch_sweep(monkeypatch, module, _dead_api(), ["--db", ":memory:"])
    assert module.main() == 1


def test_sector_index_main_returns_1_when_every_request_fails(monkeypatch):
    _patch_sector_sweep(monkeypatch, _dead_api())
    assert sector_index.main() == 1


class _OneBadChart:
    """한 종목만 실패 — 10% 라 정상 런으로 남아야 한다."""

    def stock_daily_chart(self, **kwargs):
        if kwargs["stk_cd"] == _STOCKS[0]["code"]:
            raise KiwoomAPIError(1, "일시 오류")
        return {"stk_dt_pole_chart_qry": [{"dt": "20261204", "cur_prc": "100"}]}


class _OneBadApi:
    chart = _OneBadChart()

    def close(self):
        pass


def test_daily_bars_main_stays_0_on_isolated_failure(monkeypatch):
    _patch_sweep(monkeypatch, daily_bars, _OneBadApi(), ["--db", ":memory:"])
    assert daily_bars.main() == 0


# ------------------------------------------- 요약 줄 형식 (스윕 여섯 개의 마지막 줄)


class _Closable:
    """``close()`` 횟수만 세는 가짜 api·con."""

    def __init__(self):
        self.closed = 0

    def close(self):
        self.closed += 1


_SUMMARIES = [
    pytest.param(combined, {"done": 2630, "skipped": 5, "failed": 3, "daily_rows": 39450, "sd_rows": 39411},
                 "✅ 완료: done=2630 skip=5 fail=3 | 일봉 39,450행 수급 39,411행", id="combined"),
    pytest.param(daily_bars, {"done": 2630, "skipped": 5, "failed": 3, "rows": 13190, "events": 1204},
                 "✅ 완료: done=2630 skip=5 fail=3 rows=13,190 events=1,204", id="daily_bars"),
    pytest.param(supply_demand, {"done": 2630, "skipped": 5, "failed": 3, "rows": 13190},
                 "✅ 완료: done=2630 skip=5 fail=3 rows=13,190", id="supply_demand"),
    pytest.param(short_credit, {"done": 2630, "skipped": 5, "failed": 3, "ss_rows": 26300, "cb_rows": 26301},
                 "✅ 완료: done=2630 skip=5 fail=3 | 공매도 26,300행 신용 26,301행", id="short_credit"),
    pytest.param(sector_index, {"done": 60, "skipped": 5, "failed": 0, "rows": 1455},
                 "✅ 완료: done=60 skip=5 fail=0 rows=1,455", id="sector_index"),
    # listed_shares 는 건너뛰기가 없어 ``skip=`` 을 찍지 않는다
    pytest.param(listed_shares, {"done": 2630, "failed": 3, "rows": 2630},
                 "✅ 완료: done=2630 fail=3 rows=2,630", id="listed_shares"),
]


@pytest.mark.parametrize("module, stats, line", _SUMMARIES)
def test_sweep_main_closes_session_and_prints_summary_line(monkeypatch, capsys, module, stats, line):
    """``main()`` 의 끝: api·con 을 한 번씩 닫고, 빈 줄 뒤 요약 한 줄을 찍고, 종료코드를 돌려준다."""
    api, con = _Closable(), _Closable()
    if module is sector_index:
        _patch_sector_sweep(monkeypatch, api, con)
    else:
        _patch_sweep(monkeypatch, module, api, ["--db", ":memory:"], con)
    monkeypatch.setattr(module, "collect", lambda *args, **kwargs: dict(stats))

    assert module.main() == 0
    assert (api.closed, con.closed) == (1, 1)
    assert capsys.readouterr().out.endswith(f"\n\n{line}\n")   # 요약 앞에 빈 줄 하나


def test_sweep_main_summary_line_precedes_failure_verdict(monkeypatch, capsys):
    """실패율이 넘친 런: 요약 줄 다음에 ``❌`` 판정 줄이 오고 1 로 끝난다."""
    _patch_sweep(monkeypatch, supply_demand, _Closable(), ["--db", ":memory:"], _Closable())
    monkeypatch.setattr(supply_demand, "collect",
                        lambda *args, **kwargs: {"done": 0, "skipped": 0, "failed": 10, "rows": 0})

    assert supply_demand.main() == 1
    assert capsys.readouterr().out.endswith(
        "\n✅ 완료: done=0 skip=0 fail=10 rows=0\n❌ 실패율 10/10 > 20% — 비정상 종료\n")


# ------------------------------------------- 실패 줄 형식 (운영 로그에서 grep 하는 줄)


_LONG_MSG = "[8005:Token이 유효하지 않습니다] " + "x" * 60   # 50자에서 잘리는지 본다

_FAILURES = [
    pytest.param(lambda: KiwoomAPIError(3, _LONG_MSG), "  ⚠️ {label}: rc=3 " + _LONG_MSG[:50], id="kiwoom"),
    pytest.param(lambda: ValueError("boom"), "  💥 {label}: ValueError: boom", id="other"),
]

def _failure_lines(out):
    return [line for line in out.splitlines() if line.startswith(("  ⚠️", "  💥"))]


@pytest.mark.parametrize("module", [short_credit, daily_bars, listed_shares, supply_demand, combined])
@pytest.mark.parametrize("make_exc, line", _FAILURES)
def test_stock_sweep_logs_one_line_per_failed_stock(monkeypatch, capsys, module, make_exc, line):
    _patch_sweep(monkeypatch, module, _raising_api(make_exc), ["--db", ":memory:"])
    if module is supply_demand:
        # ka10059 는 TR 메서드가 아니라 api 의 저수준 요청 경로로 페이지를 넘긴다 — 그 자리에서 던진다
        def _raise(*args, **kwargs):
            raise make_exc()
        monkeypatch.setattr(supply_demand, "_fetch_investor_flow_pages", _raise)
    assert module.main() == 1
    out = capsys.readouterr().out
    assert _failure_lines(out) == [line.format(label=f"{s['code']} {s['name']}") for s in _STOCKS]
    assert f"fail={len(_STOCKS)}" in out


@pytest.mark.parametrize("make_exc, line", _FAILURES)
def test_sector_sweep_logs_one_line_per_failed_sector(monkeypatch, capsys, make_exc, line):
    _patch_sector_sweep(monkeypatch, _raising_api(make_exc))
    assert sector_index.main() == 1
    out = capsys.readouterr().out
    assert _failure_lines(out) == [line.format(label=f"{s['code']} {s['name']}") for s in _SECTORS]
    assert f"fail={len(_SECTORS)}" in out


# ------------------------------------------------------------- 빈 유니버스 (H-02)


class _ListInfo:
    def __init__(self, by_market):
        self.by_market = by_market

    def stock_info_list(self, mrkt_tp):
        return {"return_code": 0, "list": self.by_market.get(mrkt_tp, [])}


class _ListApi:
    def __init__(self, by_market):
        self.stock_info = _ListInfo(by_market)


def _row(code, market="거래소"):
    return {"code": code, "name": "x", "marketName": market, "upName": "", "kind": ""}


def test_fetch_stock_list_raises_on_empty_market():
    api = _ListApi({"0": [_row("005930")], "10": []})   # 코스닥만 빈 응답
    with pytest.raises(RuntimeError, match="kosdaq"):
        supply_demand.fetch_stock_list(api, ["kospi", "kosdaq"])


def test_fetch_stock_list_returns_rows_when_present():
    api = _ListApi({"0": [_row("005930")]})
    assert [s["code"] for s in supply_demand.fetch_stock_list(api, ["kospi"])] == ["005930"]


def test_build_universe_raises_when_no_common_stock_survives():
    # 응답은 왔는데 marketName 이 바뀌어 보통주 필터가 전부 걸러낸다 — 레이아웃 변경
    api = _ListApi({"0": [_row("005930", market="KOSPI")]})
    args = argparse.Namespace(market="kospi", limit=0, all_kinds=False)
    with pytest.raises(RuntimeError, match="0건"):
        kiwoom_cli.build_universe(api, connect(":memory:"), args)


class _SectorApi:
    def __init__(self, by_scope):
        self.by_scope = by_scope
        self.sector = self

    def all_industry_index(self, inds_cd):
        return {"all_inds_idex": self.by_scope.get(inds_cd, [])}


def test_fetch_sector_list_raises_on_empty_scope():
    api = _SectorApi({"001": [{"stk_cd": "001", "stk_nm": "종합(KOSPI)"}], "101": []})
    with pytest.raises(RuntimeError, match="101"):
        sector_index.fetch_sector_list(api)


def test_fetch_sector_list_merges_scopes():
    api = _SectorApi({"001": [{"stk_cd": "001", "stk_nm": "종합(KOSPI)"}],
                      "101": [{"stk_cd": "101", "stk_nm": "종합(KOSDAQ)"}]})
    assert [s["code"] for s in sector_index.fetch_sector_list(api)] == ["001", "101"]
