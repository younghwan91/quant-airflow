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
    ({"done": 2, "skipped": 0, "failed": 1}, 1),         # ETF 3종목 중 하나가 빠짐 — 의도한 빨강
])
def test_sweep_exit_code(stats, expected):
    assert sweep_exit_code(stats) == expected


# ------------------------------------------------------- main() 이 1 을 돌려준다


class _DeadTR:
    """어떤 TR 을 불러도 8005(토큰 무효) — 로그인은 됐는데 요청마다 거절되는 상황."""

    def __getattr__(self, name):
        def _raise(**kwargs):
            raise KiwoomAPIError(3, "[8005:Token이 유효하지 않습니다]")
        return _raise


class _DeadApi:
    def __getattr__(self, name):
        return _DeadTR()

    def close(self):
        pass


def _patch_sweep(monkeypatch, module, api, argv):
    con = connect(":memory:")
    monkeypatch.setattr(module, "open_session", lambda args: (con, api))
    monkeypatch.setattr(module, "build_universe", lambda api, con, args: list(_STOCKS))
    monkeypatch.setattr("sys.argv", [module.__name__, *argv])


@pytest.mark.parametrize("module", [short_credit, daily_bars, listed_shares, supply_demand, combined])
def test_stock_sweep_main_returns_1_when_every_request_fails(monkeypatch, module):
    _patch_sweep(monkeypatch, module, _DeadApi(), ["--db", ":memory:"])
    assert module.main() == 1


def test_sector_index_main_returns_1_when_every_request_fails(monkeypatch):
    monkeypatch.setattr(sector_index, "connect", lambda db: connect(":memory:"))
    monkeypatch.setattr(sector_index, "make_api", lambda **kw: _DeadApi())
    monkeypatch.setattr(sector_index, "fetch_sector_list",
                        lambda api: [{"code": "001", "name": "종합(KOSPI)"}, {"code": "101", "name": "종합(KOSDAQ)"}])
    monkeypatch.setattr("sys.argv", ["sector_index", "--db", ":memory:"])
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
