"""ka20006 은 한 페이지만 준다 — ``until`` 이면 가장 오래된 날 전날을 다음 기준일로 거슬러 간다."""

from __future__ import annotations

import datetime as dt

from collectors.sector_index import collect
from collectors.storage import connect


class _Chart:
    def __init__(self):
        self.anchors = []

    def industry_daily_chart(self, inds_cd, base_dt):
        self.anchors.append(base_dt)
        end = dt.datetime.strptime(base_dt, "%Y%m%d")
        rows = [{"dt": (end - dt.timedelta(days=i)).strftime("%Y%m%d"), "cur_prc": "100"} for i in range(3)]
        return {"inds_dt_pole_qry": rows}


class _Api:
    def __init__(self):
        self.chart = _Chart()


def test_walks_back_until_the_until_date():
    api, con = _Api(), connect(":memory:")
    stats = collect(api, con, [{"code": "001", "name": "종합(KOSPI)"}], base_dt="20240110", until="20240103")
    assert api.chart.anchors == ["20240110", "20240107", "20240104"]
    dates = [r[0] for r in con.execute("SELECT date FROM sector_index ORDER BY date")]
    assert dates[0] == "20240103" and dates[-1] == "20240110" and stats["rows"] == 8


def test_default_is_one_page_from_today():
    api, con = _Api(), connect(":memory:")
    collect(api, con, [{"code": "001", "name": "종합(KOSPI)"}])
    assert len(api.chart.anchors) == 1


# --- --resume-depth: 주간 깊이 백필은 이미 깊은 업종을 건너뛴다(AUDIT M-06) ---------

def _seed(con, code, date):
    con.execute(
        "INSERT INTO sector_index (code, name, date, open, high, low, close, volume, trade_value)"
        " VALUES (?, 'x', ?, 1, 1, 1, 1, 0, 0)", (code, date))


def test_deep_sector_is_skipped_and_shallow_one_is_fetched():
    """매주 65업종 × ~600행을 다시 써 압축 청크를 풀던 경로 — 깊은 업종은 요청도 안 보낸다."""
    from collectors.sector_index import SECTOR_RESUME_DEPTH_DAYS

    api, con = _Api(), connect(":memory:")
    _seed(con, "001", "20060102")                                  # 깊다 → 건너뜀
    recent = (dt.date.today() - dt.timedelta(days=30)).strftime("%Y%m%d")
    _seed(con, "999", recent)                                      # 얕다(신규 업종) → 받는다

    calls = []
    api.chart.industry_daily_chart = lambda inds_cd, base_dt: calls.append(inds_cd) or {"inds_dt_pole_qry": []}
    stats = collect(
        api, con, [{"code": "001", "name": "깊음"}, {"code": "999", "name": "얕음"}],
        resume_depth=SECTOR_RESUME_DEPTH_DAYS,
    )

    assert calls == ["999"]
    assert stats["skipped"] == 1 and stats["done"] == 1


def test_all_deep_run_is_not_an_empty_sweep():
    """전부 건너뛴 주간 런은 정상(exit 0) — '시도 0건' 실패로 잡히면 안 된다."""
    from collectors.kiwoom_cli import sweep_exit_code

    api, con = _Api(), connect(":memory:")
    _seed(con, "001", "20060102")
    stats = collect(api, con, [{"code": "001", "name": "깊음"}], resume_depth=540)

    assert api.chart.anchors == []
    assert stats["skipped"] == 1 and sweep_exit_code(stats) == 0


def test_depth_skip_is_off_by_default():
    """일일 수집(--days 10)은 깊이를 안 본다 — 기본값이 켜지면 조용히 수집이 준다."""
    api, con = _Api(), connect(":memory:")
    _seed(con, "001", "20060102")
    stats = collect(api, con, [{"code": "001", "name": "깊음"}], days=10)

    assert len(api.chart.anchors) == 1
    assert stats["skipped"] == 0 and stats["done"] == 1
