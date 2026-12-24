"""Collect daily bars **and** investor supply/demand in a single sweep.

Per stock this issues two requests: ``ka10081`` (주식일봉차트, ~600 bars) and
``ka10059`` (투자자기관별종목별, ~100 recent days). Because Kiwoom rate-limits
**per TR (api_id)** and these are different TRs with independent buckets, the
two calls do not throttle each other — interleaving them in one loop collects
both datasets in roughly the time of one (~45 min for ~2,600 stocks), not the
~90 min you'd get running the two collectors back to back.

CLI:
    kq-collect-both --market all                  # mock, both datasets
    kq-collect-both --market all --prod           # real-server keys
    kq-collect-both --resume                       # skip stocks already done
    kq-collect-both --update                       # skip daily-bar call if already current
    kq-collect-both --sd-days 60 --daily-days 0    # SD last 60d, daily full
"""

from __future__ import annotations

import argparse
import sqlite3
import time

from kiwoom_client import KiwoomAPI

from .kiwoom_cli import add_common_args, build_universe, finish_sweep, isolate_failure, open_session, print_banner
from .storage import (
    date_days_ago,
    days_ago,
    progress_line,
    upsert_daily_bars,
    upsert_supply_demand,
)
from .daily_bars import (
    _CHART_KEY,
    _has_any_rows,
    _market_latest_date,
    _row_to_record,
    codes_current_as_of,
    last_complete_date,
)
from .supply_demand import (
    _has_recent_rows,
    build_sd_records,
)


# 종목별 즉시 upsert(~2,600회×2 라운드트립) 대신 CHUNK_SIZE개 종목마다 배치 upsert.
# `_upsert` 는 문장마다 `con.commit()` 하므로 종목별 호출은 Postgres fsync 를
# 실행당 ~5,250번 부른다 — short_credit·listed_shares 는 이미 이 청크 패턴을 쓰고
# 있었고, 종목 루프를 도는 콜렉터 중 여기만 남아 있었다. 루프 종료 후 1회
# (메가배치)로 미루지 않는 이유도 그 둘과 같다: 크래시 손실을 최대 1청크로 제한한다.
_CHUNK_SIZE = 100

#: 일봉·수급 날짜를 맞대 보는 최대 창(달력일). ka10059 한 페이지가 100거래일이라 그 안에 넉넉히 든다 —
#: 일봉(~600봉)에만 있는 더 오래된 날은 수급이 짧은 게 아니라 페이지 밖이다.
_PAIR_WINDOW_DAYS = 100


def unpaired_dates(bars: list[tuple], supply: list[tuple], since: str) -> tuple[list[str], list[str]]:
    """한 종목의 일봉·수급 중 한쪽에만 있는 완료일(``since`` 이후).

    두 TR 은 같은 거래일을 준다 — 거래정지(거래량 0 행이 양쪽에 온다)·신규 상장 첫날도 그렇다. 2026-11-24~12-24 정규
    런 45회 중 총 행 수가 어긋난 건 수급 요청이 실패한 종목 하나와 12-18 06:30 확정치 런(일봉 10,549 · 수급 2,638)뿐이다.
    그 런은 수급이 종목당 하루뿐인데 초록으로 끝났다 — 어느 날 행인지 로그에 없어 12-17 이 확정됐는지 알 수 없다.

    Args:
        bars: ``daily_bars`` 레코드(``[1]`` = 날짜) — 진행 중인 오늘 행은 호출부가 이미 뺐다.
        supply: ``supply_demand`` 레코드(``[1]`` = 날짜), 같은 조건.
        since: 비교를 시작할 ``YYYYMMDD``(포함).

    Returns:
        ``(일봉이 없는 날, 수급이 없는 날)`` — 각각 오름차순, 같으면 둘 다 빈 리스트.
    """
    bar_days = {r[1] for r in bars if r[1] >= since}
    supply_days = {r[1] for r in supply if r[1] >= since}
    return sorted(supply_days - bar_days), sorted(bar_days - supply_days)


def collect(
    api: KiwoomAPI,
    con: sqlite3.Connection,
    stocks: list[dict],
    *,
    sd_days: int = 100,
    daily_days: int = 0,
    resume: bool = False,
    update: bool = False,
    progress_every: int = 50,
) -> dict[str, int]:
    """Collect daily bars + supply/demand for ``stocks``. Returns a summary dict.

    Args:
        sd_days: Supply/demand window in days (ka10059 returns ~100 max).
        daily_days: Daily-bar window in days. 0 = everything the call returns.
        resume: Skip stocks that already have both a daily bar and recent SD.
        update: Skip the per-stock calls for stocks already at the market's
            latest **completed** trading day (self-heals prior-day gaps cheaply
            — a stock still missing yesterday's bar looks not-current and gets
            a full re-fetch, one already caught up costs zero API calls).
            일봉과 수급을 **따로** 판정한다: 한쪽만 낡았으면 그쪽 TR 만 부른다.

            수급 가드가 없던 시절엔 ka10059 가 "롤링 100일 창만 주고 단일일을
            안 준다"는 이유로 항상 재수집됐다. 그 논리가 틀렸다 — 필요한 건
            단일일 조회 API 가 아니라 "이 종목의 최신 거래일 행이 DB 에 이미
            있나" 한 줄이고, 그게 `codes_current_as_of` 다. 그 전까지는 새 데이터가
            존재할 수 없는 일요일에도 175,266행을 다시 쓰며 48.6분을 태웠다.
        api: 키움 API 클라이언트.
        con: sqlite3 또는 psycopg2 연결.
        stocks: 수집 대상 종목 dict 목록(``code``·``name``).
        progress_every: 진행 줄을 찍을 종목 간격.

    Returns:
        ``done``·``skipped``·``failed``·``unpaired``·``empty``·``daily_rows``·``sd_rows`` 카운터. 종목별 예외
        (``KiwoomAPIError`` 포함 모든 ``Exception``)는 삼키고 ``failed`` 로 센다. 수급에 있는 완료일이 일봉에 없는
        종목(:func:`unpaired_dates`)도 ``failed`` 다. 거꾸로 일봉은 다 왔는데 수급이 빠진 종목은 ``done`` 이면서
        ``unpaired`` 다 — 일봉만 쓰는 조정주가를 막을지는 호출부가 정한다(``--supply-gaps-ok``). 어느 쪽이든 받은 행은
        맞는 값이라 그대로 적재한다. ``empty`` 는 ``unpaired`` 가 아닌 ``done`` 중 날짜 있는 행이 하나도 없는 응답을
        받은 종목 수다.
    """
    base_dt = time.strftime("%Y%m%d")
    # date_days_ago(=항상 날짜): 여기도 원래 days>0 가드가 없었다. daily_cutoff 와
    # 달리 sd_days=0 은 "창 없음"이 아니라 "오늘"이다.
    sd_cutoff = date_days_ago(sd_days)
    daily_cutoff = days_ago(daily_days)
    pair_since = max(sd_cutoff, daily_cutoff, date_days_ago(_PAIR_WINDOW_DAYS))
    # --update 가 아니어도 미완성 봉(장 전·장중 오늘 날짜 행)은 쓰지 않는다 — 06:30 daily_finalize 가
    # 오늘 날짜 행을 써서 07:43 모의매매가 날짜를 하루 밀어 읽었다(last_complete_date docstring).
    market_latest = _market_latest_date(api, base_dt) if update else min(base_dt, last_complete_date())
    # 최신 여부를 **한 번에** 받아둔다 — 종목별 MAX(date) 는 건당 845ms 라
    # (515개 청크를 가로지른다) 5,256번이면 API 를 안 불러도 16분이다.
    daily_current_codes = codes_current_as_of(con, "daily_bars", market_latest) if update else set()
    sd_current_codes = codes_current_as_of(con, "supply_demand", market_latest) if update else set()
    if update:
        print(
            f"📅 시장 최신 거래일: {market_latest} "
            f"(이미 최신: 일봉 {len(daily_current_codes):,} · 수급 {len(sd_current_codes):,})"
        )
    stats = {"done": 0, "skipped": 0, "failed": 0, "unpaired": 0, "empty": 0, "daily_rows": 0, "sd_rows": 0}
    started = time.monotonic()
    daily_buffer: list[tuple] = []
    sd_buffer: list[tuple] = []

    def flush() -> None:
        """쌓인 일봉·수급 버퍼를 upsert 하고 비운다(행 수는 ``stats`` 에 누적)."""
        if daily_buffer:
            stats["daily_rows"] += upsert_daily_bars(con, daily_buffer)
            daily_buffer.clear()
        if sd_buffer:
            stats["sd_rows"] += upsert_supply_demand(con, sd_buffer)
            sd_buffer.clear()

    for i, stock in enumerate(stocks, 1):
        code = stock["code"]
        if resume and _has_any_rows(con, code) and _has_recent_rows(con, code, sd_cutoff):
            stats["skipped"] += 1
            continue
        daily_current = code in daily_current_codes
        sd_current = code in sd_current_codes
        if daily_current and sd_current:
            stats["skipped"] += 1
            continue
        with isolate_failure(stats, stock):
            bars: list[tuple] | None = None    # None = 이미 최신이라 안 불렀다
            supply: list[tuple] | None = None
            empty = False
            if not daily_current:
                # 일봉 (ka10081) — own rate-limit bucket.
                d_resp = api.chart.stock_daily_chart(
                    stk_cd=code, base_dt=base_dt, upd_stkpc_tp="1"
                )
                bars = [
                    _row_to_record(code, r)
                    for r in d_resp.get(_CHART_KEY, []) or []
                    if r.get("dt")
                    and (not daily_cutoff or r["dt"] >= daily_cutoff)
                    # 진행 중인 오늘 캔들을 확정 일봉으로 쓰지 않는다 —
                    # market_latest 는 완료된 최신 거래일이다.
                    and r["dt"] <= market_latest
                ]
                daily_buffer.extend(bars)
                empty = not any(r.get("dt") for r in d_resp.get(_CHART_KEY) or [])

            if not sd_current:
                # 수급 (ka10059) — separate TR, separate bucket (no extra throttle).
                s_resp = api.stock_info.investor_institution_by_stock(
                    dt=base_dt, stk_cd=code, amt_qty_tp="2", trde_tp="0", unit_tp="1"
                )
                # 일봉과 같은 가드 — 장중 catchup 이 진행 중인 오늘 행(수급 0)을 쓰면 16:00 까지
                # MAX(date) 가 오늘이 된다(359410 첫 거래일 2026-11-02). 레코드[1] = date.
                supply = [rec for rec in build_sd_records(code, s_resp, sd_cutoff) if rec[1] <= market_latest]
                sd_buffer.extend(supply)
                empty = empty or not any(r.get("dt") for r in s_resp.get("stk_invsr_orgn") or [])
            if bars is not None and supply is not None:
                no_bars, no_supply = unpaired_dates(bars, supply, pair_since)
                rows = f"일봉 {len(bars)}행 수급 {len(supply)}행"
                if no_bars:
                    raise RuntimeError(f"수급에 있는 완료일 {len(no_bars)}일이 일봉에 없다({no_bars[0]}~{no_bars[-1]}) — {rows}")
                if no_supply:
                    stats["unpaired"] += 1
                    empty = False
                    print(f"  ⚠️ {code} {stock['name']}: 수급이 {len(no_supply)}일 빠졌다({no_supply[0]}~{no_supply[-1]}) — {rows}")
            stats["done"] += 1
            stats["empty"] += empty

        # done 만 세면 일봉이 빠진 종목(받은 행은 버퍼에 있다)이 이어질 때 종목마다 flush 한다
        if (stats["done"] + stats["failed"]) % _CHUNK_SIZE == 0:
            flush()

        if i % progress_every == 0 or i == len(stocks):
            print(progress_line(
                i, len(stocks), started, stats,
                f"일봉 {stats['daily_rows']:,} / 수급 {stats['sd_rows']:,}"))
    flush()
    return stats


def main() -> int:
    """``kq-collect-both`` CLI 진입점 — 일봉+수급 통합 전종목 스윕.

    Returns:
        :func:`.kiwoom_cli.sweep_exit_code` 의 종료코드(0 정상, 1 비정상).

    Raises:
        RuntimeError: 대상 종목이 0건일 때(:func:`.kiwoom_cli.build_universe`).
    """
    parser = add_common_args(
        argparse.ArgumentParser(description="키움 일봉+수급 통합 SQLite 수집기"))
    parser.add_argument(
        "--sd-days", type=int, default=100, help="수급 최근 N일 (ka10059 최대 ~100)"
    )
    parser.add_argument(
        "--daily-days", type=int, default=0,
        help="일봉 최근 N일만 저장 (0=콜이 주는 전체 ~2.5년, 기본 0)",
    )
    parser.add_argument(
        "--resume", action="store_true", help="일봉+최근수급 둘 다 있는 종목 건너뜀"
    )
    parser.add_argument(
        "--update", action="store_true",
        help="일봉: 이미 시장 최신 거래일이면 API 호출 스킵 (수급은 매번 재수집)",
    )
    parser.add_argument(
        "--supply-gaps-ok", action="store_true",
        help="일봉은 다 왔고 수급만 빠진 종목은 종료코드에 넣지 않는다(뒤에서 따로 검사하는 daily_finalize 용)",
    )
    args = parser.parse_args()

    con, api = open_session(args)
    stocks = build_universe(api, con, args)
    daily_win = "전체(~2.5년)" if args.daily_days == 0 else f"최근 {args.daily_days}일"
    print_banner(args, stocks, f"일봉 {daily_win} + 수급 최근 {args.sd_days}일")

    stats = collect(
        api, con, stocks,
        sd_days=args.sd_days, daily_days=args.daily_days,
        resume=args.resume, update=args.update,
    )

    # 개별 종목 실패는 collect()가 이미 격리해서 처리하지만, 실패율이 높으면
    # (예: 스키마 드리프트처럼 전종목이 같은 이유로 실패) 파이프라인 전체가
    # 실패했다고 봐야 함 — Airflow 등 호출자가 감지할 수 있도록 exit code로 신호.
    # 문턱(20%)은 다른 키움 스윕과 같은 헬퍼로 공유한다(감사 H-01).
    detail = f"| 일봉 {stats['daily_rows']:,}행 수급 {stats['sd_rows']:,}행"
    if stats.get("unpaired"):
        detail += f" 수급누락 {stats['unpaired']:,}종목"
    return finish_sweep(api, con, {**stats, "unpaired": 0} if args.supply_gaps_ok else stats, detail)


if __name__ == "__main__":
    raise SystemExit(main())
