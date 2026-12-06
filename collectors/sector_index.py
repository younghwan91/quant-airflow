"""Collect per-industry daily index bars (업종 일봉) into SQLite.

Source: ``ka20003`` (전업종지수요청) for the industry code+name list, then
``ka20006`` (업종일봉차트요청) per industry for historical daily bars. Only
~65 industries total (31 KOSPI + 34 KOSDAQ), so a full sweep is fast — no
resume/backfill machinery needed like the per-stock collectors.

CLI:
    kq-collect-sector --prod              # 실서버, 업종지수 일봉 전체 수집
    kq-collect-sector --days 120          # 최근 120일만 저장
"""

from __future__ import annotations

import argparse
import datetime as dt
import sqlite3
import time

from kiwoom_client import KiwoomAPI
from kiwoom_client.base import KiwoomAPIError

from .config import make_api, mask_dsn
from .kiwoom_cli import sweep_exit_code
from .settings import LIMITS
from .storage import connect, days_ago, default_db_path, to_int, upsert_sector_index

# ka20006 response: list key for daily bars.
_CHART_KEY = "inds_dt_pole_qry"

# ka20003 scopes that together cover every industry code Kiwoom exposes.
_SCOPES = ("001", "101")  # KOSPI, KOSDAQ


def fetch_sector_list(api: KiwoomAPI) -> list[dict]:
    """All industry codes+names across the KOSPI/KOSDAQ scopes.

    Args:
        api: 키움 API 클라이언트.

    Returns:
        ``{"code", "name"}`` dict 목록(범위 사이 중복 코드는 하나로).

    Raises:
        RuntimeError: 어느 한 범위(``inds_cd``)라도 ka20003 업종 목록이 비었을 때.
    """
    seen: dict[str, str] = {}
    for scope in _SCOPES:
        resp = api.sector.all_industry_index(inds_cd=scope)
        rows = resp.get("all_inds_idex", []) or []
        if not rows:
            # 빈 업종 목록이면 스윕이 0건으로 "성공" 한다(감사 H-02, CLAUDE.md §5). 범위(코스피·코스닥)
            # 별로 본다 — 한쪽만 비어도 업종 절반이 조용히 빠진다.
            raise RuntimeError(f"ka20003 업종 목록 0건 (inds_cd={scope}) — 빈 응답을 성공으로 넘기지 않는다")
        for row in rows:
            seen[row["stk_cd"]] = row["stk_nm"]
    return [{"code": code, "name": name} for code, name in seen.items()]


def _row_to_record(code: str, name: str, row: dict) -> tuple:
    """ka20006 일봉 한 행을 ``sector_index`` upsert 튜플로 바꾼다.

    Args:
        code: 업종코드.
        name: 업종명.
        row: ka20006 ``inds_dt_pole_qry`` 의 한 행.

    Returns:
        ``(code, name, date, open, high, low, close, volume, value)`` — 가격은 부호를 뗀 값.
    """
    return (
        code,
        name,
        row.get("dt", ""),
        abs(to_int(row.get("open_pric"))),
        abs(to_int(row.get("high_pric"))),
        abs(to_int(row.get("low_pric"))),
        abs(to_int(row.get("cur_prc"))),
        to_int(row.get("trde_qty")),
        to_int(row.get("trde_prica")),
    )


def collect(
    api: KiwoomAPI,
    con: sqlite3.Connection,
    sectors: list[dict],
    *,
    days: int = 0,
    progress_every: int = 10,
    base_dt: str = "",
    until: str = "",
) -> dict[str, int]:
    """Collect daily index bars for ``sectors`` into the DB. Returns a summary dict.

    ka20006 은 한 번에 한 페이지(기준일부터 과거로 약 600봉)만 준다. ``until``(YYYYMMDD)을 주면 응답의 가장 오래된
    날 전날을 다음 기준일로 삼아 ``until`` 에 닿을 때까지 거슬러 간다(2006~ 지수 확장 — 지금 표는 2024-01-26 부터).

    Args:
        api: 키움 API 클라이언트.
        con: sqlite3 또는 psycopg2 연결.
        sectors: :func:`fetch_sector_list` 형식의 업종 목록.
        days: 0 이 아니면 최근 N일만 저장.
        progress_every: 진행 줄을 찍을 업종 간격.
        base_dt: 첫 페이지 기준일 ``YYYYMMDD``. 비우면 오늘.
        until: ``YYYYMMDD``. 주면 이 날짜까지 페이지를 거슬러 가고 그 이전 행은 버린다.

    Returns:
        ``done``·``failed``·``rows`` 카운터. 업종별 예외는 삼키고 ``failed`` 로 센다.
    """
    start_dt = base_dt or time.strftime("%Y%m%d")
    cutoff = days_ago(days)
    stats = {"done": 0, "failed": 0, "rows": 0}
    started = time.monotonic()

    for i, sector in enumerate(sectors, 1):
        code, name = sector["code"], sector["name"]
        try:
            anchor = start_dt
            for _ in range(60):          # 60쪽 ≈ 140년 — 무한 루프 방지용 상한일 뿐
                resp = api.chart.industry_daily_chart(inds_cd=code, base_dt=anchor)
                rows = [r for r in resp.get(_CHART_KEY, []) or [] if r.get("dt")]
                records = [
                    _row_to_record(code, name, row)
                    for row in rows
                    if (not cutoff or row["dt"] >= cutoff) and (not until or row["dt"] >= until)
                ]
                stats["rows"] += upsert_sector_index(con, records)
                oldest = min((r["dt"] for r in rows), default="")
                if not until or not oldest or oldest <= until or oldest >= anchor:
                    break
                anchor = (dt.datetime.strptime(oldest, "%Y%m%d") - dt.timedelta(days=1)).strftime("%Y%m%d")
            stats["done"] += 1
        except KiwoomAPIError as e:
            stats["failed"] += 1
            print(f"  ⚠️ {code} {name}: rc={e.code} {e.message[:50]}")
        except Exception as e:  # noqa: BLE001 — isolate per-sector failures
            stats["failed"] += 1
            print(f"  💥 {code} {name}: {type(e).__name__}: {e}")

        if i % progress_every == 0 or i == len(sectors):
            elapsed = time.monotonic() - started
            print(
                f"  [{i}/{len(sectors)}] done={stats['done']} fail={stats['failed']} "
                f"| {stats['rows']:,} rows | {elapsed:.1f}s"
            )
    return stats


def main() -> int:
    """``kq-collect-sector`` CLI 진입점 — 업종지수 일봉 스윕.

    Returns:
        :func:`.kiwoom_cli.sweep_exit_code` 의 종료코드(0 정상, 1 비정상).

    Raises:
        SystemExit: ``--codes`` 에 없는 업종코드가 섞였을 때.
        RuntimeError: ka20003 업종 목록이 비었을 때(:func:`fetch_sector_list`).
    """
    parser = argparse.ArgumentParser(description="키움 업종지수 일봉 SQLite 수집기")
    parser.add_argument("--prod", action="store_true", help="실서버 사용 (기본: 모의)")
    parser.add_argument(
        "--days", type=int, default=0, help="최근 N일만 저장 (0=콜이 주는 전체, 기본 0)"
    )
    parser.add_argument("--db", default=str(default_db_path()))
    parser.add_argument("--codes", default="", help="쉼표로 준 업종코드만(예: 001,101). 기본 전체")
    parser.add_argument("--base-dt", default="", help="이 날짜(YYYYMMDD)부터 과거로. 기본 오늘")
    parser.add_argument("--until", default="", help="이 날짜(YYYYMMDD)까지 페이지를 거슬러 간다")
    parser.add_argument(
        "--rate", type=float, default=LIMITS.kiwoom.rate_per_sec, help="TR당 요청 속도(req/s). 429 방지용 기본값"
    )
    args = parser.parse_args()

    con = connect(args.db)
    api = make_api(is_mock=not args.prod, rate_limit=args.rate, max_retries=LIMITS.kiwoom.max_retries)

    sectors = fetch_sector_list(api)
    if args.codes:
        want = {c.strip() for c in args.codes.split(",") if c.strip()}
        sectors = [x for x in sectors if x["code"] in want]
        if len(sectors) != len(want):
            raise SystemExit(f"없는 업종코드: {sorted(want - {x['code'] for x in sectors})}")
    server = "모의" if not args.prod else "실서버"
    window = "전체" if args.days == 0 else f"최근 {args.days}일"
    print(f"🔌 {server} | 업종 {len(sectors)}개 | {window}")
    print(f"💾 {mask_dsn(args.db)}\n")

    stats = collect(api, con, sectors, days=args.days, base_dt=args.base_dt, until=args.until)

    api.close()
    con.close()
    print(f"\n✅ 완료: done={stats['done']} fail={stats['failed']} rows={stats['rows']:,}")
    return sweep_exit_code(stats)


if __name__ == "__main__":
    raise SystemExit(main())
