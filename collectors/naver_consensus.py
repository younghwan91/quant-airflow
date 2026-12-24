"""Collect analyst consensus (목표주가·투자의견) from Naver Finance.

Kiwoom's broker API has no analyst consensus; Naver Finance exposes it (FnGuide-
sourced) via the mobile integration endpoint, no auth required. This is the
forward-looking signal PEAD lacks — target-price implied upside and, once a time
series accumulates, **consensus revisions** (the re-rating that drives mega-caps
where post-earnings drift is arbitraged away). See docs/pead-strategy.md.

The endpoint is a **current snapshot**, so this collector is meant to run daily,
appending a date-stamped row per code to build the revision time series over
time. Writes CSV: date,code,target_mean,recomm_mean,base_date.

fetch/parse는 krx-fundamentals-client의 ``NaverConsensusScraper``로 옮겼다
(2026-09-06) — DART 실적이 ``DartScraper``로 옮겨간 것과 같은 이유다. 이
파일은 유니버스 선정·동시성 제한·DB 적재·CLI만 맡는다(dart_earnings.py와
같은 역할 분담).

``est_year``는 그 라이브러리에서 4자리 연도(int, 예: 2026)로 바뀌었다 —
예전엔 이 파일이 자체 파싱해서 "202612"(연월) 문자열을 그대로 남겼지만,
그 값을 파싱해 쓰는 다운스트림 소비자가 없어(레포 전체 검색 확인) 정보
손실 없이 연도만 남기는 쪽으로 단순화됐다. ``consensus.est_year``는 TEXT라
스키마 변경은 필요 없다(포맷만 "202612" → "2026").
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
from datetime import date

import httpx
from krx_fundamentals_client.scrapers.naver import NaverConsensusScraper, parse_consensus, parse_estimate

from .naver_mstock import MAX_TRANSIENT_RATIO
from .storage import universe_query

#: 네이버에 그 종목 페이지가 없다는 답. 상폐 종목은 409 다 — 월요일 전종목 조회에서 매주 500건 안팎이고
#: 전부 상폐 코드였다(2026-12-21 504건 중 503). 이 밖의 실패(429·5xx·시간 초과)는 "컨센서스 없음"이 아니다.
NO_PAGE_STATUS = (404, 409)

#: ``(code, target_mean, recomm_mean, base_date, fwd_eps, prev_eps, est_year)``
Fetched = tuple[str, float | None, float | None, str | None, float | None, float | None, int | None]


def _universe_query(args: argparse.Namespace) -> tuple[str, dict]:
    """SQL (+ params) selecting the code universe: all ``daily_bars`` codes or top-N liquid.

    ``--all-codes`` uses a plain ``DISTINCT code`` scan with no recency window, so a
    stock that just IPO'd today (and so has only today's row in ``daily_bars``) is
    included from day one — no special-casing needed for newly listed codes.

    ``--covered-days N`` 은 **애널리스트 커버리지가 있는 종목만** 고른다.
    전종목(2,627개)을 매일 도는 건 요청의 73% 가 헛돈다는 뜻이다 — 실제 적재는
    하루 652~660행이고 나머지 ~1,930 종목은 세 필드가 전부 None 이라 조용히
    버려진다. 커버리지는 하루아침에 생기지 않으므로 매일 확인할 이유가 없다.
    **새로 커버리지가 붙은 종목은 주 1회 전종목 스윕이 잡는다** — 그 스윕이
    없으면 이 필터는 한 번 빠진 종목을 영원히 놓친다.

    Args:
        args: 파싱한 인자(``all_codes``·``top_n``·선택적 ``covered_days``).

    Returns:
        ``(sql, params)`` — ``%(name)s`` 이름 자리표시자용 dict 와 함께. ``--covered-days`` 쿼리는
        Postgres 전용(``make_interval``)이다.
    """
    covered_days = getattr(args, "covered_days", 0)
    if covered_days:
        return (
            "SELECT DISTINCT code FROM consensus "
            "WHERE date >= CURRENT_DATE - make_interval(days => %(d)s) ORDER BY code",
            {"d": covered_days},
        )
    return universe_query(all_codes=args.all_codes, top_n=args.top_n)


async def _get_json(scraper: NaverConsensusScraper, code: str, path: str) -> dict:
    """종목 페이지 하나의 JSON. 페이지가 없으면(``NO_PAGE_STATUS``) 빈 dict.

    라이브러리의 ``fetch_consensus``·``fetch_estimate`` 는 모든 예외를 삼키고 ``None`` 들을 돌려줘
    "컨센서스 없음"과 "못 받음"이 같아진다 — 요청(``fetch``)과 파서만 빌려 쓴다.

    Args:
        scraper: 공유 ``NaverConsensusScraper``.
        code: 종목코드.
        path: ``integration`` 또는 ``finance/annual``.

    Returns:
        응답 JSON. 그 종목 페이지가 없으면 ``{}``.

    Raises:
        httpx.HTTPError: 재시도 끝에도 429·5xx·네트워크 오류일 때.
    """
    try:
        resp = await scraper.fetch(f"{scraper.base_url}/stock/{code}/{path}")
    except httpx.HTTPStatusError as e:
        if e.response.status_code in NO_PAGE_STATUS:
            return {}
        raise
    return resp.json()


async def _fetch_both(scraper: NaverConsensusScraper, sem: asyncio.Semaphore, code: str) -> Fetched | None:
    """Both endpoints for one code — the unit of work bounded by ``sem``.

    ``BaseScraper.fetch``가 요청마다 자체 throttle(0.3~1.0초 랜덤)을 이미
    거니, 여기서 추가로 sleep을 넣지 않는다 — 동시 실행 개수만 세마포어로
    제한한다(예전 ThreadPoolExecutor(workers=N)과 같은 역할).

    Args:
        scraper: 공유 ``NaverConsensusScraper``.
        sem: 동시 실행 개수를 묶는 세마포어.
        code: 종목코드.

    Returns:
        ``(code, target_mean, recomm_mean, base_date, fwd_eps, prev_eps, est_year)`` —
        값이 없으면 각 자리가 ``None``. 둘 중 하나라도 못 받았으면 ``None`` — 반쪽 행을 만들지 않는다.
    """
    async with sem:
        try:
            tm, rm, bd = parse_consensus(await _get_json(scraper, code, "integration"))
            fe, pe, ey = parse_estimate(await _get_json(scraper, code, "finance/annual"))
        except Exception as e:  # noqa: BLE001 — 한 종목 실패로 나머지를 버리지 않는다, 호출부가 세어 판정한다
            print(f"  ⚠️ {code} 조회 실패 — 적재하지 않는다: {type(e).__name__}", flush=True)
            return None
        return code, tm, rm, bd, fe, pe, ey


async def _run(args: argparse.Namespace) -> int:
    """유니버스를 고르고, 오늘 이미 받은 종목을 뺀 나머지를 동시 조회해 DB 또는 CSV 에 쓴다.

    세 필드(목표주가·투자의견·추정 EPS)가 전부 ``None`` 인 종목은 적재하지 않는다.

    Args:
        args: :func:`main` 이 파싱한 인자(``db``·``db_table``·``out``·``workers`` 등).

    Returns:
        :func:`_exit_code` 의 종료코드(0 정상, 1 조회했는데 0행이거나 실패가 문턱을 넘음).

    """
    import pandas as pd

    from .storage import connect, default_db_path, upsert_consensus
    con = connect(args.db or str(default_db_path()))
    sql, params = _universe_query(args)
    top = pd.read_sql_query(sql, con, params=params)
    codes = top["code"].tolist()

    today = date.today().isoformat()
    done: set[str] = set()
    if args.db_table:
        existing = pd.read_sql_query(
            "SELECT code FROM consensus WHERE date = %(d)s", con, params={"d": today})
        done = set(existing["code"])
    else:
        con.close()
        if os.path.exists(args.out):
            for r in csv.reader(open(args.out, encoding="utf-8")):
                if r and r[0] == today:
                    done.add(r[1])  # (date, code) already collected today

    pending = [c for c in codes if c not in done]

    f = open(args.out, "a", newline="", encoding="utf-8") if args.out else None
    w = csv.writer(f) if f else None
    n = failed = 0
    # DB 경로: future 완료마다 개별 upsert(~2,600회 라운드트립) 대신 _CHUNK_SIZE개
    # 완료마다 배치 upsert. 루프 종료 후 1회(메가배치)는 크래시 시 전체 진행분을
    # 잃으므로 청크 단위 중간 커밋으로 손실을 최대 1청크 분량으로 제한한다.
    # as_completed 순서라 청크 경계는 종목 순서가 아니라 완료 순서 기준이지만,
    # 각 레코드가 독립적이라(같은 (code,date) 재수집이 아님) 문제 없다.
    _CHUNK_SIZE = 100
    db_buffer: list[tuple] = []

    def flush_db() -> None:
        """DB 버퍼를 ``consensus`` 에 upsert 하고 비운다(적재 행 수는 ``n`` 에 누적)."""
        nonlocal n
        if db_buffer:
            upsert_consensus(con, db_buffer)
            n += len(db_buffer)
            db_buffer.clear()

    scraper = NaverConsensusScraper()
    sem = asyncio.Semaphore(args.workers)
    try:
        tasks = [asyncio.ensure_future(_fetch_both(scraper, sem, code)) for code in pending]
        for i, fut in enumerate(asyncio.as_completed(tasks), 1):
            row = await fut
            if row is None:
                failed += 1
                continue
            code, tm, rm, bd, fe, pe, ey = row
            if tm is None and rm is None and fe is None:
                continue

            est_year = str(ey) if ey is not None else None
            if args.db_table:
                db_buffer.append((code, today, tm, rm, bd, fe, pe, est_year))
                if len(db_buffer) >= _CHUNK_SIZE:
                    flush_db()
            else:
                def _s(x: object) -> object:
                    """CSV 칸용 — ``None`` 은 빈 문자열, 나머지는 그대로.

                    Args:
                        x: 칸 값.

                    Returns:
                        ``x`` 또는 ``""``.
                    """
                    return x if x is not None else ""
                w.writerow([today, code, _s(tm), _s(rm), bd or "", _s(fe), _s(pe), est_year or ""])
                n += 1
            if i % 50 == 0:
                if f:
                    f.flush()
                print(f"[{i}/{len(pending)}] rows={n}", flush=True)
    finally:
        await scraper.close()
    flush_db()
    if f:
        f.close()
    if args.db_table:
        con.close()
    print(f"DONE date={today} rows={n} failed={failed}", flush=True)
    return _exit_code(pending=len(pending), written=n, already_today=len(done), failed=failed)


def _exit_code(*, pending: int, written: int, already_today: int, failed: int = 0) -> int:
    """조회했는데 오늘 행이 하나도 없거나 못 받은 종목이 문턱을 넘으면 1 (감사 H-03, CLAUDE.md §5).

    화~금 유니버스는 최근 90일 안에 컨센서스가 있던 ~650종목이라(실측 하루 649~660행) 0행은
    원천 장애다. 0행이 이어지면 다음 실행의 90일 유니버스가 줄어 스스로 굳는다.

    ``pending`` 은 오늘 이미 적재된(``done``) 종목을 뺀 나머지다. 같은 날 재실행이면
    ``pending`` 이 비거나, 첫 실행에서 세 필드가 전부 None 이었던 종목만 남는다 — 그때
    0행은 정상이므로 오늘 이미 적재된 행(``already_today``)이 있으면 0 이다.

    Args:
        pending: 이번 실행에서 조회한 종목 수.
        written: 이번 실행에서 적재한 행 수.
        already_today: 실행 전에 이미 오늘 날짜로 있던 종목 수.
        failed: 이번 실행에서 못 받은 종목 수(페이지가 없는 종목은 빼고). 재시도는 이 종목들을 다시 받는다.

    Returns:
        조회했는데 0행이고 오늘 행도 없거나 실패 비율이 ``MAX_TRANSIENT_RATIO`` 를 넘으면 1, 아니면 0.
    """
    if pending and failed / pending > MAX_TRANSIENT_RATIO:
        print(f"❌ {pending}종목 중 {failed}종목을 못 받았다 — 레이트 리밋·원천 장애 의심", flush=True)
        return 1
    if pending and written == 0 and already_today == 0:
        print(f"❌ {pending}종목 조회했는데 0행 — 원천 장애(CLAUDE.md §5)", flush=True)
        return 1
    return 0


def main() -> int:
    """네이버 컨센서스 수집 CLI 진입점.

    Returns:
        :func:`_run` 의 종료코드(0 정상, 1 조회했는데 0행이거나 실패가 문턱을 넘음).

    Raises:
        SystemExit: ``--db-table`` 도 ``--out`` 도 없을 때(``ap.error``).
    """
    ap = argparse.ArgumentParser(description="네이버 애널리스트 컨센서스 수집 (목표주가·투자의견, 일별 스냅샷)")
    ap.add_argument("--out", default=None, help="출력 CSV (일별 append)")
    ap.add_argument("--top-n", type=int, default=800, help="유동성 상위 N종목")
    ap.add_argument("--all-codes", action="store_true", help="유동성 상위 N 대신 daily_bars 전종목 사용")
    ap.add_argument(
        "--covered-days", type=int, default=0,
        help="최근 N일 안에 컨센서스가 실제로 잡힌 종목만 조회 (0=끔). "
             "전종목의 73%%는 매일 빈 응답이라 헛돈다 — 단 주 1회는 --all-codes 로 "
             "전종목을 훑어야 신규 커버리지를 놓치지 않는다.",
    )
    ap.add_argument("--db-table", action="store_true", help="CSV 대신 consensus 테이블에 직접 upsert")
    ap.add_argument("--db", default=None)
    ap.add_argument(
        "--workers", type=int, default=8,
        help="동시 fetch 개수(asyncio.Semaphore). 네이버는 무인증·독립 레이트리밋이고 "
             "요청마다 BaseScraper 가 자체 throttle 하므로 4는 과보수적이었다.",
    )
    args = ap.parse_args()
    if not args.db_table and not args.out:
        ap.error("--out is required unless --db-table is set")

    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
