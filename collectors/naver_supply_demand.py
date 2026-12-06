"""상장폐지 종목의 수급을 네이버에서 **부분** 백필 — 생존편향 마지막 층.

**휴면(2026-12-07, #62)** — ``frgn.naver`` 엔드포인트가 사라졌다. 같은 날 확인:
``https://finance.naver.com/item/frgn.naver?code=005930&page=1`` 이 302 로
``stock.naver.com/domestic/stock/005930/investmentinfo`` 로 넘긴다(2026-10-24 이후 주간 런은
전 대상 0건). 그래서 ``weekly_delisted_stocks`` 의 ``backfill_delisted_flow`` 태스크를 뺐다.
되살릴 원천이 생길 때를 위해 모듈과 테스트는 남겨 둔다 — 아래는 옛 설계 메모다.

키움 ``ka10059`` 는 폐지 코드에 ``return_code=0``(성공) + **0행**을 준다(2026-08-15
실측, ``ka10081`` 일봉과 같은 조용한 빈 응답). 네이버 ``frgn.naver`` 는 폐지분도
주지만 — 2009년 폐지 종목까지 확인 — 항목이 일부뿐이다.

**부분이라는 말의 정확한 뜻:**

    채운다:   close, acc_trde_qty, institution, foreign_
    못 채운다: individual, etc_corp, 기관 세부 8종, flu_rt

그래서 **개인 순매매를 쓰는 연구는 이 데이터로 재현할 수 없다**(예: contrarian_retail).
못 채우는 컬럼은 ``NULL`` 로 남긴다 — 0 은 "순매매 없음"이고 NULL 은 "모름"이라,
0으로 채우면 폐지 종목이 "그날 개인이 안 샀다"로 읽혀 신호가 조용히 왜곡된다.

**외국인 정의가 키움과 다르다.** 네이버 값은 개인+외국인+기관+기타법인 합이 0이 되도록
맞춘 수치이고, 키움 ``foreign_`` 은 순수 외국인이라 잔차가 남는다. 삼성전자 2026-08-12
실측: 키움 5,818,519 vs 네이버 5,802,466 — 차이 16,053 이 그날의 잔차와 정확히 일치한다.
그래서 행마다 ``source`` 를 남긴다(migration 006).

CLI:
    python -m collectors.naver_supply_demand --db <DSN>            # 폐지 종목 전체
    python -m collectors.naver_supply_demand --db <DSN> --limit 20 # 표본
    python -m collectors.naver_supply_demand --db <DSN> --dry-run  # 조회만
"""

from __future__ import annotations

import argparse
import re
import time
import urllib.error
import urllib.request
from typing import Any

from .storage import (
    CHECKED_NAVER_FLOW,
    _upsert,
    connect,
    default_db_path,
    fetchall,
    mark_checked,
)

URL = "https://finance.naver.com/item/frgn.naver"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

# 우리 일봉 이력의 시작. 이보다 앞선 구간은 겹치는 시세가 없어 쓸 데가 없다.
HISTORY_START = "2016-09-09"

# 데이터 행: 날짜 셀로 시작해 </tr> 까지. 숫자 셀은 tah p11 span 안에 있고
# 순서가 [종가, 전일비, 거래량, 기관순매매, 외국인순매매, 외국인보유주수] 다.
_ROW_RE = re.compile(
    r'<span class="tah p10 gray03">(\d{4})\.(\d{2})\.(\d{2})</span>(.*?)</tr>', re.S)
_NUM_RE = re.compile(r'<span class="tah p11[^"]*">\s*([+\-]?[\d,]+)\s*</span>')

SD_NAVER_COLS = ["code", "date", "close", "acc_trde_qty",
                 "institution", "foreign_", "source"]


def _to_int(s: str) -> int | None:
    """``"+1,234"`` 같은 셀 문자열을 정수로. 숫자가 아니면 ``None``(0 으로 채우지 않는다).

    Args:
        s: 숫자 셀 텍스트.

    Returns:
        정수 값 또는 ``None``.
    """
    txt = s.replace(",", "").replace("+", "").strip()
    try:
        return int(txt)
    except ValueError:
        return None


def parse_flow(html: str, code: str, *, since: str = HISTORY_START) -> list[tuple]:
    """frgn.naver 본문 → ``SD_NAVER_COLS`` 순서의 행 리스트 (순수함수).

    ``since`` 이전 날짜는 버린다. 숫자 셀이 6개 미만인 행(헤더·광고 등)도 버린다 —
    위치로 읽으므로 개수가 안 맞으면 값이 밀린다.

    Args:
        html: frgn.naver 페이지 HTML.
        code: 종목코드.
        since: ``YYYY-MM-DD`` — 이 날짜 이전 행은 버린다.

    Returns:
        ``(code, date, close, acc_trde_qty, institution, foreign_, "naver")`` 튜플 목록.
        종가가 없거나 0 이하인 행은 뺀다.
    """
    out: list[tuple] = []
    for y, m, d, body in _ROW_RE.findall(html):
        date = f"{y}-{m}-{d}"
        if date < since:
            continue
        nums = _NUM_RE.findall(body)
        if len(nums) < 6:
            continue
        close, _prev_diff, volume, inst, foreign = (
            _to_int(nums[0]), nums[1], _to_int(nums[2]),
            _to_int(nums[3]), _to_int(nums[4]))
        if close is None or close <= 0:
            continue
        out.append((code, date, close, volume, inst, foreign, "naver"))
    return out


def fetch_page(code: str, page: int, *, retries: int = 3, timeout: int = 30) -> str | None:
    """한 페이지 HTML. 재시도 끝에도 통신이 실패하면 ``None``.

    예전엔 실패도 빈 문자열이라 호출부가 "자료 없음" 과 구분하지 못했고, 일시 장애가
    ``backfill_markers`` 의 영구 "없음" 표시로 굳었다(감사 H-04). 빈 본문(200)은 ``""`` 그대로다.

    Args:
        code: 종목코드.
        page: 1부터 세는 페이지 번호.
        retries: 통신 시도 횟수.
        timeout: 요청 하나의 제한 시간(초).

    Returns:
        EUC-KR 로 디코드한 HTML, 재시도 끝에도 통신 실패면 ``None``. 통신 예외
        (``URLError``·``TimeoutError``·``OSError``)는 삼킨다.
    """
    req = urllib.request.Request(f"{URL}?code={code}&page={page}",
                                 headers={"User-Agent": UA})
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 — 고정 호스트
                return r.read().decode("euc-kr", "ignore")
        except (urllib.error.URLError, TimeoutError, OSError):
            if attempt < retries - 1:
                time.sleep(1.5 * (attempt + 1))
    return None


def fetch_flow(code: str, *, since: str = HISTORY_START, max_pages: int = 120,
               sleep: float = 0.25) -> list[tuple] | None:
    """페이지를 넘기며 ``since`` 까지 수집. 한 페이지는 ~20 거래일.

    ``None`` = 어느 페이지든 통신 실패(일시 장애일 수 있다 — 마커를 찍지 않고 다음 회차에 다시),
    ``[]`` = 응답은 왔는데 자료가 없다. 중간 페이지 실패도 ``None`` 이다 — 앞 페이지만 적재하면
    그 코드는 supply_demand 행이 생겨 :func:`_targets` 에서 영영 빠지므로 반쪽 이력으로 굳는다.

    멈추는 조건 두 가지: 페이지가 비었거나(더 과거 데이터 없음), 그 페이지의 가장
    오래된 날짜가 ``since`` 보다 이르다(구간 끝). ``max_pages`` 는 안전장치다 —
    120페이지 ≈ 2,400 거래일 ≈ 10년으로 우리 구간을 덮는다.

    Args:
        code: 종목코드.
        since: ``YYYY-MM-DD`` 수집 구간 시작.
        max_pages: 넘길 페이지 상한.
        sleep: 페이지 사이 대기(초).

    Returns:
        날짜 중복을 뺀 :func:`parse_flow` 행 목록, 자료가 없으면 ``[]``, 어느 페이지든
        통신 실패면 ``None``.
    """
    rows: list[tuple] = []
    for page in range(1, max_pages + 1):
        html = fetch_page(code, page)
        if html is None:
            return None
        if not html:
            break
        page_rows = parse_flow(html, code, since=since)
        oldest_on_page = _oldest_date(html)
        rows.extend(page_rows)
        time.sleep(sleep)
        if not oldest_on_page or oldest_on_page < since:
            break
    # 페이지 경계 중복 제거(같은 날짜가 두 페이지에 걸치는 경우).
    seen: set[str] = set()
    uniq = []
    for r in rows:
        if r[1] in seen:
            continue
        seen.add(r[1])
        uniq.append(r)
    return uniq


def _oldest_date(html: str) -> str:
    """페이지에 있는 데이터 행 중 가장 오래된 날짜(``since`` 필터 전).

    Args:
        html: frgn.naver 페이지 HTML.

    Returns:
        ``YYYY-MM-DD``, 데이터 행이 없으면 ``""``.
    """
    dates = [f"{y}-{m}-{d}" for y, m, d, _ in _ROW_RE.findall(html)]
    return min(dates) if dates else ""


def _mark_checked(con: Any, codes: list[str], today: str) -> None:
    """네이버가 빈 응답을 준 코드를 기록해 다음 회차부터 건너뛴다.

    `naver_delisted_bars._mark_checked` / `dart_shares._mark_checked` 와 같은
    패턴이다. 이게 없으면 빈 응답 코드는 supply_demand 행이 안 생겨 제외 조건에도
    안 걸리고 **영원히 재조회된다** — `fetch_flow` 가 종목당 최대 120페이지를
    넘기므로(max_pages) 그런 코드 하나가 매주 수십~120요청을 태운다. 2026-08-15
    첫 실행이 175.3분 걸린 게 그 페이지 비용의 크기다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        codes: 자료 없음으로 판명된 종목코드.
        today: ``checked_date`` 로 쓸 ``YYYY-MM-DD``.
    """
    mark_checked(con, CHECKED_NAVER_FLOW, codes, today)


def _targets(con: Any, *, refetch: bool = False) -> list[str]:
    """폐지 시세는 있는데 수급이 없는 종목. 이미 있는 코드는 건너뛴다(재실행 안전).

    빈 응답으로 판명돼 ``naver_sd_checked`` 가 찍힌 코드도 제외한다 —
    :func:`_mark_checked` 주석 참고. ``refetch=True`` 면 그 마커를 무시한다.

    Args:
        con: sqlite3 또는 psycopg2 연결.
        refetch: ``True`` 면 없음 마커가 찍힌 코드도 다시 넣는다.

    Returns:
        코드 순으로 정렬한 대상 종목코드 목록.
    """
    checked_filter = "" if refetch else (
        "  AND NOT EXISTS (SELECT 1 FROM backfill_markers m "
        f"                  WHERE m.code = b.code AND m.source = '{CHECKED_NAVER_FLOW}') "
    )
    sql = (
        "SELECT DISTINCT b.code FROM daily_bars b "
        "WHERE b.source = 'naver' "
        "  AND NOT EXISTS (SELECT 1 FROM supply_demand s WHERE s.code = b.code) "
        f"{checked_filter}"
        "ORDER BY b.code"
    )
    return [r[0] for r in fetchall(con, sql)]


def _write(con: Any, records: list[tuple]) -> int:
    """부분 행 삽입. 기존 키움 행은 절대 덮지 않는다(정의가 다른 값이라 섞이면 안 된다).

    Args:
        con: sqlite3 또는 psycopg2 연결.
        records: ``SD_NAVER_COLS`` 순서의 행들.

    Returns:
        ``_upsert`` 가 돌려준 행 수(빈 입력이면 0).
    """
    if not records:
        return 0
    return _upsert(con, "supply_demand", SD_NAVER_COLS, records, on_conflict="nothing")


def main() -> int:
    """폐지 종목 수급 네이버 부분 백필 CLI 진입점.

    Returns:
        대상이 있었는데 하나도 확보하지 못했고 ``--accept-empty`` 가 아니면 1, 아니면 0.
    """
    ap = argparse.ArgumentParser(description="폐지 종목 수급 부분 백필 (네이버)")
    ap.add_argument("--db", default=None)
    ap.add_argument("--limit", type=int, default=0, help="상위 N종목만 (0=전체)")
    ap.add_argument("--sleep", type=float, default=0.25, help="페이지 간 대기(초)")
    ap.add_argument("--since", default=HISTORY_START, help="이 날짜 이후만 (YYYY-MM-DD)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument(
        "--accept-empty", action="store_true",
        help="대상 전부가 자료 없음이어도 실패로 보지 않고 없음 마커를 찍는다(수동 확인 뒤)",
    )
    ap.add_argument(
        "--refetch", action="store_true",
        help="naver_sd_checked 로 제외된 코드까지 다시 조회",
    )
    args = ap.parse_args()

    from .config import mask_dsn

    con = connect(args.db or default_db_path())
    codes = _targets(con, refetch=args.refetch)
    if args.limit:
        codes = codes[: args.limit]
    print(f"🔌 {mask_dsn(args.db)} | 대상 {len(codes)}종목 | since={args.since}"
          f"{' | DRY-RUN' if args.dry_run else ''}", flush=True)

    found = empty = failed = written = 0
    exhausted: list[str] = []
    t0 = time.time()
    for i, code in enumerate(codes, 1):
        rows = fetch_flow(code, since=args.since, sleep=args.sleep)
        if rows is None:
            failed += 1                       # 통신 실패 — 마커 없이 다음 회차에 다시
        elif not rows:
            empty += 1
            exhausted.append(code)
        else:
            found += 1
            if not args.dry_run:
                written += _write(con, rows)
        if i % 25 == 0 or i == len(codes):
            el = time.time() - t0
            rate = i / el if el else 0
            print(f"  [{i}/{len(codes)}] 확보={found} 없음={empty} 실패={failed} 기록={written}행 "
                  f"| {rate:.1f}종목/s ETA {(len(codes)-i)/rate/60 if rate else 0:.1f}분",
                  flush=True)

    # 대상이 있었는데 하나도 못 얻었으면 원천이 죽었거나 레이아웃이 바뀐 것으로 본다(CLAUDE.md §5) —
    # 2026-08-15 첫 실행은 254/254 확보였고, 10-24~11-21 은 6종목 전부 "없음" 이었다. 그때 "없음" 을
    # 영구 마커로 찍으면 원천이 돌아와도 그 코드는 다시 안 본다. 그래서 이 경우엔 마커를 찍지 않는다.
    # 진짜로 자료가 없는 종목만 남은 주라는 게 확인되면 --accept-empty 로 한 번 표시하고 넘긴다.
    all_missed = bool(codes) and found == 0 and not args.accept_empty
    marked = 0
    if not args.dry_run and not all_missed:
        _mark_checked(con, exhausted, time.strftime("%Y-%m-%d"))
        marked = len(exhausted)
    con.close()
    print(f"DONE targets={len(codes)} 확보={found} 없음={empty} 실패={failed} 기록={written} "
          f"완료표시={marked}", flush=True)
    if all_missed:
        print(f"❌ 대상 {len(codes)}종목 전부 자료 없음/실패 — frgn.naver 응답이 바뀌었거나 사라졌다"
              "(CLAUDE.md §5). 마커는 찍지 않았다. 진짜 자료 없음이면 --accept-empty", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
