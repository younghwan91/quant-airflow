"""네이버 m.stock JSON — 2008~ 일별 외국인 보유율·투자자 순매수, 증권사 리포트 목표가 (migration 032).

**왜.** swing-it 이 2008~2016 독립 표본에서 수급 신호를 시험하려는데(사용자 "데이터가 없으면 만들어서라도"),
키움은 외국인 보유율을 최근 50일(ka10008)만, 투자자 순매수(ka10059)는 폐지 코드에 빈 응답을 준다.
옛 ``finance.naver.com/item/frgn.naver`` 는 2026 개편(Next.js)으로 표가 사라졌다 — 2026-10-13 실측 행 0.
같은 자료를 모바일 JSON 이 준다(로그인 불요, 2008·폐지 종목 확인):

- ``/api/stock/{code}/trend?pageSize=60&bizdate=YYYYMMDD`` — bizdate **이전** 60거래일(61 이상은 400).
  종가·거래량은 원 가격(005930 2007-10-12 557,000). 개인 순매수는 옛 구간이 '-'(모름 → NULL).
  외국인 순매수는 개인+외국인+기관+기타법인 합 0 으로 맞춘 네이버 정의(키움 foreign_ 과 다르다, naver_supply_demand).
- ``/api/research/stock/{code}?pageSize=100&page=N`` 리포트 목록(삼성전자 2013-04 까지), 상세
  ``/api/research/stock/{code}/{researchId}`` 에 opinion·goalPrice. 게시 **시각은 없다** — write_date 는 날짜뿐이라
  as-of 는 다음 거래일로 쓰는 게 안전하다. EPS 컨센서스 이력은 무료 원천이 없다.
  상세의 ``prevGoalPrice`` 는 이름과 달리 직전 목표가가 아니라 ``priceAtWriteDate``(작성일 **전 거래일 종가**)와
  같은 값이다 — 2026-10-13 실측 37,518행 100% 일치(005930 74557: 75,300 = 06-04 종가). 직전 목표가는 원천에
  없으므로 ``prev_goal_price`` 는 NULL 로 둔다(035). 필요하면 같은 (code, broker) 의 이전 날짜 리포트에서 만든다.
- ``/api/research/company?pageSize=100&page=N`` — 전 종목 리포트 목록(최신순). 매일 증분(``research-daily``)은
  이것만 최근 며칠치 넘긴다 — 종목별 목록 3,700회 대신 몇 회.

대상 = stocks(6자리) ∪ daily_bars_delisted_naver 코드(028 의 폐지 유니버스). 조회한 코드는 backfill_markers 로
남겨 재실행 때 건너뛴다(자료 유무 무관). 단 408·429·5xx·네트워크 같은 **일시 실패**와 400·403 같은 거부는 "자료 없음"(404)이 아니다 —
그 종목·리포트는 저장도 마커도 하지 않고 다음 실행이 다시 받으며, 일시 실패 비율이 문턱을 넘으면 exit 1(감사 M-02).

CLI:
    python -m collectors.naver_mstock trend --db <DSN>               # 2008-01~ 전 종목
    python -m collectors.naver_mstock research --db <DSN>
    python -m collectors.naver_mstock research-daily --db <DSN> --days 10   # daily_naver_research DAG
    python -m collectors.naver_mstock trend --db <DSN> --codes 005930 --refetch
"""

from __future__ import annotations

import argparse
import json
import re
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import date, datetime, timedelta
from typing import Any

from .settings import LIMITS
from .storage import _upsert, checked_codes, connect, default_db_path, fetchall, mark_checked

BASE = "https://m.stock.naver.com/api"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128 Safari/537.36"
SINCE = "2008-01-01"
PAGE = 60
CHECKED_TREND = "naver_trend_2008"
CHECKED_RESEARCH = "naver_research"

TREND_COLUMNS = ["code", "date", "close", "volume", "foreign_hold_ratio",
                 "foreign_net", "institution_net", "individual_net", "source"]
RESEARCH_COLUMNS = ["research_id", "code", "item_name", "broker", "write_date", "title", "category",
                    "opinion", "goal_price", "prev_goal_price", "price_at_write", "attach_url", "source"]
TRANSIENT_STATUS = (408, 429)  # 4xx 지만 "요청이 틀렸다" 가 아니라 "지금은 안 된다" — 재시도 대상
MAX_TRANSIENT_RATIO = LIMITS.sweep.max_fail_ratio  # 0.2 — 키움 스윕(kiwoom_cli.sweep_exit_code)과 같은 문턱


#: 주식 종목코드 — 숫자 6자리, 또는 2024년부터 새 상장에 붙는 영숫자 코드(``0009K0``). 영숫자는 끝이 0 인 보통주만
#: 받는다: 옛 우선주 코드(``02313A``·``45014K``)는 글자로 끝난다. ``isdigit()`` 로 거르던 동안 새 코드 상장 78종목이
#: 리포트·수급 수집에서 통째로 빠져 있었다(2026-12-24 실측 0건).
STOCK_CODE = re.compile(r"[0-9]{6}|[0-9][0-9A-Z]{4}0")


def is_stock_code(code: str | None) -> bool:
    """``STOCK_CODE`` 모양인가.

    Args:
        code: 종목코드(``None`` 가능).

    Returns:
        숫자 6자리이거나 끝이 0 인 영숫자 6자리면 참.
    """
    return bool(STOCK_CODE.fullmatch(code or ""))


class NaverTransientError(RuntimeError):
    """못 받은 응답 — 재시도 끝의 일시 실패(408·429·5xx·네트워크·비 JSON)와 거부(404 밖의 4xx).

    "자료 없음"(404 → ``get_json`` 이 ``None``)과 구분하려고 따로 둔다 — 429 를 자료 없음으로 보면
    목표가·의견이 NULL 인 행이 영구 저장되고 백필은 종목에 마커를 찍어 다시 안 받는다(감사 M-02).
    """


def get_json(path: str, *, retries: int = 3, timeout: int = 20) -> Any:
    """GET → JSON. **404 만** None(자료 없음), 일시 실패는 재시도 뒤 예외, 그 밖의 4xx 는 바로 예외.

    자료 없는 종목·기간은 ``200 []`` 로, 없는 리포트 상세는 404 로 온다(2026-12-24 실측). 400·401·403 은
    요청이 틀렸거나 막힌 것이라 "자료 없음"이 아니다 — None 으로 넘기면 목표가 NULL 행과 마커로 굳는다.

    Args:
        path: ``BASE`` 뒤에 붙일 경로(쿼리 포함).
        retries: 408·429·5xx·네트워크 오류 시 시도 횟수.
        timeout: 요청 하나의 타임아웃(초).

    Returns:
        파싱된 JSON 값. 404 면 ``None``.

    Raises:
        NaverTransientError: 마지막 시도까지 408·429·5xx·네트워크 오류(``TimeoutError``·
            ``OSError``·``json.JSONDecodeError`` 포함)이거나, 404·408·429 밖의 4xx 일 때(재시도 없이).
            원래 예외는 ``__cause__``.
    """
    req = urllib.request.Request(BASE + path, headers={"User-Agent": UA})
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 — 고정 호스트
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            refused = 400 <= e.code < 500 and e.code not in TRANSIENT_STATUS   # 다시 물어도 같다
            if refused or attempt == retries - 1:
                raise NaverTransientError(f"HTTP {e.code} {path}") from e
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as e:
            if attempt == retries - 1:
                raise NaverTransientError(f"{type(e).__name__} {path}") from e
        time.sleep(2 * (attempt + 1))
    return None


def check_transient(transient: int, attempted: int, *, max_ratio: float = MAX_TRANSIENT_RATIO) -> None:
    """일시 실패 비율이 문턱을 넘으면 비정상 종료 — 건너뛴 것만으로 초록불을 켜지 않는다(CLAUDE.md §5).

    Args:
        transient: 일시 실패로 건너뛴 건수(종목 또는 리포트 상세).
        attempted: 시도한 건수(성공 + 일시 실패).
        max_ratio: 실패로 볼 비율 문턱(초과면 종료).

    Raises:
        SystemExit: ``transient / attempted > max_ratio`` 일 때.
    """
    if attempted and transient / attempted > max_ratio:
        raise SystemExit(f"❌ 일시 실패 {transient}/{attempted} > {max_ratio:.0%} — 레이트 리밋·원천 장애 의심, "
                         "건너뛴 것은 다음 실행이 다시 받는다")


def _num(s: Any) -> int | None:
    """'+1,234' → 1234, '-' / '' / None → None (모름 — 0 으로 바꾸지 않는다).

    Args:
        s: 원천 숫자 문자열(또는 숫자·``None``).

    Returns:
        정수, 또는 값을 모르면 ``None``.
    """
    if s is None:
        return None
    t = str(s).replace(",", "").replace("+", "").strip()
    if t in ("", "-"):
        return None
    try:
        return int(t)
    except ValueError:
        return None


def _pct(s: Any) -> float | None:
    """'12.34%' → 12.34. 읽을 수 없으면 None.

    Args:
        s: 원천 비율 문자열(``%``·쉼표 허용).

    Returns:
        실수, 또는 파싱 실패 시 ``None``.
    """
    t = str(s or "").replace("%", "").replace(",", "").strip()
    try:
        return float(t)
    except ValueError:
        return None


def parse_trend(items: list[dict], code: str) -> list[tuple]:
    """trend 응답 → TREND_COLUMNS. 종가가 없는 행(폐지일 '-' 행)은 버린다.

    Args:
        items: ``/stock/{code}/trend`` 응답 항목들.
        code: 행에 채울 종목코드.

    Returns:
        ``TREND_COLUMNS`` 순서의 튜플 리스트.
    """
    out = []
    for x in items or []:
        bd = x.get("bizdate") or ""
        close = _num(x.get("closePrice"))
        if len(bd) != 8 or close is None or close <= 0:
            continue
        out.append((code, f"{bd[:4]}-{bd[4:6]}-{bd[6:]}", close, _num(x.get("accumulatedTradingVolume")),
                    _pct(x.get("foreignerHoldRatio")), _num(x.get("foreignerPureBuyQuant")),
                    _num(x.get("organPureBuyQuant")), _num(x.get("individualPureBuyQuant")), "naver_mstock"))
    return out


def fetch_trend(code: str, *, since: str = SINCE, get: Callable[[str], Any] = get_json,
                sleep: float = 0.2, max_calls: int = 120) -> list[tuple]:
    """최근부터 ``since`` 까지 60거래일씩 거슬러 간다. bizdate 는 그 날짜 **이전** 행을 준다.

    Args:
        code: 종목코드.
        since: 이 날짜(``YYYY-MM-DD``) 이상 행만 남긴다.
        get: 경로 → JSON 함수(테스트 주입용).
        sleep: 요청 사이 대기(초).
        max_calls: 페이지 요청 상한.

    Returns:
        ``TREND_COLUMNS`` 순서의 튜플 리스트.

    Raises:
        NaverTransientError: 어느 페이지든 일시 실패면 — 부분 이력을 돌려주지 않는다(마커가 굳히므로).
    """
    rows: list[tuple] = []
    bizdate = ""
    for _ in range(max_calls):
        q = f"/stock/{code}/trend?pageSize={PAGE}" + (f"&bizdate={bizdate}" if bizdate else "")
        items = get(q)
        time.sleep(sleep)
        if not items:
            break
        oldest = min(x.get("bizdate") or "99999999" for x in items)
        rows.extend(r for r in parse_trend(items, code) if r[1] >= since)
        if oldest.replace("-", "") <= since.replace("-", "") or len(items) < PAGE or oldest == bizdate:
            break
        bizdate = oldest
    return rows


def parse_research(item: dict, detail: dict | None) -> tuple:
    """리포트 목록 항목 + 상세 → ``RESEARCH_COLUMNS`` 한 행.

    Args:
        item: 리포트 목록 항목(``researchId``·``itemCode`` 등).
        detail: 리포트 상세 응답. 없으면 ``None`` (의견·목표가가 NULL).

    Returns:
        ``RESEARCH_COLUMNS`` 순서의 튜플(``prev_goal_price`` 는 항상 ``None``).
    """
    rc = (detail or {}).get("researchContent") or {}
    return (int(item["researchId"]), item.get("itemCode"), item.get("itemName"), item.get("brokerName"),
            item.get("writeDate"), item.get("title"), item.get("category"),
            rc.get("opinion") or None, _num(rc.get("goalPrice")), None,  # prevGoalPrice = 전일 종가(머리말)
            _num(rc.get("priceAtWriteDate")), rc.get("attachUrl"), "naver_research")


def fetch_research(code: str, known: set[int], *, since: str = SINCE,
                   get: Callable[[str], Any] = get_json,
                   sleep: float = 0.2, max_pages: int = 50) -> list[tuple]:
    """리포트 목록을 넘기며 ``known`` 에 없는 것만 상세를 받는다.

    Args:
        code: 종목코드.
        known: 이미 저장된 ``research_id`` 집합.
        since: 이 날짜 이상 ``writeDate`` 만 받는다.
        get: 경로 → JSON 함수(테스트 주입용).
        sleep: 요청 사이 대기(초).
        max_pages: 목록 페이지 상한.

    Returns:
        ``RESEARCH_COLUMNS`` 순서의 새 리포트 행들.

    Raises:
        NaverTransientError: 목록·상세 중 하나라도 일시 실패면 — 종목 전체를 다음 실행에 다시 받는다.
    """
    out = []
    for page in range(1, max_pages + 1):
        items = get(f"/research/stock/{code}?pageSize=100&page={page}")
        time.sleep(sleep)
        if not items:
            break
        for it in items:
            if (it.get("writeDate") or "") < since or int(it["researchId"]) in known:
                continue
            detail = get(f"/research/stock/{code}/{it['researchId']}")
            time.sleep(sleep)
            out.append(parse_research(it, detail))
        if len(items) < 100 or min(it.get("writeDate") or "" for it in items) < since:
            break
    return out


def fetch_recent_research(known: set[int], since: str, *, get: Callable[[str], Any] = get_json,
                          sleep: float = 0.2, max_pages: int = 30) -> tuple[list[tuple], int, int]:
    """전 종목 목록을 최신부터 ``since`` 까지 넘기며 ``known`` 에 없는 것만 상세를 받는다.

    상세가 일시 실패(``NaverTransientError``)면 그 리포트는 행을 만들지 않는다 — 저장되지 않아 ``known`` 밖에
    남으니 다음 실행(창 ``days`` 안)이 다시 받는다. NULL 목표가로 굳히지 않는다(감사 M-02).

    Args:
        known: 이미 저장된 ``research_id`` 집합.
        since: 이 날짜 이상 ``writeDate`` 만 받는다.
        get: 경로 → JSON 함수(테스트 주입용).
        sleep: 요청 사이 대기(초).
        max_pages: 목록 페이지 상한.

    Returns:
        (새 리포트 행들, 넘긴 목록 항목 수, 상세 일시 실패 건수).

    Raises:
        NaverTransientError: 목록 페이지가 일시 실패일 때.
    """
    out, listed, transient = [], 0, 0
    for page in range(1, max_pages + 1):
        items = get(f"/research/company?pageSize=100&page={page}")
        time.sleep(sleep)
        if not items:
            break
        listed += len(items)
        for it in items:
            code = it.get("itemCode") or ""
            if (it.get("writeDate") or "") < since or int(it["researchId"]) in known or not is_stock_code(code):
                continue
            try:
                detail = get(f"/research/stock/{code}/{it['researchId']}")
            except NaverTransientError as e:
                transient += 1
                print(f"  ⚠️ 상세 일시 실패 — 저장하지 않고 다음 실행이 다시 받는다: {e}", flush=True)
                continue
            finally:
                time.sleep(sleep)
            out.append(parse_research(it, detail))
        if len(items) < 100 or min(it.get("writeDate") or "" for it in items) < since:
            break
    return out, listed, transient


def run_daily(con: Any, *, days: int = 10, sleep: float = 0.2,
              get: Callable[[str], Any] = get_json) -> dict[str, int | str]:
    """최근 ``days`` 일 리포트 증분. 새 리포트 0건은 휴일에 정상이지만 목록 자체가 비면 원천 장애다.

    Args:
        con: ``storage.connect()`` 연결.
        days: 오늘부터 거슬러 볼 일수.
        sleep: 요청 사이 대기(초).
        get: 경로 → JSON 함수(테스트 주입용).

    Returns:
        ``listed``·``new``·``rows``·``transient`` 건수와 ``since`` 날짜 문자열.

    Raises:
        SystemExit: 전 종목 리포트 목록이 0건일 때, 또는 받은 행은 저장한 뒤 상세 일시 실패 비율이
            ``MAX_TRANSIENT_RATIO`` 를 넘을 때.
    """
    since = (date.today() - timedelta(days=days)).isoformat()
    known = {r[0] for r in fetchall(con, "SELECT research_id FROM naver_research_reports WHERE write_date >= ?",
                                    (since,))}
    recs, listed, transient = fetch_recent_research(known, since, get=get, sleep=sleep)
    if listed == 0:
        raise SystemExit("리포트 목록 0건 — 빈 응답을 성공으로 넘기지 않는다(엔드포인트가 바뀌었는지 확인)")
    rows = _upsert(con, "naver_research_reports", RESEARCH_COLUMNS, recs, pk_cols=("research_id",))
    check_transient(transient, len(recs) + transient)
    return {"listed": listed, "new": len(recs), "rows": rows, "since": since, "transient": transient}


def universe(con: Any) -> list[str]:
    """수집 대상 코드 = ``stocks`` ∪ ``daily_bars_delisted_naver`` 중 주식 코드(``is_stock_code``).

    Args:
        con: ``storage.connect()`` 연결.

    Returns:
        정렬된 종목코드 리스트.
    """
    listed = [r[0] for r in fetchall(con, "SELECT code FROM stocks")]
    delisted = [r[0] for r in fetchall(con, "SELECT DISTINCT code FROM daily_bars_delisted_naver")]
    return sorted({c for c in listed + delisted if is_stock_code(c)})


def run(con: Any, kind: str, codes: list[str], *, refetch: bool = False, sleep: float = 0.2) -> dict[str, int]:
    """종목별 trend 또는 research 백필. 끝까지 받은 코드만 마커로 남긴다.

    일시 실패(``NaverTransientError``)한 종목은 저장도 마커도 하지 않고 ``transient`` 로 세어 넘어간다 —
    다음 실행이 다시 받는다(감사 M-02). 비율 판정은 ``main`` 의 ``check_transient``.

    Args:
        con: ``storage.connect()`` 연결.
        kind: ``"trend"`` 또는 ``"research"``.
        codes: 대상 종목코드들.
        refetch: ``True`` 면 마커를 무시하고 다시 받는다.
        sleep: 요청 사이 대기(초).

    Returns:
        ``codes``(완료)·``empty``·``rows``·``skipped``·``transient`` 건수.
    """
    marker = CHECKED_TREND if kind == "trend" else CHECKED_RESEARCH
    done = set() if refetch else checked_codes(con, marker)
    todo = [c for c in codes if c not in done]
    known = {r[0] for r in fetchall(con, "SELECT research_id FROM naver_research_reports")} if kind == "research" else set()
    stats = {"codes": 0, "empty": 0, "rows": 0, "skipped": len(codes) - len(todo), "transient": 0}
    t0 = time.time()
    today = date.today().isoformat()
    for i, code in enumerate(todo, 1):
        try:
            recs = fetch_trend(code, sleep=sleep) if kind == "trend" else fetch_research(code, known, sleep=sleep)
        except NaverTransientError as e:
            stats["transient"] += 1
            print(f"  ⚠️ {code} 일시 실패 — 마커 없이 다음 실행이 다시 받는다: {e}", flush=True)
        else:
            if kind == "trend":
                stats["rows"] += _upsert(con, "naver_investor_trend", TREND_COLUMNS, recs)
            else:
                stats["rows"] += _upsert(con, "naver_research_reports", RESEARCH_COLUMNS, recs,
                                         pk_cols=("research_id",))
                known.update(r[0] for r in recs)
            stats["codes"] += 1
            stats["empty"] += not recs
            mark_checked(con, marker, [code], today)
        if i % 50 == 0 or i == len(todo):
            el = time.time() - t0
            eta = el / i * (len(todo) - i) / 60
            print(f"  [{i}/{len(todo)}] {stats} {el / 60:.0f}m ETA {eta:.0f}m {datetime.now():%H:%M}", flush=True)
    return stats


def main() -> None:
    """CLI 진입점 — ``trend``·``research``·``research-daily`` 중 하나를 돌린다.

    Raises:
        SystemExit: 대상이 있는데 0행이 쌓였을 때(빈 응답을 성공으로 넘기지 않는다), 또는 일시 실패
            비율이 ``MAX_TRANSIENT_RATIO`` 를 넘을 때.
    """
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("kind", choices=["trend", "research", "research-daily"])
    ap.add_argument("--db", default=str(default_db_path()))
    ap.add_argument("--codes", default="")
    ap.add_argument("--refetch", action="store_true", help="마커를 무시하고 다시 받는다")
    ap.add_argument("--sleep", type=float, default=0.2)
    ap.add_argument("--days", type=int, default=10, help="research-daily: 최근 며칠치를 다시 훑나")
    a = ap.parse_args()
    con = connect(a.db)
    if a.kind == "research-daily":
        print(f"✅ 완료: {run_daily(con, days=a.days, sleep=a.sleep)}")
        return
    codes = [c for c in a.codes.split(",") if c] or universe(con)
    stats = run(con, a.kind, codes, refetch=a.refetch, sleep=a.sleep)
    print(f"✅ 완료: {stats}")
    check_transient(stats["transient"], stats["codes"] + stats["transient"])
    if stats["codes"] and stats["rows"] == 0:
        raise SystemExit("0행 — 빈 응답을 성공으로 넘기지 않는다(엔드포인트가 바뀌었는지 확인)")


if __name__ == "__main__":
    main()
