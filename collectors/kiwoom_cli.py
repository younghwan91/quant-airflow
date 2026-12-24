"""전종목 스윕 콜렉터들의 공통 CLI 뼈대 — 인자, 세션, 유니버스, 배너, 실패 격리, 종료코드.

``daily_bars`` / ``supply_demand`` / ``short_credit`` / ``listed_shares`` /
``combined`` 의 ``main()`` 은 앞부분 ~30줄이 글자 그대로 같았다: 같은 여섯 개
플래그(``--prod/--market/--limit/--db/--all-kinds/--rate``), 같은
``connect`` + ``make_api(..., max_retries=5)``, 같은 "시장 → 종목 목록 → 보통주
필터 → ``--limit`` 자르기 → ``upsert_stocks``", 같은 ``🔌``/``💾`` 배너.

다섯 벌이면 ``--rate`` 기본값이나 마스킹 규칙 하나 바꾸는 데 다섯 파일을 고쳐야
하고, 실제로 그 사이에 차이가 새어들어와 있었다(``listed_shares`` 만
``--all-kinds`` 가 없어 항상 보통주만 받는다). 여기 모아두면 그런 차이가 곧
"일부러 다르게 준 인자" 로 드러난다.

``sector_index`` 는 종목이 아니라 업종을 도므로 인자·유니버스·배너는 공유하지 않고
세션(:func:`open_session`)·실패 격리(:func:`isolate_failure`)·마무리(:func:`finish_sweep`)만 쓴다.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from kiwoom_client.base import KiwoomAPIError

from .config import make_api, mask_dsn
from .schemas import StockRecord, SweepStats
from .settings import LIMITS
from .storage import connect, default_db_path, upsert_stocks


def add_common_args(
    parser: argparse.ArgumentParser, *, all_kinds: bool = True
) -> argparse.ArgumentParser:
    """전종목 스윕 콜렉터가 공통으로 받는 플래그를 붙인다.

    Args:
        parser: 플래그를 붙일 파서(제자리 수정).
        all_kinds: ``--all-kinds`` 를 노출할지. ``listed_shares`` 는 보통주만
            받으므로 끈다 — 플래그가 없으면 :func:`build_universe` 가 보통주
            필터를 항상 적용한다.

    Returns:
        같은 ``parser``(연쇄 호출용).
    """
    parser.add_argument("--prod", action="store_true", help="실서버 사용 (기본: 모의)")
    parser.add_argument("--market", choices=["kospi", "kosdaq", "all"], default="all")
    parser.add_argument("--limit", type=int, default=0, help="앞에서 N종목만 (테스트)")
    parser.add_argument("--db", default=str(default_db_path()))
    if all_kinds:
        parser.add_argument(
            "--all-kinds", action="store_true",
            help="ETF/ETN/리츠/우선주 등 모두 포함 (기본: 보통주만)",
        )
    parser.add_argument(
        "--rate", type=float, default=LIMITS.kiwoom.rate_per_sec,  # 0.9
        help="TR당 요청 속도(req/s). 긴 전수 수집의 429 방지를 위해 기본 0.9",
    )
    return parser


def open_session(args: argparse.Namespace) -> tuple[Any, Any]:
    """``(con, api)`` 를 연다.

    ``max_retries=5``: 장시간 단일-TR 반복이라 보수적으로 — 약간 느린 속도와
    넉넉한 재시도로 429 를 흡수한다.

    Args:
        args: :func:`add_common_args` 로 파싱한 인자(``db``·``prod``·``rate``).

    Returns:
        ``(con, api)`` — DB 연결과 키움 API 클라이언트.
    """
    con = connect(args.db)
    api = make_api(is_mock=not args.prod, rate_limit=args.rate, max_retries=LIMITS.kiwoom.max_retries)
    return con, api


def build_universe(api: Any, con: Any, args: argparse.Namespace) -> list[StockRecord]:
    """수집 대상 종목을 정하고 ``stocks`` 마스터에 기록한 뒤 돌려준다.

    ``--all-kinds`` 를 안 받는 콜렉터(플래그 자체가 없는 경우)는 항상 보통주만
    받는다 — ``getattr`` 기본값이 그 규약이다.

    Args:
        api: 키움 API 클라이언트.
        con: sqlite3 또는 psycopg2 연결.
        args: 파싱한 인자(``market``·``limit``·선택적 ``all_kinds``).

    Returns:
        수집 대상 종목 dict 목록(``--limit`` 적용 뒤).

    Raises:
        RuntimeError: 필터 뒤 대상 종목이 0건일 때(빈 유니버스를 성공으로 넘기지 않는다).
            ``fetch_stock_list`` 가 시장별 빈 응답에서 던지는 예외도 그대로 올라간다.
    """
    # 지연 import: ``supply_demand`` 는 이 모듈을 자기 main() 에서 쓰므로 최상단에서
    # 끌어오면 순환한다. 유니버스 함수의 정본은 그쪽이라 옮기지 않고 여기서 늦춘다.
    from .supply_demand import fetch_stock_list, is_common_stock  # noqa: PLC0415

    markets = ["kospi", "kosdaq"] if args.market == "all" else [args.market]
    stocks = fetch_stock_list(api, markets)
    if not getattr(args, "all_kinds", False):
        stocks = [s for s in stocks if is_common_stock(s)]
    if not stocks:
        # fetch_stock_list 는 시장별 빈 응답에서 이미 던진다. 여기 닿는 건 응답은 왔는데
        # 보통주가 하나도 없는 경우 — 필드 이름(marketName 등)이 바뀐 레이아웃 변경이다(감사 H-02).
        raise RuntimeError(f"수집 대상 종목 0건 (markets={markets}) — 빈 유니버스를 성공으로 넘기지 않는다")
    if args.limit:
        stocks = stocks[: args.limit]
    upsert_stocks(con, stocks)
    return stocks


def print_banner(args: argparse.Namespace, stocks: list[StockRecord], window: str = "") -> None:
    """``🔌 서버 | 시장 | 종목 수 | 창`` + ``💾 DSN`` 두 줄.

    DSN 은 반드시 :func:`.config.mask_dsn` 을 거친다 — 그대로 찍으면 비밀번호가
    Airflow 태스크 로그와 CI 스크롤백에 평문으로 남는다(실측).

    Args:
        args: 파싱한 인자(``prod``·``market``·``db``).
        stocks: 수집 대상 종목 목록(개수만 쓴다).
        window: 배너 끝에 붙일 수집 창 설명. 비우면 생략.
    """
    server = "실서버" if args.prod else "모의"
    line = f"🔌 {server} | 시장={args.market} | 종목 {len(stocks)}개"
    if window:
        line += f" | {window}"
    print(line)
    print(f"💾 {mask_dsn(args.db)}\n")


@contextmanager
def isolate_failure(stats: SweepStats, item: Mapping[str, Any]) -> Iterator[None]:
    """스윕 한 항목(종목·업종)의 예외를 삼키고 ``stats["failed"]`` 로 센 뒤 한 줄을 찍는다.

    하나가 틀려도 나머지를 살리려는 격리다 — 전부 틀린 런은 :func:`sweep_exit_code` 가 잡는다.
    여섯 스윕(``combined``·``daily_bars``·``listed_shares``·``supply_demand``·``short_credit``·
    ``sector_index``)이 같은 ``except`` 두 벌을 한 벌씩 들고 있었다. ``stats["done"]`` 은 본문이
    끝까지 갔을 때 호출부가 올린다.

    Args:
        stats: ``failed`` 카운터를 가진 집계(제자리 수정).
        item: ``code``·``name`` 을 가진 종목 또는 업종 dict — 실패 줄의 이름표.
    """
    try:
        yield
    except KiwoomAPIError as e:
        stats["failed"] += 1
        print(f"  ⚠️ {item['code']} {item['name']}: rc={e.code} {e.message[:50]}")
    except Exception as e:  # noqa: BLE001 — isolate per-item failures
        stats["failed"] += 1
        print(f"  💥 {item['code']} {item['name']}: {type(e).__name__}: {e}")


#: 전종목 스윕을 "실패" 로 보는 종목 실패율 문턱. ``combined`` 가 원래 쓰던 20% 를 그대로
#: 모든 키움 스윕에 넓혔다. 실측(2026-11-24~12-05 운영 로그): 전종목 스윕의 실패는 많아야
#: 6/2639(0.23%, 공매도·신용 11-28), ``combined``·``daily_bars --raw``·``listed_shares``·
#: ``sector_index`` 는 0~4건 — 20% 는 정상 런과 거리가 멀다. ETF 3종목 태스크(``daily_bars_raw``
#: 의 ``--codes``)는 1건만 실패해도 33% 라 빨개지는데, 그건 ETF 셋 중 하나가 통째로 빠진
#: 것이라 의도한 동작이다(태스크 재시도 1회가 일시 실패를 흡수한다).
MAX_FAIL_RATIO = LIMITS.sweep.max_fail_ratio  # 0.2 — 정본은 collectors/settings.py


def sweep_exit_code(stats: SweepStats, *, max_fail_ratio: float = MAX_FAIL_RATIO) -> int:
    """키움 스윕(종목·업종별 예외를 ``stats["failed"]`` 로 격리하는 수집기)의 종료코드.

    종목별 예외 격리는 하나가 틀려도 나머지를 살리려는 것이지, 전부 틀려도 초록불을 켜려는
    게 아니다 — 로그인은 됐는데 요청마다 ``8005`` 면 ``done=0 fail=2638`` 이 exit 0 이었다
    (감사 H-01, CLAUDE.md §5). 1 을 돌려주는 경우:

    - 시도(``done + failed``) 중 실패 비율이 ``max_fail_ratio`` 초과 — 일봉만 오고 수급이 빠진 종목(``unpaired``,
      ``combined`` 만 센다)도 실패로 친다
    - 시도도 건너뜀(``skipped``)도 0 — 아무것도 안 했는데 성공으로 끝난 런
    - 응답이 통째로 빈 종목(``empty``, ``combined`` 만 센다)이 유니버스의 ``max_fail_ratio`` 초과 — 원천 장애·응답 키 변경

    마지막 규칙이 "적재 0행이면 실패" 가 아닌 이유: 상장 직후 종목만 부른 ``daily_collection_catchup`` 은
    ``done=1 skip=2638 · 0행`` 이 정상이고(2026-11-24~12-24 23런 중 10), 연휴로 창(``--daily-days 3``)에 거래일이 없는
    ``daily_finalize`` 도 0행이 정상이다. 그래서 창으로 자르기 전 응답을 보고, 건너뛴 종목까지 분모에 넣는다.

    전부 건너뛴 런(``--resume``/``--update`` 로 이미 최신, 예: ``daily_collection_catchup`` 의
    ``done=0 skip=2638``)은 정상이므로 0 이다.

    Args:
        stats: ``done``·``failed``·``skipped``·``unpaired``·``empty`` 카운터(없는 키는 0).
        max_fail_ratio: 실패로 볼 실패율 문턱.

    Returns:
        프로세스 종료코드 — 0 정상, 1 비정상.
    """
    done, failed, skipped = stats.get("done", 0), stats.get("failed", 0), stats.get("skipped", 0)
    attempted = done + failed
    if attempted == 0 and not skipped:
        print("❌ 시도한 대상이 0건 — 빈 스윕을 성공으로 넘기지 않는다(CLAUDE.md §5)", flush=True)
        return 1
    bad = failed + stats.get("unpaired", 0)
    if attempted and bad / attempted > max_fail_ratio:
        print(f"❌ 실패율 {bad}/{attempted} > {max_fail_ratio:.0%} — 비정상 종료", flush=True)
        return 1
    empty = stats.get("empty", 0)
    if empty and empty / (attempted + skipped) > max_fail_ratio:
        print(f"❌ 빈 응답 {empty}/{attempted + skipped} > {max_fail_ratio:.0%} — 비정상 종료(CLAUDE.md §5)", flush=True)
        return 1
    return 0


def finish_sweep(api: Any, con: Any, stats: SweepStats, detail: str, *, show_skip: bool = True) -> int:
    """스윕의 끝 — :func:`open_session` 의 짝. 세션을 닫고 ``✅ 완료`` 요약 한 줄을 찍은 뒤 종료코드를 돌려준다.

    Args:
        api: 닫을 키움 API 클라이언트.
        con: 닫을 DB 연결.
        stats: ``done``·``failed`` 카운터(``show_skip`` 이면 ``skipped`` 도).
        detail: 요약 줄 끝에 붙일 행 수 조각(예: ``rows=1,234``).
        show_skip: ``skip=`` 을 찍을지. ``listed_shares`` 는 건너뛰기가 없어 끈다.

    Returns:
        :func:`sweep_exit_code` 의 종료코드(0 정상, 1 비정상).
    """
    api.close()
    con.close()
    skip = f" skip={stats['skipped']}" if show_skip else ""
    print(f"\n✅ 완료: done={stats['done']}{skip} fail={stats['failed']} {detail}")
    return sweep_exit_code(stats)
