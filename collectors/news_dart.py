"""Collect DART disclosures into TimescaleDB via krx-news-client.

krx-news-client(pip, https://github.com/younghwan91/krx-news-client)의
``DartScraper.scrape_disclosures()``가 DART Open API(``list.json``)를 직접 불러
전일~당일 공시를 정규화된 ``Disclosure``로 돌려준다. 이 콜렉터는 그 결과를
``disclosures``에 ``id`` 자연키로 upsert한다(migrations/011 참고). ``ticker``가
DART API의 ``stock_code``를 그대로 쓰므로 news_toss.py와 달리 별도 정규화
테이블이 없다 — 공시 1건은 발행사 1곳이다.

공시 목록 자체는 하루 두 창(daily_news DAG) 합쳐도 콜 수가 적지만(페이지 몇
개), DART API 키는 dart_earnings/dart_shares의 재무제표 수집과 같은 풀
(``DART_API_KEY``/``_2``/``_3``/``_4``, 키마다 20,000콜/일)을 공유한다. 그
무거운 수집이 먼저 키를 소진해뒀을 수 있으므로, 이 콜렉터도 같은
``collect_keys()`` 순서로 키를 순환한다 — 한 키가 일한도(020)를 맞으면
``krx_news_client.DartQuotaExceededError``를 받고 다음 키로 넘어간다(그 예외가
없으면 "그 날 공시가 없음"과 "한도로 못 가져옴"을 구분 못 해 히스토리에 조용한
결측이 생긴다 — DartScraper가 013은 조용히 빈 리스트로 넘기고 020만 예외로
올리는 이유).

CLI:
    python -m collectors.news_dart --db <DSN>
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from krx_news_client import DartQuotaExceededError, DartScraper
from krx_news_client.models.schemas import Disclosure

from .dart_earnings import collect_keys
from .storage import connect, upsert_disclosures


def _disclosure_record(d: Disclosure) -> tuple:
    """``Disclosure`` → ``disclosures`` 테이블 한 행.

    Args:
        d: krx-news-client 가 정규화한 공시.

    Returns:
        (id, source, title, url, company, ticker, disclosure_type,
        published_at, collected_at) 튜플. 시각은 ISO 문자열.
    """
    return (
        d.id,
        d.source.value,
        d.title,
        d.url,
        d.company,
        d.ticker,
        d.disclosure_type,
        d.published_at.isoformat(),
        d.collected_at.isoformat(),
    )


async def _scrape_with_rotation(keys: list[str]) -> list[Disclosure]:
    """``DartScraper(key).scrape_disclosures()``를 부르고, 일한도(020)면 다음 키로.

    ``dart_earnings._load_corp_map_with_rotation``·``_fetch_with_rotation``과 같은
    순환 규칙(키 소진 시 다음 키, 전부 소진이면 마지막 예외를 올림)이다. 원래 정본이던
    sync 유틸(삭제된 ``collectors/dart.py`` 의 ``rotate_on_quota_raising``)은 스크레이퍼가
    async라 그대로 못 써서 여기서 async로 다시 구현했다.

    Args:
        keys: 시도할 DART API 키들(``collect_keys()`` 순서).

    Returns:
        첫 성공한 키로 받은 공시 리스트.

    Raises:
        DartQuotaExceededError: 모든 키가 일한도였거나 키가 하나도 없을 때.
    """
    last_exc: DartQuotaExceededError | None = None
    for key in keys:
        scraper = DartScraper(api_key=key)
        try:
            return await scraper.scrape_disclosures()
        except DartQuotaExceededError as e:
            last_exc = e
            continue
        finally:
            await scraper.close()
    raise last_exc if last_exc else DartQuotaExceededError("DART API 키가 설정되지 않음")


async def collect(con: Any) -> dict[str, int]:
    """DART 공시를 받아 ``disclosures`` 에 upsert 한다.

    Args:
        con: ``storage.connect()`` 연결.

    Returns:
        ``fetched``(받은 건수)·``disclosures``(upsert 행 수).

    Raises:
        RuntimeError: DART 키가 하나도 없을 때 — 0건 성공으로 넘기지 않는다(감사 M-04, CLAUDE.md §5).
        DartQuotaExceededError: 모든 키가 일한도일 때.
    """
    keys = collect_keys()
    if not keys:
        raise RuntimeError("DART_API_KEY 없음 — 공시를 받지 못했다(0건 성공으로 넘기지 않는다)")

    disclosures = await _scrape_with_rotation(keys)
    rows = upsert_disclosures(con, [_disclosure_record(d) for d in disclosures])
    return {"fetched": len(disclosures), "disclosures": rows}


def warn_if_weekday_empty(stats: dict[str, int], today: date) -> bool:
    """평일인데 공시 0건이면 경고 줄만 찍는다 — 공휴일이 있어 실패로 올리지는 않는다(감사 M-04).

    창이 전일~당일이라 평일 0건은 드물다. 연휴가 아닌데 이 줄이 이어지면 원천·라이브러리를 본다.

    Args:
        stats: ``collect`` 결과.
        today: 판정 날짜(테스트 주입용).

    Returns:
        경고를 찍었으면 ``True``.
    """
    if stats["fetched"] == 0 and today.weekday() < 5:
        print(f"⚠️ 평일({today.isoformat()})인데 DART 공시 0건 — 공휴일이 아니면 원천 장애 의심", flush=True)
        return True
    return False


def main() -> int:
    """CLI 진입점 — DART 공시를 한 번 수집한다.

    Returns:
        프로세스 종료 코드(성공 시 0 — 평일 0건도 경고만 찍고 0).
    """
    parser = argparse.ArgumentParser(description="DART 공시 TimescaleDB 수집기")
    parser.add_argument("--db", default=None, help="DSN (postgresql://... 또는 sqlite 경로)")
    args = parser.parse_args()

    con = connect(args.db)
    stats = asyncio.run(collect(con))
    con.close()
    print(f"✅ DART 공시: fetched={stats['fetched']} disclosures={stats['disclosures']}")
    warn_if_weekday_empty(stats, datetime.now(ZoneInfo("Asia/Seoul")).date())  # 컨테이너 시계는 UTC(감사 C-01)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
