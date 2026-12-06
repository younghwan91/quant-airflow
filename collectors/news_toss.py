"""Collect Toss Invest news into TimescaleDB via krx-news-client.

**휴면(2026-12-07, #62)** — 토스가 2026-10-30 부터 비브라우저 요청을 400
invalid-client-state 로 막고(우회하지 않는다), ``daily_news``·``premarket_news_judgment`` 의
``collect_toss_news`` 태스크를 뺐다. 되살릴 때를 위해 모듈과 테스트는 남겨 둔다.

krx-news-client(pip, https://github.com/younghwan91/krx-news-client)는 서버가
아니라 kiwoom-client와 같은 클라이언트 라이브러리다 — 호출할 때마다 토스 API에
직접 요청해 정규화된 ``NewsArticle``을 돌려준다. 이 콜렉터는 그 결과를
``news_articles``/``news_article_tickers``에 ``id`` 자연키로 upsert한다
(migrations/010 참고). krx-news-rest-api의 옛 Redis 캐시는 전체 article JSON을
dedup 키로 써서 collected_at 때문에 같은 기사가 계속 새 항목으로 쌓였는데,
여기서는 ``id``(source+url 해시)만으로 upsert하므로 그 문제가 없다 — 토스의
ALL_HIGHLIGHT/HOT/SOARING_STOCK 피드가 같은 기사를 중복으로 줘도 id 하나당
한 행만 남는다.

CLI:
    python -m collectors.news_toss --db <DSN>
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from krx_news_client import TossScraper
from krx_news_client.models.schemas import NewsArticle

from .storage import connect, fetchall, upsert_news_article_tickers, upsert_news_articles

_KST = timezone(timedelta(hours=9))


def _article_record(article: NewsArticle) -> tuple:
    """``NewsArticle`` → ``news_articles`` 테이블 한 행.

    Args:
        article: krx-news-client 가 정규화한 기사.

    Returns:
        ``news_articles`` 컬럼 순서의 튜플. 시각은 ISO 문자열.
    """
    return (
        article.id,
        article.source.value,
        article.category.value,
        article.title,
        article.url,
        article.content,
        article.summary,
        article.author,
        article.published_at.isoformat(),
        article.collected_at.isoformat(),
    )


def _ticker_records(articles: list[NewsArticle]) -> list[tuple]:
    """기사별 언급 종목 → ``news_article_tickers`` 행들.

    Args:
        articles: 기사 리스트.

    Returns:
        (article_id, ticker) 튜플 리스트.
    """
    return [(article.id, ticker) for article in articles for ticker in article.tickers]


def _dedupe(articles: list[NewsArticle]) -> list[NewsArticle]:
    """같은 뉴스가 여러 피드(ALL_HIGHLIGHT/HOT/SOARING_STOCK)에 겹쳐 나올 때 id당 하나만 남긴다.

    Args:
        articles: 피드에서 받은 기사들(중복 가능).

    Returns:
        id 당 마지막 기사 하나씩 남긴 리스트.
    """
    return list({article.id: article for article in articles}.values())


def _as_aware(value: Any) -> datetime:
    """DB 값(datetime 또는 ISO 문자열)을 tz-aware datetime 으로. naive 면 KST 로 본다.

    Args:
        value: ``datetime`` 또는 ISO 형식 문자열.

    Returns:
        시간대가 붙은 ``datetime``.
    """
    t = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return t if t.tzinfo else t.replace(tzinfo=_KST)


def _drop_edited(con: Any, articles: list[NewsArticle]) -> tuple[list[NewsArticle], int]:
    """이미 다른 published_at 으로 저장된 id 는 뺀다 — 먼저 본 판을 남긴다.

    PK 가 (id, published_at) 라 토스가 기사를 고쳐 createdAt 이 바뀌면 그대로 upsert 할 때
    같은 기사가 **새 행**이 된다(2026-09-10 ~ 10-08 실측 4건, migrations/017 이 정리).
    나중 판은 lookahead 라 버린다. 같은 published_at 의 재수집은 그대로 갱신한다.
    015 의 종목별 수집기(news_toss_company)와 같은 규칙이다.

    Args:
        con: ``storage.connect()`` 연결.
        articles: 중복 제거된 기사들.

    Returns:
        (남길 기사들, 고친 판이라 뺀 건수).
    """
    ids = [a.id for a in articles]
    stored: dict[str, set[datetime]] = {}
    for i in range(0, len(ids), 500):
        part = ids[i:i + 500]
        ph = ",".join("?" * len(part))
        for aid, pub in fetchall(con, f"SELECT id, published_at FROM news_articles WHERE id IN ({ph})",
                                 tuple(part)):
            stored.setdefault(aid, set()).add(_as_aware(pub))
    keep = [a for a in articles
            if a.id not in stored or _as_aware(a.published_at) in stored[a.id]]
    return keep, len(articles) - len(keep)


async def collect(con: Any) -> dict[str, int]:
    """토스 하이라이트 피드를 받아 ``news_articles``·``news_article_tickers`` 에 upsert 한다.

    Args:
        con: ``storage.connect()`` 연결.

    Returns:
        ``fetched``·``unique``·``edited_skipped``·``articles``·``tickers`` 건수.

    Raises:
        RuntimeError: 피드가 0건일 때(전부 실패로 본다).
    """
    scraper = TossScraper()
    try:
        articles = await scraper.scrape_news()
    finally:
        await scraper.close()
    if not articles:
        # 토스 세션 차단(400 invalid-client-state, 2026-10-30~)은 krx-news-client 0.6.0+ 가
        # TossBlockedError 로 위에서 올린다. 그 밖의 피드별 예외는 여전히 로그만 남기고 삼키므로 피드 3개가
        # 다 실패하면 빈 목록이 온다 — 하이라이트 피드는 평일 장중·장후에 늘 수십 건이라 0 건은 장애로 본다(CLAUDE.md §5).
        raise RuntimeError("토스 하이라이트 피드 0건 — 피드가 전부 실패했다(위 'Failed to scrape Toss feed' 로그)")

    unique, edited = _drop_edited(con, _dedupe(articles))
    if edited:
        print(f"⚠️ 토스가 고친 기사 {edited}건 — 먼저 저장된 판을 남기고 건너뜀", flush=True)
    article_rows = upsert_news_articles(con, [_article_record(a) for a in unique])
    ticker_rows = upsert_news_article_tickers(con, _ticker_records(unique))
    return {
        "fetched": len(articles),
        "unique": len(unique),
        "edited_skipped": edited,
        "articles": article_rows,
        "tickers": ticker_rows,
    }


def main() -> int:
    """CLI 진입점 — 토스 뉴스를 한 번 수집한다.

    Returns:
        프로세스 종료 코드(성공 시 0).
    """
    parser = argparse.ArgumentParser(description="토스증권 뉴스 TimescaleDB 수집기")
    parser.add_argument("--db", default=None, help="DSN (postgresql://... 또는 sqlite 경로)")
    args = parser.parse_args()

    con = connect(args.db)
    stats = asyncio.run(collect(con))
    con.close()
    print(
        f"✅ 토스 뉴스: fetched={stats['fetched']} unique={stats['unique']} "
        f"articles={stats['articles']} tickers={stats['tickers']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
