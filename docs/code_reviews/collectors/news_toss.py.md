# collectors/news_toss.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: krx-news-client `TossScraper.scrape_news()` 로 토스증권 하이라이트 피드(ALL_HIGHLIGHT·HOT·SOARING_STOCK, 최신 수십 건, 페이지 없음)를 받아
  `news_articles`(PK `(id, published_at)`)와 `news_article_tickers`(`(article_id, ticker)`)에 upsert 한다.
- **호출자**: 없음 — **2026-12-07 `premarket_news_judgment`·`daily_news` 에서 `collect_toss_news` 를 뺐다(#62, 휴면)**. 그 전엔 두 DAG(평일 08:45·10:05·16:05)의 `collect_toss_news`. 뒤 태스크 `news_judge` 가 판정 대상으로 읽는다.
- **운영 상태**: **2026-10-30 부터 토스가 비브라우저 요청을 차단**(400 `invalid-client-state`). krx-news-client 0.6.0+ 가 `TossBlockedError` 를 올려 이 태스크는 매번 실패했다 — 그래서 #62 에서 태스크를 뺐다.
  이 레포는 차단을 우회하지 않는다(헬스체크로 드러냄, quant-airflow #43). `daily_news` 의 `news_judge` 는 `trigger_rule="all_done"` 이라 공시 판정은 계속 돈다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | `None` → sqlite 기본 경로 | DSN/sqlite | `timescale_dsn()` |

### 심볼

| 심볼 | 시그니처 |
|---|---|
| `_KST` | `timezone(+9h)` |
| `_article_record` | `(article: NewsArticle) -> tuple` |
| `_ticker_records` | `(articles) -> list[tuple]` |
| `_dedupe` | `(articles) -> list[NewsArticle]` |
| `_as_aware` | `(value) -> datetime` |
| `_drop_edited` | `(con, articles) -> (list[NewsArticle], int)` |
| `collect` | `async (con) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **입력**: `TossScraper().scrape_news()`(라이브러리가 토스 API 호출·정규화), `finally: close()`. 차단이면 `TossBlockedError` 가 그대로 올라간다.
   피드별 그 밖의 예외는 라이브러리가 로그만 남기고 삼킨다.
2. **가드**: 결과가 비면 `RuntimeError("토스 하이라이트 피드 0건 ...")`(§5 — 평일 장중·장후 하이라이트는 늘 수십 건).
3. **중복 제거(`_dedupe`)**: 같은 `id`(source+url 해시)가 여러 피드에 나오면 마지막 것 하나.
4. **수정 기사 거르기(`_drop_edited`)**: 이미 저장된 id 의 `published_at` 집합을 500개씩 `IN (?)` 로 읽어, **다른** `published_at` 으로 온 기사는 버린다(토스가 고쳐 `createdAt` 이 바뀐 판 = lookahead). 같은 `published_at` 이면 갱신 대상으로 남긴다.
5. **변환**: `_article_record` — `(id, source, category, title, url, content, summary, author, published_at.isoformat(), collected_at.isoformat())`. 시각은 라이브러리가 KST tz-aware 로 준다.
   `_ticker_records` — 기사마다 `tickers`(토스 `stockCodes` 태그) 평탄화.
6. **저장**: `upsert_news_articles` → `_upsert(pk=(id, published_at))` **DO UPDATE**(PK 밖 전 컬럼 덮어씀 — `collected_at` 포함). `upsert_news_article_tickers` → 갱신 컬럼이 없어 DO NOTHING.
7. **출력**: 수정 기사가 있으면 `⚠️ 토스가 고친 기사 N건 ...`, 끝에 `✅ 토스 뉴스: fetched=.. unique=.. articles=.. tickers=..`. exit 0, 예외면 1.

## 4. 함수별 상세

### `_article_record(article)`
- 위 5단계. `content`·`summary`·`author` 가 None 이면 NULL.

### `_ticker_records(articles)`
- `[(id, ticker) for ...]`. 태그 없는 기사는 0행.

### `_dedupe(articles)`
- dict 컴프리헨션 — 같은 id 의 **마지막** 객체가 남는다. 피드마다 같은 기사의 필드가 다르면(카테고리 등) 피드 순서가 결정한다.

### `_as_aware(value)`
- `datetime` 이면 그대로, 아니면 `fromisoformat(str)`. naive 면 KST 로 간주. Postgres `timestamptz`(UTC aware)와 라이브러리의 KST aware 가 같은 순간이면 `==` 비교가 성립한다.

### `_drop_edited(con, articles)`
- 위 4단계. 반환 `(keep, 버린 수)`. 버린 판의 `tickers` 도 함께 버려진다(먼저 저장된 판의 태그만 남는다).

### `collect(con)`
- 위 1~6단계. 피드 3개 중 일부만 실패하면 남은 결과로 정상 종료한다(부분 실패는 라이브러리 로그에만).

### `main()`
- `connect` → `asyncio.run(collect)` → `close` → 출력 → 0.

## 5. 불변식·규약

- **멱등**: `(id, published_at)` upsert. 같은 기사 재수집은 같은 행을 갱신.
- **point-in-time**: 먼저 본 판을 남긴다(017 정리, 같은 규칙을 `news_toss_company` 도 씀). 단 `collected_at` 은 재수집마다 늦어진다(§6).
- **NULL ≠ 0**: 없는 본문·요약은 NULL.
- **빈 응답(§5)**: 0건 예외 — 있다. 차단은 `TossBlockedError` 로 실패.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Info(운영) | 2026-10-30~ 토스 차단으로 매 실행 실패 — 의도된 상태(우회 금지) | krx-news-client `TossBlockedError`, AUDIT 운영 점검 | **해결(#62, 2026-12-07)**: 태스크 제거, 모듈은 휴면으로 남김 |
| Low | 재수집 DO UPDATE 가 `collected_at`·`category`·`content` 를 덮는다 — 종목별 피드(`news_toss_company`)가 먼저 넣은 기사(`collected_at` = 처음 본 시각, `content` NULL, `category='stock'`)를 하이라이트 피드가 다시 보면 `collected_at` 이 나중 시각으로 바뀐다. "언제 알았나" 가 늦어지는 쪽(lookahead 아님)이지만 첫 관측 시각을 잃는다 | `storage._upsert` DO UPDATE(PK 밖 전 컬럼), `_NEWS_ARTICLE_COLS` | **신규**. 첫 관측이 필요한 소비자(news_company_feed 의 `first_seen_at` 이 따로 있다)는 그쪽을 써야 한다. 고치려면 `collected_at` 을 갱신 컬럼에서 빼는 전용 upsert |
| Low | 피드 3개 중 일부 실패는 성공으로 끝난다 — 하이라이트 일부만 저장 | 라이브러리가 피드별 예외를 삼킴, `collect` 는 전부 0 일 때만 예외 | 신규(문서화). 피드별 건수를 라이브러리가 돌려주면 피드 0건 경고를 붙일 수 있다 |

## 7. 테스트 커버리지

`tests/test_news_toss.py`(6건): 레코드 컬럼 순서, 티커 평탄화·빈 태그, 피드 간 dedupe, upsert 재실행 멱등, `_drop_edited`(먼저 본 판 유지 + 같은 판 갱신), 피드 전부 실패 시 예외.

공백: `TossBlockedError` 전파(라이브러리 쪽), `_as_aware` 의 naive/aware 혼합, `main()`.
