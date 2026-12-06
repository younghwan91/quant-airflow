# collectors/news_dart.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: krx-news-client 의 `DartScraper.scrape_disclosures()` 로 DART OpenAPI `list.json` 의 전일~당일 공시 목록을 받아
  `disclosures` 에 `(id, published_at)` 키로 upsert 한다. 본문은 받지 않는다(제목·회사·종목코드·유형만).
- **호출자**: `dags/premarket_news_judgment.py`(평일 08:45 KST) 와 `dags/daily_news.py`(평일 10:05·16:05) 의
  `collect_dart_disclosures` 태스크, `env=dart_env()`. 결과는 뒤 태스크 `news_judge` 가 판정 대상으로 읽는다.
- **운영 상태**: 가동 중. DART 키 풀은 `dart_earnings`·`dart_shares` 와 공유.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG 가 넘기는 값 |
|---|---|---|---|
| `--db` | `None` → `connect(None)` = sqlite 기본 경로 | DSN 또는 sqlite 경로 | `timescale_dsn()` |

환경변수: `DART_API_KEY`, `DART_API_KEY_2..` (`dart_earnings.collect_keys()` 가 순서대로 읽음). DAG 의 `dart_env()` 는
`DART_API_KEY` Variable 이 없으면 `Variable.get` 단계에서 먼저 죽는다.

### 공개/내부 심볼

| 심볼 | 시그니처 |
|---|---|
| `_disclosure_record` | `(d: Disclosure) -> tuple` |
| `_scrape_with_rotation` | `async (keys: list[str]) -> list[Disclosure]` |
| `collect` | `async (con) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **입력**: `DartScraper(api_key=key).scrape_disclosures()` — 라이브러리 기본 창 = **KST** 어제~오늘(`bgn_de`/`end_de`,
   라이브러리가 `datetime.now(tz=KST)` 로 계산 — 이 레포의 UTC 시계 문제(AUDIT C-01)와 무관). `total_page` 까지 페이지를 넘긴다.
2. **키 순환**: `DartQuotaExceededError`(DART status 020, 일한도)면 다음 키. 그 밖의 예외는 그대로 올라간다.
   라이브러리 쪽에서는 020 이 아닌 API 오류를 **로그만 남기고 그때까지 받은 페이지로 끝낸다**(`scrape_disclosures` docstring:
   "logged and ends the fetch early") — 이 수집기에서는 부분 결과와 완전한 결과를 구분할 수 없다(§6).
3. **파싱·변환(라이브러리)**: `rcept_no` → `id`(라이브러리 `make_article_id` 계열), `published_at` = `rcept_dt` 00:00 **KST**(tz-aware;
   날짜 파싱 실패 시 `now(KST)`), `ticker = stock_code`(비상장사는 빈 문자열 — `Disclosure.ticker: str`), `title = disclosure_type = report_nm`(strip).
4. **변환(이 파일)**: `_disclosure_record` 가 9-튜플로 — `published_at`·`collected_at` 은 `isoformat()` 문자열(오프셋 포함).
5. **저장**: `upsert_disclosures` → `_upsert(disclosures, pk=(id, published_at))`. Postgres `DO UPDATE`(제목·수집시각 등 덮어씀),
   sqlite 는 테이블 PK 가 `id` 단독이라 `INSERT OR REPLACE`. 배치 내 같은 `(id, published_at)` 는 뒤 행이 이긴다(4e2de05 의 원인이 이 수집기).
6. **출력**: stdout `✅ DART 공시: fetched=N disclosures=M`. 종료코드 항상 0(예외 시 1).

## 4. 함수별 상세

### `_disclosure_record(d)`
- `Disclosure` → `(id, source.value, title, url, company, ticker, disclosure_type, published_at.isoformat(), collected_at.isoformat())`.
- `rcept_no`·`corp_code`·`corp_cls`·`rm`·`is_correction` 은 버린다(테이블에 컬럼 없음). 정정 공시 판별은 제목으로만 가능하다.
- 엣지: `ticker == ""` 가 그대로 저장된다(NULL 아님, §6).

### `_scrape_with_rotation(keys)`
- 키마다 `DartScraper` 를 만들고 `finally: await scraper.close()`. 첫 성공을 바로 반환.
- 모든 키가 020 이면 마지막 `DartQuotaExceededError` 를 올린다. `keys == []` 면 `DartQuotaExceededError("DART API 키가 설정되지 않음")` —
  다만 `collect` 가 빈 키를 먼저 걸러 이 분기는 실제로 닿지 않는다.
- 020 이 아닌 예외(네트워크·인증 등)는 첫 키에서 그대로 올라가 다음 키를 시도하지 않는다.

### `collect(con)`
- `collect_keys()` 가 비면 `RuntimeError`(§6 M-04, 이슈 #57).
- 아니면 스크레이프 → upsert → 건수 반환. `upsert_disclosures` 는 레코드 수(`len(records)`)를 돌려준다(DO UPDATE 경로).

### `main()`
- `connect(args.db)` → `asyncio.run(collect(con))` → `close` → 출력 → `return 0`. 예외 시 `con` 은 닫히지 않는다.

## 5. 불변식·규약

- **멱등**: `(id, published_at)` upsert. 하루 3회 겹치는 창(어제~오늘)을 다시 받아도 행이 늘지 않는다.
- **point-in-time**: `published_at` 은 접수**일** 00:00 KST — 장전 공시인지 장후 공시인지 구분할 수 없다. 거래 가능 시점은 소비자가
  보수적으로(다음 거래일) 잡아야 한다. `collected_at` 은 매 실행 덮어써져 "마지막 수집 시각" 이 된다(첫 관측 시각이 아니다).
- **NULL ≠ 0**: 비상장사 공시의 `ticker` 는 `""` 로 저장된다 — "모름/해당 없음" 이 NULL 이 아니다(§6).
- **빈 응답(§5)**: 키 없음은 예외. 평일 0건은 경고 줄만(공휴일), 부분 결과는 여전히 exit 0.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | 키가 없으면 `{"fetched": 0}` 로 성공, 평일 0건도 exit 0 | `collect` 의 `if not keys: return {...}`, `main` 이 무조건 0 | **AUDIT M-04 수정**(이슈 #57): 키 없음은 `RuntimeError`, 평일 0건은 `warn_if_weekday_empty` 경고 줄만(KST 날짜, exit 0). DAG 경로는 `dart_env()` 가 먼저 죽어 키 없음은 수동 실행에서만 생긴다. 평일 0건 가드는 공휴일 오경보 때문에 경고부터 |
| Medium | 020 이 아닌 DART 오류가 나면 라이브러리가 **부분 결과**를 정상처럼 돌려준다 — 2쪽 이후 공시가 조용히 빠진다 | krx-news-client `DartScraper.scrape_disclosures` 의 `except Exception: logger.exception(...); break`(로컬 체크아웃 기준 — 이미지에는 SHA 핀 버전이 들어 있어 같은지 확인 남음) | **신규**. 창이 어제~오늘이라 한 날짜는 최대 6번(그날 3회 + 다음 날 3회) 다시 받는다 — 그중 한 번이라도 완전히 받으면 메워지지만, 오류가 이틀 이어지면 영구 누락되고 어느 경우든 태스크는 초록이다. 또 그날 판정(`news_judge`)은 누락된 공시 없이 돈다. 라이브러리에 `strict` 옵션을 두거나 `total_count` 와 받은 행 수를 비교해야 한다 |
| Medium | 비상장사 공시의 `ticker` 가 `""`(빈 문자열)로 저장되고, `news_judge._pending_items` 의 공시 쿼리는 `ticker IS NOT NULL` 만 봐서 **빈 티커 공시도 LLM 판정 대상**이 된다 | `_disclosure_record` 가 `d.ticker` 그대로; `Disclosure.ticker: str`; 라이브러리가 `item.get("stock_code", "")`; `news_judge._pending_items` 공시 쿼리에 `LENGTH(ticker)=6` 이 없음(뉴스 쿼리에는 있음) | **신규**. 운영 확인 남음(읽기 전용): `SELECT count(*) FROM disclosures WHERE ticker IS NULL OR length(trim(ticker)) <> 6` 과 같은 조건의 `news_judgments` 건수. 수정: 적재 때 `ticker.strip() or None`(§3 NULL ≠ 0) + `news_judge` 공시 쿼리에 6자리 조건 |
| Low | `collected_at` 이 재수집마다 덮어써져 첫 관측 시각을 잃는다 | `_upsert` DO UPDATE 가 PK 밖 전 컬럼 갱신 | 신규. lookahead 방향은 아니다(늦게 찍힘). 첫 관측이 필요하면 `ON CONFLICT ... DO UPDATE SET` 에서 `collected_at` 을 빼야 한다 |

## 7. 테스트 커버리지

`tests/test_news_dart.py`(5건): `_disclosure_record` 컬럼 순서, `upsert_disclosures` 재실행 멱등, `_scrape_with_rotation` 첫 성공·020 순환·전부 소진.

공백:
- `collect()` 의 키 없음 경로와 `main()` 종료코드(M-04 수정 시 함께).
- 빈 `ticker` 레코드 처리.
- 부분 결과(라이브러리 쪽) — 이 레포에서는 테스트 불가, 라이브러리 테스트로.
