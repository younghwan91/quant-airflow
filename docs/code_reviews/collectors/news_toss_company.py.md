# collectors/news_toss_company.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 토스 종목별 뉴스 피드 `wts-info-api.tossinvest.com/api/v2/news/companies/{code}`(과거로 페이지, 최대 100쪽·1만 건)를 거래대금 상위 300 유니버스에 대해 받아
  `news_articles`(기사 본체, 이미 있는 id 는 건너뜀)·`news_company_feed`(`(article_id, code)` 쌍 + 처음 본 시각)·`news_company_feed_fetches`(종목별 수집 원장)에 둔다(migration 015).
  `--import-archive` 는 daytrade-it 이 파일로 쌓은 아카이브(2023-03-16~)를 1회 이전한다.
- **호출자**: `dags/daily_toss_company_news.py`(인자 `--db` 만) — **2026-12-07 `schedule=None` 으로 꺼졌다(#62, 휴면)**, 옛 평일 17:10 KST.
- **운영 상태**: **2026-10-30 부터 토스 차단**(400 `invalid-client-state`). 첫 종목에서 `TossBlockedError` → 원장에 `failed` 한 줄 → 예외로 태스크 실패. 우회하지 않는다.
  차단이 풀리면 다음 실행은 "실패 없던 마지막 런의 날짜"(10-29 무렵)부터 다시 받는다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | `None` → sqlite 기본 | DSN/sqlite | `timescale_dsn()` |
| `--since` | 실패 없던 마지막 런의 KST 날짜(없으면 until − 3일) | 시작일 | — |
| `--until` | 오늘 KST | 끝일 | — |
| `--import-archive` | — | 아카이브 디렉터리(`<code>.jsonl` + `<code>.done`) | — |
| `--ledger` | — | 아카이브 증분 원장 `ledger.jsonl` | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| 상수 | `KST`, `URL`, `UA`, `PAGE_SIZE`(100), `MAX_PAGES`(100), `MIN_INTERVAL`(1.2초), `MAX_CONSECUTIVE_FAILURES`(5), `UNIVERSE_SIZE`(300), `MARKET`(`069500`), `SOURCE_FEED`, `SOURCE_ARCHIVE` |
| `article_id` | `(news_id) -> str` |
| `parse_created` | `(text) -> datetime` |
| `select_universe` | `(day_rows, size=300) -> list[str]` |
| `universes` | `(rows, since, until, size=300) -> dict[date, list[str]]` |
| `page_rows` | `(body, since_at) -> (list[dict], bool)` |
| `first_seen_for` | `(created, done_at, runs) -> datetime` |
| `existing_ids` | `(con, ids, chunk=1000) -> set[str]` |
| `trade_value_rows` | `(con, since, until) -> list[tuple]` |
| `last_clean_run_day` | `(con) -> date \| None` |
| `write_items` | `(con, items, source) -> dict[str, int]` |
| `item_from_raw` | `(raw, code, first_seen) -> dict` |
| `_blocked` | `(r) -> bool` |
| `Fetcher` | `__init__(get=None, sleep, clock, interval=1.2)`, `page(code, number) -> (status, body)`, `code(code, since_at) -> (status, rows)` |
| `collect` | `(con, *, since=None, until=None, fetcher=None, now=None, size=300) -> dict` |
| `load_ledger` | `(path) -> list[dict]` |
| `import_archive` | `(con, archive, ledger, size=300, batch_codes=200) -> dict` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세(일일 증분)

1. **창**: `run_started = now(KST)`, `until = run_started.date()`, `since = --since or last_clean_run_day or until-3일`. `since_at` = since 00:00 KST.
2. **유니버스**: `daily_bars_adjusted` 에서 `[since-14일, until+1일)` 의 `(date, code, trade_value>0)` → 창 안 **평일마다** 직전 거래일 거래대금 내림차순(동률 코드 오름차순) 상위 300 − `069500`. 평일 유니버스의 합집합이 대상 코드.
   (daytrade-it `universe_coverage.select_universe` + 크론 규칙과 같다.) 직전 거래일이 없으면 `RuntimeError`.
3. **입력**: 코드마다 `GET .../companies/{code}?number=N&size=100`(UA·Referer `tossinvest.com`), 요청 시작 간격 ≥ 1.2초, httpx 타임아웃 20초, 재시도 없음.
   - 400 + 본문 `error.code == BLOCKED_ERROR_CODE` → `TossBlockedError`(그 즉시 전체 중단).
   - 400(2쪽 이상) → `page_cap`(1만 건 한계). 404(1쪽) → 피드 없음 `done`. 그 밖의 비 200 → `RuntimeError`. 200 인데 `result.body` 가 리스트가 아니면 `RuntimeError`.
4. **페이지 판정(`page_rows`)**: `id`·`title`·`createdAt` 이 있는 행 중 `createdAt >= since_at` 만. 한 행이라도 새로우면 다음 쪽(목록이 "대략" 최신순이라서, daytrade-it d2edb9a). 빈 쪽이나 통째로 오래된 쪽에서 멈춘다.
5. **변환(`item_from_raw`)**: `news_id = str(id)`, `created` = `createdAt`(오프셋 없는 KST 벽시계 → KST aware), `title`, `summary or None`, `publisher` = `source.name or source.code`(dict) 또는 문자열, `first_seen` = 그 종목을 받은 시각(KST).
6. **실패 처리**: 종목 예외는 원장에 `failed` 를 남기고 계속, 연속 5회면 중단. 차단은 즉시 중단.
7. **저장(`write_items`)**: 기사 id(`make_article_id('toss', build_article_url(newsId))` — `daily_news` 와 같은 규칙)마다 가장 이른 `created` 판 하나. **이미 `news_articles` 에 있는 id 는 건너뛴다**(PK `(id, published_at)` 로는 고친 기사가 두 행이 되므로 먼저 본 판 유지).
   새 기사는 `(id, 'toss', 'stock', title.strip(), url, content=None, summary, publisher→author, created.isoformat(), first_seen.isoformat())` 로 `upsert_news_articles`.
   `(article_id, code)` 쌍은 가장 이른 `first_seen` 으로 `insert_news_company_feed`(DO NOTHING — 처음 본 시각 보존), `inserted_article` = 이 실행이 기사 행을 새로 만들었나.
8. **원장**: 코드마다 `(code, run_started, since, status, oldest_at, n_rows, finished_at, source)` 를 `upsert_news_company_feed_fetches`(PK `(code, run_started)`).
9. **종료 판정**: 차단이면 그 예외, 시도 못 한 종목이 있으면(연속 실패 중단) `RuntimeError`, 실패 종목이 있으면 `RuntimeError`, 전 종목 0건이면 `RuntimeError`(§5). 아니면 `✅ ... {stats}`, exit 0.

## 4. 함수별 상세

### `article_id(news_id)` / `parse_created(text)`
- id 규칙은 라이브러리에 위임. `parse_created` 는 naive 면 KST 를 붙이고, 오프셋이 있으면 그대로.

### `select_universe(day_rows, size)`
- `v and v > 0` 만, 정렬 후 상위 `size` 를 자른 **뒤** `069500` 을 뺀다 — 069500 이 상위 300 안이면 299종목이 된다(크론과 같은 규칙, 의도).

### `universes(rows, since, until, size)`
- 날짜를 `date` 로 정규화, 평일(월~금)마다 `t < d` 인 최근 거래일. 공휴일 평일도 유니버스를 만든다(직전 거래일 기준이라 무해 — 합집합에만 쓰인다).
- `prev = [t for t in traded if t < d]` 를 날마다 다시 만든다(O(일수²), 창이 짧아 무해).

### `page_rows(body, since_at)`
- 위 4단계. 필수 필드가 빠진 행은 조용히 버린다.

### `first_seen_for(created, done_at, runs)`
- 아카이브 전용. 백필 완료 시각 이전 기사는 `done_at`, 그 뒤는 그 기사를 처음 담았을 증분 런의 끝 시각, 어디에도 없으면 기사 시각(하한).

### `existing_ids(con, ids, chunk)`
- 1,000개씩 `IN (?)`. 반환 집합.

### `trade_value_rows(con, since, until)`
- `daily_bars_adjusted` 의 `trade_value`(백만원) — swing-it `price_adjust`(16:55)가 쓰는 표다. 그 DAG 가 실패해 표가 14일 넘게 낡으면 `universes` 가 예외.

### `last_clean_run_day(con)`
- `status <> 'failed'` 이고 같은 `run_started` 에 failed 가 하나도 없는 런 중 최신의 `run_started` → KST 날짜. 아카이브 원장 행도 포함.

### `write_items(con, items, source)`
- 위 7단계. 반환 `articles_seen/new`, `pairs_seen/new`.

### `item_from_raw(raw, code, first_seen)`
- `publisher = src.get("name") or src.get("code") if isinstance(src, dict) else src` — 조건식 우선순위상 `(name or code) if dict else src` 로 의도대로 동작.

### `_blocked(r)`
- `r.json()["error"]["code"] == BLOCKED_ERROR_CODE`. JSON 이 아니거나 형태가 다르면 False.

### `Fetcher.page` / `Fetcher.code`
- 위 3단계. `code` 는 `("done"|"page_cap", rows)`. `page_cap` 은 실패가 아니라 상태로 원장에 남고 `oldest_at` 이 실제 하한이다.

### `collect(...)`
- 위 1~9단계. 수집한 `items` 를 메모리에 모았다가 끝에 한 번 쓴다 — 차단·실패가 있어도 받은 것은 저장하고 원장을 남긴 뒤 예외를 올린다.

### `load_ledger(path)`
- JSONL 에서 `status == "ok"` 런만, `run_started` 정렬. 없으면 `[]`.

### `import_archive(con, archive, ledger, size, batch_codes)`
- `.done` 이 없으면 예외. 전 파일을 한 번 훑어 기사 id 별 **전역 가장 이른** `createdAt` 을 정하고(종목 묶음 순서가 이기지 않게), 종목 파일마다 `first_seen_for` 로 처음 본 시각을 근사해 200종목마다 `write_items(SOURCE_ARCHIVE)`.
- 원장: 종목마다 백필 행(`run_started = done_at`, `n_rows` = 백필분), 그리고 증분 런마다 같은 규칙으로 유니버스를 **재계산**해 코드별 `done` 행. 재계산 유니버스 크기가 원장과 다르면 경고(거래대금 확정치 갱신으로 경계 종목이 바뀔 수 있다).
- 실패 경로: `meta["finished_at"]`·`meta["since"]`·`r["run_finished"]` 키 누락은 `KeyError`. `end_to_start[end]` 는 같은 `run_finished` 가 둘이면 하나로 합쳐진다.

### `main()`
- `connect` → 분기 → `finally: con.close()` → 0.

## 5. 불변식·규약

- **멱등**: 기사는 id 존재 시 스킵, 쌍은 DO NOTHING, 원장은 `(code, run_started)` upsert. 실패한 런은 `since` 를 전진시키지 않아 공백이 생기지 않는다.
- **point-in-time**: `news_company_feed.first_seen_at` = 처음 본 시각(보존). 고친 기사의 나중 판은 lookahead 라 버린다. 피드 `createdAt` 이 기사 `published_at`.
- **NULL ≠ 0**: 본문은 피드가 안 주므로 NULL(빈 문자열 아님). `summary`·`publisher` 없음도 NULL.
- **"0건" 과 "못 받음" 구분**: 원장 `status`·`n_rows`·`oldest_at` 으로.
- **빈 응답(§5)**: 전 종목 0건 예외, 실패·차단·미시도 모두 예외.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Info(운영) | 2026-10-30~ 차단으로 매 실행 실패, 원장에 `failed` 가 하루 한 줄씩 쌓인다 — 설계대로 | `Fetcher.page` 의 `TossBlockedError`, `collect` 의 `blocked` 처리 | **해결(#62, 2026-12-07)**: DAG 를 꺼 원장도 더 안 쌓인다. 우회 금지. 차단이 풀리면 첫 실행 창이 5주+ 가 된다(아래) |
| Low | 차단이 길어질수록 재개 첫 실행의 창이 커진다 — `since` 가 10-29 무렵에 고정돼, 재개 시 유니버스 합집합(수백 종목 × 최대 100쪽 × 1.2초)이 커지고 대형주는 1만 건 한계(`page_cap`)에 닿아 창 앞부분이 빈다. `page_cap` 은 실패가 아니라 다음 실행이 메우지 않는다 | `collect` 의 `since = ... last_clean_run_day(con)`, `Fetcher.code` 의 `page_cap` | **신규**(재개 시 주의 사항). 재개 때 `--since` 를 나눠 수동으로 돌리거나, `page_cap` 코드의 `oldest_at > since_at` 이면 경고 |
| Low | `trade_value_rows` 가 `daily_bars_adjusted` 에 의존 — swing-it `price_adjust` 가 14일 넘게 멈추면 이 수집기도 `RuntimeError` 로 멈춘다(DAG 간 결합이 코드에만 있다) | `trade_value_rows`·`universes` | 신규(문서화). `daily_bars`(같은 `trade_value` 단위)로 바꾸면 결합이 풀리지만 daytrade-it 크론 규칙과 맞춰야 한다 |
| Info | 유니버스가 069500 을 상위 300 안에서 뺀 뒤 299 가 될 수 있다 | `select_universe` | 의도(크론과 동일) |

## 7. 테스트 커버리지

`tests/test_news_toss_company.py`(17건): id 규칙, 유니버스 정렬·069500 제외·직전 거래일·주말 스킵, `page_rows`, `first_seen_for`,
`write_items`(기존 id 스킵·한 기사 여러 종목·가장 이른 판·재실행 멱등), Fetcher(오래된 쪽 정지·400 page_cap·차단 400 은 2쪽 이후도 예외·404/500),
`collect`(쌍·원장·다음 런 since, 실패 기록·since 비전진, 전부 0건 예외, 연속 실패 중단, 첫 차단에서 원장 남기고 예외), `import_archive`(전역 최초 판·원장).

공백: `trade_value_rows` 의 14일 창 부족 예외, `load_ledger` 단독, `import_archive` 의 키 누락·같은 `run_finished`, `main()`.
