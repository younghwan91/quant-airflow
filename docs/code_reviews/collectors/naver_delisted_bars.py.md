# collectors/naver_delisted_bars.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 상장폐지 종목의 일봉을 네이버 siseJson 에서 받아 `daily_bars` 에 `source='naver'` 로 넣는다(2016-09-09~).
  키움 `ka10081` 은 폐지 코드에 `return_code=0` + 빈 문자열 행 하나를 주므로(2026-08-13 실측) 키움으로는 메울 수 없다.
  네이버 OHLCV 는 상장 종목 겹침 구간에서 키움 수정주가와 같다(2018-05 삼성 50:1 분할 포함).
- **호출자**: `dags/weekly_delisted_stocks.py` 두 번째 태스크 `backfill_delisted_bars`(토, `krx_delisted` 뒤, `retries=1`·20분).
  `parse_sise`·`fetch_sise` 는 `listed_naver_ref`·`delisted_history` 가 재사용한다.
- **운영 상태**: 가동 중(주 1회). 신규 폐지분만 실제로 쌓인다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | `None` → `default_db_path()` | DSN/sqlite | `timescale_dsn()` |
| `--limit` | `0` | 상위 N종목만(0=전체) | — |
| `--sleep` | `0.25` | 요청 간 대기(초) | — |
| `--start` | `HISTORY_START`(`20160909`) | siseJson `startTime` | — |
| `--dry-run` | off | 조회만, 기록·마커 없음 | — |
| `--refetch` | off | 이미 받은 종목·마커 무시 | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `SISE_URL`, `UA`, `REFERER` | 요청 상수 |
| `HISTORY_START` | `"20160909"` |
| `_ROW_RE` | `["YYYYMMDD", o, h, l, c, v` 정규식(6필드, 7번째 외국인소진율은 무시) |
| `DAILY_BAR_SOURCE_COLUMNS` | `[*DAILY_BAR_COLUMNS, "source"]` — storage 정본에서 파생 |
| `parse_sise` | `(body: str, code: str) -> list[tuple]` |
| `fetch_sise` | `(code, start=HISTORY_START, end=None, *, retries=3, timeout=30) -> str` |
| `_delisted_codes` | `(con, *, refetch=False) -> list[str]` |
| `_mark_checked` | `(con, codes, today) -> None` |
| `_insert_bars` | `(con, records) -> int` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **대상(`_delisted_codes`)**: `delisted_stocks` 중 6자리 숫자(PG `~ '^[0-9]{6}$'`, sqlite `GLOB`), `market IN ('유가증권','코스닥')`,
   `last_trade_date IS NULL OR >= 2016-09-09`, 그리고(기본) `daily_bars` 에 `source='naver'` 행이 없고 `backfill_markers(naver_bars)` 가 없는 코드.
2. **입력**: `GET siseJson.naver?symbol=<code>&requestType=1&startTime=<--start>&endTime=<오늘 UTC 날짜>&timeframe=day`, UA·Referer.
   종목당 1요청(전 구간), 실패 시 1.5·3초 백오프 3회, 끝내 실패면 `""`. 종목 사이 `--sleep`.
3. **파싱(`parse_sise`)**: JSON 이 아닌 JS 배열 리터럴 → 정규식. 종가 ≤ 0 행 버림. 필드별 정규화: O/H/L 이 0 이하면 종가로(정지일 = 키움의 `OHLC=종가` 규약),
   `H = max(H, C)`, `L = min(L, C)`. 거래량 0 행은 **남긴다**(상장 사실 보존).
4. **변환**: 가격 `int()`(소수점 버림 — 원천은 정수), `date = YYYY-MM-DD`, `trade_value = int(round(close*volume/1e6))` 백만원 근사
   (실측 오차 중앙 0.70%·p95 3.55%·p99 7.83%), `source='naver'`. 가격은 **수정주가**.
5. **저장**: `_insert_bars` → `_upsert(daily_bars, ..., on_conflict="nothing")` — 이미 있는 `(code, date)`(키움 실측)는 덮지 않는다.
   반환값은 실제 삽입 행 수(PG `rowcount` 누적, sqlite `INSERT OR IGNORE` rowcount).
6. **마커**: 다음 둘을 `done_codes` 로 모아 실행 끝에 한 번 `mark_checked(con, 'naver_bars', ...)`: (1) 본문은 왔는데 파싱 0행, (2) 삽입 0행(전부 기존 행과 겹침).
   본문이 빈 문자열(통신 실패)이면 찍지 않는다. `--dry-run` 이면 안 찍는다.
7. **출력**: `🔌 <마스킹 DSN> | 대상 N종목 | start=...`, 100종목마다 진행률·ETA, 끝에 `DONE codes=.. 데이터있음=.. 없음=.. 행=.. 기록=.. 완료표시=..`. exit 항상 0.

## 4. 함수별 상세

### `parse_sise(body, code)`
- 순수 함수. 위 3·4단계. `float()` 후 `int()` 라 `"141980.0"` 도 받는다. 정규식이 숫자 필드에 음수(`-?`)를 허용하지만 정규화가 0 이하를 종가로 바꾼다.
- 엣지: 빈 본문·HTML → `[]`. 거래량 필드가 소수면 정규식(`-?\d+`)이 안 맞아 행이 통째로 빠진다(원천은 정수).

### `fetch_sise(code, start, end, *, retries, timeout)`
- `URLError`(그 하위 `HTTPError` 포함)·`TimeoutError`·`OSError` 를 잡아 재시도, 끝내 `""`. 즉 **404·403·429 도 "통신 실패" 와 같은 `""`**.
- `end` 기본값은 `time.strftime("%Y%m%d")` — 컨테이너 UTC 날짜. 토 10:05 KST 실행이라 날짜는 같다.
- 디코딩 `utf-8`, `errors="ignore"`.

### `_delisted_codes(con, *, refetch)`
- SQL 을 모듈 상수로만 조립(`noqa: S608`). `refetch` 면 두 제외 조건을 뺀다.
- `--start` 를 바꿔도 이 함수의 `last_trade_date >= HISTORY_START` 필터는 상수 그대로다.
- `code NOT IN (SELECT DISTINCT code FROM daily_bars WHERE source='naver')` 는 매주 `daily_bars` 전체 스캔(압축 청크 포함).
- 지금 상장 코드(`stocks`)를 빼지 않는다 — `delisted_history` 는 뺀다.

### `_mark_checked(con, codes, today)`
- `storage.mark_checked(con, CHECKED_NAVER_BARS, ...)` 래퍼. `(code, source)` upsert, 커밋.

### `_insert_bars(con, records)`
- 위 5단계. `on_conflict="nothing"` 이유: 겹치는 날은 키움이 상장 중 받은 실측치.

### `main()`
- 대상 → 루프 → 마커 → `close` → `DONE`. 진행률 줄의 `데이터있음 = i - empty`.
- 예외: upsert 실패 시 rollback 후 재던짐(그때까지의 `done_codes` 는 마커가 안 찍힌다 — 안전한 쪽).

## 5. 불변식·규약

- **멱등**: DO NOTHING 삽입 + 마커. 재실행은 신규 폐지분만 조회.
- **기존 값 보존**: 키움 행을 절대 덮지 않는다. 그래서 같은 `daily_bars` 안에서 `source` 로 원천을 가린다.
- **NULL ≠ 0**: 거래대금은 원천이 안 주므로 근사(0 이 아니라 추정값) — `source='naver'` 가 그 표시다.
- **마커 의미**: `naver_bars` = "본문을 받았고 더 쌓을 게 없다". 통신 실패와 구분한다.
- **빈 응답(§5)**: 전체 0행이어도 exit 0 — 가드 없음(§6).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | 본문은 왔는데 파싱 0행이면 **영구 마커**를 찍고 exit 0 — siseJson 형식이 바뀌거나 200 짜리 에러/차단 페이지가 오면 그 주의 신규 폐지 종목이 조용히 영원히 빠진다. 전체 0행 가드도 없다(`listed_naver_ref`·`delisted_history` 에는 있다) | `main` 의 `if not rows: ... if body: done_codes.append(code)`, `DONE` 뒤 `return 0` | **신규**(AUDIT H-04 는 이 파일이 "빈 본문에 마커를 안 찍는다" 고만 적었다 — 빈 본문은 맞지만 파싱 0행은 찍는다). 수정: 대상이 있고 `rows_seen == 0` 이면 예외, 그리고 파싱 0행이 "정상 빈 배열(`[]` 머리만)" 인지 확인한 뒤에만 마커 |
| Low | HTTP 4xx(차단·429)도 `""` 라 "통신 실패" 로 세고 넘어간다 — 마커는 안 찍어 안전하지만, 전 종목 4xx 여도 exit 0 | `fetch_sise` 가 `HTTPError` 를 `URLError` 로 잡음 | 신규. 위 가드와 같이 해결 |
| Low | 지금 상장 코드를 대상에서 빼지 않는다 — 코드 재사용 종목이면 네이버가 현 회사의 이력을 주고, 키움 행이 없는 날짜(키움 결측일)가 `source='naver'` 로 상장 종목에 섞일 수 있다 | `_delisted_codes` 에 `stocks` 제외 없음; `krx_delisted.py.md` §6 의 코드 재사용 문제와 연결 | 신규. 운영 확인 남음: `SELECT count(*) FROM daily_bars b JOIN stocks s USING(code) WHERE b.source='naver'` |
| Low | `trade_value` 근사가 **수정주가 × 수정 거래량** 이라 분할·병합 전 구간에서 그날 실제 거래대금과 다르다(곱은 보존되는 경우가 많지만 무상증자·감자 비율에 따라 어긋난다) | `parse_sise` | 신규(문서화). 실측 오차(0.7% 중앙)는 상장 종목 겹침 구간 기준이다. ADV 하한용이라 영향 작음 |
| Info | `--start` 가 대상 필터에는 안 쓰인다 | `_delisted_codes` 가 `HISTORY_START` 상수 | 문서화 |

## 7. 테스트 커버리지

`tests/test_naver_delisted_bars.py`(14건): 파싱(전 행·컬럼 순서·거래대금 단위·거래량 0 유지·종가 ≤ 0 버림·정지일 정규화·필드별 폴백·
저가만 0·범위 확장·봉 일관성·빈/쓰레기 본문), 스키마·DO NOTHING 보존, 빈 응답 마커로 다음 실행 스킵, 실제 삽입 수 보고.

공백:
- `main()` 종료코드·전체 0행 시 동작.
- `fetch_sise` 의 4xx/재시도/`""` 경로.
- `_delisted_codes` 의 Postgres 정규식 분기(sqlite 만 테스트).
- 상장 코드 제외 여부.
