# collectors/listed_naver_ref.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 2016-09 이전 구간이 있는 **상장 종목**의 네이버 siseJson 수정주가(2007-11-01~2016-09-30)를 받아
  `daily_bars_listed_naver`(migration 037)에 둔다. `adjusted_v2.infer_events` 가 키움 수정주가(`daily_bars`, 2016-09~)가 없는
  구간에서 "수정주가 ÷ 원주가" 계단으로 빠진 기업행동 이벤트(거래정지 뒤 감자·병합 등)를 찾을 기준이다. 수익률 원천이 아니다.
- **호출자**: DAG·크론 없음. 수동 1회성 백필 CLI(2006~2016 이력 확장 작업). `adjusted_v2` 는 결과 표를 읽기만 한다.
- **운영 상태**: 수동 전용. 재실행 시 `backfill_markers(listed_naver_ref)` 로 이미 받은 코드를 건너뛴다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 |
|---|---|---|
| `--db` | `None` → `default_db_path()` | DSN 또는 sqlite 경로 |
| `--codes` | `""` | 쉼표 구분 코드. 비면 `target_codes(con)` |
| `--refetch` | off | `backfill_markers` 를 무시하고 다시 받는다 |
| `--sleep` | `0.15` | 종목 사이 대기(초) |

### 심볼

| 심볼 | 시그니처 |
|---|---|
| `START`, `END` | `"20071101"`, `"20160930"` — `daily_bars` 시작(2016-09-05)과 겹치게 |
| `TABLE` | `"daily_bars_listed_naver"` |
| `to_records` | `(body: str, code: str) -> list[tuple]` |
| `target_codes` | `(con) -> list[str]` |
| `collect` | `(con, codes, *, fetch=fetch_sise, sleep=0.15) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **대상**: `SELECT DISTINCT code FROM daily_bars_raw WHERE date < '2016-09-05'`(원주가에 2016-09 이전 행이 있는 코드) −
   `checked_codes(con, 'listed_naver_ref')`(재실행 시).
2. **입력**: `naver_delisted_bars.fetch_sise(code, start=START, end=END)` — `GET https://api.finance.naver.com/siseJson.naver?symbol=..&requestType=1&startTime=..&endTime=..&timeframe=day`,
   종목당 1요청(전 구간), 타임아웃 30초, 3회 재시도(1.5·3초 백오프), 실패면 `""`.
3. **파싱**: `naver_delisted_bars.parse_sise` — JS 배열 리터럴을 정규식으로, 종가 ≤ 0 행 버림, O/H/L 이 0 이하면 종가로(정지일 정규화, 키움 규약),
   H/L 을 종가 포함하도록 넓힘, `trade_value = round(close*volume/1e6)`(백만원 근사), `date = YYYY-MM-DD`.
4. **변환**: `to_records` 가 마지막 원소 `source='naver'` 를 `'naver_adj'` 로 바꾼다. 값은 **수정주가**(네이버 = 키움 수정주가와 같은 값).
5. **저장**: `_upsert(daily_bars_listed_naver, DAILY_BAR_COLUMNS + [source], pk=(code,date))` — Postgres `DO UPDATE`, sqlite `INSERT OR REPLACE`.
   응답을 받은 코드는(자료 유무 무관) 200종목마다·마지막에 `mark_checked(con, 'listed_naver_ref', done, today)`.
6. **출력**: 200종목마다 `[i/N] {stats} | x종목/s`, 끝에 `✅ 완료: {stats}`. `codes>0` 인데 `rows == 0 and with_data == 0` 이면
   `SystemExit("0행 — ...")`(exit 1). 그 외 0.

## 4. 함수별 상세

### `to_records(body, code)`
- `parse_sise` 결과의 각 튜플에서 마지막 `source` 를 떼고 `"naver_adj"` 를 붙인다. 컬럼 순서는 `DAILY_BAR_COLUMNS + source` 로 `parse_sise` 와 같다.

### `target_codes(con)`
- 위 SQL. `'2016-09-05'` 리터럴 비교 — Postgres `date` 와 sqlite TEXT 모두 동작.
- 지금 상장 여부를 보지 않는다 — `daily_bars_raw` 에 이력이 있으면 폐지 종목도 포함될 수 있다(원주가 표는 상장 종목 위주라 실질 영향 작음).

### `collect(con, codes, *, fetch, sleep)`
- 종목마다 `fetch` → 빈 본문이면 `failed`(마커 안 찍음 — 다음에 다시 받는다), 본문이 있으면 파싱해 `with_data`/`empty` 를 세고
  upsert 후 `done` 에 넣는다. 매 종목 뒤 `time.sleep(sleep)`.
- `today = time.strftime("%Y-%m-%d")` — 컨테이너 UTC 날짜(마커의 `checked_date` 는 기록용이라 영향 없음).
- 엣지: 본문은 왔지만 정규식이 하나도 안 맞으면(형식 변경·HTML 에러 페이지) `empty` 로 세고 **마커를 찍는다**(§6).

### `main()`
- 연결 → 코드 결정 → 마커 제외 → `collect` → 출력 → 가드. 가드는 `collect` 가 끝난 **뒤**라 마커는 이미 기록돼 있다.

## 5. 불변식·규약

- **멱등**: `(code, date)` upsert. `--refetch` 로 다시 받아도 같은 값이면 행 수 불변.
- **마커 의미**: `listed_naver_ref` = "이 코드를 네이버에 물어 응답 본문을 받았다(자료 유무 무관)". 네트워크 실패는 안 찍는다.
- **단위**: `trade_value` 백만원(근사, `daily_bars` 규약). 가격은 수정주가라 시총 계산에 쓰지 않는다(docs/schema.md).
- **빈 응답(§5)**: 전 종목 0행이면 예외 — 있다. 다만 마커를 찍은 뒤다.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | §5 가드가 **마커를 찍은 뒤**에 터진다 — siseJson 형식이 바뀌어 전 종목이 `empty` 면, 실행은 실패로 끝나지만 모든 대상 코드에 `listed_naver_ref` 마커가 남아 다음 실행이 0종목을 본다(`--refetch` 없이는 복구 안 됨) | `collect` 의 200종목·마지막 `mark_checked` → `main` 의 `SystemExit` 순서 | **신규**. 같은 구조가 `delisted_history` 에도 있다. 수정: 본문이 있는데 0행인 응답은 HTML/형식 이상 여부를 보고(예: `_ROW_RE` 가 아닌 `[` 머리 확인) 마커를 미루거나, 가드 메시지에 `--refetch` 안내를 넣는다 |
| Low | 부분 형식 변경(일부 종목만 0행)은 `empty` 로 마커가 찍혀 영구 누락된다 — 가드는 "전부 0" 일 때만 | `collect` | 신규. 1회성 백필이라 실행 로그의 `empty` 비율로 사람이 본다 |
| Info | `target_codes` 가 매 실행 `daily_bars_raw` 2016 이전 구간 DISTINCT 스캔 | `target_codes` | 수동 실행이라 문제 아님 |

## 7. 테스트 커버리지

`tests/test_listed_naver_ref.py`(2건): `collect` 가 `naver_adj` 행을 쓰고 응답 받은 코드만 마커(실패 코드는 안 찍음),
`adjusted_v2` 가 이 표로 정지 뒤 재개일 이벤트를 찾는 통합 테스트.

공백: `main()` 의 0행 가드·`--codes`·`--refetch` 경로, 본문은 있는데 파싱 0행인 경우의 마커 동작.
