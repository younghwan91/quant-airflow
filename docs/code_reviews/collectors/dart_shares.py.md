# `collectors/dart_shares.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

DART `stockTotqySttus`(주식의 총수 현황)에서 **발행주식총수**(`istc_totqy`, 유통주식수 아님)를 연도별로 받아
`shares_outstanding_history`(PK `(code, date)`, `source='dart'`)에 넣는다 — 시가총액 분모의 2016~2025 상장 종목 과거분과
폐지 종목 생애 전체. 호출·파싱·보고서 폴백(사업→3분기→반기→1분기)은 `krx-fundamentals-client` 의
`DartScraper.fetch_shares_outstanding` 이 하고, 이 파일은 연도별 조립·키 로테이션·대상 선정·단위 오류 차단·F1 보호·적재·원장 백필을 맡는다.
옆 표 `shares_original_filing`(039)에 "처음 공개된 날·그때 값"을 더하는 첫 공시 도장 경로(`--original`·`--apply-original`)도 여기 있다.

| 호출자 | 방식 | 인자 |
|---|---|---|
| `dags/weekly_delisted_stocks.py` `backfill_delisted_shares` | 토 10:05 KST 체인의 셋째, retries 1(20분) | `--db <DSN>`(폐지 종목 기본 모드), env `dart_env()` |
| `dags/monthly_listed_shares_backfill.py` `backfill_listed_shares` | 매월 1일 10:20 KST, `DEFAULT_TASK_KW` | `--listed --from-year 2016 --to-year 2025 --db <DSN>`, env `dart_env()` |
| 수동 | — | `--ledger`·`--apply-ledger`·`--original`·`--apply-original` 대량 백필 |

`collectors/data_checks.py` 의 `check_shares_canaries`·`check_shares_missing` 가 이 수집기의 산출을 매일 검사한다(013 마커 이름까지 같이 쓴다).

## 2. 인터페이스

### CLI (`main`)

| 인자 | 기본값 | 뜻 | DAG 값 |
|---|---|---|---|
| `--db` | None → 환경변수 `KR_QUANT_DB` → 없으면 로컬 sqlite | DSN·sqlite 경로 | DSN(명령줄) |
| `--limit` | 0(전체) | 앞 N종목(md5 셔플 순서) | — |
| `--sleep` | 0.15 | DART 호출 간 대기(초) | — |
| `--dry-run` | off | DB 에 쓰지 않음(대상 조회·`reference` 조회는 함) | — |
| `--refetch` | off | 옛 코드 단위 마커 무시(지우지 않음), 분기 폴백 행만 있는 해 재조회. 연도 마커(013)는 존중 | — |
| `--listed` | off | 상장 종목(`daily_bars.source <> 'naver'`) 과거분 | 월간: on |
| `--from-year` | `--listed` 2016, 아니면 0 | 시작 연도 | 월간: `2016` |
| `--to-year` | `--listed` 2025, 아니면 9999 | 끝 연도 | 월간: `2025` |
| `--ledger` | None | 조회 결과 JSONL(재개 — `no_value` 는 다시 본다) / `--original` 원장 | — |
| `--key-env` | None | 이 환경변수 키 하나만 사용(로테이션 없음) | — |
| `--apply-ledger` | None | 원장 → 표(`--dry-run` 이면 계획 표만) | — |
| `--expect-rows` | None | 넣을 행 수 단언 | — |
| `--expect-markers` | None | 찍을 연도 마커 수 단언 | — |
| `--original` | off | 늦은 도장 행의 원본 공시 원문을 읽어 원장에 | — |
| `--apply-original` | None | 첫 공시 원장 → `shares_original_filing` | — |
| `--max-calls` | 15000 | `--original` 키당 하루 호출 상한 | — |

분기: `--apply-ledger` → `apply_ledger`, `--apply-original` → `apply_originals`, `--original` → `fetch_originals`, 그 밖 → `_run`.

### 심볼

```python
F1_PROTECT_FROM = "2026-08-06"; NO_FILING_STATUS = "013"; N_REPORTS = 4; ORIGINAL_MAX_RATIO = 2.0
MAX_PLAUSIBLE_SHARES = 10_000_000_000; UNIT_ERROR_RATIO = 500
def year_marker(year) -> str                         # "dart_shares_013:<year>"
def f1_held_out(stlm: str, known: str) -> bool
@dataclass(frozen=True) class YearResult(year, status, point=None, statuses=())
async def shares_series(scrapers, keys, ticker, years, *, ki=None, sleep=0.15) -> list[YearResult]
def drop_unit_errors(series, reference=()) -> (keep, drop)
@dataclass class LedgerPlan(records, conflicts, held_out, unit_errors, markers, no_value)
def plan_ledger(rows, existing) -> LedgerPlan
def plan_report(plan, *, sample=30) -> str
def insert_new_rows(con, table, cols, records, *, value, expect) -> int
def apply_ledger(args) -> int
def period_of(day: str) -> str | None
def late_rows(main, disclosures, done) -> list[dict]
def original_value(parsed, target) -> (int | None, str)
def fetch_originals(args) -> int; def apply_originals(args) -> int; def main() -> int
```

비공개: `_dashed`, `_fetch_shares_with_rotation`, `_targets`, `_write`, `_ledger_line`, `_read_ledger`, `_run`, `_table_totals`, `_set_write_limits`.

## 3. 데이터 흐름 명세

### 3.1 정기 경로 (`_run`, DAG 두 개)

```
_run
 ├ keys = [env[--key-env]] | collect_keys()        (없으면 SystemExit)
 ├ con = connect(--db)
 ├ targets = _targets(con, listed, from, to, refetch)      ← 대상 먼저(대상 0 이면 corpCode 도 안 받는다, 2026-08-28 800 사고)
 │    traded  = SELECT code, 연도 FROM daily_bars WHERE source(<>|=)'naver' GROUP BY 1,2
 │    rows    = shares_outstanding_history 전체 (code, 연도 → 날짜들)
 │    done    = backfill_markers source LIKE 'dart_shares_013:%' → (code, year)
 │    legacy  = (refetch 아니면) backfill_markers source = 'dart_shares_listed' | 'dart_shares_delisted' → code
 │    대상 = traded 중 연도 범위 안, legacy·done 아님, 그 해 행 없음(refetch 면 -12-31 행 없는 해도) → md5(code) 순서
 ├ con.rollback()   (읽기 트랜잭션을 열어 둔 채 네트워크를 돌지 않는다 — 2026-10-14 사고)
 ├ (--ledger) 원장에 이미 row/no_filing 인 (code, year) 제외
 ├ 대상 0 → "대상 0건" exit 0
 └ 종목마다:
     shares_series(code, years)     ── 연도마다 _fetch_shares_with_rotation
        stockTotqySttus × 최대 4보고서(라이브러리 폴백), on_status 로 status 수집
        020 → 다음 키 / 전 키 소진 → DartQuotaExceededError → 루프 중단, exit 2
     series = row 인 점들 → reference(그 종목 기존 값) 와 drop_unit_errors → 버린 점 경고
     f1_held_out 점은 쓰지 않고 경고
     (dry-run 아님) _write(keep) ON CONFLICT DO NOTHING + no_filing 연도마다 mark_checked('dart_shares_013:<y>')
 DONE targets=…종목 {tally} 기록=…행 → exit 0 | 2
```

호출 수: (종목, 연도)당 1~4콜(사업보고서가 있으면 1). 상장 백필 ≈ 2,595종목 × ~9.5콜(모듈 docstring 실측). 정상 상태 대상 0 → 0콜.

### 3.2 변환·규약

| 항목 | 규칙 |
|---|---|
| `shares_outstanding` | 라이브러리의 `istc_totqy`(발행주식총수). 0·None 이면 값 없음 |
| `date` | 응답 `stlm_dt`(기준일) `YYYYMMDD` → `YYYY-MM-DD`(`_dashed`) — 기존 키움/KRX 행과 문자열 as-of 비교가 섞이지 않게 |
| `knowledge_date` | `rcept_no` 앞 8자리(접수일) → `YYYY-MM-DD`. **마지막 정정본** 접수번호라 늦을 수 있다 → 첫 공시 도장(§3.4) |
| `source` | `'dart'` |
| 기준일·접수일이 비면 | `no_value`(PIT 에 못 쓴다) |
| 단위 오류 | `drop_unit_errors` — 1e10 초과이거나, 같은 종목 값(이번 시계열 + DB 기존 값)의 중앙값 × 500 이상이고 1,000 의 배수 → 버림(나눠 "고치지" 않는다, migration 022) |
| F1 보호 | `stlm < 2026-01-01` 이고 `knowledge ≥ 2026-08-06` → 쓰지 않음(swing-it F1 전진 팔 사전등록 보호) |

### 3.3 마커 규칙

- `dart_shares_013:<연도>`(`year_marker`) — 그 해 4보고서 **모두** status 013 일 때만. 파싱 실패·통신 오류·매핑 없음·일한도는 마커 없음 → 다음 실행이 다시 본다.
- 옛 코드 단위 마커 `dart_shares_listed`·`dart_shares_delisted` 는 지우지 않고 기본 실행이 존중, `--refetch` 가 무시.
- `mark_checked` 는 `(code, source)` 키 upsert 라 같은 마커의 `checked_date` 만 갱신된다.

### 3.4 원장·첫 공시 경로 (수동)

```
조회(--ledger L --dry-run)      : _run 과 같고, 결과를 L.jsonl 에 (code, year, status, shares, date, knowledge_date, statuses)
계획(--apply-ledger L --dry-run): plan_ledger(L, 표 전체) → plan_report (연도별 new_rows·no_filing·no_value·conflict·f1_held_out·unit_error, 표본 30)
적재(--apply-ledger L --expect-rows N --expect-markers M)
                                : 마커 수 단언 → _set_write_limits(statement_timeout 600s, lock_timeout 30s)
                                  → insert_new_rows(한 트랜잭션, 행 수·합계 단언) → 연도 마커
첫 공시 조회(--original --ledger O --key-env K)
   late_rows(본표 dart 행, earnings_disclosures periodic, 옆 표 기존) — knowledge_date > 원본 rcept_dt 인 행
   → Dart.document(원본 rcept_no)(dart_doc_run 캐시·예산) → dart_doc.extract_shares → original_value
   → O.jsonl 에 {…, shares_original, why}
첫 공시 적재(--apply-original O --expect-rows N)
   → insert_new_rows(shares_original_filing, (code, date, shares_original, first_public_date, rcept_no))
```

### 3.5 출력·종료 코드

| 경로 | 종료 코드 |
|---|---|
| `_run` | 0 정상·대상 0, **2** 전 키 일한도(지금까지 받은 종목은 기록됨, 마커 없음). Airflow 에선 비0 = 태스크 실패 → 재시도 |
| `apply_ledger`·`apply_originals` | 0, 단언 실패는 `SystemExit(문자열)`(1) 또는 `AssertionError`(롤백) |
| `fetch_originals` | 0, `DartQuota`·`DartBudget` 이면 2 |

## 4. 함수별 상세

### `_dashed(yyyymmdd)`
8자리 숫자면 대시를 넣고, 아니면(이미 대시·빈 문자열) 그대로.

### `year_marker(year)`, `f1_held_out(stlm, known)`
순수 함수. 문자열 비교라 둘 다 `YYYY-MM-DD` 여야 한다.

### `YearResult`
`status`: `row`(점 있음)·`no_filing`(4보고서 모두 013)·`no_value`(그 밖). `statuses` 는 라이브러리가 `on_status` 로 넘긴 status 들.

### `_fetch_shares_with_rotation(scrapers, keys, ki, ticker, year)`
`fetch_shares_outstanding(ticker, year, on_status=…)`. 020 → `ki` 증가 후 재시도, 마지막 키면 **예외 재발생**(None 반환 아님 — 한도 소진이 "자료 없음" 마커가 되던 사고). 
결과가 없거나 `shares_outstanding` 가 0/None 이면 statuses 가 정확히 4개이고 전부 013 일 때만 `no_filing`. 기준일·접수일이 비면 `no_value`.
엣지: 라이브러리가 사업보고서에서 값을 찾아 1콜로 끝나면 statuses 는 1개다 — `no_filing` 판정은 값이 없을 때만 의미가 있어 문제없다.

### `shares_series(scrapers, keys, ticker, years, *, ki, sleep)`
연도마다 위 함수 + `sleep`. `ki` 는 종목 루프 전체가 공유해야 한다(docstring). 예외는 그대로 올린다 — 그 종목의 앞 연도 결과는 버려진다(§6 S-2).

### `drop_unit_errors(series, reference=())`
`pool` = 이번 점 값 + `reference`, 중앙값 = 정렬 후 `len//2` 번째(상위 중앙값). 1e10 초과 또는 (중앙값 > 0 이고 1,000 의 배수이고 중앙값 × 500 이상)이면 버림.
엣지: 모든 점이 같은 배수로 틀리고 reference 가 없으면 중앙값도 부풀어 비율 검사가 안 걸린다(§6 S-1). `reference` 의 0·None 은 호출부가 뺀다.

### `_targets(con, *, listed, from_year, to_year, refetch)`
§3.1. `?` 자리표시자를 `storage.fetchall` 이 Postgres 에선 `%s` 로 바꾼다(`LIKE` 패턴의 `%` 는 파라미터 안이라 안전).
`shares_outstanding_history` **전체**와 `daily_bars` 의 (code, 연도) 집계를 매번 메모리로 읽는다(§6 S-3). 반환 순서는 `md5(code)` — 코드순 + `--limit` 이 시대 표본추출이 되던 사고(2026-08-27) 방지.

### `_write(con, records)`
`storage._upsert(..., on_conflict="nothing")` — 기존 행(키움·KRX·이전 dart)은 보존. 반환 = 실제 삽입 수. 커밋한다.

### `_ledger_line(code, r)` / `_read_ledger(path)`
JSONL 한 줄 / `dart_doc_run.read_jsonl`(잘린 마지막 줄은 버리고 파일도 거기까지 자른다 — `repair=True` 기본).

### `_run(args)` — §3.1.
`today = time.strftime("%Y-%m-%d")`(컨테이너 UTC; 10:05·10:20 KST 실행이라 날짜 같음). 50종목마다 진행 줄(ETA). `finally` 에서 원장·스크레이퍼 정리, `con.close()` 는 `finally` 밖(예외 시 안 닫힘 — 프로세스 종료로 정리).

### `LedgerPlan`, `plan_ledger(rows, existing)`
같은 (code, year)는 원장 뒤 줄이 이긴다. `row` → 종목별 시계열, `no_filing` → 마커, 그 밖 → `no_value`. 종목마다 `drop_unit_errors`(DB 기존 값 reference) →
이미 있는 (code, date)(어느 source 든)·이번에 같은 date 중복 → `conflicts`(쓰지 않음), F1 보호 → `held_out`, 나머지 → `records`.
**기존 행은 어떤 경우에도 건드리지 않는다.**

### `plan_report(plan, *, sample)`
연도 × {new_rows, no_filing, no_value, conflict, f1_held_out, unit_error} 표 + 합계 + md5 표본 + 보호·단위 오류 전체 목록. 사람이 `--expect-*` 를 정하는 근거.

### `_table_totals(con, table, value)` / `insert_new_rows(con, table, cols, records, *, value, expect)`
`len(records) == expect` 먼저 단언(아니면 아무것도 안 씀). 한 트랜잭션에서 삽입 전후 `count(*)`·`sum(value)` 를 재고, 삽입 수·행 증가·합계 증가가
모두 `expect`·`Σrecords.value` 와 같아야 커밋 — 아니면 롤백 후 `AssertionError`. Postgres 는 `execute_values`(500행 페이지) `ON CONFLICT (code, date) DO NOTHING`,
sqlite 는 `INSERT OR IGNORE`. CLAUDE.md §1 의 "BEGIN → 단언 → COMMIT" 규약의 코드판이다.
엣지: `_table_totals` 는 표 전체를 센다 — 같은 시간 다른 writer(주간 키움 `listed_shares`)가 같은 표에 쓰면 거짓 실패한다(안전한 쪽).

### `_set_write_limits(con)`
Postgres 세션에 `statement_timeout=600s`, `lock_timeout=30s`.

### `apply_ledger(args)`
§3.4. `--expect-rows`·`--expect-markers` 둘 다 필수. 마커 수 단언 → 행 삽입(커밋) → 연도 마커(별도 커밋). 행 삽입 뒤 마커 단계에서 죽으면 행만 남는다(다음 `--apply-ledger` 의 계획에서 그 행들은 `conflicts` 로 빠진다 — 마커만 다시 찍으려면 `--expect-rows 0`).

### `period_of(day)`
`YYYY-MM-DD` → 분기말 달이면 `YYYYQn`, 아니면 None(비12월 결산 기준일은 `earnings_disclosures` 에 없다).

### `late_rows(main, disclosures, done)`
본표 dart 행 중 같은 (code, period) 의 periodic 원본 `rcept_dt` 가 `knowledge_date` 보다 **이른** 것, 옆 표에 아직 없고, 원본 접수일 기준으로도 F1 보호 대상이 아닌 것. md5 순서.

### `original_value(parsed, target)`
원문 파싱(`dart_doc.Shares`) → 보통주 값. 없거나 ≤0 → `no_table`, 정정본 값 대비 0.5~2배 밖 → `ratio_outlier`,
값이 다른데 기준일을 모르면 `asof_unknown`, 기준일이 다르면 `asof_mismatch`, 아니면 `ok`. 값이 같으면 기준일 검사를 건너뛴다(그 값이 원본에도 있었다).
"보통주" 와 "발행주식총수(정정본 `istc_totqy`)" 를 비교한다 — 우선주가 있는 회사는 원본 보통주 값이 정정본 총수와 달라 `asof_*` 로 빠질 수 있다(보수적).

### `fetch_originals(args)` (`pragma: no cover`)
§3.4. 원장의 `transient` 가 아닌 행은 건너뛴다(재개). 한 건 파싱 예외는 `parse_error:<종류>` 로 남기고 계속. 200건마다 진행 줄.

### `apply_originals(args)`
원장 → 옆 표에 없는 (code, date) 중 `shares_original` 이 있는 것만. 값이 정정본과 다른 건수를 찍는다. `--expect-rows` 필수.

### `main()`
§2. `args.db` 가 없으면 `KR_QUANT_DB` 를 쓴다(명령줄 DSN 회피 — data_checks 와 같은 이유; DAG 는 `--db` 로 넘기지만 `run_collector` 가 `env:KR_QUANT_DB` 센티널로 바꾼다, M-03 #58).

## 5. 불변식·규약

- **추가만 한다**: 모든 쓰기가 `DO NOTHING`/`INSERT OR IGNORE` 이거나 단언 트랜잭션. 기존 행(키움·KRX) 값은 바뀌지 않는다.
- **point-in-time**: `date` = 기준일, `knowledge_date` = 정정본 접수일(늦음) — 처음 공개된 날은 옆 표. 읽는 쪽은 두 표를 합쳐 as-of(`docs/schema.md`).
- **NULL ≠ 0 / 틀린 값보다 없는 값**: 값 0·None → 저장 안 함. 단위 오류는 버린다. 원문 대조가 애매하면 건너뛴다.
- **재개 단위 (종목, 연도)**. 마커는 013 뿐. 일한도는 exit 2 로 멈추고 받은 것은 남긴다(빈 결과로 넘기지 않는다).
- **DART 일한도**: `collect_keys` 로테이션(정기), `--key-env` 단일 키 + `--max-calls`(첫 공시 경로, `dart_doc_run.Dart` 의 키별·일별 계수 파일).
- **F1 보호**: 사전등록 모의매매(SIM_FROM 2026-08-06) 뒤 접수된 2025 이전 기준일 값은 쓰지 않는다.

## 6. 발견 사항

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| M-03 관련 | Info | DAG → `--db` | **해결(#58)**: DAG 파일은 그대로, `run_collector` 가 argv 의 DSN 을 `env:KR_QUANT_DB` 로 바꾸고 `storage.connect` 가 푼다. |
| ARCH 확인 필요 | Info | `collect_keys` | `DART_KEY_ENV_VARS` 는 `_4` 까지, `airflow-init` 시딩은 `_3` 까지(ARCHITECTURE §6). 운영 DAG 의 로테이션 키는 최대 3개. |
| S-1 (신규) | Low | `drop_unit_errors` | 중앙값 기반이라 **모든 점이 같은 배수로 틀리고 reference 가 없으면** 비율 검사가 통과한다(1e10 상한만 남는다). 폐지 종목처럼 DB 에 키움 값이 없는 종목에서 매년 천 주 단위로 낸 회사는 ×1,000 값이 1e10 미만이면 그대로 들어간다. 원천 오류라 검출 근거가 없을 수 있으나, 시세(`daily_bars` 종가 × 주식수 = 시총) 상한 같은 보조 판정이 없다. |
| S-2 (신규) | Info | `shares_series`, `_run` | 전 키 소진 예외가 종목 중간 연도에서 나면 그 종목의 앞 연도 결과(이미 쓴 콜)가 버려진다 — 다음 실행이 같은 연도를 다시 부른다. 정확성 문제는 아니고 콜 낭비(종목당 최대 연도 수 × 4콜). |
| S-3 (신규) | Info | `_targets` | `shares_outstanding_history` 전 행과 `daily_bars` 전 기간 (code, 연도) 집계를 실행마다 읽는다. 주간·월간 DAG 라 감당되나, 정상 상태(대상 0)에서도 같은 비용을 낸다. `NOT EXISTS` 로 DB 쪽에서 거르면 된다. |
| S-4 (신규) | Info | `original_value` | 원문 **보통주**를 정정본 **발행주식총수**(보통+우선)와 비교한다 — 우선주가 있는 회사는 값이 달라 기준일 검사로 넘어가고, 기준일이 같으면 보통주만의 값이 `shares_original` 로 들어간다. 옆 표를 본표와 합쳐 as-of 할 때 같은 날짜 두 값의 정의(보통주 vs 총수)가 다를 수 있다. 확인 필요: 라이브러리 `istc_totqy` 가 보통주 행만인지(모듈 docstring 의 2026-11-02 파서 수정은 "보통주" 라벨 행을 고른다고 적는다 — 그렇다면 정의가 같아 문제없다). |

## 7. 테스트 커버리지

`tests/test_dart_shares.py`:

| 테스트 | 덮는 것 |
|---|---|
| `test_dashed_*` | `_dashed` |
| `test_series_covers_every_year_of_the_trading_life`·`test_series_dates_are_dashed_…` | `shares_series` 연도별·대시 |
| `test_year_is_no_filing_only_when_all_four_reports_say_013` | 013 판정 |
| `test_shares_series_rotates_…`·`test_shares_series_key_index_is_shared_…`·`test_quota_exhausted_raises_not_empty` | 로테이션·`ki` 공유·소진 예외 |
| `test_targets_*` (5개) | (종목, 연도) 재개 단위·연도 마커·옛 마커·refetch·md5 순서 |
| `test_write_preserves_existing_rows`·`test_codes_with_no_dart_data_get_marked`·`test_markers_are_per_source_not_per_column` | `_write`·마커 |
| `test_drop_unit_errors_*` | ×1,000·×1e6·단일 점 reference·1e10 상한 |
| `test_f1_held_out`·`test_f1_protect_from_matches_prereg_sim_from` | F1 보호·문턱값 |
| `test_plan_ledger_*` | 새 키만·단위 오류 가드 |
| `test_insert_new_rows_asserts_and_rolls_back_on_conflict` | 단언·롤백 |
| `test_period_of_only_quarter_ends`·`test_late_rows_only_stamped_after_original`·`test_original_value_skips_rather_than_guesses` | 첫 공시 판정 |
| `test_apply_originals_additive_with_expect` | `apply_originals` |

빈 곳: `_run` 전체(대상 0 조기 종료, exit 2, dry-run 에서 쓰지 않음, 원장 재개 필터), `apply_ledger`(마커 단언·마커 단계), `plan_report` 형식,
`fetch_originals`(네트워크 — `pragma: no cover`), S-1 의 "전 점 같은 배수" 사례.
