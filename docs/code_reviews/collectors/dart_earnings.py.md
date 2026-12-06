# `collectors/dart_earnings.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

DART 주요계정 API(`fnlttSinglAcnt`·`fnlttMultiAcnt`)에서 분기 당기순이익·매출·영업이익과 각각의 전년 동기 값을 받아
`earnings` 표(PK `(code, period, knowledge_date)`)에 쌓는 수집기다. 호출·파싱은 `krx-fundamentals-client` 의
`DartScraper` 가 하고, 이 파일은 키 로테이션·대상 선정·가용일(`avail_date`)·`knowledge_date` 도장·적재·실패 판정을 맡는다.
정정공시 재조회(`--corrections-days`)와 단위 오류 차단(`_known_bad`)도 여기 있다.

| 호출자 | 방식 | 인자 |
|---|---|---|
| `dags/daily_earnings.py` `collect_earnings` | 평일 16:00 KST, `DEFAULT_TASK_KW`(retries 1, 10분) | `--db-table --multi-batch --all-codes --recent-quarters 2 --corrections-days 45 --db <DSN>`, env `dart_env()` |
| `dags/earnings_backfill.py` `collect_earnings_backfill` | 일 10:00 KST, retries 2(30분) | `--db-table --multi-batch --all-codes --from-year 2016 --knowledge-date avail --db <DSN>`, env `dart_env()` |
| `collectors/dart_filing_dates.py` | import | `collect_keys` |
| `collectors/dart_shares.py` | import(`_run` 안) | `collect_keys` |

`earnings` 의 읽는 쪽은 swing-it(PEAD 등) — `knowledge_date <= asof` 로 as-of 조회한다.

## 2. 인터페이스

### CLI (`main`)

| 인자 | 기본값 | 뜻 | daily_earnings | earnings_backfill |
|---|---|---|---|---|
| `--out` | None | CSV 경로(`--db-table` 없을 때 필수). 있으면 이어 쓰기 | — | — |
| `--top-n` | 800 | 유동성 상위 N(최근 90일 평균 `trade_value`) | — | — |
| `--from-year` | 2018 | 전체 이력 모드 시작 연도 | — | `2016` |
| `--to-year` | 실행 시점 올해 | 전체 이력 모드 끝 연도 | — | — |
| `--db` | None → `storage.default_db_path()`(sqlite) | DSN 또는 sqlite 경로 | DSN | DSN |
| `--sleep` | 0.25 | 호출 간 대기(초) | — | — |
| `--db-table` | off | CSV 대신 `earnings` upsert | on | on |
| `--all-codes` | off | `daily_bars` 전 종목(`universe_query(all_codes=True)`) | on | on |
| `--knowledge-date` | `today` | `today`·`avail` — 새 행의 `knowledge_date` | `today` | `avail` |
| `--recent-quarters` | None | 가용일이 지난 최근 N분기만(`_recent_quarters`) | `2` | — |
| `--multi-batch` | off | `fnlttMultiAcnt` 100종목 묶음(`--db-table` 필수) | on | on |
| `--corrections-days` | None | 최근 N일 정정 정기보고서의 (종목, 분기) 재조회(`--db-table` 전용) | `45` | — |

인자 검증(`main`): `--db-table` 도 `--out` 도 없으면 오류, `--multi-batch` 는 `--db-table` 필수,
`--corrections-days` 와 `--knowledge-date avail` 은 함께 못 쓴다(정정값에 원 공시 가용일을 찍으면 lookahead).
DART 키가 하나도 없으면 `SystemExit("환경변수 DART_API_KEY 필요")`.

### 공개·모듈 심볼

```python
QUARTER_REPORT_TYPE: dict[int, ReportType]   # 1→Q1, 2→HALF, 3→Q3, 4→ANNUAL
QUARTER_END = {1: "0331", 2: "0630", 3: "0930", 4: "1231"}
MULTI_BATCH_SIZE = 100
QUARTER_LAG_DAYS = 45; ANNUAL_LAG_DAYS = 90
SCALE_SHIFT_FROM: dict[str, str]             # {"008700": "2019Q1", "241560": "2023Q4"}
def yoy_growth(netinc, prior) -> float | None
def collect_keys() -> list[str]
async def collect_all_financials_batched(scrapers, keys, corp_map, periods, *, sleep=0.25,
    batch_size=100, done_periods=None, refetch=None, today=None, knowledge_date="today",
    failures=None, filed_dates=None) -> list[tuple]   # (code, period, avail, kd, ni, nip, rev, revp, oi, oip)
def main() -> int
```

비공개: `_available_date`, `_statement_to_tuple`, `_has_figures`, `_load_corp_map_with_rotation`, `_fetch_with_rotation`,
`_fetch_multi_with_rotation`, `_REPORT_KIND_QUARTERS`·`_CORRECTED_REPORT_RE`·`_corrected_period`, `_corrected_filings`,
`_write_row_csv`, `_write_row_db`, `_known_bad`, `_filed_dates`, `_recent_quarters`, `_universe_query`, `_period_placeholders`, `_run`.

## 3. 데이터 흐름 명세

```
main ─ 인자 검증 ─ collect_keys() ─ connect(--db) ─ universe_query → codes
     │            periods = _recent_quarters(N) | [(y,q) for y in from..to, q in 1..4]
     │            today = datetime.now() "YYYYMMDD"  (컨테이너 시계 — C-01 참고)
     └ asyncio.run(_run)
_run ─ scrapers = {key: DartScraper(key)}
     ├ done_periods = SELECT DISTINCT code, period FROM earnings WHERE period IN (...)   (--db-table)
     │                ∪ _known_bad(con, periods)
     ├ filed_dates = SELECT code, period, rcept_dt FROM earnings_disclosures WHERE kind='periodic'   (--db-table + avail)
     ├ refetch = _corrected_filings(list.json, pblntf_ty=A, 최근 N일)   (--corrections-days)
     │  done_periods -= refetch
     ├ corp = _load_corp_map_with_rotation (corpCode.xml, 빈 매핑 = 예외)
     ├ [multi-batch] collect_all_financials_batched → upsert_earnings → exit 0|1
     └ [per-company] 종목×분기 _fetch_with_rotation → _write_row_db | _write_row_csv → exit 0|1
```

### 3.1 입력 — DART 엔드포인트와 호출 수

| 단계 | 엔드포인트 | 파라미터 | 호출 수 |
|---|---|---|---|
| corp 매핑 | `corpCode.xml`(라이브러리 `load_corp_codes`) | 키 | 키마다 최대 1(빈 응답·020 이면 다음 키) |
| 정정 목록 | `list.json` | `bgn_de`=today−N일, `end_de`=today, `pblntf_ty=A`, `page_count=100` | 페이지 수(성수기 ~30) |
| 묶음 재무 | `fnlttMultiAcnt`(라이브러리 `fetch_financials_batch`) | 종목 ≤100, 연도, `reprt_code` | ⌈미수집 종목/100⌉ × 분기 수 |
| 단건 재무 | `fnlttSinglAcnt`(라이브러리 `fetch_financials`) | 종목, 연도, `reprt_code` | 미수집 (종목, 분기) 수 |

`reprt_code` 대응: Q1=1분기보고서, Q2=반기보고서(누적), Q3=3분기보고서, Q4=사업보고서(`QUARTER_REPORT_TYPE`).
값의 기간 의미(Q2 가 3개월인지 누적인지 등)는 라이브러리 `_parse_financial_rows` 가 정한다 — 이 파일은 건드리지 않는다.

**키 로테이션**: 키 목록은 `collect_keys()` = `config.DART_KEY_ENV_VARS`(`DART_API_KEY`, `_2`, `_3`, `_4`) 중 값 있는 것, 그 순서.
키당 일 20,000콜. `DartQuotaExceededError`(status 020)면 다음 키. 현재 키 인덱스 `ki` 는 1칸 리스트로 한 실행 안에서 공유한다
(소진 키로 돌아가지 않는다). 단, `_corrected_filings` 는 `_run` 에서 별도 `[0]` 으로 시작한다(§6 N-4).
Airflow 쪽은 `airflow-init` 이 `_3` 까지만 Variable 을 시딩한다(ARCHITECTURE "확인 필요") — `_4` 는 운영에서 비어 있을 수 있다.

### 3.2 파싱·변환

- `_statement_to_tuple`: `FinancialStatement` → `(net_income, net_income_prior, revenue, revenue_prior, operating_income, operating_income_prior)`.
  `None` 이면 6개 전부 `None`. 단위는 라이브러리 출력 그대로(원). 이 파일은 단위를 바꾸지 않는다.
- 기간 규약: `period = f"{year}Q{q}"`(`'2026Q2'`), 달력 분기. 비12월 결산사는 라이브러리가 회계분기를 그대로 돌려준다
  (`dart_doc.py` 모듈 docstring 의 실측 — `earnings` 에는 비12월 결산사가 회계분기로 들어 있다).
- `avail_date` = `_available_date(분기말, is_annual=(q==4))` = 분기말 +45일, 연간 +90일, `"YYYYMMDD"` 문자열. 법정 마감 근사이지
  실제 접수일이 아니다(실제 접수일은 `earnings_disclosures`).
- `avail > today` 인 분기는 건너뛴다(아직 가용 전).
- NULL 규약: 6개 값 중 하나라도 있으면 저장(`_has_figures`), 순이익만 없으면 `netinc` NULL 로 남긴다(총포괄손익 등으로 대체하지 않는다).
  전부 `None`(013 미제출·실패)이면 버린다.

### 3.3 저장 — `earnings`

| 열 | 값 |
|---|---|
| `code` | 6자리 종목코드 |
| `period` | `YYYYQn` |
| `avail_date` | `YYYYMMDD` 문자열(Postgres `DATE` 로 캐스팅) |
| `knowledge_date` | multi-batch: `--knowledge-date avail` 이면 `max(avail, earnings_disclosures periodic 접수일)`(접수일 행이 없으면 `avail`, M-01), 아니면 `today`. per-company: 항상 `today`(§6 N-1) |
| `netinc`·`netinc_prior`·`revenue`·`revenue_prior`·`op_income`·`op_income_prior` | `DOUBLE PRECISION`, NULL 허용 |

적재는 `storage.upsert_earnings`: 이번 레코드의 분기들에 대해 `(code, period)` 마다 최신 `knowledge_date` 행의 6개 값을 읽고
(`_latest_earnings`), 값 튜플이 다른 레코드만 `_upsert(... pk_cols=(code, period, knowledge_date), on_conflict="update")`.
- 같은 값 재조회 → 쓰지 않음(버전 폭증 방지). 반환값 `written` = 바뀐 행 수.
- 값이 바뀐 정정 → `knowledge_date=today` 새 행(point-in-time 이력).
- 같은 날 두 번 돌아 값이 또 바뀌면 같은 PK 라 `DO UPDATE`(그날 판이 덮인다).
- `avail_date` 는 비교에서 뺀다(Postgres date vs 수집기 문자열 — 항상 다름으로 보이던 사고, `storage._EARNINGS_VALUE_COLS` 주석).

CSV 모드(`--out`, per-company): 열 `code, period, avail, netinc, prior, yoy, rev, revp, oi, oip`(`_write_row_csv`, 앞 6열은 옛 스키마).

### 3.4 출력 — stdout·종료 코드

| 줄 | 뜻 |
|---|---|
| `정정공시 N건 재조회 (최근 D일, 이미 수집분 M건)` | `_corrected_filings` 결과 |
| `corp_map … \| universe … \| keys … \| already done …` | 시작 요약 |
| `[YYYYQn] 누적 rows=…` | 분기마다(multi-batch) |
| `DONE rows=R written=W (multi-batch)` | 받은 행·실제 쓴 행 |
| `❌ DART 배치 N건 실패 (status=…)` (stderr) | 실패 → exit 1 |
| `DART 키 일한도(020) 도달 → 키k로 로테이션 (…)` | 로테이션 |

종료 코드: multi-batch 는 배치 실패(013 외 status·전 키 020) 또는 정정 목록 실패가 하나라도 있으면 **1**(받은 행은 이미 upsert 한 뒤),
아니면 0. per-company 는 정정 목록 실패만 1. corp 매핑이 모든 키에서 비면 `RuntimeError`(비0). 키 없음은 `SystemExit`(문자열 → 1).

## 4. 함수별 상세

### `_available_date(period_end, *, is_annual) -> pd.Timestamp`
분기말 + 45일(연간 90일). kr-quant `available_date` 의 인라인 복제. 입력은 `"YYYY-MM-DD"` 또는 Timestamp. 부작용 없음.

### `yoy_growth(netinc, prior) -> float | None`
`(netinc − prior)/|prior|`. `netinc is None` 또는 `prior ∈ {None, 0}` 이면 None. CSV 경로에서만 쓴다(DB 엔 저장하지 않음).

### `_statement_to_tuple(stmt)`
위 §3.2. `None` → 6-튜플 None.

### `_has_figures(values) -> bool`
하나라도 non-None 이면 True. 2026-09-15 실측(IS 에 당기순이익 계정이 없는 회사) 뒤 기준이 `net_income is not None` 에서 바뀌었다.

### `collect_keys() -> list[str]`
`DART_KEY_ENV_VARS` 순서로 값 있는 환경변수만. 빈 문자열은 뺀다. 키 값은 찍지 않는다.

### `_load_corp_map_with_rotation(scrapers, keys) -> dict[str, str]`
키 순서대로 `load_corp_codes()`. 020 이면 다음 키, 빈 dict 면 경고 찍고 다음 키, 첫 비지 않은 매핑을 돌려준다.
모든 키가 020 이면 마지막 `DartQuotaExceededError` 재발생, 020 없이 전부 비면 `RuntimeError`(be0bf6d — §5 빈 응답=실패).
엣지: 020 과 빈 응답이 섞이면 020 쪽 예외가 올라간다(`last` 가 있으므로).

### `_fetch_with_rotation(scrapers, keys, ki, ticker, year, quarter)`
단건 `fetch_financials`. 020 이면 `ki[0] += 1` 후 재시도, 마지막 키에서 020 이면 **6-None 반환**(예외 아님). 라이브러리가 그 밖의
오류를 어떻게 다루는지(삼키는지)는 라이브러리 몫 — 이 함수는 status 를 보지 않는다. per-company 경로 전용(§6 N-2).

### `_fetch_multi_with_rotation(...) -> (dict[ticker → 6-tuple], failure | None)`
`fetch_financials_batch(tickers, year, report_type, on_status=…)`. `on_status` 콜백이 013 이 아닌 status 를 모은다 — 013(그 분기
미제출)은 정상, 010/100/800/900 등은 실패. 020 예외 시 다음 키로, statuses 초기화 후 재시도. 마지막 키에서 020 이면
`result = {t: None}`, `statuses=["020"]`. 반환 실패 사유는 첫 status 하나. 엣지: 라이브러리가 `tickers` 일부를 결과 dict 에서 빼면
호출부 `result[sc]` 가 `KeyError` — 라이브러리가 모든 티커 키를 채운다는 계약에 기댄다.

### `_REPORT_KIND_QUARTERS`, `_CORRECTED_REPORT_RE`, `_corrected_period(report_nm)`
`"[기재정정]반기보고서 (2026.06)"` → `"2026Q2"`. 정규식은 `^\[…정정\]` 접두가 있어야 맞는다 — 원본·`[첨부추가]` 는 None.
기준월이 종류와 안 맞으면(3·6월 결산사) None.

### `_corrected_filings(scrapers, keys, ki, periods, *, days, today) -> (set[(code, period)], failure | None)`
`list.json`(정기공시 A) 페이지를 돌며 정정 보고서의 `(stock_code, period)` 중 `periods` 안의 것을 모은다.
status 013 → (지금까지, None), 020 → 다음 키(마지막이면 (지금까지, "020")), 000 이 아니면 (지금까지, status).
`resp.json()` 을 바로 부른다 — JSON 이 아닌 본문이면 예외가 그대로 올라가 태스크 실패(재시도 대상). HTTP 상태는 보지 않는다.
`stock_code` 가 빈 비상장 법인은 버린다.

### `collect_all_financials_batched(...)`
분기마다: 가용일 전이면 건너뜀 → `pending` = `corp_map` 종목 중 `(code, period) ∉ done_periods − refetch` →
100개씩 `_fetch_multi_with_rotation` → 실패면 `failures.append((period, status))` → 값 있는 종목만 행 생성 → `sleep`.
`knowledge_date` 는 `avail`(모드 avail) 또는 `today`. 반환은 행 리스트(적재는 호출부). 부작용: `failures` 리스트 변경, stdout.
엣지: `today` 생략 시 `datetime.now()`. 모든 키 소진 뒤에도 남은 배치마다 소진 키로 한 번씩 더 호출한다(§6 N-6).

### `_write_row_csv(w, …)` / `_write_row_db(con, …)`
CSV 한 줄(빈 값은 `""`) / `upsert_earnings` 에 1행. per-company 경로 전용 — DB 경로는 행마다 `_latest_earnings` 조회 + 커밋.

### `SCALE_SHIFT_FROM`, `_known_bad(con, periods) -> set[(code, period)]`
다시 넣으면 안 되는 쌍: `SCALE_SHIFT_FROM` 종목의 시작 분기 이후 전부 + Postgres 에선 `legacy.earnings_unit_errors`·
`legacy.earnings_scale_shift` 의 쌍(023·025). 표가 없으면(그 마이그레이션 전) 예외를 삼키고 `rollback`. sqlite 는 상수만.

### `_recent_quarters(n, today=None) -> list[(year, q)]`
현재 분기부터 거꾸로, 가용일이 `today` 이하인 분기만 n 개. 예전 정의(현재 분기부터 그냥 n개)가 연 두 번 `rows=0` 구멍을 만든 사고
(2026-10-12) 뒤의 정의. 엣지: `today` 는 naive `datetime.now()`(컨테이너 UTC — 16:00 KST 실행이라 날짜는 같다).

### `_universe_query(args)`
`storage.universe_query(all_codes, top_n)` 위임. `--all-codes` = `SELECT DISTINCT code FROM daily_bars ORDER BY code`
(폐지 종목의 네이버 일봉 코드도 포함), 아니면 최근 90일 평균 `trade_value` 상위 N(Postgres 전용 `INTERVAL` 문법).

### `_period_placeholders(periods) -> (str, dict)`
`%(p0)s,%(p1)s…` 와 파라미터 dict. 2026-08-27 `%` 연산자 버그로 `daily_earnings` 가 두 번 실패한 뒤 함수로 뽑았다. 정렬·중복 제거.
pyformat 이라 psycopg2 전용이다 — sqlite3 는 `%(name)s` 를 모르므로 `--db-table` + sqlite 조합은 이 조회에서 깨질 것이다(운영은 그 조합을 안 쓴다).

### `_run(args, keys, con, codes, periods, today) -> int`
§3 흐름. `finally` 에서 모든 스크레이퍼를 닫는다. `--db-table` 이 아니면 `con` 을 일찍 닫는다.
CSV 이어 쓰기: 기존 CSV 의 첫 열(code)이 있으면 그 종목은 통째로 건너뛴다(분기 단위가 아님).
multi-batch: `corp_universe` = `corp` ∩ `codes`(루프 안에서 `set(codes)` 재생성 — L-08).

### `main() -> int`
§2 CLI. `pd.read_sql_query` 로 유니버스를 읽는다(psycopg2 커넥션에 pandas 경고가 날 수 있으나 동작).

## 5. 불변식·규약

- **point-in-time**: 일간 수집은 `knowledge_date = today`, 과거 백필은 `avail`. 값이 바뀐 재조회만 새 버전.
  정정 재조회는 `today` 전용(`main` 이 avail 과의 조합을 막는다). 백필(avail)은 `_filed_dates` 로 읽은 정기보고서 접수일을 하한으로 써서 **늦게 낸 실적**에 법정 마감일을 찍지 않는다(M-01 해결). 접수일 행이 없는 분기(2019 이전·`[첨부추가]` 누락분)는 여전히 `avail`.
- **멱등성**: `upsert_earnings` 가 같은 값이면 쓰지 않으므로 같은 날 재실행은 무해. 다른 날 재실행은 `done_periods` 로 건너뛴다.
- **재개**: 이미 있는 `(code, period)` 는 다시 묻지 않는다 → 일한도로 끊긴 백필은 다음 실행이 이어 받는다.
- **DART 일한도**: 키당 20,000. multi-batch 는 전 종목 한 분기 ≈ 27콜. `dart_filing_dates`(`--max-calls 400`)·`news_dart` 와 같은 키를 나눠 쓴다.
- **빈 응답(§5)**: corp 매핑 빈 응답 = 예외. 배치 013 외 status = exit 1. 유니버스 0종목은 막지 않는다(§6 N-7).

## 6. 발견 사항

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| M-01 | Medium | `collect_all_financials_batched` `kd = avail if …` | **해결(#56)** — `_run` 이 `_filed_dates`(earnings_disclosures periodic `rcept_dt`)를 한 번 읽어 `kd = max(avail, filed)`. 기존 행은 그대로(정정·legacy 이전은 §1 별도 승인). 이전 서술: `earnings_backfill`(avail) 이 아직 없는 (종목, 분기)를 먼저 넣으면 **실제 접수가 마감 뒤였던** 실적에도 `knowledge_date = avail`(법정 마감 근사)이 찍힌다 → as-of 조회에서 공시 전에 보인다(lookahead). 그 뒤 `daily_earnings` 는 `done_periods` 라 건너뛴다. 제때 낸 실적은 `avail ≥ 실제 접수일` 이라 보수적이다. 처방은 AUDIT 대로 `earnings_disclosures` periodic `rcept_dt` 를 `max(avail, filed)` 로. |
| L-08 | Low | `_run` `corp_universe` | AUDIT 확인. 딕셔너리 컴프리헨션 안에서 `set(codes)` 를 원소마다 새로 만든다(corp 매핑 원소 수 × codes 길이). |
| §4 표 | Info | 모듈 docstring, `_load_corp_map_with_rotation`·`_fetch_with_rotation` docstring | AUDIT 확인. 지워진 `collectors/dart.py`(`rotate_on_quota*`)를 아직 인용한다. |
| C-01 관련 | Info | `main` `today`, `_recent_quarters` | naive `datetime.now()` — 컨테이너 UTC. 16:00·10:00 KST 실행이라 UTC 날짜가 같아 지금은 안전(AUDIT C-01 의 "우연히 안전" 목록). 수동 실행을 09:00 KST 전에 하면 `today`·정정 창·가용일 판정이 하루 이르다. |
| M-03 관련 | Info | `main` `--db` | **해결(#58)**: DAG 의 DSN 은 `run_collector` 가 `env:KR_QUANT_DB` 로 바꾼다. |
| N-1 (신규) | Low | `_run` per-company 경로 → `_write_row_db(…, today, …)` | per-company(`--db-table` 만, `--multi-batch` 없음) 경로는 `--knowledge-date avail` 을 **무시**하고 항상 `today` 를 찍는다. `main` 은 이 조합을 막지 않는다. DAG 는 둘 다 multi-batch 라 지금은 안 탄다. `earnings_backfill` docstring 이 말한 "콜렉터에 플래그를 만들고 DAG 가 안 넘기는" 실수의 거울상(플래그를 받고 경로가 무시). `test_dart_knowledge_date.py` 는 batched 경로만 본다. 처방: `kd = avail if args.knowledge_date == "avail" else today` 를 그 경로에도, 또는 per-company + avail 을 `ap.error`. |
| N-2 (신규) | Low | `_fetch_with_rotation`, `_run` per-company | 모든 키가 020 이면 6-None 을 돌려주고 호출부가 `_has_figures` 로 조용히 버린다 → `DONE rows=n` exit 0. multi-batch 경로가 고친 "한도 소진을 성공으로 보고" 패턴이 per-company 경로엔 남아 있다(§5). DAG 미사용. |
| N-3 (신규) | Low | `_run` — `done_periods |= _known_bad(...)` 뒤 `done_periods -= refetch` | 정정 재조회가 단위 오류 차단을 **이긴다**. `SCALE_SHIFT_FROM` 종목(008700·241560)이나 `legacy.earnings_unit_errors`·`earnings_scale_shift` 에 옮긴 (종목, 분기)에 최근 45일 안 `[기재정정]` 정기보고서가 나오면, 그 쌍이 `done_periods` 에서 빠져 같은 틀린 단위 값이 `earnings` 에 다시 들어간다(legacy 로 옮긴 쌍은 `earnings` 에 행이 없어 `upsert_earnings` 가 새 행으로 넣는다). 처방: `refetch -= _known_bad(...)` 또는 차감 순서를 바꾼다. |
| N-4 (신규) | Info | `_run` → `_corrected_filings(…, [0], …)` | 정정 목록 조회는 자기 키 인덱스로 시작하고, 거기서 로테이션해도 배치 수집은 다시 키 0 부터 시작한다 — 소진된 키에 한 번 더 부딪힌다(비용 1콜). |
| N-5 (신규) | Info | 모듈 docstring | `kr_quant.strategies.pead`·`kq-collect-earnings`·`kq-pead` 등 이 레포에 없는 옛 kr-quant 이름을 인용한다(AUDIT §4 는 `dart.py` 인용만 잡았다). |
| N-6 (신규) | Info | `_fetch_multi_with_rotation` | 마지막 키까지 020 이 난 뒤에도 남은 배치·분기마다 그 키로 한 번씩 더 부르고 다시 020 을 받는다(`ki` 가 마지막 키에 머문다). 결과는 맞지만(exit 1) 그날 쓸 수 없는 콜을 ⌈남은 종목/100⌉×분기 수만큼 쓴다. 전 키 소진을 플래그로 들고 나머지 배치를 건너뛰면 된다. |
| N-7 (신규) | Low | `main`/`_run` | 유니버스(`daily_bars` 코드)가 0이거나 `corp ∩ codes` 가 0이어도 `DONE rows=0` exit 0(H-02 와 같은 부류). 비수기 `rows=0` 은 정상이라 rows 로는 못 가르고, `len(codes)==0`·`len(corp_universe)==0` 을 예외로 보면 된다. |

## 7. 테스트 커버리지

| 테스트 | 덮는 것 |
|---|---|
| `tests/test_dart_earnings.py` | `yoy_growth`, `_statement_to_tuple`, `collect_keys` 순서, `_fetch_with_rotation` 로테이션·단일키 소진, `_write_row_db` 튜플 모양·None 통과, `_recent_quarters`(가용 분기만·연도 경계), `universe_query`, 신규 상장 종목 포함, `_load_corp_map_with_rotation`(로테이션·전부 소진·빈 매핑 예외), `_fetch_multi_with_rotation`(로테이션·소진), `collect_all_financials_batched`(묶음 크기·done 건너뜀·한도 실패 보고·013 정상·순이익 없는 행 보존·정정 재조회), `_corrected_period`, `_corrected_filings`(페이지·013·로테이션·기타 실패), `_period_placeholders`, `_known_bad`(SCALE_SHIFT) |
| `tests/test_dart_knowledge_date.py` | batched 경로의 `today`/`avail` 도장, as-of 가시성, done 건너뜀 |

빈 곳: `_run`·`main` 전체(exit 코드 조립, `corrections_failure` 합류, CSV 이어 쓰기), per-company DB 경로의 `knowledge_date`(N-1),
per-company 한도 소진(N-2), `_known_bad` 와 `refetch` 의 상호작용(N-3), `_known_bad` 의 Postgres legacy 표 분기, 유니버스 0(N-7).
