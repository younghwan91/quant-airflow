# `collectors/dart_filing_dates.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

DART 공시 목록(`list.json`)에서 실적이 **실제로 알려진 날**을 뽑아 `earnings_disclosures`(migration 020, PK `(code, period, kind)`)에
넣는다. `earnings.avail_date` 가 법정 마감 근사라 늦기 때문에, 원본 공시의 접수일을 따로 둔다. 세 종류(`kind`):

| kind | 공시 | period 규칙 |
|---|---|---|
| `prelim` | 영업(잠정)실적(공정공시) | 접수일 **직전에 끝난** 분기(`quarter_before`) |
| `pl_change` | 매출액또는손익구조30%(15%)이상변경 | 1~4월 접수만, 전년 Q4 |
| `periodic` | 사업·반기·분기보고서 `(YYYY.MM)` | 보고서명 기준월(12월 결산만) |

두 모드가 있다.

| 모드 | 진입 | 호출자 | 대상 |
|---|---|---|---|
| 증분(창) | `--recent-days N` 또는 `--window-since` | `dags/daily_dart_filing_dates.py` 평일 20:10 KST(`DEFAULT_TASK_KW`, retries 1): `--recent-days 14 --max-calls 400 --db <DSN>`, env `dart_env()` | corp_code 없이 접수일 창 전체 → `earnings` 종목만 |
| 백필 | 둘 다 없음 | 수동 | `earnings` 종목 중 `backfill_markers(source='dart_filing_dates')` 없는 것, 종목마다 `--since`~오늘 |

헬스체크(`scripts/daily_health_check.sh`)가 `daily_dart_filing_dates` 마지막 성공 런을 본다(#45). 읽는 쪽: swing-it PEAD(`pead_rank_F1`),
`collectors/dart_shares.py` `fetch_originals`(`kind='periodic'` 의 `rcept_no`·`rcept_dt`).

## 2. 인터페이스

### CLI (`main`)

| 인자 | 기본값 | 뜻 | DAG 값 |
|---|---|---|---|
| `--db` | (필수) | DSN 또는 sqlite 경로 | DSN |
| `--since` | `2019-01-01` | 백필 모드 시작일 | — |
| `--max-calls` | 8000 | 이번 실행 `list.json` 호출 상한(일한도를 `daily_earnings`·`daily_news` 와 나눠 쓴다) | `400` |
| `--recent-days` | None | 증분: 오늘 포함 최근 N일(≥1) — `--window-since` 와 배타 | `14` |
| `--window-since` | None | 증분: 이 날짜~오늘(빈 구간 메우기) | — |
| `--types` | `A,I` | 증분 모드 `pblntf_ty`(정기공시 A·거래소공시 I) | — |

키가 없으면 stderr 한 줄 + **exit 2**.

### 심볼

```python
LIST_URL = "https://opendart.fss.or.kr/api/list.json"; PAGE_COUNT = 100; MIN_INTERVAL = 0.15
PBLNTF_TYPES = ("A", "I"); WINDOW_CHUNK_DAYS = 80; ATTACHMENT_ADDED = "[첨부추가]"
class QuotaExhausted(Exception)
def quarter_before(day: date) -> str
def classify(report_nm: str, rcept_dt: date) -> tuple[str, str] | None
def earliest(code: str, filings: list[dict]) -> list[tuple]
class Lister:  __init__(keys, *, max_calls, get=None, sleep=time.sleep, clock=time.monotonic)
               _page(params) / _all_pages(params) / filings(corp_code, since, until) / window(since, until, types)
def collect(con, lister, corp_map, *, since, until, today) -> dict[str, int]
def collect_window(con, lister, *, since, until, types=PBLNTF_TYPES) -> dict[str, int]
def main() -> int
```

## 3. 데이터 흐름 명세

### 3.1 증분 모드 (DAG)

```
main: until = date.today()  (컨테이너 시계 — 20:10 KST = 11:10 UTC, 날짜 같음)
      since = until − (N−1)일  |  --window-since
collect_window
  ├ Lister.window(since, until, types)
  │    [since, until] 을 80일 덩어리로(DART 는 corp_code 없는 기간 검색을 3개월로 묶는다)
  │    덩어리 × pblntf_ty(A, I) × 페이지 → list.json {bgn_de, end_de, pblntf_ty, page_no, page_count=100, crtfc_key}
  │    QuotaExhausted(--max-calls·전 키 020) → 아무것도 안 쓰고 그대로 올림 → 태스크 실패
  ├ filings 가 0건 → RuntimeError (§5: 영업일 창이 통째로 비면 장애)
  ├ universe = SELECT DISTINCT code FROM earnings
  ├ stock_code ∈ universe 인 공시만 종목별로 → earliest(code, …)
  └ insert_earnings_disclosures(rows)   ON CONFLICT (code, period, kind) DO NOTHING
stdout: "창 {since}~{until} (A,I) | listed … | codes … | candidates … | rows … | calls …"  → exit 0
```

호출 수 = Σ(덩어리 × 유형 × 페이지). 14일 창이면 덩어리 1개, 유형 2개, 페이지 = 그 기간 공시 수/100. 거래소공시(I)는 영업일마다 수백 건이라
14일이면 수십 페이지 — `--max-calls 400` 안이다.

### 3.2 백필 모드 (수동)

```
main: corp_map = DartScraper(keys[0]).load_corp_codes()   ← 키 0 하나, 로테이션·빈 응답 검사 없음(§6 F-1)
collect
  ├ codes = SELECT DISTINCT code FROM earnings (정렬), done = backfill_markers(source='dart_filing_dates')
  ├ 종목마다 corp_code 없으면 no_corp_code++ (마커 안 찍음 — 다음 실행이 또 본다)
  ├ Lister.filings(corp, since, until): A, I 각각 전 페이지 (corp_code 를 주면 기간 제한 없음)
  │    QuotaExhausted → "⏸ … 멈춤" 찍고 루프 종료(stopped=1), 종목 단위 원자성 유지
  ├ insert_earnings_disclosures(earliest(code, filings)) — 커밋
  └ mark_checked(con, 'dart_filing_dates', [code], today)  — 커밋
stdout: "universe … | already … | scanned … | no_corp_code … | rows … | calls … | stopped …" → exit 0 (멈춰도 0)
```

### 3.3 파싱·변환

- `rcept_dt`: `"YYYYMMDD"` → `date` → 저장은 `isoformat()`(`YYYY-MM-DD`, `DATE` 열).
- `report_nm` 은 `strip()` 해서 저장. `rcept_no` 는 그대로.
- `classify`:
  1. 앞의 `[첨부추가]` 를 떼고(원본 그 자체 — 접수번호·접수일 동일, 2026-12-06 실측) 왼쪽 공백 제거.
  2. 그래도 `[` 로 시작(정정·`[첨부정정]` 등)하거나 `자회사` 가 들어 있으면 None.
  3. `^(사업|반기|분기)보고서 \((YYYY)\.(MM)\)$` — 월이 종류와 맞을 때만(`사업`=12, `반기`=06, `분기`=03·09) `periodic`. 아니면 None(비12월 결산).
  4. `영업(잠정)실적` 포함 → `prelim`, `quarter_before(rcept_dt)`.
  5. `매출액또는손익구조` 포함 → 5월 이후 접수면 None(비12월 결산), 아니면 `pl_change`, 전년 Q4.
- `earliest`: 같은 `(period, kind)` 중 `(rcept_dt, rcept_no)` 가 가장 작은 행 하나. 결과는 정렬된 튜플
  `(code, period, kind, rcept_dt_iso, rcept_no, report_nm)`.

### 3.4 저장 — `earnings_disclosures`

`storage.insert_earnings_disclosures` → `_upsert(..., pk_cols=("code","period","kind"), on_conflict="nothing")`.
**한 번 들어간 행은 바뀌지 않는다** — 같은 키의 더 늦은 공시(삼성전자 말일 확정 잠정 등)가 와도 무시되어 "알려진 날"이 늦어지지 않는다.
반대로 더 이른 원본이 나중에 오면 바로잡지 못한다 — 그래서 `collect_window` 는 창을 **다 받은 뒤에만** 쓴다(DART 는 최신순으로 준다).
반환값은 실제 삽입 행 수(`DO NOTHING` 이라 `rowcount` 합).

## 4. 함수별 상세

### `QuotaExhausted`
`--max-calls` 도달 또는 전 키 020. 백필은 잡아서 멈추고, 증분은 그대로 올린다(태스크 실패).

### `quarter_before(day) -> 'YYYYQn'`
`q = (month−1)//3` — 1~3월 접수는 전년 Q4, 4~6월은 Q1 … 분기말 당일(3/31) 접수도 전 분기로 본다(장부가 안 닫혔다).
엣지: 잠정실적이 분기 하나를 건너뛰어 늦게 나오면(드묾) 한 분기 어긋난다 — 보고서명에 기간이 없어 피할 수 없다.

### `classify(report_nm, rcept_dt)`
§3.3. 순수 함수. `[첨부추가][기재정정]…` 같은 이중 접두는 1단계 뒤에도 `[` 라 None(정정으로 처리).

### `earliest(code, filings)`
각 `f` 의 `rcept_dt`·`report_nm`·`rcept_no` 키가 있어야 한다(없으면 `KeyError`). 동률은 `rcept_no` 로.

### `Lister`
- `__init__`: 키가 없으면 `ValueError`. `get` 미주입 시 `httpx.Client(timeout=30).get`(클라이언트를 닫지 않는다 — 프로세스 종료에 맡김).
- `_page(params)`: 호출 전 상한 검사 → 요청 간격 `MIN_INTERVAL`(0.15초, 단조 시계) → `calls += 1` → `raise_for_status()` → JSON.
  status 020 → 다음 키(마지막이면 `QuotaExhausted`), 013 → 빈 목록 `{"list": [], "total_page": 0}`, 000 아닌 그 밖 → `RuntimeError`
  (메시지에 DART `message` 포함, 키는 없음). 020 재시도도 `calls` 를 센다.
- `_all_pages(params)`: 1페이지부터 `total_page` 까지. `total_page` 가 0·없음이면 1페이지에서 끝.
- `filings(corp_code, since, until)`: A·I 각각 `_all_pages`.
- `window(since, until, types)`: 80일 덩어리(양끝 포함)로 나눠 유형마다 `_all_pages`.

### `collect(con, lister, corp_map, *, since, until, today)`
§3.2. 종목마다 `insert`+`mark_checked` 가 각각 커밋 → 중간에 멈춰도 다음 실행이 이어 받는다. 100종목마다 진행 줄.
마커는 "다 훑었다" 뜻이다(`backfill_markers` 의 일반 의미 "자료 없음" 과 다르다 — `storage.CHECKED_DART_FILING_DATES` 주석).
엣지: 마커가 있는 종목은 백필 모드로 다시 훑지 않는다 — 그 뒤 새 공시는 증분 모드 몫이다(2026-10-12~12-04 공백의 원인, 모듈 docstring).

### `collect_window(con, lister, *, since, until, types)`
§3.1. `since > until` 이면 `ValueError`. `stock_code` 가 비거나 유니버스 밖이면 버린다. 반환 통계 `listed·codes·candidates·rows·calls`.

### `main()`
§2·§3. 모드 선택은 배타 그룹. 증분 모드에서 `--recent-days < 1` 은 `ap.error`. `--types ""` 이면 유형이 0개 → `window` 가 빈 목록 → `RuntimeError`.

## 5. 불변식·규약

- **가장 이른 원본만**: 접두 정정·자회사·비12월 결산 제외, `[첨부추가]` 는 원본. 저장은 `DO NOTHING` 이라 날짜가 늦어지지 않는다.
- **point-in-time**: 이 표 자체가 "알려진 날" 축이다. 시각이 없어 장 마감 뒤 제출을 고려해 **다음 거래일부터** 쓰는 것이 읽는 쪽 규약(`docs/schema.md`).
- **멱등성**: 같은 창 재실행 → 새 행 0(테스트 `test_window_ignores_markers_and_keeps_earliest_per_code`).
- **DART 일한도**: `--max-calls` 로 자체 상한. 키 로테이션 020.
- **빈 응답(§5)**: 증분 창 공시 0건 = 예외. 실적 공시 0건(rows 0)은 비수기 정상이라 예외 아님. 백필 모드는 빈 corp 매핑을 막지 않는다(F-1).

## 6. 발견 사항

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| 해결됨 | — | `collect_window`·DAG | AUDIT 요약: `earnings_disclosures` 정기 수집 공백은 #42·#44·#45 로 해결. |
| M-03 관련 | Info | `main` `--db` | **해결(#58)**: DAG 의 DSN 은 `run_collector` 가 `env:KR_QUANT_DB` 로 바꾼다. |
| F-1 (신규) | Low | `main` 백필 분기 `DartScraper(keys[0]).load_corp_codes()` | 키 0 하나로만 corpCode 를 받는다 — 020 이면 다른 키가 남아도 죽고, **빈 dict 이면 모든 종목이 `no_corp_code` 로 빠지고 exit 0**. `dart_earnings._load_corp_map_with_rotation` 이 be0bf6d 로 막은 §5 패턴(빈 corpCode → rows=0 성공)이 이 경로엔 그대로다. 스크레이퍼도 닫지 않는다. DAG 미사용(수동 백필 전용). 처방: `_load_corp_map_with_rotation` 재사용. |
| F-2 (신규) | Info | `collect` | 백필이 `QuotaExhausted` 로 멈춰도 exit 0 — 설계(다음 실행이 이어 받는다)지만 Airflow 로 돌리면 "초록불 = 미완료" 가 된다. 지금은 수동 전용이라 무해. |
| F-3 (신규) | Info | `collect_window`, `collect` | 유니버스가 `SELECT DISTINCT code FROM earnings` 라, `earnings` 에 아직 행이 없는 신규 상장 종목의 잠정실적은 버려진다(on-conflict 가 아니라 필터에서). 그 종목이 `earnings` 에 들어간 뒤 14일 창 밖이면 영영 안 들어온다 — `--window-since` 로 수동 보충이 필요하다. |
| F-4 (신규) | Info | `Lister.__init__` | `httpx.Client` 를 닫지 않는다(`with`·`close` 없음). 단발 프로세스라 실제 해는 없다. |

## 7. 테스트 커버리지

`tests/test_dart_filing_dates.py`:

| 테스트 | 덮는 것 |
|---|---|
| `test_quarter_before` | 분기 경계·분기말 당일 |
| `test_classify` | 세 종류·정정·자회사·비12월·`[첨부추가]` |
| `test_earliest_keeps_first_original_per_period_and_kind` | 가장 이른 원본 |
| `test_insert_never_moves_known_date_later` | `DO NOTHING` |
| `test_collect_pages_rotates_keys_and_marks_done` | 페이지·020 로테이션·마커 |
| `test_collect_stops_at_max_calls_without_marking_partial_code` | 종목 단위 원자성 |
| `test_all_keys_exhausted_raises_quota` | 전 키 020 |
| `test_window_ignores_markers_and_keeps_earliest_per_code` | 증분 모드·멱등 |
| `test_window_chunks_long_ranges_under_dart_three_month_limit` | 80일 덩어리 |
| `test_window_empty_listing_is_failure` | §5 빈 창 예외 |
| `test_window_quota_stop_writes_nothing` | 상한 시 무기록 |

빈 곳: `main`(모드 분기·`--recent-days` 계산·키 없음 exit 2·`--types` 빈 값), 백필 모드 corp 매핑(F-1), `Lister._page` 의 013·기타 status
`RuntimeError`·HTTP 오류(`raise_for_status`), `MIN_INTERVAL` 대기(주입된 `sleep`/`clock` 으로 가능하나 단언 없음).
