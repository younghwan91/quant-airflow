# `collectors/dart_doc_run.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

순수 파서 `collectors/dart_doc.py` 의 네트워크·디스크·DB 쪽이다. DART `list.json`·`document.xml`·`corpCode.xml` 을 받아 레포 밖 디스크에
캐시하고, 종목 단위로 파싱해 JSONL 에 쓰고, 그 JSONL 을 `earnings_dart_doc`(034)에 적재·보강하며, 폐지 종목 고유번호 매핑·대상 목록·커버리지를 만든다.
**DAG 가 부르지 않는다** — 2007~2015 이력 확장용 수동 도구다(ARCHITECTURE "DAG 가 부르지 않는 수집기").

| 하위 명령 | 함수 | DART | DB |
|---|---|---|---|
| `run` | `run` | list·document | — |
| `compare` | `compare` | — | 읽기(`earnings`·`shares_outstanding_history`) |
| `map-delisted` | `map_delisted` | corpCode·list | 읽기(`delisted_stocks`·`kind_delistings`·`daily_bars_delisted_naver`) |
| `targets` | `targets` | corpCode·list | 읽기(`stocks`·`daily_bars_delisted_naver`) |
| `load` | `load` | — | **쓰기** `earnings_dart_doc` upsert |
| `coverage` | `coverage` | — (캐시만) | 읽기(`stocks`·`daily_bars_raw`·`naver_investor_trend`·`daily_bars_delisted_naver`·`earnings_dart_doc`) |
| `reparse-prior` | `reparse_prior` | — (캐시만) | `--update` 면 **쓰기** `earnings_dart_doc` 전년 동기 열 UPDATE |

다른 모듈: `collectors/dart_shares.py` 가 `read_jsonl`, `DEFAULT_CACHE`, `Dart`, `DartBudget`, `DartQuota`, `DartTransient` 를 쓴다(첫 공시 도장).
`scripts/backup_to_gdrive.sh` 는 이 캐시(`dartdoc_cache`)를 백업에서 뺀다(다시 받을 수 있다).

## 2. 인터페이스

### CLI (`main`, 하위 명령)

공통(`run`·`map-delisted`·`targets`): `--cache`(기본 `~/data/dartdoc_cache`), `--key-env`(기본 `DART_API_KEY_3` — 키 **이름**, 값은 찍지 않는다),
`--map`(map-delisted 결과 JSON), `--max-calls`(18,000 — 이 키의 하루 상한).

| 명령 | 인자 | 기본값 | 뜻 |
|---|---|---|---|
| `run` | `--codes` | (필수) | `@파일`(공백 구분) 또는 쉼표 목록 |
| | `--years` | `2007-2015` | `a-b` 또는 쉼표 |
| | `--out` | (필수) | 종목 단위 JSONL(있으면 이어 쓰기) |
| | `--corrections` | off | 정정본도 받아 별도 레코드 |
| | `--min-yield` | 0.9 | 산출률 하한(연도별·종목별) |
| `compare` | `--jsonl` | (필수) | run 결과 |
| `map-delisted` | `--years` | `2007-2016` | 거래 연도가 이 범위인 종목만 list 로 확인 |
| | `--no-verify` | off | list 확인 생략 |
| | `--max-candidates` | 4 | 동명 법인이 이보다 많으면 `ambiguous` |
| | `--out` | (필수) | 매핑 JSON |
| `coverage` | `--cache`·`--map`·`--years`(`2008-2016`)·`--out` | | 공통 인자 없음 |
| `load` | `--jsonl`(여러 개)·`--db`(기본 `KR_QUANT_DB`)·`--dry-run` | | |
| `reparse-prior` | `--jsonl`·`--cache`·`--out`·`--update`·`--db`(기본 `KR_QUANT_DB`) | | |
| `targets` | `--years`(`2007-2015`)·`--parts`(3) | | `codes_1..N.txt` 를 캐시 폴더에 |

`compare`·`map-delisted`·`targets`·`coverage` 는 DSN 을 `KR_QUANT_DB` 환경변수로만 받는다(명령줄 노출 없음).

### 심볼

```python
DEFAULT_CACHE = Path.home()/"data"/"dartdoc_cache"; BASE = "https://opendart.fss.or.kr/api"
NO_DATA = {"013", "014"}; TRANSIENT = {"800", "900", "901"}
class DartQuota(RuntimeError); class DartTransient(RuntimeError); class DartBudget(RuntimeError)
def atomic_write(path, data) -> None
class Dart: __init__(key, cache, *, retries=4, pause=0.12, key_name="", max_calls=None)
            _tick() flush() _get(path, **params) _status(body) _json(path, **params) corp_rows() filings(corp, bgn, end) document(rcept_no)
def list_window(years) -> (bgn, end)
UNUSABLE_MAP = {"stock_code_unconfirmed", "unconfirmed", "ambiguous", "no_name_match", "not_verified", "class_share_unmapped"}
def corp_map(rows, mapping) -> dict[str, list[str]]
def read_jsonl(path, *, repair=True) -> list[dict]
def code_status(r) -> str; def yield_report(rows) -> dict; def yield_failures(st, years, floor) -> list[str]
def run(a) / compare(a) / map_delisted(a) / load(a) / reparse_prior(a) / targets(a) / coverage(a) -> int
def record_row(code, rec, *, pg) -> tuple; def load_rows(con, rows, *, page=5000) -> int
PRIOR_FIELDS; def reparse_prior_rows(rows, cache) -> (list[dict], Counter); def update_prior(con, out) -> int
def main(argv=None) -> int
```

비공개: `_codes`, `_years`, `_dart`, `_corp_map`, `_process_code`, `_delisted_targets`.

## 3. 데이터 흐름 명세

### 3.1 DART 접근(`Dart`) — 캐시·재시도·예산

```
_get(path, **params)  ── 시도마다 _tick() (예산 검사·계수) → requests.get(timeout 60, crtfc_key=키)
   예외 → 다음 시도 / HTTP < 500 → pause 뒤 본문 반환 / ≥ 500 → 다음 시도, 대기 2^attempt
   retries(4) 소진 → DartTransient
_json(path)  ── _get → JSON(아니면 본문에서 status 추출, 없으면 'json_error')
   020 → DartQuota (즉시) / 800·900·901·json_error → 재시도(2^attempt) / 그 밖 → dict 반환
document(rcept_no)  캐시 doc_<rcept_no>.zip 있으면 반환, .missing 있으면 None
   본문이 'PK' 로 시작 → zip 캐시 / 020 → DartQuota / 013·014 → .missing 영구 캐시, None / 그 밖 → 재시도 → DartTransient
filings(corp, bgn, end)  캐시 list_<corp>_<bgn>_<end>.json, 정기공시(A) 전 페이지, 013 = 빈 목록, 000 아닌 그 밖 → RuntimeError
corp_rows()  캐시 corpCode.json, 0행이면 RuntimeError(§5)
```

- **예산**: `calls_<키이름>_<YYYYMMDD>.txt` 에 오늘 호출 수(50회마다·멈출 때 flush). `today >= max_calls` 면 `DartBudget`. 같은 날 다시 시작해도 이어진다
  (키 하나 = 프로세스 하나 전제). 날짜는 프로세스 시작 시각의 로컬 날짜로 고정 — 자정을 넘겨 돌면 어제 파일에 계속 센다(더 일찍 멈추는 쪽).
- **키 로테이션 없음** — `--key-env` 한 키. 병렬은 키마다 프로세스(`--codes` 를 `targets --parts` 로 나눔). 캐시는 공유(임시 파일 → `os.replace`).
- **창**: `list_window(years)` = `min(2007, min) 0101` ~ `max(2016, max)+1 0630` — 명령마다 같은 캐시 파일 이름을 쓰게 고정.

### 3.2 `run`

```
corp = corp_map(corpCode, --map)        stock_code → [corp_code], 확인 안 된 폐지 매핑은 뺀다
done = read_jsonl(--out) 의 code        (잘린 마지막 줄은 파일에서도 잘라냄)
종목마다 _process_code:
  items  = corp_code 들의 filings(A, 창)
  filings= dd.select_filings(items) 중 연도 ∈ --years
  분기마다 [원본] + (--corrections 면 정정들) → document → dd.parse_report(doc_files, rno, y, q)
           문서 없음 → doc_missing, 파싱 예외 → .errors.log 에 traceback, parse_error
           rr.is_correction = (정정 순번 > 0) or original_missing
  records = dd.build_records(code, reports)
  {"code", "filings"(meta), "records", "parse_errors", "error": None | no_map | no_filing | no_dec_fye_filing}
  → --out 에 한 줄(flush)
DartBudget·DartQuota → 그 종목 안 쓰고 중단(exit 3) / DartTransient → 그 종목 건너뜀(다음 실행)
끝: stdout JSON(통계 + yield_report(누적 전체)) → yield_failures(하한) 있으면 exit 1, 아니면 0
```

### 3.3 `load` → `earnings_dart_doc`

```
rows = 모든 --jsonl 의 read_jsonl(repair=True)
연도 × (correction|original) 레코드 수 표 (0건이면 RuntimeError)
--dry-run 이면 끝
con = connect(--db)  → load_rows: record_row 튜플(EARNINGS_DART_DOC_COLS 순서) 5,000개씩
      upsert_earnings_dart_doc → _upsert ON CONFLICT (code, period, knowledge_date) DO UPDATE(전 열)
      같은 PK 는 rcept_no 정렬로 늦은 접수번호가 이긴다 → commit
```

`record_row` 변환: `shares` dict → `shares_common·preferred·total·asof·asof_inferred·method`, `src` → Postgres `Json`/sqlite 문자열,
`flags` → Postgres 배열/sqlite JSON 문자열, 불리언 7열 → bool(sqlite 는 0/1), `source='dart_doc'`. JSONL 에 없는 열(전년 동기 등)은 **None**.

### 3.4 `reparse-prior`

JSONL 레코드의 `rcept_no` 원문을 **캐시에서만** 다시 파싱 → 종목마다 `build_records` 재실행 → (period, knowledge_date) 로 짝지어
`PRIOR_FIELDS`(`netinc_prior`·`netinc_ctrl_prior`·`ctrl_prior_q`·`cfs_prior_q`·`ofs_prior_q`·`prior_basis_note`)만 뽑는다.
`--update` 면 `UPDATE earnings_dart_doc SET <6열> WHERE code AND period AND knowledge_date`(당기 열은 안 건드림), 0행이면 예외. 당기 `netinc` 가 바뀌었으면 `drift` 로 센다.

### 3.5 `map-delisted`·`targets`·`coverage`·`compare` (읽기 전용 DB)

- `map-delisted`: 폐지 종목(이름들·거래 연도·폐지 연도) → corpCode `stock_code` 가 있으면 그것(거래 창 안이면 list 로 코드 재사용 확인 →
  `stock_code_unconfirmed`), 우선주·신주면 보통주 매핑, 아니면 이름 후보 → `dd.resolve_delisted`. 결과 JSON + 상태 집계.
- `targets`: 상장 보통주 중 창 안 정기보고서가 있는 것 + 2007~2015 폐지 보통주(매핑 `in_window` 포함, `stock_code_unconfirmed` 제외, 미매핑은 넣음) → `codes_k.txt` 번갈아 분할.
- `coverage`: 연도 × (상장|폐지) 분모(그해 거래대금 10억 이상 하루라도) 대비 `earnings_dart_doc` 순이익 있는 종목 비율, 알려진 비커버리지(비12월·외국 9xxxxx·매핑 없음·보고서 없음) 제외 비율.
- `compare`: JSONL 과 `earnings` 2016 분기(및 `netinc_prior` 로 2015)·`shares_outstanding_history` dart 2015~2016 대조 비율 출력.

### 3.6 종료 코드

| 명령 | 0 | 그 밖 |
|---|---|---|
| `run` | 하한 통과 | 3 예산·일한도 멈춤, 1 산출률 하한 미달 |
| `targets` | 정상 | 3 예산·일한도, 예외 대상 0 |
| `load`·`reparse-prior` | 정상 | 예외(0건·UPDATE 0행) |
| 나머지 | 항상 0(예외 제외) | |

## 4. 함수별 상세

- **`DartQuota`·`DartTransient`·`DartBudget`**: 각각 020·재시도 소진·자체 상한. `dart_shares.fetch_originals` 도 같은 의미로 잡는다.
- **`atomic_write(path, data)`**: `.<이름>.<pid>.tmp` 에 쓰고 `os.replace`. 같은 디렉터리라 원자적.
- **`Dart.__init__`**: 캐시 폴더 생성, 오늘 계수 파일 읽기(빈 파일이면 0).
- **`Dart._tick`**: 상한 검사 → `calls`·`today` 증가. 재시도도 센다.
- **`Dart.flush`**: 계수 파일 원자적 쓰기.
- **`Dart._get`**: §3.1. 4xx 는 본문을 그대로 돌려준다(DART 는 오류도 200 + status 로 준다). 키는 URL 파라미터로만 — 예외 메시지에는 `rcept_no`·`corp_code` 만.
- **`Dart._status(body)`**: 앞 600바이트에서 JSON `"status":"NNN"` 또는 XML `<status>NNN</status>`.
- **`Dart._json`**: §3.1. 루프 안 `_get` 자체가 재시도하므로 최악 retries² 호출(§6 R-4).
- **`Dart.corp_rows`**: corpCode zip → XML `list` 요소들 → `corp_code·corp_name·stock_code·modify_date`. 캐시는 무기한(갱신하려면 파일 삭제).
- **`Dart.filings`**: §3.1. 캐시 키에 창이 들어 있어 창이 다르면 다시 받는다.
- **`Dart.document`**: §3.1.
- **`list_window(years)`**: §3.1.
- **`_codes(arg)`·`_years(arg)`**: `@파일`·쉼표 / `a-b`·쉼표. `_years("")` 같은 잘못된 입력은 `ValueError`.
- **`_dart(a)`**: `os.environ[a.key_env]`(없으면 `KeyError` — 키 이름만 노출).
- **`corp_map(rows, mapping)`**: §3.2. 같은 `stock_code` 가 corpCode 에 둘 이상이면 리스트로 다 들고 간다(목록 합침).
- **`_corp_map(dart, map_path)`**: 위 + 파일 읽기.
- **`read_jsonl(path, *, repair)`**: 마지막 줄만 깨짐을 허용(중단 흔적), 중간 줄이 깨지면 예외. `repair` 면 파일을 그 줄 앞까지로 다시 쓴다 — 다른 프로세스가 쓰는 중인 파일엔 `repair=False`.
- **`code_status(r)`**: `no_dec_fye_filing` → `non_dec`, `no_map`·`no_filing` 그대로, 레코드 중 `netinc` 있는 게 있으면 `ok`, 아니면 `parse_fail`.
- **`yield_report(rows)`**: 종목 상태 집계·파싱 오류 합·연도별 (정기보고서 분기 수, 값 낸 분기 수, original_missing 수).
- **`yield_failures(st, years, floor)`**: 연도별 보고서 0건 또는 산출률 < floor, 종목별 ok/(ok+parse_fail+no_map+no_filing) < floor(비12월 제외).
- **`_process_code(...)`** (`pragma: no cover`): §3.2. `error` 판정: filings 가 비었을 때만 — corp 없음 `no_map`, items 없음 `no_filing`, 그 밖 `no_dec_fye_filing`(§6 R-2).
- **`run(a)`**: §3.2.
- **`compare(a)`**: §3.5. `earnings` 는 지금 API 값(마지막 정정 반영)이라 JSONL 의 그 분기 최신 `knowledge_date` 레코드와 비교. 주식수는 기준일이 같은 행끼리.
- **`_delisted_targets(cur)`**: 세 표에서 이름·거래 연도·폐지 연도 조립(6자리 숫자 코드만).
- **`map_delisted(a)`**: §3.5. 보통주를 먼저 처리해 우선주가 보통주 매핑을 이어 받는다. 그룹 `in_window`·`unknown_years`·`out_of_window` — 창 밖은 이름 후보만 남기고 확인하지 않는다(`not_verified`).
- **`record_row(code, rec, *, pg)`**: §3.3.
- **`load_rows(con, rows, *, page)`**: 0건이면 예외, 페이지마다 upsert(각 upsert 가 커밋).
- **`load(a)`**: §3.3. `connect(a.db)` — `a.db` 가 None 이면 로컬 sqlite 기본 경로(§6 R-3).
- **`PRIOR_FIELDS`·`reparse_prior_rows(rows, cache)`**: §3.4. 캐시에 없는 원문은 `doc_not_cached`, 짝 못 찾은 레코드는 `record_missing`.
- **`reparse_prior(a)`**: §3.4. `records` 0이면 예외. `--out` 은 PK + 전년 동기 열 JSONL.
- **`update_prior(con, out)`**: 행마다 `UPDATE`(배치 아님), `rowcount` 합. 커밋은 호출부.
- **`targets(a)`**: §3.5. 대상 0이면 예외(§5). `statement_timeout 900s`.
- **`coverage(a)`**: §3.5. `fye(code)` 가 list 캐시 없으면 `not_run`. 우선주는 보통주 실적이 있으면 있음으로 센다. `statement_timeout 1800s`.
- **`main(argv)`**: 하위 명령 파서, `logging.basicConfig(INFO)`.

## 5. 불변식·규약

- **캐시 정책**: 확실한 "없음"(013·014)만 영구 캐시, 일시 오류는 캐시하지 않는다, 020 은 즉시 멈춤. 원문 zip 은 무기한 캐시(재파싱이 호출 0).
- **DART 일한도**: 키별 `--max-calls`(기본 18,000)로 운영 DAG 몫(키 20,000 중)을 남긴다. 기본 키 `DART_API_KEY_3` 은 운영 DAG 로테이션의 셋째 키와 같다 —
  운영 DAG 가 앞 두 키를 다 쓴 날엔 그 2,000 몫이 실제로 필요해진다.
- **빈 결과(§5)**: corpCode 0행·적재 0건·UPDATE 0행·대상 0 은 예외. `run` 은 산출률 하한으로 "받았는데 값 없음" 을 실패로 올린다.
- **point-in-time**: 레코드 `knowledge_date` 규약은 `dart_doc.build_records`. 적재는 PK upsert 라 같은 (code, period, knowledge_date) 재적재는 덮어쓴다.
- **재개**: `run` 은 JSONL 의 종목 단위(쓴 종목은 건너뜀), 예산·한도 멈춤은 그 종목을 안 쓴다.

## 6. 발견 사항

AUDIT_MASTER 에는 ARCHITECTURE 의 "`dart_shares`·`dart_doc_run` 은 키 변수 이름을 `--key-env` 로 받는다" 기록 외에 이 파일 항목이 없다.

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| R-1 (신규) | Medium | `load` → `record_row`(없는 열은 None) → `upsert_earnings_dart_doc`(`DO UPDATE` 전 열) | 문서화된 순서는 `load` → `reparse-prior --update` 다(`docs/schema.md`). 그 뒤에 **원래 run JSONL(전년 동기 필드 없음)로 `load` 를 다시 돌리면** 같은 PK 행의 `netinc_prior`·`netinc_ctrl_prior`·`*_prior_q`·`prior_basis_note` 가 조용히 NULL 로 덮인다. 맞던 값이 "모름" 으로 바뀌고 경고도 없다(0건 검사만 있다). 처방: `record_row` 가 None 인 prior 열은 `COALESCE(EXCLUDED.x, earnings_dart_doc.x)` 로 보존하거나, `load` 가 prior 열을 갱신 대상에서 뺀다. |
| R-2 (신규) | Low | `_process_code` `error` 판정 | `filings` 는 `--years` 로 거른 뒤인데, 판정은 "items 가 있으면 `no_dec_fye_filing`" 이다. 창(`list_window` 는 다음 해 6월까지)에는 12월 결산 보고서가 있지만 `--years` 밖뿐인 종목(예: 2016 상장)이 `non_dec` 로 분류돼 `yield_failures` 분모에서 빠진다 — 산출률이 실제보다 좋게 나온다. `select_filings(items)` 가 비었는지로 비12월을 가려야 한다. |
| R-3 (신규) | Low | `load`·`reparse_prior` `--db` 기본값 | `KR_QUANT_DB` 가 없으면 `--db` 가 None → `storage.connect(None)` 이 레포 안 로컬 sqlite(`data/kr_quant.db`)를 **만들고 거기에 쓴다**. 운영 DB 에 넣었다고 믿는 조용한 오적재. `compare` 등은 `os.environ["KR_QUANT_DB"]` 로 `KeyError` 를 내는데 이 둘만 다르다. |
| R-4 (신규) | Info | `Dart._json`·`Dart.document` | 바깥 루프(retries 4)가 안쪽 `_get`(retries 4)을 부르므로 지속 장애 시 한 요청이 최대 16콜·대기 합 수십 초를 쓴다. 예산(`--max-calls`)이 막아 주지만 계수가 빨리 찬다. |
| R-5 (신규) | Info | `Dart.__init__` 계수 파일 날짜 | 시작 시각 로컬 날짜로 고정 — 자정을 넘긴 실행은 다음 날 호출을 어제 파일에 센다(상한에 일찍 닿는 안전한 쪽). 호스트(KST)에서 수동 실행이라 DART 일한도 경계(자정 KST)와는 맞다. |
| R-6 (신규) | Info | `Dart.corp_rows` | `corpCode.json` 캐시가 무기한이다. 나중에 상장한 종목·바뀐 법인명이 반영되지 않는다 — 장기간 이어 돌릴 때 `targets`·`map-delisted` 결과가 옛 corpCode 기준이 된다. 갱신 절차(파일 삭제)가 문서에 없다. |

## 7. 테스트 커버리지

`tests/test_dart_doc_run.py`:

| 테스트 | 덮는 것 |
|---|---|
| `test_transient_errors_are_retried_then_cached_as_zip` / `test_no_document_status_is_cached_permanently` / `test_persistent_transient_error_raises_and_is_not_cached` / `test_quota_stops_immediately` / `test_list_json_error_body_is_retried` | `Dart.document`·`_json` 캐시·재시도 정책(가짜 `_get`) |
| `test_list_window_is_shared_across_commands` | `list_window` |
| `test_corp_map_drops_unconfirmed_delisted_mapping` | `corp_map` |
| `test_read_jsonl_drops_truncated_last_line` | `read_jsonl` 수리 |
| `test_yield_counts_unmapped_codes_and_fails_empty_years`·`test_code_status_categories` | `yield_report`·`yield_failures`·`code_status` |
| `test_load_rows_upserts_into_sqlite_and_keeps_later_receipt`·`test_load_rows_with_zero_records_raises`·`test_record_row_fills_prior_when_present` | 적재·0건·prior 채움 |
| `test_call_budget_stops_cleanly_and_persists_per_key_per_day` | 예산·계수 파일 |
| `test_atomic_write_leaves_no_temp` | `atomic_write` |

`tests/test_dart_doc.py::test_reparse_prior_rows_reads_cache_only` 가 `reparse_prior_rows` 를 덮는다.
빈 곳: `run`·`_process_code`·`map_delisted`·`targets`·`coverage`·`compare`(전부 `pragma: no cover`), `update_prior`(0행 예외 포함),
`load` 재실행이 prior 열을 지우는 경로(R-1), `_process_code` 의 오류 분류(R-2), `--db` 미지정 폴백(R-3).
