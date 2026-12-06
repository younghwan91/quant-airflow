# collectors/krx_shares.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: KRX `MDCSTAT01501`(전종목 시세 CSV, `trdDd` 날짜 인자)에서 날짜별 상장주식수를 받아 `shares_outstanding_history` 에 `source='krx'` 로 넣는다 —
  키움 `ka10001` 이 현재 스냅숏만 주는 문제의 point-in-time 백필용으로 만들었다.
- **호출자**: `dags/daily_krx_shares.py` — **`schedule=None`(수동 트리거 전용)**, `--date <오늘> --db <DSN>`. `weekly_delisted_stocks.py` 는 docstring 에서 언급만 한다.
- **운영 상태**: **사용 불가**. 2026-08-15 실측부터 KRX 가 MDCSTAT 계열에 회원 로그인을 요구해 OTP 자리에 `LOGOUT` 을 준다. 그 전 22회 실행이 `rows=0` 으로 초록이었다(CLAUDE.md §5 사고).
  지금은 `LOGOUT`·짧은 OTP 에 예외를 던진다. 과거 주식수는 `dart_shares`(DART `stockTotqySttus`)가 대신한다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--date` | — | 단일 거래일 YYYY-MM-DD | 오늘(KST, DAG 가 계산) |
| `--from` | — | 백필 시작일 | — |
| `--to` | — | 백필 종료일 | — |
| `--db` | `None` → `default_db_path()` | DSN/sqlite | `timescale_dsn()` |
| `--sleep` | `1.5` | KRX 요청 간 대기(초) | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `OTP_URL`, `DOWNLOAD_URL`, `REFERER`, `UA`, `MARKET_CODE`(`KOSPI→STK`, `KOSDAQ→KSQ`) | 상수(평문 `http://`) |
| `_OPENER`, `_primed` | 모듈 전역 쿠키 opener·플래그 |
| `_prime` | `() -> None` |
| `_to_int` | `(s) -> int \| None` |
| `parse_snapshot` | `(csv_text) -> list[(code, shares)]` |
| `_post` | `(url, data, *, retries=3) -> bytes \| None` |
| `_decode` | `(raw: bytes) -> str` |
| `fetch_snapshot` | `(mkt_id, trd_dd) -> list[(code, shares)]` |
| `_trading_dates` | `(con, start, end) -> list[str]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **날짜**: `--date` 하나, 또는 `daily_bars` 의 DISTINCT 거래일(`--from`~`--to`, 기본 1900~2999). 없으면 `no trading dates to process`, exit 0.
2. **세션**: `_prime` 이 `GET http://data.krx.co.kr/` 로 쿠키를 심는다(실패해도 무시).
3. **입력**: 날짜 × 시장(STK·KSQ)마다 `POST GenerateOTP/generate.cmd`(locale·mktId·trdDd·share=1·money=1·url=`dbms/MDC/STAT/standard/MDCSTAT01501`) →
   OTP 가 `LOGOUT` 이거나 16자 미만이면 **`RuntimeError`** → 아니면 `POST download_csv/download.cmd`(code=OTP). 요청마다 3회 재시도(1초), 시장 사이 `--sleep`.
4. **파싱**: euc-kr → cp949 → utf-8-sig → utf-8 순 디코딩. CSV 머리행에서 `종목코드`·`상장주식수` 열을 찾고, 행마다 `_to_int`(쉼표·따옴표 제거, `''`/`-`/`N/A` → None, `int(float())`). None 이면 행 제외.
5. **저장**: `(code, iso_date, shares)` → `upsert_shares_outstanding(con, rows, source="krx")` → `_upsert(shares_outstanding_history, SOURCED 컬럼)` DO UPDATE.
   `knowledge_date` 는 넣지 않는다(NULL — 키움만 `knowledge_date = date`).
6. **출력**: 날짜마다 `[YYYY-MM-DD] codes=N total=N`, 끝에 `DONE dates=N rows=N`. exit 0(OTP 거부 시 1).

## 4. 함수별 상세

### `_prime()`
- 전역 `_primed` 로 1회만. 예외는 삼킨다 — 이후 OTP 가 `LOGOUT` 이면 3단계 예외로 드러난다.

### `_to_int(s)`
- NULL ≠ 0 을 지킨다(`-`·빈 값 → None). `"1.5e3"` 같은 지수 표기도 `float` 경유로 받는다.

### `parse_snapshot(csv_text)`
- 순수 함수. 행이 2개 미만·필수 열 없음 → `[]`. 행 길이가 짧으면 `IndexError` 를 잡고 건너뛴다.

### `_post(url, data, *, retries)`
- **모든 예외**를 삼키고 1초 쉬고 재시도, 끝내 `None`. 4xx/5xx·네트워크를 구분하지 않는다.

### `_decode(raw)`
- 인코딩 후보를 차례로, 끝까지 실패하면 utf-8 `replace`.

### `fetch_snapshot(mkt_id, trd_dd)`
- OTP 가 `None`(요청 실패)이면 **`[]`**(§6). OTP 거부면 예외. 다운로드가 `None` 이면 `[]`.

### `_trading_dates(con, start, end)`
- `fetchall` + `?` 파라미터(백엔드 공통). Postgres `date` → `str()` 로 ISO.

### `main()`
- 위 흐름. 날짜별로 rows 가 있을 때만 upsert. 0행 날짜도 진행(가드 없음).

## 5. 불변식·규약

- **멱등**: `shares_outstanding_history` 키(테이블 PK) upsert.
- **원천 표시**: `source='krx'` 명시 — 안 주면 DDL 기본값 `kiwoom` 이 박혀 원천이 둔갑한다(실측 `krx 0` 사고).
- **point-in-time**: `date` = `trdDd`(그날 상장주식수). `knowledge_date` NULL — 소비자는 `coalesce(knowledge_date, date)` 로 읽는다(docs/schema.md).
- **빈 응답(§5)**: 로그인 벽(OTP 거부)은 예외. 그 밖의 빈 응답(요청 실패·빈 CSV)은 0행으로 통과.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Info(운영) | 원천이 로그인 벽 뒤로 가 사용 불가, DAG 는 `schedule=None` | `fetch_snapshot` 의 `LOGOUT` 예외, `dags/daily_krx_shares.py` | 의도된 상태 |
| Low | OTP 요청 자체가 실패(`_post` → None)하거나 CSV 가 비면 `[]` 로 넘어가 `DONE rows=0` exit 0 — 로그인 벽 가드는 있지만 "네트워크 실패·빈 CSV" 는 여전히 초록 0행 | `fetch_snapshot` 의 `if otp_raw is None: return []`, `... if csv_raw else []`; `main` 에 0행 가드 없음 | **신규**. 수동 전용이라 영향 작다. 되살린다면 날짜별 0행을 예외로 |
| Low | 평문 `http://` 로 요청 — 응답 변조 시 잘못된 주식수가 point-in-time 표에 들어갈 수 있다 | `OTP_URL`·`DOWNLOAD_URL`·`REFERER`·`_prime` | 신규. 되살린다면 `https://` |
| Info | `_post`·`_prime` 이 모든 예외를 삼켜 원인을 숨긴다 | `except Exception: pass/sleep` | 문서화 |
| Info | 모듈 docstring 의 `kq-collect-krx-shares` 콘솔 스크립트는 이 레포에 없다(`python -m collectors.krx_shares`) | docstring | 문서 정정 대상 |

## 7. 테스트 커버리지

`tests/test_krx_shares.py`(6건): `parse_snapshot` 추출·누락 스킵·빈/열 없음·쉼표, 로그인 벽(`LOGOUT`) 예외, 잘린 OTP 예외.

공백: `_post` 실패 → `[]` 경로, `main()` 날짜 범위·0행, `_decode` 인코딩 폴백.
