# collectors/naver_consensus.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 네이버 금융(FnGuide 원천) 애널리스트 컨센서스 — 목표주가 평균·투자의견 평균·기준일·예상 EPS·직전 EPS·추정 연도 — 의
  **현재 스냅숏**을 매일 `consensus` 에 `(code, date=수집일)` 로 쌓아 개정 시계열을 만든다. 요청·파싱은
  krx-fundamentals-client `NaverConsensusScraper` 가 하고, 이 파일은 유니버스·동시성·적재·CLI 만 맡는다.
- **호출자**: `dags/daily_consensus.py`(평일 17:00 KST) — 월요일 `--db-table --all-codes`, 화~금 `--db-table --covered-days 90`.
- **운영 상태**: 가동 중. `consensus` 는 헬스체크 대상이 아니다(CLAUDE.md §5).

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--out` | `None` | CSV 출력(일별 append). `--db-table` 이 없으면 필수 | — |
| `--top-n` | `800` | 90일 평균 거래대금 상위 N | — |
| `--all-codes` | off | `daily_bars` 전 종목 | 월요일 |
| `--covered-days` | `0` | 최근 N일 안에 `consensus` 행이 있던 종목만 | 화~금 `90` |
| `--db-table` | off | CSV 대신 `consensus` upsert | 항상 |
| `--db` | `None` → `default_db_path()` | DSN/sqlite | `timescale_dsn()` |
| `--workers` | `8` | 동시 fetch 수(`asyncio.Semaphore`) | — |

### 심볼

| 심볼 | 시그니처 |
|---|---|
| `_universe_query` | `(args) -> tuple[str, dict]` |
| `_fetch_both` | `async (scraper, sem, code) -> (code, tm, rm, bd, fe, pe, ey)` |
| `_run` | `async (args) -> int` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **유니버스**: `--covered-days N` → `SELECT DISTINCT code FROM consensus WHERE date >= CURRENT_DATE - make_interval(days => %(d)s)`;
   아니면 `storage.universe_query` — `--all-codes` 는 `SELECT DISTINCT code FROM daily_bars`, 기본은 최근 90일 `AVG(trade_value)` 상위 `top_n`
   (`INTERVAL '90 days'`, `%(n)s`). 셋 다 **Postgres 전용 문법**(pyformat 파라미터·`make_interval`·`INTERVAL`).
2. **오늘 이미 받은 코드 제외**: DB 모드 `SELECT code FROM consensus WHERE date = %(d)s`(d = `date.today().isoformat()`), CSV 모드는 파일에서 `r[0] == today` 행의 코드.
3. **입력**: 코드마다 `scraper.fetch_consensus(code)` → `(target_mean, recomm_mean, base_date)`, `scraper.fetch_estimate(code)` → `(fwd_eps, prev_eps, est_year)`.
   동시 실행 ≤ `--workers`, 요청마다 라이브러리 자체 throttle(0.3~1.0초 랜덤). **라이브러리는 모든 예외를 삼키고 `(None, None, None)` 을 돌려준다**
   (krx-fundamentals-client `scrapers/naver.py` 의 `fetch_consensus`·`fetch_estimate` `except Exception` — 로컬 체크아웃 기준).
4. **필터**: `tm`·`rm`·`fe` 가 모두 None 이면 버린다(커버리지 없음 — 그리고 통신 실패도 여기 섞인다).
5. **변환**: `est_year` = `str(ey)`(라이브러리가 4자리 int, 옛 형식 "202612" 에서 바뀜), 나머지는 그대로. `date = today`(ISO).
6. **저장**: `upsert_consensus` → `_upsert(consensus, [code,date,target_mean,recomm_mean,base_date,fwd_eps,prev_eps,est_year], pk=(code,date))` DO UPDATE.
   `as_completed` 순서로 100건마다 flush(크래시 손실 ≤ 1청크), 루프 뒤 잔여 flush.
   CSV 모드는 `[today, code, tm, rm, bd, fe, pe, est_year]`(None → `""`).
7. **출력**: 50건마다 `[i/N] rows=n`, 끝에 `DONE date=YYYY-MM-DD rows=n`. 종료코드 항상 0.

## 4. 함수별 상세

### `_universe_query(args)`
- `getattr(args, "covered_days", 0)` 로 테스트의 Namespace 호환. 주 1회 `--all-codes` 가 신규 커버리지를 잡는다는 전제 — 월요일 실행이 실패하면 그 주에는 새 종목이 안 들어온다.

### `_fetch_both(scraper, sem, code)`
- 세마포어 안에서 두 엔드포인트를 **순차로** 부른다. 예외를 잡지 않는다(라이브러리가 이미 삼킨다는 전제). 라이브러리가 예외를 올리게 바뀌면 `await fut` 에서 전체 실행이 죽고 버퍼(<100행)를 잃는다.

### `_run(args)`
- `pandas.read_sql_query` 로 유니버스·오늘 완료분을 읽는다(psycopg2 연결에 pandas 경고가 날 수 있다).
- CSV 모드에서 `con.close()` 를 먼저 하고, `csv.reader(open(args.out))` 파일 핸들은 닫지 않는다.
- `--db-table` 과 `--out` 을 둘 다 주면 CSV 파일을 열기만 하고 쓰지 않는다.
- `scraper.close()` 는 `finally`, `flush_db()` 는 `finally` 밖 — 중간 예외 시 마지막 청크가 버려진다.
- `today = date.today()` — 컨테이너 UTC 날짜. 17:00 KST = 08:00 UTC 라 같은 날이지만, 09:00 KST 이전 수동 실행은 **전날 날짜**로 찍힌다(AUDIT C-01 이 같은 부류로 이 파일을 열거).

### `main()`
- 인자 검사(`--out` 또는 `--db-table`) 후 `asyncio.run(_run(args))`.

## 5. 불변식·규약

- **멱등**: `(code, date)` upsert. 같은 날 재실행은 이미 받은 코드를 건너뛰고, 받았던 값은 DO UPDATE 대상이 아니다(건너뛰므로).
- **point-in-time**: `date` = 수집일(스냅숏을 본 날). 원천 `base_date` 는 컨센서스 기준일(전 영업일). 과거로 복사하지 않는다.
- **NULL ≠ 0**: 세 필드 모두 None 이면 행을 만들지 않는다. 일부만 None 이면 NULL 로 저장.
- **빈 응답(§5)**: 가드 없음 — 0행이어도 `DONE rows=0`, exit 0(§6 H-03).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 조회 대상이 있는데 0행이어도 `DONE rows=0` exit 0. 화~금 `--covered-days 90` 유니버스(~650종목)에서 0행은 원천 장애다. 0행이 이어지면 다음 실행의 90일 유니버스가 줄어 스스로 굳는다 | `_run` 끝 `return 0`; 헬스체크 비대상 | **AUDIT H-03**, 18285dc 미수정. 수정안: `pending and n == 0` 이면 exit 1 + 헬스체크에 `consensus max(date)` |
| Medium | 통신 실패·차단이 "커버리지 없음" 과 구분되지 않는다 — 라이브러리가 예외를 `(None, None, None)` 으로 바꾸고, 이 파일은 그 코드를 조용히 건너뛴다. 부분 장애(예: 30% 실패)는 rows 가 줄 뿐 어디에도 안 남는다. 그리고 **그 코드는 그날 행이 없어** 90일 창 판단에서도 하루 빠진다 | krx-fundamentals-client `fetch_consensus`·`fetch_estimate` 의 `except Exception: ... return None, None, None`(로컬 체크아웃 기준, 이미지 핀은 `@main`), `_run` 의 `if tm is None and rm is None and fe is None: continue` | **신규**(H-03 의 근본 원인 쪽). 수정: 라이브러리가 실패와 "자료 없음" 을 구분해 돌려주게 하고(예외 또는 센티널), 여기서 실패 수를 세어 비율 가드 |
| Low | Postgres 전용 SQL 인데 기본 `--db` 는 sqlite — `--db-table` sqlite 경로는 `%(d)s`·`make_interval` 에서 깨진다 | `_universe_query`·`storage.universe_query`·`_run` 의 `WHERE date = %(d)s` | 신규. 운영 무영향(PG). 테스트는 SQL 문자열·mock 으로만 본다 |
| Low | 09:00 KST 이전 실행은 `date` 가 전날 — 수동 재실행 시 전날 행을 덮는다(DO UPDATE) | `date.today()` | AUDIT C-01 의 같은 부류(이 파일은 열거만 됨). `datetime.now(ZoneInfo("Asia/Seoul")).date()` 로 |
| Info | 모듈 docstring 은 CSV 를 5컬럼(`date,code,target_mean,recomm_mean,base_date`)이라 적지만 실제는 8컬럼 | `_run` 의 `w.writerow([...])` | 문서 정정 대상 |

## 7. 테스트 커버리지

`tests/test_naver_consensus.py`(8건): `universe_query` 전종목·상위 N, 신규 상장 포함, DB 모드 튜플 형태, `--covered-days` 가 `consensus` 를 읽음, `0` 이면 옛 동작,
`_fetch_both` 결합·세마포어 동시성 제한.

공백:
- `_run` 의 0행 종료코드(H-03 수정 시 필수).
- 같은 날 재실행 시 `done` 제외.
- 라이브러리 실패 센티널 처리(신규 Medium).
- CSV 모드 전체.
