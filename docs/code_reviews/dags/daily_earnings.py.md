# dags/daily_earnings.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: DART 분기 실적(순이익·매출·영업이익, 당기·전년동기 쌍)을 최근 2분기만 재확인해 `earnings` 에 upsert 하고, 최근 45일 정정공시를
  다시 받는다. PEAD·SEPA Code 33 의 펀더멘털 입력이다. 과거 이력은 `earnings_backfill` 몫이다.
- 스케줄: `"0 16 * * 1-5"` — 평일 16:00 KST(`daily_collection` 과 같은 시각, 별도 DAG 로 blast radius 분리).
- 켜짐. 쓰는 테이블: `earnings`(point-in-time — `knowledge_date` 로 정정 이력).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_earnings` |
| schedule | `0 16 * * 1-5` |
| start_date | 2026-07-12 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `earnings` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_earnings` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_earnings** — 키움 없음, `dart_env()`

```
python -m collectors.dart_earnings --db-table --multi-batch --all-codes --recent-quarters 2 --corrections-days 45 --db <timescale_dsn()>
```

- `--all-codes`: `daily_bars` 전 종목. `--recent-quarters 2`: 당기·직전 분기만. 이미 있는 (code, period)는 `done_periods` 로 건너뛴다.
- `--multi-batch`: `fnlttMultiAcnt` 로 100종목 묶음(실적 시즌 ~5,270콜 → ~54콜).
- `--corrections-days 45`: DART `list.json` 정기공시 필터로 최근 45일 정정공시를 찾아 이미 있는 행도 다시 받는다. 값이 같으면 쓰지 않는다.
- `--knowledge-date` 를 넘기지 않아 기본 `today` — 오늘 알게 된 값으로 찍힌다(일일 증분에는 맞는 기본값). 날짜는 `datetime.now()`
  (UTC; 16:00 KST = 07:00 UTC 라 같은 날).
- 외부: DART OpenAPI(corpCode·fnlttMultiAcnt·fnlttSinglAcnt·list.json), krx-fundamentals-client `DartScraper`.

## 4. 태스크별 상세

- 하는 일: corp_map 부트스트랩(전 키 로테이션) → 대상 (종목, 분기) 계산 → 묶음 조회 → `upsert_earnings` → 정정 재조회.
- 빈 응답: corp_codes 가 모든 키에서 비면 `RuntimeError`(be0bf6d 사고 뒤 수정). 묶음 경로에서 한도·벤더 장애로 버려진 묶음이 있으면
  `return 1`. 비수기의 `DONE rows=0` 은 정상(받을 분기가 이미 다 있다) — 그래서 0행만으로는 장애를 가를 수 없다.
- 실패 시: 10분 뒤 1회 재시도 → 최종 실패에 `alert_task_failure`. `earnings` 는 헬스체크 신선도 대상이 아니다 — 태스크 상태로만 잡힌다(§5).

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관. 16:00 에 `daily_collection`(키움)과 같이 뜨지만 원천이 달라 서로 안 막는다.
- §3 point-in-time: 정정은 `knowledge_date=today` 로 새 이력. 주석이 적은 대로 정정 재조회를 `earnings_backfill`(avail)에 넣지 않은 것이 맞다.
- §3 압축 창: `earnings` 는 (code, period) 키라 날짜 창 개념이 없다.
- DART 일한도: `daily_news` 16:05, `daily_dart_filing_dates` 20:10 과 같은 키 풀.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-03 | Medium | `execution_timeout` 없음 — DART 소켓이 걸리면 무한 running | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| — | 정보 | `earnings` 실패 감시는 태스크 상태뿐이다(§5). 오후 실패는 18:10 헬스체크 `report_failures` 가 잡는다 | `daily_health_check.sh` |
| — | 정보 | docstring 의 "과거 weekly_earnings.py" 는 지운 파일 언급 — 역사 기록이라 둔다 | 모듈 docstring |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_dart_earnings.py`, `tests/test_dart_knowledge_date.py` 가 수집기(묶음·정정·knowledge_date)를 본다.
- 공백: DAG 인자 조합(`--corrections-days` 를 이 DAG 에만, backfill 엔 없음) 고정 테스트 없음.
