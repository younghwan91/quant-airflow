# dags/monthly_listed_shares_backfill.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: **상장** 종목의 2016~2025 상장주식수를 DART `stockTotqySttus` 로 `shares_outstanding_history`(`source='dart'`)에 백필해 시총 분모가
  다시 비지 않게 유지한다(2026-08-28 전량 백필 뒤 유지 담당). 2026 이후는 `weekly_listed_shares`(키움) 몫.
- 스케줄: `"20 10 1 * *"` — 매월 1일 10:20 KST.
- 켜짐. 쓰는 테이블: `shares_outstanding_history`, `backfill_markers`(DART 013 "보고서 없음" 일 때만).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `monthly_listed_shares_backfill` |
| schedule | `20 10 1 * *` |
| start_date | 2026-08-28 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `shares`, `backfill` |
| 모듈 상수 | `FROM_YEAR="2016"`, `TO_YEAR="2025"` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `backfill_listed_shares` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**backfill_listed_shares** — 키움 없음, `dart_env()`

```
python -m collectors.dart_shares --listed --from-year 2016 --to-year 2025 --db <timescale_dsn()>
```

- 대상: 2016~2025 구간에 `daily_bars` 행이 있는데 그 (종목, 연도)의 주식수가 없는 상장 종목(재개 단위 (종목, 연도), 2026-11-02~).
- `knowledge_date` 는 DART 접수일로 남긴다(`dart_shares` 모듈 docstring) — §3 point-in-time 에 맞다.
- 외부: DART corpCode·stockTotqySttus. 마커는 DART status 013(자료 없음)일 때만 — 라벨을 못 읽은 해는 다음 달 다시 본다.

## 4. 태스크별 상세

- 하는 일: 정상 상태에서 대상이 거의 0 이라 금방 끝난다. 늘어나는 계기: `combined --update` 가 신규 편입 종목 과거 일봉을 깊게 받을 때, DB 복구.
- 실패 시: 10분 뒤 1회 재시도 → 최종 실패 `alert_task_failure`. 다음 기회는 한 달 뒤 — 실패가 사람 눈에 안 띄면 한 달 공백이다
  (11:35 헬스체크 `report_failures` 가 당일 잡는다).
- 빈 응답: 끝에 `DONE targets=… 기록=…` 를 찍고 정상 종료. 대상 0 이 정상이라 0행만으로 장애를 가를 수 없다.

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관. 10:20 은 화요일이면 키움 DAG 셋(10:00/10:05/10:10)과 같은 오전이지만 원천이 달라 서로 안 막는다.
  다만 1일이 화요일이면 그 시각 동시 태스크가 `PARALLELISM=5` 에 닿는다(short_credit·catchup·daily_news 2·listed_shares) — 잠깐 큐에서 기다릴 수 있다(무해).
- §3: 과거 연도 행은 `shares_outstanding_history` 압축 청크로 들어간다(백필 특성상 불가피, 대상이 적어 비용 작음).
- `TO_YEAR="2025"` 고정: 2026 년 연간 행은 키움 주간 스냅숏이 2026 초부터 쌓아 중복 수집을 피한다는 설계다. 2027 년이 되어도 상한을 올릴 필요는 없다(같은 이유).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| — | Low | docstring 이 삭제된 `collectors/dart.py` 의 키 로테이션을 인용한다(실제는 `collectors.config.DART_KEY_ENV_VARS`·`collect_keys`) | AUDIT 4절 데드 참조 행 |
| 신규 N-13 | Low | 데코레이터 주석 "스택 오전 창(10:00~11:30) 안" 은 가동 창 시절 서술 | `@dag` 주석 |
| 신규 N-03 | Medium | `execution_timeout` 없음 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_dart_shares.py` 가 수집기(재개 단위·마커·`--listed`)를 본다.
- 공백: DAG 인자(`--listed`·연도 범위) 고정 테스트 없음.
