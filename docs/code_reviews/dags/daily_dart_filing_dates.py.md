# dags/daily_dart_filing_dates.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: DART 실적 공시 **접수일**을 `earnings_disclosures`(migration 020)에 증분으로 넣는다. swing-it 전진 팔(`pead_rank_F1`)이 분기별
  정기보고서 유무를 이 테이블로 판단한다. 2026-10-12 백필 뒤 정기 수집이 없어 `max(rcept_dt)` 가 멈췄던 구멍을 막는 DAG다(12-06 추가).
- 스케줄: `"10 20 * * 1-5"` — 평일 20:10 KST.
- 켜짐(첫 런은 2026-12-07 20:10 예정 — 헬스체크 `EARNINGS_DISCLOSURES_FIRST_RUN_CUTOFF` 와 짝). 쓰는 테이블: `earnings_disclosures`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_dart_filing_dates` |
| schedule | `10 20 * * 1-5` |
| start_date | 2026-11-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `earnings` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_filing_dates` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_filing_dates** — 키움 없음, `dart_env()`(`DART_API_KEY` + 있으면 `DART_API_KEY_2..4`)

```
python -m collectors.dart_filing_dates --recent-days 14 --max-calls 400 --db <timescale_dsn()>
```

- 창: `until = date.today()`(UTC; 20:10 KST = 11:10 UTC 라 KST 날짜와 같다), `since = until - 13일` — 14 달력일.
- 외부: DART `list.json`(공시 유형 기본 `A,I` — 정기공시·거래소공시), corp_code 없이 접수일 창으로 훑는다. 호출 상한 400.
- 읽는 것: `earnings` 의 `DISTINCT code`(대상 종목 집합). 쓰는 것: `earnings_disclosures` — `insert_earnings_disclosures`(기존 행 보존, 덮지 않음).

## 4. 태스크별 상세

- 하는 일: 창의 공시를 **전부 받은 뒤에만** 넣는다(`collect_window`). 같은 (종목, 기간)의 가장 이른 접수본을 고른다(`earliest`).
- 빈 응답: 14일 창이 통째로 비면 `RuntimeError`(§5 준수). `QuotaExhausted`(상한·일한도)는 아무것도 안 쓰고 올려 태스크를 실패시킨다.
  `DART_API_KEY` 가 없으면 `return 2`.
- 실패 시: 10분 뒤 1회 재시도 → 최종 실패에 `alert_task_failure`. 다음 런이 14일 창으로 같은 구간을 다시 덮는다(2주 이상 멈추면
  `--window-since` 로 수동).
- DART 일한도 공유: `daily_earnings`(16:00)·`daily_news`(10:05·16:05)·`premarket_news_judgment`(08:45)·주간·월간 DART 백필과 키 풀을 나눠 쓴다.
  상한 400 은 실측 19~116 호출보다 넉넉하다.

## 5. 불변식·규약

- §4 헬퍼 준수. 키움 무관 — 시각 규약 대상 아님. 20:10 엔 다른 DAG 가 없다(19:00 `daily_bars_raw` 는 ~19:50 종료, 재시도 경로면 겹치지만 자원 경합 없음).
- §4 start_date: 11-01 로 넉넉히 과거.
- §3 멱등: insert-or-nothing. `earnings_disclosures` 압축 정책은 이 리뷰 범위 밖이지만 쓰는 행은 최근 14일 접수분이다.
- §5: 빈 창 예외, 헬스체크 `report_earnings_disclosures`(성공 런 96시간·`max(rcept_dt)` 40일)로 "실행 0회" 도 잡는다 — 이 레포에서 드물게 §5 를 다 갖춘 DAG다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-02 | Medium(이 DAG 엔 부분) | 20:10 시작이라 18:10 헬스체크 `report_failures` 에 영영 안 잡힌다. 다만 `report_earnings_disclosures` 의 96시간 성공 런 검사가 나흘 안에 잡는다 — 하루 이틀 실패는 웹훅 없으면 `alerts.log` 에만 | `daily_health_check.sh` `report_failures`·`report_earnings_disclosures` |
| 신규 N-03 | Medium | `execution_timeout` 없음 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| M-01(연관) | Medium | 이 테이블이 매일 채워지면 `earnings_backfill --knowledge-date avail` 의 마감일 대신 실제 접수일을 쓸 수 있다 — 고칠 곳은 `dart_earnings` | AUDIT M-01 |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_dart_filing_dates.py`(수집기 창 모드·빈 창 예외 등), `tests/test_earnings_disclosures_monitor.py`(헬스체크 감시 7건).
- 공백: DAG 인자(`--recent-days 14`·`--max-calls 400`) 고정 테스트 없음.
