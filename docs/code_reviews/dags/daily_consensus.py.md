# dags/daily_consensus.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 네이버 금융(FnGuide 출처) 애널리스트 컨센서스(목표주가·투자의견·추정 EPS)의 날짜별 스냅숏을 `consensus`(PK `code, date`)에 쌓아
  컨센서스 개정 시계열을 만든다.
- 스케줄: `"0 17 * * 1-5"` — 평일 17:00 KST. `base_date` 가 항상 전 영업일이라 시각은 데이터에 영향이 없다(docstring 실측).
- 켜짐. 쓰는 테이블: `consensus`. 읽는 것: `daily_bars`(유니버스), `consensus`(최근 커버리지·오늘 이미 받은 종목).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_consensus` |
| schedule | `0 17 * * 1-5` |
| start_date | 2026-07-10 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `consensus` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_consensus` | `DEFAULT_TASK_KW`(retries=1, 10분), timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_consensus** — 키움 로그인 없음, 자격증명 주입 없음(`env` 미지정 → 워커 환경 상속)

월요일(태스크 실행 순간의 `pendulum.now("Asia/Seoul").weekday() == 0`):

```
python -m collectors.naver_consensus --db-table --all-codes --db <timescale_dsn()>
```

화~금:

```
python -m collectors.naver_consensus --db-table --covered-days 90 --db <timescale_dsn()>
```

- `--all-codes`: `daily_bars` 의 `DISTINCT code` 전부(~2,630). `--covered-days 90`: 최근 90일 안에 컨센서스가 실제로 잡힌 종목(~650).
- 수집기는 `date.today()`(컨테이너 UTC, 17:00 KST = 08:00 UTC 라 KST 와 같은 날)로 `consensus WHERE date = 오늘` 을 읽어 이미 받은 종목을 뺀다
  → 재시도는 남은 종목만 다시 부른다.
- 외부: 네이버 금융 컨센서스 페이지(무인증).

## 4. 태스크별 상세

- 하는 일: 대상 종목마다 네이버 조회 → 세 필드가 전부 None 이면 버리고, 아니면 버퍼에 모아 `upsert_consensus`. 끝에 `DONE date=… rows=n`, 항상 `return 0`.
- 실패 시: 예외로 비정상 종료면 10분 뒤 1회 재시도, 최종 실패에 `alert_task_failure`. 하류 태스크 없음.
- 빈 응답: 조회 대상이 있었는데 0행이어도 exit 0(AUDIT H-03). 화~금 유니버스가 "최근 90일 커버리지" 라 0행이 며칠 이어지면 다음 런의
  유니버스가 줄어 스스로 굳는다(H-03 서술). 월요일 전종목 스윕이 그 굳음을 주 1회 푼다 — 그래서 아래 N-16 이 중요하다.
- `consensus` 는 헬스체크 대상이 아니다(§5) — 실패는 태스크 상태로만 잡힌다.

## 5. 불변식·규약

- §4: `DAG_DEFAULT_ARGS`·`DEFAULT_TASK_KW`·`run_collector`·`timescale_dsn` 준수. 키움 무관이라 시각 겹침 규약 대상 아님.
  17:00 은 `daily_price_adjust`(16:55, DB 6분)와 겹치지만 네이버 HTTP 라 자원 경합이 없다.
- §3 멱등: `(code, date)` upsert. 쓰는 범위는 오늘 하루라 압축 창 문제 없음.
- §5: 0행 성공을 막지 않는다(H-03).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-03 | High | 조회했는데 0행이어도 `DONE rows=0` exit 0, 헬스체크 비대상 | `collectors.naver_consensus.main` |
| 신규 N-16 | Low | 월요일 판정을 논리 날짜가 아니라 벽시계 `pendulum.now("Asia/Seoul")` 로 한다 — 월요일 런을 화요일 이후 Clear 로 다시 돌리면 `--covered-days 90` 경로를 타 그 주 전종목 스윕(신규 커버리지 탐지)이 빠진다. `data_interval_end` 기준(`get_current_context()["data_interval_end"].in_tz("Asia/Seoul")`)이면 재실행에도 같은 결정이 나온다. 월요일 공휴일에도 스윕은 돈다(무해) | `collect_consensus` `is_monday` |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 네이버 응답이 걸리면 무한 running, 다음 런 차단 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| — | 정보 | docstring 의 "스택 가동 시간을 줄인다" 는 가동 창 시절 근거다(24/7 전환 뒤 의미 없음). 시각 선택 자체는 여전히 무해하다 | 모듈 docstring |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_naver_consensus.py` 가 수집기(유니버스 쿼리 등)를 본다.
- 공백: 요일 분기(월=`--all-codes`) DAG 테스트 없음, 0행 종료코드 테스트 없음(H-03).
