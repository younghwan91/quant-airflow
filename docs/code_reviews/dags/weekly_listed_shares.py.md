# dags/weekly_listed_shares.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 키움 ka10001 로 현재 상장 종목의 상장주식수 스냅샷을 주 1회 쌓는다(과거 백필 불가 — 현재 시점만 준다). 시총 분모의 2026년 이후 원천.
- 스케줄: `"10 10 * * 2"` — 화요일 10:10 KST. 화요일인 이유: 10:00 `daily_short_credit`(ka10014/13, ~48분)과 TR 버킷이 달라 겹쳐 돌면 둘이
  한 작업 시간에 끝난다(월요일이면 48분이 오전 창을 혼자 늘렸다 — 창 시절 근거).
- 켜짐. 쓰는 테이블: `shares_outstanding_history`(`source='kiwoom'`, `date` = 수집일), `stocks`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `weekly_listed_shares` |
| schedule | `10 10 * * 2` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_listed_shares` | `DEFAULT_TASK_KW`(retries=1, 10분) | 단독 |

## 3. 데이터 흐름 명세

**collect_listed_shares** — 키움 ●, `kiwoom_env()`

```
python -m collectors.listed_shares --market all --prod --db <timescale_dsn()>
```

원천: ka10099(유니버스 → `stocks`), ka10001(종목당 1회, 2,628요청 / 실측 48분 38초). 쓰는 것: `shares_outstanding_history`
(`upsert_shares_outstanding(..., source="kiwoom")`, 100종목 버퍼). 빈 값은 0 이 아니라 따로 거른다(AUDIT M-05 가 이 수집기만은 함정을 피한다고 적음).

## 4. 태스크별 상세

- 하는 일: 전종목 ka10001 → 상장주식수 upsert. 수집일 날짜로 찍히므로 `knowledge_date` 개념은 수집일 = 관측일이다.
- 실패 시: 종목별 실패를 세고 exit 0(AUDIT H-01) → 토큰 무효로 전부 실패해도 초록. 예외면 재시도 → 콜백.
- 헬스체크 `report_coverage` 의 `shares_outstanding` 줄은 "최근 7일 행 없는 종목 수" 를 표로만 찍고 경보 임계값이 없다.

## 5. 불변식·규약

- §4 공용 헬퍼 사용.
- §4 키움 시각 — 이 DAG 가 "5분 간격 가드" 문장의 출처다. 화요일 10:00 `daily_short_credit`(~48분)·10:05 `daily_collection_catchup` 과 같은
  앱키로 로그인한다. docstring 은 "로그인이 같은 순간에 겹치면" 나중 쪽이 앞 토큰을 무효화한다고 적지만, 같은 레포의 `daily_collection` 주석은
  "나중에 로그인한 쪽이 먼저 받은 토큰을 무효화" 한다고 적는다. 후자가 맞다면 10:10 로그인은 10:00 세션의 토큰을 죽이고, 두 세션이 동시에
  48분을 버티는 것은 kiwoom-client 의 `return_code 3` 자동 재발급 덕이다(신규 N-07). 어느 쪽이든 "5분 간격이 8005 를 막는다" 는 설명은
  메커니즘을 정확히 적지 않는다.
- 첫째 화요일이 1일이면 10:20 `monthly_listed_shares_backfill`(DART)까지 겹쳐 PARALLELISM 5 에 닿는다(short_credit·catchup·daily_news 두 수집·
  이 DAG = 5) — 뒤 것은 큐에서 기다린다. 데이터 문제는 아니다.
- §3: 매주 한 날짜 행만 쓴다 — 압축 창 문제 없음.
- 시간대: 10:10 KST = 01:10 UTC, 같은 날짜 — 수집일이 맞게 찍힌다(C-01 무관).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-01 | High | 종목별 실패 exit 0 | `collectors.listed_shares.main` `return 0` |
| H-02 | High | 빈 유니버스 성공 | `kiwoom_cli.build_universe` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | `collect_listed_shares` |
| 신규 N-07 | Low(확인 필요) | 5분 간격 가드 설명과 토큰 무효화 메커니즘이 레포 안에서 서로 다르게 적혀 있고, 실제로는 세션이 겹친다. 이미지의 kiwoom-client 가 `return_code 3` 에서 재발급하는지 확인하고, 재발급 핑퐁(두 프로세스가 번갈아 토큰을 갈아치우는 것)이 요청 수를 늘리는지 로그로 잰다 | docstring "10:05 와의 5분 간격", `daily_collection.collect_sector` 주석 |
| 신규 N-03 | Medium | 시간 상한 없음 | `@task(**DEFAULT_TASK_KW)` |
| 신규 N-13 | Low | "컨테이너 기동(10:00) 10분 후", "오전 창" 은 24/7 전환 전 서술 | docstring, `schedule` 주석 |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_listed_shares.py`: 수집기 파싱·빈 값 처리.
- 공백: 종료코드(H-01), DAG 시각 사이 간격(10:00/10:05/10:10)을 고정하는 테스트 없음 — §4 가 "줄이면 안 된다" 고 적는 값인데 코드로 지켜지지 않는다.
