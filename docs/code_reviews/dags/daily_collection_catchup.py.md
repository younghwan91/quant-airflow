# dags/daily_collection_catchup.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 전날 16:00 `daily_collection` 에서 실패해 뒤처진 종목만 골라 일봉·수급을 다시 받는다. `combined --update` 가 종목별로
  "시장 최신 **완료** 거래일" 이 이미 있으면 API 를 부르지 않으므로, 정상인 날은 DB 조회 두 번으로 끝난다(2026-08-25 수정 이후).
- 스케줄: `"5 10 * * 1-5"` — 평일 10:05 KST. 주석의 "컨테이너 기동(10:00) 직후" 는 24/7 전환(2026-09-11) 전 문장이다.
- 켜짐. 쓰는 테이블: `stocks`, `daily_bars`, `supply_demand`(뒤처진 종목만, 그 종목은 **전 이력**).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_collection_catchup` |
| schedule | `5 10 * * 1-5` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `catchup_both` | `DEFAULT_TASK_KW`(retries=1, 10분), timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**catchup_both** — 키움 로그인 ●, `kiwoom_env()`

```
python -m collectors.combined --market all --prod --rate 0.9 --update --db <timescale_dsn()>
```

- `--daily-days`·`--sd-days` 를 넘기지 않는다 → 기본값 `--daily-days 0`(ka10081 이 주는 전부, ~573봉)·`--sd-days 100`.
  `--update` 라 이 기본값은 **뒤처진 종목에만** 적용된다 — 깊은 구멍을 메우는 게 이 DAG 의 목적(docstring).
- 읽는 것: `daily_bars`·`supply_demand` 종목별 최신일(`codes_current_as_of` 로 한 번에), 프로브용 ka10081 1회(`_market_latest_date`).
- 원천: ka10099, ka10081, ka10059. 쓰는 것: `stocks`, `daily_bars`, `supply_demand`.

## 4. 태스크별 상세

- 하는 일: 유니버스 전체를 훑되, 일봉·수급 각각 최신 완료 거래일이 있으면 그 TR 을 건너뛴다. 10:05 는 장중이라 프로브가 오늘
  미완성 캔들을 최신으로 잡지 않게 고쳐졌다(`tests/test_combined.py` 가 고정). `--update` 는 오늘 진행 중인 수급 행도 쓰지 않는다.
- 실패 시: 실패율 > 20% 면 exit 1 → 10분 뒤 재시도 → 최종 실패 콜백. 정상 날은 몇 초라 재시도 비용이 작다.
- 빈 응답: 유니버스 0종목이면 `attempted == 0` 으로 성공(AUDIT H-02). 뒤처진 종목이 0인 정상 날도 `done=0` 성공이라 둘을 구분할 수 없다
  — 로그의 `skip=` 수로만 보인다.

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 단독 태스크라 DAG 안 직렬 문제 없음.
- §4 DAG 사이 키움 시각(평일 오전): 10:00 `daily_short_credit`(화~토, ~48분) 세션이 살아 있을 때 10:05 에 로그인한다. 화요일엔 10:10
  `weekly_listed_shares` 가 또 로그인한다. 5분 간격은 로그인 순간만 떼어 놓는다(신규 N-07).
- §3 쓰기 창: 뒤처진 종목은 전 이력(~2.5년) 일봉과 100일 수급을 쓴다 — 압축 경계 30일을 넘는 쓰기다. 의도된 예외지만, 많은 종목이
  뒤처진 날(16:00 수집 통째 실패)엔 전종목 × 573봉이 압축 청크 해제·재압축을 부른다(`daily_collection` 주석이 경고한 바로 그 churn).
  그날은 정상 경로인 `daily_finalize`(--daily-days 3)·다음 16:00(--daily-days 15)로 충분하므로, `--update` 뒤처짐 기준을 "N일 이상" 으로
  두지 않는 한 이 비용은 피할 수 없다.
- §5: 정상 날 rows=0 이 정상이라 "매일 rows=0 은 장애" 규칙의 예외다 — 로그만으로 정상/장애를 못 가른다.
- 시간대: 10:05 KST = 01:05 UTC, 날짜가 같다. 다만 `_market_latest_date` 의 `now_hhmm < "1540"` 비교는 컨테이너 UTC 시계를 쓰므로
  01:05 로 읽힌다(AUDIT C-01 이 지적한 비교). 10:05 KST 실행에서는 어느 쪽이든 "장중" 으로 판정돼 결과가 같지만, 16:00 KST 이후 수동 실행이면
  UTC 07:00 이라 여전히 장중으로 보고 오늘 완성 봉을 버린다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| C-01 | Critical(이 DAG 엔 낮음) | 컨테이너 UTC 시계 — `_market_latest_date` 의 시각 비교가 수동 실행 시각에 따라 틀린다 | `collectors.daily_bars._market_latest_date` |
| H-02 | High | 0종목 유니버스가 성공 | `kiwoom_cli.build_universe`, `combined.main` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | `"--db", timescale_dsn()` |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 걸리면 다음 키움 시각(16:00 `daily_collection`)과 겹친다 | `@task(**DEFAULT_TASK_KW)` |
| 신규 N-07 | Low(확인 필요) | 10:00 `daily_short_credit` 세션 중 로그인 | 스케줄 `5 10 * * 1-5` |
| 신규 N-13 | Low | 주석 "컨테이너 기동(10:00) 직후" 는 24/7 전환 전 문장 | `schedule` 주석 |
| 관찰 | — | 정상 0건과 유니버스 0건이 같은 성공으로 보인다 | `combined.main` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_combined.py` 가 이 DAG 의 경로(`--update`)를 집중적으로 본다: 장중 프로브, 장후 인정, 프로브 실패 폴백, 테이블별 최신 판정,
  양쪽 최신이면 API 0회, 수급만 낡으면 ka10059 만, 미완성 캔들 차단, 최신 판정 쿼리 2회, 진행 중 수급 행 미기록.
- 공백: 이 DAG 의 인자 집합(특히 `--sd-days` 기본 100·`--daily-days` 기본 0 이 뒤처진 종목에 적용되는 것)을 고정하는 테스트 없음.
