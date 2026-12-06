# dags/weekly_price_adjust.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 토요일에 `daily_bars_adjusted` 를 전량 재계산한다. 평일 짝(`daily_price_adjust`)과 다른 점은 **기다리는 대상** — 이쪽은
  `weekly_delisted_stocks` 의 폐지 종목 시세 백필(`backfill_delisted_bars`)이 끝난 뒤에 돌아, 새 폐지 종목 이력을 조정가에 넣는다.
- 스케줄: `"40 10 * * 6"` — 토요일 10:40 KST.
- 켜짐. 쓰는 테이블: `daily_bars_adjusted`. 읽는 것: `daily_bars` 전량(네이버 폐지 종목 행 포함).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `weekly_price_adjust` |
| schedule | `40 10 * * 6` |
| start_date | 2026-07-12 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `swing-it`, `maintenance`, `price-adjust` |

| task_id | 종류·인자 | 의존 |
|---|---|---|
| `wait_for_delisted_bars` | `ExternalTaskSensor`: `external_dag_id="weekly_delisted_stocks"`, `external_task_id="backfill_delisted_bars"`, `execution_delta=35분`, `mode="reschedule"`, `poke_interval=120`, `timeout=90*60`, `soft_fail=False`; `failed_states` 없음, retries 0 | 시작 |
| `rebuild_adjusted` | `@task(**DEFAULT_TASK_KW)`(retries=1, 10분) | `wait_for_delisted_bars >>` |

## 3. 데이터 흐름 명세

**wait_for_delisted_bars** — 메타DB `task_instance`. 두 DAG 모두 토요일 주간 크론이라 논리 날짜(직전 토요일 10:40 → 10:05)가 35분 차로 정렬된다.

**rebuild_adjusted** — 자격증명 없음, `PYTHONPATH=/opt/swing-it/src`, `cwd=/opt/swing-it`

```
python -m swing_it.price_adjust --rebuild-db --db <timescale_dsn()>
```

쓰는 것: `daily_bars_adjusted`. 실측 6분 23초 / 피크 5.19GB.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `wait_for_delisted_bars` | 폐지 시세 백필 성공을 2분마다 확인, 최대 90분(≈12:10) | timeout → failed → 콜백. 상류 최종 실패여도 90분을 다 기다린다(N-05). `rebuild_adjusted` 는 `upstream_failed` — "반쯤 채운 daily_bars 로 만드느니 이번 주를 거른다" |
| `rebuild_adjusted` | 전량 재계산 | 재시도 1회 → 콜백 |

- 기다리는 대상은 `backfill_delisted_bars` 하나다. 같은 DAG 의 `backfill_delisted_shares`·`backfill_delisted_flow` 는 조정가 입력이 아니라
  기다리지 않는다(맞다).
- 토요일엔 06:30 `daily_finalize.rebuild_adjusted` 가 이미 금요일 확정치로 조정가를 만들었다. 이 런이 다시 만드는 이유는 그날 10:05 에 새로
  들어온 폐지 종목 행뿐이다. 센서가 timeout 으로 빠진 주는 다음 화요일 06:30(`daily_finalize`)이나 월요일 16:55(`daily_price_adjust`)가
  전량 재계산하며 그 행을 넣는다 — docstring 의 "다음 주 런이 어차피 재계산" 보다 빠르다.

## 5. 불변식·규약

- §4 `ExternalTaskSensor` 규약의 원조(35분 간격이 175.3분짜리 태스크에 깨진 실측). `soft_fail=False`.
- 키움 없음. 토요일 10:00 `daily_short_credit`(키움)·10:05 `weekly_delisted_stocks`(네이버·DART)와 겹치지만 자원 경합은 메모리뿐이다.
- docstring 의 "스택 기동(cron 0 10 * * *) 이후", "기존 05:00 은 머신이 꺼져 있는 시간" 은 24/7 전환(2026-09-11) 전 서술이다. 지금은 05:00 에도
  돌 수 있지만, 그 경우 `weekly_delisted_stocks`(10:05)를 기다려야 하므로 10:40 이 여전히 자연스럽다.
- 주석의 "PARALLELISM 이 3 인 서버" 는 지금 5.
- §7 swing-it 라이브 마운트 결합 — `daily_price_adjust` 와 같다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-03 | Medium | **남음(#58 범위 밖)**: `swing_it.price_adjust` 는 `env:` 센티널을 몰라 `hide_db_dsn` 이 이 argv 는 그대로 둔다 — swing-it 쪽이 `env:` 를 풀거나 `KR_QUANT_DB` 폴백을 지원해야 닫힌다. 원래: argv 에 DSN | `rebuild_adjusted` |
| 신규 N-05 | Low | `failed_states` 없음 — `backfill_delisted_bars` 가 최종 실패해도 90분 대기 후 "시간 초과" 로 실패한다. 원인이 알림에서 가려진다 | `wait_for_delisted_bars` |
| 신규 N-03 | Medium | `rebuild_adjusted` 시간 상한 없음 | `@task(**DEFAULT_TASK_KW)` |
| 신규 N-13 | Low | docstring·주석의 "스택 기동", "머신이 꺼져 있는 시간", "PARALLELISM 3", "kr-quant" 표현이 낡았다. 또 `weekly_delisted_stocks` 의 `backfill_delisted_bars` 는 retry_delay 20분이라 실패→재시도 경로만으로 35분 간격을 넘는다 — 센서가 있어 안전하지만 docstring 의 "175.3분" 사례가 유일한 근거처럼 읽힌다 | 모듈 docstring, `schedule` 주석 |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만. 센서의 `execution_delta`(35분)와 두 DAG 의 cron 차를 확인하는 테스트 없음 — `weekly_delisted_stocks` 의 시각만 바꾸면
  매주 90분 timeout 이 된다.
- `swing_it.price_adjust` 는 swing-it 레포 쪽.
