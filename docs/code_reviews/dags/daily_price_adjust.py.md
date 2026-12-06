# dags/daily_price_adjust.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 평일마다 `daily_bars_adjusted` 를 전량 재계산해 이번 주 행을 채운다(토요일 `weekly_price_adjust` 만으로는 월~금 행이 없었다 — 실측
  2026-08-27). 계산 코드는 swing-it 의 `swing_it.price_adjust`(라이브 마운트)다.
- 스케줄: `"55 16 * * 1-5"` — 평일 16:55 KST. 이 시각은 "가장 이른 시작" 이고, 순서 보장은 `ExternalTaskSensor` 가 한다.
- 켜짐. 쓰는 테이블: `daily_bars_adjusted`. 읽는 것: `daily_bars` 전량(~572만 행), 피크 RSS ~5.19GB(실측), ~6분 23초.
- 같은 명령을 `daily_finalize.rebuild_adjusted`(화~토 06:30, 확정치 뒤)와 `weekly_price_adjust`(토 10:40)도 돈다. 이 DAG 가 만든 T 행은 잠정
  일봉 기반이라 다음 날 06:30 에 다시 만들어진다.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_price_adjust` |
| schedule | `55 16 * * 1-5` |
| start_date | 2026-08-27 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` — 센서도 콜백을 받는다 |
| tags | `swing-it`, `maintenance`, `price-adjust` |

| task_id | 종류·인자 | 의존 |
|---|---|---|
| `wait_for_daily_bars` | `ExternalTaskSensor`: `external_dag_id="daily_collection"`, `external_task_id="collect_both"`, `execution_delta=55분`, `mode="reschedule"`, `poke_interval=120`, `timeout=20*60`, `soft_fail=False`. `allowed_states`·`failed_states`·`check_existence` 기본값(`["success"]`·None·False), retries 기본 0 | 시작 |
| `rebuild_adjusted` | `@task(**DEFAULT_TASK_KW)`(retries=1, 10분), timeout 없음 | `wait_for_daily_bars >>` |

## 3. 데이터 흐름 명세

**wait_for_daily_bars** — Airflow 메타DB 의 `task_instance` 만 읽는다. 논리 날짜 정렬: 두 DAG 모두 평일 크론이라 이 DAG 의 런 논리 날짜
(직전 평일 16:55)에서 55분을 빼면 `daily_collection` 의 같은 날 런 논리 날짜(직전 평일 16:00)가 된다 — 월요일 런(논리 날짜 금 16:55 → 금 16:00)도 맞는다.

**rebuild_adjusted** — 자격증명 없음. `env={**os.environ, "PYTHONPATH": "/opt/swing-it/src"}`, `cwd="/opt/swing-it"`

```
python -m swing_it.price_adjust --rebuild-db --db <timescale_dsn()>
```

읽는 것: `daily_bars` 전량. 쓰는 것: `daily_bars_adjusted`(자연키 `(code, date)` upsert — 매일 전 이력을 다시 쓴다).

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `wait_for_daily_bars` | 2분마다 `collect_both` 가 success 인지 본다. 기다리는 동안 슬롯을 놓는다(reschedule) | 20분(≈17:15) 안에 success 가 안 보이면 `AirflowSensorTimeout` → failed → 콜백 알림. `rebuild_adjusted` 는 `upstream_failed`. 상류가 **최종 실패**해도 `failed_states` 가 없어 timeout 까지 20분을 다 기다린 뒤 "센서 시간 초과" 로 실패한다 |
| `rebuild_adjusted` | 조정가 전량 재계산 | 재시도 1회(10분 뒤, 또 ~6분·5GB) → 최종 실패 콜백. swing-it 쪽 import 오류(2026-09-14 사고)는 재시도로 안 낫는다 |

- 센서가 timeout 으로 빠진 날: 그날 T 의 조정가는 저녁 동안 없다 → 다음 날 06:30 `daily_finalize.rebuild_adjusted` 가 확정치로 만든다. 즉 "다음 평일
  런이 메운다" 는 docstring 보다 빨리, 다음 날 07:30 전후에 메워진다.

## 5. 불변식·규약

- §4 "DAG 사이 순서는 시계가 아니라 `ExternalTaskSensor`" 를 지킨다. `soft_fail=False` 로 조용한 스킵을 거부한다(§5).
- 키움 없음. 메모리 경합: 근거로 든 `daily_sharadar`(17:30, DuckDB)는 2026-09-14 부터 `schedule=None` 으로 꺼져 있다. 지금 17:00~17:30 의
  이웃은 `daily_consensus`(17:00, 네이버 ~1분)·`daily_toss_company_news`(17:10, HTTP)뿐이다.
- §7: swing-it 작업 트리를 그대로 실행 — 버전 핀 없음. `price_adjust.py` 의존이 numpy·pandas 밖으로 나가면 여기서만 죽는다.
- 주석의 "PARALLELISM 이 3 인 서버" 는 지금 compose 값 5 와 다르다(ARCHITECTURE "확인 필요"). reschedule 모드 선택 자체는 여전히 맞다.
- docstring 의 "`wait_and_stop.sh` 의 `report_failures()` 에 걸려야 다음날 사람이 본다" 는 레거시다 — 지금은 `daily_health_check.sh`
  `report_failures`(18:10)가 같은 날 본다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-03 | Medium | **남음(#58 범위 밖)**: `swing_it.price_adjust` 는 `env:` 센티널을 몰라 `hide_db_dsn` 이 이 argv 는 그대로 둔다 — swing-it 쪽이 `env:` 를 풀거나 `KR_QUANT_DB` 폴백을 지원해야 닫힌다. 원래: argv 에 DSN — 게다가 다른 레포 코드(swing-it)에 넘긴다 | `rebuild_adjusted` |
| 신규 N-05 | Low | `failed_states` 미설정 — `collect_both` 가 최종 실패해도 센서는 20분을 다 기다린 뒤 "시간 초과" 로 실패해, 알림 원인이 상류 실패가 아니라 센서 timeout 으로 보인다. `failed_states=["failed", "upstream_failed"]` 를 주면 즉시 실패한다(재시도 대기 중인 상류는 `up_for_retry` 라 오판하지 않는다) | `wait_for_daily_bars` |
| 신규 N-06 | Low | `timeout=20분`(17:15)의 근거 — `daily_sharadar` 17:30 DuckDB 와의 OOM 회피 — 가 Sharadar 꺼짐으로 사라졌다. `collect_both` 재시도 경로(최대 ~17:46 종료)면 지금도 그날 조정가를 건너뛴다. 다음 날 06:30 이 메우므로 영향은 "T 저녁에 조정가를 읽는 쪽"(swing-it 저녁 신호)뿐이다 — timeout 을 늘릴지, 주석만 고칠지 정할 일이다 | `wait_for_daily_bars` 주석·`timeout` |
| 신규 N-03 | Medium | `rebuild_adjusted` 시간 상한 없음 — 실측 6분짜리인데 걸리면 다음 날 런과 06:30 `daily_finalize` 의 같은 재계산과 겹쳐 5GB×2 가 된다 | `@task(**DEFAULT_TASK_KW)` |
| 신규 N-13 | Low | docstring 의 `wait_and_stop.sh` `report_failures()` 참조, "PARALLELISM 3" 주석이 낡았다 | 모듈 docstring, 센서 주석 |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만. 센서 인자(`execution_delta` 와 두 스케줄의 정렬)는 어디서도 검증하지 않는다 — 한쪽 스케줄만 바꾸면 센서가 존재하지 않는
  런을 기다리다 매일 timeout 이 된다(`check_existence=False`).
- `swing_it.price_adjust` 는 swing-it 레포에서 테스트한다.
- 공백: `execution_delta == daily_collection 과 이 DAG 의 cron 시각 차` 를 AST 로 확인하는 테스트가 있으면 스케줄 변경 때 센서가 조용히 어긋나는 것을 막는다.
