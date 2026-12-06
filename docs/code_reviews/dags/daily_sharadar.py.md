# dags/daily_sharadar.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 미국 Sharadar 벌크 스냅숏(14개 테이블)을 받아 DuckDB 스토어(`/opt/us-data/us_micro.duckdb`)를 새 파일로 짓고 게이트를 통과하면
  원자적으로 갈아끼운다. 이 레포 유일의 비한국 DAG이고 Postgres 에 쓰지 않는다.
- 스케줄: **`schedule=None` — 꺼짐.** 2026-09-14 구독 해지, 09-12 런부터 14개 전부 `HTTP 403`(의도된 상태). 옛 cron `"30 17 * * 2-6"` 은 주석으로 남아 있다.
  스토어는 09-11 빌드 그대로다.
- 쓰는 것: 호스트 `${US_DATA_DIR}` 마운트의 `sharadar/raw`·`us_micro.duckdb`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_sharadar` |
| schedule | `None` |
| start_date | 2026-08-15 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `us`, `sharadar`, `factor` |
| 모듈 상수 | `RAW_DIR="/opt/us-data/sharadar/raw"`, `STORE="/opt/us-data/us_micro.duckdb"` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `download` | `retries=2, retry_delay=10분`(의도적으로 `DEFAULT_TASK_KW` 와 다름), timeout 없음 | 시작 |
| `rebuild` | `retries=1, retry_delay=15분`, timeout 없음 | `download >>` |

## 3. 데이터 흐름 명세

두 태스크 모두 키움 없음, `sharadar_env()`(`SHARADAR_API_KEY` + `PYTHONPATH=/opt/airflow:/opt/opt-portfolio/src`), `--db` 없음.

```
python -m collectors.sharadar_bulk --raw-dir /opt/us-data/sharadar/raw
python -m collectors.sharadar_build --raw-dir /opt/us-data/sharadar/raw --store /opt/us-data/us_micro.duckdb
```

- `download`: 벤더 manifest 의 `modified` 를 대조해 바뀐 테이블만 받는다. `rebuild`: opt_portfolio(`/opt/opt-portfolio/src`, ro 마운트) 를 써서
  새 스토어를 짓고 검증 게이트 통과 시 교체, 실패면 기존 스토어 유지.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `download` | 네트워크(최대 17분) | 10분 간격 2회 재시도 → 최종 실패 콜백, `rebuild` 는 `upstream_failed` |
| `rebuild` | CPU·디스크(~20분) | 15분 뒤 1회 재시도 → 최종 실패 콜백, 스토어는 그대로 |

꺼져 있어 지금은 어느 것도 돌지 않는다. 수동 트리거하면 403 으로 `download` 가 실패한다(구독 없음).

## 5. 불변식·규약

- §4 "끄는 상태는 코드에" 준수(UI pause 금지 이유를 주석에 남겼다).
- §4 헬퍼: `run_collector`·`sharadar_env` 사용. `timescale_dsn` 은 안 쓴다(DuckDB).
- 되살릴 때: 주석의 근거(벤더 드롭 16:54 → 17:30, 화~토)는 유효하지만, 주석의 "평일 저녁 창 길이"·"스택" 서술은 가동 창 시절 것이다(24/7 전환).
  `daily_price_adjust` 센서 timeout 20분의 근거가 이 DAG(17:30 DuckDB 메모리)라, 되살리면 그 짝도 같이 본다. 백업 스크립트의 Sharadar 단계도
  주석 해제가 필요하다(`backup_to_gdrive.sh` `all` 분기).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| L-10 | Low | 꺼진 Sharadar 용 의존(`scipy`·`tenacity`·`yfinance`·`duckdb`)이 이미지에 남아 있다 — 되살릴 때 같이 묶자 | `docker/requirements.txt` |
| — | Low | `_common.sharadar_env` docstring 이 없는 `collectors.sharadar_us` 를 PYTHONPATH 이유로 든다(실제 모듈은 `sharadar_bulk`·`sharadar_build`) | AUDIT 4절 데드 참조 행(`_common.py`) |
| — | 정보 | 403 실패는 의도된 것(구독 해지). `schedule=None` 이라 알림도 없다 | 메모리 "Sharadar 구독 해지" |
| 신규 N-03 | Low(꺼짐이라 잠재) | `execution_timeout` 없음 | `download`·`rebuild` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_sharadar_bulk.py`, `tests/test_sharadar_build.py` 가 수집기를 본다.
- 공백: `schedule=None` 고정 테스트 없음.
