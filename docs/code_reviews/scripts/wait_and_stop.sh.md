# scripts/wait_and_stop.sh — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: N-11, N-13

## 1. 개요

- 역할(과거): 한 호스트·가동 창 시절(2026-08-25 ~ 09-10) "지평선까지 예정된 unpaused DAG 가 전부 끝나면" Airflow 4종(스케줄러·웹서버·init·메타DB)을 내리던 조기 종료 스크립트. 22:00(또는 `--until` 지평선 +2시간) 안전장치를 가졌다.
- 호출: **어느 크론도 부르지 않는다**. 24/7 전환(09-11) 뒤 레거시. `docs/operations.md` 는 "필요하면 되살릴 수 있게 지우지 않고 남겨둔다" 고 명시한다. 그 안의 점검 셋(`report_coverage`·`report_failures`·`report_paused`)은 `daily_health_check.sh` 로 옮겨졌다.
- 여전히 이 파일을 근거로 드는 문서: `dags/daily_price_adjust.py`·`dags/earnings_backfill.py` docstring(낡은 참조, N-13).

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자 | 없음 → 지평선 "오늘 자정", `--until HH:MM` → 그날 그 시각, 안전장치 = 지평선 + 7200초 |
| 셸 옵션 | `set -euo pipefail`, 레포 루트로 `cd` |
| 입력 | `.env` 의 `AIRFLOW_META_USER`·`AIRFLOW_META_DB`·`TIMESCALE_USER`·`TIMESCALE_DB`(`grep '^KEY' \| cut -d= -f2` — 접두 일치·`=` 이후 첫 토막만) |
| 루프 | 60초마다 `running_runs`·`pending_dags`. 둘 다 숫자이고 둘 다 0 이면 `idle_polls`+1, 2연속이면 `shutdown`. 조회 실패면 "메타DB 조회 불가" 로 계속 대기. 안전장치 시각이 지나면 `shutdown "미완료인 채로 종료"` |
| 종료코드 | `shutdown` 이 `exit 0`. 단 `docker compose … stop` 이 실패하면 set -e 로 그 rc |
| 계약 | 메타DB 스키마(`dag_run.state/start_date/queued_at`, `dag.is_paused/is_active/next_dagrun_create_after`, `task_instance`)와 compose 서비스 이름(`airflow-meta-db`·`timescaledb`·`airflow-scheduler`·`airflow-webserver`·`airflow-init`) |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 DB | Airflow 메타DB: `dag_run`, `dag`, `task_instance`. kr_quant: `stocks`, `daily_bars`, `supply_demand`, `credit_balance`, `short_selling`, `sector_index`, `shares_outstanding_history` |
| 쓰는 것 | stdout 로그만 |
| 외부 | `docker compose exec -T airflow-meta-db psql`, `docker compose exec -T timescaledb psql`, `docker compose --profile ui stop airflow-scheduler airflow-webserver airflow-init airflow-meta-db` — **컨테이너 정지(§1 승인 대상)** |

## 4. 함수별 상세

### `log`
- 타임스탬프 출력.

### `meta_q <SQL>`
- `docker compose exec -T airflow-meta-db psql … -tAc`, stderr 버림, 공백 전부 제거. 실패면 빈 문자열 → 호출부가 "판단 불가" 로 대기.
- **`-f` 가 없다.** 이 레포에는 기본 compose 파일(`docker-compose.yml`)이 없고 `docker-compose.{airflow,replica,timescale}.yml` 만 있다. `.env.example` 에도 `COMPOSE_FILE` 이 없다. 지금 실행하면 매 조회가 실패한다(N-11).

### `running_runs`
- 최근 하루 안(`coalesce(start_date, queued_at)`)의 running·queued 런 수. `queued_at` 폴백은 2026-08-29 토요일 창 사고(방금 생긴 queued 런의 `start_date` NULL 로 3초 만에 종료) 대책이다. 날짜 조건은 안전장치에 잘린 유령 running 런 대책.

### `pending_dags`, `pending_names`
- `NOT is_paused AND is_active AND next_dagrun_create_after < 지평선` 인 DAG 수/이름. `schedule=None` DAG 는 NULL 이라 빠진다. 지평선 SQL 에 `--until` 인자가 `interval '$2'` 로 그대로 들어간다 — 사람이 넣는 값이라 주입 위험은 낮지만 따옴표가 들어가면 깨진다.

### `report_coverage`
- 6개 테이블의 오늘 누락 종목 수. 지금 `daily_health_check.sh` 판보다 옛 형태다(상폐 제외·전 거래일 기준·공매도 분리 없음 — 주말·휴장 오탐을 그대로 낸다). compose 서비스 `timescaledb` 를 가리키는데 현행 PRIMARY 는 `docker-compose.replica.yml` 의 `timescaledb-replica` 다. 실패는 `|| log` 로 삼킨다.

### `report_failures`, `report_paused`
- 헬스체크 판과 같은 질의(오늘 00:00 KST 이후 failed, paused·active). `⚠️` 를 로그로만 찍는다 — 알림 경로가 없다(알림 통로가 생기기 전 코드).

### `shutdown <메시지>`
- 위 세 점검 → 메시지 → `docker compose --profile ui stop` 로 Airflow 4종 정지 → `exit 0`. timescaledb 는 의도적으로 내리지 않는다(scalp-it 장중 수집 공유).

### 주 루프
- `idle_polls` 2연속 규칙(스케줄러가 런을 만들기 직전 찰나 대책). 조회 실패 시 `idle_polls` 를 초기화하지 않는다 — 성공·실패·성공 순이면 실패를 사이에 두고 2연속으로 셀 수 있다(레거시라 영향 없음).

## 5. 불변식·규약

- CLAUDE.md §1: 스케줄러·DB 컨테이너 기동·종료는 승인 대상이다. 이 스크립트를 누가 실수로 돌리면 승인 없이 Airflow 를 내리는 경로가 된다(조건: `COMPOSE_FILE` 이 airflow compose 를 가리킬 때).
- 24/7 운영(2026-10-08 사용자 결정)과 정면으로 반대되는 동작이다.
- `.env` 키 파싱이 `cut -d= -f2` — 값에 `=` 가 있으면 잘린다(헬스체크는 `-f2-` 로 고쳤다).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-11 | Low | `-f` 없는 `docker compose` 인데 기본 compose 파일이 없다. 지금 실행하면 `meta_q` 가 늘 빈 값 → 22:00(또는 지평선+2h)까지 "조회 불가" 루프 → `shutdown` 의 `report_coverage` 는 없는 서비스 `timescaledb` 를 부르고(로그만), `stop` 이 실패해 set -e 로 비정상 종료. 반대로 `COMPOSE_FILE` 이 airflow compose 를 가리키는 셸에서 돌리면 승인 없이 Airflow 4종을 내린다(§1). 크론 참조 없음 — 운영 문서가 의도적으로 남겨 둔 파일이지만, 되살릴 일이 생기면 git 이력에서 꺼내는 쪽이 안전하므로 삭제 후보다 | `meta_q`, `report_coverage`, `shutdown` |
| N-13 | Low | 다른 파일 docstring 이 아직 이 스크립트의 `report_failures()` 를 현행 안전망처럼 인용한다(`daily_price_adjust`·`earnings_backfill`). 현행은 `daily_health_check.sh` | 외부 참조 |
| 관찰 | — | `.env` 파싱 `cut -d= -f2`·접두 일치 `grep '^AIRFLOW_META_USER'` — 다른 스크립트보다 느슨하다 | 최상위 `meta_user`·`meta_db`, `report_coverage` |

## 7. 테스트 커버리지

- 테스트 없음. 레거시라 추가할 가치도 낮다 — 남길 거면 실행 첫 줄에서 "레거시, 24/7 운영 중에는 쓰지 않는다" 로 종료하는 가드가 테스트보다 싸다.
