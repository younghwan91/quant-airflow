# scripts/alert.sh — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: N-04(경보 상시화의 출구), N-10(짝 스크립트의 env_get 차이)

## 1. 개요

- 역할: `collectors/alert.py` 의 bash 입구다. 파이썬 패키지 컨텍스트가 없는 곳(크론 래퍼 `cron_run.sh`, `daily_health_check.sh`, `backup_to_gdrive.sh` 의 EXIT 트랩)과 다른 레포(scalp-it 등)가 사람에게 알림을 보낼 때 부른다.
- 호출 시각: 스스로 스케줄이 없다. 부르는 쪽의 시각을 따른다 — 헬스체크 매일 11:35·18:10 KST(경보가 있을 때 1건), 백업 실패 시 매일 19:00·평일 16:15 직후, 크론 줄이 rc≠0 으로 끝났을 때.
- 상태: 살아 있다. `docs/operations.md` "알림" 절의 bash 입구 정본이다.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자 | `alert.sh <warn\|error\|info> <title> [body]` — body 가 없으면 alert.py 가 stdin 을 읽는다 |
| 입력 env | `ALERT_WEBHOOK_URL`, `ALERT_LOG` — **환경에 정의돼 있으면(빈 값 포함)** 그 값, 아니면 `<repo>/.env` 에서 그 키 하나만 읽는다. `ALERT_HOST` 는 그대로 alert.py 로 넘어간다 |
| 단계 | ① `REPO` 를 스크립트 위치에서 유도 ② `env_get` 으로 두 키 보충 ③ export ④ `python3` 이 없으면 stderr 에 `[alert.py] failed ...` 를 찍고 종료 0 ⑤ `python3 <repo>/collectors/alert.py "$@"` ⑥ 무조건 `exit 0` |
| 종료코드 | **항상 0**. 알림 실패가 본작업 종료코드를 바꾸지 않는다는 alert.py 규약을 bash 쪽에서도 지킨다 |
| 계약 | alert.py 가 stdout 에 `[alert.py] sent\|logged-only\|failed <level>: <title>` 마커 한 줄을 찍는다. `cron_run.sh` 는 꼬리 30줄에서 `sent`·`logged-only` 를 보면 중복 알림을 생략한다. python3 부재 경로의 마커는 **stderr** 의 `failed` 라 cron_run 은 다시 보낸다(그 재시도도 같은 이유로 실패하지만 종료 0) |

`set -u` 만 켠다(`-e` 없음) — 중간 실패가 있어도 끝의 `exit 0` 까지 간다.

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 파일 | `<repo>/.env` 의 `ALERT_WEBHOOK_URL`·`ALERT_LOG` 두 줄(`grep "^KEY="` → 마지막 줄 → `cut -d= -f2-` → 양끝 따옴표 제거) |
| 읽는 입력 | 인자 또는 stdin(본문) |
| 쓰는 파일 | alert.py 가 `ALERT_LOG`(기본 `~/logs/quant-airflow/alerts.log`)에 본문 전체를 덧붙인다 |
| 외부 | `ALERT_WEBHOOK_URL` 이 비어 있지 않으면 alert.py 가 Discord 웹훅으로 POST(stdlib, 10초 타임아웃). 비어 있으면 로그만 — 운영 메모상 현재 URL 미설정이라 모든 알림이 `alerts.log` 에만 쌓인다 |
| DB | 없음 |

## 4. 함수별 상세

### `env_get <KEY>`
- 하는 일: `.env` 에서 `^KEY=` 줄을 찾아 **마지막 것**(`tail -n 1`)의 값 부분 전체(`-f2-`, 값 안의 `=` 보존)를 꺼내고, 맨 앞·맨 뒤 따옴표 한 글자씩을 지운다.
- 실패 시: `.env` 가 없거나 키가 없으면 빈 문자열(grep 의 stderr 는 버린다). 빈 URL 은 alert.py 에서 "로그만" 경로가 된다.
- 비고: `daily_health_check.sh` 의 같은 이름 함수는 따옴표 제거·`tail -n 1` 이 없다(N-10, 그 문서 참고).

### 본문(최상위)
- `${VAR+x}` 로 "정의됐나"를 묻는다. 그래서 테스트·호출자가 `ALERT_WEBHOOK_URL=""` 로 "보내지 마" 를 표현할 수 있다(`tests/test_cron_run.py::test_alert_sh_respects_explicitly_empty_url_over_dotenv`).
- `.env` 를 통째로 source 하지 않는다 — 키움·DART 키가 무관한 자식(python3)에 퍼지지 않게. `backup_to_gdrive.sh` 는 반대로 통째로 source 한다(N-12).
- python3 부재: stderr 한 줄, 종료 0. alert.py 실패(예외)는 alert.py 자체가 삼키고 0 으로 끝나며, 그래도 나는 비정상 종료는 끝의 `exit 0` 이 덮는다.

## 5. 불변식·규약

- 알림은 본작업의 종료코드를 바꾸지 않는다(`exit 0` 고정) — `docs/operations.md` "알림" 표의 전제.
- 비밀 노출: 본문 마스킹은 alert.py 의 `mask_secrets` 가 한다(이 스크립트는 가공하지 않는다). 웹훅 URL 은 env 로만 넘기고 명령줄에 싣지 않는다.
- 다른 레포 크론이 같은 `.env` 를 읽는다 — 키 이름 `ALERT_WEBHOOK_URL`·`ALERT_LOG` 를 바꾸면 안 된다(CLAUDE.md §7).
- stdin 대기: body 인자가 없고 stdin 이 터미널이면 alert.py 가 입력을 기다린다. 모든 운영 호출자는 파이프로 본문을 준다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-04 | Medium | 토스 차단(10-30~) 이후 매 평일 실패 태스크 4건과 헬스체크 경보가 매 실행 이 출구로 나간다. 경보가 상시화돼 새 실패가 묻힌다. 이 스크립트에는 중복 억제·요약이 없다(설계상 "시끄러워지면 그때 넣는다") | 호출자 `daily_health_check.sh` 끝의 `alert.sh warn`, `dags/_common.alert_task_failure` |
| 관찰 | — | python3 부재 경로의 마커가 stderr 에만 찍힌다. cron 줄은 `2>&1` 로 합치므로 로그에는 남는다. 기능 문제는 아니다 | 본문 `command -v python3` 분기 |

새 결함은 없다. 스크립트는 작고 계약(종료 0·마커·정의된 빈 값 존중)을 지킨다.

## 7. 테스트 커버리지

- `tests/test_cron_run.py`: `test_alert_sh_exits_zero_and_logs`(종료 0·로그 기록), `test_alert_sh_respects_explicitly_empty_url_over_dotenv`(빈 URL 우선).
- `tests/test_alert.py`: alert.py 쪽 — 포맷·마스킹·URL 없을 때 로그만·전송 실패 삼킴·CLI 종료 0·비 UTF-8 stdin.
- 빈틈: python3 부재 분기, `.env` 의 따옴표 값·중복 키(`tail -n 1`) 처리, `ALERT_LOG` 를 `.env` 에서만 주는 경우는 테스트가 없다.
