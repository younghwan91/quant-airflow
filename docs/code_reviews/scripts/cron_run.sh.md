# scripts/cron_run.sh — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: N-17(크론 PATH), N-02·N-04(감싸는 헬스체크의 한계)

## 1. 개요

- 역할: 크론 줄 하나를 감싼다. 명령 출력을 그대로 흘리고(크론의 `>> log 2>&1` 가 그대로 동작), 종료코드가 0 이 아니면 출력 꼬리 30줄을 붙여 `alert.sh error` 로 알린 뒤 **원래 종료코드로** 끝난다.
- 목적: 스크립트 **안의** 핸들러가 돌기 전에 죽는 실패(2026-09-12 백업 `cd: No such file or directory` 유형 — 인터프리터 없음·권한·경로)를 잡는다.
- 호출 시각(`deploy/crontab.simnode`): 매일 11:35·18:10 KST `health-check`, 매일 19:00 `backup`, 평일 16:15 `backup-ticks`. dotfiles 의 07:50 `pull-all --ci-gate`·08:50 `pull-all --check` 줄도 이 래퍼를 쓴다(`docs/operations.md` "배포" — 그 줄은 이 레포 밖).
- 상태: 살아 있다.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자 | `cron_run.sh <이름> -- <명령...>` — `--` 는 있으면 건너뛴다 |
| 입력 env | 없음(자식에게 그대로 상속). alert.sh 가 `ALERT_*` 를 읽는다 |
| 단계 | ① 이름 없으면 사용법 출력·종료 2 ② 명령 없으면 종료 2 ③ `mktemp` 임시 파일, EXIT 트랩으로 삭제 ④ `"$@" 2>&1 \| tee "$tmp"` ⑤ `rc=${PIPESTATUS[0]}` ⑥ rc≠0 이면 꼬리 30줄 검사 → 마커가 있으면 생략 로그, 없으면 `alert.sh error "<이름> 실패 (rc=N)"` ⑦ `exit "$rc"` |
| 종료코드 | 감싼 명령의 rc 그대로. 사용법 오류는 2 |
| 계약 | 꼬리 안의 `^\[alert\.py\] (sent\|logged-only) ` 마커 = "안에서 이미 알렸다". `failed` 는 전달이 안 된 것(웹훅 429/5xx)이라 한 번 더 보낸다. 마커 형식은 `collectors/alert.py` 모듈 docstring 이 정본이다 — 바꾸면 둘 다 바꾼다 |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 것 | 감싼 명령의 stdout+stderr |
| 쓰는 파일 | `mktemp` 임시 파일(기본 `/tmp`, simnode 는 tmpfs) — 종료 때 삭제. stdout 은 크론 줄의 로그 파일로 간다(`~/logs/quant-airflow/daily_health_check.log`·`backup_to_gdrive.cron.log`·`backup_ticks_today.cron.log`) |
| 외부 | rc≠0·마커 없음일 때만 `scripts/alert.sh` → alert.py → `alerts.log`(+웹훅 URL 이 있으면 Discord) |
| DB | 없음 |

## 4. 함수별 상세

함수는 없고 최상위 흐름 하나다.

- 인자 검증: 이름·명령이 없으면 stderr 사용법, 종료 2. 이때는 알림을 보내지 않는다(크론 파일 오타는 크론 로그에만 남는다).
- 실행: `tee` 파이프 때문에 자식의 stdout 은 tty 가 아니라 파이프다. `set -u` 만 켜져 있고 `pipefail` 이 없지만 `PIPESTATUS[0]` 으로 자식 rc 를 직접 잡으므로 맞다.
- 꼬리 검사: 마지막 30줄만 본다. 안쪽 핸들러가 알림을 보낸 뒤 30줄 넘게 더 찍고 죽으면 마커가 밀려나 중복 알림이 간다. 지금 감싸는 두 스크립트는 알림을 맨 끝에 보내므로(헬스체크 마지막 `alert.sh warn`, 백업 EXIT 트랩) 해당하지 않는다.
- 헬스체크는 **항상 종료 0** 이라, 이 래퍼가 헬스체크에 대해 알리는 경우는 `set -u` 위반·bash 자체 실패 같은 비정상 종료뿐이다. 헬스체크 경보는 그 안의 `alert.sh warn` 1건으로 간다.
- 백업은 실패 시 EXIT 트랩이 먼저 알리고 마커를 찍으므로 여기서는 "중복 알림 생략" 한 줄만 남는다.

## 5. 불변식·규약

- 감싼 명령의 종료코드와 출력을 바꾸지 않는다 — 크론 로그 입장에서 투명하다.
- 알림 본문은 꼬리 30줄이다. 마스킹은 alert.py 가 한다(DSN 이 섞여도 공개 채널로 평문이 가지 않는다).
- 크론 환경 의존: 이 래퍼도, 감싸는 스크립트도 PATH 를 스스로 정하지 않는다. `docker`·`rclone`·`python3` 가 크론 기본 PATH 에서 보여야 한다(N-17, `deploy/crontab.simnode` 문서 참고).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-17 | Low(확인 필요) | 크론 파일·래퍼 어디에도 `PATH` 가 없다. 감싼 명령이 `rclone`·`docker` 를 못 찾으면 이 래퍼가 rc≠0 으로 잡기는 하지만, 원인이 환경이라는 것은 꼬리로만 보인다 | 최상위 실행부, `deploy/crontab.simnode` |
| 관찰 | — | 마커 검색이 꼬리 30줄로 고정이다. 안쪽 핸들러가 알림 뒤 30줄 넘게 출력하면 중복 알림이 간다. 지금 호출자는 해당 없다 | `tail -n 30` + `grep -qE` |
| 관찰 | — | 임시 파일이 `/tmp`(tmpfs)에 출력 전체를 쓴다. 백업·헬스체크 출력은 작아 문제없지만, 출력이 큰 명령을 감싸면 RAM 을 쓴다 | `mktemp`, `tee` |

## 7. 테스트 커버리지

- `tests/test_cron_run.py`: 성공 시 출력 통과·알림 없음(`test_cron_run_success_passes_output_through_and_sends_nothing`), 실패 시 rc 보존·꼬리 알림(`..._failure_keeps_exit_code_and_alerts_with_tail`), 마커가 있으면 생략(`..._skips_alert_when_command_already_alerted`), `failed` 마커면 다시 알림(`..._still_alerts_when_inner_alert_failed_to_deliver`), 명령 없음 = 사용법 오류(`test_cron_run_without_command_is_usage_error`).
- 빈틈: 이름 없음 분기, 30줄 밖으로 밀린 마커, 시그널로 죽은 자식(rc 128+n)은 테스트가 없다.
