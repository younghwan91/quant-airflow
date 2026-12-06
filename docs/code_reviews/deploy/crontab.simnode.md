# deploy/crontab.simnode — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: N-13(주석 낡음), N-17(PATH), N-02(헬스체크 시각과 실패 점검 창), L-05(백업)

## 1. 개요

- 역할: simnode 사용자 crontab 의 이 레포 몫 정본이다. dotfiles 의 `cron-install` 이 설치하고, 매일 07:50 `pull-all --ci-gate` → `cron-install` 이 origin/main 기준으로 다시 깐다. `crontab -e` 로 고친 것은 다음 설치에 덮인다(CLAUDE.md §7, 파일 머리말).
- 크론 해석: plain cron 은 **OS 타임존**을 쓴다(Airflow 와 다르다, `docs/operations.md`). simnode 가 `Asia/Seoul` 이라는 전제로 아래 시각은 KST 다.
- 상태: 살아 있다. 줄 4개.

| 시각(KST) | 요일 | 래퍼 이름 | 명령 | 로그 |
|---|---|---|---|---|
| 11:35 | 매일 | `health-check` | `scripts/daily_health_check.sh` | `~/logs/quant-airflow/daily_health_check.log` |
| 18:10 | 매일 | `health-check` | 같음 | 같음 |
| 19:00 | 매일 | `backup` | `BACKUP_LOG=<로그> scripts/backup_to_gdrive.sh`(전체 경로 `BACKUP_ONLY` 기본 all) | `~/logs/quant-airflow/backup_to_gdrive.cron.log` |
| 16:15 | 평일 | `backup-ticks` | `BACKUP_ONLY=ticks-today BACKUP_LOG=<로그> scripts/backup_to_gdrive.sh` | `~/logs/quant-airflow/backup_ticks_today.cron.log` |

모든 줄이 운영 체크아웃 절대경로(`/home/young/git/quant-airflow/...`)를 부르고 `scripts/cron_run.sh <이름> --` 로 감싼다. 07:50·08:50 동기화 줄은 dotfiles 에 있다.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 줄 형식 | `<분 시 일 월 요일> [ENV=값 ...] cron_run.sh <이름> -- <스크립트> >> <로그> 2>&1` |
| 줄 앞 env | `BACKUP_ONLY`, `BACKUP_LOG` — 크론 줄 앞 대입이라 그 명령에만 적용된다 |
| 계약 | ① `BACKUP_LOG` 는 그 줄이 리다이렉트하는 **같은 파일**이어야 한다 — 백업 EXIT 트랩이 그 꼬리를 알림 본문으로 읽는다. ② `cron_run.sh` 의 마커 생략 규약(`[alert.py] sent\|logged-only`). ③ 헬스체크 `report_backup_freshness` 는 19:00 전체 경로가 남기는 `backup_last_ok` 를 36시간 기준으로 본다 — 19:00 줄을 지우거나 `BACKUP_ONLY` 를 붙이면 그 점검이 울린다 |
| 정하지 않는 것 | `PATH`·`SHELL`·`MAILTO`·`CRON_TZ` 가 없다(N-17) |

## 3. 데이터 흐름 명세

| 줄 | 읽는 것 | 쓰는 것 | 외부 |
|---|---|---|---|
| 헬스체크 ×2 | `.env` 키 몇 개, Airflow 메타DB(`task_instance`·`dag`·`dag_run`), kr_quant(아래 스크립트 문서), swing-it 장부·로그, `backup_last_ok` | 헬스체크 로그, 경보 시 `alerts.log` | `docker exec` 메타DB·PRIMARY 컨테이너, 웹훅(URL 있을 때) |
| 19:00 백업 | kr_quant·gptquant DB 덤프, 각 레포 `data/`·`~/of80`·`~/data` | 백업 로그, `backup_last_ok`, 스테이징 임시 디렉터리 | `rclone` → `gdrive:…/quant-airflow-backup/{core,gptquant,ticks_full}`, `…/simnode-files/<이름>`, `prune_old` 삭제 |
| 16:15 틱 백업 | `ticks`·`quotes`·`quote_events` 그날 행 | 틱 백업 로그 | `rclone` → `…/quant-airflow-backup/ticks_daily/<날짜>/` |

## 4. 줄별 상세

### 11:35·18:10 `health-check`
- 하는 일: `daily_health_check.sh` 를 돌린다. 시각은 옛 오전·저녁 가동 창 마감 무렵을 그대로 썼다(주석). 커버리지 점검은 17시 전 실행을 건너뛰므로 사실상 18:10 만 본다.
- 실패 시: 스크립트는 항상 종료 0 — 경보는 안에서 1건으로 간다. 래퍼는 비정상 종료만 잡는다.
- 시각의 한계: 18:10 이 그날 마지막 점검이다. 그 뒤 시작하는 DAG(18:25 `weekly_wics`, 18:30 `daily_index_notices`, 19:00 `daily_bars_raw`, 20:10 `daily_dart_filing_dates`)의 실패는 다음 날 11:35 의 "오늘(00:00 이후) 실패" 창에도 안 들어간다(N-02).

### 19:00 `backup`
- 하는 일: core 덤프 → gptquant 덤프 → (일요일) 통짜 덤프 → DB 밖 파일 동기화 → `prune_old`. 성공하면 `backup_last_ok` 갱신.
- 실패 시: 백업 EXIT 트랩이 `BACKUP_LOG` 꼬리로 알린다(마커가 찍혀 래퍼는 생략). 스크립트가 뜨기도 전에 죽으면 래퍼가 알린다.
- 겹침: 평일 19:00 `daily_bars_raw` DAG(~19:50, 키움 → `daily_bars_raw`·`daily_bars` 쓰기)와 시작 시각이 같다. 관찰(확인 필요): 긴 `pg_dump` 는 모든 테이블에 AccessShare 락을 쥐고 있어, 그 사이 압축 정책 잡이 더 강한 락을 요청하면 그 뒤로 쓰기가 줄 설 수 있다(10-14 29시간 쿼리 사고와 같은 모양). 평일 core 덤프는 짧아 위험이 낮고, 일요일 통짜 덤프 시각엔 DAG 가 없다.

### 16:15 평일 `backup-ticks`
- 하는 일: 그날 틱·호가 CSV(scalp-it 수집, 15:40 종료)를 올린다. 리플리카가 없어진 뒤 "소급 수집 불가 데이터" 의 유일한 일일 사본이다.
- 실패 시: 위와 같다. 단 "평일인데 0행" 은 stderr 한 줄뿐 알림이 아니다(N-18, 백업 문서).
- 겹침: 16:00 `daily_collection`(키움, DB 쓰기)·16:05 `daily_news` 와 겹친다. 읽기 전용 COPY 라 충돌은 없다.

## 5. 불변식·규약

- 정본은 이 파일 — 손 편집 금지, 반영은 07:50 동기화 또는 푸시 직후 `cron-install`(CLAUDE.md §7).
- 키움을 쓰는 줄이 없다 — 키움 토큰 시각 규약(§4)과 무관하다. 다른 레포의 키움 크론은 각자의 `deploy/crontab.simnode` 에 있다.
- 시크릿: 줄에 값이 없다. 스크립트들이 `.env` 를 각자 방식으로 읽는다(헬스체크는 키 단위, 백업은 통째 source — N-12).
- 로그 디렉터리 `~/logs/quant-airflow/` 가 있어야 리다이렉트가 성공한다. 없으면 셸이 명령을 시작조차 안 하고 래퍼도 돌지 않는다 — 알림 없이 크론 메일(없으면 유실)로만 간다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-17 | Low(확인 필요) | `PATH`·`SHELL` 을 정하지 않는다. `rclone`·`docker`·`python3` 가 크론 기본 PATH(`/usr/bin:/bin`)에 있어야 한다 — `cron-install` 이 머리말로 PATH 를 합치는지에 기댄다. `rclone` 이 `/usr/local/bin` 에만 있으면 백업이 매일 실패한다(백업 트랩이 알리기는 한다) | 파일 전체 |
| N-02 | Medium | 마지막 헬스체크가 18:10 이라 그 뒤 시작하는 DAG 실패가 어느 점검에도 안 잡힌다. 웹훅 URL 미설정이라 `on_failure_callback` 알림도 `alerts.log` 에만 남는다 | 18:10 줄, `daily_health_check.sh` `report_failures` |
| N-13 | Low | 백업 줄 주석의 "daily_sharadar 가 매일 재빌드하는 us_micro.duckdb" 는 낡았다 — 바로 앞 줄 주석대로 09-22 부터 자동 경로에서 빠졌고 DAG 는 `schedule=None` | 19:00 줄 위 주석 |
| 관찰 | — | 로그 디렉터리가 없으면 리다이렉트 실패로 래퍼조차 안 돈다. 그 경우는 어떤 알림 경로도 없다 | 각 줄의 `>> ~/logs/...` |
| 관찰(확인 필요) | — | 평일 19:00 백업과 `daily_bars_raw` 쓰기가 겹친다(락 대기 가능성, 위 4절) | 19:00 줄 |

## 7. 테스트 커버리지

- 이 파일 자체를 검사하는 테스트는 없다(크론 문법·경로 존재·`BACKUP_LOG` 와 리다이렉트 파일 일치 여부).
- 감싸는 쪽은 `tests/test_cron_run.py`, 헬스체크는 `tests/test_toss_news_monitor.py`·`test_earnings_disclosures_monitor.py`·`test_paper_ledger_monitor.py` 가 본다. 백업 스크립트는 테스트가 없다.
- 제안: "각 줄의 `BACKUP_LOG` 값 == 리다이렉트 대상", "참조 스크립트가 레포에 존재" 를 보는 정적 테스트 하나면 이 파일의 회귀를 막는다.
