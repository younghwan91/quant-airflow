# scripts/backup_to_gdrive.sh — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: L-05, N-12, N-18, N-17

## 1. 개요

- 역할: DB 사본이 하나뿐인 simnode 의 유일한 오프사이트 백업. kr_quant 덤프(core 매일·통짜 일요일), gptquant DB 덤프(매일), 그날 틱·호가 CSV(평일), DB 밖 파일 거울(매일)을 구글 드라이브에 올리고, 누적 스냅샷이라는 성질을 근거로 오래된 사본을 정리한다.
- 호출(`deploy/crontab.simnode`, KST): 매일 19:00 `BACKUP_ONLY` 기본(all), 평일 16:15 `BACKUP_ONLY=ticks-today`. 둘 다 `cron_run.sh` 로 감싸고 `BACKUP_LOG` 를 그 줄의 로그 파일로 준다.
- 상태: 살아 있다. Sharadar 두 단계(`dump_sharadar_duckdb`·`dump_sharadar_bulk`)는 2026-09-22 부터 자동 경로에서 빠졌다(함수는 수동용으로 남김).

## 2. 구조

| 항목 | 내용 |
|---|---|
| 셸 옵션 | `set -euo pipefail` |
| 입력 env(크론·호출자) | `BACKUP_ONLY`(all·core·gptquant·files·prune·sharadar·full·ticks-today·sharadar-bulk), `BACKUP_LOG`, `BACKUP_OK_MARKER`(기본 `~/logs/quant-airflow/backup_last_ok`), `RCLONE_RETRIES`(6)·`RCLONE_RETRIES_SLEEP`(60s)·`RCLONE_LOW_LEVEL_RETRIES`(20)·`RCLONE_DRIVE_PACER_MIN_SLEEP`(200ms) — export 해서 모든 rclone 호출에 건다 |
| `.env` 에서 | `. ./.env` 로 **통째 source**(export 는 안 함): `TIMESCALE_USER`·`TIMESCALE_PASSWORD`·`TIMESCALE_DB`, 선택 `BACKUP_DB_CONTAINER`(기본 `quant-airflow-timescaledb-replica-1`)·`BACKUP_STAGING_PARENT`·`BACKUP_GPTQ_DB`(기본 gptquant)·`BACKUP_FILES_REMOTE` |
| 고정 값 | `REMOTE="gdrive:2.4. 트레이딩/3. stocks 주식/quant-airflow-backup"`, `FILES_REMOTE` 기본 `…/simnode-files`, `HEAVY_TABLES=(minute_bars quotes quote_events ticks)`, `SHARADAR_DIR=/home/young/data`, `DATE`·`DOW` 는 시작 시 한 번 고정 |
| 스테이징 | `BACKUP_STAGING_PARENT` 가 있으면 `mkdir -p` 후 그 아래 `mktemp -d`, 없으면 `/tmp`(simnode 는 tmpfs — 통짜 덤프면 RAM·DB 페이지 캐시를 밀어낸다) |
| 종료코드 | 성공 0, 단계 실패 시 그 rc(set -e), 알 수 없는 `BACKUP_ONLY` 는 2 |
| 계약 | ① EXIT 트랩 `on_exit`: rc≠0 이면 `BACKUP_LOG` 꼬리 30줄을 본문으로 `alert.sh error "백업 실패 (rc=…, BACKUP_ONLY=…)"` — alert.py 마커가 같은 로그에 찍혀 `cron_run.sh` 는 중복을 생략한다. ② rc=0 이고 `BACKUP_ONLY=all` 이면 `backup_last_ok` 에 시각을 쓴다 — `daily_health_check.sh report_backup_freshness` 가 mtime 36시간으로 본다. ③ 크론 줄의 `BACKUP_LOG` 는 리다이렉트 파일과 같아야 한다 |

## 3. 데이터 흐름 명세

| 단계 | 읽는 것 | 쓰는 것(로컬) | 외부 |
|---|---|---|---|
| `heavy_chunk_excludes` | `timescaledb_information.chunks`, `_timescaledb_catalog.chunk`·`hypertable` | — | `docker exec -e PGPASSWORD=… <CONTAINER> psql` |
| `dump_core` | kr_quant 전체(무거운 4테이블·그 청크·압축 청크 제외) | `$TMPDIR/core-<날짜>.sql.gz` | `pg_dump` via docker exec → `rclone copyto` `REMOTE/core/core-<날짜>.sql.gz` |
| `dump_ticks_today` | `ticks`·`quotes`·`quote_events` 의 그날(KST 00:00~+1일) 행 | `$TMPDIR/<표>-<날짜>.csv.gz` | psql `COPY … TO STDOUT` → `REMOTE/ticks_daily/<날짜>/<표>.csv.gz`(행>0일 때만) |
| `dump_full` | kr_quant 전체 | `$TMPDIR/full-<날짜>.sql.gz` | `REMOTE/ticks_full/full-<날짜>.sql.gz` |
| `dump_gptquant` | `gptquant` DB(daytrade-it 신호) | `$TMPDIR/gptquant-<날짜>.sql.gz` | `REMOTE/gptquant/gptquant-<날짜>.sql.gz` |
| `sync_host_files` | `../daytrade-it/data`, `../scalp-it/data`, `../swing-it/data`, `~/of80`, `~/data`(제외 패턴 있음); `~/of80/.rlvenv` 의 패키지 목록 | `$TMPDIR/rlvenv-requirements.txt` | `rclone copy` → `FILES_REMOTE/<이름>`, 목록 → `FILES_REMOTE/of80/.rlvenv-requirements.txt` |
| `prune_old` | 원격 목록(`rclone lsf`) | — | `rclone deletefile`·`purge`(드라이브 휴지통 30일) |
| `dump_sharadar_duckdb`(수동) | `SHARADAR_DIR/{us.duckdb,us_micro.duckdb,us_micro.duckdb.manifest.json}` | — | `REMOTE/sharadar/duckdb/<날짜>/` |
| `dump_sharadar_bulk`(수동) | `SHARADAR_DIR/sharadar`(raw/·README 제외) | — | `rclone sync` → `REMOTE/sharadar/bulk/latest`(거울, 지우기 따라감) |
| `on_exit` | `BACKUP_LOG` 꼬리 | `backup_last_ok`, `$TMPDIR` 삭제 | 실패 시 alert.sh |

DB 쓰기는 없다. 모든 DB 접근은 PRIMARY 컨테이너 안 `pg_dump`/`psql` 이다.

## 4. 함수별 상세

### 최상위 준비
- `REPO` 를 스크립트 위치에서 유도하고 `cd` — 09-12 하드코딩 경로 사고의 재발 방지.
- `. ./.env`: 주석은 "통째로 export 하지 않는다" 지만 **통째로 셸 코드로 실행**한다. export 하지 않으니 자식에게 시크릿이 퍼지지는 않는다. 다만 ① 값이 셸로 해석되고(공백·`$`·따옴표), ② 크론이 넘긴 `BACKUP_ONLY`·`BACKUP_LOG` 등은 source **뒤**에 읽히므로 `.env` 에 같은 키가 생기면 크론 값을 덮는다 — 16:15 틱 줄이 전체 백업으로 바뀌는 식이다(N-12). `BACKUP_DB_CONTAINER`·`BACKUP_STAGING_PARENT` 는 `.env.example` 에 없다 — 새 호스트에서 빠뜨리면 `/tmp`(tmpfs)로 떨어진다(N-12).

### `on_exit`(EXIT 트랩)
- rc 를 **먼저** 잡고 `$TMPDIR` 를 지운다. rc≠0 이면 `BACKUP_LOG` 꼬리로 alert.sh, 아니면 `BACKUP_ONLY=all` 일 때만 마커를 쓴다. 트랩 안 실패는 전부 `|| true` 라 트랩이 다시 트랩을 부르지 않는다.
- `BACKUP_ONLY=core` 같은 수동 부분 실행이 성공해도 마커는 안 바뀐다 — 헬스체크가 "전체 경로 성공" 만 보도록 하는 의도다.

### `heavy_chunk_excludes`
- 무거운 4테이블의 청크(`timescaledb_information.chunks`)와 **압축 청크**(`_timescaledb_catalog.chunk.compressed_chunk_id` 조인)를 `스키마.관계` 로 나열한다. 압축 청크는 정보 뷰에 안 나와 09-11~13 core 가 9.6GB 로 부풀었던 사고의 대책이다.
- `docker exec -e PGPASSWORD="$DBPASS"` — 비밀번호가 호스트 `ps` 에 보인다(L-05).

### `dump_core`
- 제외 목록 = 테이블 이름 4개 + 위 청크 이름. 청크 조회를 명령 치환으로 받아 실패를 끊는다(process substitution 은 set -e 로 안 잡힌다).
- `pg_dump | gzip`(pipefail 로 실패 전파). 올리기 **전에** 검증: 덤프의 `^COPY` 대상 관계명과 제외 청크 이름(스키마 뗀 것)의 교집합이 있으면 업로드 중단, rc 1. 카탈로그의 청크 이름 데이터 행은 `^COPY` 가 아니라 걸리지 않는다.
- 검증이 덤프 전체를 `zcat` 한다 — 수 GB 를 한 번 더 푸는 CPU 비용이 있지만 조용한 비대화를 막는 값이다.
- 한계: 제외 목록이 비어 있는 경우(조회는 성공했는데 0행)는 교집합도 비어 통과한다 — 그때 core 가 무거운 청크를 품어도 검증이 못 잡는다. 무거운 테이블의 `^COPY` 행 수가 임계값을 넘는지 보는 쪽이 더 단단하다(관찰).

### `dump_ticks_today`
- 세 테이블을 KST 하루 창으로 `COPY … CSV HEADER` → gzip. 행 수 = 줄 수 −1(헤더). 행>0 이면 업로드, 0 이면 생략 로그.
- 세 표 합이 0 이고 평일이면 stderr `⚠️` 한 줄 — **알림은 아니다**(rc 0). 휴장일과 수집 사망을 여기서 가르지 않는다(N-18). 헬스체크도 틱 백업 결과를 보지 않는다.
- `$DATE` 는 호스트 로컬 날짜, 창은 `+09` 고정 — 호스트가 KST 라는 전제.
- `$t` 는 고정 목록에서만 와 SQL 주입 문제는 없다.

### `dump_full`
- 전체 `pg_dump`(34GB 남짓 비압축) → `ticks_full/`. 일요일(`DOW=7`)만 `all` 경로에서 부른다. `DOW` 를 시작 시 고정해 자정을 넘긴 앞 단계 때문에 요일 판정이 어긋나지 않게 했다.

### `dump_sharadar_duckdb`(수동 전용)
- 세 파일 중 있는 것만 날짜 폴더로 올린다. 하나도 없으면 `⚠️` + rc 1 — 재빌드 실패를 백업 성공으로 위장하지 않는다(§5).

### `dump_gptquant`
- 같은 클러스터의 두 번째 DB 를 통째로. 하이퍼테이블이 없어 검증 없음.

### `sync_host_files`
- 명세 배열(`이름|경로|제외패턴…`) 다섯 개를 돌며 경로가 없으면 `⚠️` 후 건너뛴다(rc 영향 없음), 있으면 `rclone copy`(sync 아님 — 여기서 지운 파일은 드라이브에 남는다) + 공통 제외(`.rlvenv`·`__pycache__`·`*.pyc`·swing-it 쌍 파일) + 소스별 제외(portfolio-research: sharadar·dartdoc_cache·duckdb). `read -ra` 로 패턴을 글롭 확장 없이 쪼갠다.
- `~/of80/.rlvenv` 가 있으면 `uv pip freeze` 로 목록을 올린다. 실패해도 `⚠️` 만 — 부가물이 백업을 죽이지 않는다(10-08 첫 실행 사고).
- 경로 없음은 알림이 아니다 — 레포가 옮겨져도 조용히 그 몫만 빠진다(관찰).

### `keep_newest <원격 폴더> <남길 개수>`
- 파일 목록을 이름순(=날짜순) 정렬, 남길 개수 이하면 아무것도 안 지운다(목록이 비면 전부 지우는 사고 방지). 넘으면 오래된 것부터 `deletefile`. 목록 조회 실패는 `return 1` → `prune_old` → set -e 로 전체 rc 1(알림).

### `prune_old`
- `core` 7개, `ticks_full` 2개, `gptquant` 30개 남김. `ticks_daily/<날짜>` 는 최신 통짜 덤프 날짜보다 이른 폴더를 `purge`(그 통짜가 품는다). 최신 통짜 이름을 못 읽으면 `ticks_daily` 는 건드리지 않는다.
- `all` 경로 끝에서만 돈다 — 앞 단계가 죽으면 set -e 로 여기까지 오지 않는다(오늘 업로드 성공이 전제).
- 근거는 "DB 에 보존 정책이 없어 덤프가 누적 스냅샷" 이라는 성질이다. 나중에 DB 에 보존 정책(오래된 행 삭제)이 생기면 이 정리 규칙이 이력을 잃게 만든다 — 그때 같이 바꿔야 한다(관찰).

### `dump_sharadar_bulk`(수동 전용)
- `rclone sync`(거울) — 원격의 지운 파일도 따라 지운다. `raw/`(받는 중인 `.part`)·README 제외.

### `case "${BACKUP_ONLY:-all}"`
- `core`/`gptquant`/`files`/`prune`/`sharadar`/`full`/`ticks-today`/`sharadar-bulk` 은 각 함수 하나. `all` = `dump_core` → `dump_gptquant` → (일요일) `dump_full` → `sync_host_files` → `prune_old`. 그 밖은 사용법 stderr + `exit 2`(트랩이 rc 2 로 알림).
- `BACKUP_ONLY=prune` 단독 실행은 "오늘 업로드 성공 뒤에만" 이라는 전제를 우회한다 — 수동 전용이라 문서로 충분하다.

## 5. 불변식·규약

- 사본이 하나라는 전제(CLAUDE.md 머리말, `docs/operations.md`)에서 이 스크립트가 두 번째 사본이다. 실패는 반드시 사람에게 간다(트랩), 성공은 헬스체크가 36시간으로 본다.
- §1: 컨테이너를 건드리지 않는다(`docker exec` 만). 드라이브 정리는 "묻지 않고 하는 것" 목록에 있다.
- §6: 수집 데이터를 공개 위치에 올리지 않는다 — 원격은 개인 드라이브다.
- 시크릿: `.env` 를 export 하지 않지만 `PGPASSWORD` 를 `docker exec -e` 명령줄로 넘긴다(L-05). 컨테이너 안 로컬 소켓 접속이면 비밀번호가 필요 없을 수 있다(pg_hba 확인 필요).
- 시간 겹침: 평일 19:00 은 `daily_bars_raw` DAG(키움 → DB 쓰기) 시작과 같다. 관찰(확인 필요): 긴 `pg_dump` 가 쥔 AccessShare 락 뒤로 압축 정책 잡이 더 강한 락을 요청해 줄 서면 그 뒤 쓰기가 막힐 수 있다(10-14 29시간 쿼리 사고와 같은 모양). core 는 짧고, 통짜는 DAG 가 없는 일요일이라 지금 위험은 낮다. 16:15 틱 백업은 읽기 COPY 라 16:00 `daily_collection` 과 충돌하지 않는다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| L-05 | Low(인용) | `docker exec -e PGPASSWORD="$DBPASS"` 가 다섯 곳(청크 조회·core·ticks-today·full·gptquant)에서 비밀번호를 호스트 명령줄에 싣는다 | `heavy_chunk_excludes`, `dump_core`, `dump_ticks_today`, `dump_full`, `dump_gptquant` |
| N-12 | Low | `. ./.env` 통째 source — 값이 셸로 해석되고, source 가 크론 env 뒤라 `.env` 에 `BACKUP_ONLY`·`BACKUP_LOG` 등이 생기면 크론 줄 값을 덮는다. `BACKUP_DB_CONTAINER`·`BACKUP_STAGING_PARENT` 가 `.env.example` 에 없어 새 호스트는 기본값(`/tmp` tmpfs)으로 떨어진다. 헬스체크처럼 키 단위로 읽으면 둘 다 닫힌다 | 최상위 `. ./.env`, `CONTAINER`, `TMPDIR` |
| N-18 | Low | 평일 틱·호가 0행은 stderr 한 줄(rc 0) — 알림·헬스체크 어디에도 안 간다. 소급 수집이 안 되는 유일한 데이터의 수집 사망이 이 경로로는 조용하다 | `dump_ticks_today` |
| 관찰 | — | `dump_core` 검증은 제외 목록과의 교집합만 본다 — 청크 조회가 0행으로 성공하면 검증도 통과한다 | `dump_core` |
| 관찰 | — | `sync_host_files` 의 소스 경로 없음은 `⚠️` 로그뿐, 알림이 아니다 | `sync_host_files` |
| 관찰 | — | `SHARADAR_DIR` 이 사용자 홈 절대경로로 하드코딩(레포에 이미 있는 경로라 새 노출은 아님). 수동 함수 전용 | `SHARADAR_DIR` |
| 관찰(확인 필요) | — | 평일 19:00 덤프와 `daily_bars_raw` 쓰기 겹침(5절) | 크론 시각 |

## 7. 테스트 커버리지

- 이 스크립트를 직접 실행하는 테스트는 없다. 알림 경로는 `tests/test_cron_run.py`(래퍼·alert.sh)와 `tests/test_alert.py` 가 간접으로 덮는다. 마커를 읽는 쪽(`report_backup_freshness`)도 테스트가 없다.
- 빈틈: `case` 분기·사용법 오류, `keep_newest` 의 남길 개수 경계와 빈 목록, `prune_old` 의 `ticks_daily` 날짜 비교, `dump_core` 누출 검증, `on_exit` 의 마커/알림 분기. 가짜 `docker`·`rclone`·`date` 를 PATH 앞에 두는 헬스체크 테스트 방식(`tests/test_toss_news_monitor.py`)을 그대로 쓰면 DB·드라이브 없이 덮을 수 있다.
