# scripts/daily_health_check.sh — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: H-03(consensus 미점검), N-02, N-04, N-08, N-09, N-10, N-13

## 1. 개요

- 역할: 24/7 전환(2026-09-11)으로 `wait_and_stop.sh` 의 종료 경로와 함께 죽은 관측(커버리지·실패·paused)을 독립 실행으로 되살린 점검 스크립트. 이후 공매도 행 수, 복제 슬롯, 테마 신선도, 토스 뉴스 신선도, 드라이브 백업 신선도, swing-it 전진 모의매매 장부, `earnings_disclosures` 수집 점검이 붙었다. **읽기만 한다** — 컨테이너를 건드리지 않는다.
- 호출: `deploy/crontab.simnode` 매일 11:35·18:10 KST, `cron_run.sh health-check` 로 감싼다. 로그 `~/logs/quant-airflow/daily_health_check.log`.
- 상태: 살아 있다. `docs/operations.md` "알림" 표의 헬스체크 경로.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 셸 옵션 | `set -uo pipefail`(`-e` 없음 — 한 점검 실패가 나머지를 막지 않는다). 시작 시 `cd "$(dirname "$0")/.."` |
| 입력 env | `BACKUP_OK_MARKER`(기본 `~/logs/quant-airflow/backup_last_ok`), `PAPER_WORKTREE`(기본 `~/srv/swing-it-paper` — swing-it 모의매매 크론 전용 Orca 밖 clone, 2026-12-21), `PAPER_LOG`(기본 `~/logs/swing-it-paper.log`). 테스트는 `PATH` 앞에 가짜 `docker`·`date` 를 둔다 |
| `.env` 에서 읽는 키 | `AIRFLOW_META_USER`·`AIRFLOW_META_DB`·`TIMESCALE_USER`·`TIMESCALE_DB`·`BACKUP_DB_CONTAINER`(없으면 `quant-airflow-timescaledb-replica-1`) — `env_get` 으로 키 단위 |
| 상수 | `PAPER_LEDGERS`(leader 6팔), `PEAD_FIRST_ROW_CUTOFF="2026-11-06 12:00"`, `EARNINGS_DISCLOSURES_FIRST_RUN_CUTOFF="2026-12-08 12:00"` |
| 단계 | `report_coverage` → `report_short_selling` → `report_failures` → `report_paused` → `report_replication` → `report_theme_freshness` → `report_backup_freshness` → `report_paper_ledger` → `report_earnings_disclosures` → 경보가 있으면 `alert.sh warn "헬스체크 경보 N건 (날짜)"` 1건 |
| 종료코드 | **항상 0** — `cron_run.sh` 는 비정상 종료(예: bash 자체 실패)만 잡는다 |
| 계약 | `warn()` 이 로그에 `⚠️` 줄을 쓰고 `WARNINGS` 배열에 모은다 → 끝에서 한 번에 한 건(줄바꿈 본문). alert.sh 가 `[alert.py] …` 마커를 stdout 에 찍어 같은 로그로 들어간다. `backup_to_gdrive.sh` 와는 `backup_last_ok` 파일(mtime)·`BACKUP_DB_CONTAINER` 키를 공유한다. swing-it `paper_daily.sh` 와는 로그 머리 `== <날짜> …`·`실패:`·`시작 전`·`감시: 표류` 줄과 장부 jsonl 행 머리 형식을 공유한다 |

## 3. 데이터 흐름 명세

| 점검 | 읽는 DB·테이블/파일 | 쓰는 것 |
|---|---|---|
| `report_coverage` | kr_quant: `stocks`·`delisted_stocks`·`daily_bars`·`supply_demand`·`credit_balance`·`sector_index`·`shares_outstanding_history`·`ticks` | 표(psql `-c` 출력)를 로그에, 조건부 `⚠️` |
| `report_short_selling` | kr_quant: `daily_bars`(전 거래일), `short_selling` | 로그/`⚠️` |
| `report_failures` | 메타DB: `task_instance` | 로그/`⚠️` |
| `report_paused` | 메타DB: `dag` | 로그/`⚠️` |
| `report_import_errors` | 메타DB: `import_error` | 로그/`⚠️` |
| `report_replication` | kr_quant: `pg_replication_slots` | 로그/`⚠️` |
| `report_theme_freshness` | kr_quant: `theme_members`(scalp-it 소유), `daily_bars` | 로그/`⚠️` |
| `report_toss_news_freshness` | kr_quant: `daily_bars`, `news_articles`(`source='toss'`), `news_company_feed_fetches`(`status='done'`) | 로그/`⚠️` |
| `report_backup_freshness` | 파일 `backup_last_ok`(첫 줄 + mtime) | 로그/`⚠️` |
| `report_paper_ledger` | 파일: swing-it 워크트리 `research/paper/*_ledger.jsonl`, `swing-it-paper.log`; kr_quant: `sector_index`(code `001`), `ticks` | 로그/`⚠️` |
| `report_earnings_disclosures` | 메타DB: `dag_run`(`daily_dart_filing_dates`, success); kr_quant: `earnings_disclosures.rcept_dt` | 로그/`⚠️` |
| `report_bars_raw_freshness` | kr_quant: `daily_bars`(전 거래일·행 수), `daily_bars_raw` | 로그/`⚠️` |
| 끝 | `WARNINGS` | `alert.sh` → `alerts.log`(+웹훅) |

외부: `docker exec quant-airflow-airflow-meta-db-1 psql`(메타DB), `docker exec <BACKUP_DB_CONTAINER> psql`(PRIMARY). 비밀번호는 쓰지 않는다(컨테이너 안 로컬 접속). 웹훅은 alert.sh 경유.

## 4. 함수별 상세

### `log`, `warn`
- `log`: 타임스탬프 붙여 stdout. `warn`: `⚠️` 로그 + `WARNINGS` 에 추가. 하루 두 번 같은 경보가 두 번 가는 것은 허용(spec 2026-10-05).

### `env_get <KEY>`
- `.env` 에서 `^KEY=` 줄의 값(`-f2-`). 따옴표를 벗기지 않고 `tail -n 1` 도 없다 — 중복 키면 여러 줄이 `-U` 인자로 들어가고, 따옴표 값이면 따옴표째 쓰인다(N-10). `alert.sh` 의 같은 이름 함수와 다르다.

### `meta_q <SQL>`
- 메타DB 에 `-tAc`, stderr 버림. 실패하면 빈 문자열(종료코드는 호출자가 대개 안 본다 — `report_earnings_disclosures` 만 `if !` 로 본다).

### `ts_psql <psql 옵션...>`
- PRIMARY 컨테이너에서 psql. 옵션을 그대로 넘긴다. **statement_timeout 은 호출자가 각자 붙인다** — 붙인 곳과 안 붙인 곳이 섞여 있다(N-09).

### `report_coverage`
- 토·일(`date +%u` ≥ 6) 건너뜀. 17시 전(11:35 실행) 건너뜀 — 16:00 수집 전이라 오보였다.
- 표: 상폐 제외 유니버스(`stocks` − `delisted_stocks`) 대비 오늘 `daily_bars`·`supply_demand` 누락 수, `credit_balance` 는 전 거래일(`daily_bars` 의 오늘 미만 최대일) 기준, `sector_index` 는 최근 30일에 나타난 코드 중 오늘 없는 것, `shares_outstanding_history` 는 최근 7일 행 없는 종목. 표는 로그에만, 조회 실패 시 `⚠️ 커버리지 점검 실패`.
- 경보: 오늘 `ticks` 가 있고(장이 열렸다) 상폐 제외 `daily_bars` 오늘 누락이 100 이상이면 `⚠️ 16:00 수집 실패 의심`. 휴장일엔 틱이 없어 조용하다. `ticks` 는 scalp-it 이 쓰는 테이블이라 그쪽 수집이 죽은 날엔 이 경보도 같이 꺼진다.
- 임계값은 `daily_bars` 하나뿐 — 나머지 테이블은 표로만 남는다. statement_timeout 없음(N-09). 머리 주석은 "커버리지 6개 테이블" 이라 하지만 질의는 5개다(N-13).

### `report_short_selling`
- 전 거래일 행 수 `n` 과 그 앞 20일 창의 일별 행 수 중앙값 `med`. `asof` 가 비면 `⚠️ 점검 실패`, `n=0` 이면 `⚠️ 안 돌았거나 소스 막힘`, `2n < med` 면 `⚠️ 반쪽 수집 의심`, 아니면 로그. 주말·오전에도 돈다(토 10:00 수집분을 그날 확인). statement_timeout 없음(N-09).

### `report_failures`
- `task_instance` 에서 `state='failed'` 이고 `coalesce(end_date, start_date)` 가 최근 24시간 안인 `dag.task` 목록. 비면 "없음", 있으면 `⚠️`, 메타DB 조회 실패도 `⚠️`. 실패 하나가 연속 두 실행에 찍힌다(상태 파일 없는 "직전 실행 이후" 보다 빠뜨림이 없는 쪽을 택했다 — N-02 해결, #59).
- 한계: `upstream_failed` 는 세지 않는다(상류가 이미 잡힌다는 전제). 계속 `running` 인 태스크(타임아웃 없는 걸린 수집기)는 보지 않는다.
- 토스 차단(10-30~) 이후 평일엔 이 줄이 매번 `⚠️` 였다(N-04) — 2026-12-07 토스 태스크를 끄고 빼서 해소(#62).

### `report_paused`
- `is_paused AND is_active` 인 DAG 목록 — `airflow-init` 이 기동 때 전부 unpause 하므로 보통 비어야 한다. `schedule=None` DAG 는 paused 가 아니라 잡히지 않는다(의도).
- 한계: import error 로 파싱이 안 되는 DAG 는 여기에도 `report_failures` 에도 안 잡힌다. `dags/_common.py` 가 파싱 시점에 `collectors.config`·`proc`·`alert` 를 import 하므로 그 셋 중 하나가 깨지면 23개 DAG 가 한꺼번에 사라진다(N-08) — `report_import_errors` 가 `import_error` 행 수·파일명을 `⚠️` 로 잡는다(#59).

### `report_replication`
- `pg_replication_slots` 를 조회. 조회 실패(종료코드)와 0행을 구분한다. 0행 = 단일 호스트 정상. 남은 슬롯이 `active=f` 면 WAL 을 붙잡는다는 `⚠️`, `wal_status` 가 lost·extended 면 `⚠️`. statement_timeout 없음(N-09).

### `report_theme_freshness`
- `theme_members.snapshot_date` 최대와 `daily_bars.date` 최대의 차이(일). 하나라도 비면 `⚠️ 점검 실패`, 차이 > 0 이면 `⚠️ 묵었다`. 휴장일엔 둘 다 안 움직여 오탐이 없다. scalp-it 테마 스냅샷의 감시를 이 레포가 대신한다. statement_timeout 없음(N-09).

### `report_toss_news_freshness` (2026-12-07 삭제, #62)
- statement_timeout 30초. 기대일 = 오늘 미만 30일 안의 `daily_bars` 최대일. 하이라이트(`news_articles` source toss 의 `collected_at` KST 날짜)와 종목별 원장(`news_company_feed_fetches` done 의 `finished_at` KST 날짜)이 기대일보다 이르거나 없으면(`없음`) 한 줄로 `⚠️`. 조회 실패는 `⚠️ 점검 실패`.
- 토스 차단이 계속되는 동안 매 실행 울렸다(N-04). **2026-12-07 토스 수집을 코드에서 끄면서 함수·호출·테스트를 지웠다(#62)** — 스크립트엔 이유 주석만 남는다. 위 설명은 되살릴 때를 위한 기록이다.

### `report_backup_freshness`
- 마커 파일이 없으면 `⚠️ 성공 기록 없음`. 있으면 첫 줄(시각 문자열)과 mtime 나이(시간). 36시간 이상이면 `⚠️`. 마커는 `backup_to_gdrive.sh` 의 EXIT 트랩이 `BACKUP_ONLY=all` 성공 때만 쓴다 — 16:15 틱 백업 성공은 이 점검에 반영되지 않는다.

### `report_paper_ledger`
- swing-it 전진 모의매매(`paper_daily.sh`, 평일 07:43) 감시. `paper_daily.sh` 밖에서 보는 이유는 크론·워크트리가 죽으면 그쪽이 자기 실패를 못 적기 때문이다.
- 평일: 로그에서 `== <오늘> ` 로 시작하는 첫 줄 이후만 잘라 본다. 없으면 `⚠️ 실행 흔적 없음`, `^실패:` 줄이 있으면 `⚠️`. pead 구간(머리 마지막 필드가 `pead_rank_F1`)을 따로 떼어 둔다.
- 워크트리의 `research/paper` 가 없으면 `⚠️` 후 종료.
- 기대일 = 크론일(토·일이면 금요일) **미만**의 `sector_index` code `001` 최대일(30초 timeout). 조회 실패면 `⚠️` 후 종료. 기대일 다음 날부터 크론일 전까지 `ticks` 가 있으면 "달력이 밀렸다" `⚠️`.
- `arm_dates`(내부 함수): `{"date": "...", "arm": "..."` 로 시작하는 행에서 팔별 마지막 날짜. leader 6팔 장부 각각이 비었으면 `장부없음`, 팔 날짜가 기대일과 다르면 모아서 한 줄 `⚠️`.
- `pead_rank_F1`: 장부 최신이 기대일이면 로그, 다르면 `⚠️`. 행이 없으면 시한(`PEAD_FIRST_ROW_CUTOFF`) 뒤면 `⚠️`, 주말이면 로그, 오늘 pead 로그에 `^시작 전` 이 있으면 로그, 아니면 `⚠️`.
- `mtf30_fwd`: 행 머리가 `{"arm": "mtf30_fwd", "asof": ...` 라 `arm_dates` 가 못 읽어 따로 최대 `asof` 를 본다. 없으면 `⚠️`, 기대일과 다르면 `⚠️`. 오늘 로그에 `^감시: 표류` 가 있으면 `⚠️`.
- 다른 레포(swing-it) 연구 산출물의 형식·경로에 결합돼 있다 — 그쪽 장부 키 순서나 워크트리 경로가 바뀌면 여기서 오경보가 난다. 분석 코드가 아니라 감시라 CLAUDE.md §3 "분석 코드는 두지 않는다" 와는 충돌하지 않는다.

### `report_earnings_disclosures`
- ① 메타DB `dag_run` 에서 `daily_dart_filing_dates` 성공 런의 최대 `end_date`(KST 문자열)와 경과 시간. 조회 실패 `⚠️`. 성공 런이 없으면 `EARNINGS_DISCLOSURES_FIRST_RUN_CUTOFF` 뒤에만 `⚠️`. 96시간 이상이면 `⚠️ 런이 멈췄다`(금 20:10 → 월 11:35 = 64시간이라 주말엔 조용).
- ② kr_quant `max(rcept_dt)` 와 오늘과의 차이(30초 timeout). 조회 실패 `⚠️`, 40일 이상이면 `⚠️`(2019~ 최대 공백 35일).
- 실행 0회(§5)를 DAG 하나에 대해 잡는 유일한 점검이다. 같은 장치가 다른 DAG 엔 없다.

### 끝
- `WARNINGS` 가 있으면 줄바꿈으로 이어 `alert.sh warn` 에 stdin 으로 넘긴다. `exit 0`.

## 5. 불변식·규약

- 읽기 전용, 컨테이너 기동·정지 없음(§1 대상 아님).
- `.env` 는 키 단위로만 읽는다 — 시크릿을 자식에 퍼뜨리지 않는다. 다만 파서가 alert.sh 와 다르다(N-10).
- 임시 조회 statement_timeout 규약(10-14 사고 메모): 토스·장부·earnings 점검만 `SET statement_timeout='30s'` 를 붙인다. 커버리지 질의는 `NOT EXISTS` 6개를 압축 하이퍼테이블에 거는 가장 무거운 쿼리인데 timeout 이 없다. `docker exec` 자체에도 타임아웃이 없어 DB 가 멈추면 크론 실행이 끝나지 않는다(N-09).
- 거래일 달력을 따로 두지 않고 `daily_bars`·`sector_index 001`·`ticks` 존재로 판정한다 — 휴장일 오탐을 구조로 막는 이 스크립트의 일관된 규약이다.
- §5 커버리지: 이 스크립트가 보는 테이블은 daily_bars·supply_demand·credit_balance·sector_index·shares·short_selling·theme_members·news(toss)·earnings_disclosures·daily_bars_raw 다(+ 메타DB `import_error`). `consensus`·`earnings`·`daily_bars_adjusted`·`naver_research_reports`·`wics_membership`·`index_*` 의 신선도는 보지 않는다(H-03 이 consensus 추가를 제안).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-02 | Medium | **해결(#59: 24시간 창·`report_bars_raw_freshness`)** `report_failures` 의 창이 "오늘 00:00 KST 이후 시작" 이라 18:10 이후 시작한 태스크 실패(`weekly_wics`·`daily_index_notices`·`daily_bars_raw`·`daily_dart_filing_dates`)는 어느 실행에도 안 잡힌다. 웹훅 URL 미설정이라 콜백 알림도 `alerts.log` 에만 있다. `daily_bars_raw` 는 신선도 점검도 없어 완전히 맹점이다. 창을 "직전 실행 시각 이후"(또는 최근 24시간)로 바꾸면 닫힌다 | `report_failures` |
| N-04 | Medium | **해결(#62, 2026-12-07)**: 토스 수집을 코드에서 끄고(`daily_toss_company_news` `schedule=None`, `collect_toss_news` 제거) `report_toss_news_freshness` 를 지웠다 — 원래: 토스 차단(10-30~) 이후 평일마다 `report_failures`(토스 태스크 4건)와 `report_toss_news_freshness` 가 매 실행 울려 경보 1건이 상시화됐다. 새 실패가 같은 알림 본문 안에 묻힌다. 차단을 알고 있는 동안은 그 둘을 한 줄 "알려진 장애" 로 접거나, 수집을 코드에서 끄는 결정이 필요하다(§1 승인 대상) | `report_failures`, `report_toss_news_freshness`, 끝의 `alert.sh warn` |
| N-08 | Low | **해결(#59: `report_import_errors`)** Airflow import error 점검이 없다. `_common.py` 가 파싱 시점에 collectors 세 모듈을 import 하므로 하나가 깨지면 전 DAG 가 import error — `report_failures`(실행 없음)·`report_paused`(paused 아님)로 안 보인다. `SELECT filename FROM import_error` 한 줄을 `warn` 으로 붙이면 된다 | `report_paused`, `meta_q` |
| N-09 | Low | `report_coverage`·`report_short_selling`·`report_theme_freshness`·`report_replication` 에 statement_timeout 이 없고 `docker exec` 타임아웃도 없다. `ts_psql` 안에서 `-c "SET statement_timeout='30s'"` 를 기본으로 앞세우면 한 곳에서 끝난다 | `ts_psql`, 각 report_* |
| N-10 | Low | `env_get` 이 따옴표를 벗기지 않고 `tail -n 1` 도 없다 — `.env` 에 따옴표 값·중복 키가 생기면 psql `-U`·`-d` 가 틀린 값으로 간다. alert.sh 의 `env_get` 과 맞춘다 | `env_get` |
| N-13 | Low | 머리 주석 "커버리지 6개 테이블" — 질의는 5개(`short_selling` 은 `report_short_selling` 으로 분리됐다) | `report_coverage` 주석 |
| H-03 | High(인용) | `consensus` 0행이 아무 점검에도 안 걸린다 — 여기에 `max(date)` 점검 추가를 감사가 제안했다 | 점검 목록 |
| 관찰 | — | `report_coverage` 의 수집 실패 경보가 scalp-it `ticks` 존재에 기댄다. 같은 날 틱 수집도 죽으면 일봉 누락 경보가 꺼진다(이중 장애 시 맹점) | `report_coverage` `market_open` |
| 관찰 | — | `report_paper_ledger` 기본 경로가 swing-it 크론 체크아웃(`~/srv/swing-it-paper`)에 고정돼 있다. 체크아웃을 옮기면 매 실행 `⚠️ 워크트리 없음` 이 된다(`PAPER_WORKTREE` 로 덮을 수 있지만 크론 줄은 넘기지 않는다) | `report_paper_ledger` |

## 7. 테스트 커버리지

- (`tests/test_toss_news_monitor.py` 는 #62 에서 `report_toss_news_freshness` 와 함께 지웠다.)
- `tests/test_earnings_disclosures_monitor.py`: 정상·주말 공백·런 멈춤·첫 런 시한 전후·데이터 정체·40일 미만 비수기·DB 실패.
- `tests/test_paper_ledger_monitor.py`: 전부 신선·`시작 전` 허용과 그 시한·장부 정체·팔별 경보·오늘/과거 `실패:`·죽은 크론·로그 파일 없음·워크트리 없음·주말 기대일·DB 다운·달력 정체(ticks)·mtf30 정체/표류.
- `tests/test_health_check_gaps.py`: `report_failures` 24시간·end_date 창과 조회 실패, `report_import_errors`(없음·있음·조회 실패·빈 답), `report_bars_raw_freshness`(신선·18:10·묵음·이력 없음·반쪽·DB 다운).
- 빈틈: `report_coverage`(주말/오전 건너뛰기, 100 임계값, 휴장일 틱 판정), `report_short_selling`(0행·절반 미만), `report_paused`, `report_replication`, `report_theme_freshness`, `report_backup_freshness`(36시간 경계) — 이 여섯 개는 테스트가 없다. `env_get` 의 따옴표·중복 키도 없다. CI 는 셸 스크립트에 shellcheck 를 돌리지 않는다.
