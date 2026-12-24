# 운영 — 가동 창 · 시크릿 · 저장소 구조

[← README](../README.md)

## 머신 가동 — 2026-10-07 이후: simnode 한 대, 24/7 상시

모든 것이 **simnode 한 대**에서 상시 구동한다(`restart: unless-stopped`, cron 으로 껐다
켜는 대상이 아니다). 2026-09-11 ~ 10-06 엔 trader(N100)가 읽기 전용 리플리카와 장중
라이브(틱 수집·짝꿍 감지기·daytrade-it 뉴스 데몬)를 맡았는데, 10-07 에 trader 를 처분하며
라이브 크론을 각 레포의 `deploy/crontab.simnode` 로 합쳤고 리플리카와 `trader_replica`
슬롯은 없앴다. 아래 "왜 창을 나눴었나"는 그보다 더 이전(한 호스트에 다 얹혀 있던
시절)의 기록이다.

| 호스트 | 스택 | 역할 |
|---|---|---|
| **simnode** | `docker-compose.airflow.yml` + `docker-compose.replica.yml` | Airflow · TimescaleDB **PRIMARY**(:5433, 이름만 replica — 2026-09-11 `pg_promote()`) · 장중 라이브(scalp-it·daytrade-it 크론) · 백업 · 헬스체크 |

**두 번째 DB 사본이 없다.** 디스크가 죽으면 남는 것은 구글 드라이브뿐이다 — 19:00 core
(매일)·19:00 `gptquant` DB(매일, daytrade-it 뉴스 신호 — 2026-10-08 추가; 리플리카가
클러스터 통째로 복제하던 시절엔 따로 뜰 필요가 없었다)·평일 16:15 그날 틱·호가
(`BACKUP_ONLY=ticks-today`)·일요일 통짜(ticks_full).

DB 밖 파일도 19:00 에 함께 올라간다(2026-10-08~, `sync_host_files`): 각 레포의 `data/`
(daytrade-it 종이매매 장부 jsonl, scalp-it `dart.db`·매매일지·감지기 로그)와 `~/of80`(83~96번
연구 캐시·모델, 가상환경은 빼고 `pip freeze` 만), `~/data`(portfolio-research 실험 좌표·산출물 — duckdb·
`sharadar/`·`dartdoc_cache/` 는 뺀다). `rclone copy` 라 바뀐 파일만 올라가고 여기서
지운 파일은 드라이브에 남는다. `~/trader-archive` 는 한 번 묶어 올렸다(아래 표).

**드라이브 구조** (`2.4. 트레이딩/3. stocks 주식/`):

| 경로 | 내용 | 보존 |
|---|---|---|
| `quant-airflow-backup/core/` | kr_quant 덤프(무거운 4테이블 제외), 매일 | 최신 1개 |
| `quant-airflow-backup/ticks_full/` | kr_quant 통짜 덤프, 일요일 | 최신 1개 |
| `quant-airflow-backup/ticks_daily/<날짜>/` | 그날 틱·호가 csv, 평일 16:15 | 최신 통짜 날짜 이전은 지운다 |
| `quant-airflow-backup/gptquant/` | gptquant DB 덤프, 매일 | 최신 1개 |
| `quant-airflow-backup/sharadar/` | 구독 해지 전 마지막 duckdb(2026-09-13)·벌크 원본(2026-08-11) | 고정 |
| `simnode-files/{daytrade-it-data,scalp-it-data,swing-it-data,of80,portfolio-research-data}/` | DB 밖 파일 거울(삭제는 안 따라감), 매일. swing-it 은 쌍 파일(`eval/persistence_swing/pairs`, DB 에서 재생성)을, portfolio-research 는 duckdb·`sharadar/`·`dartdoc_cache/` 를 뺀다 | 최신본만 |
| `simnode-files/trader-archive/` | 은퇴한 trader 의 남은 자료 묶음·크레덴셜(README 있음) | 고정 |

덤프는 전부 **누적 스냅샷**이다(DB 에 보존정책이 없어 오래된 행이 안 지워진다) — 새 덤프가 옛
덤프를 품으므로 날짜별 옛 사본은 이력이 아니라 중복이다. 그래서 `prune_old` 가 매일 19:00 끝에
위 표대로 지운다(오늘 업로드가 성공하고 md5 대조를 통과했을 때만, 휴지통을 거치지 않고 바로 지운다 —
2026-12-11 사용자 결정으로 되돌리기용 날짜별 사본을 두지 않는다). 2026-10-08 에
처음 정리하며 56.3GiB → 22.7GiB 가 됐다(똑같은 `us.duckdb` 5벌, 구독 해지 뒤 낡은 `us_micro`
판본 4개, 통짜가 품는 옛 core 들).

역할 확인은 이름이 아니라 `SELECT pg_is_in_recovery();`(PRIMARY=false)로 한다.
뒤집힌 경위는 `docker-compose.replica.yml` 헤더에 있다.

DAG 스케줄(`schedule="0 16 * * 1-5"` 등)은 전부 `pendulum.datetime(..., tz="Asia/Seoul")`
로 tz-aware 하게 박혀 있어 Airflow 호스트의 OS 타임존과 무관하게 KST 로 해석된다
(Airflow 는 DAG 자체의 타임존으로 크론을 계산하지 그 컨테이너가 도는 OS 로케일을
보지 않는다). 다만 이 레포가 아닌 **plain cron**(다른 레포가 그 호스트에 등록하는
것들)은 OS 타임존을 그대로 쓰므로, Airflow 호스트를 옮길 때마다 `timedatectl` 로
`Asia/Seoul` 인지 확인한다.

`docker compose --profile ui` 개념은 없어졌다 — `docker-compose.airflow.yml` 의
`airflow-webserver` 는 기본으로 뜬다(상시 호스트라 657MB RSS 가 더는 아깝지 않다).

<details>
<summary>왜 창을 나눴었나 (2026-08-25 ~ 2026-09-10, 한 호스트 시절의 기록)</summary>

스페어 PC(N100, 지금의 trader) 하나에 Airflow 까지 얹혀 있던 시절엔 24시간
켜 두지 않고 **창 넷으로 나눠 띄웠다** — 장전 창과 오전 창은 평일/매일, 저녁 창은
평일용과 토요일용이 따로 있어 하루에 최대 세 창이 떴다.

| 창 | 기동 | 대상 |
|---|---|---|
| 0 — 장전 판단 | 평일 08:40 (지평선 09:00) | premarket_news_judgment(08:45) — 시가 진입 판단용 LLM 뉴스/공시 판단, 09:00 개장 전 완료 필요 |
| 1 — 오전 수집 | 매일 10:00 (지평선 11:30) | catchup · short_credit · listed_shares · 주간/월간 백필 |
| 2 — 평일 저녁 | 평일 15:55 | daily_collection(16:00) · earnings(16:00) · price_adjust(16:55) · consensus(17:00) · sharadar(화~금 17:30) |
| 3 — 토요일 저녁 | 토 17:20 | sharadar(17:30) 하나 |

> 2026-09-14 부로 `daily_sharadar` 는 구독 해지로 꺼져 있다(`schedule=None`) —
> 위 표의 sharadar 항목은 과거 창 구성의 기록이다.

각 창은 `scripts/wait_and_stop.sh` 가 "그 지평선까지 예정된 DAG 가 전부 끝났는가"를
Airflow 메타DB 에 물어 조기 종료했다(레거시 스크립트, 지금은 어느 크론도 안 부른다
— 필요하면 되살릴 수 있게 지우지 않고 남겨둔다).

**왜 한 창이 아니었나.** 10:00 기동 → 마지막 DAG 까지 한 창이면, 실측 가동 521분
중 작업이 138분(27%)이고 **380분(73%)이 오전 수집과 저녁 수집 사이의 유휴**였다.
오전 DAG 는 전날 확정 데이터를 받으므로 미룰 수 없고, 저녁 DAG 는 장마감(15:30)
이후에만 데이터가 나오므로 앞당길 수 없다 — 스케줄을 붙이는 건 원리적으로 불가능해
창을 나누는 게 유일한 답이었다.

> ⚠️ `wait_and_stop.sh` 는 **airflow 4종(스케줄러·웹서버·init·메타DB)만 내렸다.**
> `timescaledb` 는 이 저장소 전용이 아니라 다른 프로젝트(scalp-it)의 장중 틱
> 수집이 같은 컨테이너를 썼는데, 같은 `docker compose` 스택에 있었기 때문에
> `wait_and_stop.sh` 가 airflow 4종만 골라 내려도 **컨테이너 재부팅·정지 조합에
> 따라 timescaledb 까지 같이 내려가는 경로가 있었다.** `db_guard.sh`(scalp-it)가
> 그 반창고였다. 지금은 timescaledb 가 아예 다른 compose 파일 — 다른 관리
> 대상이라 이 위험 자체가 없다.

</details>

## 배포 — 푸시 한 번이 두 호스트에 닿는 경로

도구는 전부 dotfiles 에 있다(`git/hooks/*`, `bin/pull-all`, `bin/cron-install`, 각
호스트 `deploy/crontab.<host>`). 이 절은 "내가 푸시하면 무엇이 어디까지 자동인가" 다.

```
git push (simnode)
 ├ pre-push: 커밋 신원 가드 → ci-local (이 레포 .github/workflows/ci.yml 을 전용
 │           워크트리에서 그대로 실행 — Install·Lint·DAG 파싱·시크릿 스캔·Test).
 │           sparse 메인에서 만든 워크트리는 스스로 un-sparse 한다.
 ├ 원격 반영 확인(최대 2분) → 푸시한 호스트에서 cron-install
 └ (상대 호스트가 있으면) ssh → pull-all → cron-install — 2026-10-07 부터 없다.
   다른 PC 에서 푸시하면 simnode 는 07:50 동기화에서 받는다.
   실패·미반영은 scripts/alert.sh 로 알림(~/.cache/push-sync.log 에도 남는다)
안전망: 07:50 pull-all --ci-gate + cron-install, 08:50 pull-all --check —
        둘 다 cron_run.sh 로 감싸 ⏸/✗/behind 가 알림으로 간다.
```

**받은 코드가 언제 효력을 갖나** (simnode):

| 바뀐 것 | 효력 |
|---|---|
| `dags/` · `collectors/` · `scripts/` | 즉시 — bind-mount. DAG 파일은 스케줄러 재파싱(최대 30분, `MIN_FILE_PROCESS_INTERVAL=1800`) 뒤, 콜렉터는 다음 태스크부터 |
| `deploy/crontab.simnode` | push-sync 의 cron-install 직후 |
| `docker-compose.airflow.yml` env · `docker/requirements.txt` · `Dockerfile` | **자동 아님** — `docker compose -f docker-compose.airflow.yml up -d [--build]` 가 필요하고 그건 스케줄러 재생성이라 CLAUDE.md §1 승인 대상 |
| `sql/migrations/*.sql` | **자동 아님** — 손으로 적용(마이그레이션 파일 하단 절차) |

## 알림 — 사고는 로그가 아니라 사람에게 간다

설계: `docs/superpowers/specs/2026-10-05-alert-channel-design.md`. 전송기는
`collectors/alert.py` 하나(Discord 웹훅 POST, stdlib 만), bash 입구는
`scripts/alert.sh`, 크론 줄 래퍼는 `scripts/cron_run.sh`.

| 발생지 | 언제 | 어떻게 |
|---|---|---|
| Airflow 태스크 | **재시도를 다 쓴 최종 실패**만 | `dags/_common.py` `DAG_DEFAULT_ARGS["on_failure_callback"]` |
| `daily_health_check.sh` | `⚠️` 가 하나라도 있으면 실행당 1건 | `warn()` 모음 → `alert.sh` |
| `daily_health_check.sh` `report_paper_ledger` | swing-it 전진 모의매매 — 오늘 실행 흔적 없음·`실패:` 줄·워크트리 없음·장부 날짜가 전 거래일(sector_index 001, 크론 기준)과 다름 | 위 `warn()` 경로(`paper_daily.sh` 밖이라 죽은 크론도 잡힌다) |
| `daily_finalize.check_data_quality` | 전 거래일 분봉 세션 범위·기준가 항등식·원주가 카나리아 중 하나라도 깨질 때(재시도 0, 상류 실패에도 돈다, 10분 제한). 로그의 `[FAIL:<원인>]` 이 접속 실패·표본 부족·항등식 불일치·세션 이탈·카나리아·조정주가 이음매·조정주가 카나리아·수급 미확정을 가른다. 수급 미확정은 06:30 재수집이 일봉만 받고 수급을 못 받은 날이다(그날 16:00 수집이 덮는다). 조정주가 대 원주가, 상장주식수 카나리아·연도별 결측률도 실패로 끝나 알림이 간다(`ADJUSTED_STRICT`·`SHARES_STRICT` = True, `collectors/data_checks.py`) — False 로 내리면 `[WARN]`(종료 0, 알림 없음)이 된다 | 위 Airflow 태스크 콜백 — 원천 정의 변경(새 세션·`flu_rt` 기준가·수정주가 혼입)·조정주가 이음매, `docs/schema.md` 애프터마켓 절 |
| `backup_to_gdrive.sh` | rc≠0 로 끝날 때 | EXIT 트랩 → `alert.sh` (본문: `BACKUP_LOG` 꼬리). 전체 경로가 성공하면 `~/logs/quant-airflow/backup_last_ok` 에 시각을 남기고, 헬스체크가 36시간 넘게 묵으면 `⚠️` 로 잡는다 |
| simnode 크론 3줄 | 스크립트가 뜨기 전에 죽을 때 | `cron_run.sh` (안에서 이미 알렸으면 `[alert.py]` 마커로 생략) |

**URL 이 없으면** 모든 경로가 `~/logs/quant-airflow/alerts.log`(컨테이너는
`logs/alerts.log`)에만 쓰고 종료 0 이다. 알림 코드가 본작업을 죽이는 일은 없다.

**URL 을 넣는 날:**

1. Discord 채널 설정 → 연동 → 웹훅 → URL 을 `quant-airflow/.env` 에
   `ALERT_WEBHOOK_URL=…` 로.
2. simnode 에서 `scripts/alert.sh info "알림 통로 개통"` — 채널에 오면 끝.
3. Airflow 컨테이너는 env 를 기동 때 읽으므로 **승인 받고** 장 마감 후
   `docker compose -f docker-compose.airflow.yml up -d` (스케줄러·웹서버 재생성).
   그 전까지 콜백은 `logged-only` 로 동작한다 — 의도된 상태다.

성공 알림·재시도 알림·중복 억제는 없다 — 시끄러워지면 그때 넣는다.

## 시크릿 처리

`KIWOOM_APP_KEY`/`KIWOOM_APP_SECRET`(실계좌 키)와 `DART_API_KEY`(_2/_3)는
`airflow-webserver`·`airflow-scheduler` 컨테이너에 평문 env 로 전달되지 **않는다.**
`airflow-init` 컨테이너가 이 값을 한 번만 읽어 `airflow variables set` 으로 Airflow
메타DB 에 **Fernet 암호화**해 저장하고, DAG 태스크는 실행 시점에 `Variable.get()` 으로
꺼내 수집기 서브프로세스 환경에만 주입한다(`dags/_common.py` 의
`kiwoom_env()`·`dart_env()`). 로그로 새는 것은 `collectors/proc.py` 의 줄 단위
마스킹과 `config.mask_dsn` 이 막는다.

TimescaleDB 접속 정보(`TIMESCALE_*`)는 LAN 내부용이라 평문 컨테이너 env 로 두었다.
필요하면 Airflow Connection 으로 옮길 수 있지만, 지금 범위에서는 과하다고 판단했다.

`.env` 는 절대 커밋하지 않는다(`.gitignore` 에 포함).

## 저장소 구조

```
dags/                  # 17개 DAG — run_collector()로 `python -m collectors.X` 실행
  _common.py           #   공유 헬퍼: timescale_dsn()/kiwoom_env()/dart_env()/run_collector()
collectors/            # 수집 로직 자체 보유 (kr_quant 런타임 의존 없음)
  storage.py           #   스키마 + upsert 전체 (sqlite/Postgres 듀얼 백엔드)
  config.py            #   자격증명 로딩 + 키움 클라이언트 생성 + DSN 마스킹 + DART 키 목록(정본)
  kiwoom_cli.py        #   전종목 스윕 콜렉터 공통 CLI(인자·세션·유니버스·배너)
  proc.py              #   자식 프로세스 스트리밍 + 줄 단위 시크릿 마스킹(정본)
  alert.py             #   운영 알림 전송기(Discord 웹훅, stdlib 만) — 유일한 출구
  {daily_bars,supply_demand,short_credit,...}.py   # 소스별 수집기
  news_toss.py            #   토스 뉴스(krx-news-client) → news_articles/news_article_tickers (휴면, 2026-12-07 끔)
  naver_delisted_bars.py  #   폐지 종목 과거 일봉(키움은 빈 응답을 '성공'으로 준다)
  dart_shares.py          #   상장주식수(DART). 기본은 폐지 종목, `--listed` 는 상장 종목 과거 백필. 재개 단위 (종목, 연도), 마커는 DART 013 뿐, `--original` 은 첫 공시 도장(039)
  sharadar_bulk.py        #   미국 벌크 스냅샷 동기화, sharadar_build.py 가 스토어 재구축
scripts/
  alert.sh / cron_run.sh # 알림 bash 입구 · 크론 줄 래퍼(rc≠0 이면 꼬리 30줄 알림)
  wait_and_stop.sh     # 레거시(2026-09-11부터 미사용) — 한 호스트 "가동 창" 시절의 조기 종료 스크립트
sql/init_timescale.sql # hypertable 스키마 + 청크/압축 정책 (신규 DB용)
sql/migrations/        # 기존 DB 변경분 — 001~013, docs/schema.md 참고
docker/Dockerfile      # collectors/ 의존성만 설치 (kr-quant editable install 없음)
docker-compose.replica.yml   # simnode — TimescaleDB PRIMARY(:5433, 이름만 replica), 24/7
docker-compose.timescale.yml # 옛 trader 리플리카(2026-10-07 폐기) — 새 호스트에 DB 를 처음 세울 때의 참고본
docker-compose.airflow.yml   # simnode — 스케줄러·웹서버·init·메타 Postgres, 24/7
```

**`dags/_common.py`** — DAG 마다 중복되던 DSN·자격증명 헬퍼를 한곳에 모았다.
`run_collector()` 는 수집기 stdout 을 태스크 로그로 실시간 스트리밍하고, 로그에 남을
수 있는 DSN 비밀번호를 마스킹한다(`collectors/config.py` 의 `mask_dsn` 을 재사용하는
단일 소스).

## swing-it(구 kr-quant) 와의 경계

수집(이 저장소)과 분석([swing-it](https://github.com/younghwan91/swing-it))은
프로세스도 저장소도 분리돼 있다. 분석 세션에서 실수로 수집기를 직접 실행해 DB
정합성이 깨지는 일을 막기 위해서다. `collectors/` 는 `swing_it` 패키지에 대한 런타임
의존이 전혀 없다(자체 `storage.py`·`config.py` 를 갖는다).

> **예외** — swing-it 은 여전히 `../swing-it:/opt/swing-it:ro` 로 마운트된다.
> `daily_price_adjust`·`weekly_price_adjust`(백조정 로직)가 swing-it 의 **작업 트리**를
> `PYTHONPATH=/opt/swing-it/src` 로 in-place 실행하기 때문이다(패키지 설치가 아니다).

### ⚠️ 이 결합이 뜻하는 것

- **swing-it 에서 커밋·브랜치 전환하는 순간 다음 DAG 런에 그대로 반영된다.** 버전 핀도
  배포 단계도 없다.
- **swing-it `pyproject.toml` 의 의존성은 Airflow 이미지에 설치되지 않는다.**
  `swing_it/price_adjust.py` 가 새 패키지를 import 하면 swing-it 쪽 테스트는 통과하고
  여기서만 죽는다.
- 실제 사고(2026-09-14): swing-it `eb2bf13` 이 가격제한 상수를 `krx_quant_core` import 로
  바꿔 16:55 런이 `No module named 'krx_quant_core'` 로 실패, `daily_bars_adjusted` 가
  09-11 에서 멈췄다. swing-it `ca93f6e` 에서 상수를 되돌리고 모듈에 "numpy·pandas 외
  의존성을 늘리지 않는다" 는 주석을 남겼다.
- 근본 해결(미적용): swing-it 을 태그로 핀해 이미지에 설치하고 라이브 마운트를 끊는다.
