# 아키텍처 — 소스에서 DB, 읽는 쪽까지

[← README](README.md) · [감사 결과](AUDIT_MASTER.md)

이 문서는 수집 파이프라인의 끝에서 끝까지(원천 → 클라이언트 라이브러리 → `collectors/` → `storage.py` →
TimescaleDB → 읽는 레포)와 시간표·호출 관계·외부 의존을 한곳에 모은다. 테이블·컬럼·단위·마이그레이션은
[`docs/schema.md`](docs/schema.md)가 정본이라 여기서 되풀이하지 않는다. 운영(배포 경로·알림·백업 보존)은
[`docs/operations.md`](docs/operations.md)가 정본이다. 모든 서술은 괄호 안 파일에서 확인할 수 있다.

## 1. 한 장 요약

```
 원천(HTTP)                    클라이언트 라이브러리(pip)          이 레포                                  저장                     읽는 쪽
 ─────────────                 ─────────────────────────          ───────                                  ────                     ──────
 키움 REST ───────────────────▶ kiwoom-client ───────┐
 DART OpenAPI ────────────────▶ krx-fundamentals-client ┤
 DART 공시(토스 뉴스 12-07 끔) ▶ krx-news-client ──────┤
 네이버(siseJson·m.stock·컨센서스) ─(collectors 가 직접)┤
 KRX(폐지 위젯·지수 공지) ────(collectors 가 직접)──┤
 wiseindex(WICS) ────────────(collectors 가 직접)──┤
 Anthropic Batch API ─────────(anthropic SDK)──────┤
                                                    ▼
          Airflow 스케줄러(dags/*.py) ─ run_collector() ─▶ python -m collectors.<X> ─▶ storage.connect(DSN)
                                                                                     │  upsert(ON CONFLICT)
                                                                                     ▼
                                              TimescaleDB PRIMARY(kr_quant, :5433)  ──▶ swing-it · portfolio-research(백테스트)
                                              hypertable + 압축(30일)                  ──▶ scalp-it · daytrade-it(장중 라이브)
                                                     ▲                                 ──▶ macro-sector-agent · sector-flow
                                                     │ swing_it.price_adjust(/opt/swing-it ro 마운트)가
                                                     └ daily_bars → daily_bars_adjusted 재생성
```

근거: `docs/guide.md`("구조" mermaid·"무엇을 수집하나"), `docker/requirements.txt`, `dags/_common.py`,
`collectors/storage.py` 모듈 docstring, `docker-compose.airflow.yml` 볼륨.

- 소스 호출·파싱은 클라이언트 라이브러리에 두고 `collectors/` 는 조립·적재만 한다(`CLAUDE.md` §3). 다만 네이버·KRX·
  wiseindex 처럼 전용 라이브러리가 없는 원천은 수집기가 직접 HTTP 를 부른다(`dags/weekly_delisted_stocks.py`·
  `dags/weekly_wics.py`·`dags/daily_index_notices.py` docstring).
- 라이브러리 버전은 이미지에 구워진다 — `kiwoom-client>=0.4.0`, `krx-news-client` 는 커밋 SHA 핀,
  `krx-fundamentals-client` 는 `@main`, `krx-quant-core==0.6.2`(swing-it `price_adjust` 용), `anthropic>=1.4.0`
  (`docker/requirements.txt`). 라이브러리 변경은 이미지 재빌드 전엔 들어오지 않는다(`CLAUDE.md` §3).
- 쓰기 경로는 이 레포 하나다. 예외는 같은 DB 에 다른 레포가 DDL 을 갖고 쓰는 테이블 — `ticks`·`minute_bars`·
  `quotes`·`quote_events`·`vi_events`·`theme_*`(scalp-it), `kqc_runs`(krx-quant-core)(`CLAUDE.md` §2).
- `daily_bars_adjusted` 는 이 레포 코드가 아니라 swing-it 작업 트리의 `swing_it.price_adjust` 가 만든다
  (`dags/daily_price_adjust.py`·`weekly_price_adjust.py`·`daily_finalize.py`, `docs/operations.md` "swing-it 과의 경계").

## 2. 실행 경로 — DAG 에서 DB 까지

```
dags/<dag>.py  (@dag(default_args=DAG_DEFAULT_ARGS) — 최종 실패 시 alert_task_failure → collectors.alert.notify)
  └ @task(**DEFAULT_TASK_KW)            retries=1, retry_delay=10분
      └ _common.run_collector(cmd, env=…, cwd="/opt/airflow")
          ├ print("$ " + _masked(cmd))  --db/--dsn 값은 *** 로
          └ collectors.proc.stream_subprocess(cmd)   자식 stdout 을 줄 단위로 마스킹해 태스크 로그로 되찍음
              └ python -m collectors.<X> … --db <timescale_dsn()>
                  ├ collectors.config        make_api()(키움 로그인)·load_keys()·mask_dsn()·DART_KEY_ENV_VARS
                  ├ collectors.kiwoom_cli    전종목 스윕 공통 CLI(--prod/--market/--limit/--db/--all-kinds/--rate)
                  ├ kiwoom_client / krx_fundamentals_client / krx_news_client / anthropic
                  └ collectors.storage       connect(DSN) → postgresql:// 이면 psycopg2, 아니면 sqlite 파일
                                              upsert_*()  execute_values 배치, 100종목 단위 중간 커밋
```

근거: `dags/_common.py`(`run_collector`·`_masked`·`DAG_DEFAULT_ARGS`·`DEFAULT_TASK_KW`), `collectors/kiwoom_cli.py`,
`collectors/config.py`, `collectors/storage.py` docstring, `docs/schema.md` "DB 쓰기".

자격증명 주입(`dags/_common.py`):

| 헬퍼 | 주입하는 것 | 원천 |
|---|---|---|
| `timescale_dsn()` | `postgresql://USER:PASS@HOST:PORT/DB` | 컨테이너 env `TIMESCALE_*` |
| `kiwoom_env()` | `KIWOOM_APP_KEY`·`KIWOOM_APP_SECRET` | Airflow Variables(Fernet) |
| `dart_env()` | `DART_API_KEY` + 있으면 `DART_API_KEY_2..4` | 〃 — 이름 목록 정본은 `collectors.config.DART_KEY_ENV_VARS` |
| `claude_env()` | `ANTHROPIC_API_KEY` | 〃 |
| `sharadar_env()` | `SHARADAR_API_KEY`, `PYTHONPATH=/opt/airflow:/opt/opt-portfolio/src` | 〃 |

Variables 는 `airflow-init` 이 기동 때 `.env` 값으로 `airflow variables set` 한다(`docker-compose.airflow.yml`).
웹서버·스케줄러 컨테이너 env 에는 키움·DART·Anthropic 키가 없다(`docs/operations.md` "시크릿 처리").

> 확인 필요: `DART_KEY_ENV_VARS` 는 `DART_API_KEY_4` 까지 알지만 `airflow-init` 은 `_3` 까지만 시딩한다
> (`collectors/config.py` vs `docker-compose.airflow.yml`). 4번 키를 넣으려면 init 스크립트도 고쳐야 한다.

swing-it 코드를 부르는 태스크 셋은 `cwd="/opt/swing-it"`, `PYTHONPATH=/opt/swing-it/src` 로
`python -m swing_it.price_adjust --rebuild-db` 를 돌린다(`daily_price_adjust`·`weekly_price_adjust`·`daily_finalize.rebuild_adjusted`).
이 명령과 `collectors.data_checks` 는 DSN 을 명령줄이 아니라 `KR_QUANT_DB` 환경변수로 받는다(`dags/_common.py`·`dags/daily_finalize.py`).

## 3. DAG 시간표 (KST)

모든 DAG 는 `start_date=pendulum.datetime(..., tz="Asia/Seoul")` 라 크론이 OS 타임존과 무관하게 KST 로 해석된다
(`docs/operations.md`). 모두 `catchup=False`·`max_active_runs=1`. `airflow-init` 이 기동마다 `dags/*.py` 를 전부
unpause 하므로 끄는 상태는 `schedule=None` 으로 코드에 둔다(`CLAUDE.md` §4, `docker-compose.airflow.yml`).

주의 — 스케줄은 KST 지만 **컨테이너 시계는 UTC** 다(`TZ` 미설정). 수집기 안의 `datetime.now()`·`date.today()` 는 UTC 날짜를
돌려주므로 09:00 KST 전에 도는 태스크는 전날 날짜를 본다. `premarket_news_judgment`(08:45)의 `knowledge_date` 가 이 때문에
하루 이르다 — [`AUDIT_MASTER.md`](AUDIT_MASTER.md) C-01.

### 3.1 하루 흐름

| 시각 | 요일 | DAG | 태스크 순서 → 실행 모듈(주요 인자) | 쓰는 테이블 | 키움 |
|---|---|---|---|---|---|
| 05:40 | 매일 | `daily_naver_research` | `collectors.naver_mstock research-daily --days 10` | `naver_research_reports` | |
| 06:30 | 화~토 | `daily_finalize` | `sector_index --days 3` → `combined --daily-days 3 --sd-days 3` → `swing_it.price_adjust --rebuild-db` → `data_checks`(retries 0, `trigger_rule=all_done`, 10분 제한) | `sector_index`·`daily_bars`·`supply_demand`·`daily_bars_adjusted`(검사는 읽기 전용) | ● |
| 08:45 | 평일 | `premarket_news_judgment` | `news_dart` → `news_judge`(`all_done`; `news_toss` 는 2026-12-07 제거, 토스 차단) | `disclosures`·`news_judgments`·`news_judge_batches` | |
| 10:00 | 화~토 | `daily_short_credit` | `short_credit --market all --prod --days 10` | `short_selling`·`credit_balance` | ● |
| 10:00 | 일 | `earnings_backfill` | `dart_earnings --db-table --multi-batch --all-codes --from-year 2016 --knowledge-date avail`(retries 2, 30분) | `earnings` | |
| 10:05 | 평일 | `daily_collection_catchup` | `combined --market all --prod --update` | `daily_bars`·`supply_demand`·`stocks` | ● |
| 10:05·16:05 | 평일 | `daily_news` | `news_dart` → `news_judge`(`all_done`; `news_toss` 는 2026-12-07 제거) | `premarket_news_judgment` 과 같다 | |
| 10:05 | 토 | `weekly_delisted_stocks` | `krx_delisted` → `naver_delisted_bars` → `dart_shares`(뒤 둘 retries 1, 20분; `naver_supply_demand` 는 2026-12-07 제거 — `frgn.naver` 소멸) | `delisted_stocks`·`daily_bars`(`source='naver'`)·`shares_outstanding_history`·`backfill_markers` | |
| 10:10 | 화 | `weekly_listed_shares` | `listed_shares --market all --prod` | `shares_outstanding_history`(`source='kiwoom'`) | ● |
| 10:20 | 매월 1일 | `monthly_listed_shares_backfill` | `dart_shares --listed --from-year 2016 --to-year 2025` | `shares_outstanding_history`(`source='dart'`)·`backfill_markers` | |
| 10:40 | 토 | `weekly_price_adjust` | 센서 `wait_for_delisted_bars` → `swing_it.price_adjust --rebuild-db` | `daily_bars_adjusted` | |
| 11:00 | 일 | `weekly_history_backfill` | `sector_index --days 0` → `short_credit --days 800 --resume-depth 330` | `sector_index`·`short_selling`·`credit_balance` | ● |
| 16:00 | 평일 | `daily_collection` | `sector_index --days 10` → `combined --market all --prod --rate 0.9 --daily-days 15 --sd-days 15` | `sector_index`·`daily_bars`·`supply_demand`·`stocks` | ● |
| 16:00 | 평일 | `daily_earnings` | `dart_earnings --db-table --multi-batch --all-codes --recent-quarters 2 --corrections-days 45` | `earnings` | |
| 16:55 | 평일 | `daily_price_adjust` | 센서 `wait_for_daily_bars` → `swing_it.price_adjust --rebuild-db` | `daily_bars_adjusted` | |
| 17:00 | 평일 | `daily_consensus` | `naver_consensus --db-table` + 월 `--all-codes` / 화~금 `--covered-days 90` | `consensus` | |
| 18:25 | 화 | `weekly_wics` | `wics --since 2026-10-01` | `wics_membership` | |
| 18:30 | 평일 | `daily_index_notices` | `krx_index_changes` | `index_notices`·`index_changes`·`index_constituents` | |
| 19:00 | 평일 | `daily_bars_raw` | `daily_bars --raw --days 5` → ETF `--raw --days 5 --codes 278530,069500,229200` → ETF `--days 15 --codes …` | `daily_bars_raw`·`corporate_actions`·`daily_bars`(ETF) | ● |
| 20:10 | 평일 | `daily_dart_filing_dates` | `dart_filing_dates --recent-days 14 --max-calls 400` | `earnings_disclosures` | |
| — | 꺼짐 | `daily_sharadar` | `sharadar_bulk --raw-dir …` → `sharadar_build --raw-dir … --store …`(옛 크론 `30 17 * * 2-6`) | DuckDB `/opt/us-data/us_micro.duckdb`(Postgres 아님) | |
| — | 꺼짐 | `daily_krx_shares` | `krx_shares --date <오늘>`(수동 전용, KRX 로그인 벽) | `shares_outstanding_history`(`source='krx'`) | |
| — | 꺼짐 | `daily_toss_company_news` | `news_toss_company`(옛 평일 17:10, 2026-12-07 끔 — 토스 차단, #62) | `news_articles`·`news_company_feed`·`news_company_feed_fetches` | |

근거: 각 `dags/<dag_id>.py` 의 `schedule`·태스크 본문. 쓰는 테이블은 각 DAG docstring 과 `docs/guide.md` 수집 표,
`docs/schema.md` 테이블 설명에서 옮겼다. `corporate_actions` 는 "일봉 백필·`daily_bars_raw` DAG 가 채운다"
(`docs/schema.md`). "키움 ●" 은 `kiwoom_env()` 로 같은 앱키에 로그인하는 DAG 다.

수동 전용 수집기(정기 DAG 없음): `daily_bars_adj_v2`(`python -m collectors.adjusted_v2`), `shares_original_filing`,
`naver_investor_trend`·`program_trading`(`flow_history`·`naver_mstock trend` 백필), `daily_bars_delisted_naver`·
`kind_delistings`(028, 수동 1회), `earnings_dart_doc`(`dart_doc_run`)(`docs/schema.md`, `docs/guide.md`).

### 3.2 DAG 사이 순서 — 시계가 아니라 센서

| 기다리는 쪽 | 센서 | 대상 태스크 | `execution_delta` | 시간 제한 | 모드 |
|---|---|---|---|---|---|
| `daily_price_adjust`(16:55) | `wait_for_daily_bars` | `daily_collection.collect_both` | 55분 | 20분(17:15 까지) | `reschedule`, poke 120초, `soft_fail=False` |
| `weekly_price_adjust`(토 10:40) | `wait_for_delisted_bars` | `weekly_delisted_stocks.backfill_delisted_bars` | 35분 | 90분 | 〃 |

근거: `dags/daily_price_adjust.py`, `dags/weekly_price_adjust.py`. 센서 시간 초과면 그날 조정가를 만들지 않고 빨갛게
남긴다 — 다음 런이 전량 재계산한다.

DAG 안 직렬화는 키움 토큰 때문이다: 같은 앱키로 따로 로그인하면 뒤쪽이 앞 토큰을 무효화한다(`8005`). 그래서
`collect_sector >> collect_both`, `finalize_sector >> finalize_both`, `backfill_sector >> backfill_short_credit`,
`collect_raw >> collect_etf_raw >> collect_etf_adjusted` 가 직렬이고, DAG 사이로는 화요일 10:00/10:05/10:10 의
5분 간격이 가드다(`dags/daily_collection.py`·`weekly_listed_shares.py`·`weekly_history_backfill.py`, `CLAUDE.md` §4).
scalp-it 크론도 같은 키를 쓴다 — 시각을 정할 땐 다른 레포 `deploy/crontab.simnode` 도 본다(`CLAUDE.md` §4).

### 3.3 호스트 크론 (`deploy/crontab.simnode`)

| 시각 | 요일 | 명령(전부 `scripts/cron_run.sh <이름> -- …` 로 감싼다) | 로그 |
|---|---|---|---|
| 11:35·18:10 | 매일 | `scripts/daily_health_check.sh` — 주요 테이블 최신 날짜·실패·paused·swing-it 모의매매 장부 점검, `⚠️` 가 있으면 알림 1건 | `~/logs/quant-airflow/daily_health_check.log` |
| 16:15 | 평일 | `BACKUP_ONLY=ticks-today scripts/backup_to_gdrive.sh` — 그날 틱·호가 | `~/logs/quant-airflow/backup_ticks_today.cron.log` |
| 19:00 | 매일 | `scripts/backup_to_gdrive.sh` — core 덤프·gptquant 덤프·일요일 통짜·DB 밖 파일 동기화·`prune_old` | `~/logs/quant-airflow/backup_to_gdrive.cron.log` |

이 파일은 dotfiles 의 `cron-install` 이 설치하고, 매일 07:50 `pull-all --ci-gate` → `cron-install` 이 origin/main 기준으로
반영한다(파일 머리말, `docs/operations.md` "배포"). 07:50·08:50 동기화 줄 자체는 이 레포가 아니라 dotfiles 에 있다.

### 3.4 하루 한눈에

```
05:40 naver_research ─ 06:30 finalize(키움, ~07:30) ─ 07:50 pull-all(크론) ─ 08:45 premarket_news
10:00 short_credit(키움, 화~토) / earnings_backfill(일)
10:05 catchup(키움, 평일) · daily_news · delisted(토)
10:10 listed_shares(키움, 화) · 10:20 monthly shares(1일) · 10:40 price_adjust(토, 센서) · 11:00 history_backfill(키움, 일)
11:35 health_check(크론)
16:00 daily_collection(키움, ~16:50) · daily_earnings ─ 16:05 daily_news ─ 16:15 ticks 백업(크론)
16:55 price_adjust(센서 → collect_both) ─ 17:00 consensus
18:10 health_check(크론) ─ 18:25 wics(화) ─ 18:30 index_notices
19:00 daily_bars_raw(키움, ~19:50) · 백업(크론) ─ 20:10 dart_filing_dates
```

## 4. 모듈 호출 관계

DAG → 수집기 모듈 → 외부 의존(직접 import 는 DAG 의 `python -m` 인자와 docstring·`docker/requirements.txt` 로 확인한 것만):

| 수집기 모듈 | 부르는 DAG | 원천 / 라이브러리 |
|---|---|---|
| `collectors.combined` | `daily_collection`·`daily_finalize`·`daily_collection_catchup` | 키움 ka10081·ka10059 / kiwoom-client, `kiwoom_cli` |
| `collectors.sector_index` | `daily_collection`·`daily_finalize`·`weekly_history_backfill` | 키움 ka20003·ka20006 |
| `collectors.daily_bars` | `daily_bars_raw` | 키움 ka10081(`--raw` = `upd_stkpc_tp=0`) |
| `collectors.short_credit` | `daily_short_credit`·`weekly_history_backfill` | 키움 ka10014·ka10013 |
| `collectors.listed_shares` | `weekly_listed_shares` | 키움 ka10001 |
| `collectors.dart_earnings` | `daily_earnings`·`earnings_backfill` | DART fnlttSinglAcnt·fnlttMultiAcnt / krx-fundamentals-client(`DartScraper`) |
| `collectors.dart_shares` | `weekly_delisted_stocks`·`monthly_listed_shares_backfill` | DART stockTotqySttus |
| `collectors.dart_filing_dates` | `daily_dart_filing_dates` | DART 공시 목록 |
| `collectors.news_dart` | `daily_news`·`premarket_news_judgment` | DART 공시 / krx-news-client |
| `collectors.news_toss` | 없음(휴면, 2026-12-07 태스크 제거) | 토스 하이라이트 피드 / krx-news-client |
| `collectors.news_toss_company` | `daily_toss_company_news`(꺼짐) | 토스 종목별 피드 / krx-news-client |
| `collectors.news_judge` | `daily_news`·`premarket_news_judgment` | Anthropic Message Batches(`claude-haiku-5-5`) / anthropic |
| `collectors.krx_delisted` | `weekly_delisted_stocks` | KRX `finder_listdelisu`(무로그인) |
| `collectors.naver_delisted_bars` | 〃 | 네이버 siseJson |
| `collectors.naver_supply_demand` | 없음(휴면, 2026-12-07 태스크 제거) | 네이버 `frgn.naver`(기관·외국인만) — stock.naver.com 으로 302, 사라짐 |
| `collectors.naver_consensus` | `daily_consensus` | 네이버 금융(FnGuide) |
| `collectors.naver_mstock` | `daily_naver_research` | 네이버 m.stock `/api/research/company` |
| `collectors.wics` | `weekly_wics` | wiseindex |
| `collectors.krx_index_changes` | `daily_index_notices` | index.krx.co.kr 지수운영공지(무로그인) |
| `collectors.krx_shares` | `daily_krx_shares`(꺼짐) | KRX MDCSTAT01501(로그인 벽) |
| `collectors.data_checks` | `daily_finalize` | DB 읽기 전용 |
| `collectors.sharadar_bulk`·`sharadar_build` | `daily_sharadar`(꺼짐) | Sharadar / opt_portfolio(`/opt/opt-portfolio/src`) |
| `swing_it.price_adjust`(외부 레포) | `daily_price_adjust`·`weekly_price_adjust`·`daily_finalize` | DB 전용 |

공통 내부 모듈: `collectors/storage.py`(스키마·upsert, sqlite/Postgres), `collectors/config.py`(키·키움 클라이언트·DSN
마스킹·DART 키 목록), `collectors/kiwoom_cli.py`(키움 스윕 공통 CLI), `collectors/proc.py`(자식 프로세스 스트리밍·마스킹),
`collectors/alert.py`(Discord 웹훅, stdlib 만)(`docs/operations.md` "저장소 구조").

DAG 가 부르지 않는 수집기(수동 백필·재계산 전용): `adjusted_v2`(`daily_bars_adj_v2`), `dart_doc`·`dart_doc_run`
(`earnings_dart_doc`), `delisted_history`(028 폐지 이력), `flow_history`(`--what short|credit|program`),
`listed_naver_ref`(`daily_bars_listed_naver`), `supply_demand`(단독 수급, `combined` 의 짝). 근거: `collectors/` 파일 목록과
`docs/schema.md` 의 테이블별 "채우는 쪽" 서술.

DB 를 직접 쓰지 않는 보조 스크립트: `scripts/demo_survivorship.py`(README 데모, 합성 데이터), `scripts/make_hero.py`·`hero_style.py`(README 그림).

## 5. 사양 표

### 5.1 외부 API

| 원천 | 호스트·엔드포인트(문서에 적힌 것) | 인증 | 한도·제약(문서 근거) |
|---|---|---|---|
| 키움 REST | kiwoom-client 가 감싼다(실서버 `--prod`, 기본은 모의) | 앱키·시크릿 → 토큰. **앱키당 1세션** — 뒤 로그인이 앞 토큰 무효화(`8005`) | TR 별 레이트리밋 버킷, 수집기 기본 `--rate 0.9` req/s·`max_retries=5`(`kiwoom_cli.py`). 폐지 코드엔 `return_code=0` 빈 응답. 공매도 ~336일·신용 ~100일·업종지수 ~600거래일 깊이(`weekly_history_backfill.py`) |
| DART OpenAPI | opendart.fss.or.kr — fnlttSinglAcnt·fnlttMultiAcnt·stockTotqySttus·list.json | API 키(`DART_API_KEY`, 보조 `_2.._4`) | 키당 **일 20,000콜**, 한도 오류 `020` 이면 다음 키로 로테이션(`.env.example`, `collectors/config.py`). `--multi-batch` 는 100종목 묶음 |
| 토스증권 뉴스 | krx-news-client 가 감싼다 | 없음(공개) — **2026-10-30 부터 비브라우저 요청 차단(400 `invalid-client-state`), 우회하지 않는다 — 2026-12-07 수집을 껐다(#62)** | 하이라이트 피드 최신 50+20+10건, 페이지네이션 없음(`dags/daily_news.py`). 종목별 피드는 1만 건 상한(`docs/schema.md`) |
| 네이버 | siseJson(일봉)·m.stock API(리포트·투자자)·금융 컨센서스 | 없음 | 컨센서스 `base_date` 는 전 영업일(`daily_consensus.py`) |
| KRX | `finder_listdelisu`(폐지 위젯), index.krx.co.kr 공지, MDCSTAT(막힘) | 위젯·공지 무로그인, MDCSTAT 로그인 필요 | 공지 목록 ~75쪽 × 0.4초(`daily_index_notices.py`) |
| wiseindex | WICS 섹터·중분류·WI26 | 없음 | 스냅숏 ≈ 30초(`weekly_wics.py`) |
| Anthropic | Message Batches API | `ANTHROPIC_API_KEY` | 모델 `claude-haiku-5-5` 만, 프롬프트 캐싱·배치 의무, 배치 최대 24시간(`CLAUDE.md` §3, `docs/schema.md` 019) |
| Sharadar(중단) | 벌크 테이블 14개 | `SHARADAR_API_KEY` | 2026-09-14 구독 해지 → 403(`dags/daily_sharadar.py`) |
| Discord 웹훅 | `ALERT_WEBHOOK_URL` | URL 자체 | 비어 있으면 `alerts.log` 에만(`docs/operations.md`) |

### 5.2 DB

| 구분 | 무엇 | 어디 |
|---|---|---|
| 운영 DB | TimescaleDB `timescale/timescaledb:2.17.2-pg16`, DB `kr_quant`, **PRIMARY**(이름만 replica) | `docker-compose.replica.yml` — 서비스 `timescaledb-replica`, 컨테이너 `quant-airflow-timescaledb-replica-1`, 호스트 포트 5433→5432, 외부 볼륨 `quant-airflow_timescale-replica-data` |
| Airflow 메타DB | `postgres:16` | `docker-compose.airflow.yml` — `airflow-meta-db`(컨테이너 `quant-airflow-airflow-meta-db-1`), 볼륨 `airflow-meta-db-data` |
| 로컬·테스트 | sqlite — `storage.connect()` 가 DSN 이 `postgresql://` 가 아니면 파일로 연다 | `collectors/storage.py` `SCHEMA`, 기본 경로 `KR_QUANT_SQLITE_PATH` |
| 미국(중단) | DuckDB `us_micro.duckdb` | `${US_DATA_DIR}` → `/opt/us-data` |
| 스키마 정본 | Postgres `sql/init_timescale.sql` + `sql/migrations/NNN_*.sql`(손으로 적용), sqlite `storage.SCHEMA` | `CLAUDE.md` §2 |

Airflow: `apache/airflow:2.10.5-python3.11`, LocalExecutor, `PARALLELISM=5`, DAG 재파싱 `MIN_FILE_PROCESS_INTERVAL=1800`초,
웹서버 `:8080`(`docker/Dockerfile`, `docker-compose.airflow.yml`). 두 스택은 따로 올리고 내린다 — Airflow 파일에
DB 서비스가 없어 `airflow-init` 이 `pg_isready` 로 기다린다. 사본은 하나다(두 번째는 구글 드라이브 백업뿐).

> 확인 필요: 센서 주석(`daily_price_adjust.py`·`weekly_price_adjust.py`)은 "PARALLELISM 이 3 인 서버" 라고 적지만
> 지금 compose 값은 5 다.

### 5.3 파일 시스템 경로

| 호스트 경로 | 컨테이너 경로 | 용도 | 근거 |
|---|---|---|---|
| `~/git/quant-airflow/dags` | `/opt/airflow/dags` | DAG(bind-mount — 운영 체크아웃이 곧 운영 코드) | `docker-compose.airflow.yml`, `CLAUDE.md` §7 |
| `~/git/quant-airflow/collectors` | `/opt/airflow/collectors` | 수집기 | 〃 |
| `~/git/quant-airflow/scripts` | `/opt/airflow/scripts` | 운영 스크립트 | 〃 |
| `~/git/quant-airflow/logs` | `/opt/airflow/logs` | Airflow 태스크 로그(`dag_id=<name>/`), 컨테이너 알림 로그 `alerts.log` | 〃, `CLAUDE.md` §5 |
| `../swing-it` | `/opt/swing-it`(ro) | `swing_it.price_adjust` 라이브 실행 | 〃 |
| `../portfolio-research` | `/opt/opt-portfolio`(ro) | Sharadar 빌드(중단) | 〃 |
| `${US_DATA_DIR}`(기본 `/home/young/data`) | `/opt/us-data` | Sharadar DuckDB·raw | 〃, `.env.example` |
| `~/logs/quant-airflow/` | — | 헬스체크·백업 크론 로그, 호스트 `alerts.log`, `backup_last_ok` | `deploy/crontab.simnode`, `docs/operations.md` |
| `${BACKUP_STAGING_PARENT}` | — | 덤프 임시 디렉터리(디스크, `/tmp` 는 tmpfs) | `scripts/backup_to_gdrive.sh` |
| `gdrive:2.4. 트레이딩/3. stocks 주식/quant-airflow-backup` | — | rclone 백업 원격 | `scripts/backup_to_gdrive.sh`, `docs/operations.md` "드라이브 구조" |

### 5.4 환경변수

값은 적지 않는다. 정의는 `.env`(커밋 안 함), 형식은 `.env.example`.

| 변수 | 누가 읽나 | 용도 |
|---|---|---|
| `KIWOOM_APP_KEY`·`KIWOOM_APP_SECRET` | `airflow-init` → Variables → `kiwoom_env()`; 단독 실행 시 `collectors/config.load_keys()` 가 env 또는 `.env` | 키움 REST |
| `DART_API_KEY`·`_2`·`_3`(·`_4`) | `airflow-init`(_3 까지) → `dart_env()` | DART, 일한도 로테이션 |
| `ANTHROPIC_API_KEY` | `airflow-init` → `claude_env()` | 기사·공시 LLM 판정 |
| `SHARADAR_API_KEY` | `airflow-init` → `sharadar_env()` | 미국(중단) |
| `TIMESCALE_HOST`·`TIMESCALE_PORT`·`TIMESCALE_DB`·`TIMESCALE_USER`·`TIMESCALE_PASSWORD` | 컨테이너 env → `timescale_dsn()`; 백업·헬스체크 스크립트 | 운영 DB 접속. `TIMESCALE_HOST` 는 `.env.example` 에 없어 직접 넣고, 포트는 5433(`docs/guide.md`) |
| `KR_QUANT_DB` | `collectors.data_checks`·`swing_it.price_adjust`(DAG 가 주입), 다른 레포·수동 마이그레이션 | DSN 한 줄 |
| `KR_QUANT_SQLITE_PATH` | 컨테이너 env | sqlite 기본 경로 |
| `AIRFLOW__CORE__FERNET_KEY`·`AIRFLOW__WEBSERVER__SECRET_KEY` | Airflow | Variables 암호화·세션 |
| `AIRFLOW_ADMIN_USER`·`AIRFLOW_ADMIN_PASSWORD` | `airflow-init` | 웹 UI 관리자 |
| `AIRFLOW_META_DB`·`AIRFLOW_META_USER`·`AIRFLOW_META_PASSWORD` | 메타DB·`daily_health_check.sh` | Airflow 메타DB |
| `AIRFLOW_UID` | compose `user:` | 컨테이너 사용자 |
| `ALERT_WEBHOOK_URL`·`ALERT_LOG`·`ALERT_HOST` | `collectors/alert.py`·`scripts/alert.sh` | Discord 알림, 없으면 로그만 |
| `US_DATA_DIR` | compose 볼륨 | Sharadar 스토어 |
| `COMPOSE_PROJECT_NAME` | docker compose | 프로젝트명 고정(볼륨 이름 보호) |
| `BACKUP_DB_CONTAINER`·`BACKUP_STAGING_PARENT`·`BACKUP_ONLY`·`BACKUP_LOG`·`BACKUP_OK_MARKER` | `backup_to_gdrive.sh`·`daily_health_check.sh` | 덤프 대상 컨테이너·임시 경로·부분 백업·로그 |
| `RCLONE_RETRIES`·`RCLONE_RETRIES_SLEEP`·`RCLONE_LOW_LEVEL_RETRIES`·`RCLONE_DRIVE_PACER_MIN_SLEEP` | `backup_to_gdrive.sh` | 구글 드라이브 403 쿼터 대응 |

그 밖에 코드가 읽는 이름: `US_RAW_DIR`·`US_DATA_STORE`(`collectors/sharadar_build.py`, 중단), `BACKUP_GPTQ_DB`·
`BACKUP_FILES_REMOTE`(`backup_to_gdrive.sh`), `PAPER_WORKTREE`·`PAPER_LOG`·`PAPER_LEDGERS`·`PEAD_FIRST_ROW_CUTOFF`
(`daily_health_check.sh` 의 swing-it 모의매매 점검). DART 수집기 일부(`dart_shares`·`dart_doc_run`)는 키 변수 이름을
`--key-env` 로 받는다.

`.env` 키 이름은 다른 레포 크론이 그대로 읽으므로 바꾸거나 지우지 않는다(`CLAUDE.md` §7).

코드에서 읽는 쪽의 정본은 `collectors/settings.py` 다. 거기에 `TimescaleSettings`·`KiwoomSettings`·`DartSettings`·
`AnthropicSettings`·`AlertSettings` 등 묶음별 `from_env()` 가 있고, 운영 상수(실패율 문턱·키움 속도·알림 길이·LLM 배치 대기)는
`LIMITS` 에 있다. dict·행 모양은 `collectors/schemas.py` 에 있다. 옛 위치 → 새 필드 표와 아직 옮기지 않은 곳은
`docs/design/typed-config.md` 에 있다.

## 6. 문서와 코드가 어긋난 곳 (2026-12-06 기준)

| 위치 | 적힌 것 | 실제 |
|---|---|---|
| `dags/earnings_backfill.py` docstring | "월 1회(매월 1일 10:00)" | `schedule="0 10 * * 0"`(매주 일 10:00) — 데코레이터 주석·`docs/guide.md` 와는 맞다 |
| `README`·`docs/guide` (한·영) | DAG 22개, 20개 스케줄 | 23개·21개 — `daily_dart_filing_dates` 가 개수에 안 들어갔다(2026-12-06 고침). 2026-12-07 `daily_toss_company_news` 를 끄면서 23개·20개 |
| `docs/operations.md` "저장소 구조" | `dags/` 17개 DAG, `sql/migrations/` 001~013 | 23개, 039 까지(`docs/schema.md`) |
| `docker/Dockerfile` 머리말 | swing-it 을 쓰는 DAG 1개(`weekly_price_adjust`) | 셋(`daily_price_adjust`·`daily_finalize` 포함) |
| 센서 주석 | PARALLELISM 3 | compose 5 |
| `collectors/config.DART_KEY_ENV_VARS` | `_4` 까지 | `airflow-init` 시딩은 `_3` 까지 |
| 여러 DAG docstring | "컨테이너 기동(10:00)", `wait_and_stop.sh` 의 `report_failures` | 2026-09-11 부터 24/7, 그 점검은 `scripts/daily_health_check.sh` 로 옮겨졌다 |
