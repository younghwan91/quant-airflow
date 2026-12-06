# 타입 있는 중앙 설정과 I/O 스키마

2026-12-07. 코드: `collectors/settings.py`, `collectors/schemas.py`. 테스트: `tests/test_settings.py`, `tests/test_schemas.py`.

## 목적과 원칙

- 환경변수 이름·기본값, 그리고 흩어진 운영 상수(실패율 문턱, 키움 요청 속도·재시도, 페이지 크기, 알림 길이, LLM 배치 대기)를 한 파일에서 읽을 수 있게 한다.
- 수집기 사이를 오가는 dict·튜플의 모양(스윕 집계, 종목 레코드, LLM 판정 입출력, upsert 행 순서)을 타입으로 적는다.
- **동작은 바꾸지 않는다.** 값·환경변수 이름·CLI 플래그·DAG id·스케줄·SQL·로그 줄 형식이 모두 그대로다. 옛 모듈 전역 이름은 별칭으로 남겨 import·monkeypatch 하는 쪽이 깨지지 않는다.
- **새 의존성은 없다.** pydantic 등은 이미지 재빌드(§1 승인)가 필요하다. stdlib `dataclasses(frozen=True)`·`typing.TypedDict`·`NamedTuple` 만 쓴다.
- `settings.py`·`schemas.py` 는 **잎 모듈**이다. `collectors` 의 다른 모듈을 import 하지 않는다. `config`·`storage` 가 이 둘을 import 하므로, 반대 방향 import 가 생기면 순환한다.
- `settings.py` 는 stdlib 만 쓴다. `collectors/alert.py` 가 호스트 python3(크론, `scripts/alert.sh`)에서도 이 파일을 import 하기 때문이다. `tests/test_cron_run.py` 의 가짜 레포 복사 목록에도 `settings.py` 를 넣었다.

## 환경변수 묶음

`from_env(environ=os.environ)` 는 부를 때마다 환경을 새로 읽는다. 전역 싱글턴을 두지 않은 이유는, 예전 코드가 env 를 **호출 시점**에 읽었고 테스트가 `monkeypatch.setenv` 로 그 시점 값을 바꾸기 때문이다. import 때 값을 얼려 두면 그 동작이 달라진다. 비밀값 필드는 `repr=False` 라 설정 객체를 찍어도 키가 남지 않는다.

| 옛 위치 | 새 필드 | 호출 지점 전환 |
|---|---|---|
| `dags/_common.timescale_dsn` 의 `os.environ['TIMESCALE_USER'/'PASSWORD'/'HOST'/'DB']`, `.get('TIMESCALE_PORT', '5432')` | `TimescaleSettings.user/password/host/port/db`, `.dsn` | 했다. `KeyError` 순서(USER→PASSWORD→HOST→DB)도 같다 |
| `config.load_keys` 의 `KIWOOM_APP_KEY`·`KIWOOM_APP_SECRET`(기본 `""`) | `KiwoomSettings.app_key/app_secret` | 했다. `.env` 파일 대체 읽기는 `load_keys` 에 그대로 있다 |
| `config.DART_KEY_ENV_VARS` | `settings.DART_KEY_ENV_VARS` | 정본을 옮겼다. `config` 는 같은 튜플을 재수출한다(`dags/_common`·테스트가 그쪽에서 import) |
| `dart_earnings.collect_keys` 의 키 풀 | `DartSettings.api_keys` | 했다. `collect_keys()` 는 여전히 `list` 를 돌려준다 |
| `news_judge.main` 의 `ANTHROPIC_API_KEY`(기본 `""`) | `AnthropicSettings.api_key` | 했다 |
| `alert._host`·`_log_path`·`notify` 의 `ALERT_HOST`·`ALERT_LOG`·`ALERT_WEBHOOK_URL`(strip) | `AlertSettings.host/log/webhook_url` | 했다. `gethostname()`·`Path.home()` 기본값 계산은 `alert.py` 의 원래 자리에 있다. 예외가 나는 지점을 `alert` 의 try 바깥으로 옮기지 않으려는 것이다 |
| `KR_QUANT_DB`, `KR_QUANT_SQLITE_PATH` | `DbSettings.kr_quant_db/sqlite_path` | 안 했다(아래 "남긴 것") |
| `sharadar_bulk`·`sharadar_build` 의 `US_RAW_DIR`·`US_DATA_STORE` 기본값 | `SharadarPaths.raw_dir/store` | 안 했다(중단된 경로) |

## 상수(`LIMITS`)

| 옛 위치(별칭으로 남김) | 새 필드 | 값 |
|---|---|---|
| `kiwoom_cli.MAX_FAIL_RATIO` | `LIMITS.sweep.max_fail_ratio` | 0.2 |
| `kiwoom_cli.add_common_args` `--rate` 기본, `sector_index` `--rate` 기본 | `LIMITS.kiwoom.rate_per_sec` | 0.9 |
| `kiwoom_cli.open_session`·`sector_index.main` 의 `max_retries=5` | `LIMITS.kiwoom.max_retries` | 5 |
| `storage._UPSERT_PAGE_SIZE` | `LIMITS.storage.upsert_page_size` | 1000 |
| `alert.BODY_LIMIT`·`TITLE_LIMIT`·`EXC_LIMIT`·`_DISCORD_LIMIT`·`_TIMEOUT_SEC` | `LIMITS.alert.body_limit/title_limit/exc_limit/discord_limit/timeout_sec` | 1800·200·300·2000·10 |
| `news_judge.MAX_TOKENS`·`POLL_TIMEOUT_S`·`POLL_INTERVAL_S`·`STALE_LOOKBACK_DAYS`·`PENDING_LOOKBACK_DAYS` | `LIMITS.news_judge.max_tokens/poll_timeout_s/poll_interval_s/stale_lookback_days/pending_lookback_days` | 512·3600·30·7·3 |
| `dags/_common.DEFAULT_TASK_KW` 의 리터럴 | `dags/_common.TASK_POLICY`(`TaskPolicy`) | retries 1, retry_delay 10분 |

값의 **근거 실측 주석**은 옛 자리(별칭 위)에 그대로 두었다. 값을 바꾸기 전에 거기를 읽는다(CLAUDE.md §0).

`TaskPolicy` 는 dataclass 가 아니라 `NamedTuple` 이다. Airflow 는 DAG 파일을 자기 모듈 이름으로 `exec` 하는데, `from __future__ import annotations` 아래의 dataclass 는 정의할 때 `sys.modules[cls.__module__]` 를 조회한다. 그 조회가 비면 `_common` import 가 깨지고 DAG 전부가 import 오류가 난다. CI 는 Airflow 없이 AST 파싱만 해서 이 경우를 못 잡는다. `NamedTuple` 은 그 조회를 하지 않고 똑같이 불변이다. DAG 들은 이미 `_common` 을 거쳐 `collectors` 를 import 하므로 `timescale_dsn` 은 `collectors.settings.TimescaleSettings` 를 쓴다. 반면 DAG 쪽 상수는 DAG 레이어(`_common`)에 둔다.

## 스키마(`collectors/schemas.py`)

TypedDict 는 런타임에 그냥 `dict` 다. 만드는 쪽은 바꾸지 않고 시그니처에만 붙였다.

| 타입 | 무엇 | 붙인 곳 |
|---|---|---|
| `SweepStats`(total=False) | 스윕 집계 `done/failed/skipped/rows/events/ss_rows/cb_rows` | `kiwoom_cli.sweep_exit_code`, `storage.progress_line` |
| `StockRecord`(total=False) | `stocks` 마스터 한 종목, 키 = `storage._STOCKS_COLS` | `storage.upsert_stocks`, `kiwoom_cli.build_universe`·`print_banner` |
| `NewsItem` | LLM 판정 대상 `ticker/title/content/published_at` | `news_judge._pending_items`·`build_prompt` |
| `PriorJudgment` | 이전 판단 `date/rationale` | `news_judge._prior_context`·`build_prompt` |
| `NewsJudgeStats` | `news_judge.collect` 집계(토큰 키 = `USAGE_FIELDS`) | `news_judge.collect`·`_collect_ended` |
| `DailyBarRow`·`SupplyDemandRow`·`CorporateActionRow`·`NewsJudgmentRow`(NamedTuple) | upsert 행의 컬럼 순서 | 시그니처에는 안 붙였다(아래). `tests/test_schemas.py` 가 `storage` 컬럼 목록과 필드를 비교한다 |

Airflow `@task` 반환에는 붙이지 않았다. dict 계열 반환 주석은 Airflow 가 `multiple_outputs` 를 추론하게 만들어 XCom 모양이 바뀐다.

## 남긴 것과 이유

- **`KR_QUANT_DB` 읽기**: `data_checks`(`args.db or os.environ.get(DSN_ENV)`, 테스트가 `DSN_ENV` 로 setenv)·`dart_doc_run`(`os.environ["KR_QUANT_DB"]` 4곳, argparse 기본 2곳)·`dart_shares`·`scripts/make_hero.py` 에서 쓴다. 곳마다 없을 때의 동작(KeyError·None·argparse 기본)이 달라서, 한 필드로 묶으면 실패 모양이 바뀔 수 있다.
- **`dart_shares`·`dart_doc_run` 의 `os.environ[args.key_env]`**: 변수 이름을 CLI 로 받는 동적 읽기라 고정 필드가 없다.
- **`sharadar_*` 의 경로 기본값**: 구독 해지로 중단됐고, 건드릴 이득이 없다. `SharadarPaths` 에 이름과 기본값만 적어 뒀다.
- **`dags/*` 의 `{**os.environ, "PYTHONPATH": ...}`·`*_env()` 의 `os.environ.copy()`**: 설정 읽기가 아니라 자식 환경 전달이다.
- **upsert 함수 시그니처의 `list[tuple]`**: 수집기는 평범한 튜플을 만든다. 행 NamedTuple 로 바꾸면 타입 검사기 기준으로 모든 호출 지점이 틀리게 된다. 타입은 컬럼 순서의 기준으로만 두었다.
- **다른 모듈 상수**: `naver_mstock`(`sleep=0.2`, `max_calls=120`), `flow_history`(`max_calls=400`), `listed_naver_ref`(`sleep=0.15`), `news_toss_company`(`UNIVERSE_SIZE`·`batch_codes=200`), `data_checks` 의 문턱(`ADJUSTED_STRICT` 는 테스트가 monkeypatch 한다, `TICK_BANDS`), `dart_filing_dates`·`dart_doc_run` 의 호출 상한(CLI 기본값). 대부분 함수 기본 인자나 CLI 기본값이라, 옮기면 시그니처가 바뀌거나 테스트의 monkeypatch 대상이 달라진다. 한 번에 한 모듈씩 옮긴다.
- **`news_judge.MODEL_ID`**: 상수가 아니라 정책이다(CLAUDE.md §3 "Haiku 5.5 만"). 규칙 문서가 그 이름을 가리키므로 자리에 둔다.
- **수집기의 `-> dict[str, int]` 반환**(`daily_bars`·`supply_demand`·`short_credit`·`sector_index` 의 스윕 함수, `naver_mstock.run` 등): 수집기마다 키가 달라 이번에는 판정 함수(`sweep_exit_code`) 입력만 타입으로 묶었다.

## 다음 단계

1. 스윕 수집기 다섯의 `run`/`collect` 반환을 `SweepStats` 로 바꾼다(주석만 바뀌고 동작은 그대로다).
2. `KR_QUANT_DB` 읽기를 `DbSettings` 로 모은다. 먼저 곳마다 "없을 때" 동작을 테스트로 고정한다.
3. 네이버·DART 수집기의 `sleep`·`max_calls` 기본값을 `LIMITS` 아래 원천별 묶음(`naver`, `dart`)으로 옮긴다. 테스트의 monkeypatch 대상을 먼저 확인한다.
4. 행 NamedTuple 을 수집기의 행 생성 함수(`_statement_to_tuple` 류) 반환 주석에 붙인다. 만드는 값은 튜플 그대로 둔다.
5. CI 에 mypy 를 넣는 건 별도 결정이다. 새 개발 의존성이 들고, 지금 코드는 `Any` 가 많다.
