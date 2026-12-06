# dags/_common.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: DAG 파일 23개가 공유하는 헬퍼 모듈이다. DAG 가 아니다(`@dag` 없음) — DagFileProcessor 가 파싱해도 DAG 0개로 지나간다.
  `dags/` 가 `sys.path` 에 들어가므로 각 DAG 가 `from _common import ...` 로 부른다.
- 제공하는 것: 최종 실패 알림 콜백(`alert_task_failure`·`DAG_DEFAULT_ARGS`), 기본 재시도 정책(`DEFAULT_TASK_KW`),
  DSN·자격증명 주입(`timescale_dsn`·`kiwoom_env`·`dart_env`·`claude_env`·`sharadar_env`), 수집기 실행(`run_collector`·`_masked`).
- 스케줄 없음. 파싱 시점(스케줄러가 DAG 파일을 읽을 때마다, `MIN_FILE_PROCESS_INTERVAL=1800`초)에 모듈 본문이 돈다.
- **파싱 시점 부작용**: `sys.path.insert(0, "/opt/airflow")` 뒤 `collectors.config`·`collectors.proc`·`collectors.alert` 를 import 한다.
  세 모듈 중 하나라도 import 가 깨지면 이 파일을 import 하는 DAG 23개가 전부 import error 가 된다.

## 2. 구조

| 심볼 | 종류 | 계약 |
|---|---|---|
| `alert_task_failure(context)` | 함수 | `on_failure_callback`. 예외를 전부 삼킨다(알림이 태스크 상태를 바꾸지 않는다) |
| `DAG_DEFAULT_ARGS` | dict | `{"on_failure_callback": alert_task_failure}` — 모든 `@dag(default_args=...)` 가 받는다. 센서(`ExternalTaskSensor`)도 이걸로 콜백을 받는다 |
| `DEFAULT_TASK_KW` | dict | `{"retries": 1, "retry_delay": timedelta(minutes=10)}` — `@task(**DEFAULT_TASK_KW)` |
| `timescale_dsn()` | 함수 | `postgresql://USER:PASS@HOST:PORT/DB` 문자열. 컨테이너 env `TIMESCALE_*`(포트 기본 5432). 인코딩 없음 |
| `kiwoom_env()` | 함수 | `os.environ` 사본 + `KIWOOM_APP_KEY`·`KIWOOM_APP_SECRET`(Variables) |
| `_DART_KEY_VARS` | tuple | `collectors.config.DART_KEY_ENV_VARS[1:]` — 보조 키 이름(정본은 config) |
| `dart_env()` | 함수 | 사본 + `DART_KEY_ENV_VARS[0]`(필수, `Variable.get` 기본값 없음) + 보조 키(있으면) |
| `claude_env()` | 함수 | 사본 + `ANTHROPIC_API_KEY`(필수) |
| `sharadar_env()` | 함수 | 사본 + `SHARADAR_API_KEY`(필수) + `PYTHONPATH=/opt/airflow:/opt/opt-portfolio/src` |
| `_SECRET_OPTS` | tuple | `("--db", "--dsn")` |
| `_masked(cmd)` | 함수 | 위 옵션 **다음 인자**를 `***` 로 바꾼 공백 결합 문자열 |
| `run_collector(cmd, *, env=None, cwd="/opt/airflow")` | 함수 | `$ <masked>` 를 찍고 `collectors.proc.stream_subprocess` 로 실행, rc≠0 이면 `CalledProcessError(rc, _masked(cmd))` |

## 3. 데이터 흐름 명세

| 경로 | 읽는 것 | 넘기는 곳 |
|---|---|---|
| `timescale_dsn()` | 컨테이너 env `TIMESCALE_USER`·`TIMESCALE_PASSWORD`·`TIMESCALE_HOST`·`TIMESCALE_PORT`·`TIMESCALE_DB` | 각 DAG 가 `"--db", timescale_dsn()` 로 넘기면 `run_collector` 가 `python -m collectors.*` 에 한해 argv 엔 `env:KR_QUANT_DB` 를 남기고 DSN 은 자식 env `KR_QUANT_DB` 로 옮긴다(AUDIT M-03, #58). `swing_it.price_adjust` 세 태스크(daily_price_adjust·daily_finalize·weekly_price_adjust)는 센티널을 몰라 그대로 argv 다. `daily_finalize.check_data_quality` 만 `KR_QUANT_DB` env 로 넘긴다 |
| `*_env()` | Airflow Variables(메타DB, Fernet) — `airflow-init` 이 기동 때 `.env` 값으로 `variables set` | 자식 프로세스 env 에만. 스케줄러 프로세스 env 는 건드리지 않는다(사본을 만든다) |
| `run_collector` | `cmd`, `env`(None 이면 스케줄러 워커의 env 를 그대로 상속 — `TIMESCALE_PASSWORD` 포함) | `stream_subprocess` 가 자식 stdout 을 줄마다 `mask_secrets` 거쳐 `print` → 태스크 로그 |
| `alert_task_failure` | `context["task_instance"]`(dag_id·task_id·try_number·log_url), `run_id`, `exception` | `collectors.alert.format_task_failure` → `notify("error", ...)` → 웹훅(없으면 `logs/alerts.log`) |

Variables 의 키는 `Variable.get` 마다 메타DB 를 읽는다. `*_env()` 는 태스크 함수 **안**에서 부르므로 파싱 시점이 아니라
실행 시점에 읽는다(파싱마다 메타DB 를 두드리지 않는다 — 맞다).

## 4. 함수별 상세

### `alert_task_failure`
- Airflow 는 태스크가 `failed` 로 확정될 때만 부른다(재시도 중엔 `on_retry_callback` — 정의 안 함). `upstream_failed` 는 실행되지
  않았으므로 콜백이 없다. 센서 timeout(`AirflowSensorTimeout`)도 `failed` 라 콜백을 탄다.
- `exception` 문자열: `run_collector` 의 `CalledProcessError` 는 이미 `_masked(cmd)` 이고 `alert.py` 가 한 번 더 `mask_secrets` 한다.
- 어떤 예외든 `print` 하고 삼킨다. 웹훅 URL 이 비면 `notify` 는 로그만 쓰고 False — 지금 운영 상태다(메모리: URL 미설정).

### `DAG_DEFAULT_ARGS` / `DEFAULT_TASK_KW`
- 콜백을 DAG 단위 `default_args` 에 둔 이유(주석): `@task(retries=3)` 처럼 `DEFAULT_TASK_KW` 를 안 쓰는 태스크와 센서도 콜백을 받게.
  23개 DAG 전부 `default_args=DAG_DEFAULT_ARGS` 를 쓴다(`grep` 확인).
- `DEFAULT_TASK_KW` 에는 `execution_timeout` 이 없다. 이 레포에서 `execution_timeout` 을 가진 태스크는 `daily_finalize.check_data_quality`
  하나뿐이고 `dagrun_timeout` 은 어디에도 없다(신규 N-03).

### `timescale_dsn`
- 사용자·비밀번호는 `TimescaleSettings.dsn` 이 퍼센트 인코딩한다(#58, AUDIT L-02 해결) — libpq 가 URI userinfo 를 디코딩하므로 접속값은 같고, `mask_dsn` 도 인코딩된 비밀번호를 통째로 가린다.
- 결과는 `run_collector` 가 자식 env 로 옮긴다(#58) — `ps`·`/proc/<pid>/cmdline` 엔 `env:KR_QUANT_DB` 만 보인다. 예외: `swing_it.price_adjust`(센티널을 모른다).

### `kiwoom_env` / `dart_env` / `claude_env` / `sharadar_env`
- 필수 키는 `Variable.get(name)` — 없으면 `KeyError` 로 태스크가 즉시 실패(재시도 1회 뒤 알림). 조용한 성공은 없다.
- `dart_env` 의 보조 키는 `default_var=None` → 비어 있으면 빠진다. `DART_KEY_ENV_VARS` 는 `_4` 까지 알지만 `airflow-init` 은 `_3` 까지만
  시딩한다(ARCHITECTURE "확인 필요") — `_4` 는 지금 도달하지 않는다.
- `sharadar_env` docstring 은 `collectors.sharadar_us` 를 PYTHONPATH 이유로 드는데 그 모듈은 없다(AUDIT 데드코드 표 `_common.py:132-133`).
  또 "weekly_price_adjust 가 kr-quant 에 쓰는 것과 같은 수법" 은 이제 swing-it 이다.

### `_masked`
- `--db <값>` 처럼 **분리된** 인자만 가린다. `--db=<DSN>` 한 덩어리 형식은 그대로 찍힌다 — 지금 DAG 중 그 형식을 쓰는 곳은 없다.
  줄 단위 `mask_secrets` 가 2차 방어라 로그 유출은 막히지만, 규약을 주석으로 남겨 두는 편이 낫다.

### `run_collector`
- `subprocess.run` 직접 호출 대신 이걸 쓰는 이유(docstring): Airflow 는 파이썬 `sys.stdout` 만 가로채므로 자식 fd 1 출력이 유실된다
  (`earnings_backfill` 3.5시간·19줄 사고). `stream_subprocess` 가 PIPE 로 받아 되찍는다.
- 실패 시 `CalledProcessError(rc, _masked(cmd))` — 원본 cmd 를 넘기면 트레이스백에 DSN 이 남는다(실측).
- 타임아웃 인자가 없다. 자식이 걸리면 태스크도 무기한 `running` 이다(신규 N-03).
- docstring 의 "`weekly_price_adjust` 가 `/opt/kr-quant` 를 쓰므로" 는 낡았다 — 지금은 `/opt/swing-it`(`daily_price_adjust`·
  `weekly_price_adjust`·`daily_finalize.rebuild_adjusted`)(신규 N-13).

## 5. 불변식·규약

- §4 "`subprocess.run` 직접 호출 금지" 를 이 모듈이 구현한다. `import subprocess` 는 예외 클래스 때문에만 쓴다.
- 자격증명 원칙(`docs/operations.md` "시크릿 처리"): 키움·DART·Anthropic·Sharadar 키는 컨테이너 env 에 없고 자식 env 에만 주입 — 지킨다.
  TimescaleDB 비밀번호만 예외로 컨테이너 평문 env 다(argv 노출 M-03 은 #58 에서 `python -m collectors.*` 한정 해결).
- 파싱 시점 import 결합: `collectors/config.py`·`proc.py`·`alert.py` 를 고치는 커밋은 DAG 23개의 파싱을 함께 건다. CI 의 "Test" 단계가
  세 모듈을 import 하므로 문법·의존 오류는 푸시 전에 걸리지만, 운영 이미지(파이썬 3.11, 이미지에 구운 라이브러리)와 CI 설치가 어긋나는
  경우는 운영에서만 터진다. 그때 헬스체크에는 import error 점검이 없다(신규 N-08).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-03 | Medium | **해결(#58, swing_it.price_adjust 세 태스크 제외)**: `run_collector` → `collectors.proc.hide_db_dsn` 이 `python -m collectors.*` 의 `--db <DSN>` 을 `env:KR_QUANT_DB` 로 바꾸고 DSN 은 자식 env 로 — 원래: DSN(비밀번호 포함)이 모든 수집기 argv 로 간다. `_masked` 는 로그만 가린다 | `timescale_dsn`, `run_collector` |
| L-02 | Low | **해결(#58)**: `TimescaleSettings.dsn` 이 사용자·비밀번호를 퍼센트 인코딩 — 원래: DSN URL 인코딩 없음, 마스킹 정규식이 `/` 든 비밀번호를 못 가린다 | `timescale_dsn`, `collectors.config._DSN_RE` |
| AUDIT 데드코드 표 | Low | `sharadar_env` docstring 이 없는 `collectors.sharadar_us` 를 인용 | `sharadar_env` |
| 신규 N-03 | Medium | `DEFAULT_TASK_KW`·`run_collector` 어디에도 시간 상한이 없다 — 걸린 수집기는 무한 `running`, `max_active_runs=1` 이 다음 런을 막고, 헬스체크는 `running` 을 안 본다. 키움 태스크면 다음 키움 시각까지 토큰을 쥔다. `DEFAULT_TASK_KW` 에 태스크별 실측 ×2~3 의 `execution_timeout` 을 넣는 방법이 있다(값은 DAG 마다 다르니 DAG 쪽에서 덮어쓴다) | `DEFAULT_TASK_KW`, `run_collector` |
| 신규 N-08 | Low | 파싱 시점에 collectors 세 모듈을 import — 하나가 깨지면 DAG 23개가 import error. `daily_health_check.sh` 는 `import_error` 테이블을 보지 않아 "실행 0회" 로만 드러난다(§5) | 모듈 머리 `from collectors... import` |
| 신규 N-13 | Low | 낡은 docstring: `run_collector` 의 `/opt/kr-quant`, `sharadar_env` 의 "kr-quant 에 쓰는 것과 같은 수법" | `run_collector`, `sharadar_env` |
| 관찰 | — | `_masked` 는 `--db=<DSN>` 결합 형식을 못 가린다(현재 사용처 없음, `mask_secrets` 가 2차 방어) | `_masked` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 단계: `dags/*.py` 를 `ast.parse` 로만 읽는다 — 이 파일의 import(`airflow.models.Variable`, `collectors.*`)는 실행하지 않는다.
  CI 는 Airflow 를 설치하지 않으므로 `_common` 을 import 하는 테스트도 없다.
- `tests/test_alert.py`: `format_task_failure`(필드·예외 길이 상한), `notify`(URL 없음·전송 실패 삼킴) — 콜백이 부르는 순수 함수 쪽.
- `tests/test_data_checks.py::test_daily_finalize_check_task_shape`: DAG 파일을 AST 로 읽어 `check_data_quality` 의 `trigger_rule`·`retries`·
  `execution_timeout`·`--db` 부재를 고정한다(이 파일의 `_masked`·`run_collector` 자체는 아님).
- 공백: `_masked`(`--db`·`--dsn` 다음 값만 가림, 마지막 인자가 `--db` 일 때), `run_collector` 의 rc≠0 → 마스킹된 `CalledProcessError`,
  `dart_env` 의 보조 키 생략, `alert_task_failure` 의 예외 삼킴을 보는 테스트가 없다. `airflow` 없이도 `sys.modules` 에 가짜
  `airflow.models` 를 넣으면 import 할 수 있다.
