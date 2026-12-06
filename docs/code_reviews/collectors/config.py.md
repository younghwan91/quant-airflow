# `collectors/config.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

자격증명 읽기, 키움 클라이언트 생성·로그인, 로그용 시크릿 마스킹, DART 키 변수 이름 목록. stdlib 만 최상단에서 import 한다
(`kiwoom_client` 는 `make_api` 안에서 지연 import) — 그래서 호스트 python3 로 도는 `collectors/alert.py` 도 이 모듈을 쓸 수 있다.

| 심볼 | 부르는 곳 |
|---|---|
| `make_api` | `collectors/kiwoom_cli.open_session`(daily_bars·supply_demand·short_credit·listed_shares·combined·flow_history), `collectors/sector_index.main` |
| `load_keys` | `make_api` 내부 |
| `mask_dsn` | `kiwoom_cli.print_banner`, `sector_index.main`, `delisted_history`·`naver_delisted_bars`·`naver_supply_demand`·`dart_shares` 배너 |
| `mask_secrets` | `collectors/proc.stream_subprocess`(모든 DAG 자식 출력), `collectors/alert`, `collectors/data_checks` |
| `DART_KEY_ENV_VARS` | `dags/_common.dart_env`(주입), `collectors/dart_earnings.collect_keys`(읽기) |
| `repo_root` | `load_keys` 의 `.env` 폴백 경로 |

## 2. 인터페이스

CLI 없음.

```python
DART_KEY_ENV_VARS: tuple[str, ...] = ("DART_API_KEY", "DART_API_KEY_2", "DART_API_KEY_3", "DART_API_KEY_4")
repo_root() -> Path
load_keys(env_path: str | Path | None = None) -> tuple[str, str]
make_api(is_mock: bool = True, *, login: bool = True, **kwargs) -> KiwoomAPI
_DSN_RE: re.Pattern            # scheme://user:PW@
mask_dsn(dsn: str | None) -> str
_QUERY_SECRET_RE: re.Pattern   # (api_key|apikey|token)=VALUE
mask_secrets(text: str | None) -> str
```

## 3. 데이터 흐름 명세

```
키움 자격증명
  env KIWOOM_APP_KEY / KIWOOM_APP_SECRET   (DAG: kiwoom_env() 가 Airflow Variables 에서 주입)
     └ 비어 있으면 repo_root()/.env 를 줄 단위로 파싱(폴백)
  → load_keys() → (app_key, app_secret)
  → make_api(is_mock, rate_limit=…, max_retries=…) → KiwoomAPI(...) → api.login()   ← 네트워크: 토큰 발급(앱키당 1세션)

로그 마스킹
  임의 텍스트 → mask_dsn: "scheme://user:" + "***" + "@"
             → _QUERY_SECRET_RE: "api_key=***" / "apikey=***" / "token=***"
  → mask_secrets() 결과를 stdout·alerts.log·Discord 로
```

DB·파일 쓰기 없음. 네트워크는 `make_api(login=True)` 의 토큰 발급 하나.

## 4. 함수별 상세

### `DART_KEY_ENV_VARS`
우선순위 순서. 앞 키가 DART `020`(일한도)이면 다음 키로 넘어간다(`dart_earnings`). 주입 쪽(`dags/_common`)과 읽는 쪽이 이 튜플 하나를 공유한다.
다만 `airflow-init` 시딩은 `_3` 까지라 `_4` 는 Variables 에 없으면 주입되지 않는다(ARCHITECTURE "확인 필요").

### `repo_root()`
`Path(__file__).resolve().parents[2]`. `collectors/config.py` 기준 `parents[0]=collectors`, `parents[1]=레포 루트`, `parents[2]=레포의 상위`
— **레포가 아니라 그 위 디렉터리**다. `.env` 폴백이 `~/git/.env`(운영 체크아웃) 또는 `~/git/.harness-wt/quant-airflow/.env`(워크트리)를 찾는다.
운영은 env 주입이라 영향이 없고, 수동 실행에서만 "키 없음" 으로 나타난다(AUDIT §4 데드코드 표, `parents[1]` 로 정정 제안).

### `load_keys(env_path=None)`
1. env 두 변수를 읽는다.
2. 둘 중 하나라도 비고 파일이 있으면 `.env` 를 줄마다: `#` 시작·`=` 없음은 건너뜀, `split("=",1)`, 값 양끝 공백·따옴표 제거, 키 이름이 정확히
   같고 env 쪽이 비었을 때만 채운다(env 가 이긴다).
3. 그래도 비면 `RuntimeError`(키 값은 메시지에 없다).

엣지: `export KIWOOM_APP_KEY=…` 줄은 키 이름이 `export KIWOOM_APP_KEY` 라 무시된다. 값 뒤 인라인 주석(`=abc # x`)은 값에 들어간다.
파일 인코딩 기본값(`read_text()`), 같은 키 중복이면 첫 줄이 이긴다. 예외를 삼키지 않는다.

### `make_api(is_mock=True, *, login=True, **kwargs)`
지연 import → `load_keys()` → `KiwoomAPI(app_key, app_secret, is_mock, **kwargs)` → `login` 이면 `api.login()`. 기본이 **모의 서버**다
(수집기는 `--prod` 일 때만 `is_mock=False`). 로그인 실패는 그대로 올라간다(수집기 exit 1).
부작용: 키움 토큰 발급 — 같은 앱키의 다른 세션 토큰을 무효화한다(`CLAUDE.md` §4 `8005`).

### `mask_dsn(dsn)`
`(?P<head>scheme://[^:/@\s]+:)(?P<pw>[^@/\s]+)(?P<tail>@)` 를 `head***@` 로. `None`·빈 값 → `""`, `Path` 도 `str()` 로 통과.
한 줄에 여러 DSN 이 있으면 전부 가린다. 비밀번호에 `/`·`@`·공백이 있으면 정규식이 맞지 않아 **가리지 못한다**(AUDIT L-02, DSN 을
URL 인코딩 없이 만드는 `dags/_common.timescale_dsn` 과 짝). 사용자 이름이 없는 DSN(`postgresql://:pw@`)도 `[^:/@\s]+` 가 1자 이상이라 못 가린다.

### `mask_secrets(text)`
`mask_dsn` 뒤에 `(?i)\b(api_?key|token)=([^&\s"']+)` → `\1=***`. `\b` 때문에 `access_token=`·`myapi_key=`·`x_token=` 처럼 앞에 단어 문자가
붙은 이름은 못 가린다(AUDIT L-04). `Authorization: Bearer …`, JSON `"api_key": "…"`, Discord 웹훅 URL 경로의 토큰(`/api/webhooks/<id>/<token>`)도
패턴 밖이다(아래 신규).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 시크릿 하드코딩 금지 | 지킨다 — env/`.env` 만 |
| 키움 단일 세션(§4) | `make_api` 가 로그인을 숨기므로, 한 프로세스에서 두 번 부르면 스스로 앞 토큰을 죽인다 — 호출부가 한 번만 부른다(`kiwoom_cli.open_session`) |
| 로그 마스킹 단일 출구 | `mask_secrets` 가 `proc`·`alert`·`data_checks` 의 공통 필터 — 여기 패턴 밖은 전부 평문으로 나간다 |
| DART 키 목록 단일 정본 | 지킨다(튜플 하나) — 시딩(`airflow-init`)만 어긋남 |
| `.env` 키 이름 고정(§7) | 읽기만 하므로 무관 |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | **해결(#58, 생성 쪽)**: `timescale_dsn` 이 비밀번호를 퍼센트 인코딩해 `/`·`@` 가 DSN 에 안 나온다. 정규식 자체는 그대로 — 원래: `_DSN_RE` 가 `/`·`@` 든 비밀번호를 못 가린다 | `config._DSN_RE` | AUDIT L-02 |
| Low | `_QUERY_SECRET_RE` 의 `\b` 가 `access_token=`·`myapi_key=` 를 놓친다 | `config._QUERY_SECRET_RE` | AUDIT L-04(엣지 테스트가 `xfail(strict)` 로 고정) |
| Low | `repo_root()` 가 레포 상위를 가리켜 `.env` 폴백이 엉뚱한 파일을 읽는다 | `config.repo_root` | AUDIT §4 데드코드 표(ID 없음) |
| Low | `DART_KEY_ENV_VARS` 는 `_4` 까지인데 `airflow-init` 시딩은 `_3` 까지 | `config.DART_KEY_ENV_VARS` ↔ `docker-compose.airflow.yml` | ARCHITECTURE §6 "확인 필요" |
| Low | **신규** — `mask_secrets` 가 Discord 웹훅 URL(경로에 토큰)·`Bearer` 헤더·JSON 형식 키(`"api_key": "…"`)를 가리지 않는다. 마스킹 패턴이 "쿼리스트링 키 + DSN" 둘뿐이라, 다른 형태의 시크릿이 예외 메시지에 실리면 공개 레포 로그 경로(stdout→Airflow 로그, alerts.log)로 나간다. 실제 노출 경로 예: `alert.notify` 의 URL 오류 메시지(`alert.py.md` 참고) | `config.mask_secrets` | 웹훅 URL·`Bearer \S+` 패턴 추가 |
| Low | **신규** — `load_keys` 의 `.env` 파서가 `export KEY=…` 줄과 인라인 주석을 처리하지 않는다. `set -a; . ./.env` 와 해석이 달라질 수 있다 | `config.load_keys` | `key.removeprefix("export ").strip()` |

## 7. 테스트 커버리지

- `tests/test_sharadar_bulk.py` — `mask_secrets` 가 URL `api_key=`·HTTPError 메시지·DSN 비밀번호를 가리는지(3건).
- base(`18285dc`)에는 `config` 전용 테스트가 없다. `test/static-edge-cases` 브랜치(6f9167f)의 `tests/test_config_edges.py` 가 `mask_dsn` 경계 5건,
  `mask_secrets` 대소문자·결합·None, `load_keys` 파일 파싱·env 우선·누락 예외 6건, `DART_KEY_ENV_VARS` 순서·중복을 덮고, L-04 를 `xfail(strict)` 로 고정한다.
- 빈틈: `make_api` 는 실제 클라이언트를 만들므로 테스트 없음. `repo_root()` 경로, `/` 든 비밀번호(L-02), 웹훅 URL 마스킹은 테스트가 없다.
