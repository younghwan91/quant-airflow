# `collectors/kiwoom_cli.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

키움 전종목 스윕 수집기들의 `main()` 앞부분 공통 뼈대 — 공통 CLI 플래그, DB+키움 세션 열기, 유니버스(종목 목록) 확정·`stocks` 마스터 기록, 배너.
업종을 도는 `sector_index` 는 쓰지 않는다(자기 `main` 이 같은 일을 손으로 한다).

| 함수 | 쓰는 수집기 |
|---|---|
| `add_common_args` | `daily_bars`·`supply_demand`·`short_credit`·`combined`·`flow_history`(기본), `listed_shares`(`all_kinds=False`) |
| `open_session` | 위 여섯 |
| `build_universe` | 위 여섯(`daily_bars`·`flow_history` 는 `--codes` 가 없을 때만) |
| `print_banner` | 위 여섯 |

DAG 경로: `daily_collection`·`daily_finalize`·`daily_collection_catchup`(combined), `daily_short_credit`·`weekly_history_backfill`(short_credit),
`weekly_listed_shares`(listed_shares), `daily_bars_raw`(daily_bars). 모두 키움 앱키 로그인을 하므로 `CLAUDE.md` §4 시각 겹침 규칙 대상이다.

## 2. 인터페이스

### 공통 CLI 플래그(`add_common_args`)

| 플래그 | 기본값 | 뜻 | DAG 가 넘기는 값 |
|---|---|---|---|
| `--prod` | 꺼짐(모의 서버) | 실서버 | 정기 DAG 전부 `--prod` |
| `--market` | `all` | `kospi`/`kosdaq`/`all` | `all`(명시 또는 기본). `daily_bars_raw` 의 ETF 두 태스크는 안 넘김(`--codes` 경로라 무관) |
| `--limit` | 0 | 앞에서 N종목만(테스트) | 안 넘김 |
| `--db` | `storage.default_db_path()`(sqlite) | DSN 또는 sqlite 경로 | `timescale_dsn()` — 비밀번호 포함(AUDIT M-03) |
| `--all-kinds` | 꺼짐(보통주만) | ETF·ETN·리츠·우선주 포함. `listed_shares` 에는 플래그 자체가 없다 | 안 넘김 |
| `--rate` | 0.9 | TR당 req/s(kiwoom-client 레이트리미터) | `combined`·`daily_bars` 는 `0.9` 명시, 나머지 기본값 |

### 함수

```python
add_common_args(parser, *, all_kinds: bool = True) -> ArgumentParser
open_session(args) -> tuple[con, api]
build_universe(api, con, args) -> list[dict]      # dict: code, name, market, sector, kind
print_banner(args, stocks, window: str = "") -> None
```

## 3. 데이터 흐름 명세

```
argv ─▶ add_common_args ─▶ args
args.db ─▶ storage.connect ─▶ con            (Postgres: psycopg2, sqlite: 파일 + SCHEMA)
args.prod/rate ─▶ config.make_api(is_mock=not prod, rate_limit=rate, max_retries=5) ─▶ api.login()  ← 토큰 발급
                                                                                         (같은 앱키의 앞 세션 무효화, §4)
build_universe:
  markets = ["kospi","kosdaq"] | [args.market]
  supply_demand.fetch_stock_list(api, markets)  ── ka10099 종목정보 리스트, mrkt_tp "0"/"10"
       → [{code, name, market(marketName), sector(upName), kind}]  (strip 만, 빈 값은 "")
  is_common_stock 필터(--all-kinds 없을 때): market ∈ {거래소, 코스닥} AND code 끝자리 "0"
  [:limit]
  storage.upsert_stocks(con, stocks)  ── stocks(code PK) DO UPDATE, 커밋 1회
  ─▶ stocks
print_banner ─▶ stdout "🔌 서버 | 시장=… | 종목 N개 | 창"  +  "💾 <mask_dsn(db)>"
```

- 날짜·단위 변환 없음. 쓰기는 `stocks` 마스터 하나(종목 이름·시장·업종·종류, 이력 없이 덮어쓰기).
- `stocks` 에는 필터 **뒤** 목록만 들어간다 — 보통주 수집기가 돌면 ETF·우선주 행은 새로 생기지 않는다(기존 행은 남는다).

## 4. 함수별 상세

### `add_common_args(parser, *, all_kinds=True)`
위 표의 플래그를 붙이고 같은 parser 를 돌려준다. 부작용 없음. `--rate` 를 바꾸는 유일한 곳이라 기본값 정책이 여기 하나에 모인다.

### `open_session(args)`
`connect(args.db)` 를 **먼저** 하고 `make_api(...)` 로 로그인한다. 로그인이 실패하면 열린 `con` 을 닫지 않고 예외가 올라간다(프로세스 종료로 정리되므로 실해 없음).
`max_retries=5` 고정 — 수집기별로 바꿀 수 없다.

### `build_universe(api, con, args)`
- `supply_demand` 를 지연 import(순환 회피 — `supply_demand.main` 이 이 모듈을 import 한다).
- `fetch_stock_list` 가 `KiwoomAPIError` 를 내면 그대로 올라간다(exit 1, 옳다).
- **빈 목록 검사가 없다** — ka10099 가 `return_code=0` 에 빈 `list` 를 주면 `[]` 를 `upsert_stocks`(0행) 하고 돌려준다. 그 뒤 수집기는
  `done=0 fail=0` 으로 exit 0 — AUDIT H-02 가 이 함수에 `RuntimeError` 를 넣자고 제안한다.
- `getattr(args, "all_kinds", False)` — 플래그가 없는 `listed_shares` 는 항상 보통주만.
- `--limit` 은 필터 뒤에 자른다(보통주 앞 N개).
- ka10099 응답의 페이지 연속(`cont-yn`)을 따라가지 않는다 — 한 번 호출 결과가 전부라고 가정한다(실측 종목 수 ~2,6xx 가 배너로 확인된다).

### `print_banner(args, stocks, window="")`
두 줄 `print`(flush 없음 — `proc` 가 `PYTHONUNBUFFERED=1` 을 주므로 Airflow 경로에선 즉시 보인다). DSN 은 `mask_dsn` 을 거친다(L-02 의 `/` 든 비밀번호는 못 가림).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 키움 단일 세션(§4) | 프로세스당 로그인 1회 — 지킨다. 다른 DAG·scalp-it 크론과의 시각 겹침은 DAG 스케줄이 막는다 |
| 빈 응답 ≠ 성공(§5) | **어긴다** — 빈 유니버스를 그대로 돌려준다(AUDIT H-02) |
| 시크릿 마스킹 | 배너는 지킨다. argv 의 DSN 은 `run_collector` 가 env 로 옮긴다(AUDIT M-03, #58) |
| 멱등 | `upsert_stocks` 는 PK upsert |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | ka10099 빈 목록이면 유니버스 `[]` 로 성공 처리 → 하류 수집기 exit 0 | `kiwoom_cli.build_universe` | AUDIT H-02 |
| High | 이 모듈을 쓰는 다섯 수집기의 종료코드가 실패율과 무관(`combined` 만 20% 가드) — 공통 `exit_code(stats)` 헬퍼를 여기 두자는 제안 | `kiwoom_cli`(헬퍼 부재) | AUDIT H-01 |
| Medium | **해결(#58)**: DAG 경로는 `--db env:KR_QUANT_DB`(DSN 은 env) — 원래: `--db` 로 비밀번호 포함 DSN 을 받는다 | `kiwoom_cli.add_common_args` `--db` | AUDIT M-03 |
| Low | **신규** — `build_universe` 가 ka10099 의 연속조회(`cont-yn`/`next-key`)를 따라가지 않는다. 지금은 한 응답에 전 종목이 오는 것으로 보이나(배너 종목 수), 키움이 페이지를 나누기 시작하면 유니버스가 조용히 줄어든다 — 빈 목록 가드(H-02)로도 못 잡는 "반쪽" 형태 | `supply_demand.fetch_stock_list` ← `build_universe` | `resp.get("cont-yn") == "Y"` 이면 예외 또는 연속조회 |
| Low | **신규** — `upsert_stocks` 가 응답의 빈 문자열(`""`)을 그대로 쓴다 — 이름·업종이 빈 응답 한 번이면 기존 값이 `""` 로 덮인다(NULL 도 아니고 이전 값도 아니다) | `supply_demand.fetch_stock_list`(`.strip()` 만) → `build_universe` | 빈 값은 `None` 으로 |

## 7. 테스트 커버리지

- 직접 테스트 없음(`grep kiwoom_cli tests/` 0건). `tests/test_combined.py`·`test_daily_bars_raw.py`·`test_short_credit_resume.py`·`test_listed_shares.py` 는
  `collect()` 를 직접 부르므로 `add_common_args`·`open_session`·`build_universe`·`print_banner` 를 지나지 않는다.
- 빈틈: 플래그 기본값, `all_kinds=False` 경로, 보통주 필터, `--limit` 순서, 빈 유니버스(H-02) — 모두 테스트가 없다. H-01/H-02 수정 때 가짜 API 로 `main()` 종료코드를 보는 테스트를 같이 붙인다(AUDIT H-01 제안).
