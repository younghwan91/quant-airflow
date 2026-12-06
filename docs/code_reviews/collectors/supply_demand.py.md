# `collectors/supply_demand.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

두 얼굴이 있다.
1. **살아 있는 라이브러리 부분** — `MARKETS`, `is_common_stock`, `fetch_stock_list`(ka10099 종목 목록), `build_sd_records`(ka10059 → `supply_demand` 행),
   `_has_recent_rows`, `_latest_sd_date`. `kiwoom_cli.build_universe`(전 키움 스윕의 유니버스)와 `combined.collect`(정기 수급)가 쓴다.
2. **수동 깊이 백필 CLI** — `collect`·`main`·`_fetch_investor_flow_pages`. 어떤 DAG 도 부르지 않는다(AUDIT §4 표: "유지").
   ka10059 연속조회를 kiwoom-client 의 비공개 속성(`_client`·`_build_headers`·`_current_token`·`_rate_limiter`·`_max_retries`·`_retry_backoff`)으로
   직접 돌린다.

## 2. 인터페이스

### CLI(수동)

공통 플래그(`kiwoom_cli.py.md`) + 아래. DAG 없음.

| 플래그 | 기본값 | 뜻 |
|---|---|---|
| `--days` | 30 | 저장 창(`days_ago`, 0=전량) |
| `--resume` | 꺼짐 | `max-pages=1` 이면 `cutoff` 이후 행 있는 종목 건너뜀; `>1` 이면 종목별 저장 최신일에 닿으면 페이지 중단 |
| `--max-pages` | 1 | 종목당 연속조회 페이지(페이지당 ~100일) |

### 함수·상수

```python
MARKETS = {"kospi": "0", "kosdaq": "10"}       # ka10099 mrkt_tp
is_common_stock(row: dict) -> bool
fetch_stock_list(api, markets: list[str]) -> list[dict]
_has_recent_rows(con, code, cutoff) -> bool
build_sd_records(code, resp: dict, cutoff: str) -> list[tuple]
_fetch_investor_flow_pages(api, code, dt, *, max_pages=1, stop_at="", page_sleep_s=1.1) -> list[dict]
_latest_sd_date(con, code) -> str | None
collect(api, con, stocks, *, days=30, resume=False, max_pages=1, progress_every=50) -> dict
main() -> int
```

## 3. 데이터 흐름 명세

### 유니버스(모든 키움 스윕이 지나간다)
```
fetch_stock_list(api, ["kospi","kosdaq"])
  ka10099 stock_info_list(mrkt_tp="0"|"10") → resp["list"]
  → {code, name, market=marketName, sector=upName, kind} (strip, 없으면 "")
is_common_stock: market ∈ {"거래소","코스닥"} ∧ code.endswith("0")
```

### 수급 행 변환(`combined` 정기 경로와 이 CLI 공통)
```
ka10059 응답 resp["stk_invsr_orgn"] (최신→과거)
  row.dt < cutoff → 버림     (cutoff "" 면 아무것도 안 버린다 — dt 가 "" 인 행도 통과)
  (code,
   dt "YYYYMMDD",
   |to_int(cur_prc)|                원, 부호 = 전일대비 방향이라 abs
   to_float(flu_rt)                 등락률×100(bp) 그대로 — 수익률로 쓰지 않는다(§3)
   to_int(acc_trde_qty)             주 (2026-09-14~ 애프터마켓 포함 통합값)
   to_int(ind_invsr … etc_corp)×11  순매매 수량(주), amt_qty_tp="2" — 빈 값은 0(AUDIT M-05)
  ) → upsert_supply_demand (PK code,date, DO UPDATE, source 는 DDL 기본 'kiwoom')
```

### 깊이 백필 CLI
```
collect: cutoff = days_ago(days), today = time.strftime(UTC)
  for stock:
    resume ∧ max_pages≤1 ∧ _has_recent_rows → skip
    stop_at = resume ∧ max_pages>1 ? _latest_sd_date : ""
    rows = _fetch_investor_flow_pages(api, code, today, max_pages, stop_at)
             page 루프: headers=_build_headers("ka10059", token, cont_yn, next_key)
                       재시도 루프: rate_limiter.acquire → httpx POST
                                    429 → backoff 후 재시도 / return_code 5 → backoff / 3(토큰 만료) → api.login() 후 재시도
                                    그 외 ≠0 → KiwoomAPIError
                       stop_at 이상 과거에 닿음 → 중단 ; 헤더 cont-yn≠Y ∨ next-key 없음 → 중단 ; sleep 1.1s
    build_sd_records → upsert_supply_demand(종목마다 커밋) → done
  main: "✅ 완료 …" → return 0 (항상)
```

## 4. 함수별 상세

### `is_common_stock(row)`
ETF·ETN·리츠(시장명이 거래소/코스닥이 아님)와 우선주(끝자리 5·7·K 등)를 뺀다. 스팩은 보통주로 남는다. 2024~ 영숫자 코드(끝자리 `0`)도 보통주로 남는다.
`row["market"]`·`row["code"]` 가 없으면 `KeyError`(`fetch_stock_list` 가 항상 채우므로 무해).

### `fetch_stock_list(api, markets)`
시장마다 ka10099 1회. `KiwoomAPIError` 는 올라간다. **빈 `list` 면 `[]`**(AUDIT H-02). 연속조회는 따라가지 않는다. 같은 코드가 두 시장에 나오면 중복으로 담긴다(`_upsert` 가 배치 중복을 합친다).

### `_has_recent_rows(con, code, cutoff)`
`SELECT 1 … WHERE code=? AND date>=? LIMIT 1` — `storage.fetchone` 이라 Postgres 에서도 동작. `cutoff=""` 면 Postgres 가 `date >= ''` 를 거절한다
(`days=0` + `--resume` + `max_pages=1` 조합에서 — `invalid input syntax for type date`, 종목별 `try` 밖이라 런이 죽는다; 아래 신규).

### `build_sd_records(code, resp, cutoff)`
위 변환. `cutoff` 가 날짜면 `dt=""` 행은 `"" < cutoff` 로 버려진다. **`cutoff=""`(이 CLI 의 `--days 0`)면 `dt=""` 행이 그대로 레코드가 되고**,
Postgres 에서 `date=''` 캐스팅 오류로 그 종목 배치 전체가 실패한다(아래 신규). `combined` 경로는 `date_days_ago` 라 항상 날짜다.

### `_fetch_investor_flow_pages(...)`
- kiwoom-client 비공개 API 의존: 라이브러리 내부가 바뀌면 이 함수만 조용히 깨진다(2026-08-15 `_build_headers` 인자 순서 사고 전례 — 이 경로가
  도달 불가라 아무도 못 봤다).
- 토큰은 페이지마다 `_current_token()` 으로 새로 읽는다.
- `return_code == 3` 에서 `api.login()` — **같은 앱키로 새 토큰을 발급**해 그 시각에 도는 다른 키움 세션(정기 DAG·scalp-it)을 무효화한다(§4). 수동 실행 시각 주의.
- 재시도 소진: 429 가 마지막 시도면 `raise_for_status()` 가 `HTTPStatusError`, `return_code 5` 가 마지막이면 `KiwoomAPIError` — 어느 쪽이든 종목 `failed`.
  `for … else: break` 분기는 마지막 시도가 `continue` 할 수 없어(조건이 `attempt < max`) 사실상 도달하지 않는다.
- `stop_at` 비교는 문자열(`YYYYMMDD`).
- `http_resp.headers` 를 직접 읽으므로 연속조회가 실제로 동작한다.

### `_latest_sd_date(con, code)`
`MAX(date)` → Postgres date 는 `strftime`, sqlite 는 `str`. `combined` 테스트가 이 함수를 직접 부른다.

### `collect(...)`
종목마다 업서트·커밋(배치 아님). 예외는 종목별로 격리. `stats` 키 `done`·`skipped`·`failed`·`rows`.

### `main()`
항상 0(AUDIT H-01).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK upsert — 지킨다 |
| 단위(수량·bp) | 변환하지 않고 원천 그대로 저장 — `storage.INVESTOR_COLUMNS` 주석·`docs/schema.md` 와 일치 |
| NULL ≠ 0 | 어긴다 — 투자자 11컬럼·가격·거래량 모두 `to_int`(AUDIT M-05). 네이버 백필(`naver_supply_demand`)은 `individual` 을 NULL 로 두는데 키움 경로는 0 |
| 압축 30일 창 | 정기 경로(`combined`)는 15·3일. 이 CLI 의 깊이 백필은 의도적으로 창 밖 |
| 키움 단일 세션 | 로그인 1회 + 토큰 만료 시 재로그인(다른 세션 무효화 위험) |
| 클라이언트 라이브러리 경계(§3 "소스 호출·파싱은 라이브러리에") | 어긴다 — 비공개 속성으로 HTTP 를 직접 돈다(AUDIT §4 표 "kiwoom-client 로 올린다") |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | ka10099 빈 목록이면 `[]` 를 돌려준다 → 모든 키움 스윕이 빈 유니버스로 성공 | `supply_demand.fetch_stock_list` | AUDIT H-02 |
| High | `main()` 항상 0 | `supply_demand.main` | AUDIT H-01 |
| Medium | 투자자 수급을 `to_int` 로 — 빈 값이 0 | `supply_demand.build_sd_records` | AUDIT M-05(§1 승인) |
| Low | 투자자 컬럼 Postgres `INTEGER` | `init_timescale.sql` ↔ `build_sd_records` | AUDIT L-01 |
| Low | `collect`·`main` 은 정기 호출 없음, 비공개 kiwoom_client 속성 사용 | `supply_demand._fetch_investor_flow_pages` | AUDIT §4 표(ID 없음) |
| Low | **신규** — `--days 0`(창 없음) 이면 `cutoff=""` 라 `build_sd_records` 가 `dt` 없는 행을 거르지 않는다. Postgres 에서 `date=''` 가 그 종목 배치를 통째로 실패시킨다. 같은 조합에 `--resume`(max-pages 1)이면 `_has_recent_rows` 의 `date >= ''` 가 `try` 밖에서 런 전체를 죽인다. 모듈 docstring 이 권하는 사용법(`--max-pages 30 --days 0`)이 바로 이 조합이다(뒤쪽은 `--resume` 없을 때만 안전) | `supply_demand.build_sd_records`·`_has_recent_rows`·`collect` | `if not date or date < cutoff: continue`; resume 분기에서 `cutoff` 가 비면 판정 생략 |
| Low | **신규** — 모듈 docstring 의 "kiwoom_client 가 응답 헤더를 버려 연속조회가 안 된다, `daily_bars.py` 검사는 no-op" 은 kiwoom-client 0.4.0(이미지 핀 `>=0.4.0`)부터 틀렸다 — `request()` 가 헤더를 바디로 옮긴다. 그래서 비공개 속성 우회 자체가 더는 필요 없다(공개 `investor_institution_by_stock` 에 `cont_yn`·`next_key` 를 넘기는 방식으로 대체할 수 있어 보인다 — 다른 도메인 메서드는 그 인자를 받는다) | `supply_demand` 모듈 docstring, `_fetch_investor_flow_pages` | docstring 정정 + 공개 API 로 교체 |
| Low | **신규** — 토큰 만료 시 `api.login()` 이 같은 앱키로 재발급해 동시간 다른 키움 세션을 끊는다(§4). 수동 깊이 백필(수 시간)이 정기 DAG 시각과 겹치면 정기 DAG 쪽이 `8005` 로 죽는다 | `supply_demand._fetch_investor_flow_pages` | 실행 시각 가이드를 docstring 에 |
| Low | **신규** — `fetch_stock_list` 가 빈 문자열 필드를 `""` 로 넘겨 `stocks` 마스터의 기존 이름·업종을 빈 값으로 덮을 수 있다 | `supply_demand.fetch_stock_list` | 빈 값은 `None` |

## 7. 테스트 커버리지

- `tests/test_supply_demand.py`(1건) — `_fetch_investor_flow_pages` 가 `_build_headers` 를 토큰이 둘째 자리에 오게 부르는지(08-15 사고 회귀).
- `tests/test_combined.py` — `build_sd_records`(가짜 응답으로 간접), `_latest_sd_date`, `--update` 가 오늘 수급 행을 안 쓰는지.
- 빈틈: `is_common_stock` 경계(우선주·영숫자 코드), `fetch_stock_list` 빈 목록(H-02), `build_sd_records` 의 빈 `dt`·빈 `cutoff`, 재시도 분기(429·5·3),
  `stop_at` 중단, `main` 종료코드 — 테스트 없음.
