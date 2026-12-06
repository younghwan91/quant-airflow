# `collectors/daily_bars.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

키움 **ka10081**(주식일봉차트)로 종목별 일봉을 받아 `daily_bars`(수정주가, `upd_stkpc_tp=1`) 또는 `daily_bars_raw`(무수정, `upd_stkpc_tp=0`, migration 026)에
쓰고, 같은 응답에 실린 수정주가 이벤트(`upd_stkpc_tp`·`upd_rt`)를 `corporate_actions`(027)에 쓴다. 한 요청에 ~600봉(≈2.5년).

정기 경로는 `daily_bars_raw` DAG(평일 19:00, 세 태스크 직렬 — 키움 단일 세션):

| 태스크 | 인자 | 쓰는 테이블 |
|---|---|---|
| `collect_raw` | `--market all --prod --rate 0.9 --raw --days 5` | `daily_bars_raw`·`corporate_actions` |
| `collect_etf_raw` | `--prod --rate 0.9 --raw --days 5 --codes 278530,069500,229200` | 〃(ETF) |
| `collect_etf_adjusted` | `--prod --rate 0.9 --days 15 --codes 278530,069500,229200` | `daily_bars`(ETF)·`corporate_actions` |

상장 종목의 `daily_bars` 정기 수집은 이 파일이 아니라 `combined.py` 다. 그쪽이 이 파일의 `_CHART_KEY`·`_has_any_rows`·`_market_latest_date`·
`_row_to_record`·`codes_current_as_of` 를 import 한다. 2006~2016 확장 백필(`--base-dt 20160908`)은 수동.

## 2. 인터페이스

### CLI

공통 플래그(`kiwoom_cli.py.md`) + 아래.

| 플래그 | 기본값 | 뜻 | DAG 값 |
|---|---|---|---|
| `--days` | 0 | 최근 N일만 저장(`days_ago`, 0=전량) | 5(raw)·15(ETF 수정) |
| `--max-pages` | 1 | 종목당 연속조회 페이지(페이지당 ~600봉) | 기본 |
| `--resume` | 꺼짐 | 쓰는 테이블에 행이 하나라도 있으면 건너뜀 | — |
| `--update` | 꺼짐 | 종목별 `MAX(date)` 이후만, 이미 최신이면 건너뜀 | — |
| `--raw` | 꺼짐 | 무수정 → `daily_bars_raw` | `collect_raw`·`collect_etf_raw` |
| `--base-dt` | `""`(오늘) | 이 날짜부터 과거로. `--update` 와 함께 쓰면 `ValueError` | — |
| `--codes` | `""` | 쉼표 코드만(유니버스·`stocks` 마스터를 건드리지 않음, `name` = 코드) | ETF 세 코드 |

### 함수·상수

```python
_CHART_KEY = "stk_dt_pole_chart_qry"
_REF_CODE = "005930" ; _SESSION_CLOSE_HHMM = "1540"
EVENT_BITS: dict[int, str]    # 1 rights · 2 bonus · 4 dividend · 8 split · 16 reverse_split · 32 merger · 64 capital_reduction · 256 rights_ex
_has_any_rows(con, code, table="daily_bars") -> bool
codes_current_as_of(con, table, market_latest) -> set[str]
_latest_date(con, code, table="daily_bars") -> str | None
_market_latest_date(api, base_dt, ref_code=_REF_CODE, *, now_hhmm=None) -> str
_row_to_record(code, row) -> tuple
event_kind(tp: str) -> str
_row_to_event(code, row) -> tuple | None
collect(api, con, stocks, *, days=0, max_pages=1, resume=False, update=False, progress_every=50, raw=False, base_dt="") -> dict
main() -> int
```

## 3. 데이터 흐름 명세

```
main ─ open_session ─ (--codes ? [{code,name=code}] : build_universe) ─ print_banner ─ collect
collect:
  table = raw ? daily_bars_raw : daily_bars ; upd = raw ? "0" : "1"
  cutoff = days_ago(days)                      0 → ""
  base_dt = --base-dt or time.strftime(오늘)   ← 컨테이너 UTC(19:00 KST = 10:00 UTC, 같은 날)
  market_latest = update ? _market_latest_date(...) : base_dt
  for stock:
    resume ∧ 행 있음 → skip
    update: latest = _latest_date(con, code, table)  (종목당 1쿼리, AUDIT L-07)
            latest ≥ market_latest → skip ; lower = latest
    for page in range(max_pages):
       ka10081(cont_yn, next_key, stk_cd, base_dt, upd_stkpc_tp=upd)
       rows(최신→과거): dt 없음 skip / dt ≤ lower → stop / dt < cutoff → stop
         → _row_to_record: (code, dt, |open_pric|, |high_pric|, |low_pric|, |cur_prc|, trde_qty, trde_prica)
            가격 원, 거래량 주, 거래대금 백만원(키움 원값 그대로), 빈 값 0
         → _row_to_event: upd_stkpc_tp 가 있으면 (code, dt, tp, upd_rt(float|None), event_kind(tp))
       cont = resp["cont_yn"|"cont-yn"], next = resp["next_key"|"next-key"]  (kiwoom-client ≥0.4.0 이 헤더를 바디에 옮겨 준다)
       stop ∨ cont≠"Y" ∨ next 없음 → break
    upsert_daily_bars(con, records, table)  → 커밋
    upsert_corporate_actions(con, events)   → 커밋
    done += 1
    예외: KiwoomAPIError → failed "⚠️" / 그 외(DB 예외 포함) → failed "💥"
main: "✅ 완료: done= skip= fail= rows= events=" → return 0 (항상)
```

- 진행 중 캔들: `--update` 가 아니면 `market_latest` 상한 필터가 **없다** — 오늘 봉이 그대로 들어간다. 19:00 런의 그날 값은 애프터마켓(~20:00) 진행 중 잠정치이고,
  다음 평일 19:00 런의 `--days 5` 창이 확정치로 덮는다(DAG docstring). ETF 는 애프터마켓 제외 종목이라 19:00 값이 확정이다.
- `corporate_actions` 는 응답 창 안의 이벤트만 — `--days 5` 런은 최근 5일 이벤트만 추가한다.

## 4. 함수별 상세

### `_has_any_rows(con, code, table)`
`SELECT 1 … LIMIT 1`. `table` 은 f-string(호출부 리터럴). `combined --resume` 도 쓴다.

### `codes_current_as_of(con, table, market_latest)`
`SELECT DISTINCT code FROM {table} WHERE date >= ?` 한 번으로 "이미 최신" 집합(실측 47ms vs 종목별 845ms). `market_latest` 는 `YYYYMMDD` 문자열 —
Postgres DATE 비교에 캐스팅된다. `combined --update` 전용(이 파일의 `collect` 는 아직 종목별 `_latest_date`, AUDIT L-07).

### `_latest_date(con, code, table)`
`MAX(date)` → Postgres `date` 면 `strftime("%Y%m%d")`, sqlite 면 `str`. 없으면 `None`.

### `_market_latest_date(api, base_dt, ref_code, *, now_hhmm=None)`
005930 일봉을 한 번 불러 첫 유효 `dt` 를 돌려준다. 단 `dt == 오늘` 이고 `now_hhmm < "1540"` 이면 진행 중 캔들로 보고 다음 행으로 내려간다.
`now_hhmm`·오늘 모두 `time.strftime` — **컨테이너 UTC**. 10:05 KST(01:05 UTC)에는 날짜가 같고 시각이 1540 전이라 맞게 동작하지만,
15:40 KST~ 수동 실행이면 UTC 시각(06:40~)이 여전히 1540 전이라 완료된 오늘 봉도 "진행 중" 으로 본다(AUDIT C-01 이 이 비교를 지목).
어떤 예외든 삼키고 `base_dt` 로 물러난다(모르면 전량).

### `_row_to_record(code, row)`
가격 네 개 `abs(to_int)`(부호 = 전일대비 방향), 거래량·거래대금 `to_int`. `dt` 없으면 `""`(호출부가 미리 거른다).

### `event_kind(tp)` / `EVENT_BITS`
숫자가 아니면 `raw:{tp}`. 아는 비트 이름을 `+` 로 잇고, 모르는 비트 합은 `bit{n}` 으로 남긴다. 아무 비트도 없으면(`"0"`) `raw:0`.
실측 확인은 8(split) 하나뿐(주석·`docs/schema.md`).

### `_row_to_event(code, row)`
`upd_stkpc_tp` 가 공백이면 `None`. `upd_rt` 빈 값·파싱 실패 → `None`(0 이 아니다 — NULL≠0 을 지킨다).

### `collect(...)`
- `base_dt` 와 `update` 동시 → `ValueError`(런 시작 전).
- 페이지 루프는 newest-first 를 전제로 `lower`/`cutoff` 에서 멈춘다. 같은 응답 안에서 이벤트도 함께 모은다.
- 종목마다 `upsert_daily_bars` + `upsert_corporate_actions` 두 번 커밋(≈2,630종목 × 2, AUDIT L-08). DB 예외도 종목별 `try` 안이라 `_upsert` 가
  롤백 후 다시 던지면 `failed` 로 세고 다음 종목으로 간다 — 커넥션이 끊기면 남은 전 종목이 `failed` 로 쌓이고 exit 0(H-01).
- `stats` 키: `done`·`skipped`·`failed`·`rows`·`events`.

### `main()`
항상 0(AUDIT H-01). `--codes` 경로는 `name` 을 코드로 채운다(로그용).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK `(code, date)` upsert — 지킨다. 19:00 잠정치를 다음 런이 덮는 것도 이 멱등에 기댄다 |
| 압축 30일 창 | DAG 창 5·15일 — 지킨다. `--days 0`·`--base-dt` 백필은 수동(의도적으로 창 밖) |
| NULL ≠ 0 | 가격·거래량은 어긴다(`to_int`, AUDIT M-05). `upd_rt` 는 지킨다(None) |
| 무수정/수정 분리(026) | `table`·`upd` 를 `raw` 하나로 묶어 섞이지 않게 한다. `upsert_daily_bars` 가 테이블 이름을 화이트리스트로 검사 |
| 키움 단일 세션 | 프로세스당 로그인 1회, DAG 세 태스크 직렬 |
| 시계 | `time.strftime` UTC(AUDIT C-01) |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 종목별 실패를 세기만 하고 항상 exit 0 | `daily_bars.main` | AUDIT H-01 |
| Low | `--update` 가 종목마다 `MAX(date)`(N+1, 실측 845ms/건) — DAG 는 안 쓴다 | `daily_bars.collect` → `_latest_date` | AUDIT L-07 |
| Low | 종목마다 두 번 커밋(버퍼·flush 패턴 아님) | `daily_bars.collect` | AUDIT L-08 |
| Low | `_market_latest_date` 의 `now_hhmm < "1540"` 이 UTC 시계 기준 | `daily_bars._market_latest_date` | AUDIT C-01(관련 언급) |
| Medium | **신규**(`combined.py.md` 와 같은 부류) — 응답이 `return_code=0` 빈 리스트여도 `done`. 원천 장애·응답 키 변경 시 `rows=0 events=0` 으로 exit 0 | `daily_bars.collect`·`main` | `done>0 and rows==0` 이면 1 |
| Low | **신규** — `supply_demand.py` 모듈 docstring 이 "daily_bars.py 의 연속조회 검사는 이 라이브러리 버전에서 no-op" 이라 적지만, kiwoom-client 0.4.0(2026-09-13, 이미지 핀 `>=0.4.0`)부터 `request()` 가 `cont-yn`/`next-key` 헤더를 바디에 옮겨 넣는다 — `--max-pages` 는 지금 실제로 동작한다. 문서가 반대로 말한다 | `daily_bars.collect` 페이지 루프 ↔ `supply_demand` docstring | `supply_demand` docstring 정정 |
| Low | **신규** — `raw` 런도 `corporate_actions` 를 쓰는데 수정 경로(ETF `daily_bars`)와 같은 PK `(code, date)` 로 `DO UPDATE` 한다. 두 응답의 이벤트 표기가 다르면(가설) 마지막 런이 이긴다. 027 주석은 "수정·무수정 응답에 똑같이 실린다" 고 실측 없이 단정 | `daily_bars.collect` → `upsert_corporate_actions` | 한 번 대조 쿼리로 확인 |

## 7. 테스트 커버리지

- `tests/test_daily_bars_raw.py`(6건) — `--raw` 가 무수정 가격을 raw 테이블에만, 기본은 수정 경로, `--resume` 이 쓰는 테이블을 봄, 같은 응답의 이벤트 보존,
  `event_kind` 비트 해석·모르는 비트 유지, `base_dt` 가 첫 호출 기준일.
- `tests/test_combined.py` — `_market_latest_date` 3건, `codes_current_as_of` 집합 판정.
- 빈틈: `--update` 경로(`lower` 정지), `--max-pages` 연속조회, `cutoff` 정지, `base_dt`+`update` `ValueError`, `main()` 종료코드, 빈 응답 — 테스트 없음.
