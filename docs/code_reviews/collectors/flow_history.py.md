# `collectors/flow_history.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

키움 공매도(**ka10014**)·신용(**ka10013**)·프로그램 매매(**ka90013**)의 **과거** 백필(2016-09~, migration 033, swing-it 요청 2026-10-13).
매일 수집(`short_credit`)은 최근 창만 받으므로 그 앞 구간을 종목별로 거슬러 채운다. 각 표의 **종목별 최소 날짜 전날까지만** 받아 기존 행과 겹치지 않게 하고,
끝낸 종목은 `backfill_markers` 에 종류별로 남겨 재실행 때 건너뛴다.

**정기 DAG 가 부르지 않는다**(수동). `docs/schema.md`: `short_selling`·`credit_balance` 의 2016-09~ 앞 구간, `program_trading` 전체. 키움은 폐지 코드에
빈 응답을 주므로 **상장 생존 종목만**이다(생존편향).

## 2. 인터페이스

### CLI

공통 플래그(`kiwoom_cli.py.md`) + 아래.

| 플래그 | 기본값 | 뜻 |
|---|---|---|
| `--what` | `short,credit` | `short`·`credit`·`program` 쉼표 조합. 모르는 값이면 `SystemExit` |
| `--since` | `20160901` | 하한(`YYYYMMDD`) |
| `--codes` | `""` | 쉼표 코드. 비면 `build_universe`(상장 보통주) |

종료: `codes>0` 인데 요청한 종류의 행이 전부 0 이면 `SystemExit("0행 …")`, 아니면 0.

### 함수·상수

```python
SINCE = "20160901" ; SHORT_WINDOW_DAYS = 300
MARKERS = {"short": "kiwoom_short_2016", "credit": "kiwoom_credit_2016", "program": "kiwoom_program_2016"}
PROGRAM_COLUMNS = [code, date, close, volume, prm_sell_amt, prm_buy_amt, prm_net_amt, prm_sell_qty, prm_buy_qty, prm_net_qty, stex_tp, source]
_ymd(d) -> str ; _prev_day(ymd) -> str
short_windows(since, until, days=300) -> list[tuple[str, str]]     # 최근 창부터
walk_back(call, since, until, max_calls=400) -> list[dict]
build_program_records(code, rows, today) -> list[tuple]
_first_dates(con, table) -> dict[str, str]
collect(api, con, codes, what, *, since=SINCE, progress_every=50) -> dict   # codes·failed·short·credit·program
main() -> int
```

## 3. 데이터 흐름 명세

```
main: --what 검증 → open_session → codes(--codes | build_universe) → print_banner → collect
collect:
  today = time.strftime(UTC)
  first[w] = _first_dates(table)   종목별 min(date) "YYYYMMDD"  (테이블당 1쿼리, GROUP BY code)
  done[w]  = checked_codes(MARKERS[w])
  for code:
    until_w = first[w].get(code, today) 의 전날
    short ∧ 미완:
       for (lo, hi) in short_windows(since, ss_until):          300일 창, 최근 → 과거
          ka10014(stk_cd, tm_tp="1", strt_dt=lo, end_dt=hi)
          page = _build_ss_records(code, resp, lo, today)       (dt ≥ lo, dt < today)
          page 비면 break("상장 전")
          recs += dt ≤ hi
       upsert_short_selling(recs) → 커밋 ; mark_checked(short, [code]) → 커밋
    credit ∧ 미완:
       walk_back(dt → ka10013(stk_cd, dt=기준일, qry_tp="1")["crd_trde_trend"], since, cb_until)
          기준일 → 그날까지 100거래일. oldest-1 을 다음 기준일로, since 에 닿거나 진전 없거나 빈 응답이면 멈춤(최대 400콜)
       _build_cb_records(code, rows, since, today) → upsert_credit_balance → mark_checked(credit)
    program ∧ 미완:
       walk_back(dt → ka90013 program_trading_by_stock_day(amt_qty_tp="1", stk_cd, date=기준일)["stk_daly_prm_trde_trnsn"], since, pg_until)
          기준일 → 20거래일
       build_program_records → _upsert("program_trading", PROGRAM_COLUMNS) → mark_checked(program)
    codes += 1
    KiwoomAPIError → failed "⚠️ code: rc=… msg[:60]"   (그 밖의 예외는 잡지 않는다 → 런 종료)
    50종목마다 "[i/n] {stats} 경과m ETA m HH:MM"
```

단위·형식:
- `short_selling`/`credit_balance`: `short_credit.py.md` 와 같은 빌더(가격 `abs`, 빈 값 0, 오늘 행 거부).
- `program_trading`: `(code, dt, |cur_prc| 원, trde_qty 주, prm_sell_amt·prm_buy_amt·prm_netprps_amt 백만원, prm_sell_qty·prm_buy_qty·prm_netprps_qty 주,
  stex_tp(빈 값 → None), 'kiwoom_ka90013')`. 순매수는 부호 유지. 빈 값 → 0.
- 날짜는 `YYYYMMDD` 문자열 비교. `_first_dates` 는 Postgres date 를 `str(d).replace("-","")` 로 맞춘다.

## 4. 함수별 상세

### `_ymd(d)` / `_prev_day(ymd)`
날짜 ↔ `YYYYMMDD`, 하루 전. 잘못된 문자열이면 `ValueError`.

### `short_windows(since, until, days=300)`
`[since, until]` 을 300일 창으로, 최근 창부터. `until < since` 면 빈 리스트(그 종목은 이미 2016-09 이전까지 있다는 뜻 — 곧바로 마커를 찍는다).

### `walk_back(call, since, until, max_calls=400)`
`call(anchor)` 결과 중 `dt` 있는 행만. 빈 페이지면 멈춘다. `since ≤ dt ≤ until` 만 모은다. `oldest ≤ since` 또는 `_prev_day(oldest) ≥ anchor`(진전 없음)면 멈춘다.
**빈 응답 = 끝**으로 본다 — 일시 장애로 빈 응답이 와도 "다 받았다" 가 되고 호출부가 마커를 찍는다(아래 신규).

### `build_program_records(code, rows, today)`
`dt` 없음·`dt ≥ today` 는 버림. 필드 키 `prm_netprps_amt`/`prm_netprps_qty` → DB `prm_net_*`.

### `_first_dates(con, table)`
`SELECT code, min(date) … GROUP BY code` — 전 테이블 스캔(압축 청크 포함). 런당 종류마다 1회.

### `collect(api, con, codes, what, *, since, progress_every)`
- 종류별 순서: short → credit → program. 한 종류에서 `KiwoomAPIError` 가 나면 그 종목의 **나머지 종류는 이번 런에서 건너뛰고**(마커 없음 → 다음 런에 재시도) `failed`.
- 마커는 "자료 유무와 무관하게 끝냈다" 뜻으로 찍는다 — `storage.mark_checked` docstring 의 "조회해봤고 자료가 없더라" 와 의미가 다르다.
- `KiwoomAPIError` 만 잡는다 — httpx 오류·DB 예외는 런을 멈춘다(앞 종목은 커밋·마커 완료라 재실행이 이어 간다). 다른 스윕(`except Exception` 격리)과 정책이 다르다.
- 종목마다 종류별 upsert·마커 = 최대 6커밋.
- 압축: 받는 구간은 전부 30일보다 오래된 날짜다. docstring 은 "기존 행과 겹치지 않게 받아 압축 청크를 다시 풀지 않는다" 고 적지만, 압축된 청크 **범위**에 새 행을 넣는 것 자체는
  일어난다(겹치는 키가 없어 `ON CONFLICT` 갱신은 없다). 1회성 백필이라 의도된 비용.

### `main()`
`--what` 검증 → 실행 → `api.close()`(`con.close()` 는 하지 않는다) → 0행 가드.

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK upsert + 마커로 재실행 시 건너뜀 — 지킨다 |
| 기존 행 보존 | 종목별 최소 날짜 전날까지만 받아 겹침을 피한다 — 지킨다 |
| 빈 응답 ≠ 성공(§5) | 전체 0행은 잡는다. 종목 단위 빈 응답은 "끝" 으로 마커가 영구히 찍힌다. 전 종목 `KiwoomAPIError` 면 `codes=0` 이라 가드를 건너뛰고 exit 0 |
| NULL ≠ 0 | 어긴다 — `to_int`(AUDIT M-05) |
| 생존편향 | 상장 생존 종목만 — 문서화돼 있다(`docs/schema.md`) |
| 키움 단일 세션 | 로그인 1회. 수 시간 도는 수동 런 — 정기 키움 DAG 시각과 겹치면 서로 토큰을 무효화한다(라이브러리 1회 재발급에 기댐) |
| 시계 | `time.strftime` UTC |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | **신규** — 전 종목이 `KiwoomAPIError` 로 실패하면 `stats["codes"] == 0` 이라 `main` 의 0행 가드(`if stats["codes"] and …`)를 건너뛰고 exit 0. H-01 과 같은 구멍이 이 파일엔 다른 모양으로 있다(AUDIT H-01 목록 밖) | `flow_history.main` | `failed > 0 and codes == 0` 이면 1, 또는 공통 `exit_code` |
| Low | **신규** — 일시 장애로 빈 응답(`return_code=0`, 빈 리스트)이 오면 `walk_back`·공매도 창 루프가 "상장 전/끝" 으로 보고 멈추고, 호출부가 마커를 찍어 그 종목·종류는 **영구히 다시 받지 않는다**. AUDIT H-04(`naver_supply_demand` 가 통신 실패를 "자료 없음" 마커로 굳힘)와 같은 부류 | `flow_history.walk_back`, `collect` 의 `if not page: break` + `mark_checked` | 첫 호출부터 빈 응답이면(한 행도 못 받음) 마커를 찍지 않는다 — 상장일이 2016 이후인 종목과 구분하려면 `stocks`·`daily_bars_raw` 첫 날짜와 대조 |
| Low | **신규** — `KiwoomAPIError` 만 잡는다. httpx 타임아웃 하나가 수 시간 백필을 멈춘다(재실행은 마커로 이어진다) | `flow_history.collect` | 다른 스윕처럼 `except Exception` 격리 + 실패 집계 |
| Low | **신규** — `backfill_markers` 의미가 "자료 없음"(docstring) 과 "끝냈다"(이 파일·`CHECKED_DELISTED_HIST`) 로 섞였다. 마커로 커버리지를 읽는 쪽이 헷갈린다 | `flow_history.MARKERS` ↔ `storage.mark_checked` docstring | `storage` docstring 에 두 의미를 명시 |
| Low | `main` 이 `con.close()` 를 하지 않는다(프로세스 종료로 정리, 실해 없음) | `flow_history.main` | — |

## 7. 테스트 커버리지

- `tests/test_flow_history.py`(4건) — `short_windows` 가 빈틈 없이 최근부터, `walk_back` 기준일 이동·`since` 정지, 상장일 도달 정지, `build_program_records` 부호·오늘 제외.
- 빈틈: `collect`(마커 찍기·`_first_dates` 경계·종류별 예외 시 다음 종류 건너뜀), `main` 의 0행 가드와 `codes=0` 구멍, 빈 응답 마커 — 테스트 없음.
