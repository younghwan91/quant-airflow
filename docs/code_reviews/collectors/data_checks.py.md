# `collectors/data_checks.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

확정치 재수집 뒤 매일 도는 **읽기 전용 데이터 품질 검사**다. 원천 정의가 조용히 바뀌는 것(2026-09-14 KRX 애프터마켓 개장으로 일봉 고가·저가·종가·거래량이
통합값이 된 일을 한 달 가까이 몰랐다)을 다음 날 아침에 잡으려고 만들었다. 하나라도 깨지면 비0 종료 → 태스크 실패 → 알림.

| 호출자 | 방식 |
|---|---|
| `dags/daily_finalize.py` `check_data_quality` | 화~토 06:30 KST 체인 마지막(`finalize_sector >> finalize_both >> rebuild_adjusted >> check_data_quality`), retries 0, `trigger_rule=all_done`(상류 실패해도 돈다), 10분 제한. 명령 `python -m collectors.data_checks`, DSN 은 env `KR_QUANT_DB=timescale_dsn()` |
| 수동 | `--asof`·`--days` 로 과거 점검, `--db` 로 sqlite |

검사 9종(`KIND_LABEL` 키):

| # | 검사 | 함수(판정 / 조회) | 대상 |
|---|---|---|---|
| 1 | 세션 범위 | `check_session` / `session_result` | `minute_bars`(scalp-it 소유) T-1·T |
| 2 | 기준가 항등식 | `check_base_price_identity` / `fetch_regular_close`·`fetch_supply_rows` | T-1 분봉 종가 vs T `supply_demand`(kiwoom) |
| 3 | 원주가 카나리아 | `check_raw_price_canary` / `fetch_canary_close` | `daily_bars_raw` 005930 2017-03-31 |
| 4 | 조정주가 대 원주가 | `check_adjusted_vs_raw` / `adjusted_vs_raw_result` | `daily_bars_adjusted`·`daily_bars_raw`·`corporate_actions`·`supply_demand`, T-1 까지 20거래일 |
| 5 | 조정주가 카나리아 | `check_adjusted_canaries` / `fetch_adjusted_canaries` | 알려진 4칸 |
| 6 | 주식수 카나리아 | `check_shares_canaries` / `fetch_shares_canaries` | `shares_outstanding_history`·`shares_original_filing` 5칸 |
| 7 | 주식수 결측률 | `check_shares_missing` / `fetch_shares_missing` | 2019~(asof 연도−1) 해마다 마지막 거래일 상장 종목 |

(표본 부족 `sample`·접속 실패 `connect` 는 원인 구분용 종류.)

## 2. 인터페이스

### CLI (`main`)

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | None | **sqlite 경로 전용**(테스트). `postgresql://`·`postgres://` 로 시작하면 `ap.error` — DSN 은 env `KR_QUANT_DB` 로만 | 안 넘김 |
| `--asof` | 오늘(KST, `ZoneInfo("Asia/Seoul")`) | 이 날짜 **전** 마지막 거래일 T 를 본다 | 안 넘김 |
| `--days` | 1 | `--asof` 부터 거꾸로 거래일 N개를 차례로 | 안 넘김 |

### 판정 상수(문턱)

| 상수 | 값 | 뜻 |
|---|---|---|
| `AFTERMARKET_START` | 2026-09-14 | 이 날부터 16:00~20:10 창 허용 |
| `REGULAR_WINDOW`·`AFTERMARKET_WINDOW` | 09:00~15:35 · 16:00~20:10 | 양끝 포함 |
| `OUTSIDE_FAIL_ROWS`·`OUTSIDE_FAIL_CODES` | 50행 · 20종목 | 창 밖 봉이 하나라도 넘으면 실패 |
| `DELAYED_OPEN`·`LATE_CONTINUOUS`·`CLOSE_DELAY_MIN_ROWS`·`DELAY_SHIFT` | 10:00 · 15:21~15:29 · 100행 · 1시간 | 개장·마감 지연일 판정 |
| `CLOSE_BAR_WINDOW` | 15:30~15:32 | 정규장 종가 봉 |
| `TICK_REFORM`·`TICK_BANDS`·`TICK_BANDS_PRE_REFORM`·`TOP_TICK`·`BASE_TICK_GRID` | 2023-01-25 … | 호가단위 표(migration 031 SQL 판과 같아야 함 — 테스트로 대조) |
| `FLU_RT_TOL_BP` | 1/2 bp | flu_rt 재현 허용 |
| `IDENTITY_MAX_MISMATCH`·`IDENTITY_MIN_PAIRS` | 1% · 300 | 항등식 |
| `CANARY` | (005930, 2017-03-31, 2,060,000) | 원주가 |
| `ADJ_WINDOW_DAYS`·`ADJ_DEV_MAX`·`ADJ_RAW_BAND`·`ADJ_BASE_GAP_MAX`(_AFTERMARKET)·`ADJ_MIN_PAIRS` | 20 · 0.2 · (0.7, 1.3) · 0.15(0.45) · 300 | 조정주가 대조 |
| `ADJUSTED_CANARIES`·`ADJUSTED_STRICT` | 4칸 · True(2026-11-02 swing-it PR #12 뒤) | |
| `SHARES_CANARIES`·`SHARES_MISSING_FROM_YEAR`·`SHARES_MISSING_MAX`·`SHARES_STRICT` | 5칸 · 2019 · 2% · True(2026-11-02 백필 뒤) | |
| `STATEMENT_TIMEOUT` | 120s | Postgres 세션 쿼리 제한 |
| `EXIT_DATA_FAIL`·`EXIT_CONNECT_FAIL` | 1 · 3 | |

### 공개 함수

`CheckResult(name, ok, detail, kind="", warn=False)`, `AdjCell(code, prev, day, adj_prev, adj, raw_prev, raw, flu_rt=None, base=None)`,
`day_profile`, `session_windows`, `close_bar_window`, `outside_minutes`, `check_session`, `krx_tick`, `tick_round`, `base_close`, `derive_regular_close`,
`check_base_price_identity`, `check_raw_price_canary`, `pair_adjusted_cells`, `raw_in_band`, `check_adjusted_vs_raw`, `check_adjusted_canaries`,
`check_shares_canaries`, `check_shares_missing`, `trading_days`, `fetch_*`, `session_result`, `adjusted_vs_raw_result`, `run_checks`, `main`.
비공개: `_shift`, `_exact`, `_round_half_up`, `_reproduces`, `_has_event`, `_shares_verdict`, `_as_date`, `_as_datetime`, `_ts`, `_has_table`.

## 3. 데이터 흐름 명세

```
main ─ --db(sqlite) | env KR_QUANT_DB ─ 없으면 [FAIL:접속 실패] exit 3
     ├ asof = --asof | 오늘(KST)
     ├ con = storage.connect; Postgres 면 readonly 세션 + statement_timeout 120s
     ├ targets = [asof] | (--days N) trading_days(asof, N) 각 +1일
     ├ run_checks(con, t) 마다, 같은 이름 결과는 한 번만
     │   days = trading_days(t, 22)  (supply_demand MAX(date) < cursor 를 22번)
     │   T-1, T = days[-2:]
     │   1 session(T-1), session(T)
     │   2 identity(T-1 → T): T-1 종가 봉 창(마감 지연이면 16:30~) 안 마지막 분봉 close  vs  T kiwoom (close, flu_rt) → base_close
     │   3 canary daily_bars_raw
     │   4 adjusted_vs_raw(days[:-1]) — 첫날은 prev 몫, 대조는 둘째~T-1 (20거래일)
     │   5 adjusted canaries  6 shares canaries  7 shares_missing 2019..t.year−1
     ├ 예외(접속·조회·코드 오류 전부) → [FAIL:접속 실패] 마스킹된 첫 줄, exit 3
     └ 결과 출력 [OK]/[WARN]/[FAIL:<원인>] name: detail
        실패 있으면 "데이터 품질 검사 실패 n/m — <원인별 수>" exit 1, 아니면 "통과 m건(경고 w)" exit 0
```

### 3.1 입력 — 읽는 표·열·단위

| 표 | 열 | 조건 | 주의 |
|---|---|---|---|
| `supply_demand` | `date` | 거래일 달력(`trading_days`) | 모든 source |
| `supply_demand` | `code, close, flu_rt` | `source='kiwoom'` | `flu_rt` = bp(1e-4), 기준가 = 전일 **정규장** 종가 |
| `minute_bars` | `ts, code, close` | 하루 범위·종가 봉 창 | `ts` 를 `'YYYY-MM-DD HH:MM:SS'` 문자열과 비교 — 열 타입·세션 시간대는 scalp-it DDL 몫(§6 Q-3) |
| `daily_bars_raw` | `code, date, close` | 카나리아·20일 창 | 무수정 원 종가. 2026-09-14~ 통합 종가 |
| `daily_bars_adjusted` | `code, date, close` | 20일 창·카나리아 | swing-it `price_adjust` 산출 |
| `corporate_actions` | `code, date` | `upd_rt <> 0`, (lo, T-1] | 이벤트 = 기준 재설정 |
| `shares_outstanding_history` | `shares_outstanding, knowledge_date` / 존재 | 카나리아·결측률 | |
| `shares_original_filing` | `first_public_date` | 표가 있으면(`_has_table`) | 039 |
| `backfill_markers` | `source = 'dart_shares_013:<연도>'` | 결측률 분자에서 뺌 | `dart_shares.year_marker` 와 같은 이름 |
| `daily_bars` ⋈ `stocks` | 해마다 마지막 거래일 | 결측률 분모 | `stocks` = 지금 상장 마스터 |

`trade_value`(백만원) 는 쓰지 않는다.

### 3.2 변환

- 시각: `fetch_bar_counts` 가 `ts` 를 분 단위(초·마이크로초 0)로 접어 분 → 봉 수.
- 기준가 복원(`base_close`): `raw = close·1e4/(1e4+flu_rt)` 를 그 가격대 표 단위부터 1원까지 굵은 격자순으로 반올림(SQL `round(numeric)` 과 같은 half-up, `Fraction` 정확 계산)해
  flu_rt 를 ±0.5bp 로 재현하는 첫 값. 이웃 격자값도 재현하면 None(유일하지 않음). migration 031 `krx_base_close` 와 같은 계산.
- 조정 대조: `r_adj = adj(t)/adj(prev)`, `r_raw = raw(t)/raw(prev)`, prev = 그 종목 **직전 행**(거래정지일 건너뜀).

### 3.3 출력

stdout 만(로그 파일·DB 쓰기 없음). 줄 머리 `[OK]`·`[WARN]`·`[FAIL:<한국어 원인>]`. 종료 0·1·3.

## 4. 함수별 상세

### 결과 자료형
- **`CheckResult`**: `ok=False` 가 실패, `warn=True` 는 통과지만 `[WARN]`. `kind` 는 `KIND_LABEL` 키.
- **`AdjCell`**: 이웃한 두 조정주가 행과 원주가·수급 등락률·기준가.

### 세션
- **`_shift(t, delta)`**: 시각 + 시간차(날짜 넘김은 무시).
- **`day_profile(bar_counts)`**: (첫 봉 ≥ 10:00, 15:21~15:29 봉 합 ≥ 100). 빈 dict 면 `min()` 이 `ValueError` — 호출부가 다 막는다.
- **`session_windows(day, bar_counts)`**: 정규장(지연 반영) + 애프터마켓(2026-09-14~, 마감 지연이면 끝도 1시간).
- **`close_bar_window(bar_counts)`**: 마감 지연일만 16:30~16:32. 빈 dict 면 평소 창.
- **`outside_minutes(day, bar_counts)`**: 창 밖 분 → 봉 수.
- **`check_session(day, bar_counts, outside_codes, *, fail_rows, fail_codes)`**: 0행 → `sample` 실패. 창 밖 없음 → 통과. 창 밖 행 ≥ 50 또는 종목 ≥ 20 → `session` 실패, 그 밑은 떠돌이 봉으로 통과(상세에 표본 10분).
  `outside_codes` 가 None 이면 행 수로 대신(보수적).

### 기준가
- **`krx_tick(price, day)`**: 개편 전(코스피 표)·후 표에서 가장 굵은 단위, 50만 원 이상 1,000.
- **`_exact(x)`**: int·Decimal·Fraction 은 그대로, float 은 `repr` 십진 문자열로(이진 꼬리 제거).
- **`_round_half_up(x)`**: 0.5 올림(음수 대칭).
- **`tick_round(price, day)`**: 표 단위 반올림(테스트·SQL 대조용).
- **`base_close(close, flu_rt_bp, day)`**: §3.2. None·close≤0·flu_rt≤−100% → None.
- **`_reproduces(close, flu, base)`**: `|(close/base−1)·1e4 − flu| ≤ 0.5`.
- **`derive_regular_close(rows, base_resets)`**: migration 031 `regular_close` 뷰의 2026-09-14~ 갈래 파이썬판. src = `pending`(달력 마지막 날)·`no_next`·`gap`(다음 행이 달력 다음 날이 아님)·`base_reset`·`identity`·`unmatched`. 운영 `run_checks` 는 부르지 않는다 — 테스트에서 SQL 뷰와 결과를 맞추는 기준 구현.
- **`check_base_price_identity(prev_day, day, regular_close, next_rows, *, max_mismatch, min_pairs)`**: 분봉 종가가 있고 close>0·flu 있는 종목만 짝. 짝 < 300 → `sample` 실패. 불일치율 > 1% → `identity` 실패. 권리락 종목은 불일치로 남는다(문턱 안).
- **`check_raw_price_canary(close)`**: 행 없음 → 통과, 2,060,000 아니면 `canary` 실패.

### 조정주가
- **`pair_adjusted_cells(adj_rows, raw_close, start, supply)`**: 종목별 정렬, NULL·0 이하 조정가 행 제외, `t ≥ start` 인 이웃 쌍마다 `AdjCell`. 수급이 있고 flu > −100% 면 기준가 = close/(1+flu/1e4).
- **`raw_in_band(c, band)`**: 수급이 있으면 `1+flu/1e4 ∈ [0.7, 1.3]` 이고 `|기준가/전일 원 종가 − 1| ≤ 0.15`(전일이 2026-09-14~ 면 0.45). 없으면 원주가 비가 띠 안.
- **`_has_event(events, code, prev, day)`**: (prev, day] 에 이벤트.
- **`check_adjusted_vs_raw(first, last, cells, base_resets, *, dev_max, raw_band, min_pairs, strict)`**: 원주가 없음(폐지)·이벤트·띠 밖은 건너뜀, `|r_adj/r_raw − 1| > 0.2` 가 이음매. 대조 칸 < 300 → `sample` 실패(strict 무관). 이음매가 있으면 strict → `seam` 실패, 아니면 `warn`.
- **`check_adjusted_canaries(observed, *, strict)`**: 칸마다 행 없음 → 통과, `[lo, hi]` 안 → 통과(고쳐진 상태), 밖 → strict 면 `adjusted_canary` 실패.

### 주식수
- **`_shares_verdict(name, kind, problem, ok_detail, strict)`**: 문제 없음 → 통과, strict → 실패, 아니면 warn.
- **`check_shares_canaries(observed, *, strict)`**: 기대 주식수(있을 때)·처음 안 날(있을 때)이 정확히 같아야 한다.
- **`check_shares_missing(by_year, *, max_rate, strict)`**: 상장 종목 0 → 문제, 결측률 > 2% → 문제.

### 조회
- **`_as_date`·`_as_datetime`·`_ts`**: DB 값(date·datetime·문자열) 정규화, `'YYYY-MM-DD HH:MM:SS'` 문자열.
- **`trading_days(con, before, n)`**: `MAX(date) < cursor` 를 n번 — 오름차순.
- **`fetch_bar_counts(con, day)`**: 그날 `GROUP BY ts`.
- **`fetch_outside_codes(con, day, minutes)`**: 창 밖 분 시각 `IN (…)` 의 서로 다른 종목 수.
- **`session_result(con, day)`**: 위 둘 + `check_session`.
- **`fetch_regular_close(con, day, window)`**: 창 안 종목별 `MAX(ts)` 봉의 close.
- **`fetch_supply_rows(con, day)`**: kiwoom 수급 (code, close, flu_rt).
- **`fetch_canary_close(con)`**: 카나리아 close.
- **`adjusted_vs_raw_result(con, days)`**: 거래일 < 2 → `sample` 실패. 창 [days[0], days[-1]] 의 조정·원주가, (days[0], last] 이벤트, [days[1], last] 수급을 읽어 판정.
- **`fetch_adjusted_canaries(con)`**: 칸마다 t 포함 30일 안 최근 두 행 — 첫 행이 t 이고 둘 다 값이 있어야 `r_adj`.
- **`_has_table(con, table)`**: Postgres `to_regclass`, sqlite `sqlite_master`.
- **`fetch_shares_canaries(con)`**: 본표 (주식수, knowledge_date) + 옆 표 `first_public_date` 중 이른 날.
- **`fetch_shares_missing(con, first_year, last_year)`**: 해마다 `daily_bars` 그해 마지막 날 → 그날 `daily_bars ⋈ stocks` 종목 수와, 그해 주식수 행도 013 마커도 없는 수.

### 조립
- **`run_checks(con, asof)`**: §3. 거래일 < 2 → 결과 하나(`sample` 실패).
- **`main(argv)`**: §3. 결과 이름이 같으면(카나리아·이웃 날 세션) 첫 것만.

## 5. 불변식·규약

- **읽기 전용**: Postgres `set_session(readonly=True)`, 쓰는 쿼리 없음.
- **빈 표본 = 실패(§5)**: 분봉 0행, 항등식 짝 < 300, 조정 대조 칸 < 300, 거래일 < 2, 상장 종목 0 — 전부 실패.
- **재시도 0**: 같은 데이터면 같은 판정이라 재시도로 안 낫는다(CLAUDE.md §5, DAG 주석).
- **정의를 섞지 않는다**: 조정 대조는 통합 종가끼리(정규장 종가와 섞지 않음), 기준가 항등식은 정규장 정의.
- **DSN 비노출**: 명령줄 DSN 거부, 예외 메시지는 `mask_secrets` 후 첫 줄만.
- **시계**: `asof` 기본값을 KST 로 명시(C-01 의 UTC 함정을 이 파일은 피한다).
- **SQL 판과 쌍**: 호가단위·기준가 복원은 migration 031 과 같아야 한다(테스트가 상수·DDL 문자열을 대조).

## 6. 발견 사항

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| M-03 관련 | 해결된 쪽 | `main` | 이 파일은 DSN 을 env 로만 받는다 — AUDIT M-03 의 예외(모범) 사례. |
| C-01 관련 | 해결된 쪽 | `main` `asof` | `ZoneInfo("Asia/Seoul")` 로 오늘을 잡는다 — 컨테이너 UTC 함정 회피(주석에 이유). |
| Q-1 (신규) | Low | `main` `except Exception` | 접속 실패뿐 아니라 **검사 코드의 버그·SQL 오류·타임아웃**(예: 120s `statement_timeout`)까지 모두 `[FAIL:접속 실패]` exit 3 로 찍는다. 모듈 docstring 은 exit 3 을 "DB·환경변수 문제라 데이터와 무관" 이라 설명해, 운영자가 데이터 쪽을 안 보게 만든다. 접속(`storage.connect`·세션 설정)과 조회를 다른 `try` 로 나누고, 조회 실패는 별도 종류(예: `query`)로 찍는 편이 정확하다. |
| Q-2 (신규) | Info | `fetch_shares_missing` | 분모가 `stocks`(지금 상장 마스터)와의 조인이라 그 해엔 상장이었지만 지금은 폐지된 종목은 빠진다. 폐지 종목의 주식수 결측(DART `dart_shares` 기본 모드 몫)은 이 검사로 안 잡힌다 — 의도인지 문서에 없다. |
| Q-3 (신규) | Info | `fetch_bar_counts`·`fetch_outside_codes`·`fetch_regular_close` | `minute_bars.ts` 를 시간대 없는 `'YYYY-MM-DD HH:MM:SS'` 문자열과 비교한다. `ts` 가 `timestamptz` 면 세션 `TimeZone` 이 KST 여야 맞는다 — DDL 은 scalp-it 소유라 여기서 확인 불가(확인 필요). 지금 검사가 매일 통과하므로 운영 설정은 맞는 것으로 보인다. |
| Q-4 (신규) | Info | `trading_days` | 거래일 하나에 쿼리 하나(22회 + `--days` 면 N회 더). `SELECT DISTINCT date … ORDER BY date DESC LIMIT n` 한 번이면 된다. 평소 수 초라 성능 문제는 아니다. |
| Q-5 (신규) | Info | `main` | 커넥션을 닫지 않는다(프로세스 종료에 맡김). readonly 세션이라 해는 없다. |

## 7. 테스트 커버리지

`tests/test_data_checks.py`(741줄):

| 영역 | 테스트 |
|---|---|
| 세션 | `test_session_*`(정규·애프터마켓, 주입된 창 밖 봉, 프리마켓 신설, 떠돌이 봉, 문턱 매개변수, 종목 수 폴백, 애프터마켓 전 날짜, 개장 지연, 신년 개장, 빈 날), `test_close_bar_window_by_day_profile` |
| 호가·기준가 | `test_krx_tick*`, `test_tick_round_half_up_like_sql_numeric`, `test_base_close_*`(복원·격자 폴백·유일성·분할일), `test_derive_regular_close_src_cases` |
| SQL 쌍 | `test_migration_031_matches_python_constants`, `test_migration_031_drift_is_detected`, `test_init_timescale_has_migration_031_ddl_verbatim` |
| 항등식 | `test_identity_*`(통과·기준 변경·문턱 안·표본 부족·NULL 건너뜀) |
| 카나리아 | `test_canary`, `test_adjusted_canaries_expected_state`, `test_adjusted_strict_default_is_on_after_swing_it_fix` |
| 조정 대조 | `test_pair_adjusted_cells_uses_previous_row_and_supply_base`, `test_adjusted_vs_raw_*`(일치·이음매 strict/warn·하한가 지움·이벤트·원주가 없음·기준가 재설정·띠 밖·애프터마켓 등락률·표본 부족) |
| main(sqlite) | `test_main_*`(현재 형태 통과, 프리마켓 주입, 떠돌이 봉, 종목 수 문턱, T-1 세션, 기준 변경, 조정 카나리아, 카나리아 행 없음, 이음매 warn→fail, T 제외, 빈 조정·표본 부족, DSN 명령줄 거부, env DSN, DB 없음, 접속 실패 마스킹) |
| DAG 모양 | `test_daily_finalize_check_task_shape` |
| 주식수 | `test_shares_canaries_*`, `test_shares_canary_known_values_are_the_measured_ones`, `test_shares_canary_warns_before_backfill_and_fails_after`, `test_shares_missing_gate`, `test_shares_strict_after_backfill`, `test_shares_fetch_from_tables` |

빈 곳: Postgres 전용 경로(`set_session`·`statement_timeout`·`to_regclass`·`timestamptz` 비교 — sqlite 테스트로는 못 잡는다, CLAUDE.md §6),
조회 오류가 접속 실패로 찍히는 경로(Q-1), `--days > 1` 의 이름 중복 제거, `fetch_shares_missing` 의 그해 `daily_bars` 없음(→ (0, 0) → 실패) 사례.
