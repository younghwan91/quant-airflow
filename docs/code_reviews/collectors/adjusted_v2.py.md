# `collectors/adjusted_v2.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

`daily_bars_adj_v2`(migration 029·030, 2007-11-22~ 확장 038) 를 **전 종목 재계산**한다. `daily_bars_adjusted`(swing-it `price_adjust` 가 ±30% 점프 탐지로
이어 붙인 수정주가)의 이음매·애프터마켓 오염 문제를 피하려고 두 원천을 직접 쓴다:

- 가격 = `daily_bars_raw`(무수정) × 누적계수. 계수 = 그날 **뒤에** 찍힌 `corporate_actions.upd_rt`(≠0)의 `1 + upd_rt/100` 곱 + 키움이 빠뜨린 이벤트 추정(`infer_events`).
- 2026-09-14~ OHLCV = `minute_bars`(scalp-it 소관) 09:00~15:32 집계(KRX 정규장). 분봉 기준이 어긋나거나 없으면 OHLCV NULL.
- 폐지 종목 = `daily_bars_delisted_naver`(네이버 수정가격) 그대로, `factor`·`raw_close` NULL.

**정기 DAG 가 부르지 않는다**(수동: `python -m collectors.adjusted_v2 --db <DSN>`). `docs/schema.md` "아직 매일 갱신하지 않는다". 읽는 쪽: swing-it(사전등록 87955ba 합격 검사 4종).

## 2. 인터페이스

### CLI

| 플래그 | 기본값 | 뜻 |
|---|---|---|
| `--db` | sqlite 기본 경로 | DSN — sqlite 면 `SystemExit("Postgres 전용")` |
| `--codes` | `""`(전 종목) | 쉼표 코드만 |
| `--table` | `daily_bars_adj_v2` | 쓸 테이블(검사용 별도 테이블). SQL 에 f-string 으로 들어간다 |

종료: 행이 0 이면 `SystemExit("0행 …")`(exit 1), 아니면 `main()` 이 `None` 반환 → exit 0.

### 함수·상수

```python
TABLE = "daily_bars_adj_v2" ; KRX_ONLY_FROM = date(2026, 9, 14) ; OPEN_TOL = 0.005
COLUMNS = [code, date, open, high, low, close, volume, trade_value, raw_close, factor, close_src, source]
MINUTE_DAILY_SQL: str
adjust(rows, events: dict[date, float]) -> list[tuple]
_mul(x, f) -> float | None
krx_patch(row, minute) -> tuple[tuple, str]
infer_events(rows, kiwoom_adj: dict[date, float], events) -> dict[date, float]
listing_start(raw_dates, ref_dates) -> date | None
build_code(code, rows, events, minutes, start=None) -> list[tuple]
delisted_rows(code, rows, minutes) -> list[tuple]
collect(con, codes=None, table=TABLE) -> dict    # listed·delisted·rows·inferred·pre_listing
main() -> None
```

## 3. 데이터 흐름 명세

```
collect(con):
  Postgres 아님 → SystemExit
  start  = min(date) FROM daily_bars_raw                   (전역 시작일, date)
  minutes= MINUTE_DAILY_SQL(ts >= 2026-09-14) → {(code, date): (open, high, low, close, volume, trade_value_원)}
           시가=첫 봉, 고가 max, 저가 min, 종가=09:00~15:32 마지막 봉, 거래량 합, 거래대금 합(원, float8)
           비면 SystemExit
  listed   = DISTINCT code FROM daily_bars_raw
  delisted = DISTINCT code FROM daily_bars_delisted_naver WHERE date >= start, listed 에 없는 것
  --codes 필터
  for code in listed + delisted:
    상장:
      rows       = daily_bars_raw (date, o, h, l, c, v, tv) 오름차순          원, 주, 백만원
      events     = corporate_actions upd_rt<>0 → {date: upd_rt%}
      kiwoom_adj = daily_bars close>0 → {date: close}  ∪ daily_bars_listed_naver(빈 날짜만)
      krx_start  = listing_start(raw 날짜, listed_naver 날짜)   (전역 start 와 분리 — §6 N-01 해결)
      inferred   = infer_events(krx_start 이후 rows, kiwoom_adj, events)
      recs       = build_code(code, rows, events ∪ inferred, minutes, krx_start)
    폐지:
      rows = daily_bars_delisted_naver WHERE code AND date >= start   (전역 start = min(daily_bars_raw.date))
      recs = delisted_rows(code, rows, minutes)
    _upsert(con, table, COLUMNS, recs)  → PK (code,date) DO UPDATE, 커밋(종목마다)
    200종목마다 진행 줄
행 형식: (code, date, o, h, l, c, volume, trade_value(백만원), raw_close(원), factor, close_src, source)
  close_src ∈ kiwoom_raw · minute_krx · halted · no_krx_source · minute_basis_mismatch · pre_listing · naver_adj
  source    ∈ kiwoom_raw · naver_adj
```

## 4. 함수별 상세

### `adjust(rows, events)`
최신→과거로 거꾸로 돌며 `ev[i][0] > d`(그날 **뒤** 이벤트)를 만날 때마다 `f *= 1 + upd_rt/100`. `step <= 0`(−100% 같은 깨진 값)은 **조용히 건너뛴다**(로그 없음).
가격 `_mul(x, f)`(소수 4자리 반올림), 거래량 `round(v / f)`(주식수 기준 맞춤), 거래대금은 그대로, `raw_close = c`(원주가), `factor = f`.
마지막 행 뒤의 이벤트도 곱해진다(이벤트일이 데이터 끝보다 뒤면 전 구간에 적용 — 의도와 맞다).

### `_mul(x, f)`
`None` 보존, `round(x*f, 4)`.

### `krx_patch(row, minute)`
1. 분봉 없음 ∧ 거래량 0 → 원래 행, `halted`.
2. 분봉 없음 → OHLCV·거래대금·`raw_close` NULL, `factor` 유지, `no_krx_source`.
3. `raw_open = o / f` 와 분봉 시가 차이 > 0.5%(또는 0/None) → NULL, `minute_basis_mismatch`(분봉이 수정주가로 소급된 경우).
4. 통과 → 분봉 OHLC × f, 거래량 `round(mv/f)`, 거래대금 `round(mtv/1e6)`(원 → 백만원), `raw_close = round(mc)`, `minute_krx`.
NULL ≠ 0 과 "틀린 값보다 없는 값" 을 지킨다. 거래량 0 이지만 분봉이 있는 날은 3·4 로 간다.

### `infer_events(rows, kiwoom_adj, events)`
연속한 두 날(둘 다 원주가 `c` 와 기준값 `b` 가 있을 때): 원주가 |log| > 0.4 ∧ 기준값 변화 ≤ 31% ∧ 비율 계단 |log(step)| > 0.1 이면
`upd_rt = (step-1)×100`. `events` 에 이미 있는 날은 건너뛴다. 한쪽 값이 빠진 날 다음 날은 비교하지 않는다(`prev=None`).

### `listing_start(raw_dates, ref_dates)`
네이버 기준 첫날이 키움 원주가 첫날보다 7일 넘게 늦으면 그 날(KRX 상장일). 아니면 `None`.

### `build_code(code, rows, events, minutes, start=None)`
`start` 앞 행은 OHLCV NULL·`pre_listing` 으로 남기고(지우지 않는다), 나머지는 `adjust` → `KRX_ONLY_FROM` 이후 `krx_patch`.

### `delisted_rows(code, rows, minutes)`
계수 1.0 으로 `krx_patch` 를 지나게 한 뒤 `raw_close`·`factor` 를 NULL 로 바꿔 넣는다. `close_src` 기본 `naver_adj`.

### `collect(con, codes=None, table=TABLE)`
- 시작 때 `minutes` 전체(09-14~ 모든 종목-일)를 메모리에 올린다 — 날마다 ~2,600행씩 커진다.
- 종목마다 쿼리 3~4개 + upsert 1회(커밋). 실패 격리가 없다 — 한 종목의 예외(예: `math.log` 에 음수)는 런 전체를 멈춘다(앞 종목은 커밋됨).
- **upsert 전용 재계산**: 새 계산에서 사라진 `(code, date)` 행(예: 원천 행 삭제, 규칙 변경)은 남는다 — "전 종목 재계산" 이지만 고아 행은 지워지지 않는다.

### `main()`
`connect` → `collect` → `✅ 완료` → 0행이면 `SystemExit`.

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 틀린 값보다 없는 값(§3) | 지킨다 — 분봉 기준 불일치·부재·장외 시세는 NULL + `close_src` 로 이유 |
| NULL ≠ 0 | 지킨다(입력 NULL 보존). `step <= 0` 이벤트는 무시(로그 없음) |
| 단위 | 거래대금 원 → 백만원 변환을 `krx_patch` 에서 명시(1e6 배 사고 방지). 가격 원, 거래량 주(계수로 나눔) |
| 멱등 | PK upsert — 같은 입력이면 같은 결과. 고아 행은 남는다 |
| 압축 30일 창 | 전 이력을 다시 쓴다. 029 DDL 에 압축 정책이 없어 현재는 무관(정책을 붙이면 매 재계산이 전 청크 재압축) |
| Postgres 전용 | 명시적으로 거부 — 지킨다 |
| 빈 결과 ≠ 성공 | 전체 0행만 잡는다. 폐지 종목 0행은 못 잡는다(아래) |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | **해결**(N-01, 지역 변수 `krx_start` 로 분리 + `collect` 가짜 연결 테스트) — `collect` 가 전역 시작일 변수 `start`(`min(date) FROM daily_bars_raw`)를 상장 종목 루프 안에서 `start = listing_start(...)` 로 **덮어쓴다**. 폐지 종목 쿼리 `… WHERE code = %s AND date >= %s` 는 루프 뒤의 `start` — 즉 **마지막 상장 종목의 `listing_start`** 를 쓴다. 대부분 `None` 이라 `date >= NULL` → 0행 → 전 폐지 종목이 조용히 빠진다(`stats["delisted"]` 는 여전히 센다). 마지막 상장 종목에 장외 시세가 있으면 그 상장일로 잘못 자른다. `--codes` 로 폐지 코드만 주면(상장 루프가 비어) 증상이 없어 테스트·부분 재계산에선 안 보인다. 생존편향을 막으려고 넣은 폐지 행이 전체 재계산(`--table` 새 테이블 검사 포함)에서 사라진다 | `adjusted_v2.collect` 의 `start` 재할당 | 변수 분리(`first_raw = …`, `pre = listing_start(...)`). 읽기 전용 확인: `SELECT count(*) FROM daily_bars_adj_v2 WHERE source='naver_adj'` 가 038 확장 뒤 재계산 전후로 줄었는지 |
| Medium | **신규** — 종목별 예외 격리가 없다. 한 종목의 예외(예: 그날 분봉 `volume` 이 전부 NULL 이면 `sum(volume)` 이 NULL 이라 `krx_patch` 의 `round(mv / f)` 가 `TypeError`, 또는 DB 일시 오류)가 수천 종목 재계산을 중간에 멈춘다. 앞 종목은 커밋돼 테이블이 "반은 새 규칙, 반은 옛 규칙" 이 된다 | `adjusted_v2.collect` | 종목별 `try` + 실패 목록 + 실패가 있으면 exit 1 |
| Low | **신규** — upsert 전용이라 재계산에서 사라진 `(code, date)` 고아 행이 남는다. "전 종목 재계산" 의 의미가 "덮어쓰기" 로 한정된다 | `adjusted_v2.collect` | 종목 단위 `DELETE … WHERE code=%s` + insert 를 한 트랜잭션으로(§1 대량 DELETE 승인 대상인지 먼저 확인) |
| Low | **신규**(확인 필요) — `MINUTE_DAILY_SQL` 의 `ts::date`·`ts::time BETWEEN '09:00' AND '15:32'` 는 `minute_bars.ts` 가 `timestamptz` 면 **세션 TimeZone** 에 따라 결과가 바뀐다(UTC 세션이면 18:00~00:32 KST 창). 실측 99.7% 일치로 보아 지금은 맞게 돌지만(`ts` 가 KST 무타임존이거나 DB TimeZone 이 KST), 이 가정이 코드에 없다. DDL 은 scalp-it 소관 | `adjusted_v2.MINUTE_DAILY_SQL` | `ts AT TIME ZONE 'Asia/Seoul'` 명시 또는 가정을 주석으로 |
| Low | **신규** — `adjust` 가 `upd_rt` 로 `step <= 0` 인 이벤트를 로그 없이 버린다 — 원천 오류가 조용히 사라진다(`infer_events` 는 추정 이벤트를 출력하는데 대칭이 아니다) | `adjusted_v2.adjust` | 버린 이벤트를 stdout 에 |
| Low | **신규** — `minutes` 를 09-14 이후 전부 메모리에 올린다. 날마다 커지므로 매일 갱신으로 바꾸면 비용이 선형으로 는다 | `adjusted_v2.collect` | 종목별 조회 또는 날짜 창 |

## 7. 테스트 커버리지

- `tests/test_adjusted_v2.py`(12건) — `adjust` 이벤트 앞만 곱함·누적·깨진 비율 건너뜀, `krx_patch` 분봉 사용·NULL·거래정지, `build_code` 09-14 경계·장외 시세,
  `delisted_rows`, `infer_events` 계단 탐지·이음매 무시, `listing_start` 7일 기준. 전부 순수 함수.
- `tests/test_listed_naver_ref.py` — 기준 테이블 쪽.
- `test_collect_delisted_query_uses_global_start_after_listed_loop` — `fetchone`·`fetchall`·`_upsert` 를 가짜로 바꿔 "상장 1(장외 시세 없음) + 폐지 1" 로 `collect` 를 돌리고, 폐지 쿼리가 전역 `start` 를 받아 폐지 행이 나오는지 본다(N-01 재발 방지).
- 빈틈: `MINUTE_DAILY_SQL` 집계(Postgres 전용), 예외 격리 — 테스트 없음.
