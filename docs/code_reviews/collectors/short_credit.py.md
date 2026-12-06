# `collectors/short_credit.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

종목마다 키움 **ka10014**(공매도추이)와 **ka10013**(신용매매동향)을 번갈아 불러 `short_selling`·`credit_balance` 를 채운다. 두 TR 은 레이트리밋 버킷이 따로라 한 루프로 ~45분.
거래소가 T+1 이후에 확정 공시하므로 **오늘 날짜 행은 저장하지 않는다**(`_is_settled`). `_build_ss_records`·`_build_cb_records` 는 `flow_history`(2016~ 백필)도 쓴다.

| DAG(KST) | 태스크 | 인자 |
|---|---|---|
| `daily_short_credit` 화~토 10:00 | 단일 | `--market all --prod --days 10` |
| `weekly_history_backfill` 일 11:00 | `backfill_short_credit`(`backfill_sector` 뒤) | `--market all --prod --days 800 --resume-depth 330` |

헬스체크가 `short_selling`·`credit_balance` `max(date)` 를 본다(반쪽 실패는 못 본다 — AUDIT H-01 의 12-04 공매도 59행 사례).

## 2. 인터페이스

### CLI

공통 플래그(`kiwoom_cli.py.md`) + 아래.

| 플래그 | 기본값 | 뜻 | DAG 값 |
|---|---|---|---|
| `--days` | 100 | 받아서 **쓰는** 창, `date_days_ago`(0=오늘). ka10014 `strt_dt` 로도 나간다 | 10 / 800 |
| `--resume` | 꺼짐 | `cutoff` 이후 공매도 행이 있는 종목 건너뜀 | — |
| `--resume-depth` | 0(끔) | 공매도 이력이 이미 `오늘-N일` **이전**까지 닿은 종목 건너뜀(주간 깊이 백필) | 330 |

### 함수

```python
codes_with_history_back_to(con, depth_cutoff) -> set[str]   # short_selling 의 date <= depth_cutoff 인 코드
codes_with_rows_since(con, cutoff) -> set[str]               # short_selling 의 date >= cutoff 인 코드
_is_settled(dt, today) -> bool                               # dt 비어 있지 않고 dt < today
_build_ss_records(code, resp, cutoff, today) -> list[tuple]
_build_cb_records(code, resp, cutoff, today) -> list[tuple]
_CHUNK_SIZE = 100
collect(api, con, stocks, *, days=100, resume=False, resume_depth=0, progress_every=50) -> dict
main() -> int
```

## 3. 데이터 흐름 명세

```
collect:
  today = time.strftime(UTC)       ← 10:00·11:00 KST 는 UTC 01:00·02:00 — 날짜 같음
  cutoff = date_days_ago(days) = start_dt
  depth_cutoff = days_ago(resume_depth)   0 → "" (판정 끔)
  resume_codes = resume ? codes_with_rows_since(cutoff) : ∅            (1쿼리)
  deep_codes   = depth_cutoff ? codes_with_history_back_to(...) : ∅   (1쿼리)
  for stock:
    code ∈ resume_codes ∪ deep_codes → skip
    ka10014 short_selling_trend(stk_cd, tm_tp="1", strt_dt=cutoff, end_dt=today) → resp["shrts_trnsn"]
       dt ≥ cutoff ∧ dt < today →
       (code, dt, |close_pric| 원, trde_qty 주, shrts_qty 주, ovr_shrts_qty 주(잔고),
        trde_wght % (float), shrts_avg_pric 원, shrts_trde_prica(단위 문서 없음))
    ka10013 credit_trading_trend(stk_cd, dt="0"(최근 100행), qry_tp="1" 주식신용) → resp["crd_trde_trend"]
       dt ≥ cutoff ∧ dt < today →
       (code, dt, |cur_prc| 원, new 주, rpya 주, remn 주(잔고), amt(금액, 단위 문서 없음), remn_rt %, shr_rt %)
    done += 1 / KiwoomAPIError·Exception → failed
    done % 100 == 0 → flush: upsert_short_selling → 커밋, upsert_credit_balance → 커밋
  끝 flush
main: "✅ 완료 …" → return 0 (항상)
```

- 저장: 두 테이블 모두 PK `(code, date)` `DO UPDATE`. 매일 `--days 10` 창이 앞선 9일을 다시 덮어 정정이 반영된다.
- 빈 값 → 0(`to_int`/`to_float`) — 신용잔고 0 은 "잔고 없음" 과 "모름" 을 구분하지 못한다(AUDIT M-05). 오늘 날짜 스텁(전부 0, 장중 가격)은 `_is_settled` 가 막는다.

## 4. 함수별 상세

### `codes_with_history_back_to(con, depth_cutoff)`
`SELECT DISTINCT code FROM short_selling WHERE date<=?` 한 번. 오래된 청크를 훑지만 종목별 EXISTS(건당 ~845ms × 2,545) 보다 싸다. **공매도만** 보고 신용 깊이는 보지 않는다 — 깊은 종목은 신용도 함께 건너뛴다.

### `codes_with_rows_since(con, cutoff)`
`--resume` 의 집합 판정(공매도 기준).

### `_is_settled(dt, today)`
빈 `dt` 는 False. 문자열 비교. `today` 가 UTC 날짜라 00:00~09:00 KST 수동 실행이면 `today` 가 KST 어제가 되어 어제 행까지 거부한다 — 보수적인 방향이라 해는 없다.

### `_build_ss_records` / `_build_cb_records`
`dt < cutoff` 또는 미확정이면 버림. 가격만 `abs`. 비율은 `to_float`, 나머지 `to_int`. `flow_history` 는 `cutoff` 자리에 창 시작일(`lo`)·`since` 를 넘긴다.

### `collect(...)`
- 스킵 판정은 루프 전 집합 두 개. 깊은 종목은 `continue` 로 flush 검사도 건너뛴다.
- flush 조건 `done % 100 == 0` — 주간 백필처럼 대상이 100개 미만(실측 얕은 종목 82개)이면 **끝까지 한 번도 flush 하지 않고** 마지막에 한 번 쓴다.
  그동안 시작 때 SELECT 로 열린 트랜잭션이 idle 로 남는다(수 분, `storage.py.md` 의 idle-in-transaction 항목).
- flush 는 종목별 `try` 밖 — DB 예외는 런을 죽인다(exit 1).
- ka10013 은 `dt="0"` 이라 항상 최근 100행만 온다 — `--days 800` 이어도 신용은 100거래일까지만.

### `main()`
항상 0(AUDIT H-01).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK upsert — 지킨다 |
| 미확정 세션 저장 금지 | `_is_settled` 로 지킨다(두 TR 모두) |
| 압축 30일 창 | 매일 10일 — 지킨다. 주간 `--days 800` 은 얕은 종목만이지만 그 종목들은 ~336일치를 압축 청크에 다시 쓴다(설계) |
| NULL ≠ 0 | 어긴다 — AUDIT M-05 |
| 빈 응답 ≠ 성공 | 어긴다 — 아래 |
| 키움 단일 세션 | 로그인 1회. 10:00(이 DAG)/10:05(catchup)/10:10(화, listed_shares) 5분 간격이 "동시 로그인" 가드. 실행 구간은 겹치고, 그 사이는 kiwoom-client 의 요청당 1회 토큰 재발급에 기댄다(§6) |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 전종목 실패여도 exit 0 — 12-04 공매도 59행 같은 반쪽 실패를 못 잡는다 | `short_credit.main` | AUDIT H-01 |
| High | 빈 유니버스 성공 | `kiwoom_cli.build_universe` 경유 | AUDIT H-02 |
| Medium | 공매도·신용 필드 빈 값이 0 | `_build_ss_records`·`_build_cb_records` | AUDIT M-05 |
| Low | **신규**(확인 필요) — 화~금 10:00 런(~45분)은 10:05 `daily_collection_catchup`(평일)·화 10:10 `weekly_listed_shares` 와 **실행 구간이 겹친다**. DAG docstring 은 "로그인이 같은 순간에 겹칠 때" 만 위험하다고 보고 5분 간격을 가드로 둔다. 겹친 구간에서 버티는 근거는 kiwoom-client `request()` 가 `return_code 3`(8005 포함)에 토큰을 **요청당 1회** 재발급하는 동작이다 — 세 프로세스가 서로의 토큰을 번갈아 무효화하는 핑퐁이 되고, 한 요청 안에서 두 번 무효화되면 그 종목은 `KiwoomTokenError` 로 `failed`(exit 0, H-01). 12-04 공매도 59행 반쪽 실패의 원인 후보 | `dags/daily_short_credit.py`·`daily_collection_catchup.py`·`weekly_listed_shares.py`, kiwoom-client `base.request` 토큰 재발급 | 읽기 전용 확인: 10:05 이후 태스크 로그의 `rc=3`·`8005` 줄 수. 대책은 센서 직렬화(§4) — 스케줄 변경이면 §1 승인 |
| Low | **신규** — 깊이 스킵이 공매도 이력만 본다. 신규 상장(330일 미만) 종목은 영원히 "얕음" 이라 매주 ~336일치 공매도·100일치 신용을 압축 청크에 다시 쓴다 | `codes_with_history_back_to` | 상장일 기준으로 "닿을 수 있는 깊이" 를 판정하거나 `backfill_markers` 로 "끝까지 받았다" 표시 |
| Low | **신규** — 주간 백필에서 대상이 100개 미만이면 flush 가 루프 끝까지 미뤄진다 — 크래시 시 그 주 전량 손실, 그 사이 읽기 트랜잭션 idle | `short_credit.collect` flush 조건 | `len(ss_buffer) >= N` 기준으로(listed_shares 방식) |
| Low | **신규** — `shrts_trde_prica`(→`short_value`)·`amt`(→`balance_amt`) 단위가 문서에 없다(원/천원/백만원) | `_build_ss_records`·`_build_cb_records` ↔ `docs/schema.md` | 실측 한 줄로 문서화 |

## 7. 테스트 커버리지

- `tests/test_short_credit_resume.py`(8건) — 깊이 판정 vs 최근 판정, 깊은 종목 스킵·얕은 종목 수집, 깊이 스킵 기본 꺼짐, 오늘 신용·공매도 행 거부,
  확정 창 무영향, `cutoff` 하한 유지.
- `tests/test_flow_history.py` 가 두 빌더를 간접으로.
- 빈틈: flush 경계, `main` 종료코드, 실패 누적, 빈 응답, `--resume` — 테스트 없음.
