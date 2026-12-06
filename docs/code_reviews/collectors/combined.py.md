# `collectors/combined.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

종목마다 키움 **ka10081**(주식일봉차트, ~600봉)과 **ka10059**(투자자기관별종목별, ~100일)을 번갈아 불러 `daily_bars` 와 `supply_demand` 를
한 번의 스윕으로 채운다. 두 TR 은 레이트리밋 버킷이 따로라 두 수집기를 이어 도는 것(~90분)보다 절반 시간(~45분)에 끝난다.
일봉·수급의 **정기 수집 경로는 이 파일 하나**다(`daily_bars.py`·`supply_demand.py` 의 헬퍼를 빌려 쓴다).

| DAG(KST) | 태스크 | 인자 |
|---|---|---|
| `daily_collection` 평일 16:00 | `collect_both`(`collect_sector` 뒤) | `--market all --prod --rate 0.9 --daily-days 15 --sd-days 15` |
| `daily_finalize` 화~토 06:30 | `finalize_both`(`finalize_sector` 뒤) | `--market all --prod --rate 0.9 --daily-days 3 --sd-days 3` |
| `daily_collection_catchup` 평일 10:05 | 단일 태스크 | `--market all --prod --rate 0.9 --update`(창 인자 없음 → 기본 `--daily-days 0 --sd-days 100`) |

`daily_price_adjust` 의 센서 `wait_for_daily_bars` 가 `daily_collection.collect_both` 를 기다린다.

## 2. 인터페이스

### CLI

`kiwoom_cli.add_common_args` 의 공통 플래그(`--prod --market --limit --db --all-kinds --rate`, `kiwoom_cli.py.md` 참고) + 아래.

| 플래그 | 기본값 | 뜻 |
|---|---|---|
| `--sd-days` | 100 | 수급 저장 창(일). `date_days_ago` — **0 은 "오늘만"**(창 없음이 아니다) |
| `--daily-days` | 0 | 일봉 저장 창(일). `days_ago` — 0 은 응답 전량(~2.5년) |
| `--resume` | 꺼짐 | 일봉이 하나라도 있고 `sd_cutoff` 이후 수급이 있는 종목 건너뜀 |
| `--update` | 꺼짐 | 시장 최신 **완료** 거래일 기준으로 일봉·수급을 **각각** 최신이면 그 TR 을 건너뜀. help 문구 "(수급은 매번 재수집)" 은 낡았다 — 지금은 수급도 판정한다 |

### 함수

```python
_CHUNK_SIZE = 100
collect(api, con, stocks, *, sd_days=100, daily_days=0, resume=False, update=False, progress_every=50) -> dict[str, int]
main() -> int
```

`stats` 키: `done`·`skipped`·`failed`·`daily_rows`·`sd_rows`.

## 3. 데이터 흐름 명세

```
main
 ├ open_session → con, api(로그인)
 ├ build_universe → stocks(보통주, stocks 마스터 upsert)
 ├ print_banner
 └ collect
     base_dt      = time.strftime("%Y%m%d")         ← 컨테이너 UTC 날짜(AUDIT C-01)
     sd_cutoff    = date_days_ago(sd_days)           항상 날짜
     daily_cutoff = days_ago(daily_days)             0 → "" (창 없음)
     market_latest= update ? _market_latest_date(api, base_dt) : base_dt
                    (ka10081 005930 프로브 1회, 장중 오늘 봉 제외)
     update 면: daily_current_codes / sd_current_codes = codes_current_as_of(... >= market_latest)  (각 1쿼리)
     for stock:
        resume 검사(_has_any_rows + _has_recent_rows — 종목당 2쿼리)
        둘 다 최신 → skip
        ┌ 일봉 미최신: ka10081(stk_cd, base_dt, upd_stkpc_tp="1" 수정주가) 1페이지
        │   rows[stk_dt_pole_chart_qry] → dt 있음 ∧ dt ≥ daily_cutoff ∧ dt ≤ market_latest
        │   → daily_bars._row_to_record: (code, dt, |open|, |high|, |low|, |cur_prc|, trde_qty, trde_prica)
        │      단위: 가격 원, 거래량 주, 거래대금 백만원(키움 원값), 빈 값 → 0(to_int)
        └ 수급 미최신: ka10059(dt=base_dt, amt_qty_tp="2" 수량, trde_tp="0", unit_tp="1")
            → supply_demand.build_sd_records(code, resp, sd_cutoff) → rec[1] ≤ market_latest 만
               (code, dt, |cur_prc|, flu_rt(bp), acc_trde_qty, 투자자 11컬럼(주))
        done += 1   (응답 행이 0이어도 성공)
        예외: KiwoomAPIError → failed, "⚠️ code name: rc=… msg[:50]" / 그 외 → failed, "💥 …"
        done % 100 == 0 → flush(): upsert_daily_bars → commit, upsert_supply_demand → commit
        50종목마다 progress_line
     루프 끝 flush()
 ├ api.close(), con.close()
 ├ "✅ 완료: done= skip= fail= | 일봉 N행 수급 M행"
 └ 종료코드: attempted = done+failed; attempted>0 ∧ failed/attempted > 0.2 → "❌ 실패율 …" 1, 아니면 0
```

저장 규약:
- `daily_bars`·`supply_demand` 모두 PK `(code, date)` `DO UPDATE`. `source` 는 컬럼 목록에 없어 새 행은 DDL 기본 `'kiwoom'`, 기존 행은 그대로.
- `market_latest` 상한: `--update` 가 아니면 `base_dt`(오늘). 16:00 런은 **그날 봉을 잠정치로 쓴다** — 2026-09-14~ 그날 고가·저가·종가·거래량은
  애프터마켓(16:00~20:00) 진행 중 값이고, `daily_finalize` 06:30 이 확정치로 덮는다(`CLAUDE.md` §3).
- 06:30 `daily_finalize` 는 UTC 로 전날이라 `base_dt` = KST 전 거래일 — 의도와 맞는다(우연히 안전, AUDIT C-01).

## 4. 함수별 상세

### `collect(...)`
- **창**: `sd_cutoff` 는 `date_days_ago`(0=오늘), `daily_cutoff` 는 `days_ago`(0=전량) — 두 규약을 일부러 다르게 쓴다(`storage.date_days_ago` docstring).
- **`--update` 판정**: 테이블별 `SELECT DISTINCT code … WHERE date >= market_latest` 한 번씩. 한쪽만 낡으면 그 TR 만 부른다. 프로브가 실패하면
  `market_latest = base_dt` 로 물러나 사실상 전 종목이 "낡음"(전량 재수집 — 의도된 안전 방향).
- **`--resume`**: 종목마다 쿼리 2개(N+1). DAG 는 쓰지 않는다.
- **버퍼·커밋**: `done` 이 100의 배수가 될 때 flush. `done` 은 실패에서 늘지 않으므로 실패가 이어지면 같은 배수에서 빈 flush 가 반복된다(무해).
  flush 는 종목별 `try` **밖**이라 DB 예외(예: L-01 의 `INTEGER` 넘침, 커넥션 끊김)는 100종목 청크를 버리고 런 전체를 죽인다(exit 1 — 실패는 드러난다).
- **부분 성공**: 일봉은 버퍼에 들어갔는데 수급 호출이 실패하면 그 종목은 `failed` 로 세지만 일봉 행은 저장된다.
- **빈 응답**: `return_code=0` 에 빈 리스트(폐지 코드·원천 장애)도 `done` 으로 센다 — 전 종목이 빈 응답이면 `done=N, 일봉 0행, 수급 0행`, exit 0(아래 신규).
- **부작용**: 키움 요청 최대 2×N(+프로브 1), DB 쓰기 ~N/100 × 2 커밋, stdout 진행 줄.

### `main()`
파서 구성 → 세션 → 유니버스 → 배너 → `collect` → 정리 → 요약 → 실패율 20% 가드. 유니버스가 비면 `attempted=0` 이라 가드를 건너뛰고 0(AUDIT H-02).
`api.close()`·`con.close()` 는 `collect` 가 예외를 내면 호출되지 않는다(프로세스 종료로 정리).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등(§3) | 지킨다 — PK upsert, 배치 중복 키는 `_upsert` 가 합친다 |
| 압축 30일 창(§3) | `daily_collection`(15일)·`daily_finalize`(3일)는 지킨다. **`daily_collection_catchup` 은 어긴다** — 창 인자가 없어 낡은 종목은 일봉 ~600봉(2.5년)·수급 100일을 압축 청크에 다시 쓴다(DAG docstring "깊은 구멍도 메운다" — 의도, 비용은 아래 신규) |
| NULL ≠ 0(§3) | 어긴다 — `to_int` 로 빈 값이 0(AUDIT M-05). 수급 `individual` 등 |
| 빈 응답 ≠ 성공(§5) | 부분적 — 실패율 가드는 있으나 0행·빈 유니버스는 통과(H-02, 아래 신규) |
| 키움 단일 세션(§4) | 프로세스당 로그인 1회. DAG 안에서 `sector_index >> combined` 직렬 |
| 진행 중 캔들 | `--update` 경로는 `_market_latest_date` 로 제외. 정규 16:00 런은 잠정치 저장(설계) |
| 시계 | `time.strftime`(UTC 컨테이너) — AUDIT C-01 |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 빈 유니버스면 `attempted == 0` 으로 가드를 건너뛰고 exit 0 | `combined.main` | AUDIT H-02(`build_universe` 쪽 수정) |
| High | 실패율 가드가 이 파일에만 있고 다른 네 스윕엔 없다 — 공통 헬퍼로 | `combined.main` | AUDIT H-01(같은 헬퍼로 교체 제안) |
| Low | `supply_demand` 투자자 컬럼 `INTEGER` + flush 가 `try` 밖 → 한 값 넘침이 100종목 청크를 죽인다 | `combined.collect.flush` | AUDIT L-01 |
| Low | `time.strftime`·`date_days_ago` 가 컨테이너 UTC — 지금 스케줄에선 우연히 맞다 | `combined.collect` | AUDIT C-01(관련 언급) |
| Medium | **신규** — 종목별 응답이 `return_code=0` 에 빈 리스트여도 `done` 으로 센다. 원천 장애·TR 응답 키 변경(`stk_dt_pole_chart_qry`·`stk_invsr_orgn`)이면 `done=2,6xx · 일봉 0행 · 수급 0행` 으로 exit 0 — 실패율 가드(H-01)도 빈 유니버스 가드(H-02)도 못 잡는 세 번째 형태(§5 "매일 rows=0 은 장애"). `daily_bars`·`short_credit`·`listed_shares`(이쪽은 0을 실패로 셈)·`sector_index` 도 같은 구조 | `combined.collect`·`main` | `done > 0 and daily_rows == 0 and sd_rows == 0` 이면 1(주말·휴일 수동 실행 예외는 `--update` 스킵으로 구분) |
| Low | **신규** — `daily_collection_catchup` 이 창 없이(`--daily-days 0`, `--sd-days 100`) 돌아 뒤처진 종목마다 압축 청크 범위(30일 밖)를 다시 쓴다. 16:00 런이 크게 실패한 다음 날엔 수백 종목 × 600행 재압축. 깊은 구멍 복구라는 의도는 맞지만 §3 창 규약과 충돌한다 | `dags/daily_collection_catchup.py` → `combined.collect` | 기본 `--daily-days 30 --sd-days 30` + 깊은 복구는 수동 플래그로 분리(DAG 인자 변경 — 스케줄·대상 축소는 아님) |
| Low | **신규** — `--update` help 가 "수급은 매번 재수집" 이라 적지만 코드는 수급도 `codes_current_as_of` 로 건너뛴다(docstring 과 DAG docstring 은 최신) | `combined.main` `--update` help | 문구 정정 |
| Low | **신규** — `--resume` 이 종목마다 쿼리 2개(N+1, 건당 수백 ms 실측 모양) — `--update` 쪽은 이미 집합 조회로 바꿨다 | `combined.collect` resume 분기 | 정기 경로 아님, 쓸 때 집합 조회로 |

## 7. 테스트 커버리지

- `tests/test_combined.py`(11건) — `_market_latest_date` 장중·장후·프로브 실패, `_latest_sd_date`, 양쪽 최신이면 API 0회, 수급만 낡으면 그 TR 만,
  진행 중 캔들이 `daily_bars` 에 안 들어감, 최신 판정이 종목당이 아니라 2쿼리, `--update` 가 오늘 수급 행을 안 씀. 모두 sqlite + 가짜 API.
- 빈틈: `main()` 종료코드(실패율 20% 경계, `attempted=0`), 청크 flush 경계(100의 배수), flush 중 DB 예외, `--resume`, 빈 응답 전 종목, 부분 성공
  (일봉 OK·수급 실패) — 테스트 없음. Postgres 전용 동작(date 타입·`ON CONFLICT`)은 sqlite 로 못 잡는다(§6).
