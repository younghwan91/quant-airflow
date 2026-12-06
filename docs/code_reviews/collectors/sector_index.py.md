# `collectors/sector_index.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

키움 **ka20003**(전업종지수)으로 업종 코드·이름 목록(~65개: KOSPI 31 + KOSDAQ 34)을 받고, 업종마다 **ka20006**(업종일봉차트, 한 페이지 ~600봉)으로
일봉을 받아 `sector_index` 에 쓴다. 종목이 아니라 업종을 돌아 `kiwoom_cli` 를 쓰지 않고 `main` 이 세션·배너를 직접 만든다.

| DAG(KST) | 태스크 | 인자 | 다음 태스크 |
|---|---|---|---|
| `daily_collection` 평일 16:00 | `collect_sector` | `--prod --days 10` | `>> collect_both`(combined) |
| `daily_finalize` 화~토 06:30 | `finalize_sector` | `--prod --days 3` | `>> finalize_both` |
| `weekly_history_backfill` 일 11:00 | `backfill_sector` | `--prod --days 0 --resume-depth 540` | `>> backfill_short_credit` |

직렬인 이유는 키움 단일 세션(§4). 헬스체크(`daily_health_check.sh`)가 `sector_index max(date)` 를 본다.

## 2. 인터페이스

### CLI

| 플래그 | 기본값 | 뜻 | DAG 값 |
|---|---|---|---|
| `--prod` | 꺼짐(모의) | 실서버 | 전부 `--prod` |
| `--days` | 0 | 저장 창(`days_ago`, 0=전량) | 10 / 3 / 0 |
| `--db` | sqlite 기본 경로 | DSN | `timescale_dsn()` |
| `--codes` | `""` | 쉼표 업종코드만. 목록에 없는 코드가 있으면 `SystemExit` | — |
| `--base-dt` | `""`(오늘) | 첫 페이지 기준일 | — |
| `--until` | `""` | 이 날짜까지 페이지를 거슬러 간다(2006~ 확장) | — |
| `--resume-depth` | 0(끔) | 이미 오늘-N달력일 이전까지 이력이 닿은 업종은 건너뜀(`codes_with_history_back_to`, 집합 1회 조회). 540 근거는 `SECTOR_RESUME_DEPTH_DAYS` 주석 | 주간만 540 |
| `--rate` | 0.9 | TR당 req/s | 기본 |

`--market`·`--limit`·`--all-kinds` 는 없다.

### 함수·상수

```python
_CHART_KEY = "inds_dt_pole_qry" ; _SCOPES = ("001", "101")
fetch_sector_list(api) -> list[dict]          # [{code, name}]
_row_to_record(code, name, row) -> tuple
codes_with_history_back_to(con, depth_cutoff) -> set[str]
collect(api, con, sectors, *, days=0, progress_every=10, base_dt="", until="", resume_depth=0) -> dict   # done·skipped·failed·rows
main() -> int
```

## 3. 데이터 흐름 명세

```
main: connect(db) → make_api(is_mock=not prod, rate_limit, max_retries=5) → 로그인
      fetch_sector_list: scope 001·101 마다 ka20003 all_industry_index(inds_cd) → resp["all_inds_idex"]
          → {stk_cd: stk_nm}  (뒤에 나온 같은 코드가 이름을 덮는다)
      --codes 필터(없는 코드면 SystemExit)
      배너 "🔌 서버 | 업종 N개 | 창" + "💾 mask_dsn(db)"
collect:
  start_dt = base_dt or time.strftime(오늘, 컨테이너 UTC)
  cutoff = days_ago(days)
  for sector:
     anchor = start_dt
     최대 60쪽:
        ka20006 industry_daily_chart(inds_cd, base_dt=anchor) → resp["inds_dt_pole_qry"] (dt 있는 행)
        records = dt ≥ cutoff ∧ dt ≥ until 인 행 →
          (code, name, dt, |open_pric|, |high_pric|, |low_pric|, |cur_prc|, trde_qty, trde_prica)
        upsert_sector_index → 커밋  (페이지마다)
        oldest = 페이지 최소 dt
        until 없음 ∨ oldest 없음 ∨ oldest ≤ until ∨ oldest ≥ anchor(진전 없음) → break
        anchor = oldest - 1일
     done += 1 / 예외 → failed ("⚠️ rc=" | "💥 타입")
     10업종마다 "[i/n] done= fail= | rows | 경과초"
main: "✅ 완료 …" → return 0 (항상)
```

- 저장: PK `(code, date)` `DO UPDATE` — `name` 도 매번 갱신(업종명 변경 시 과거 행까지 새 이름이 아니라, **다시 쓴 행만** 새 이름).
- 단위: 가격 필드는 키움 정수 그대로(`abs(to_int)`). 지수값이 소수 둘째 자리×100 정수로 오는지는 이 레포 문서에 없다(`docs/schema.md` "업종지수 OHLCV" 뿐 — 아래 신규).
  `trde_prica` 단위도 문서에 없다.
- 빈 값 → 0(`to_int`).

## 4. 함수별 상세

### `fetch_sector_list(api)`
`row["stk_cd"]`·`row["stk_nm"]` 를 인덱싱 — 키가 없으면 `KeyError` 로 런이 죽는다(exit 1, 드러나는 실패). **응답이 비면 `[]`** 를 돌려주고 `collect` 가
0업종을 돌아 exit 0(AUDIT H-02). `--codes` 를 주면 빈 목록이 "없는 업종코드" `SystemExit` 로 드러난다(정기 DAG 는 `--codes` 를 안 준다).

### `_row_to_record(code, name, row)`
가격 네 개 `abs`, 거래량·거래대금 `to_int`. `dt` 없으면 `""`(호출부가 미리 거른다).

### `collect(...)`
- `until` 이 없으면 업종당 1페이지(정기 경로). 있으면 `oldest - 1일` 로 거슬러 가며 `until` 에 닿거나 진전이 없을 때 멈춘다(60쪽 상한).
- 페이지마다 upsert·커밋 — 페이지 중간 예외면 앞 페이지는 이미 저장.
- `resume_depth` 가 있으면 `codes_with_history_back_to` 집합에 든 업종을 `skipped` 로 세고 요청 없이 넘어간다. 전부 건너뛴 런은 `sweep_exit_code` 가 정상(0)으로 본다.

### `main()`
업종 목록 → 필터 → 배너 → `collect` → `api.close()`·`con.close()` → 항상 0(AUDIT H-01).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK upsert — 지킨다 |
| 압축 30일 창 | 16:00(10일)·06:30(3일)은 지킨다. 일요일 `--days 0` 은 `--resume-depth 540` 으로 깊이가 모자란 업종만 쓴다(AUDIT M-06 고침) |
| 빈 응답 ≠ 성공 | 어긴다 — 빈 업종 목록·빈 일봉 응답 모두 exit 0(H-02, 아래 신규) |
| 키움 단일 세션 | 로그인 1회, DAG 안에서 combined/short_credit 앞에 직렬 |
| 시계 | `time.strftime` UTC — 06:30 KST 런은 UTC 로 전날이라 `base_dt` 가 KST 전 거래일(의도와 일치, AUDIT C-01 "우연히 안전") |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 업종 실패를 세기만 하고 exit 0 | `sector_index.main` | AUDIT H-01 |
| High | ka20003 빈 목록이면 0업종 성공 | `sector_index.fetch_sector_list` | AUDIT H-02 |
| Medium | 주간 `--days 0` 이 압축 청크 ~97% 를 매주 다시 쓴다 | `sector_index.collect` ← `weekly_history_backfill` | 고침(#60) — `--resume-depth 540`(달력일), 2026-12-07 실측상 65업종 전부 건너뜀 |
| Medium | **신규**(`combined.py.md` 와 같은 부류) — 업종별 일봉 응답이 빈 리스트여도 `done`. 전 업종 빈 응답이면 `done=65 rows=0` exit 0 | `sector_index.collect` | `done>0 and rows==0` 이면 1 |
| Low | **신규** — `sector_index` 의 가격 단위(지수 ×100 정수 여부)·`trde_prica` 단위가 `docs/schema.md` 에 없다. 이 수집기는 원값을 그대로 넣으므로 읽는 쪽이 단위를 추측해야 한다(`daily_bars.trade_value` 백만원 혼동 사고와 같은 부류) | `sector_index._row_to_record` ↔ `docs/schema.md` | 실측 한 줄로 단위를 문서에 |
| Low | **신규** — `name` 이 매 upsert 마다 갱신돼, 업종명이 바뀌면 최근 창(10일) 행만 새 이름이고 과거 행은 옛 이름으로 섞인다 | `sector_index.collect` → `upsert_sector_index` | 이름은 별도 마스터로 두거나 문서화 |

## 7. 테스트 커버리지

- `tests/test_sector_index_paging.py`(5건) — `until` 까지 거슬러 가는 페이지 루프, 기본은 오늘부터 1페이지, `--resume-depth` 깊은 업종 스킵·얕은 업종 수집·전부 스킵 exit 0·기본 꺼짐.
- 빈틈: `fetch_sector_list`(빈 응답·중복 코드), `--codes` 없는 코드 `SystemExit`, `cutoff` 필터, 진전 없음 중단, 60쪽 상한, `main` 종료코드 — 테스트 없음.
