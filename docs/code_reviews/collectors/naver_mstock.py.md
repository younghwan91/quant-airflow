# collectors/naver_mstock.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 네이버 모바일 증권 JSON API(`m.stock.naver.com/api`, 무로그인)에서 세 가지를 받는다(migration 032).
  - `trend` — 2008-01~ 일별 외국인 보유율·외국인/기관/개인 순매수(주)·원 종가·거래량 → `naver_investor_trend`(백필 전용).
  - `research` — 종목별 증권사 리포트 목록 + 상세(의견·목표가) → `naver_research_reports`(백필).
  - `research-daily` — 전 종목 리포트 목록을 최근 `--days` 일치만 넘겨 증분 → `naver_research_reports`.
- **호출자**: `dags/daily_naver_research.py`(매일 05:40 KST) `research-daily --days 10`. `trend`·`research` 는 수동 백필.
- **운영 상태**: `research-daily` 가동 중. 옛 `frgn.naver` 는 2026 개편으로 사라졌다(2026-10-13 실측) — 이 모듈이 대체 원천이다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `kind`(위치) | — | `trend` \| `research` \| `research-daily` | `research-daily` |
| `--db` | `str(default_db_path())` | DSN/sqlite | `timescale_dsn()` |
| `--codes` | `""` | 쉼표 코드. 비면 `universe(con)` | — |
| `--refetch` | off | 마커 무시 | — |
| `--sleep` | `0.2` | 요청 사이 대기(초) | — |
| `--days` | `10` | research-daily: 최근 며칠 | `10` |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `BASE`, `UA`, `SINCE`(`2008-01-01`), `PAGE`(60) | 상수 |
| `CHECKED_TREND`, `CHECKED_RESEARCH` | `"naver_trend_2008"`, `"naver_research"` — **storage 의 `CHECKED_*` 목록 밖에서 정의** |
| `TREND_COLUMNS`, `RESEARCH_COLUMNS` | 적재 컬럼 순서 |
| `get_json` | `(path, *, retries=3, timeout=20) -> Any` |
| `_num` | `(s) -> int \| None` |
| `_pct` | `(s) -> float \| None` |
| `parse_trend` | `(items, code) -> list[tuple]` |
| `fetch_trend` | `(code, *, since=SINCE, get=get_json, sleep=0.2, max_calls=120) -> list[tuple]` |
| `parse_research` | `(item, detail \| None) -> tuple` |
| `fetch_research` | `(code, known, *, since=SINCE, get=get_json, sleep=0.2, max_pages=50) -> list[tuple]` |
| `fetch_recent_research` | `(known, since, *, get=get_json, sleep=0.2, max_pages=30) -> (list[tuple], int, int)` — 셋째는 상세 일시 실패 건수 |
| `run_daily` | `(con, *, days=10, sleep=0.2, get=get_json) -> dict` |
| `universe` | `(con) -> list[str]` |
| `run` | `(con, kind, codes, *, refetch=False, sleep=0.2) -> dict` |
| `main` | `() -> None` |

## 3. 데이터 흐름 명세

### trend
1. **대상**: `stocks` ∪ `daily_bars_delisted_naver` 코드(6자리 숫자) − `backfill_markers(naver_trend_2008)`.
2. **입력**: `GET /api/stock/{code}/trend?pageSize=60[&bizdate=YYYYMMDD]` — bizdate **이전** 60거래일(61 이상은 400). 최신부터 거슬러 최대 120회, 호출 사이 `sleep`.
3. **파싱·변환**: `bizdate` 8자리·`closePrice > 0` 행만. `_num`: 쉼표·`+` 제거, `''`/`'-'`/None → None(옛 구간 개인 `'-'` = 모름). `_pct`: `%`·쉼표 제거 float.
   종가·거래량은 원 가격. 순매수는 네이버 정의(합 0 맞춤 — 키움 `foreign_` 과 다르다). `source='naver_mstock'`.
4. **중단**: 응답이 비었거나, 가장 오래된 bizdate ≤ `since`, 또는 60건 미만, 또는 oldest 가 직전 bizdate 와 같음(진전 없음).
5. **저장**: `_upsert(naver_investor_trend, TREND_COLUMNS)` 기본 `pk=(code, date)` DO UPDATE. 종목마다 `mark_checked(naver_trend_2008)`(자료 유무 무관).

### research(백필)
1. **대상**: 위와 같은 유니버스 − `backfill_markers(naver_research)`. `known` = 이미 있는 `research_id` 전부.
2. **입력**: `GET /api/research/stock/{code}?pageSize=100&page=N`(최대 50쪽), 새 리포트마다 상세 `GET /api/research/stock/{code}/{researchId}`.
3. **파싱**: `parse_research` — `research_id`(int), `itemCode`·`itemName`·`brokerName`·`writeDate`(날짜만)·`title`·`category`, 상세 `researchContent` 의
   `opinion`(빈 문자열 → None)·`goalPrice`(`_num`)·`priceAtWriteDate`(`_num`)·`attachUrl`. `prev_goal_price` 는 항상 None(원천 `prevGoalPrice` = 작성일 전 거래일 종가, 035).
4. **중단**: 빈 목록, 100건 미만, 또는 페이지 최소 `writeDate < since`.
5. **저장**: `_upsert(naver_research_reports, RESEARCH_COLUMNS, pk=(research_id,))` DO UPDATE. 종목마다 마커.

### research-daily
1. `since = date.today() - days`(UTC 날짜), `known` = `write_date >= since` 인 `research_id`.
2. `GET /api/research/company?pageSize=100&page=N`(최대 30쪽) — 최신순 전 종목 목록. `itemCode` 6자리 숫자·`writeDate >= since`·미지(known 아님)만 상세 조회.
3. 목록 총건수 `listed == 0` 이면 `SystemExit`(원천 장애). 아니면 upsert 후 `{"listed","new","rows","since","transient"}` — 상세 일시 실패 비율 > 20% 면 저장 뒤 `SystemExit`.

### 출력
- `trend`/`research`: 50종목마다 `[i/N] {stats} 경과 ETA 시각`, 끝에 `✅ 완료: {stats}`, `codes > 0 and rows == 0` 이면 `SystemExit`(exit 1).
- `research-daily`: `✅ 완료: {...}`. `main` 은 `None` 을 돌려주고 `if __name__` 이 `main()` 만 부른다 — 정상 exit 0, `SystemExit` 이면 1.

## 4. 함수별 상세

### `get_json(path, *, retries, timeout)`
- **408·429 밖의 4xx 는 즉시 None**(재시도 안 함 — "요청이 틀렸다"). 5xx·`URLError`·타임아웃·`OSError`·`JSONDecodeError` 는 2·4초 백오프 재시도 후 예외.
- 408·429 는 5xx 와 같이 재시도하고, 마지막 시도까지 일시 실패면 `NaverTransientError`(원래 예외는 `__cause__`). 그 밖의 4xx 만 None(자료 없음)(§6 M-02, 이슈 #57).

### `_num(s)` / `_pct(s)`
- `_num`: NULL ≠ 0 을 지킨다(`'-'` → None). `_pct`: `str(s or "")` 라 숫자 `0` 이 `""` 가 되어 **None** 이 된다(보유율 0% 가 모름으로 바뀜, §6).

### `parse_trend(items, code)`
- 위 trend 3단계. `items or []` 로 None 방어.

### `fetch_trend(code, ...)`
- 위 trend 2·4단계. `get` 이 None(4xx)을 주면 중단 — 그때까지 받은 구간만 반환.
- `oldest = min(bizdate or "99999999")` — bizdate 없는 행은 무시되는 효과.

### `parse_research(item, detail)`
- `int(item["researchId"])` — 키가 없으면 `KeyError` 로 전체 실행이 죽는다. `detail` 이 None(4xx)이면 의견·목표가·작성일 종가·첨부가 전부 None 인 행이 된다.

### `fetch_research(code, known, ...)` / `fetch_recent_research(known, since, ...)`
- 목록을 넘기며 `known` 에 없는 것만 상세. 상세가 None 이어도 행을 만든다(§6 M-02). `writeDate` 는 `YYYY-MM-DD` 문자열 비교(테스트 픽스처 형식).

### `run_daily(con, *, days, sleep, get)`
- 위 research-daily. 목록이 비면 예외 — §5 가드 있음. 새 리포트 0건(휴일)은 정상.
- `since` 가 UTC 날짜라 05:40 KST(= 전날 20:40 UTC) 실행은 창이 하루 넓다(해 없음).

### `universe(con)`
- `stocks` + `daily_bars_delisted_naver` DISTINCT, 6자리 숫자만, 정렬.

### `run(con, kind, codes, *, refetch, sleep)`
- 마커로 `todo` 를 거르고 종목마다 fetch → upsert → **매 종목 `mark_checked`**(빈 결과도). `stats["empty"] += not recs`.
- `known` 은 research 모드에서 전체 `research_id` 를 메모리에 올리고, 받은 것으로 갱신.

### `main()`
- `connect(a.db)` 후 분기. `con.close()` 를 부르지 않는다(프로세스 종료로 정리).

## 5. 불변식·규약

- **멱등**: trend `(code, date)`, research `(research_id)` upsert + 마커.
- **NULL ≠ 0**: `_num` 은 지킨다. `_pct` 는 0 을 None 으로 바꾼다(위반).
- **point-in-time**: 리포트는 게시 **시각이 없다** — `write_date` 는 날짜뿐이라 as-of 는 다음 거래일. `research_id` 순서는 발간 시각이 아니다(docs/schema.md).
- **마커 의미**: `naver_trend_2008`·`naver_research` = "이 코드를 조회했다(자료 유무 무관)" — 일시 실패도 포함된다(§6).
- **빈 응답(§5)**: research-daily 는 목록 0건 가드, 백필은 전체 0행 가드.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | 429 를 "자료 없음" 으로 보고 영구 저장 — 상세가 429 면 목표가·의견 NULL 행이 저장되고 다음 실행은 `known` 이라 다시 안 받는다. 백필은 `mark_checked` 로 종목을 영구 스킵 | `get_json` 의 `if 400 <= e.code < 500: return None`; `fetch_research`·`fetch_recent_research` 가 `detail` None 이어도 `parse_research` | **AUDIT M-02 수정**(이슈 #57): 408·429·5xx·네트워크는 재시도 뒤 `NaverTransientError` — research-daily 는 그 상세를 저장하지 않고(다음 실행이 다시 받음), 백필은 그 종목을 마커 없이 건너뛴다. 일시 실패 비율 > 20% 면 exit 1(`check_transient`). 진짜 404 는 여전히 None |
| Medium | 같은 원인으로 `trend` 백필이 **부분 이력**으로 굳는다 — 중간 페이지가 4xx(429)면 `fetch_trend` 가 그때까지만 반환하고 `run` 이 종목에 마커를 찍는다 | `fetch_trend` 의 `if not items: break`, `run` 의 무조건 `mark_checked` | **신규**(M-02 의 trend 쪽 결과). 일시 실패 쪽은 이슈 #57 로 수정(`fetch_trend` 가 예외를 올려 마커가 안 찍힌다). 404 로 중간에 끊긴 경우는 여전히 마커가 찍힌다 |
| Low | `_pct` 가 숫자 `0`(또는 `0.0`)을 None 으로 바꾼다 — 외국인 보유율 0% 가 "모름" 이 된다 | `str(s or "")` — `s` 가 falsy 숫자면 `""` | **신규**. 원천이 문자열(`"0.00%"`)로 주면 영향 없음 — 운영 확인 남음: `SELECT count(*) FROM naver_investor_trend WHERE foreign_hold_ratio IS NULL` 중 개인 등 다른 값은 있는 행. 같은 결함이 `storage.to_float_or_none` 에도 있다(AUDIT L-03) |
| Low | 백필 `research` 를 `--codes` 로 돌렸는데 새 리포트가 하나도 없으면 `rows == 0` 이라 `SystemExit` — 정상 상황을 장애로 보고 | `main` 의 `if stats["codes"] and stats["rows"] == 0` | 신규(오경보). research 모드는 `listed`(목록 건수) 기준으로 가드해야 한다 |
| Low | `parse_research` 의 `int(item["researchId"])` 가 키 누락 시 `KeyError` 로 전체 실행 중단 | `parse_research` | 신규. 원천 형식 변경 시 시끄럽게 죽는 쪽이라 §5 관점에선 허용 |
| Info | 마커 문자열 `naver_trend_2008`·`naver_research` 가 `storage.CHECKED_*` 상수 목록 밖에 있다 — storage docstring 의 "새 소스는 여기에 문자열 하나" 규약과 어긋남 | `CHECKED_TREND`·`CHECKED_RESEARCH` | 신규(정리). |

## 7. 테스트 커버리지

`tests/test_naver_mstock.py`(8건): `parse_trend` 의 NULL 유지·종가 없는 행 제거, `fetch_trend` bizdate 역행·짧은/빈 페이지 중단,
`fetch_research` known 스킵·목표가, `run` 마커·재개, `prev_goal_price` 항상 NULL, `fetch_recent_research` since·known, `run_daily` 빈 목록 예외·upsert.

공백:
- `get_json` 의 4xx/5xx/429 분기(M-02 수정 시 필수).
- `detail is None` 일 때 행 생성 여부.
- `_pct(0)`.
- `main()` 의 0행 가드(research 오경보).
