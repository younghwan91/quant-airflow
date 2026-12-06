# collectors/naver_supply_demand.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 상장폐지 종목의 투자자 수급을 네이버 `finance.naver.com/item/frgn.naver` HTML 표에서 **부분** 백필해 `supply_demand` 에
  `source='naver'` 로 넣는다. 채우는 컬럼은 `close`·`acc_trde_qty`·`institution`·`foreign_` 뿐이고 `individual`·`etc_corp`·기관 세부 8종·`flu_rt` 는 NULL.
  키움 `ka10059` 는 폐지 코드에 `return_code=0` + 0행을 준다(2026-08-15 실측).
- **호출자**: 없음 — **2026-12-07 `weekly_delisted_stocks` 의 `backfill_delisted_flow` 태스크를 뺐다(#62, 휴면)**. 그 전엔 그 DAG 마지막 태스크(토, `dart_shares` 뒤, `retries=1`·20분).
- **운영 상태**: **휴면 — 원천이 사라졌다(2026-12-07 확인: `frgn.naver?code=005930&page=1` 이 302 → `stock.naver.com/domestic/stock/005930/investmentinfo`)**. 그 전 기록 — `naver_mstock.py` 머리말: "옛 `frgn.naver` 는 2026 개편(Next.js)으로 표가 사라졌다 — 2026-10-13 실측 행 0".
  그 뒤로 이 태스크는 매주 신규 대상 코드를 "자료 없음" 마커로 굳히고 초록으로 끝난다(AUDIT H-04).

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | `None` → `default_db_path()` | DSN/sqlite | `timescale_dsn()` |
| `--limit` | `0` | 상위 N종목 | — |
| `--sleep` | `0.25` | 페이지 간 대기(초) | — |
| `--since` | `HISTORY_START`(`2016-09-09`) | 이 날짜 이후만(YYYY-MM-DD) | — |
| `--dry-run` | off | 조회만 | — |
| `--refetch` | off | `naver_flow` 마커 무시 | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `URL`, `UA`, `HISTORY_START` | 상수 |
| `_ROW_RE` | 날짜 셀 `<span class="tah p10 gray03">YYYY.MM.DD</span>` ~ `</tr>` |
| `_NUM_RE` | `<span class="tah p11...">[+-]?[\d,]+</span>` 숫자 셀 |
| `SD_NAVER_COLS` | `["code","date","close","acc_trde_qty","institution","foreign_","source"]` |
| `_to_int` | `(s: str) -> int \| None` |
| `parse_flow` | `(html, code, *, since=HISTORY_START) -> list[tuple]` |
| `fetch_page` | `(code, page, *, retries=3, timeout=30) -> str` |
| `fetch_flow` | `(code, *, since=HISTORY_START, max_pages=120, sleep=0.25) -> list[tuple]` |
| `_oldest_date` | `(html) -> str` |
| `_mark_checked` | `(con, codes, today) -> None` |
| `_targets` | `(con, *, refetch=False) -> list[str]` |
| `_write` | `(con, records) -> int` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **대상(`_targets`)**: `daily_bars` 에 `source='naver'` 행이 있는(= `naver_delisted_bars` 가 시세를 채운 폐지 종목) 코드 중
   `supply_demand` 에 **아무 행도 없고**, 기본이면 `backfill_markers(naver_flow)` 도 없는 것.
2. **입력**: `GET https://finance.naver.com/item/frgn.naver?code=<code>&page=<n>`, UA 만. 페이지당 ~20거래일, 최대 120쪽(~10년), 페이지 사이 `--sleep`.
   실패 시 1.5·3초 백오프 3회, 끝내 `""`. 디코딩 `euc-kr`(`errors="ignore"`).
3. **페이지 루프(`fetch_flow`)**: 빈 본문이면 중단. 본문을 파싱해 누적하고, 그 페이지 가장 오래된 날짜가 없거나 `since` 보다 이르면 중단.
4. **파싱(`parse_flow`)**: 날짜 행마다 숫자 셀 목록 — 위치로 `[종가, 전일비, 거래량, 기관순매매, 외국인순매매, 외국인보유주수, …]`(등락률 `%` 셀은 `_NUM_RE` 에 안 맞아 빠진다는 전제).
   숫자 셀이 6개 미만이면 버림(밀림 방지), `since` 이전 버림, 종가 None/≤0 버림.
5. **변환**: `_to_int` 가 쉼표·`+` 제거 후 int, 실패는 None(NULL). 날짜 `YYYY-MM-DD`. 외국인 값은 네이버 정의(개인+외국인+기관+기타법인 합 0 맞춤)로 키움 `foreign_` 과 잔차만큼 다르다.
   `close` 는 그 페이지가 보여 주는 종가(원 가격인지 수정가격인지는 코드에서 정하지 않는다 — 원천 표시 그대로).
6. **중복 제거**: 페이지 경계 같은 날짜는 첫 값만.
7. **저장**: `_write` → `_upsert(supply_demand, SD_NAVER_COLS, on_conflict="nothing")` — 기존 키움 행은 절대 덮지 않는다(정의가 다른 값).
8. **마커**: `rows == []` 인 코드를 `exhausted` 로 모아 실행 끝에 `mark_checked(con, 'naver_flow', ...)`(dry-run 제외). **빈 본문(통신 실패)과 파싱 0행을 구분하지 않는다.**
9. **출력**: `🔌 ... | 대상 N종목 | since=...`, 25종목마다 진행률, `DONE targets=.. 확보=.. 없음=.. 기록=.. 완료표시=..`. exit 항상 0.

## 4. 함수별 상세

### `_to_int(s)`
- `"+1,234"` → 1234, 실패 → None. 0 은 0(실제 순매매 0).

### `parse_flow(html, code, *, since)`
- 위 4·5단계. `_prev_diff` 는 원문 문자열로 받고 버린다. 반환 튜플은 `SD_NAVER_COLS` 순서.
- 엣지: 레이아웃이 바뀌면(클래스명 변경) 행이 하나도 안 맞아 `[]`. 등락률 셀 형식이 정수로 바뀌면 열이 한 칸 밀려 거래량 자리에 등락률이 들어간다 — 6개 미만 검사로는 못 막는다(개수는 더 많아지므로).

### `fetch_page(code, page, *, retries, timeout)`
- `URLError`(4xx/5xx `HTTPError` 포함)·타임아웃·`OSError` 재시도 후 `""`.

### `fetch_flow(code, *, since, max_pages, sleep)`
- 위 3·6단계. **중간 페이지에서 통신이 실패하면 그때까지 받은 행만 반환**한다(§6).

### `_oldest_date(html)`
- 페이지의 모든 날짜 중 최소. 날짜 행이 없으면 `""` → 루프 종료.

### `_mark_checked(con, codes, today)`
- `mark_checked(con, CHECKED_NAVER_FLOW, ...)` 래퍼. docstring: 이게 없으면 빈 코드가 매주 최대 120요청을 태운다(첫 실행 175.3분).

### `_targets(con, *, refetch)`
- `SELECT DISTINCT b.code FROM daily_bars b WHERE b.source='naver' AND NOT EXISTS (supply_demand ...) [AND NOT EXISTS (backfill_markers ...)]` — 매주 `daily_bars` 와 `supply_demand` 를 훑는다.

### `_write(con, records)`
- 빈 리스트면 0, 아니면 DO NOTHING upsert 의 실제 삽입 수.

### `main()`
- 대상 → 종목별 `fetch_flow` → 기록 → 끝에 마커 → `close` → `DONE` → 0.

## 5. 불변식·규약

- **멱등**: DO NOTHING + "supply_demand 에 행이 있으면 대상 제외" + 마커.
- **NULL ≠ 0**: 못 채우는 컬럼은 NULL(0 이면 "개인이 안 샀다" 로 읽힌다). 이 파일은 규약을 지킨다.
- **원천 구분**: `source='naver'`(migration 006). 키움과 외국인 정의가 다르다.
- **마커 의미(의도)**: `naver_flow` = "네이버가 빈 응답을 줬다". **실제**: 통신 실패·레이아웃 변경·엔드포인트 소멸도 같은 마커가 된다.
- **빈 응답(§5)**: 가드 없음.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 없어진 `frgn.naver` 를 긁고, 통신 실패·형식 변경도 "자료 없음" 영구 마커로 굳히며, 전부 0행이어도 exit 0 | `fetch_flow` 가 실패와 빈 응답을 모두 `[]` 로; `main` 의 `if not rows: exhausted.append(code)`; `naver_mstock` 머리말의 2026-10-13 "행 0" 실측 | **해결(#62, 2026-12-07)**: 엔드포인트 소멸 확인 → 태스크 제거, `naver_flow` 마커 정리는 별도 DB 작업. **AUDIT H-04**, 18285dc 시점 미수정. 수정안: `fetch_flow` 가 실패면 `None`, 0행이면 `[]`; 대상이 있는데 `found == 0` 이면 예외. 엔드포인트가 정말 죽었으면 태스크 제거(§1 승인)와 `naver_flow` 마커 중 소멸 뒤 찍힌 것 정리(§1) — 대체 원천은 `naver_mstock trend`(`naver_investor_trend`) |
| Medium | 중간 페이지 통신 실패 시 **부분 이력**이 저장되고, 그 코드는 이제 `supply_demand` 에 행이 있어 `_targets` 에서 영원히 빠진다 — 나머지 구간을 다시 받을 길이 없다(`--refetch` 도 마커만 무시하고 "행 있음" 조건은 그대로) | `fetch_flow` 의 `if not html: break` 후 누적분 반환; `_targets` 의 `NOT EXISTS (SELECT 1 FROM supply_demand s WHERE s.code=b.code)` | **신규**. 수정: 페이지 실패면 그 코드 전체를 실패로(`None`) 처리하거나, 대상 조건을 "`min(date)` 가 기대 하한보다 늦다" 로 |
| Low | 열 위치 가정 — 등락률 셀 형식이 `_NUM_RE` 에 맞게 바뀌면 값이 한 칸씩 밀려도 6개 이상 조건을 통과한다 | `parse_flow` 의 위치 인덱스 | 신규(원천이 사라져 현실성은 낮다). 엔드포인트를 유지한다면 머리행 텍스트로 열을 찾을 것 |
| Low | `_targets` 가 매주 `daily_bars`(`source='naver'`)·`supply_demand` 를 스캔 | `_targets` SQL | 신규(성능). 주 1회 |

## 7. 테스트 커버리지

`tests/test_naver_supply_demand.py`(8건): 열 순서, 부분 컬럼만 쓰기, 음수 부호 유지, `since` 이전 제거, 짧은 행 스킵, 종가 0/없음 제거,
쓰레기 HTML → 0행, 기존 키움 행 미덮어쓰기.

공백:
- `fetch_flow` 의 페이지 루프·중간 실패·중복 제거.
- `_targets` 와 마커 제외.
- `main()` 의 마커 기록 조건(실패 vs 빈 응답)과 종료코드 — H-04 수정 시 필수.
