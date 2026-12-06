# collectors/delisted_history.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 2006~2016 이력 확장의 생존편향 쪽(migration 028). (a) KIND 상장폐지 현황(무인증, 폐지일·사유 포함)을 `kind_delistings` 에 원문 적재,
  (b) KIND ∪ `delisted_stocks` − 지금 상장(`stocks`) − 이미 받은 코드를 대상으로 네이버 siseJson 2006-01-01~ 일봉을 받아
  `daily_bars_delisted_naver` 에 `source='naver_adj'`(수정가격)로 둔다. `daily_bars` 에 넣지 않는 이유: 2016 이전 구간이 폐지 종목만인 유니버스가 된다.
- **호출자**: DAG·크론 없음. 수동 CLI. `naver_mstock.universe` 가 이 표의 코드를 폐지 유니버스로 읽는다.
- **운영 상태**: 수동 1회성(사용자 승인 2026-10-12). 재실행 시 `backfill_markers(delisted_hist_2006)` 로 이어 받는다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 |
|---|---|---|
| `--db` | `None` → `default_db_path()` | DSN/sqlite |
| `--limit` | `0` | 상위 N종목(0=전체) |
| `--sleep` | `0.25` | 종목 사이 대기(초) |
| `--refetch` | off | 마커 무시 |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `START`, `SOURCE` | `"20060101"`, `"naver_adj"` |
| `KIND_URL`, `KIND_REFERER`, `UA` | KIND 요청 상수 |
| `_TR`, `_TD`, `_TAG`, `_DATE` | HTML 표 파싱 정규식 |
| `fetch_kind_html` | `(from_date="1990-01-01", to_date=None) -> str` |
| `parse_kind` | `(body: str) -> list[tuple[str, str, str, str]]` |
| `target_codes` | `(con, kind_codes: set[str], *, refetch=False) -> list[str]` |
| `to_records` | `(body, code) -> list[tuple]` |
| `collect` | `(con, codes, *, fetch=fetch_sise, sleep=0.25, progress_every=100) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **KIND 입력**: `POST https://kind.krx.co.kr/investwarn/delcompany.do`, `method=searchDelCompanySub, currentPageSize=5000, pageIndex=1, fromDate=1990-01-01, toDate=오늘(UTC 날짜)` 등.
   1요청(~2,000건), 타임아웃 60초, 재시도 없음, cp949 디코딩(`errors="ignore"`).
2. **KIND 파싱**: `<tr>` 마다 `<td>` 텍스트(태그 제거·HTML 엔티티 해제·strip). 칸 = 번호·회사명·종목코드·폐지일자·폐지사유·비고.
   `cells[2]` 가 6자리 숫자이고 `cells[3]` 이 `YYYY-MM-DD` 인 행만 `(code, delist_date, name, reason)`.
3. **KIND 가드**: 1,000건 미만이면 `RuntimeError`(§5 — 2026-10 기준 약 2,000건).
4. **KIND 저장**: `_upsert(kind_delistings, [code, delist_date, name, reason], pk=(code, delist_date))` DO UPDATE.
5. **대상**: `target_codes` = (`delisted_stocks` 중 6자리 숫자이고 `market != '코넥스'`) ∪ KIND 코드 − `stocks` − `backfill_markers(delisted_hist_2006)`, 정렬.
6. **시세 입력·파싱**: `fetch_sise(code, start="20060101")`(end = 오늘 UTC) → `parse_sise`(정지일 정규화·범위 확장·거래대금 근사) → `to_records` 가 source 를 `naver_adj` 로.
7. **저장**: `_upsert(daily_bars_delisted_naver, DAILY_BAR_COLUMNS + [source])` DO UPDATE `(code, date)`.
   응답 본문이 있었던 코드는 `progress_every`(100)마다·마지막에 `mark_checked(con, 'delisted_hist_2006', ...)`. 본문 `""` 은 `failed`, 마커 없음.
8. **출력**: `🔌 <마스킹 DSN> | KIND n건 | 대상 N종목 | start=20060101`, 진행률, `DONE {stats}`. 대상이 있는데 `with_data == 0` 이면 `RuntimeError`(exit 1).

## 4. 함수별 상세

### `fetch_kind_html(from_date, to_date)`
- 위 1단계. 예외는 그대로 올라간다. `currentPageSize=5000` 이 전 기간을 덮는다는 가정 — 언젠가 5,000건을 넘으면 1쪽만 받는다(가드는 하한만 본다).

### `parse_kind(body)`
- 위 2단계. 엣지: 머리행(`<th>`)·빈 행은 칸 수·형식 검사로 빠진다. 같은 코드가 여러 번 폐지(재상장 후 재폐지)되면 행이 여럿 — PK 에 `delist_date` 가 있어 모두 남는다.

### `target_codes(con, kind_codes, *, refetch)`
- 세 쿼리를 파이썬 집합 연산으로. `r[0] or ""` 로 NULL 코드 방어. `fetchall(..., (CHECKED_DELISTED_HIST,))` 는 `?` 파라미터.
- 지금 상장 코드를 빼는 근거: KIND 2006~2016 588건 중 35건이 지금 상장(시장 이전·재상장·코드 재사용) — 그 이력은 키움이 준다.

### `to_records(body, code)`
- `parse_sise` 의 마지막 원소를 `SOURCE` 로 교체.

### `collect(con, codes, *, fetch, sleep, progress_every)`
- 위 6·7단계. 진행률 출력과 마커 기록이 같은 조건(`i % progress_every == 0 or i == len(codes)`)에 묶여 있다.

### `main()`
- 연결 → KIND 수집·가드·적재 → 대상 → `--limit` → `collect` → `close` → `DONE` → 0자료 가드.

## 5. 불변식·규약

- **멱등**: 두 표 모두 자연키 upsert, 마커로 재조회 방지.
- **수정가격**: 폐지 종목은 수정 이벤트 원천이 없어 원 가격으로 되돌릴 수 없다 — 시총("원 가격 × 주식수")에 쓰면 틀릴 수 있다(`source='naver_adj'` 가 표시).
- **마커 의미**: `delisted_hist_2006` = "본문을 받았다(자료 유무 무관)".
- **point-in-time**: KIND 폐지일은 사후 사실. 유니버스 구성 시 "폐지일 이전에는 상장" 으로만 쓴다.
- **빈 응답(§5)**: KIND 1,000건 하한 + 시세 전체 0 가드 — 둘 다 있다.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | 시세 0자료 가드가 **마커를 찍은 뒤** 터진다 — 네이버 형식이 바뀌어 전 종목이 `empty` 면 모든 대상에 마커가 남아, 고친 뒤에도 `--refetch` 없이는 0종목 | `collect` 안의 `mark_checked` → `main` 의 `RuntimeError` 순서 | **신규**(`listed_naver_ref` 와 같은 구조). 가드 메시지에 `--refetch` 를 안내하거나, 본문은 있는데 0행이면 마커를 미룬다 |
| Low | KIND 응답이 5,000건을 넘으면 1쪽만 받는데 하한 가드(1,000)는 통과한다 | `fetch_kind_html` 의 `currentPageSize=5000`, `pageIndex=1` 고정 | 신규(잠재). 지금 ~2,000건이라 당장 영향 없음. 상한 근접(예: ≥ 4,900) 경고 권장 |
| Info | `kind_delistings` 는 DO UPDATE 라 KIND 가 사유 문구를 고치면 덮어쓴다(원문 이력 없음) | `_upsert` 기본값 | 문서화 |

## 7. 테스트 커버리지

`tests/test_delisted_history.py`(3건): `parse_kind` 형식 검사, `target_codes`(합집합 − 상장 − 코넥스 − 마커), `collect` 가 `naver_adj` 를 쓰고 응답 받은 코드만 마커.

공백: `main()` 의 KIND 하한 가드·0자료 가드, `fetch_kind_html`(cp949·네트워크), `--refetch`.
