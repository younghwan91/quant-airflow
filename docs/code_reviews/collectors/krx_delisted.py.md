# collectors/krx_delisted.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: KRX `finder_listdelisu`(종목 검색 위젯, 무로그인)에서 상장폐지 종목 전체 목록 `(code, name, market)` 을 받아
  `delisted_stocks` 에 적재한다. 원천에 폐지일이 없어 이 DB `daily_bars` 의 종목별 `MAX(date)` 를 `last_trade_date` 근사로 붙인다.
- **호출자**: `dags/weekly_delisted_stocks.py` 의 첫 태스크 `collect_delisted`(토 10:05 KST, `DEFAULT_TASK_KW`).
  뒤따르는 `naver_delisted_bars`·`dart_shares`·`naver_supply_demand` 가 이 표를 대상 목록으로 읽는다.
  `delisted_history.target_codes` 도 `delisted_stocks` 를 읽는다(028, 수동).
- **운영 상태**: 가동 중(주 1회).

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG 가 넘기는 값 |
|---|---|---|---|
| `--db` | `None` → `default_db_path()`(sqlite) | DSN 또는 sqlite 경로 | `timescale_dsn()` |

### 공개 심볼

| 심볼 | 시그니처 |
|---|---|
| `FINDER_URL`·`REFERER`·`UA` | 모듈 상수(요청 대상·헤더) |
| `parse_delisted_finder` | `(payload: dict) -> list[tuple[str, str, str]]` |
| `fetch_delisted_list` | `() -> list[tuple[str, str, str]]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **입력**: `POST https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd`, form
   `bld=dbms/comm/finder/finder_listdelisu, mktsel=ALL, searchText='', typeNo=0`. 헤더 UA(Chrome 131)·Referer·
   `X-Requested-With: XMLHttpRequest`. 1회 요청, 타임아웃 30초, 재시도 없음, 레이트 제한 불필요.
2. **파싱**: JSON → `block1` 배열. 행마다 `short_code`(strip)·`codeName`·`marketName`. 코드가 비면 버린다.
   6자리 숫자 검증은 여기서 하지 않는다 — 채권·ELW 등 비표준 코드도 그대로 들어간다(소비자가 거른다:
   `naver_delisted_bars._delisted_codes`·`delisted_history.target_codes`).
3. **변환**: `SELECT code, MAX(date) FROM daily_bars GROUP BY code` 를 한 번 읽어 dict 로 만든다(대형 `IN (...)` 파라미터가
   공유메모리 부족을 냈던 실측 때문). `last_trade_date = str(MAX(date))` — Postgres 는 `date` 객체라 `str()` 로
   `YYYY-MM-DD`, 없는 코드는 `None`(NULL = 모름). `daily_bars` 에는 키움 행과 `source='naver'` 백필 행이 섞여 있어
   두 번째 실행부터는 네이버 백필 결과도 이 날짜에 반영된다.
4. **저장**: `upsert_delisted_stocks` → `_upsert(delisted_stocks, [code,name,market,last_trade_date], pk=(code,))`,
   Postgres `ON CONFLICT (code) DO UPDATE`(전 컬럼 덮어쓰기), sqlite `INSERT OR REPLACE`. 배치 내 중복 코드는 뒤 값이 이긴다.
5. **출력**: stdout `KRX 상장폐지 리스트 N건`, `DONE rows=N (daily_bars 매칭 M건 — last_trade_date 확보)`. 종료코드 항상 0
   (네트워크·JSON 예외는 그대로 올라가 1).

## 4. 함수별 상세

### `parse_delisted_finder(payload)`
- 순수 함수. `payload.get("block1") or []` 를 돌며 `short_code` 가 빈 행을 건너뛴다. `codeName`·`marketName` 이 없으면 `""`.
- 엣지: `block1` 이 없거나 빈 배열이면 `[]`. 행이 dict 가 아니면 `AttributeError`(원천 형식이 바뀐 경우 — 예외로 드러나는 편이 낫다).
- 원천이 로그인 벽으로 바뀌어 `{"block1": []}` 나 다른 키를 주면 조용히 `[]` 를 돌려준다(→ §6 M-04).

### `fetch_delisted_list()`
- urllib 로 POST, `json.loads(r.read().decode())`. 실패 경로: `URLError`·`HTTPError`·타임아웃·`JSONDecodeError`(HTML 에러 페이지) 모두 예외로 올라간다 — 재시도 없음.
- 반환은 `parse_delisted_finder` 결과.

### `main()`
- `connect(args.db or default_db_path())` → 목록 수집 → `daily_bars` 집계 → `records` 조립 → upsert → `con.close()`.
- 부작용: `delisted_stocks` 전 행 갱신(이번 목록에 있는 코드만). 목록에서 사라진 코드는 지우지 않는다.
- `matched` 는 `last_trade_date` 가 채워진 행 수(로그 전용).
- 실패 경로: upsert 실패 시 `_upsert` 가 rollback 후 재던짐 → exit 1. `con` 은 예외 시 닫히지 않는다(프로세스 종료로 정리).

## 5. 불변식·규약

- **멱등**: `code` 자연키 upsert. 재실행해도 같은 결과(단 `last_trade_date` 는 `daily_bars` 최신 상태를 따라 바뀐다).
- **NULL ≠ 0**: 시세가 없는 코드의 `last_trade_date` 는 NULL. 문자열 `'None'` 이 아니라 파이썬 `None` 을 넘긴다.
- **point-in-time**: 이 표는 "오늘 기준 폐지 목록" 스냅숏이다. 폐지일은 근사(마지막 거래일)이고 `knowledge_date` 개념이 없다.
- **빈 응답(§5)**: 가드 없음 — 0건이어도 exit 0(§6).
- `backfill_markers`: 쓰지 않는다(뒤 태스크들이 씀).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | 빈 원천 응답을 성공으로 처리 — `fetch_delisted_list()` 가 `[]` 여도 `DONE rows=0`, exit 0 | `main` 에 `if not delisted` 가드 없음, `parse_delisted_finder` 가 빈 `block1` 을 `[]` 로 | **AUDIT M-04**, 18285dc 미수정. 수정안: `if not delisted: raise SystemExit(...)` |
| Low | 코드 재사용·시장 이전 시 `last_trade_date` 가 **지금 상장 회사**의 최신 거래일이 된다 | `last_dates` 가 코드 단위 `MAX(date)` — 폐지 회사와 같은 코드를 쓰는 현 상장 종목의 키움 행이 섞인다. `delisted_history` 머리말: KIND 2006~2016 588건 중 35건이 지금 상장(시장 이전·재상장·코드 재사용) | **신규**. 운영 확인 남음: `SELECT d.code FROM delisted_stocks d JOIN stocks s USING(code)` 건수. 영향: 그런 코드는 `naver_delisted_bars` 의 `last_trade_date >= 2016-09-09` 필터를 통과하고, 소비자가 "오늘 기준 폐지" 로 유니버스에서 빼면 상장 종목이 빠진다 |
| Low | `MAX(date) ... GROUP BY code` 가 매주 `daily_bars` 하이퍼테이블 전체(압축 청크 포함)를 훑는다 | `main` 의 집계 쿼리 | 신규(성능). 주 1회라 허용 범위. `statement_timeout` 없음 — 운영 메모의 임시 조회 사고와 같은 부류는 아니다(정기 태스크) |
| Info | 6자리 숫자 검증이 적재 단계에 없어 채권·ELW 코드가 같은 표에 섞인다 | `parse_delisted_finder` | 의도된 설계(소비자가 필터). 문서화만 |

## 7. 테스트 커버리지

`tests/test_krx_delisted.py`(4건):
- `parse_delisted_finder` — 정상 추출, 코드 없는 행 스킵, `block1` 없음/빈 배열.
- `upsert_delisted_stocks` 왕복(`last_trade_date` 있음/없음).

공백:
- `main()` 전체 경로(가짜 응답 + sqlite `daily_bars` 로 `last_trade_date` 매칭) 테스트 없음.
- 빈 목록일 때의 종료코드(M-04 수정 시 함께 추가할 것).
- `fetch_delisted_list` 의 HTML/비 JSON 응답 처리.
