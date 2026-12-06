# `collectors/storage.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 코드는 실행하지 않았다(정적 읽기). 심볼로 가리킨다 — 줄 번호는 리팩터 뒤 어긋난다.

## 1. 개요

이 레포의 **쓰기 쪽 저장 계층 전부**다. 하는 일은 넷이다.

1. sqlite 정본 스키마 `SCHEMA` 를 들고 있다(로컬·테스트용). Postgres 정본은 `sql/init_timescale.sql` + `sql/migrations/` 이고
   `connect()` 는 Postgres 에서 DDL 을 돌리지 않는다(`CLAUDE.md` §2).
2. `connect()` 로 DSN 이 `postgresql://`·`postgres://` 면 psycopg2, 아니면 sqlite 파일을 연다.
3. `_upsert()` 하나로 모든 테이블의 자연키 upsert 를 한다(Postgres `INSERT … ON CONFLICT`, sqlite `INSERT OR REPLACE/IGNORE`).
   테이블별 `upsert_*`/`insert_*` 는 컬럼 목록과 충돌키만 정하는 얇은 껍데기다.
4. 수집기가 같이 쓰는 잡다한 헬퍼 — 백엔드 중립 조회(`fetchone`·`fetchall`·`execute`), 키움 숫자 파서(`to_int`·`to_float`),
   날짜 창(`date_days_ago`·`days_ago`), 진행 로그(`progress_line`), 백필 마커(`mark_checked`·`checked_codes`), 유니버스 SQL.

누가 부르나: `collectors/` 의 거의 모든 수집기(`grep "from .storage"`), `collectors/kiwoom_cli.py`(`connect`·`default_db_path`·
`upsert_stocks`), `collectors/data_checks.py`(`storage.fetchone`), `scripts/sync_to_timescale.py`. DAG 는 직접 import 하지 않고
`python -m collectors.<X> --db <DSN>` 으로 자식 프로세스에서 쓴다.

## 2. 인터페이스

CLI 없음(라이브러리 모듈).

### 상수

| 이름 | 뜻 |
|---|---|
| `_PG_PREFIXES` | `("postgresql://", "postgres://")` — `connect()` 의 백엔드 판정 |
| `INVESTOR_COLUMNS` | DB 컬럼 → ka10059 필드 이름(11개, 순서가 곧 insert 순서). 단위 **수량(주)** |
| `SUPPLY_DEMAND_COLUMNS` | `code, date, close, flu_rt, acc_trde_qty, *INVESTOR_COLUMNS` — `source` 는 없다(DDL 기본값) |
| `DAILY_BAR_COLUMNS` | `code, date, open, high, low, close, volume, trade_value` — `source` 없음 |
| `_INVESTOR_COL_DDL` | sqlite DDL 조각(투자자 컬럼 `INTEGER`) |
| `SCHEMA` | sqlite 전체 DDL(테이블 30여 개 + 인덱스) |
| `CHECKED_*` | `backfill_markers.source` 값 8종 |
| `_UPSERT_PAGE_SIZE` | 1000 — Postgres `execute_values` 한 문장의 행 수 |
| `CORPORATE_ACTION_COLUMNS`·`EARNINGS_DART_DOC_COLS` | 공개 컬럼 목록 |
| `_STOCKS_COLS`·`_SHORT_SELLING_COLS`·`_CREDIT_BALANCE_COLS`·`_SECTOR_INDEX_COLS`·`_SHARES_OUTSTANDING_COLS{,_SOURCED,_KNOWN}`·`_EARNINGS_COLS`·`_EARNINGS_KEY_COLS`·`_EARNINGS_VALUE_COLS`·`_CONSENSUS_COLS`·`_DELISTED_STOCKS_COLS`·`_NEWS_*_COLS`·`_DISCLOSURES_COLS`·`_NEWS_JUDGMENTS_COLS`·`_EARNINGS_DISCLOSURES_COLS`·`_WICS_MEMBERSHIP_COLS`·`_INDEX_CHANGES_COLS`·`_INDEX_CONSTITUENTS_COLS` | 테이블별 컬럼 순서(레코드 튜플 순서 계약) |

### 함수 시그니처

```python
default_db_path() -> Path
connect(db_path: str | Path | None = None) -> Any
init_db(con: sqlite3.Connection) -> None
_is_pg(con) -> bool
fetchone(con, sql: str, params: tuple) -> tuple | None
fetchall(con, sql: str, params: tuple = ()) -> list[tuple]
execute(con, sql: str, params: tuple = ()) -> None
mark_checked(con, source: str, codes: list[str], today: str) -> None
checked_codes(con, source: str) -> set[str]
universe_query(*, all_codes: bool, top_n: int) -> tuple[str, dict]
_upsert(con, table, cols, records, *, pk_cols=("code","date"), on_conflict="update") -> int
to_int(s) -> int ; to_float(s) -> float ; to_float_or_none(s) -> float | None
date_days_ago(days: int) -> str ; days_ago(days: int) -> str
progress_line(i, total, started, stats, detail) -> str
upsert_stocks / upsert_supply_demand / upsert_daily_bars(con, records, table="daily_bars")
upsert_corporate_actions / upsert_short_selling / upsert_credit_balance / upsert_sector_index
upsert_shares_outstanding(con, records, *, source=None)
_latest_earnings(con, periods: set[str]) -> dict ; upsert_earnings(con, records)
upsert_consensus / upsert_daily_bars_adjusted / upsert_delisted_stocks
upsert_news_articles / upsert_news_article_tickers / insert_news_company_feed
upsert_news_company_feed_fetches / upsert_disclosures / upsert_news_judgments
insert_earnings_disclosures / upsert_earnings_dart_doc / upsert_wics_membership
insert_index_changes / insert_index_constituents
```

모든 `upsert_*`·`insert_*` 는 `(con, records: list[tuple]) -> int` 이고 반환값은 "쓴 행 수"(아래 `_upsert` 반환 규약).

## 3. 데이터 흐름 명세

```
수집기 레코드(tuple, 컬럼 순서 = 각 *_COLS)
  │  날짜: "YYYYMMDD" 문자열 (Postgres 는 DATE 컬럼이 문자열을 받아 캐스팅)
  │  가격·수량: int, 비율: float, 없음: None
  ▼
upsert_<table>(con, records)        컬럼 목록·충돌키·on_conflict 만 정한다
  ▼
_upsert ──┬─ Postgres(psycopg2)
          │    1) 배치 안 충돌키 중복 제거(뒤 행이 이긴다, ⚠️ 줄 출력)
          │    2) INSERT INTO t(cols) VALUES %s ON CONFLICT (pk) DO UPDATE SET c=EXCLUDED.c… | DO NOTHING
          │    3) 1,000행 페이지마다 execute_values, rowcount 누적
          │    4) 예외 → con.rollback() 후 재발생
          │    5) con.commit()  ← 호출 한 번 = 커밋 한 번
          └─ sqlite
               INSERT OR REPLACE | INSERT OR IGNORE … executemany → con.commit()
  ▼
반환: on_conflict="update" 면 len(records)(중복 제거 뒤), "nothing" 이면 실제 rowcount
```

- **읽기 헬퍼**(`fetchone`·`fetchall`): SQL 은 `?` 로 쓰고 Postgres 에서 `%s` 로 바꾼다. Postgres DATE 는 `datetime.date` 로 돌아온다
  — 호출부가 `YYYYMMDD` 문자열과 비교하려면 `strftime` 으로 맞춰야 한다(`daily_bars._latest_date`·`supply_demand._latest_sd_date` 가 그렇게 한다).
- **트랜잭션**: psycopg2 기본(autocommit 꺼짐). `fetchone`/`fetchall` 은 커밋하지 않으므로 SELECT 뒤 다음 `_upsert`/`execute`/`mark_checked`
  까지 세션이 "idle in transaction" 으로 남는다. 쓰기 헬퍼는 매 호출 끝에 커밋한다.
- **단위**: 이 모듈은 값을 바꾸지 않는다. 단위 계약은 DDL 주석에 있다 — `daily_bars.trade_value` 백만원, `supply_demand` 투자자 컬럼 수량(주),
  `flu_rt` 등락률×100(bp), `program_trading` 금액 백만원·수량 주.
- **NULL**: `_upsert` 는 `None` 을 NULL 로 그대로 넘긴다. 0 으로 바꾸는 곳은 파서(`to_int`·`to_float`)다 — 아래 §6 M-05.

## 4. 함수별 상세

### `default_db_path()`
`<repo>/data/kr_quant.db`(`parents[1]` = 레포 루트). docstring 은 "(gitignored)" 라 적지만 `.gitignore` 에 `data/` 가 없다(AUDIT M-07).
부작용 없음.

### `connect(db_path)`
- `str` 이고 `_PG_PREFIXES` 로 시작하면 `psycopg2.connect(db_path)` 만 하고 돌려준다. DDL·`statement_timeout`·`application_name`·
  `connect_timeout` 어느 것도 설정하지 않는다.
- 그 밖(`None`·`Path`·문자열 경로)은 sqlite: 부모 디렉터리 생성(`mkdir(parents=True)`), `row_factory=sqlite3.Row`, `init_db()` 로 `SCHEMA` 실행.
- `Path` 객체로 Postgres DSN 을 줄 수는 없다(문자열만 판정) — 호출부는 모두 `args.db`(문자열)라 문제없다.
- 실패 경로: psycopg2 접속 실패는 그대로 올라간다(수집기 exit 1 → Airflow 실패, 옳다).

### `init_db(con)`
`executescript(SCHEMA)` + commit. 모든 DDL 이 `IF NOT EXISTS` 라 멱등. sqlite 전용(타입 힌트도 sqlite).

### `_is_pg(con)`
`sqlite3.Connection` 이 아니면 Postgres 로 본다. 테스트의 가짜 커넥션도 Postgres 경로로 간다(그래서 `test_upsert_uses_on_conflict_for_postgres_connection` 가 가능).

### `fetchone(con, sql, params)` / `fetchall(con, sql, params=())`
`?` → `%s` 치환은 **문자열 전체 치환**이다. SQL 리터럴 안의 `?`(예: `LIKE '%?%'`)나 Postgres JSON 연산자 `?` 도 바뀐다 — 지금 호출부엔 없다.
`params` 는 반드시 튜플(빈 튜플 허용). 커밋하지 않는다.

### `execute(con, sql, params=())`
행을 돌려주지 않는 문장 실행 + **커밋**. 예외 시 롤백하지 않는다 — Postgres 에서 실패하면 그 커넥션은 다음 `rollback()` 전까지
`InFailedSqlTransaction` 상태다(`_upsert` 와 다르다).

### `mark_checked(con, source, codes, today)`
- `codes` 가 비면 아무것도 안 한다.
- Postgres: `execute_values(..., page_size=max(len(rows),100))` — 전부 한 문장. `ON CONFLICT (code,source) DO UPDATE SET checked_date`.
  **배치 안 중복 코드를 제거하지 않는다** — 같은 코드가 두 번 들어오면 `CardinalityViolation`(신규 Low, §6).
- sqlite: `INSERT OR REPLACE` executemany.
- 커밋한다. `today` 형식은 호출부 책임(`YYYYMMDD`).
- 의미 계약은 "조회해봤고 자료가 없더라"지만 `flow_history` 는 "끝냈다"(자료 유무 무관) 뜻으로 쓴다 — `CHECKED_DELISTED_HIST` 주석도
  "(자료 유무 무관)" 이다. 마커 의미가 소스마다 다르다.

### `checked_codes(con, source)`
`SELECT code FROM backfill_markers WHERE source=?` → 집합.

### `universe_query(*, all_codes, top_n)`
SQL 문자열 + 파라미터 dict 를 돌려준다. `all_codes` 면 `daily_bars` 전 코드(`DISTINCT`, 폐지 naver 행 포함). 아니면 최근 90일 평균
`trade_value` 상위 `top_n`. `INTERVAL '90 days'`·`%(n)s` 는 **Postgres 전용** — sqlite 로는 못 돈다. 호출부: `dart_earnings`·`naver_consensus`.

### `_upsert(con, table, cols, records, *, pk_cols=("code","date"), on_conflict="update")`
- `on_conflict` 가 `update`/`nothing` 이 아니면 `ValueError`(빈 배치에서도 먼저 검사).
- 빈 `records` → 0, DB 를 건드리지 않는다(커밋도 없음).
- **Postgres**
  - 배치 안 중복 제거: `pk_idx = [cols.index(c) for c in pk_cols if c in cols]`. `pk_cols` 중 `cols` 에 없는 컬럼은 조용히 빠진다 —
    그러면 **실제 충돌키보다 짧은 키로 합쳐** 서로 다른 행을 하나로 뭉갤 수 있다(지금 호출부는 모두 충돌키가 `cols` 안에 있어 무해, 방어 부재).
    중복이면 `⚠️ {table}: 배치 안 중복 충돌키 N건` 출력.
  - `update_cols` 가 비거나 `nothing` 이면 `DO NOTHING`, 아니면 `DO UPDATE SET c=EXCLUDED.c` (pk 를 뺀 `cols` 전부).
    **`cols` 에 없는 컬럼은 갱신하지 않는다** — `daily_bars`·`supply_demand` 의 `source`, `corporate_actions.fetched_at` 이 그렇다(§6 신규).
  - 1,000행 페이지마다 `execute_values(page_size=len(page))` 로 한 문장씩, `cur.rowcount` 누적.
  - 어떤 예외든 `con.rollback()` 후 재발생 — 같은 커넥션의 다음 호출이 `InFailedSqlTransaction` 으로 연쇄 실패하지 않게.
  - 테이블·컬럼 이름은 f-string 으로 SQL 에 들어간다(호출부 리터럴 전제; `adjusted_v2 --table` 만 사용자 입력).
- **sqlite**: `INSERT OR REPLACE`(update) / `INSERT OR IGNORE`(nothing). `REPLACE` 는 **행을 지우고 다시 넣으므로** `cols` 에 없는 컬럼이
  DDL 기본값으로 되돌아간다 — Postgres `DO UPDATE` 는 기존 값을 보존한다. 두 백엔드 의미가 다르다(§6 신규). 배치 안 중복은 그대로 받는다
  (뒤 행이 이긴다).
- 커밋 후 반환: `update` → `len(records)`(중복 제거 뒤 개수 — "시도한 행"), `nothing` → 실제 삽입 rowcount.

### `to_int(s)` / `to_float(s)`
`str(s or "")` → `+` 제거 → `strip` → `int()`/`float()`. 실패하면 **0 / 0.0**. 콤마를 지우지 않는다(`"1,234"` → 0).
`s=0` 은 `""` 가 되어 0(결과는 같다). 빈 문자열·`"-"`·쓰레기값을 0 으로 저장하는 것이 NULL≠0 위반이다(AUDIT M-05).
음수 부호 `-` 는 유지된다 — 가격 필드는 호출부가 `abs()` 로 부호(전일대비 방향)를 지운다.

### `to_float_or_none(s)`
콤마 제거 후 `float()`, 실패면 `None`. 운영 호출 없음(테스트만), 숫자 `0` 을 `None` 으로 바꾼다(`str(0 or "")`) — AUDIT L-03.

### `date_days_ago(days)` / `days_ago(days)`
`date.today() - days` 를 `YYYYMMDD` 로. `days_ago` 는 `days <= 0` 이면 `""`(창 없음). `date.today()` 는 **프로세스 로컬 시계** —
Airflow 컨테이너는 `TZ` 가 없어 UTC 다(AUDIT C-01 이 `storage.date_days_ago` 를 같은 시계 사용처로 든다). 09:00 KST 전 실행이면 하루 이르다.

### `progress_line(i, total, started, stats, detail)`
`stats` 에 `done`·`skipped`·`failed` 키가 **반드시** 있어야 한다(없으면 `KeyError`). `elapsed==0` 이면 rate·ETA 0.

### `upsert_stocks(con, stocks)`
dict 리스트 → `_STOCKS_COLS` 튜플, `pk_cols=("code",)`. 키가 없으면 `None`. 이름이 바뀐 종목은 덮어쓴다(이력 없음).

### `upsert_supply_demand` / `upsert_daily_bars(table=…)` / `upsert_corporate_actions` / `upsert_short_selling` / `upsert_credit_balance` / `upsert_sector_index` / `upsert_consensus` / `upsert_daily_bars_adjusted` / `upsert_delisted_stocks` / `upsert_wics_membership` / `upsert_news_company_feed_fetches`
모두 `_upsert(..., on_conflict="update")`. `upsert_daily_bars` 는 `table` 이 `daily_bars`/`daily_bars_raw` 가 아니면 `ValueError`.
`upsert_daily_bars_adjusted` 는 호출부가 없다(AUDIT L-06). `upsert_delisted_stocks`·`upsert_stocks` 는 `pk_cols=("code",)`.

### `upsert_shares_outstanding(con, records, *, source=None)`
레코드 `(code, date, shares)`.
- `source="kiwoom"` → `(code, date, shares, "kiwoom", date)` — `knowledge_date = date`(2026-11-02~ 규약).
- 다른 `source` → `source` 컬럼만 추가, `knowledge_date` 는 건드리지 않는다(Postgres 기존 값 보존 / sqlite REPLACE 면 NULL).
- `None` → 3컬럼, DDL 기본값 `'kiwoom'`(새 행) — 기존 행의 `source` 는 Postgres 에서 그대로.
- PK 가 `(code, date)` 라 **소스가 키에 없다** — 같은 날짜에 `dart_shares` 행이 있으면 키움 행이 덮는다(§6 신규, `listed_shares.py.md` 참고).

### `_latest_earnings(con, periods)` / `upsert_earnings(con, records)`
- `_latest_earnings`: `periods` 에 든 분기의 **모든 종목** 최신 `knowledge_date` 행(상관 서브쿼리)을 dict 로. 빈 집합이면 `{}`.
  플레이스홀더를 직접 고른다(`%s`/`?`). 백필처럼 분기가 많으면(2016~ ≈ 40분기 × 종목) 결과가 커진다.
- `upsert_earnings`: 새 레코드 중 `_EARNINGS_VALUE_COLS`(6개 수치) 튜플이 최신 버전과 **다른 것만** `pk=(code, period, knowledge_date)` 로 upsert.
  `avail_date` 는 비교에서 뺀다(Postgres date vs 문자열 표현 차이로 늘 "바뀜" 이던 사고, 2026-09-15). 같은 값 재수집은 0행.
  비교는 "지금 최신 버전" 기준이라 레코드의 `knowledge_date` 가 과거(avail 백필)여도 지금 최신과 비교한다.

### `upsert_news_articles` / `upsert_disclosures`
`pk_cols=("id", "published_at")`(Postgres 하이퍼테이블 파티션 컬럼). sqlite 는 실제 PK 가 `id` 단독이라 `pk_cols` 가 무시된다.

### `upsert_news_article_tickers`
모든 컬럼이 PK → `update_cols` 가 비어 `DO NOTHING`(2026-09-06 구문 오류 사고의 가드).

### `insert_news_company_feed` / `upsert_news_judgments` / `insert_earnings_disclosures` / `insert_index_changes` / `insert_index_constituents`
`on_conflict="nothing"` — 처음 쓴 값을 보존(point-in-time). 반환값은 실제 새 행 수.

### `upsert_earnings_dart_doc(con, records)`
`rcept_no` 로 정렬해서 넘긴다 — 배치 안 같은 PK 면 접수번호가 늦은 행이 `_upsert` 의 "뒤 행이 이긴다" 로 남는다.

## 5. 불변식·규약

| 규약 | 이 파일의 상태 |
|---|---|
| 멱등(자연키 upsert, §3) | 지킨다 — 모든 쓰기가 PK upsert. 배치 안 중복 키도 Postgres 에서 흡수(4e2de05) |
| 스키마 정본 둘(§2) | `SCHEMA` 는 sqlite 정본. 타입이 Postgres 와 다르다(sqlite `INTEGER` 는 64비트라 무해). `connect()` 는 Postgres DDL 을 안 돈다 — 지킨다 |
| NULL ≠ 0(§3) | **어긴다** — `to_int`·`to_float` 가 빈 값·파싱 실패를 0 으로(AUDIT M-05). `to_float_or_none` 은 숫자 0 을 None 으로(L-03) |
| point-in-time | `upsert_earnings`(변경분만 새 `knowledge_date` 행), `upsert_news_judgments`·`insert_earnings_disclosures`(DO NOTHING) 가 지킨다. `shares_outstanding_history` 는 PK 에 소스가 없어 소스 간 덮어쓰기 가능 |
| 압축 30일 창 | 이 모듈은 창을 모른다 — 호출부 책임. `date_days_ago`/`days_ago` 가 창 계산 도구 |
| 날짜 시계 | `date.today()` = 컨테이너 UTC(AUDIT C-01) |
| 커밋 단위 | `_upsert`·`mark_checked`·`execute` 호출마다 1커밋. 청크 크기는 호출부가 정한다 |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | `to_int`·`to_float` 가 빈 값·`"-"`·파싱 실패를 0 으로 저장 — 수급·공매도·신용·프로그램 매매·일봉에 "없음" 이 "0" 으로 들어간다 | `storage.to_int`·`to_float` | AUDIT M-05(§1 승인 대상 — 저장값 변경) |
| Medium | `default_db_path()` 가 `<repo>/data/` 인데 `.gitignore` 에 없다(docstring 은 gitignored 라 적음) | `storage.default_db_path` | AUDIT M-07 |
| Medium | **해결(#58)**: `connect()` 가 `env:<이름>` 센티널을 `resolve_db_ref` 로 풀고(없으면 RuntimeError), DAG 는 `env:KR_QUANT_DB` 를 넘긴다 — 원래: `connect()` 가 DSN 을 인자로 받는 구조라 모든 수집기 명령줄에 비밀번호가 실린다 | `storage.connect` ← `--db` | AUDIT M-03(센티널 `env:KR_QUANT_DB` 제안) |
| Low | `to_float_or_none(0)` → `None`, 운영 호출 없음 | `storage.to_float_or_none` | AUDIT L-03 |
| Low | `upsert_daily_bars_adjusted` 호출부 없음 | `storage.upsert_daily_bars_adjusted` | AUDIT L-06 |
| Low | sqlite `SCHEMA` 의 투자자 컬럼 `INTEGER` 와 짝인 Postgres DDL 도 `INTEGER`(§2 BIGINT 규약) | `_INVESTOR_COL_DDL` ↔ `init_timescale.sql` | AUDIT L-01 |
| Low | **신규** — `_upsert` Postgres `DO UPDATE` 는 `cols` 밖 컬럼을 갱신하지 않는다. `daily_bars`·`supply_demand` 는 `source` 를 `cols` 에 넣지 않으므로 기존 `source='naver'` 행을 키움이 덮어도 `source` 는 `'naver'` 로 남는다(값은 키움). 폐지 코드가 재사용돼 날짜가 겹칠 때만 생긴다. 반대로 sqlite `INSERT OR REPLACE` 는 `source` 를 기본값으로 되돌린다 — 두 백엔드 결과가 다르다 | `storage._upsert`, `SUPPLY_DEMAND_COLUMNS`·`DAILY_BAR_COLUMNS` | 확인 쿼리: `daily_bars`·`supply_demand` 에서 `source='naver'` 이면서 키움 수집 범위 날짜인 행 수 |
| Low | **신규** — `_upsert` 의 배치 중복 제거가 `pk_cols` 중 `cols` 에 있는 것만으로 키를 만든다. 충돌키 일부가 `cols` 에 없으면 서로 다른 행을 하나로 뭉갠다(지금은 해당 호출 없음 — 방어 부재) | `storage._upsert` `pk_idx` | `pk_cols` ⊄ `cols` 면 `ValueError` 로 |
| Low | **신규** — `mark_checked` 는 Postgres 에서 배치 안 중복 코드를 거르지 않는다 — 같은 코드가 두 번이면 `ON CONFLICT DO UPDATE` 가 `CardinalityViolation` 으로 문장 전체를 거절한다(`_upsert` 에만 있는 4e2de05 가드가 여기엔 없다) | `storage.mark_checked` | `rows` 를 `dict.fromkeys(codes)` 로 |
| Low | **신규** — `execute()` 는 실패 시 롤백하지 않아 Postgres 커넥션이 `InFailedSqlTransaction` 으로 남는다(`_upsert` 와 비대칭) | `storage.execute` | `_upsert` 처럼 `try/except: rollback; raise` |
| Low | **신규** — `connect()` 가 Postgres 세션에 `statement_timeout`·`application_name` 을 걸지 않고, 읽기 헬퍼는 커밋하지 않아 SELECT 뒤 다음 쓰기까지 "idle in transaction" 이 된다. 2026-10-14 죽은 클라이언트 쿼리가 압축 정책 뒤로 전 DAG 를 막은 사고와 같은 부류의 잠금 보유 위험(운영 메모 "임시 조회 statement_timeout") | `storage.connect`, `fetchone`·`fetchall` | `psycopg2.connect(dsn, application_name="collectors.<X>", options="-c idle_in_transaction_session_timeout=…")` 검토 |
| Low | **신규** — `universe_query` 는 Postgres 전용 SQL(`INTERVAL`, `%(n)s`)인데 sqlite 경로 표시가 없다 | `storage.universe_query` | docstring 에 명시 |
| Low | **신규** — `corporate_actions.fetched_at` 은 `cols` 밖이라 Postgres 재수집 때 첫 수집 시각에 고정된다(이름과 의미 불일치) | `upsert_corporate_actions` | 의도면 `first_fetched_at` 으로 문서화 |
| Low | `fetchone`/`fetchall` 의 `?`→`%s` 는 문자열 전체 치환 — 리터럴 안 `?`·JSON `?` 연산자도 바뀐다(지금 호출부엔 없음) | `storage.fetchone`·`fetchall` | docstring 경고 |

## 7. 테스트 커버리지

- `tests/test_storage.py` — `to_int`·`to_float`, `_upsert` 멱등(sqlite), Postgres 가짜 커넥션으로 `ON CONFLICT` SQL·전부-PK 테이블 `DO NOTHING`·
  배치 안 중복 키 합치기·충돌키 밖 컬럼만 같은 행 보존, `upsert_earnings` 버전 규칙 3종, `news_judgments` 테이블·`DO NOTHING`.
- 수집기 테스트(`test_combined`·`test_daily_bars_raw`·`test_short_credit_resume`·`test_listed_shares`·`test_naver_*`·`test_dart_*` 등 23개 파일)가
  sqlite 경로로 `connect`·`upsert_*`·`fetchall` 을 간접 실행한다.
- `test/static-edge-cases` 브랜치(6f9167f, 아직 base 아님)의 `tests/test_storage_edges.py` 가 `to_int`/`to_float` 경계, `to_float_or_none`(L-03 을
  `xfail(strict)` 로 고정), `date_days_ago`·`days_ago`, `progress_line` 0 나누기, `universe_query`, `connect` 디스패치, `?`→`%s`·`execute` 커밋,
  `mark_checked` 멱등·빈 입력, `_upsert` 페이징 rowcount 누적·롤백 재발생·빈 배치, `upsert_shares_outstanding` 소스 3종을 덮는다.
- 빈틈: Postgres 실물 동작(`ON CONFLICT` 한 문장 내 중복, date 타입 반환, `CardinalityViolation`)은 sqlite·mock 으로 못 잡는다(`CLAUDE.md` §6).
  `mark_checked` Postgres 중복 코드, `_upsert` 의 `cols` 밖 컬럼 보존(Postgres)/초기화(sqlite) 비대칭, `execute` 실패 후 커넥션 상태는 테스트가 없다.
