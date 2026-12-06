# scripts/sync_to_timescale.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: L-09, N-19

## 1. 개요

- 역할: 옛 kr-quant 시절 "수집기는 sqlite 전용, 이 스크립트가 최근 N일을 LAN 의 TimescaleDB 로 밀어 올린다" 는 단방향 다리. 지금은 수집기가 `storage.connect(DSN)` 으로 Postgres 에 직접 upsert 하므로 역할이 없다.
- 호출: **DAG·크론·다른 스크립트 어디서도 부르지 않는다**(레포 grep 결과 참조는 `tests/test_sync_to_timescale.py` 와 `collectors/storage.py` 주석 하나뿐). 다른 레포 크론에서 부르는지는 이 리뷰 범위 밖 — 감사 L-09 가 삭제 전에 확인하라고 적었다.
- 상태: 미참조 데드코드. **별도 리팩터 PR 에서 스크립트와 테스트를 함께 지울 예정**이다. 이 문서는 지우기 전 기록이다.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자 | `--sqlite PATH`(기본 env `KR_QUANT_SQLITE_PATH`), `--days N`(기본 7), `--full`(cutoff `19000101`) |
| 입력 env | `TIMESCALE_HOST`·`TIMESCALE_PORT`(기본 5432)·`TIMESCALE_DB`·`TIMESCALE_USER`·`TIMESCALE_PASSWORD` |
| 단계 | sqlite 연결 → Postgres 연결 → `stocks` 전량 → `TABLES` 다섯 개를 cutoff 이후로 → 닫기 → 행 수 출력 |
| 종료코드 | 0(성공), `--sqlite` 없으면 `SystemExit` 메시지(1). 예외는 그대로 전파 |
| 계약 | `collectors.storage` 의 컬럼 목록·`_upsert` 를 가져다 쓴다 — 공개 이름(`DAILY_BAR_COLUMNS`·`SUPPLY_DEMAND_COLUMNS`)과 **비공개 이름**(`_CREDIT_BALANCE_COLS`·`_SECTOR_INDEX_COLS`·`_SHORT_SELLING_COLS`·`_STOCKS_COLS`·`_upsert`)이 섞여 있다 |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 것 | sqlite 파일의 `stocks`(전량), `daily_bars`·`supply_demand`·`short_selling`·`credit_balance`·`sector_index`(`date >= cutoff`) |
| 쓰는 것 | TimescaleDB 같은 이름 테이블 — `storage._upsert` 로 `(code,date)`(stocks 는 `code`) 기준 `ON CONFLICT DO UPDATE` |
| 외부 | `psycopg2.connect`(libpq 키워드 DSN) |

## 4. 함수별 상세

### `pg_dsn()`
- `host=… port=… dbname=… user=… password=…` 키워드 문자열을 **따옴표 없이** 조립한다. 비밀번호에 공백·따옴표·역슬래시가 있으면 libpq 파싱이 깨진다(N-19). `dags/_common.timescale_dsn` 은 URL 형식이라 형식도 다르다(그쪽 인코딩 문제는 L-02).

### `_to_date(value)`
- sqlite 의 `YYYYMMDD` 문자열 앞 8자를 `date` 로. `YYYY-MM-DD`(예: `scripts/demo_survivorship.py` 가 쓰는 형식)가 오면 `int("-0")` 류로 틀린 날짜 또는 예외가 난다 — 입력 형식을 검사하지 않는다(N-19).

### `sync_table(sq, pg, table, cols, cutoff, *, pk_cols)`
- `SELECT cols FROM table [WHERE date >= ?]` 전량을 메모리로 읽고 `date` 컬럼만 변환해 `_upsert`. `cutoff=None` 이면 `stocks` 경로. 빈 결과면 0.
- 위험: `DO UPDATE` 라 sqlite 쪽 값이 낡았으면 운영 DB 의 최신(확정치·정정) 값을 덮어쓴다. `daily_finalize` 가 확정치로 고친 행, `supply_demand` 의 `source='naver'` 부분 행(개인 NULL) 등이 sqlite 값으로 돌아간다(L-09). `--full` 이면 전 이력이 대상이다.
- `--days 3650` 같은 대량 실행은 압축 경계(30일) 밖 청크를 전부 해제·재압축한다(CLAUDE.md §3) — `storage.py` 주석이 이 스크립트를 그 예로 든다.

### `main()`
- `date.today()`(호스트 시계) 기준 cutoff. sqlite·Postgres 연결을 `finally` 에서 닫는다. 테이블 간 트랜잭션은 `_upsert` 가 표마다 커밋·롤백한다.

## 5. 불변식·규약

- CLAUDE.md §3 "틀린 값보다 없는 값이 낫다", point-in-time 원칙과 충돌한다 — 낡은 사본을 정본 위로 덮는 도구다.
- CLAUDE.md §2: 스키마 정본은 `storage.py` 와 `sql/` 이다. 이 스크립트는 그 비공개 내부 이름에 기대므로 `storage.py` 리팩터가 이 파일을 깨뜨린다(테스트가 잡는다).
- 운영 경로 밖이라 §7 배포·§4 DAG 규약과 무관하다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| L-09 | Low(인용) | DAG·크론 호출 없음, 옛 sqlite → Timescale 다리. 돌리면 낡은 sqlite 값으로 `DO UPDATE` 덮어쓰기. 다른 레포 크론에서 안 부르는지 확인 후 스크립트·테스트 삭제 | `sync_table`, `main` |
| N-19 | Low | `pg_dsn` 이 키워드 DSN 을 따옴표 없이 조립(특수문자 비밀번호에서 깨짐), `_to_date` 가 `YYYYMMDD` 만 가정(형식 검사 없음), `storage` 비공개 이름(`_upsert`·`_*_COLS`) import. 삭제 예정이라 고치지 말고 지운다 | `pg_dsn`, `_to_date`, 모듈 import |

## 7. 테스트 커버리지

- `tests/test_sync_to_timescale.py::test_sync_table_upserts_cleanly`: 가짜 sqlite(supply_demand 한 행)와 `MagicMock` Postgres 로 `sync_table` 이 `execute_values` 를 한 번 부르고 커밋하는지만 본다. `storage._upsert` 가 쓰는 `psycopg2.extras` 모듈 속성을 패치하므로 동작한다.
- 빈틈: `pg_dsn`, `_to_date` 의 형식 오류, `main` 인자 처리. 삭제 PR 에서 이 테스트도 같이 지운다.
