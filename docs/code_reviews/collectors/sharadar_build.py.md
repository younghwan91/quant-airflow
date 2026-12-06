# collectors/sharadar_build.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: `sharadar_bulk` 가 받은 raw zip 으로 **새 DuckDB 파일**을 짓고(② BUILD), 게이트를 통과하면(③ GATE) 기존 스토어 자리에 갈아끼운다(④ PUBLISH).
  정규화는 재구현하지 않고 `opt-factor ingest --provider csv`(opt_portfolio, `/opt/opt-portfolio/src` ro 마운트 + PYTHONPATH)를 테이블마다 부른다.
- **호출자**: `dags/daily_sharadar.py` `rebuild` 태스크(`--raw-dir /opt/us-data/sharadar/raw --store /opt/us-data/us_micro.duckdb`, `sharadar_env()`, retries 1·15분).
  `dags/_common.py` 가 PYTHONPATH 이유로 언급(AUDIT 표: 없는 `collectors.sharadar_us` 를 든다 — 정정 대상).
- **운영 상태**: **꺼짐**(구독 해지, `schedule=None`). Postgres 를 쓰지 않는다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--raw-dir` | `$US_RAW_DIR` 또는 `/opt/us-data/sharadar/raw` | raw zip 위치 | 같은 값 |
| `--store` | `$US_DATA_STORE` 또는 `/opt/us-data/us_micro.duckdb` | 공개 스토어 경로 | 같은 값 |
| `--keep` | `2` | 롤백용 직전 세대 수 | — |
| `--no-publish` | off | 빌드·검증만 | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `TABLE_KINDS` | 벌크 파일명 → CLI `--kind`(`stocks→prices`, `holdings_ticker→institutions` 등 8개) |
| `EXPECTED_TABLES` | 게이트가 비지 않기를 요구하는 7개 |
| `MAX_ROW_REGRESSION` | `0.05` |
| `GateFailure` | 예외 |
| `build_command` | `(table, *, raw, store) -> list[str]` |
| `build` | `(raw_dir, out, *, tables=tuple(TABLE_KINDS)) -> None` |
| `_counts` | `(store, tables) -> dict[str, int \| None]` |
| `validate` | `(new, current, *, expected=EXPECTED_TABLES) -> dict[str, int]` |
| `_max_date` | `(store, table, column)` |
| `manifest_path` / `read_build_manifest` / `write_build_manifest` | 스토어 옆 `<store>.manifest.json` |
| `publish` | `(new, dest, *, keep=2, counts=None, newest=None) -> None` |
| `main` | `(argv=None) -> int` |

## 3. 데이터 흐름 명세

1. **스테이징**: `<store 디렉터리>/.<store 이름>.building` — 이전 시도의 잔재를 먼저 지운다.
2. **빌드**: `TABLE_KINDS` 순서대로 raw `<table>.csv.zip` 이 없으면 `FileNotFoundError`, 있으면
   `python -c "from opt_portfolio.factor.cli import main; raise SystemExit(main())" ingest --store <staging> --provider csv --kind <kind> --csv <zip>` 를
   `proc.stream_subprocess`(출력 줄 단위 마스킹·접두 `"   "`)로 실행. rc ≠ 0 이면 `RuntimeError`. 단위 변환(일간 시총 백만달러 환산)·티커 리네임·SF1 PIT 위반 제외는 opt_portfolio 쪽.
3. **게이트(`validate`)**: 스테이징을 read-only 로 열어 `EXPECTED_TABLES` 행수 — 없는 표·0행이면 `GateFailure`.
   직전 **빌드 매니페스트**(살아 있는 스토어를 열지 않는다 — DuckDB 단일 라이터라 연구 프로세스가 잡고 있으면 read-only 도 실패, 2026-08-15 실측)가 있으면
   표마다 행수가 5% 넘게 줄면 `GateFailure`(벤더 절단 의심), `prices.max(date)` 가 직전보다 뒤로 가면 `GateFailure`(낡은 raw). 매니페스트가 없고 스토어만 있으면 경고 후 통과(기준선 생성).
4. **공개(`publish`)**: 최신일을 먼저 읽고, 기존 스토어를 `<store>.prev<YYYYmmddTHHMMSS>` 로 `os.replace`, 오래된 백업은 `keep` 개만 남기고 삭제, 스테이징 `chmod 0644` → `os.replace(staging, store)` → 빌드 매니페스트 `{"counts", "newest"}` 원자 기록.
5. **출력**: 테이블마다 `▶ table → kind`·소요 초, `게이트 통과 — t=n, ...`, `✅ 공개 완료: <store> (총 n초)`. 실패면 예외 → exit 1. `--no-publish` 면 스테이징을 남기고 0.

## 4. 함수별 상세

### `build_command(table, *, raw, store)`
- 콘솔 스크립트가 컨테이너에 없어 `-c` 로 진입점을 직접. 인자는 리스트라 셸 주입 없음.

### `build(raw_dir, out, *, tables)`
- 위 1·2단계. 하나라도 실패하면 예외 — 반쪽 스토어는 공개 후보가 아니다(스테이징은 남지만 다음 실행이 지운다).

### `_counts(store, tables)`
- `information_schema.tables` 로 존재 확인 후 `count(*)`(테이블 이름은 상수 목록에서만 와 SQL 주입 없음).

### `validate(new, current, *, expected)`
- 위 3단계. 반환은 행수 dict(매니페스트 기록용). 비교 기준이 매니페스트라 첫 공개 전엔 회귀 검사를 못 한다.

### `_max_date(store, table, column)`
- 표가 없으면 None. 날짜 비교는 `str()` ISO 사전순.

### `manifest_path` / `read_build_manifest` / `write_build_manifest`
- 매니페스트는 스토어 옆. 읽기 실패는 `{}`(비교 건너뜀). 쓰기는 tmp → replace(0644).

### `publish(new, dest, *, keep, counts, newest)`
- 위 4단계. docstring 은 "원자적" 이라 하지만 두 단계 rename 이다 — 아래 §6.
- `keep=0` 이면 방금 만든 백업까지 지운다(`backups[:-0]` 대신 전체 — 의도된 분기).

### `main(argv)`
- 위 전체. 공개 전에 `_max_date(staging)` 을 읽는다(공개하면 스테이징이 사라지므로).

## 5. 불변식·규약

- **나쁜 스토어는 공개되지 않는다**: 빌드 실패·게이트 실패면 기존 스토어 그대로.
- **락 회피**: 새 파일에 짓고 rename — 열려 있던 리더는 옛 inode 를 계속 읽는다.
- **되돌림**: 직전 `keep` 세대 보관.
- **회귀 기준선**: 직전 공개의 행수·최신일(매니페스트).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Info(운영) | 구독 해지로 꺼짐 | `dags/daily_sharadar.py` `schedule=None` | 의도된 상태 |
| Low | 공개가 **두 번의 rename** 이라 그 사이 짧은 순간 `dest` 경로에 파일이 없다 — 그 순간 스토어를 새로 여는 프로세스는 실패(또는 DuckDB 가 빈 새 DB 를 만들 수 있다). 두 번째 `os.replace` 가 실패하면 스토어가 백업 이름으로만 남는다 | `publish` 의 `os.replace(dest, prev)` → `os.replace(new, dest)` | **신규**. 수정: 백업은 `os.link(dest, prev)`(하드링크)로 만들고 `os.replace(new, dest)` 한 번으로 교체 — 경로가 비는 순간이 없다 |
| Low | DuckDB 가 스테이징 옆에 남긴 WAL(`.building.wal`)이 있으면 본 파일만 옮겨진다 — opt-factor 가 정상 종료하면 체크포인트돼 문제없지만 비정상 종료 후 재빌드 경로는 확인 남음 | `publish` 가 단일 파일만 rename | 신규(잠재, 확인 남음) |
| Info | `_common.py` 가 PYTHONPATH 근거로 없는 `collectors.sharadar_us` 를 든다 | AUDIT 데드코드 표 | 주석 정정 대상(이 파일 밖) |

## 7. 테스트 커버리지

`tests/test_sharadar_build.py`(18건): 커맨드가 검증된 CSV 리더를 부름, 매핑된 kind 가 CLI 허용값, `stocks→prices`, 게이트(증가 통과·첫 빌드·0행·없는 표·큰 회귀·작은 회귀 허용·날짜 후퇴·비거래일 동일 날짜),
공개(원자 교체·직전 보관·기존 없음), 매니페스트 기반 게이트(락 걸린 스토어 무관·행수·날짜 회귀), 공개 시 매니페스트 기록.

공백: `build()` 의 raw 없음·rc ≠ 0, `publish` 두 rename 사이 실패, `--no-publish`, `keep=0`.
