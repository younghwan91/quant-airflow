# collectors/sharadar_bulk.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: 미국 Sharadar(Nasdaq Data Link) 구독 14개 테이블의 **벌크 zip** 을 raw 디렉터리에 동기화한다 — 파이프라인 ① RAW 계층. 벌크에는 필터가 안 먹어 매번 전체 이력이 오므로,
  벤더 목록의 `modified` 를 로컬 매니페스트와 비교해 **안 바뀐 파일은 받지 않는다**. 매 실행 14개 전부를 "확인" 하고 상태 표를 찍는다.
- **호출자**: `dags/daily_sharadar.py` `download` 태스크(`--raw-dir /opt/us-data/sharadar/raw`, `sharadar_env()`, retries 2·10분) → `rebuild`(`sharadar_build`).
  opt_portfolio TAA 가 `funds.csv.zip` 을 직접 읽는다(스토어를 거치지 않는 소비자). `scripts/backup_to_gdrive.sh` 가 언급.
- **운영 상태**: **꺼짐** — 2026-09-14 구독 해지 → 403. `daily_sharadar` 는 `schedule=None`. Postgres 가 아니라 파일·DuckDB 계층이다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--raw-dir` | `$US_RAW_DIR` 또는 `/opt/us-data/sharadar/raw` | zip·매니페스트 위치 | `/opt/us-data/sharadar/raw` |

환경변수 `SHARADAR_API_KEY`(없으면 stderr 경고 후 **return 2**).

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| 상수 | `_API_ROOT`, `SUBSCRIBED_TABLES`(14), `MANIFEST_NAME`, `SOCKET_TIMEOUT`(120초 — read 한 번 상한), `ORPHAN_PART_MAX_AGE`(6시간), `DEFAULT_STALE_AFTER`(2), `STALE_AFTER`(테이블별) |
| `CorruptDownload` | 예외 |
| `file_sha256` | `(path, *, chunk=4MiB) -> str` |
| `verify_zip` | `(path) -> None` |
| `stale_threshold` / `is_stale` | `(table) -> int` / `(table, entry) -> bool` |
| `record_check` | `(entry, vendor_modified, *, now) -> dict` |
| `bulk_url` | `(table, *, api_key) -> str` |
| `fetch_listing` | `(*, api_key, opener=urlopen) -> dict[str, str]` |
| `plan_sync` | `(listing) -> (plan, missing)` |
| `read_manifest` / `write_manifest` | `(raw_dir) -> dict` / `(raw_dir, entries) -> None` |
| `needs_download` | `(path, vendor_modified, *, manifest) -> bool` |
| `sweep_orphan_parts` | `(raw_dir, *, max_age) -> list[str]` |
| `download` | `(table, dest, *, api_key, opener) -> (bytes, sha256)` |
| `_display_width` / `_pad` | 표 정렬(한글 2칸) |
| `render_report` | `(manifest, *, missing, fetched, now, failed=None) -> str` |
| `sync` | `(raw_dir, *, api_key, now=None, opener) -> dict` |
| `main` | `(argv=None) -> int` |

## 3. 데이터 흐름 명세

1. **청소**: 6시간 넘은 `.<table>-*.part` 임시 파일 삭제(SIGKILL·컨테이너 정지 잔재).
2. **목록**: `GET {_API_ROOT}/bulk?api_key=...`(60초) → `items` 중 `history == "full"` 만 `{table: modified}`.
3. **계획**: 구독 14개 중 목록에 있는 것은 `plan`, 없는 것은 `missing`(경고만 — 실패 아님).
4. **판정(`needs_download`)**: 파일 없음 / 매니페스트 항목 없음 / `modified` 다름 / 크기 다름 / `sha256` 기록이 있는데 다름 → 받는다. sha 가 없는 옛 항목은 검증 없이 신뢰.
5. **다운로드**: `GET {_API_ROOT}/data/{table}?api_key=..&format=csv&bulk=true`(`bulk=true` 가 없으면 10,000행 JSON 으로 **조용히 잘린다**) → `mkstemp` `.part` 에 4MiB 블록으로 쓰면서 sha256 누적 →
   `Content-Length` 와 받은 바이트 비교(다르면 `OSError`) → `verify_zip`(중앙 디렉터리 읽기·빈 zip 거절) → `chmod 0644` → `os.replace` 로 원자 배치. 예외면 `.part` 삭제 후 재던짐.
6. **매니페스트**: 받았으면 `modified`·`size`·`sha256` 갱신, 받든 안 받든 `record_check`(벤더 `vendor_modified`·`unchanged_streak`·`checked_at`). **테이블마다** 원자적으로 기록(tmp → replace, 0644).
7. **격리**: 테이블 하나의 예외는 `failed` 에 모으고 나머지를 계속.
8. **출력**: 상태 표(테이블·벤더 modified·크기·정체 횟수·판정 ⬇/✓/⚠️/❌), 합계 줄, `✅ 전송 nMB · 새로 받음 n · 확인만 n · 실패 n`. 실패가 있으면 표를 찍은 **뒤** `RuntimeError`(재시도 유도).

## 4. 함수별 상세

### `file_sha256(path, *, chunk)` / `verify_zip(path)`
- 해시는 스트리밍. `verify_zip` 은 `testzip()`(전량 해제) 대신 중앙 디렉터리만 — 절단은 잡고 내부 손상은 못 잡는다.

### `stale_threshold` / `is_stale`
- 테이블별 정체 허용 횟수(일간 2, Form 4·13F 집계 4, 13F 원자료 8, 필드 사전 30). 빌드를 막지 않고 표에만 표시.

### `record_check(entry, vendor_modified, *, now)`
- 입력을 복사해 새 dict. 벤더 값이 같으면 streak +1, 다르면 0. 로컬 파일 필드(`modified`·`size`·`sha256`)는 건드리지 않는다 — 섞으면 안 받고도 최신으로 착각.

### `bulk_url(table, *, api_key)`
- 키가 쿼리스트링에 들어간다. 로그 노출은 `proc.stream_subprocess` 의 마스킹(`api_key=`)에 기대며, 테스트가 "키가 태스크 로그에 안 닿는다" 를 고정한다.

### `fetch_listing(*, api_key, opener)`
- 예외(403 등)는 그대로 올라간다 — 구독 해지 후 첫 단계에서 실패.

### `plan_sync(listing)`
- 누락을 반환값으로 드러낸다(예전엔 조용히 걸러 stocks 하나가 빠져도 몰랐다).

### `read_manifest` / `write_manifest`
- 읽기: 없거나 깨졌으면 `{}`(다시 받으면 된다). 쓰기: 원자적.

### `needs_download(path, vendor_modified, *, manifest)`
- 위 4단계. 매 실행 sha256 을 계산해 14개 전량(~4.6GB)을 디스크에서 읽는다(docstring: 10초 안쪽).

### `sweep_orphan_parts(raw_dir, *, max_age)`
- 나이 조건이 안전장치의 전부(지금 도는 런의 `.part` 보호). `OSError` 는 무시.

### `download(table, dest, *, api_key, opener)`
- 위 5단계. sha256 은 받은 바이트의 자기참조라 전송 손상은 못 잡는다(그래서 `Content-Length`·zip 검증이 있다). `Content-Length` 가 없으면 길이 검증은 건너뛴다.

### `_display_width` / `_pad` / `render_report`
- 한글 2칸 정렬. 보고서는 구독 14개 전부를 훑는다(줄이 빠지면 안 보이는 구멍).

### `sync(raw_dir, *, api_key, now, opener)`
- 위 1~8단계. `now` 기본값은 로컬 시각 `%Y-%m-%dT%H:%M:%S%z`.

### `main(argv)`
- 키가 없으면 2, 아니면 `sync` 후 0.

## 5. 불변식·규약

- **원자성**: zip·매니페스트 모두 임시 파일 → 검증 → `os.replace`. 반쪽 파일이 목적지에 남지 않는다.
- **확인 ≠ 전송**: 매 실행 14개 `checked_at` 이 남는다.
- **낡음은 막지 않는다**: 벌크가 전체 이력을 주므로 다음 실행이 채운다. 막는 것은 손상뿐(게이트는 `sharadar_build`).
- **빈 응답(§5)**: 목록에서 빠진 테이블은 경고만(§6).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Info(운영) | 구독 해지로 꺼짐(`schedule=None`), 돌리면 `fetch_listing` 에서 403 | `dags/daily_sharadar.py` | 의도된 상태(docs/sharadar.md) |
| Low | 벤더 목록이 200 으로 오되 `items` 가 비면(구독 축소·형식 변경) 14개 전부 `missing` 경고만 하고 exit 0 — `download` 는 성공, 뒤 `rebuild` 는 어제 zip 으로 정상 완주 | `plan_sync`·`sync` 가 `missing` 을 실패로 보지 않음 | **신규**(되살릴 때 대상). 수정: `plan` 이 비거나 핵심 테이블(`stocks`·`daily`·`fundamentals`)이 `missing` 이면 예외 |
| Low | `failed` 메시지에 예외 문자열을 그대로 넣는다 — 대부분 URL 을 포함하지 않지만(`HTTPError` 는 "HTTP Error 403: ..."), opener 구현에 따라 URL(키 포함)이 실릴 수 있다. 마스킹은 `stream_subprocess` 단계에 의존 | `sync` 의 `f"{type(exc).__name__}: {exc}"` | 신규(잠재). 테스트가 보고서·로그 마스킹을 고정하고 있어 현재 경로는 안전 |
| Info | `requirements.txt` 의 Sharadar 전용 의존(`scipy`·`tenacity`·`yfinance`)이 꺼진 채 이미지에 남아 있다 | AUDIT L-10 | 이미지 재빌드라 §1 승인 대상 |

## 7. 테스트 커버리지

`tests/test_sharadar_bulk.py`(58건): 다운로드 판정(없음·불변·새 판·사라진 파일·크기·체크섬·옛 항목), 구독 전체 확인·계획·누락·비구독 무시, URL 의 `bulk` 플래그·키 비노출·DSN 마스킹,
매니페스트 왕복·누락·손상·원자성·가독성, streak·`checked_at`·불변 입력·로컬 필드 보존, 정체 임계값, sha256·zip 검증·절단·비 zip, 보고서(전 테이블·다운로드 표시·정체·누락·합계·키 비노출·열 정렬),
`sync`(확인 기록·무전송·콜드 스타트·벤더 누락·표 출력·한 테이블 실패 격리), `Content-Length` 절단, 고아 `.part` 청소·라이브 보호, 소켓 타임아웃 값.

공백: `items` 가 빈 목록일 때의 종료 동작(신규 Low), `main()` 키 없음 → 2.
