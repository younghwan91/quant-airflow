# collectors/wics.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: wiseindex `GetIndexComponets` 로 WICS 섹터(G10..G55)·산업군 중분류(:data:`INDUSTRIES` 28개)·WI26(:data:`WI26` 26개)
  구성을 **주마다 첫 거래일** 스냅숏으로 받아 `wics_membership`(migration 020)에 둔다. 원천이 과거 날짜(`dt`)에 **그날의** 구성으로 답해 point-in-time 이다.
- **호출자**: `dags/weekly_wics.py`(화 18:25 KST) `--since 2026-10-01`(백필 완료, 최근 창만).
- **운영 상태**: 가동 중. 2026-11-02 전엔 DAG 가 없어 10-13~10-27 이 비었다(docs/schema.md).

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | 필수 | DSN/sqlite | `timescale_dsn()` |
| `--since` | `2019-01-01` | 시작일 | `2026-10-01` |
| `--until` | `dt.date.today()`(파싱 시점, UTC 날짜) | 끝일 | — |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| `URL`, `UA`, `MIN_INTERVAL`(0.3초), `SOURCE`(`wiseindex`) | 상수 |
| `SECTORS`, `INDUSTRIES`, `WI26` | 고정 코드 튜플(2026-10-12 실측으로 응답이 있던 코드) |
| `_strip` | `(name) -> str \| None` |
| `week_starts` | `(days: Iterable[date]) -> list[date]` |
| `Fetcher` | `__init__(get=None, sleep=time.sleep, clock=time.monotonic)`, `members(day, sec_cd) -> list[dict]`, 속성 `calls` |
| `snapshot` | `(fetcher, day) -> (rows, unassigned)` |
| `_as_date` | `(v) -> date` |
| `collect` | `(con, fetcher, *, since, until) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **거래일 달력**: `SELECT date FROM daily_bars WHERE code='005930' AND date BETWEEN since AND until` → `week_starts`(ISO 주마다 최소 날짜).
2. **재개**: `SELECT DISTINCT date FROM wics_membership` 에 이미 있는 날짜는 건너뛴다.
3. **입력**: 날짜마다 `GET https://www.wiseindex.com/Index/GetIndexComponets?ceil_yn=0&dt=YYYYMMDD&sec_cd=<코드>` — 섹터 10 + 중분류 28 + WI26 26 = 64요청/일,
   요청 시작 간격 ≥ 0.3초(단조 시계), httpx 타임아웃 30초, 재시도 없음, `raise_for_status()`.
4. **파싱**: 응답 JSON `list` 의 원소마다 `CMP_CD`(종목코드). 섹터 응답은 `SEC_CD`(없으면 요청 코드)·`SEC_NM_KOR`, 중분류·WI26 응답은 요청 코드와 `IDX_NM_KOR`.
   이름은 `"WICS "`·`"WI26 "` 접두 제거. **섹터는 반드시 섹터 지수 응답에서** — WI26 응답의 `SEC_CD` 는 지수의 섹터다.
5. **조인**: 섹터 구성원마다 중분류·WI26 을 붙인다. 둘 다 없으면 `unassigned` 로 세고 경고(새 코드가 생겼다는 뜻). 섹터에 없는 종목(스팩·리츠 등)은 행이 없다.
6. **가드**: 그날 섹터 응답 10개가 통째로 비면 `RuntimeError`(§5).
7. **저장**: `upsert_wics_membership` → `_upsert(wics_membership, [date, code, sector_cd, sector_nm, industry_cd, industry_nm, wi26_cd, wi26_nm, source], pk=(date, code))` DO UPDATE. 날짜 단위로 커밋.
8. **출력**: 경고 줄, 10주마다 진행률, 끝에 `weeks N | already N | written N | rows N | unassigned N`. exit 0.

## 4. 함수별 상세

### `_strip(name)`
- None/빈 문자열은 그대로. 접두 둘을 차례로 떼고 strip.

### `week_starts(days)`
- 정렬 후 `isocalendar()[:2]`(연, 주)마다 첫 날. 반환 정렬. 연말 ISO 주가 다음 해로 넘어가도 `(연, 주)` 키라 안전.

### `Fetcher`
- `get` 주입이 없으면 httpx `Client`(UA, 30초)를 만들고 닫지 않는다(프로세스 수명).
- `members`: 간격 대기 → `_last` 갱신 → `calls += 1` → GET → `raise_for_status` → `(r.json() or {}).get("list") or []`.
- 실패 경로: HTTP 오류·JSON 디코드 오류는 예외로 전체 실행 중단(그때까지의 날짜는 이미 커밋).

### `snapshot(fetcher, day)`
- 위 4~6단계. 같은 종목이 여러 중분류/WI26 응답에 나오면 **나중 코드가 이긴다**(dict 덮어쓰기, 튜플 순서 의존).
- `x["CMP_CD"]` 키가 없으면 `KeyError`.

### `_as_date(v)`
- `date` 면 그대로(Postgres), 아니면 앞 10자 ISO 파싱(sqlite TEXT).

### `collect(con, fetcher, *, since, until)`
- 위 1·2·7단계. `stats` = weeks·already·written·rows·unassigned.
- `have` 는 날짜만 본다 — 그 날짜의 스냅숏이 **완전한지**는 보지 않는다(§6).

### `main()`
- 인자 파싱 → `connect` → `collect(Fetcher())` → 출력 → 0.

## 5. 불변식·규약

- **멱등**: `(date, code)` upsert, 이미 있는 날짜 스킵.
- **point-in-time**: 원천이 그날 구성으로 답한다(NC 036570: 2019 G45 → 2026 G50). 주 첫 거래일 스냅숏이라 주중 변경은 다음 주에 보인다.
- **NULL ≠ 0**: 중분류·WI26 이 없으면 NULL(2019 미디어 중분류 없음, 2026 WI26 90종목 빠짐).
- **빈 응답(§5)**: 섹터 전부 비면 예외. 일부 섹터만 비는 경우는 가드 없음.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | 섹터 10개 중 일부만 빈 응답이어도(원천 일시 오류) 그 날짜를 쓰고 끝나며, 다음 실행은 `have` 에 날짜가 있어 **다시 받지 않는다** — 해당 섹터 종목이 그 주 스냅숏에서 영구 누락 | `snapshot` 의 `if not sector` 만 검사; `collect` 의 `have` 가 날짜 단위 | **신규**. 수정: 섹터별 0건이면 예외(섹터 10개는 상시 구성원이 있다), 또는 직전 스냅숏 대비 종목 수가 크게 줄면 예외 |
| Low | 새 중분류·WI26 코드가 생기면 `unassigned` 경고만 하고 계속 — 고정 튜플이라 자동으로 따라가지 않는다 | `INDUSTRIES`·`WI26` 상수 | 신규(문서화). 경고가 `print` 뿐이라 태스크는 초록 — 경고 문자열을 헬스체크/알림이 보지 않는다 |
| Info | `--until` 기본값이 UTC 날짜 — 18:25 KST 실행이라 같은 날 | `dt.date.today()` | AUDIT C-01 의 부류지만 실행 시각상 무영향 |

## 7. 테스트 커버리지

`tests/test_wics.py`(5건): `week_starts`, `snapshot` 섹터·중분류 조인과 `unassigned`, 둘 다 없는 구성원 집계, 빈 거래일 예외, `collect` 의 기존 날짜 스킵.

공백: `Fetcher` 간격 대기·`raise_for_status`, 일부 섹터만 빈 경우, `main()`.
