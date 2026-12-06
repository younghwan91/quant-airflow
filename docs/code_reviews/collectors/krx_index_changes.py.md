# collectors/krx_index_changes.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: index.krx.co.kr "지수운영공지" 게시판(MKD01040000, 무로그인)을 훑어 (1) 모든 공지 원문을 `index_notices` 에, (2) 대표지수 **정기변경 본 공지**의 첨부 엑셀을
  표준 라이브러리(zip + XML)로 읽어 지수별 편입·편출을 `index_changes`, 변경 후 전체 명단을 `index_constituents` 에 넣는다(migration 021). 수시변경은 구조화하지 않는다.
- **호출자**: `dags/daily_index_notices.py`(평일 18:30 KST, `--db` 만).
- **운영 상태**: 가동 중. 매 실행 게시판 전체(2015-01~, ~75쪽 × 0.4초)를 훑는다.

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | 필수 | DSN/sqlite | `timescale_dsn()` |

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| 상수 | `BBS`, `BASE`, `REFERER`, `FILE_SERVER`, `UA`, `MIN_INTERVAL`(0.4초) |
| `INDEX_NAMES` | (정규식, 저장 이름) — KOSPI200·KOSDAQ150·KRX300·KOSPI100·KOSPI50 |
| `_NOT_MAIN` | 파생·섹터·전략지수 제목 배제 정규식 |
| `_ISIN`, `_SHORT` | ISIN(12자) / 단축코드(6자, 2021-06 엑셀) |
| `INDEX_SIZE` | 지수별 명단 크기(200/150/300/100/50) |
| `_EFFECTIVE` | `'YY.M.D(요일)` 정규식 |
| `is_periodic_main` | `(title) -> bool` |
| `index_name` | `(text) -> str \| None` |
| `effective_date` | `(body) -> date` |
| `_col` | `(ref: str) -> int` |
| `read_xlsx` | `(data: bytes) -> list[(sheet_name, grid)]` |
| `_member` | `(row, i) -> (code, isin \| None, name) \| None` |
| `parse_changes` | `(grid) -> list[(action, code, isin, name)]` |
| `parse_members` | `(grid) -> list[(code, isin, name)]` |
| `parse_workbook` | `(sheets) -> ({지수: 변경}, {지수: 명단})` |
| `Board` | `__init__(request=None, sleep, clock)`, `_call`, `posts(start="20150101", end=None)`, `body(seq)`, `files(seq)`, `download(seq, file_seq)` |
| `collect` | `(con, board, *, now=None) -> dict[str, int]` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **기존 상태**: `index_notices.bbs_seq` 집합(`have`), `index_constituents` 에 명단이 있는 `bbs_seq` 집합(`loaded`).
2. **목록(`Board.posts`)**: `POST /board/MKD01040000/list`(curPage 1..999, `startDate=20150101`, `endDate=오늘(UTC 날짜)`), 정규식으로 `(글번호, 제목, 게시일)`. 새 글이 하나도 없는 쪽에서 멈춤. 요청 시작 간격 ≥ 0.4초, httpx 30초, `raise_for_status`.
3. **선별**: 이미 있는 글은 건너뛰되, 정기변경 본 공지인데 명단이 아직 없으면 다시 처리.
4. **본문·첨부**: `POST /view`(HTML → `<br>` 줄바꿈, 태그 제거, "작성자"~"인기게시글" 구간, 공백 정리), `POST /list?cmd=filelist`(첨부 `(file_seq, 이름)`).
5. **공지 저장**: 새 글이면 `INSERT INTO index_notices(bbs_seq, posted_date, title, body, attachments(줄바꿈 이름), fetched_at(UTC ISO))` — `execute` 가 즉시 커밋.
6. **정기변경 처리**: 첫 `.xlsx` 첨부(없으면 예외) → `effective_date(body)`(본문 첫 `'YY.M.D(요일)`, 없으면 예외 — 틀린 날짜보다 없는 게 낫다) →
   `GET /contents/COM/GenerateOTP.jspx`(1회용 코드) → `POST file.krx.co.kr/download.jspx` → `read_xlsx` → `parse_workbook`.
   명단 시트가 없으면 예외, 명단 크기가 `INDEX_SIZE` 와 다르면 예외.
7. **저장**: `insert_index_changes`(PK `(index_name, effective_date, action, code)` DO NOTHING) → `insert_index_constituents`(PK `(index_name, effective_date, code)` DO NOTHING). 명단을 **마지막에** — 재실행은 "명단이 있나" 로 완료를 판단한다.
   `announce_date = 게시일`(시각 없음), `effective_date = 정기변경일`(그날부터 새 구성 — 패시브 매매는 전 거래일 종가).
8. **출력**: 정기변경마다 `<게시일> #seq → 시행 <날짜>: KOSPI200 +n/-m, ...`, 끝에 `posts N | new_notices N | periodic N | changes N | members N`. exit 0(예외 시 1).

## 4. 함수별 상세

### `is_periodic_main(title)`
- "정기변경" + (KOSPI/코스피/KOSDAQ/코스닥) 200|150 + `_NOT_MAIN` 이 없음. KRX300·KOSPI100·50 은 같은 공지의 시트로 들어온다.

### `index_name(text)`
- `INDEX_NAMES` 순서대로 첫 매치. "KOSPI 200" 이 "KOSPI 100/50" 보다 먼저라 오분류 없음.

### `effective_date(body)`
- HTML 엔티티를 두 번 해제(이중 인코딩 대비) 후 첫 매치, `2000 + yy`. 본문에 다른 날짜(예: 공고일)가 같은 형식으로 먼저 나오면 그것을 시행일로 잡는다 — 형식 `(요일)` 을 요구해 위험을 줄였다.

### `_col(ref)` / `read_xlsx(data)`
- 셀 참조 `"AB12"` → 0 기반 열 번호. 공유 문자열·inline 문자열·숫자 셀 지원, 빈 칸은 `""`. 숫자 셀로 저장된 코드는 앞 0 이 사라질 수 있다 — 명단 크기 검사가 그걸 잡는다(`INDEX_SIZE` 주석).
- 시트 경로는 `workbook.xml.rels` 로 해석. 예외: 손상 zip·누락 파트는 그대로 올라간다.

### `_member(row, i)`
- i 칸이 ISIN 이면 `(cell[3:9], cell, 이름)`(KR7 + 6자리 + …), 단축코드면 `(cell, None, 이름)`. 이름은 오른쪽 칸.

### `parse_changes(grid)`
- 편입 칸(편입·신규·선정)과 제외 칸(제외·편출)이 **따로** 있는 첫 행을 머리행으로. 머리행이 없으면 명단 형태 행이 있는지 보고 없으면 `[]`(교체 0종목 시트), 있으면 예외.
- 머리행 아래 모든 행에서 두 열의 코드를 읽는다.

### `parse_members(grid)`
- 모든 칸에서 코드 패턴을 찾는다 — 6자리 숫자 셀(예: 수량·금액)이 단축코드 패턴에 걸릴 수 있지만 `INDEX_SIZE` 검사가 막는다.

### `parse_workbook(sheets)`
- 시트명으로 지수·종류 판별. "구성종목" 이면서 교체/변경/편출입이 아니면 명단, 아니면 변경.

### `Board`
- `_call`: 간격 → 요청 → `raise_for_status`. `posts`: 위 2단계 — 1,000쪽 상한. `body`/`files`/`download`: 위 4·6단계.

### `collect(con, board, *, now)`
- 위 1~7단계. 정기변경 처리 중 예외면 그 공지 원문은 이미 커밋돼 있고, 다음 실행이 `periodic and not loaded` 로 다시 시도한다.

### `main()`
- `connect` → `collect(Board())` → 출력 → 0. `con.close()` 없음.

## 5. 불변식·규약

- **멱등**: 공지는 `bbs_seq` 존재 시 스킵, 변경·명단은 DO NOTHING, 명단 존재로 완료 판정.
- **point-in-time**: `announce_date`(게시일)과 `effective_date`(시행일)를 따로 둔다. 시각이 없어 장중 공지인지 모른다.
- **원문 보존**: 공지는 처음 받은 판을 고정 — 사후 수정은 반영하지 않는다.
- **빈 응답(§5)**: 정기변경 쪽은 엄격(xlsx 없음·시행일 없음·명단 없음·크기 불일치 모두 예외). 게시판 목록 0건은 가드 없음(§6).

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | 게시판 목록이 0건이어도 `posts 0 | new_notices 0 ...` 로 성공 — 게시판 HTML 이 바뀌어 `posts()` 정규식이 하나도 안 맞으면 매일 초록으로 아무것도 안 받는다. 평소 `new_notices 0` 은 정상이지만 `posts 0`(2015 이후 목록 ~75쪽이 있는 게시판에서 0건)은 정상일 수 없다 | `Board.posts` 의 `re.findall(...)` 이 비면 즉시 `break`, `collect`·`main` 에 `posts == 0` 가드 없음 | **신규**(§5 "새 수집기는 빈 응답에 예외"). 수정: `if stats["posts"] == 0: raise RuntimeError(...)` |
| Low | 공지 목록 기간 `endDate` 가 UTC 날짜 — 18:30 KST 실행이라 같은 날 | `Board.posts` 의 `dt.date.today()` | AUDIT C-01 부류, 실행 시각상 무영향 |
| Low | 매 실행 게시판 전 쪽(~75쪽)을 다시 훑는다 — 새 글은 1쪽에 있는데 전 기간 목록을 매일 받는다 | `posts` 가 "새 글이 없는 쪽" 에서만 멈춤(처음 실행 기준 `found` 는 비어 있다) | 신규(효율). 실행 ~30초라 허용. `have` 에 모두 있는 쪽에서 멈추면 1~2쪽으로 준다 |
| Info | 정기변경 공지의 사후 정정(첨부 교체)은 반영되지 않는다 — 명단이 한 번 들어가면 `loaded` 라 다시 안 읽는다 | `collect` 의 `loaded` | 문서화. 정정 공지는 새 글로 올라오면 `is_periodic_main` 에 따라 별도 처리 |

## 7. 테스트 커버리지

`tests/test_krx_index_changes.py`(7건): `is_periodic_main`, `effective_date` 정상·없음 예외, `parse_changes`(ISIN·단축코드·빈 시트), 짧은 명단 거절, `read_xlsx` 왕복,
`collect`(공지·변경·명단 기록과 재개).

공백: `posts` 0건(신규 Medium), `Board` 의 페이지 루프·간격, `body` 정리 규칙, `download` OTP 흐름, 숫자 셀 코드.
