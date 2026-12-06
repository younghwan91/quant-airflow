# dags/daily_index_notices.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: KRX 지수운영공지 게시판(index.krx.co.kr, 무로그인)의 새 글을 `index_notices` 에 원문으로, 대표지수(KOSPI 200·KOSDAQ 150·KRX 300)
  정기변경 공지는 첨부 엑셀을 파싱해 `index_changes`·`index_constituents` 에 넣는다(migration 021). swing-it 편입 전진 모의매매가 발표 당일 밤 읽는다.
- 스케줄: `"30 18 * * 1-5"` — 평일 18:30 KST(2026-10-12 사용자 승인으로 주 1회에서 변경).
- 켜짐. 쓰는 테이블: `index_notices`, `index_changes`, `index_constituents`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_index_notices` |
| schedule | `30 18 * * 1-5` |
| start_date | 2026-10-01 KST(첫 구간 규칙 — 10-12 로 뒀다가 생성 당일 런이 빠진 전례) |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `index`, `reference`, `daily` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_index_notices` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_index_notices** — 키움 없음, 자격증명 주입 없음

```
python -m collectors.krx_index_changes --db <timescale_dsn()>
```

- 외부: `Board.posts()` — 2015-01-01~오늘 목록 페이지를 새 글이 안 나올 때까지(~75쪽 × 0.4초), 새 글이면 `body`·`files`, 정기변경이면
  OTP 발급 → 첨부 xlsx 다운로드.
- 읽는 것: `index_notices.bbs_seq`(있는 글), `index_constituents.bbs_seq`(명단까지 끝난 공지).
- 쓰는 것: `index_notices`(INSERT, `fetched_at` 은 UTC aware), `index_changes`·`index_constituents`(insert-or-nothing). 명단을 맨 나중에 넣어
  "명단이 있나" 가 재개 표시다.

## 4. 태스크별 상세

- 하는 일: 평소엔 목록만 훑고 끝(~30초). 정기변경 공지가 새로 오면 엑셀 파싱.
- 실패 시: 정기변경 공지에 xlsx 가 없거나 구성종목 시트를 못 읽으면 `RuntimeError` → 10분 뒤 재시도 → 최종 실패 `alert_task_failure`.
  재실행은 명단 없는 공지만 다시 본다(멱등).
- 빈 응답: 목록 페이지 정규식이 하나도 안 맞으면(게시판 레이아웃 변경·차단 페이지) `posts()` 가 첫 쪽에서 `break` 하고 빈 목록을 돌려준다 →
  `posts 0` 으로 exit 0. 아래 신규 N-20.

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관 — 시각 규약 대상 아님. 18:25 `weekly_wics`(화)와 가깝지만 원천이 다르다.
- §3 멱등: 있는 글 건너뜀, 변경·명단은 DO NOTHING.
- §3 시간대: 18:30 KST = 09:30 UTC 라 `date.today()` 가 KST 와 같은 날(C-01 무영향).
- §5: 정기변경 첨부 이상은 예외로 터뜨리지만, 목록 0건은 성공으로 넘긴다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-20 | Medium | 목록 0건 = 성공. 게시판 HTML 이 바뀌어 `posts()` 정규식이 안 맞으면 매일 `posts 0` exit 0 으로 초록이고, 6·12월 정기변경 발표를 통째로 놓친다(swing-it 편입 모의매매가 발표 당일 진입). 2015~ 전 기간 목록이 0건일 수는 없으니 `stats["posts"] == 0` 이면 예외가 맞다(§5) | `collectors.krx_index_changes.Board.posts`·`collect`·`main` |
| 신규 N-02 | Medium | 18:30 시작이라 18:10 헬스체크 뒤 — 최종 실패가 어떤 헬스체크 로그에도 안 나온다(웹훅 없으면 `alerts.log` 만). 이 테이블 신선도 점검도 없다 | `daily_health_check.sh` `report_failures` |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 목록 1,000쪽 상한 루프·HTTP 걸림이면 무한 running | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_krx_index_changes.py`: 정기변경 판정, 시행일 파싱·누락 예외, 엑셀 파싱·짧은 명단 거부, xlsx 왕복, `collect` 적재·재개.
- 공백: 목록 0건(N-20) 테스트 없음 — 지금 동작(성공)을 고정하는 테스트도, 막는 테스트도 없다.
