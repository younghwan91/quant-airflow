# dags/daily_naver_research.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 네이버 m.stock 증권사 리포트 목록(`/api/research/company`, 최신순)을 최근 10일치만 넘기며 새 `research_id` 의 상세(의견·목표가)를
  `naver_research_reports`(032·035)에 넣는다.
- 스케줄: `"40 5 * * *"` — **매일** 05:40 KST(리포트가 주말에도 가끔 올라온다). swing-it 전진 팔 `leader_M_ana` 가 07:43 에 읽고,
  06:30 `daily_finalize` 전에 끝낸다.
- 켜짐. 쓰는 테이블: `naver_research_reports`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_naver_research` |
| schedule | `40 5 * * *` |
| start_date | 2026-10-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `naver` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_research` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_research** — 키움 없음, 자격증명 주입 없음

```
python -m collectors.naver_mstock research-daily --days 10 --db <timescale_dsn()>
```

- `run_daily`: `since = date.today() - 10일` → `naver_research_reports WHERE write_date >= since` 로 아는 id 를 모으고, 목록을 `since` 까지 넘기며
  새 id 만 상세 조회 → `_upsert(..., pk_cols=("research_id",))`.
- 외부: 네이버 m.stock API(무인증, `naver_mstock.get_json` — 타임아웃·재시도).

## 4. 태스크별 상세

- 하는 일: 목록 몇 페이지 + 새 리포트 수(하루 ~100) 상세.
- 빈 응답: 목록 자체가 0건이면 `SystemExit`(§5 준수). 새 리포트 0건(휴일)은 정상.
- 실패 시: 10분 뒤 1회 재시도(05:50) → 최종 실패 `alert_task_failure`. 07:43 소비자보다 충분히 앞선다.
- 429: `get_json` 이 4xx 전부를 `None`(자료 없음)으로 돌려, 상세가 429 면 의견·목표가가 NULL 인 행이 저장되고 다음 런은 그 id 를 "이미 앎" 으로
  건너뛴다(AUDIT M-02) — 10일 재훑기 창이 이걸 고치지 못한다.

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관.
- §3 시간대(C-01): 05:40 KST = 전날 20:40 UTC 라 컨테이너 `date.today()` 가 KST 보다 하루 이르다. `since` 가 하루 더 과거로 가 창이
  11일이 될 뿐이라 결과에 해는 없다(아는 id 는 상세를 다시 받지 않는다). 수집기가 `today` 로 무엇을 찍는 경로(`run` 의 `mark_checked`)는
  백필 모드 전용이고 이 DAG 는 타지 않는다.
- §3 NULL≠0: M-02 가 고쳐지기 전까지 NULL 목표가가 "모름" 이 아니라 "영구 미수집" 이 된다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-02 | Medium | 429 를 자료 없음으로 보고 NULL 상세를 영구 저장 | `collectors.naver_mstock.get_json`·`fetch_recent_research` |
| C-01 | 정보(무해) | UTC 날짜라 창이 하루 넓어질 뿐 | `naver_mstock.run_daily` `date.today()` |
| 신규 N-03 | Medium | `execution_timeout` 없음 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| — | 정보 | `naver_research_reports` 신선도 점검 없음 — 실패는 태스크 상태로만, 11:35 헬스체크 `report_failures` 가 잡는다 | `daily_health_check.sh` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_naver_mstock.py` 가 수집기를 본다.
- 공백: 429 분류(M-02) 테스트 없음. DAG 인자 고정 테스트 없음.
