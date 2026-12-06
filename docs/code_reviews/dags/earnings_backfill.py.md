# dags/earnings_backfill.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: `daily_bars` 전 종목의 DART 분기 실적 **전체 이력**(2016~)을 `earnings` 에 백필한다. 이미 있는 (code, period)는 건너뛰어,
  실제로는 신규 상장·폐지 종목 백필분처럼 새로 생긴 조합만 채운다. 최신 분기 유지는 `daily_earnings` 몫.
- 스케줄: `"0 10 * * 0"` — **매주 일요일 10:00 KST**(데코레이터 주석·`docs/guide.md` 와 일치; 모듈 docstring 의 "월 1회" 는 낡음).
- 켜짐. 쓰는 테이블: `earnings`(`knowledge_date = avail`).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `earnings_backfill` |
| schedule | `0 10 * * 0` |
| start_date | 2026-07-12 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `earnings`, `backfill` |
| 모듈 상수 | `FROM_YEAR = "2016"`(주석: 사용자 확인 전 기본값) |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_earnings_backfill` | `retries=2, retry_delay=30분`(의도적으로 다름), timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_earnings_backfill** — 키움 없음, `dart_env()`

```
python -m collectors.dart_earnings --db-table --multi-batch --all-codes --from-year 2016 --knowledge-date avail --db <timescale_dsn()>
```

- `--multi-batch`: fnlttMultiAcnt 100종목 묶음(215분 → 2분 24초 실측). `--knowledge-date avail`: 분기말 +45/90일(`avail`)을 `knowledge_date` 로 찍는다.
- 날짜: `datetime.now()`(UTC; 일 10:00 KST = 01:00 UTC 라 같은 날).
- 외부: DART corpCode·fnlttMultiAcnt. 읽는 것: `daily_bars`(유니버스), `earnings`(있는 조합).

## 4. 태스크별 상세

- 하는 일: 대상 (종목, 분기) = 현재 유니버스 × 2016~현재 − 이미 있는 조합. 2016 년에 상장 안 했던 종목의 조합은 영원히 대상으로 남지만 묶음
  조회라 비용이 작다.
- 빈 응답: corp_codes 전 키 빈 응답은 `RuntimeError`, 묶음 경로에서 버려진 묶음이 있으면 `return 1`.
- 실패 시: 30분 간격 2회 재시도(corp_map 부트스트랩의 일시 네트워크 오류용) → 최종 실패 `alert_task_failure`. 일한도(020) 소진이면 재시도도 실패하고
  다음 일요일이 이어받는다(docstring 의 "다음날 18:00 스케줄" 은 틀린 서술).

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관. 일 11:00 `weekly_history_backfill`(키움)과 1시간 분리.
- §3 point-in-time: 과거 백필이라 `--knowledge-date avail` 을 넘긴다(CLAUDE.md §3 규약 그대로). 정정 재조회(`--corrections-days`)를 넣지 않은 이유
  (정정값이 원 공시일로 찍혀 lookahead)도 `daily_earnings` 주석에 있다.
- 그러나 `avail` 은 **법정 마감일**이지 실제 접수일이 아니다 — 늦게 낸 실적에 마감일이 찍혀 lookahead 가 된다(AUDIT M-01).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-01 | Medium | 늦게 낸 실적(예: 반기보고서를 마감 뒤 낸 종목)에 `knowledge_date = avail`(마감일). `earnings_disclosures` 가 이제 매일 채워지니 `max(avail, 실제 접수일)` 로 | `collectors.dart_earnings` `kd = avail if knowledge_date == "avail"` |
| 신규 N-13 | Low | docstring 낡음 — "월 1회(매월 1일 10:00 KST)로 내린 이유"(실제 매주 일), "어차피 다음날 18:00 스케줄이 이어받음"(18:00 런 없음), `wait_and_stop.sh` 가동 창 서술(24/7 전환으로 무의미), 데코레이터 주석 "스택 기동(cron 10:00) 직후" | 모듈 docstring, `@dag` 주석 |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 과거 3.5시간짜리 실행 전례가 있는 DAG다 | `@task(retries=2, …)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| — | 정보 | `FROM_YEAR` 주석 "사용자 확인 필요한 기본값" 이 계속 미해결로 남아 있다. 2016 이전 실적은 `earnings_dart_doc`(034, 원문 파싱, 정의가 달라 안 섞는다)이 맡으므로 2016 시작은 지금 구조와 맞다 — 주석만 정리 대상 | `FROM_YEAR` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_dart_earnings.py`, `tests/test_dart_knowledge_date.py`(avail/today 분기).
- 공백: `--knowledge-date avail` 을 DAG 가 넘기는지 고정하는 테스트 없음 — 주석이 "콜렉터에 플래그를 만들고 DAG 가 안 넘기는 실수의 반복" 을
  두 번 적었는데, 그 재발을 막는 AST 테스트(`test_data_checks.test_daily_finalize_check_task_shape` 같은)가 이 DAG 엔 없다.
