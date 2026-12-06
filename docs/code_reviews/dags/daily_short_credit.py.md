# dags/daily_short_credit.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 키움 ka10014(공매도)·ka10013(신용잔고)을 전종목 최근 10일 창으로 받아 `short_selling`·`credit_balance` 에 upsert 한다.
  신용잔고 공시가 T+1~2 지연이라 일봉(16:00)과 분리해 다음 날 오전에 돈다.
- 스케줄: `"0 10 * * 2-6"` — 화~토 10:00 KST(토요일 런이 금요일치를 받는다).
- 켜짐. 쓰는 테이블: `short_selling`, `credit_balance`. 깊이(공매도 ~336일·신용 ~100일)는 `weekly_history_backfill` 몫.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_short_credit` |
| schedule | `0 10 * * 2-6` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_short_credit` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_short_credit** — 키움 로그인 ●, `kiwoom_env()`

```
python -m collectors.short_credit --market all --prod --days 10 --db <timescale_dsn()>
```

- `--days 10`(수집기 기본 100 을 자른다 — 98.6% 같은 값 재기록 churn 제거). 날짜 창은 `storage.date_days_ago(10)`(UTC; 10:00 KST = 01:00 UTC 라 같은 날).
- 외부: 키움 ka10099(유니버스), ka10014·ka10013. 100종목 단위 flush.

## 4. 태스크별 상세

- 하는 일: ~2,630종목 × 2 TR, 실측 ~48분.
- 빈 응답·종목별 실패: 종목별 예외를 `stats["failed"]` 로 세고 끝에 `return 0`(AUDIT H-01). 유니버스가 비어도 성공(H-02). 반쪽 실패(12-04 공매도 59행)는
  헬스체크 `report_short_selling`(전 거래일 행 수 < 최근 10거래일 중앙값 50%)이 잡고, 신용은 `report_coverage`(18:10 전 거래일 누락 수, 표만·임계값 없음)가 본다.
- 실패 시: 10분 뒤 1회 재시도(~48분 다시) → 최종 실패 `alert_task_failure`.

## 5. 불변식·규약

- §4 헬퍼 준수.
- §4 키움 시각: 화~금 10:00~10:48 세션이 평일 10:05 `daily_collection_catchup`, 화 10:10 `weekly_listed_shares`(~48분)의 로그인과 겹친다.
  5분 간격은 **로그인 순간** 만 떼어 놓는다 — 아래 N-07. 토요일 10:00 엔 다른 키움 DAG 가 없다(10:05 `weekly_delisted_stocks` 는 네이버·DART).
  06:30 `daily_finalize`(~07:30, 재시도 최악 ~08:30)와는 안 겹친다.
- §3 쓰기 창: 10일 — 압축 경계 30일 안.
- §5: 빈 응답·전종목 실패를 성공으로 넘긴다(H-01·H-02).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-01 | High | 전종목 실패에도 exit 0 | `collectors.short_credit.main` `return 0` |
| H-02 | High | 빈 유니버스 성공 | `kiwoom_cli.build_universe` |
| M-05 | Medium | 공매도·신용 필드 빈 값 → 0(NULL≠0 위반) | `storage.to_int` |
| 신규 N-07 | Low(확인 필요) | 이 DAG 의 ~48분 세션이 10:05 catchup·화 10:10 listed_shares 로그인과 겹친다. "나중 로그인이 앞 토큰을 무효화한다"(`daily_collection` 주석)가 맞다면 이 세션은 kiwoom-client 의 `return_code 3` 자동 재발급(`TOKEN_ERROR_RETURN_CODES`)으로만 살아남고, 두 세션이 서로 재발급하는 핑퐁이 생길 수 있다. 이미지의 kiwoom-client 버전에 그 재발급이 있는지 확인이 필요하다(형제 venv 에서만 확인) | `weekly_listed_shares` docstring, `daily_collection.collect_sector` 주석 |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 걸리면 키움 토큰을 붙잡은 채 다음 날 10:00 런까지 막는다 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_short_credit_resume.py`(수집기 resume-depth 등). 헬스체크 `report_short_selling` 을 가짜 docker 로 도는 하네스 테스트는 없다.
- 공백: 실패율→종료코드(H-01) 테스트 없음, DAG 인자(`--days 10`) 고정 테스트 없음, 키움 시각 겹침을 기계적으로 막는 검사 없음.
