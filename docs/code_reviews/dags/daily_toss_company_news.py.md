# dags/daily_toss_company_news.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 전 거래일 거래대금 상위 300종목(069500 제외)의 토스 종목별 뉴스를, 실패 없이 끝난 마지막 런 날짜부터 다시 받아
  `news_articles` + `news_company_feed` 에 넣고 런 원장 `news_company_feed_fetches` 를 남긴다(migration 015).
- 스케줄: **`schedule=None`(2026-12-07, #62)** — 옛 `"10 17 * * 1-5"`, 평일 17:10 KST(장 마감 뒤 하루치 기사가 다 나온 다음, 옛 rlnews 크론 종료 ~16:45 뒤).
- **꺼짐(2026-12-07, #62)** — 2026-10-30 부터 토스가 비브라우저 요청을 400 `invalid-client-state` 로 막아 매 런 실패했다(우회하지 않는다).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_toss_company_news` |
| schedule | `10 17 * * 1-5` |
| start_date | 2026-10-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `news` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_company_news` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_company_news** — 키움 없음, 자격증명 주입 없음(토스 공개 엔드포인트)

```
python -m collectors.news_toss_company --db <timescale_dsn()>
```

- 읽는 것: `daily_bars`(전 거래일 거래대금 순위 — 없으면 `RuntimeError`), `news_company_feed_fetches`(마지막 done 날짜).
- 쓰는 것: `news_articles`(`source='toss'`), `news_company_feed`, `news_company_feed_fetches`(종목별 결과).
- 외부: 토스 종목별 피드(krx-news-client `TossBlockedError`·`BLOCKED_ERROR_CODE`). 날짜 기준은 `dt.datetime.now(KST)` — C-01 무관.

## 4. 태스크별 상세

- 하는 일: 종목마다 페이지를 넘기며 기사 적재, ~14분.
- 빈·이상 응답: 400 이 차단 본문이면 `TossBlockedError`, 예상 밖 형식·HTTP 오류는 `RuntimeError`, 종목 실패가 있으면 목록과 함께 `RuntimeError`,
  모든 종목 0건이면 `RuntimeError`("응답 형식이 바뀌었거나 차단됐다"). 차단은 원장을 쓴 뒤 다시 올려 태스크를 실패시킨다 — §5 를 잘 지킨다.
- 실패 시: 10분 뒤 1회 재시도(같은 차단으로 또 실패) → 최종 실패 `alert_task_failure`. 18:10 헬스체크 `report_failures` 와
  `report_toss_news_freshness`(원장 마지막 done 이 전 거래일보다 묵음)가 매번 경보한다. (#62 이후 DAG 가 꺼져 해당 없음.)

## 5. 불변식·규약

- §4 헬퍼 준수, 키움 무관.
- §3 멱등: 기사·피드 upsert, 원장으로 재개.
- §5: 빈 응답을 예외로, 신선도 감시까지 있다.
- §5 "같은 응답이면 같은 곳에서 터지는 실패는 재시도로 안 낫는다" — 차단은 재시도가 의미 없지만 `DEFAULT_TASK_KW` 의 retries=1 을 그대로 쓴다(10분 낭비, 해는 없다).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-04 | Medium | **해결(#62, 2026-12-07)**: `schedule=None` 으로 껐고 헬스체크 `report_toss_news_freshness` 를 지웠다 — 원래: 토스 차단(10-30~)으로 매 평일 최종 실패 → 알림이 상시 켜져 있다. `daily_news`·`premarket_news_judgment` 의 토스 태스크까지 평일 하루 실패 4건 + 헬스체크 경보가 매 실행 울려 새 실패가 묻힌다. 차단이 풀릴 전망이 없으면 `schedule=None`(수집 대상 축소 — §1 승인 사항)으로 끄고 헬스체크 신선도 경보도 같이 정리하는 결정이 필요하다 | `collect_company_news`, `daily_health_check.sh` `report_toss_news_freshness` |
| 신규 N-03 | Medium | `execution_timeout` 없음 | `@task(**DEFAULT_TASK_KW)` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: DSN 명령줄 노출 | `"--db", timescale_dsn()` |
| — | 정보 | docstring 의 "옛 16:30 rlnews 크론을 병행 확인 뒤 지운다" 는 아직 열린 일(메모리 "토스 종목별 뉴스 DB 이전") | 모듈 docstring |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐.
- `tests/test_news_toss_company.py`(수집기 차단·실패 분류), `tests/test_dag_trigger_rules.py`(`schedule=None` 고정; 헬스체크 신선도 테스트는 #62 에서 점검과 함께 지웠다).
- 공백: DAG 자체 테스트 없음(인자가 `--db` 뿐이라 위험은 작다).
