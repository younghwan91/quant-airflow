# dags/premarket_news_judgment.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 09:00 개장 전 시가 진입 판단용으로 토스 뉴스·DART 공시를 수집하고 Claude 판정을 만든다. 수집 태스크는 `daily_news` 와 같다
  (자연키 upsert 라 반복 안전). 판정은 `news_judgments` 의 upsert 키 덕에 `daily_news` 와 중복되지 않는다(docstring).
- 스케줄: `"45 8 * * 1-5"` — 평일 08:45 KST.
- 켜짐. 쓰는 테이블: `news_articles`·`news_article_tickers`, `disclosures`, `news_judgments`·`news_judge_batches`.
- **상태(#62, 2026-12-07)**: `collect_toss_news` 태스크를 뺐다 — DART 공시 → 판정만 남는다. 그 전(#53): 토스 차단(2026-10-30~)으로 `collect_toss_news` 는 매일 최종 실패했지만 `judge_news` 가 `all_done` 이라 DART 공시·남은 기사 판정은 돈다(런은 빨갛게 남는다).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `premarket_news_judgment` |
| schedule | `45 8 * * 1-5` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `news`, `llm` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_toss_news` | `DEFAULT_TASK_KW`(retries=1, 10분) | 시작 |
| `collect_dart_disclosures` | `DEFAULT_TASK_KW` | 시작(병렬) |
| `judge_news` | `{**DEFAULT_TASK_KW, "trigger_rule": "all_done"}` | `[collect_toss_news, collect_dart_disclosures] >>` |

## 3. 데이터 흐름 명세

명령·자격증명·테이블은 `daily_news` 와 글자 그대로 같다.

```
python -m collectors.news_toss  --db <timescale_dsn()>                  # env 상속, 자격증명 없음
python -m collectors.news_dart  --db <timescale_dsn()>                  # dart_env()
python -m collectors.news_judge --db <timescale_dsn()>                  # claude_env()
```

- `--today` 를 넘기지 않는다. `news_judge` 는 `datetime.now()`(컨테이너 UTC)로 `today` 를 정하고 그것이 `news_judgments.knowledge_date` 가 된다.
  08:45 KST = 전날 23:45 UTC 라 **knowledge_date 가 하루 이르다**(AUDIT C-01). `cutoff`·`since` 창도 하루 밀린다.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `collect_toss_news` | 하이라이트 스냅샷 | 차단 → 예외 → 08:55 재시도 → 최종 실패 콜백(평일 매일) |
| `collect_dart_disclosures` | 밤사이·장전 공시 | 재시도 → 콜백. 0건 성공(M-04) |
| `judge_news` | 판정 | 상류 하나라도 최종 실패면 `upstream_failed` — 실행되지 않고 콜백도 없다. 지금은 매일 이 상태다 |

- 09:00 전 완료가 목적인데 토스 재시도만으로 08:55 까지 가고, Batch API 는 분 단위 이상 걸릴 수 있다. 시간 상한이 없으니 09:00 을 넘겨도
  계속 돌고, 늦은 판정은 장전 판단에 쓸모가 없다 — 목표 시각을 코드가 표현하지 않는다.

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 키움 없음.
- §3 point-in-time: `knowledge_date` 가 하루 이르면 "전날 종가 시점에 알 수 있던 판정" 으로 거를 때 오늘 아침 공시가 보인다 — lookahead(C-01).
- §5: 판정 태스크가 `upstream_failed` 로 끝나는 건 "실행 0회" 와 같다 — 콜백이 없고, 헬스체크 `report_failures` 는 `state='failed'` 만 세므로
  `collect_toss_news` 실패만 보이고 판정이 빠졌다는 사실은 안 보인다.
- `daily_news.judge_news` 는 "토스가 막혀도 DART 공시·종목별 기사 판정은 돈다" 는 주석과 함께 `all_done` 으로 고쳐졌는데, 이 짝 DAG 에는
  그 변경이 들어오지 않았다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-01 | High — **해결(#53)**: `all_done` 으로 맞추고 `tests/test_dag_trigger_rules.py` 로 고정 | `judge_news` 가 기본 `all_success` — 토스 차단(10-30~) 이후 평일마다 `upstream_failed`, 장전 판정이 한 건도 안 만들어진다. 밤사이 DART 공시 판정은 10:05 `daily_news` 에야 생겨 "09:00 전" 목적이 통째로 빠졌다. `daily_news` 처럼 `@task(**{**DEFAULT_TASK_KW, "trigger_rule": "all_done"})` 로 맞추고, 두 DAG 의 `judge_news` trigger_rule 을 AST 테스트로 고정한다 | `judge_news` 데코레이터, `daily_news.judge_news` 비교 |
| C-01 | Critical | `knowledge_date` 가 UTC 날짜로 하루 이르다. N-01 을 고치면 이 결함이 다시 매일 행을 만든다 — **C-01 을 먼저(또는 함께) 고쳐야 한다**(`--today` 를 KST 로 넘기거나 수집기에서 `ZoneInfo("Asia/Seoul")`) | `collectors.news_judge`, 이 DAG 의 `judge_news` 명령 |
| M-04 | Medium | DART 0건 성공 | `news_dart` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | 세 태스크 |
| 신규 N-04 | Medium | **해결(#62, 2026-12-07)**: 토스 태스크 제거 — 원래: 토스 차단으로 평일마다 최종 실패 1건(이 DAG) — 경보 상시화의 일부 | `collect_toss_news` |
| 신규 N-03 | Medium | 시간 상한 없음 — 장전 목적인데 09:00 을 넘겨도 계속 돈다. 판정 태스크에 `execution_timeout`(예: 09:00 까지 남은 시간)을 두면 늦은 판정이 "성공" 으로 섞이지 않는다 | `judge_news` |

N-01·C-01 상호작용: 지금은 N-01 덕에(!) C-01 의 어긋난 행이 이 DAG 에서 새로 생기지 않는다. 10-30 이전에 찍힌 행은 C-01 의 읽기 전용 점검 쿼리
(`judged_at` KST 날짜 ≠ `knowledge_date`)로 잰다.

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만 — trigger_rule 누락 같은 의미 차이는 못 잡는다.
- `tests/test_news_toss.py`·`test_news_dart.py`·`test_news_judge.py`: 수집기·판정기 단위.
- `tests/test_dag_trigger_rules.py`: 두 DAG 의 `judge_news` trigger_rule(`all_done`)을 AST 로 고정(N-01).
