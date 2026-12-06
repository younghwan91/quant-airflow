# dags/daily_news.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 토스 하이라이트 뉴스와 DART 공시를 수집하고, 그 뒤 Claude Haiku 5.5 Batch 로 종목별 판정을 만든다.
- 스케줄: `"5 10,16 * * 1-5"` — 평일 10:05·16:05 KST(하루 두 런). 토스 하이라이트가 최신 50+20+10건 스냅샷뿐이라 창 사이 공백을
  줄이려고 두 번 돈다.
- 켜짐. 쓰는 테이블: `disclosures`(DART), `news_judgments`·`news_judge_batches`(판정).
- 현재 상태: **2026-12-07 `collect_toss_news` 제거(#62)** — 토스가 2026-10-30 부터 비브라우저 요청을 400 `invalid-client-state` 로 막아 매 런 실패했다
  (`news_toss.collect` 가 `TossBlockedError`·0건을 예외로 올린다 — 우회하지 않는다).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_news` |
| schedule | `5 10,16 * * 1-5` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `news` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_toss_news` | `DEFAULT_TASK_KW`(retries=1, 10분) | 시작 |
| `collect_dart_disclosures` | `DEFAULT_TASK_KW` | 시작(위와 병렬) |
| `judge_news` | `DEFAULT_TASK_KW` + `trigger_rule="all_done"` | `[collect_toss_news, collect_dart_disclosures] >>` |

## 3. 데이터 흐름 명세

**collect_toss_news** — 자격증명 없음(env 미지정 → 워커 env 상속)

```
python -m collectors.news_toss --db <timescale_dsn()>
```

원천: 토스 하이라이트 피드 3개(krx-news-client `TossScraper`). 쓰는 것: `news_articles`, `news_article_tickers`. 토스가 고친 기사는 먼저
저장된 판을 남기고 건너뛴다(`_drop_edited`).

**collect_dart_disclosures** — `dart_env()`(`DART_API_KEY` + 보조 키)

```
python -m collectors.news_dart --db <timescale_dsn()>
```

원천: DART 공시 목록(krx-news-client). 쓰는 것: `disclosures`. 키 일한도(020)면 다음 키로 순환.

**judge_news** — `claude_env()`(`ANTHROPIC_API_KEY`)

```
python -m collectors.news_judge --db <timescale_dsn()>
```

읽는 것: 아직 판정 안 된 기사·공시와 종목 이력. 원천: Anthropic Message Batches(`claude-haiku-5-5`, 시스템 프롬프트 캐싱 — §3 규약).
쓰는 것: `news_judgments`(upsert 키 `(source_type, source_id, ticker, prompt_version)`), `news_judge_batches`(배치 원장, create 재시도 금지).

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `collect_toss_news` | 하이라이트 스냅샷 upsert | 차단·0건이면 예외 → 10분 뒤 재시도(또 실패) → 최종 실패 콜백. 런은 빨갛게 남는다 |
| `collect_dart_disclosures` | 공시 upsert | 재시도 → 콜백. 키가 없으면 `{"fetched": 0}` 로 성공, 평일 0건도 exit 0(AUDIT M-04) |
| `judge_news` | 판정 배치 제출·수거 | `all_done` — 수집이 하나 실패해도 돈다(토스 차단 중에도 DART 공시·종목별 기사는 판정). 판정 실패 시 `main` 이 1 → 재시도 → 콜백 |

- 런 시간: 토스 실패 경로가 재시도 10분을 물므로 `judge_news` 는 최소 10:15·16:15 이후에 시작한다.
- `max_active_runs=1` — 10:05 런의 `judge_news` 가 배치 대기로 16:05 까지 안 끝나면 16:05 런은 기다린다. 판정 태스크에 시간 상한이 없다.

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 키움 없음 — 시각 규약 무관.
- §3 기사 LLM 규약(모델 `claude-haiku-5-5`·캐싱·Batch·`thinking` 끔)은 `collectors/news_judge.py` 쪽 책임이다(이 DAG 는 키만 주입).
- §5: 토스는 0건을 예외로 낸다(6d498cb 이후). DART 는 0건 성공(M-04).
- `premarket_news_judgment`(08:45)가 같은 세 수집기를 쓴다. 두 DAG 는 다른 DAG 라 `max_active_runs` 가 서로를 막지 않는다 — 08:45 런의
  `judge_news` 배치가 10:05 까지 남아 있으면 두 판정기가 같은 미판정 항목을 동시에 볼 수 있다. 중복 제출을 막는 것은 `news_judge_batches`
  원장 쪽 설계에 달렸다(collectors 리뷰 범위).
- 시간대: 10:05·16:05 KST 는 UTC 같은 날 — C-01 의 날짜 어긋남은 없다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-04 | Medium | `news_dart` 키 없음·평일 0건이 성공 | `collectors.news_dart.collect`·`main` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | 세 태스크 |
| 신규 N-04 | Medium | **해결(#62, 2026-12-07)**: `collect_toss_news` 태스크를 뺐고 헬스체크 토스 신선도 점검도 지웠다 — 원래: 토스 차단(10-30~)이 풀리지 않는 한 이 DAG 는 하루 두 번 실패 태스크를 만든다. `premarket_news_judgment`·`daily_toss_company_news` 와 합쳐 평일마다 최종 실패 4건 + 헬스체크 `report_failures`·`report_toss_news_freshness` 경보가 매 점검 울려, 경보 채널이 상시 켜진 상태다 — 새 실패가 묻힌다. 차단이 장기화하면 토스 태스크를 끄는 것(§1 수집 대상 축소 — 승인 필요)이나 차단을 "알려진 상태" 로 분리하는 방법이 있다 | `collect_toss_news` |
| 신규 N-03 | Medium | 시간 상한 없음 — `judge_news` 가 배치 대기로 길어지면 다음 런이 밀린다 | `@task(...)` 셋 |
| 관찰 | — | **해소(#62)**: 토스 태스크 제거로 없어졌다 — 원래: 토스 실패 재시도 10분이 `judge_news` 시작을 매 런 10분 늦춘다. 차단 동안은 재시도가 확정적으로 헛돈다 | `DEFAULT_TASK_KW` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_news_toss.py`, `tests/test_news_dart.py`, `tests/test_news_judge.py`: 각 수집기·판정기 단위.
- (`tests/test_toss_news_monitor.py` 는 #62 에서 점검과 함께 지웠다. 태스크 제거는 `tests/test_dag_trigger_rules.py` 가 고정한다.)
- `tests/test_dag_trigger_rules.py`: `judge_news` 의 `trigger_rule="all_done"` 을 짝 DAG `premarket_news_judgment` 와 함께 AST 로 고정한다(그쪽 N-01, #53).
