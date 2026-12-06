# collectors/news_judge.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 검토(실행하지 않음).

## 1. 개요

- **역할**: `news_articles`(+`news_article_tickers`)·`disclosures` 의 새 항목을 LLM 이 읽고 구조화된 판단(`event_type`·`sentiment_direction`·`related_codes`·
  `is_stale_repeat`·`first_seen_date`·`price_impact_likely`·`rationale`·`confidence`)을 `news_judgments` 에 남긴다.
  v2(2026-10-12): `claude-haiku-5-5` + 프롬프트 캐싱(고정 지시문 = `system` + `cache_control`) + **Message Batches API**. 배치 id 는 `news_judge_batches` 원장에 남아
  태스크가 죽거나 못 기다려도 다음 실행이 수거한다.
- **호출자**: `dags/premarket_news_judgment.py`(평일 08:45 KST, `[news_toss, news_dart] >> news_judge`)·`dags/daily_news.py`(평일 10:05·16:05, `trigger_rule="all_done"`). `env=claude_env()`.
- **운영 상태**: 가동 중. 토스 차단(2026-10-30~)으로 새 뉴스 기사는 거의 없고 공시 판정이 대부분이다.

### CLAUDE.md §3 기사 LLM 규칙 대조

| 규칙 | 코드 | 판정 |
|---|---|---|
| 모델은 `claude-haiku-5-5` 만 | `MODEL_ID = "claude-haiku-5-5"`, DAG 는 `--model-id` 를 안 넘김 | 지킴(단 CLI 가 다른 값을 막지 않음, §6) |
| 프롬프트 캐싱 — 고정 지시문은 `cache_control` 붙은 `system` | `build_request` 의 `system=[{..., "cache_control": {"type": "ephemeral"}}]`, 건마다 다른 부분만 user | 지킴. 캐시 적중은 수거 때 `cache_read_input_tokens` 합계로 출력 |
| Batch API 의무, 동기 `messages.create` 루프 금지 | `ClaudeBatchAPI.submit` = `messages.batches.create` | 지킴 |
| create 재시도 금지 | `with_options(max_retries=0)` | 지킴 |
| thinking 끄기, temperature 안 보냄 | `"thinking": {"type": "disabled"}`, temperature 없음 | 지킴 |

## 2. 인터페이스

### CLI

| 인자 | 기본값 | 뜻 | DAG |
|---|---|---|---|
| `--db` | `None` → sqlite 기본 | DSN/sqlite | `timescale_dsn()` |
| `--model-id` | `MODEL_ID` | 모델 ID | — |
| `--poll-timeout` | `POLL_TIMEOUT_S`(3600초) | 배치를 기다리는 최대 초 | — |

환경변수 `ANTHROPIC_API_KEY`(없으면 `SystemExit`). `--today` 같은 날짜 인자는 **없다**.

### 심볼

| 심볼 | 시그니처/값 |
|---|---|
| 상수 | `EVENT_TYPES`(8종), `PROMPT_VERSION="v2"`, `MODEL_ID`, `MAX_TOKENS=512`, `POLL_TIMEOUT_S=3600`, `POLL_INTERVAL_S=30`, `USAGE_FIELDS`, `STALE_LOOKBACK_DAYS=7`, `PENDING_LOOKBACK_DAYS=3`, `SYSTEM_PROMPT` |
| `Judgment` | frozen dataclass(8필드) |
| `build_prompt` | `(item: dict, prior_context: list[dict]) -> str` |
| `_strip_code_fence` | `(text) -> str` |
| `parse_judgment` | `(llm_response: str) -> Judgment \| None` |
| `_pending_items` | `(con, since: str) -> list[(source_type, source_id, item)]` |
| `_prior_context` | `(con, ticker, cutoff: str) -> list[dict]` |
| `build_request` | `(custom_id, prompt, model_id) -> dict` |
| `BatchResult` | frozen dataclass `(custom_id, text \| None, usage)` |
| `BatchAPI` | Protocol: `submit`, `ended_at`, `results` |
| `ClaudeBatchAPI` | 공식 SDK 구현 |
| `_open_batches` | `(con) -> list[(batch_id, model_id, prompt_version, items)]` |
| `_collect_ended` | `(con, api, today, stats) -> None` |
| `collect` | `(con, api, *, model_id, today=None, poll_timeout_s, poll_interval_s, sleep, clock) -> dict` |
| `main` | `() -> int` |

## 3. 데이터 흐름 명세

1. **날짜**: `today = datetime.now().strftime("%Y%m%d")` — **컨테이너 로컬 시계(UTC)**. `cutoff = today − 7일`(YYYYMMDD), `since = today − 3일`(YYYY-MM-DD).
2. **지난 배치 수거(`_collect_ended`)**: `news_judge_batches WHERE collected_at IS NULL` 의 배치마다 `retrieve` → `ended` 면 `results` 를 읽어 판단 행을 쓰고 `collected_at` 을 찍는다.
3. **대상(`_pending_items`)**:
   - 공시: `disclosures` 중 `ticker IS NOT NULL AND published_at >= since` 이고 같은 `(source_type='disclosure', source_id, ticker, prompt_version)` 판단이 없는 것. 본문이 없어 `content = "발행사: <company>"`.
   - 뉴스: `news_articles ⋈ news_article_tickers` 중 `LENGTH(ticker)=6 AND published_at >= since` 이고 판단이 없는 것. `content = summary or ""`.
   - 그중 아직 수거 안 된 배치(`in_flight`)에 든 `(source_type, source_id, ticker)` 는 뺀다(이중 과금 방지).
4. **요청 조립**: 항목마다 `_prior_context(ticker, cutoff)`(같은 종목 최근 판단 5개, `knowledge_date >= cutoff`) → `build_prompt`(종목코드·발행일시·제목·본문 + 이력) →
   `build_request("r{i}", ...)`: `model`, `max_tokens=512`, `system`(SYSTEM_PROMPT + `cache_control: ephemeral`), `thinking: disabled`, user 메시지 1개.
5. **제출**: `api.submit(requests)` → 배치 id 를 **즉시** `INSERT INTO news_judge_batches(batch_id, model_id, prompt_version, submitted_at(UTC), items(JSON))` — `storage.execute` 가 커밋한다.
6. **폴링**: 마감(`poll_timeout_s`)까지 `_collect_ended` → `commit` → 열린 배치가 없으면 종료, 아니면 30초 대기. 끝에 남은 항목 수 = `in_flight`.
7. **결과 파싱(`parse_judgment`)**: 코드펜스 제거 → JSON → 필수 8키·타입·범위 검증(아래 4절). 실패면 `parse_failures`, API 실패(errored/expired/canceled)는 `api_failures`.
8. **저장**: `upsert_news_judgments` — PK `(source_type, source_id, ticker, prompt_version)` **DO NOTHING**(판단은 불변). 컬럼: `related_codes` = JSON 문자열, `knowledge_date = today`(수거한 날),
   `judged_at = 배치 ended_at`(UTC ISO), `model_id`·`prompt_version` 은 원장 값.
9. **출력**: `제출 N건 | 판단 N건 | 파싱실패 N건 | API실패 N건 | 진행중 N건`, `usage: input_tokens=.. cache_creation_input_tokens=.. cache_read_input_tokens=.. output_tokens=..`,
   진행중이면 경고. **`api_failures > 0` 이면 exit 1**, 아니면 0.

## 4. 함수별 상세

### `build_prompt(item, prior_context)`
- user 메시지(건마다 다른 부분만). 이력 줄은 `- <knowledge_date>: <rationale>`. 고정 지시문은 여기 없다(캐시 접두 유지).

### `_strip_code_fence(text)`
- `` ```json `` / `` ``` `` 로 감싼 응답을 벗긴다(Haiku 4.5 실측). 문자열이 아니면 그대로 돌려 `json.loads` 가 `TypeError` 를 내게 둔다.

### `parse_judgment(llm_response)`
- 실패는 예외 대신 None(확률적 모델의 잡음). 검증: `event_type ∈ EVENT_TYPES`; `sentiment_direction` 은 bool 아닌 int ∈ {-1,0,1}; `related_codes` 는 문자열 리스트(6자리 검증은 없음);
  `is_stale_repeat`·`price_impact_likely` 는 bool; `first_seen_date` 는 None 또는 8자리 숫자 + 실재 날짜; `rationale` 문자열; `confidence` 는 bool 아닌 int 0~100(`80.0` 같은 float 는 거절).
- `max_tokens` 에 잘린 응답은 JSON 파싱 실패 → None.

### `_pending_items(con, since)`
- 위 3단계. `fetchall` 위치 인덱스만 사용, 두 백엔드 공통 SQL. `since` 는 대시 포함 ISO 날짜(문자열 비교·PG 캐스트 모두 위해).
- 공시 쿼리에는 6자리 조건이 없다 — `news_dart` 가 비상장사 공시를 `ticker=""` 로 저장하므로 빈 티커가 판정 대상이 된다(§6).

### `_prior_context(con, ticker, cutoff)`
- 같은 종목, `knowledge_date >= cutoff`, 최신 5개. 같은 배치 안 항목끼리는 서로를 못 본다(v1 동기 루프와의 차이 — docstring).

### `build_request(custom_id, prompt, model_id)`
- 위 4단계. 5.5 캐시 최소 접두 512토큰 — 지시문이 그 언저리라 적중 여부는 로그의 `cache_read` 로 확인(안 걸려도 오류 없이 정가).

### `ClaudeBatchAPI`
- `submit`: `max_retries=0` — 5xx·연결 오류 뒤에도 배치가 생겼을 수 있어 재시도는 이중 과금. 실패하면 태스크 실패, 원장에 없으니 다음 실행이 다시 낸다.
- `ended_at`: `processing_status != "ended"` 면 None, 아니면 `ended_at` UTC ISO.
- `results`: `succeeded` 가 아니면 `text=None`. 성공이면 첫 `text` 블록과 `usage` 4필드.

### `_open_batches(con)`
- `collected_at IS NULL` 을 `submitted_at` 순으로. `items` 는 PG JSONB → list, sqlite TEXT → `json.loads`.

### `_collect_ended(con, api, today, stats)`
- 위 2·7·8단계. 쓰고 나서 `collected_at` 을 찍는다 — 그 사이 죽으면 다음 실행이 다시 수거하고 DO NOTHING 이라 중복이 없다.
- `custom_id` `"r{i}"` → `items[i]`.

### `collect(...)`
- 위 1~6단계. 매 폴링마다 `commit` 해 `idle in transaction` 을 피한다.

### `main()`
- 키 확인 → `connect` → `collect` → `close` → 출력 → 종료코드.

## 5. 불변식·규약

- **멱등·불변**: 판단은 한 번 쓰면 안 바뀐다(DO NOTHING). `prompt_version` 이 바뀌면 새 행.
- **이중 과금 방지**: 제출 직후 원장 커밋 + `in_flight` 제외 + create 무재시도.
- **point-in-time**: `knowledge_date` = 수거한 날(늦게 잡을 뿐 앞당기지 않는다는 설계) — **단 날짜를 UTC 시계로 계산해 08:45 KST 실행에서 하루 앞당겨진다**(§6 C-01). `judged_at` = 배치 종료 시각(UTC).
  과거분을 오늘 날짜로 판단하지 않도록 `published_at >= today − 3일` 하한.
- **빈 응답(§5)**: 대상 0건은 정상(휴일). API 실패가 하나라도 있으면 exit 1.

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Critical | 장전 판정 `knowledge_date` 가 UTC 날짜라 하루 이르다 — 08:45 KST = 전날 23:45 UTC. 화 07:30 공시를 화 08:45 에 판정하면 `knowledge_date = 월` → "월 종가 시점에 알 수 있던 판정" 으로 걸러도 보인다(lookahead). `cutoff`·`since` 창도 하루 밀린다 | `collect` 의 `datetime.now().strftime("%Y%m%d")`; compose·이미지에 `TZ` 없음; DAG 가 `--today` 를 안 넘김(그런 인자도 없음) | **AUDIT C-01**, 18285dc 미수정. 수정안: `datetime.now(ZoneInfo("Asia/Seoul"))` + compose `TZ`(§1). 기존 행 확인: `(judged_at AT TIME ZONE 'Asia/Seoul')::date <> knowledge_date` — 단 수거가 다음 실행으로 밀린 행은 정상적으로 다르므로 `judged_at` 대신 원장 `collected_at` 기준으로 재야 한다(아래) |
| Low | C-01 의 기존 행 측정 쿼리(`judged_at` 기준)는 **늦게 수거된 정상 행**도 잡는다 — `judged_at` 은 배치 종료 시각, `knowledge_date` 는 수거한 날이라 못 기다린 배치는 원래 다르다 | `_collect_ended` 가 `judged_at = ended_at`, `knowledge_date = today` | **신규**(측정 방법 정정). 원장 `news_judge_batches.collected_at` 의 KST 날짜와 `knowledge_date` 를 비교해야 어긋난 행만 잡힌다 |
| Medium | 비상장사 공시(`ticker = ""`)가 판정 대상이 된다 — 공시 쿼리는 `ticker IS NOT NULL` 만 보고 6자리 조건이 없다(뉴스 쿼리에는 있다). 빈 티커로 판정 행이 생기고 `_prior_context("")` 가 서로 다른 회사의 이력을 섞는다 | `_pending_items` 공시 SQL; `news_dart._disclosure_record` 가 빈 `stock_code` 를 `""` 로 저장 | **신규**. 운영 확인 남음: `SELECT count(*) FROM news_judgments WHERE source_type='disclosure' AND length(ticker) <> 6`. 수정: 공시 쿼리에도 `LENGTH(d.ticker) = 6`, 적재 쪽은 NULL 로 |
| Low | 파싱 실패·API 실패 항목은 판단 행이 없어 `since` 창(3일) 안에서 **매 실행 다시 제출**된다 — 결정적으로 실패하는 항목(예: `max_tokens` 512 초과)은 최대 ~9회 과금 | `_pending_items` 는 판단 유무만 보고 실패 이력을 모른다 | 신규. 원장 `items` 로 "이미 n회 냈다" 를 세어 상한을 두면 막힌다. 비용은 배치 50% 할인이라 작다 |
| Low | 기사마다 같은 종목의 `_prior_context` 를 다시 조회(N+1) | `collect` 루프 | **AUDIT L-08**, 미수정. 종목별 캐시 |
| Low | `--model-id` 가 어떤 값이든 받는다 — §3 "Haiku 5.5 만" 을 코드가 강제하지 않는다 | `main` 의 `--model-id` | 신규. DAG 는 기본값을 쓰므로 운영 무영향. `choices=[MODEL_ID]` 또는 제거 |
| Info | 캐시 적중이 보장되지 않는다 — 지시문이 5.5 최소 접두(512토큰) 언저리라 짧으면 조용히 정가 | `build_request` docstring | 로그의 `cache_read_input_tokens` 가 0 이 아닌지 확인할 것(§3 "걸렸는지는 usage 로 확인") |
| Info | `dags/_common.py` `claude_env()` 주석이 이 파일의 없는 `_claude_generate()` docstring 을 근거로 든다 | `_common.claude_env` 주석 | 신규(낡은 참조, 주석 정정 대상 — 이 파일 밖) |

## 7. 테스트 커버리지

`tests/test_news_judge.py`(25건): 프롬프트 내용·이력, `parse_judgment` 정상·코드펜스·잘못된 유형/감성/JSON/누락/bool 감성/확신도 범위·bool/날짜 형식·실재 날짜·정상 날짜,
`_pending_items` 의 since 하한, `build_request`(system 캐시·thinking off·temperature 없음), `collect`(배치 1개 제출·종료 시각 기록, 같은 버전 스킵, 미완 배치는 다음 실행이 재제출 없이 수거,
타임아웃 안 폴링, 실패·형식 오류 집계, submit 실패 시 원장 무기록, 오래된 공시는 판정 안 함), `ClaudeBatchAPI` create 무재시도, 키 없음 종료.

공백:
- `today` 의 시간대(C-01) — `now` 주입점이 없어 테스트 불가. 수정 시 시계 주입과 함께 "08:45 KST = UTC 전날" 회귀 테스트.
- 빈 티커 공시 제외.
- 실패 항목 재제출 횟수.
