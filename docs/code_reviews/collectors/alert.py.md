# `collectors/alert.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

이 레포에서 사람에게 무언가를 보내는 유일한 출구(Discord 웹훅 + 로컬 감사 로그). 규약은 넷: 예외를 절대 올리지 않는다, stdlib 만,
항상 로컬 로그에 전문을 남긴다, stdout 에 `[alert.py] sent|logged-only|failed <level>: <title>` 마커를 찍는다.

부르는 곳:
- `dags/_common.alert_task_failure` — 모든 DAG 의 `on_failure_callback`(재시도 소진 뒤 최종 실패), `format_task_failure` + `notify("error", …)`.
- `scripts/alert.sh` → `python3 collectors/alert.py <level> <title> [body]` — 호스트 크론(`scripts/cron_run.sh`)·헬스체크(`daily_health_check.sh`)·백업.
- `scripts/cron_run.sh` 는 마커 `sent`/`logged-only` 를 보고 중복 알림을 막는다(`failed` 면 바깥이 다시 보낸다).

## 2. 인터페이스

### CLI

`python3 collectors/alert.py <warn|error|info> <title> [body…]`

| 인자 | 기본값 | 뜻 |
|---|---|---|
| `argv[1]` level | (필수) | `warn`/`error`/`info`. 모르는 값도 받는다(이모지만 info) |
| `argv[2]` title | (필수) | 제목 |
| `argv[3:]` body | 없으면 stdin | 여러 개면 공백으로 이어 붙인다 |

인자가 2개 미만이면 사용법을 stderr 로 찍고 **0** 으로 끝난다. 종료코드는 항상 0.

### 상수·함수

```python
BODY_LIMIT = 1800 ; TITLE_LIMIT = 200 ; EXC_LIMIT = 300
_DISCORD_LIMIT = 2000 ; _TIMEOUT_SEC = 10 ; _CUT_NOTE ; _FENCE_OPEN/_FENCE_CLOSE ; _EMOJI
_host() -> str
format_message(level, title, body="", *, host=None) -> str
format_task_failure(*, dag_id, task_id, run_id, try_number, exc_text, log_url) -> tuple[str, str]
_log_path() -> Path
_append_log(level, title, body) -> None
notify(level, title, body="") -> bool
_read_stdin() -> str
main(argv=None) -> int
```

## 3. 데이터 흐름 명세

```
입력: (level, title, body)  ← Airflow context(dag_id·task_id·run_id·try·exception·log_url) 또는 CLI/stdin
  │
  ├─▶ _append_log: ALERT_LOG(기본 ~/logs/quant-airflow/alerts.log)에 추가
  │      "[YYYY-MM-DD HH:MM:SS] level 제목(마스킹)" + 본문 각 줄 4칸 들여쓰기(마스킹, 자르지 않음)
  │      시각 = datetime.now() — 프로세스 로컬 시계(컨테이너 UTC / 호스트 KST)
  │
  ├─▶ format_message: "[host] emoji 제목" + ``` 본문(자른 뒤 펜스) ```  ≤ 2,000자
  │
  ├─ ALERT_WEBHOOK_URL 비어 있음 → stdout "[alert.py] logged-only …" → False
  └─ 있음 → POST JSON {"content": message}, UA quant-airflow-alert/1, timeout 10초
            성공 → stdout "[alert.py] sent …" → True
            어떤 예외든 → stdout "[alert.py] failed … — 예외타입: 메시지" → False
```

DB 쓰기 없음. 파일 쓰기는 감사 로그 하나. 네트워크는 웹훅 POST 하나(재시도 없음).

## 4. 함수별 상세

### `_host()`
`ALERT_HOST` env, 없으면 `socket.gethostname()`. 컨테이너에서는 compose 가 `ALERT_HOST` 를 넣는다(없으면 컨테이너 ID).

### `format_message(level, title, body="", *, host=None)` — 순수 함수
1. 제목 `mask_secrets` → strip → 200자 초과면 자르고 `…`.
2. 머리 `[host] {emoji} {title}`(모르는 level 은 ℹ️).
3. 본문 마스킹·strip, 비면 머리만.
4. 예산 = `min(1800, 2000 - len(머리) - 펜스 두 개 - 잘림 주석)`. 넘으면 `text[:max(budget,0)] + 잘림 주석` — **자른 뒤** 펜스로 감싸 닫는 펜스가 살아남는다.
엣지: `len()` 은 코드 포인트 수다. Discord 한도도 문자 수라 맞다. 본문에 ```` ``` ```` 가 들어 있으면 펜스가 일찍 닫힌다(표시 문제).

### `format_task_failure(...)` — 순수 함수
제목 `Airflow {dag}.{task} 최종 실패 (try N)`, 본문 `run_id`/`exception`(300자 상한)/`log`. 비면 `(없음)`. 마스킹은 `format_message` 에서.

### `_log_path()` / `_append_log(level, title, body)`
`ALERT_LOG` 또는 `~/logs/quant-airflow/alerts.log`. 부모 디렉터리를 만들고 `a` 모드·`errors="replace"` 로 쓴다. 모든 예외를 삼킨다.
본문은 잘리지 않는다(감사 추적). 동시 실행 시 줄 단위 원자성 보장 없음(append 라 대체로 안전).

### `notify(level, title, body="")`
위 흐름. 전송 성공 판단은 `urlopen` 이 예외 없이 돌아온 것(2xx/3xx). 429(레이트리밋)·5xx 는 `HTTPError` → `failed`.
`failed` 줄에 `{e}` 를 그대로 넣는다 — 대부분의 `HTTPError`/`URLError` 메시지엔 URL 이 없지만, **URL 자체가 잘못된 경우**
(`ValueError: unknown url type: '…'`) 메시지에 웹훅 URL 전체(토큰 포함)가 들어가고 `mask_secrets` 는 이를 가리지 않는다(아래 신규).
Discord 의 `allowed_mentions` 를 지정하지 않아 본문에 `@everyone` 이 섞이면 멘션이 울린다.

### `_read_stdin()`
`None`·tty 면 `""`. 바이너리 버퍼가 있으면 `decode("utf-8","replace")`. 모든 예외 → `""`.

### `main(argv=None)`
인자 파싱 → `notify`. 모든 예외를 삼키고 항상 0.

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 예외를 올리지 않는다 | 지킨다 — `notify`·`main`·`_append_log`·`_read_stdin` 모두 `except Exception`. `KeyboardInterrupt`·`SystemExit` 는 통과(의도에 맞다) |
| stdlib 만 | 지킨다 — `collectors.config` 도 stdlib. 패키지 밖 직접 실행은 `sys.path` 를 고쳐 import |
| 로컬 로그에 전문 | 지킨다 — 웹훅 전송보다 **먼저** 쓴다 |
| 마커 계약(`cron_run.sh`) | 세 종류 문자열 고정. 바꾸면 `cron_run.sh` 도 |
| 공개 레포 마스킹 | 제목·본문·마커는 `mask_secrets`. 예외 메시지의 웹훅 URL 은 패턴 밖 |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Low | **신규** — `ALERT_WEBHOOK_URL` 이 잘못된 형식이면 `urllib.request.Request` 가 `ValueError("unknown url type: '<URL 전체>'")` 를 내고, `notify` 의 `failed` 줄이 그 메시지를 stdout 으로 찍는다. `mask_secrets` 는 웹훅 경로 토큰을 모른다 → 웹훅 토큰이 Airflow 태스크 로그·크론 로그에 평문으로 남는다 | `alert.notify` except 절, `config.mask_secrets` | `failed` 줄에 예외 메시지 대신 타입만, 또는 웹훅 URL 마스킹 패턴 추가 |
| Low | **신규** — 감사 로그 시각이 `datetime.now()`(타임존 없음)라 컨테이너(UTC)와 호스트(KST)가 쓴 줄의 시각 기준이 다르다. 같은 `alerts.log` 를 보더라도 두 출처 줄을 9시간 어긋나게 읽게 된다(호스트 경로와 컨테이너 경로가 다른 파일이면 영향은 읽는 사람의 혼동뿐) | `alert._append_log` | `datetime.now().astimezone().isoformat(timespec="seconds")` 로 오프셋 표기 |
| Low | **신규** — Discord 페이로드에 `allowed_mentions: {"parse": []}` 가 없어 본문(예외 메시지·로그 꼬리)에 `@everyone`/`@here` 가 섞이면 채널 전체 멘션이 울린다 | `alert.notify` 페이로드 | 페이로드에 `allowed_mentions` 추가 |
| Low | 웹훅 전송 재시도 없음 — 429·일시 네트워크 오류면 `failed` 마커로 바깥(`cron_run.sh`)이 다시 보내지만, Airflow 콜백 경로는 다시 보내지 않는다(로컬 로그엔 남는다) | `alert.notify` / `_common.alert_task_failure` | 의도된 단순성으로 보임 — 문서화 |

## 7. 테스트 커버리지

- `tests/test_alert.py`(17건) — 머리·이모지·펜스, 본문/제목 잘림과 2,000자 한도, `ALERT_HOST`, 마스킹, `format_task_failure`, URL 없음 → 로컬만,
  URL 있음 → Discord 페이로드, 잘린 사본과 무관한 전문 로그, 전송 오류·로그 쓰기 실패 삼킴, CLI stdin·비 UTF-8·인자 없음, 서드파티 import 금지.
- `tests/test_cron_run.py` — `cron_run.sh` 쪽 마커 해석.
- `test/static-edge-cases` 브랜치(6f9167f)의 `tests/test_alert_edges.py` — 모르는 level, 경계 길이, `None` 본문, 마커·로그 마스킹, 빈 URL, CLI 경계, `_read_stdin` 경계.
- 빈틈: 잘못된 URL 의 예외 메시지 노출, `@everyone` 멘션, 시각대 표기는 테스트가 없다.
