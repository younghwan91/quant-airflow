# `collectors/proc.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

자식 프로세스를 띄우고 stdout+stderr 를 줄 단위로 마스킹해 부모 stdout 으로 되찍는다. 두 문제를 한곳에서 막는다:
(1) Airflow 는 파이썬 레벨 `sys.stdout` 만 캡처하므로 자식이 fd 1 에 직접 쓰면 로그가 통째로 사라진다(`earnings_backfill` 3.5시간에 19줄),
(2) 자식이 찍는 DSN 비밀번호·API 키가 태스크 로그에 평문으로 남는다.

부르는 곳:
- `dags/_common.run_collector` — **모든 DAG 태스크**의 자식(`python -m collectors.<X>`, `python -m swing_it.price_adjust`). `rc != 0` 이면
  `_common` 이 마스킹된 cmd 로 `CalledProcessError` 를 던진다.
- `collectors/sharadar_build.build` — opt-factor 자식(꺼진 DAG `daily_sharadar`).

## 2. 인터페이스

CLI 없음.

```python
stream_subprocess(cmd: list[str], *, env: dict[str, str] | None = None,
                  cwd: str | None = None, prefix: str = "") -> int
```

| 인자 | 뜻 | `_common.run_collector` 가 넘기는 값 |
|---|---|---|
| `cmd` | argv 리스트(셸 없음) | `[sys.executable, "-m", "collectors.X", …, "--db", <DSN>]` |
| `env` | `None` 이면 `os.environ` 상속, 주면 **그것만**(+`PYTHONUNBUFFERED=1`) | `kiwoom_env()`·`dart_env()`·`claude_env()` 결과 또는 `None` |
| `cwd` | 작업 디렉터리 | 기본 `/opt/airflow`, swing-it 태스크는 `/opt/swing-it` |
| `prefix` | 되찍는 줄 앞 문자열 | 안 넘김(`""`) |

## 3. 데이터 흐름 명세

```
cmd ─▶ subprocess.Popen(stdout=PIPE, stderr=STDOUT, text=True, bufsize=1,
                        env={…env…, PYTHONUNBUFFERED="1"}, cwd=cwd)
          │ 자식 stdout+stderr 합류, 라인 버퍼
          ▼
   for line in proc.stdout:            ← 블로킹 읽기, 자식이 끝날 때까지
       print(prefix + mask_secrets(line.rstrip()), flush=True)
          ▼
   with proc: … → __exit__ 가 wait() → proc.returncode 반환
```

DB·파일 쓰기 없음. 출력 형식: 자식 줄 그대로(끝 공백 제거, 빈 줄 유지), 마스킹 적용.

## 4. 함수별 상세

### `stream_subprocess(cmd, *, env=None, cwd=None, prefix="")`
- **환경**: `env` 를 주면 부모 환경을 상속하지 않는다 — 호출부가 `PATH`·`TIMESCALE_*` 등을 직접 담아야 한다(`_common` 의 `*_env()` 가
  `os.environ` 사본에 키를 얹는 구조인지는 그쪽 책임). `PYTHONUNBUFFERED=1` 은 항상 덮어쓴다.
- **합류**: `stderr=STDOUT` — 실패 원인이 stderr 로만 나오는 자식도 로그에 남는다. 대신 stdout/stderr 구분이 사라진다.
- **디코딩**: `text=True` 에 `encoding`·`errors` 를 주지 않아 로케일 기본 인코딩·`strict` 로 디코딩한다. 자식이 비 UTF-8 바이트를 찍으면
  `UnicodeDecodeError` 가 이 루프에서 나 `with` 가 자식을 기다린 뒤(파이프가 닫혀 자식은 다음 쓰기에서 `BrokenPipeError`) 예외가 올라간다
  — 반환코드 대신 디코딩 예외로 태스크가 실패한다(아래 신규).
- **마스킹**: 줄 단위 `config.mask_secrets` — 시크릿이 줄바꿈으로 쪼개지면 못 가린다. 패턴 한계는 `config.py.md` 참고.
- **반환**: `with proc:` 종료 시 `Popen.__exit__` 가 `wait()` 하므로 `returncode` 가 확정된다. 시그널로 죽으면 음수.
- **예외**: 실행 파일이 없으면 `FileNotFoundError` 그대로(삼키지 않는다). 타임아웃 없음 — 자식이 멈추면 부모도 멈춘다(Airflow `execution_timeout`
  이 있으면 그게 끊는다).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| `subprocess.run` 직접 호출 금지(§4) | 이 함수가 그 대체 — DAG 는 `run_collector` 만 쓴다 |
| 로그 유실 방지 | PIPE + 되찍기 + 라인 버퍼 + `PYTHONUNBUFFERED` — 지킨다 |
| 시크릿 마스킹 | 출력 줄은 지킨다. 명령줄은 `hide_db_dsn` 이 지킨다 — `python -m collectors.*` 의 `--db <DSN>` 을 `env:KR_QUANT_DB` 로 바꾸고 DSN 은 자식 env 로(AUDIT M-03, #58). 다른 레포 모듈(`swing_it.price_adjust`)은 그대로 둔다 |
| 실패 처리 | 반환코드만 돌려주고 판단은 호출부(`_common` 이 `CalledProcessError`) |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| Medium | **해결(#58)** `hide_db_dsn` — 원래: 자식 argv 에 DSN 비밀번호가 실린다(출력 마스킹과 별개) | `_common.run_collector` → `stream_subprocess(cmd)` | AUDIT M-03 |
| Low | **신규** — `text=True` 에 `errors` 지정이 없어 자식이 비 UTF-8 바이트(예: 외부 라이브러리 에러 메시지, 깨진 HTML 덤프)를 찍으면 읽기 루프가 `UnicodeDecodeError` 로 죽는다. 반환코드가 아니라 디코딩 예외로 태스크가 실패하고, 그 뒤 출력은 유실된다. `alert.py` 는 같은 이유로 `errors="replace"` 를 쓴다 | `proc.stream_subprocess` `Popen(text=True)` | `encoding="utf-8", errors="replace"` 추가 |
| Low | **신규** — 마스킹이 줄 단위라 줄바꿈을 낀 시크릿(여러 줄 JSON 응답 덤프 등)은 못 가린다 | `proc.stream_subprocess` | 문서화(근본 해결은 시크릿을 출력하지 않는 것) |

## 7. 테스트 커버리지

- base(`18285dc`)에 `proc` 전용 테스트는 없다. `tests/test_sharadar_bulk.py::test_api_key_never_reaches_the_task_log` 류가 마스킹 함수 쪽만 본다.
- `test/static-edge-cases` 브랜치(6f9167f)의 `tests/test_proc_edges.py` 가 마스킹+prefix+반환코드, `Popen` 인자(PIPE·STDOUT·bufsize·`PYTHONUNBUFFERED`),
  `env=None` 상속, 출력 없음, 끝 공백 제거·빈 줄 유지, 실행 파일 없음 전파를 덮는다.
- 빈틈: 비 UTF-8 출력, `env` 를 줄 때 부모 환경이 빠지는 동작, 시그널 종료(음수 반환)는 테스트가 없다.
