# dags/daily_krx_shares.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: KRX MDCSTAT01501(전종목·날짜지정 상장주식수)을 `shares_outstanding_history`(`source='krx'`)에 넣는다 — 원래 point-in-time 시총 분모의
  정본 후보였다.
- 스케줄: **`schedule=None` — 꺼짐(수동 트리거 전용).** KRX 가 MDCSTAT 에 회원 로그인을 걸어 OTP 가 `'LOGOUT'` 을 준다(2026-08). 옛 cron 은
  `"30 18 * * 1-5"`. `airflow-init` 이 기동마다 unpause 해도 schedule 이 없으니 안 돈다(§4).
- 대체: 현재 상장분은 `weekly_listed_shares`(키움 ka10001), 상장 과거는 `monthly_listed_shares_backfill`, 폐지는 `weekly_delisted_stocks`(DART).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_krx_shares` |
| schedule | `None` |
| start_date | 2026-07-10 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `shares` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_krx_shares` | `DEFAULT_TASK_KW`, timeout 없음 | 단독 |

## 3. 데이터 흐름 명세

**collect_krx_shares** — 키움 없음, 자격증명 주입 없음

```
python -m collectors.krx_shares --date <pendulum.now("Asia/Seoul").to_date_string()> --db <timescale_dsn()>
```

- 날짜는 DAG 쪽에서 KST 로 만든다(C-01 무관). 외부: KRX `data.krx.co.kr` OTP → 다운로드. 쓰는 것: `shares_outstanding_history`(`source="krx"`).
- 수동 트리거로 과거 날짜를 받으려면 docstring 의 `docker exec … python -m collectors.krx_shares --from … --to … --db <dsn>` 를 쓴다.

## 4. 태스크별 상세

- 하는 일: 그날 전종목 1~2요청. 수동 트리거만.
- 빈 응답: `krx_shares.fetch_snapshot` 이 `'LOGOUT'` 응답에 `RuntimeError` 를 낸다(22회 rows=0 성공 사고 뒤 수정). 지금 켜면 매일 빨갛다 — 그래서 꺼 뒀다.
- 실패 시: 10분 뒤 1회 재시도 → 최종 실패 `alert_task_failure`.

## 5. 불변식·규약

- §4 "끄는 상태는 코드에" 를 지킨다(`is_paused_upon_creation` 이 기등록 DAG 에 무시된 전례를 주석으로 남겼다).
- 되살릴 때 체크리스트(주석): `source="krx"` 확인, `weekly_listed_shares` 와 같은 (code, date) PK 중복 — KRX 가 살아나면 키움 쪽을 끈다.
- §3 point-in-time: 이 수집기는 그날 날짜로 쓰므로 과거 백필 시 `knowledge_date` 처리는 수집기를 다시 확인해야 한다(꺼져 있어 지금 영향 없음).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 신규 N-13 | Low | 문서 낡음 — 모듈 docstring 의 "2026-08-15부터 paused"(실제는 `schedule=None`), "매 거래일 18:30 KST append"(꺼짐), "이 DAG가 그 authoritative 소스다"(막힌 소스). 태스크 주석 "휴장일이면 collector가 codes=0로 무해 처리" 는 §5(빈 응답은 장애)와 어긋나는 설계 서술 — 되살리기 전에 휴장일 0건과 차단 0건을 가르는지 확인해야 한다 | 모듈 docstring, `collect_krx_shares` 주석 |
| M-03 | Medium | **DAG 경로 해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 수동 백필 예시(docstring)의 `--db <dsn>` 는 그대로. 원래: DSN 명령줄 노출 — 수동 백필 예시도 `--db <dsn>` 를 `docker exec` 명령줄에 싣는다 | `"--db", timescale_dsn()`, docstring 예시 |
| 신규 N-03 | Medium(꺼짐이라 잠재) | `execution_timeout` 없음 | `@task(**DEFAULT_TASK_KW)` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 은 AST 문법 검사뿐 — `schedule=None` 유지 여부를 고정하는 테스트는 없다.
- `tests/test_krx_shares.py` 가 수집기(LOGOUT 예외 등)를 본다.
- 공백: "꺼진 DAG 가 꺼진 채인가" 를 보는 테스트 없음(다른 꺼진 DAG `daily_sharadar` 도 같다).
