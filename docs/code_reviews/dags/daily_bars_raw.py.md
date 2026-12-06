# dags/daily_bars_raw.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 상장 종목의 **무수정 주가**(키움 ka10081 `upd_stkpc_tp=0`) 일봉을 `daily_bars_raw`(migration 026)에, 지정 ETF 3종의
  무수정·수정 일봉을 각각 `daily_bars_raw`·`daily_bars` 에 다시 쓴다. 시총 분모(`close × shares_outstanding_history`)의 원천이다.
- 스케줄: `"0 19 * * 1-5"` — 평일 19:00 KST(`start_date` tz `Asia/Seoul`). 공휴일에도 돈다(키움이 그날 봉을 안 줄 뿐이다).
- 켜짐. 쓰는 테이블: `daily_bars_raw`, `corporate_actions`(같은 응답의 수정 이벤트), `daily_bars`(ETF 3종만).
- 19:00 의 그날(T) 값은 KRX 애프터마켓(16:00~20:00)이 진행 중인 잠정치다. 다음 평일 런이 `--days 5` 창으로 덮어 확정한다.
  `daily_finalize`(화~토 06:30)는 이 테이블을 건드리지 않는다.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_bars_raw` |
| schedule | `0 19 * * 1-5` |
| start_date | 2026-10-12 KST — 첫 구간 [10-12 19:00, 10-13 19:00) 이 끝나는 10-13 19:00 이 첫 런(10-12 밤 수동 백필과 안 겹치게) |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS`(`on_failure_callback=alert_task_failure`) |
| tags | `kr-quant`, `daily`, `kiwoom` |
| 모듈 상수 | `ETF_CODES = "278530,069500,229200"` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_raw` | `DEFAULT_TASK_KW`(retries=1, retry_delay=10분), timeout 없음 | 시작 |
| `collect_etf_raw` | `DEFAULT_TASK_KW` | `collect_raw >>` |
| `collect_etf_adjusted` | `DEFAULT_TASK_KW` | `collect_etf_raw >>` |

trigger_rule 은 전부 기본(`all_success`) — 앞 태스크가 최종 실패하면 뒤 둘은 `upstream_failed` 로 안 돈다.

## 3. 데이터 흐름 명세

**collect_raw** — 키움 로그인 ●, `kiwoom_env()`(`KIWOOM_APP_KEY`·`KIWOOM_APP_SECRET`, Fernet Variables)

```
python -m collectors.daily_bars --market all --prod --rate 0.9 --raw --days 5 --db <timescale_dsn()>
```

- 읽는 것: 키움 ka10099(종목 목록, `kiwoom_cli.build_universe`), ka10081(`upd_stkpc_tp=0`), DB `stocks`(유니버스 마스터 갱신 경로).
- 쓰는 것: `daily_bars_raw`(upsert, 최근 5 달력일), `corporate_actions`(응답의 이벤트 비트).

**collect_etf_raw** — 키움 로그인 ●(별도 프로세스, 새 토큰)

```
python -m collectors.daily_bars --prod --rate 0.9 --raw --days 5 --codes 278530,069500,229200 --db <timescale_dsn()>
```

- `--codes` 면 `build_universe` 를 건너뛰고 `stocks` 마스터를 건드리지 않는다(`daily_bars.main`). 쓰는 것: `daily_bars_raw`(ETF 3종).

**collect_etf_adjusted** — 키움 로그인 ●

```
python -m collectors.daily_bars --prod --rate 0.9 --days 15 --codes 278530,069500,229200 --db <timescale_dsn()>
```

- `--raw` 없음 = 수정주가(`upd_stkpc_tp=1`). 쓰는 것: `daily_bars`(ETF 3종, 15일 창 — `daily_collection` 과 같은 폭).
  ETF 는 `combined` 유니버스(보통주)에 없어 이 태스크가 ETF 의 `daily_bars` 유일한 정기 경로다.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `collect_raw` | 전종목(~2,630) × ka10081 1회, ~45분(docstring 실측 기준 19:50 전후 종료) | 비정상 종료면 10분 뒤 1회 재시도(전량 다시 ~45분), 최종 실패 시 `alert_task_failure` → `collectors.alert.notify`, 하류 두 ETF 태스크는 `upstream_failed`(콜백 없음) |
| `collect_etf_raw` | ETF 3종 무수정 5일 | 같다. 실패하면 `collect_etf_adjusted` 도 안 돈다 |
| `collect_etf_adjusted` | ETF 3종 수정 15일 | 같다 |

- 빈 응답·종목별 실패: `daily_bars.main` 은 `stats["failed"]` 를 세고 끝에서 무조건 `return 0` 이다(AUDIT H-01). 토큰 무효(8005)로
  전종목이 실패해도 태스크는 초록이다. 유니버스가 비어도(ka10099 빈 `list`) 그대로 0건 성공(AUDIT H-02).
- 재시도 비용: 재시도가 첫 시도와 같은 앱키로 다시 로그인하므로 키움 세션은 언제나 하나다(직렬).

## 5. 불변식·규약

- §4 공용 헬퍼: `DAG_DEFAULT_ARGS`·`DEFAULT_TASK_KW`·`run_collector()`·`timescale_dsn()`·`kiwoom_env()` 를 쓴다. `subprocess.run` 직접 호출 없음.
- §4 start_date: 첫 구간 규칙을 주석으로 지켰다(10-12 → 첫 런 10-13).
- §4 키움 시각 겹침: DAG 안 세 태스크는 직렬이다. DAG 사이로는 평일 16:00 `daily_collection`(~16:50, 재시도 경로 최대 ~17:46)과 docstring 이
  적은 kqc nightly 17:45/18:30(다른 레포, 미확인) 뒤다. 19:00 시작 + 재시도 최악(collect_raw 가 끝 무렵 실패 → 10분 → 45분, 이어 ETF 두 태스크)
  ≈ 21:40 종료. 다음 키움 사용자는 06:30 `daily_finalize` — 겹침 없음.
- §3 쓰기 창: `--days 5`·`--days 15` 모두 압축 경계 30일 안.
- 잠정치 확정 경로: `--days` 는 달력일(`storage.days_ago`)이지만 스케줄 `1-5` 는 평일 휴장일에도 돈다. 그래서 연휴가 길어도
  직전 거래일은 바로 다음 평일(휴장일 포함) 19:00 런의 5일 창에 들어가 확정치로 덮인다. 그 런이 최종 실패하고 다음 4일 런도
  모두 실패할 때만 잠정치가 남는다 — N-02 때문에 그 실패는 헬스체크에 안 보인다.
- §3 시간대: 19:00 KST = 10:00 UTC 로 컨테이너(UTC) 날짜와 KST 날짜가 같아 C-01 영향 없음.
- §5 빈 응답: 지키지 않는다(H-01·H-02).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-01 | High | 전종목 실패에도 exit 0 — `daily_bars_raw` 가 하루 통째로 비어도 초록 | `collectors.daily_bars.main` `return 0` |
| H-02 | High | ka10099 빈 목록이면 0종목 성공 | `kiwoom_cli.build_universe` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: `--db` 에 DSN(비밀번호 포함)이 명령줄로 — `ps`·`/proc/<pid>/cmdline` 노출 | 세 태스크의 `"--db", timescale_dsn()` |
| 신규 N-02 | Medium | 19:00 시작이라 18:10 헬스체크 뒤다. `report_failures` 는 "오늘 00:00 이후 시작" 만 보므로 다음 날 11:35 에도 안 잡히고, 이 테이블은 헬스체크 신선도 점검 대상도 아니다. 웹훅 URL 이 없으면 최종 실패는 `alerts.log` 에만 남는다 | `daily_health_check.sh` `report_failures`·`report_coverage` |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 키움 응답이 걸리면 태스크가 무한 running, `max_active_runs=1` 이 다음 날 런을 막고 토큰을 06:30 `daily_finalize` 까지 잡을 수 있다 | 세 `@task(**DEFAULT_TASK_KW)` |
| L-02 | Low | **해결(#58)**: `TimescaleSettings.dsn` 이 사용자·비밀번호를 퍼센트 인코딩 — 원래: DSN URL 인코딩 없음 | `_common.timescale_dsn` |

## 7. 테스트 커버리지

- CI "DAG 파싱" 단계는 `ast.parse` 문법 검사뿐 — import·인자 오류는 못 잡는다.
- `tests/test_daily_bars_raw.py`: `--raw` 가 `daily_bars_raw` 에만 쓰는지, 기본 경로 유지, resume 대상 테이블, 이벤트 보존,
  이벤트 비트 해석, `--base-dt` 를 수집기 단위로 본다.
- 공백: DAG 모양(직렬 순서·인자·ETF 코드) 테스트 없음. `main()` 의 실패율→종료코드 테스트 없음(H-01).
