# dags/weekly_wics.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: wiseindex 의 WICS 섹터·중분류·WI26 소속을 주 1회(그 주 첫 거래일 기준) 스냅샷으로 `wics_membership` 에 쌓는다. 2026-10-12 백필 뒤
  정기 수집이 없어 세 주가 비었던 사고(swing-it 업종 마스크가 10-06 스냅숏을 이어 씀, 2026-11-02 발견) 뒤에 생겼다.
- 스케줄: `"25 18 * * 2"` — 화요일 18:25 KST. 그 주 첫 거래일이 월요일이면 이미 있고, 월요일이 휴장이면 화요일 16:00 일봉이 들어온 뒤다.
- 켜짐. 쓰는 테이블: `wics_membership`. 읽는 것: `daily_bars`(005930 거래일 = 거래일 달력), `wics_membership`(이미 있는 날짜).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `weekly_wics` |
| schedule | `25 18 * * 2` |
| start_date | 2026-10-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `wics` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_wics` | `DEFAULT_TASK_KW`(retries=1, 10분) | 단독 |

## 3. 데이터 흐름 명세

**collect_wics** — 자격증명 없음(env 상속)

```
python -m collectors.wics --db <timescale_dsn()> --since 2026-10-01
```

- `--until` 기본값은 `dt.date.today()`(argparse 정의 시점, 컨테이너 UTC 날짜 — 18:25 KST 엔 같은 날).
- `collect`: `daily_bars` 에서 005930 의 `[since, until]` 거래일 → `week_starts` 로 주별 첫 거래일 → `wics_membership` 에 없는 날만 `snapshot`.
- 원천: wiseindex(섹터 10 + 중분류 + WI26 요청 × 0.3초 ≈ 30초/스냅숏). 쓰는 것: `wics_membership`(`upsert_wics_membership`).

## 4. 태스크별 상세

- 하는 일: 빠진 주를 전부 이어 받는다 — 그래서 런이 몇 주 실패해도 다음 성공 런이 메운다(자가치유).
- 실패 시: 대상 거래일에 섹터 응답이 통째로 비면 `RuntimeError`(§5 준수) → 재시도 → 콜백. 중분류·WI26 둘 다 없는 종목은 경고 줄만.
- 빈 대상: `daily_bars` 에 005930 행이 없으면(16:00 수집이 그 주 내내 실패) 대상 주가 0 이라 **아무것도 안 하고 성공**한다. 다음 런이 메우므로
  데이터 손실은 아니지만, "실행했는데 쓴 게 없다" 를 구분하는 출력은 통계 줄(`weeks`·`already`·`written`)뿐이다.
- `--since 2026-10-01` 고정: 대상 주 목록이 해마다 늘지만 이미 있는 날은 `have` 집합으로 걸러 요청은 생기지 않는다(쿼리 두 개).

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 키움 없음 — 시각 규약 무관. 18:25 는 18:10 헬스체크 직후라 이 DAG 실패는 그날 헬스체크에 안 잡히고 다음 날 11:35 점검도
  "오늘 00:00 이후 시작" 만 보므로 안 잡힌다(신규 N-02). 웹훅 URL 이 없으면 `alerts.log` 에만 남는다.
- §3 point-in-time: 스냅숏 날짜 = 그 주 첫 거래일. 과거 주를 늦게 받으면 wiseindex 가 그 날짜 기준 소속을 주는지가 정합성의 전제다(수집기 쪽).
- §5: 섹터 0건은 예외 — 지킨다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | `collect_wics` |
| 신규 N-02 | Medium | 18:25 시작이라 헬스체크 `report_failures` 의 사각(18:10 이후 시작 → 다음 날 11:35 에도 "오늘 이후" 가 아님). `wics_membership` 신선도 점검도 없다 — 11-02 사고(세 주 빈칸)와 같은 모양의 조용한 정지가 재발할 수 있다 | `daily_health_check.sh` `report_failures` |
| 신규 N-03 | Medium | 시간 상한 없음(평소 30초) | `@task(**DEFAULT_TASK_KW)` |
| 관찰 | — | 거래일 달력이 `daily_bars` 005930 이라 일봉 수집이 멈추면 이 DAG 도 조용히 0건 성공한다 — 다음 런이 메우는 구조라 손실은 아니다 | `collectors.wics.collect` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_wics.py`: 주별 첫 거래일 선택, 이미 있는 날 건너뛰기, 빈 섹터 응답 예외 등 수집기 단위.
- 공백: `wics_membership` 최신 날짜를 보는 헬스체크·테스트가 없다(N-02 와 함께 보완 대상).
