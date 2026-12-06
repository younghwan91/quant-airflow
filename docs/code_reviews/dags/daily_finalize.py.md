# dags/daily_finalize.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 전 거래일(T)의 업종지수·일봉·수급을 **확정치로 덮고**(16:00 `daily_collection` 의 T 값은 잠정치), 조정주가를 다시 만든 뒤
  데이터 품질 검사(`collectors.data_checks`)를 돈다. docstring 이 실측(2026-10-08, 40종목 대조)과 애프터마켓 함정(2026-09-14~)을 적는다.
- 스케줄: `"30 6 * * 2-6"` — 화~토 06:30 KST. 월~금 거래일의 다음 날 아침이다. 실측 ~48분 + 조정주가 ~6분 → 07:30 전후 종료.
- 켜짐. 쓰는 테이블: `sector_index`, `stocks`, `daily_bars`, `supply_demand`, `daily_bars_adjusted`(swing-it 코드가 씀). 검사는 읽기 전용.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_finalize` |
| schedule | `30 6 * * 2-6` |
| start_date | 2026-10-01 KST — 10-08 로 두면 첫 런이 10-09 로 밀린다는 주석(§4 첫 구간 규칙, cbd4e56) |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `finalize` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `finalize_sector` | `DEFAULT_TASK_KW`(retries=1, 10분) | 시작 |
| `finalize_both` | `DEFAULT_TASK_KW` | `finalize_sector >>` |
| `rebuild_adjusted` | `DEFAULT_TASK_KW` | `finalize_both >>` |
| `check_data_quality` | `retries=0`, `trigger_rule="all_done"`, `execution_timeout=10분` | `rebuild_adjusted >>` |

## 3. 데이터 흐름 명세

**finalize_sector** — 키움 ●, `kiwoom_env()`

```
python -m collectors.sector_index --prod --days 3 --db <timescale_dsn()>
```

쓰는 것: `sector_index`(최근 3일).

**finalize_both** — 키움 ●, `kiwoom_env()`

```
python -m collectors.combined --market all --prod --rate 0.9 --daily-days 3 --sd-days 3 --db <timescale_dsn()>
```

쓰는 것: `stocks`, `daily_bars`(3일), `supply_demand`(3일). 원천 ka10099·ka10081·ka10059.

**rebuild_adjusted** — 키움 없음. `env={**os.environ, "PYTHONPATH": "/opt/swing-it/src"}`, `cwd="/opt/swing-it"`

```
python -m swing_it.price_adjust --rebuild-db --db <timescale_dsn()>
```

읽는 것: `daily_bars` 전량(~572만 행, 피크 RSS ~5.2GB — `daily_price_adjust` docstring). 쓰는 것: `daily_bars_adjusted`.
코드는 `../swing-it` 작업 트리 라이브 마운트(`/opt/swing-it:ro`) — swing-it 의 현재 체크아웃이 곧 실행 코드다(§7).

**check_data_quality** — 키움 없음. `env={**os.environ, "KR_QUANT_DB": timescale_dsn()}`

```
python -m collectors.data_checks
```

DSN 을 argv 가 아니라 env 로 넘기는 이 레포 유일한 태스크다(data_checks 가 `--db` 에 DSN 을 거부한다). 읽는 것: 전 거래일 `minute_bars`
세션 범위, `supply_demand.close`·`flu_rt` 항등식, 원주가 카나리아, 조정주가 이음매, 상장주식수 카나리아·결측률. 쓰는 것 없음.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `finalize_sector` | 업종지수 3일 덮기. 71초짜리를 먼저 돌려 자격증명 오류를 일찍 낸다 | 재시도 1회 → 최종 실패 콜백. 하류 셋 중 `finalize_both`·`rebuild_adjusted` 는 `upstream_failed`, `check_data_quality` 는 `all_done` 이라 그래도 돈다 |
| `finalize_both` | 일봉·수급 3일 덮기(확정치) | 실패율 > 20% 면 exit 1. 재시도 → 최종 실패 콜백. `rebuild_adjusted` 는 안 돈다 → 16:55 에 만든 잠정 조정가가 그대로 남는다(다음 16:55 가 다시 만든다) |
| `rebuild_adjusted` | 조정주가 전량 재계산 | swing-it 쪽 import 오류(2026-09-14 사고 유형)도 여기서 터진다. 재시도 → 최종 실패 콜백 |
| `check_data_quality` | 읽기 전용 검사. `[FAIL:<원인>]` 줄 + 종료 1(접속 실패는 3). `[WARN]` 은 종료 0(`ADJUSTED_STRICT`·`SHARES_STRICT` 가 False 인 항목) | 재시도 0 — 같은 데이터면 같은 판정(§5). 실패 = 콜백 알림. 10분 초과면 강제 실패 |

- 창 3일(달력일): 화요일 런은 토·일·월을 덮는다. 직전 거래일이 금요일이면 그건 토요일 런이 이미 덮었다. 휴장 연휴에도 매일(화~토) 돌므로
  각 거래일 D 는 D 다음의 첫 화~토 런 창(3일) 안에 든다 — 금요일 → 토요일, 월~목 → 다음 날. 빈틈이 없다.
- 직렬 체인이라 `finalize_sector` 하나가 죽으면 확정 덮기·조정가가 모두 빠지고 검사만 돈다 — 검사는 잠정치를 보고 통과/실패한다.

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 두 키움 태스크 직렬.
- §4 키움 시각: 06:30~07:30. 앞은 전날 19:00 `daily_bars_raw`(최악 ~21:40), 뒤는 docstring 이 적은 08:55 scalp-it 감지기 로그인(다른 레포,
  미확인)과 10:00 `daily_short_credit`. 재시도 최악(sector 실패·재시도 → both 47분째 실패·재시도) ≈ 06:30 + 1 + 10 + 2 + 47 + 10 + 48 ≈ 08:29 —
  08:55 까지 26분 여유다. 그 사이 키움 사용자는 없다.
- §3 쓰기 창 3일 — 압축 경계 안. §3 "T 당일 16:00 값은 잠정, `daily_finalize` 가 확정치로 덮는다" 를 구현한다.
- `daily_bars_raw`(19:00 잠정)·ETF `daily_bars` 는 이 DAG 가 덮지 않는다 — `daily_bars_raw` 는 다음 19:00 런의 `--days 5` 가 고친다.
- §5: `check_data_quality` 의 `all_done`·재시도 0·시간 상한은 "초록불 ≠ 성공" 에 맞춘 모양이다.
- §7 결합: `rebuild_adjusted` 는 swing-it 작업 트리를 라이브로 실행한다 — `price_adjust.py` 가 numpy·pandas 밖을 import 하면 여기서만 죽는다.
- 시간대: 06:30 KST = 전날 21:30 UTC. 컨테이너가 UTC 라 수집기 안의 "오늘" 은 **전날**이다(AUDIT C-01). `combined` 는 `--daily-days 3`·
  `--sd-days 3` 를 `days_ago` 로 자르고 `base_dt` 를 `time.strftime` 으로 정하므로 하루 이른 "오늘" 에서 3일을 센다 —
  06:30 KST 의 UTC 날짜가 곧 T(KST 전날)라 `base_dt = T`, 창은 [T-3, T] 다. 덮어야 할 T 는 들어가고, KST 기준 창이 하루 앞당겨질 뿐이다. `data_checks` 의 "전 거래일" 판정이 시계를
  쓰는지는 이 리뷰 범위 밖(collectors 담당) — 06:30 KST 에 도는 유일한 검사이므로 그쪽 리뷰에서 확인할 일이다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| C-01 | Critical(이 DAG 엔 창 계산만) | 06:30 KST 는 UTC 로 전날 — 수집기의 "오늘"·`days_ago` 가 하루 이르다. 지금 창은 T 를 포함해 결과는 맞다 | `combined`·`sector_index` 의 `time.strftime`/`days_ago` |
| H-01·H-02 | High | `sector_index` exit 0, 빈 유니버스 성공 | `sector_index.main`, `build_universe` |
| M-03 | Medium | **부분 해결(#58)**: 키움 두 태스크는 `run_collector` 가 DSN 을 env 로 옮긴다. `rebuild_adjusted`(swing_it.price_adjust)는 센티널을 몰라 argv 에 남는다 — 원래: 키움·조정가 태스크 argv 에 DSN(검사 태스크만 env) | `finalize_sector`·`finalize_both`·`rebuild_adjusted` |
| 신규 N-03 | Medium | 수집·조정가 태스크에 시간 상한 없음 — `finalize_both` 가 걸리면 08:55 scalp-it 로그인·10:00 키움 DAG 와 겹친다. 검사 태스크만 10분 상한이 있다 | 앞 세 `@task(**DEFAULT_TASK_KW)` |
| 관찰 | — | 이 DAG 는 `swing_it.price_adjust` 를 하루 두 번(06:30·16:55) + 토요일 10:40 까지 세 번 돌린다. 각 ~5.2GB RSS. 토요일 06:30 과 10:40 사이엔 다른 메모리 사용자가 없어 겹치지 않는다 | `rebuild_adjusted` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_data_checks.py::test_daily_finalize_check_task_shape`: 이 파일을 AST 로 읽어 `check_data_quality` 의 `trigger_rule="all_done"`·
  `retries=0`·`execution_timeout` 존재·명령에 `'--db'` 없음·`DSN_ENV` 사용을 고정한다 — 이 레포에서 DAG 모양을 고정하는 유일한 테스트다.
- `tests/test_data_checks.py` 나머지: 검사 항목별 판정(접속 실패 메시지에 비밀번호가 안 찍히는 것 포함).
- `tests/test_combined.py`: `combined` 의 수집 경로.
- 공백: 앞 세 태스크의 인자(`--days 3`·`--daily-days 3 --sd-days 3`)와 직렬 순서를 고정하는 테스트 없음. `swing_it.price_adjust` 는 이 레포에서
  테스트하지 않는다(swing-it 쪽).
