# dags/weekly_delisted_stocks.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 생존편향 보정. KRX 상장폐지 마스터를 갱신하고, 폐지 종목의 과거 일봉(네이버)·상장주식수(DART)를 백필한다. 수급 일부(네이버 `frgn.naver`) 태스크 `backfill_delisted_flow` 는 2026-12-07 뺐다(#62 — 엔드포인트가 stock.naver.com 으로 302). 아래 표·흐름의 그 태스크 항목은 제거 전 기록이다.
- 스케줄: `"5 10 * * 6"` — 토요일 10:05 KST. `weekly_price_adjust`(10:40)가 `backfill_delisted_bars` 성공을 센서로 기다린다.
- 켜짐. 쓰는 테이블: `delisted_stocks`, `daily_bars`(`source='naver'`), `shares_outstanding_history`(`source='dart'`),
  `supply_demand`(`source='naver'`, 기관·외국인만), `backfill_markers`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `weekly_delisted_stocks` |
| schedule | `5 10 * * 6` |
| start_date | 2026-07-12 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `maintenance`, `delisted` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_delisted` | `DEFAULT_TASK_KW`(retries=1, 10분) | 시작 |
| `backfill_delisted_bars` | `retries=1, retry_delay=20분` | `collect_delisted >>` |
| `backfill_delisted_shares` | `retries=1, retry_delay=20분` | `backfill_delisted_bars >>` |
| `backfill_delisted_flow` | `retries=1, retry_delay=20분` | `backfill_delisted_shares >>` |

전부 기본 `all_success` 직렬 체인 — 앞이 최종 실패하면 뒤는 전부 `upstream_failed`.

## 3. 데이터 흐름 명세

**collect_delisted** — 자격증명 없음

```
python -m collectors.krx_delisted --db <timescale_dsn()>
```

원천: KRX `finder_listdelisu`(종목 검색 자동완성 위젯, 무로그인). 폐지일은 `daily_bars` 종목별 마지막 거래일로 근사. 쓰는 것: `delisted_stocks`.

**backfill_delisted_bars** — 자격증명 없음

```
python -m collectors.naver_delisted_bars --db <timescale_dsn()>
```

원천: 네이버 siseJson(키움은 폐지 코드에 `return_code=0` 빈 응답). 쓰는 것: `daily_bars`(`source='naver'`, `ON CONFLICT DO NOTHING`).

**backfill_delisted_shares** — `dart_env()`

```
python -m collectors.dart_shares --db <timescale_dsn()>
```

기본 모드 = 폐지 종목. 대상은 `daily_bars.source='naver'` 기준이라 앞 태스크 뒤여야 한다. 원천: DART `stockTotqySttus`.
쓰는 것: `shares_outstanding_history`(`source='dart'`), `backfill_markers`(DART 013 일 때만).

**backfill_delisted_flow** — 자격증명 없음

```
python -m collectors.naver_supply_demand --db <timescale_dsn()>
```

원천: 네이버 `frgn.naver`(기관·외국인 순매매). 쓰는 것: `supply_demand`(`source='naver'`, 개인·기관세부 NULL), `backfill_markers`(`naver_flow`).

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `collect_delisted` | 폐지 마스터 upsert | KRX 가 `[]` 를 줘도 진행·exit 0(AUDIT M-04) — 그러면 뒤 셋이 신규 폐지 0으로 돈다. 예외면 재시도 → 콜백, 뒤 셋 전부 안 돈다 |
| `backfill_delisted_bars` | 신규 폐지 종목 과거 일봉 | 재시도 20분 → 콜백. `weekly_price_adjust` 센서는 90분 timeout 으로 실패(N-05) |
| `backfill_delisted_shares` | 폐지 종목 주식수 | 재시도 → 콜백. `backfill_delisted_flow` 안 돈다 |
| `backfill_delisted_flow` | 폐지 종목 수급 일부 | `frgn.naver` 가 사라졌으면(문서 기록) 빈 본문 → "자료 없음" 마커를 찍고 exit 0(AUDIT H-04) — 통신 실패도 영구 마커가 된다 |

- 실측: 한 태스크가 175.3분 걸린 적이 있다(2026-08-15, 수급). 시간 상한이 없다.
- `backfill_delisted_flow` 가 체인 끝이라 앞 셋과 데이터 의존이 없는데도 `dart_shares` 실패에 묶인다(직렬의 부수 효과).

## 5. 불변식·규약

- §4 공용 헬퍼 사용. 키움 없음 — 토요일 10:00 `daily_short_credit` 와 무관. DART 는 키 로테이션.
- §3 `source` 컬럼으로 키움·네이버·DART 행을 가른다. 네이버 수급은 개인을 NULL 로 둔다(NULL ≠ 0) — 지킨다.
- §3 쓰기 창: 폐지 종목의 과거 행은 압축 청크에 들어간다(백필 특성상 불가피). `DO NOTHING` 이라 기존 행 재기록은 없다(일봉).
- §5: `krx_delisted` 빈 응답 성공(M-04), `naver_supply_demand` 빈 본문 = 마커(H-04) — 두 곳이 규약 위반이다.
- 마커 규약 불일치: `naver_delisted_bars` 는 빈 본문에 마커를 안 찍고 `naver_supply_demand` 는 찍는다(H-04 의 지적).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-04 | High | **해결(#62, 2026-12-07)**: 2026-12-07 `frgn.naver` 가 302 로 사라진 것을 확인하고 `backfill_delisted_flow` 태스크를 뺐다(마커 정리는 별도 DB 작업) — 원래: `frgn.naver` 폐기 의심 + 빈 응답을 "자료 없음" 마커로 영구화, exit 0 | `backfill_delisted_flow` → `collectors.naver_supply_demand` |
| M-04 | Medium | `krx_delisted` 0건 성공 | `collect_delisted` → `collectors.krx_delisted` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: 네 태스크 argv 에 DSN | `"--db", timescale_dsn()` |
| 신규 N-03 | Medium | 시간 상한 없음 — 175분 실측이 있는 DAG 다. `backfill_delisted_bars` 가 걸리면 센서는 90분 뒤 포기하지만 이 DAG 런은 `max_active_runs=1` 로 다음 주를 막는다 | 네 `@task` |
| 관찰 | — | **해소(#62)**: 태스크 제거 — 원래: `backfill_delisted_flow` 는 데이터 의존 없이 체인 끝에 묶여 `dart_shares` 실패에 같이 빠진다. `backfill_delisted_bars >> [shares, flow]` 로 나누면 한쪽 실패가 다른 쪽을 막지 않는다 | `collect_delisted() >> ... >> backfill_delisted_flow()` |
| 관찰 | — | **해결(#62)**: 승인 받아 태스크를 뺐다 — 원래: H-04 로 엔드포인트가 죽었다면 마지막 태스크는 매주 헛돌며 마커만 쌓는다 — 태스크 제거는 §1 승인 대상(수집 대상 축소) | `backfill_delisted_flow` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- 수집기 단위: `tests/test_krx_delisted.py`, `tests/test_naver_delisted_bars.py`, `tests/test_dart_shares.py`, `tests/test_naver_supply_demand.py`.
- 공백: `naver_supply_demand` 의 "통신 실패 ≠ 자료 없음" 구분(H-04), `krx_delisted` 0건 예외(M-04)를 보는 테스트 없음. DAG 의 태스크 순서
  (`backfill_delisted_shares` 가 `bars` 뒤여야 한다는 데이터 의존)를 고정하는 테스트 없음.
