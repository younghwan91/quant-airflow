# dags/weekly_history_backfill.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 증분 DAG 가 못 채우는 "과거 깊이" 를 주 1회 메운다 — 업종지수(키움이 주는 ~600거래일 전체)와 공매도·신용(키움 한계: 공매도 ~336일,
  신용 ~100일). 신규 상장 종목·신규 업종·DB 재구성 뒤에도 이력이 다시 비지 않게 하는 안전망이다.
- 스케줄: `"0 11 * * 0"` — 일요일 11:00 KST(장 없는 날, `earnings_backfill` 10:00 과 1시간 분리).
- 켜짐. 쓰는 테이블: `sector_index`, `stocks`, `short_selling`, `credit_balance`.

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `weekly_history_backfill` |
| schedule | `0 11 * * 0` |
| start_date | 2026-07-11 KST — 직전 일요일 구간 시작(07-12)보다 앞이라 첫 런이 07-19(주석, §4 첫 구간 규칙) |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS` |
| tags | `kr-quant`, `collection`, `backfill` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `backfill_sector` | `DEFAULT_TASK_KW`(retries=1, 10분) | 시작 |
| `backfill_short_credit` | `DEFAULT_TASK_KW` | `backfill_sector >>` |

## 3. 데이터 흐름 명세

**backfill_sector** — 키움 ●, `kiwoom_env()`

```
python -m collectors.sector_index --prod --days 0 --resume-depth 540 --db <timescale_dsn()>
```

`--days 0` = 업종당 응답 전량(~600거래일) upsert. `--resume-depth 540`: `sector_index` 이력이 이미 오늘-540달력일 이전까지 닿은 업종은 건너뛴다(2026-12-07 실측: 가장 얕은 업종도 2024-12-09 부터라 65업종 전부 스킵, 신규 업종만 받는다). 원천 ka20003·ka20006. 쓰는 것: `sector_index`.

**backfill_short_credit** — 키움 ●, `kiwoom_env()`

```
python -m collectors.short_credit --market all --prod --days 800 --resume-depth 330 --db <timescale_dsn()>
```

- `--resume-depth 330`: `short_selling` 이력이 이미 오늘-330일 이전까지 닿은 종목을 건너뛴다(`codes_with_history_back_to`, 집합 한 번 조회).
  실측 2,545 중 2,463(96.8%) 스킵, 남는 ~82종목만 요청.
- 원천: ka10099(유니버스, `stocks` upsert), ka10014(공매도), ka10013(신용). 쓰는 것: `stocks`, `short_selling`, `credit_balance`.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `backfill_sector` | 깊이가 모자란 업종만 전 이력 기록 | 업종별 실패를 세고 exit 0(H-01) → 거의 항상 초록. 예외면 재시도 → 콜백, `backfill_short_credit` 은 안 돈다 |
| `backfill_short_credit` | 얕은 종목만 800일 창으로 | 종목별 실패 exit 0(H-01). 재시도 → 콜백 |

- 직렬 이유는 TR 버킷이 아니라 앱키 토큰이다(docstring 이 옛 근거를 바로잡았다).
- 깊이 스킵은 **공매도** 이력만 본다. 상장 330일 미만 종목과 공매도가 드물어 행이 얕은 종목은 영원히 "얕음" 이라 매주 800일 창을 다시 받는다 —
  그 종목들의 압축 구간 재기록이 매주 반복된다(규모는 작다).

## 5. 불변식·규약

- §4 공용 헬퍼 사용, 두 키움 태스크 직렬.
- §4 키움 시각: 일요일엔 다른 키움 DAG 가 없다. 앞은 토 10:00 `daily_short_credit`, 뒤는 화 06:30 `daily_finalize`(월요일엔 06:30 런이 없다 —
  월 10:05 catchup 이 다음 키움). 겹침 없음.
- §3 쓰기 창(압축 경계 30일): 지킨다(M-06 고침, #60). 전엔 `backfill_sector` 가 매주 ~600거래일 전량을 upsert — `sector_index` 는 30일 뒤 압축되므로
  쓰기의 ~97% 가 압축 청크 해제→재압축이었다. `backfill_short_credit` 과 같은 `--resume-depth` 를 업종에도 붙였다(540달력일). 신규 업종은
  540일이 지날 때까지 매주 다시 받는다(규모는 업종 몇 개 × 1페이지).
- §5: 두 수집기 모두 종목·업종별 실패를 성공으로 접는다(H-01).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| M-06 | Medium | `sector_index --days 0` 가 매주 압축 청크 ~97% 를 다시 쓴다(§3). **고침(#60)** — `--resume-depth 540` | `backfill_sector` |
| H-01 | High | `sector_index`·`short_credit` 전 종목 실패도 exit 0 — 이 DAG 는 깊이 백필이라 실패가 다음 주까지 안 보인다 | `sector_index.main`, `short_credit.main` |
| H-02 | High | 빈 업종·종목 목록 성공 | `fetch_sector_list`, `build_universe` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: argv 에 DSN | 두 태스크 |
| 신규 N-03 | Medium | 시간 상한 없음 — 일요일이라 겹칠 키움 사용자는 적지만, 걸리면 월 10:05 catchup 까지 토큰을 쥔다 | 두 `@task` |
| 관찰 | — | 깊이 스킵 기준이 공매도 이력뿐이라 신규 상장·공매도 희소 종목은 매주 800일 창 재수집(작은 상시 churn). 신용은 ~100일 한계라 기준으로 쓸 수 없다는 점은 맞다 | `short_credit.codes_with_history_back_to` |

## 7. 테스트 커버리지

- CI "DAG 파싱": 문법만.
- `tests/test_short_credit_resume.py`: `--resume`·`--resume-depth` 스킵 판정.
- `tests/test_sector_index_paging.py`: 업종지수 페이지 넘김, `--resume-depth` 스킵 판정.
- 공백: 종료코드(H-01) 테스트 없음.
