# dags/daily_collection.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함)

## 1. 개요

- 역할: 평일 장 마감 뒤 업종지수와 전종목 일봉·투자자 수급을 키움에서 받아 TimescaleDB 에 직접 upsert 한다. 이 레포의 주력 수집이다.
- 스케줄: `"0 16 * * 1-5"` — 평일 16:00 KST(`start_date` tz `Asia/Seoul`). 평일 휴장일에도 돈다(키움이 그날 봉을 안 줄 뿐).
- 켜짐. 쓰는 테이블: `sector_index`, `daily_bars`, `supply_demand`, `stocks`(유니버스 마스터).
- 16:00 의 그날(T) 값은 잠정치다(애프터마켓 진행 중, 수급 잠정 집계). `daily_finalize`(화~토 06:30)가 T+1 아침에 확정치로 덮는다.
- 하류: `daily_price_adjust`(16:55)의 `ExternalTaskSensor` 가 이 DAG 의 `collect_both` 성공을 기다린다(`execution_delta=55분`).

## 2. 구조

| dag 인자 | 값 |
|---|---|
| dag_id | `daily_collection` |
| schedule | `0 16 * * 1-5` |
| start_date | 2026-01-01 KST |
| catchup / max_active_runs | False / 1 |
| default_args | `DAG_DEFAULT_ARGS`(`on_failure_callback=alert_task_failure`) |
| tags | `kr-quant`, `collection` |

| task_id | 데코레이터 인자 | 의존 |
|---|---|---|
| `collect_sector` | `DEFAULT_TASK_KW`(retries=1, retry_delay=10분), timeout 없음 | 시작 |
| `collect_both` | `DEFAULT_TASK_KW`, timeout 없음 | `collect_sector >>` |

trigger_rule 기본(`all_success`) — `collect_sector` 가 최종 실패하면 `collect_both` 는 `upstream_failed` 로 안 돈다(그날 일봉·수급 0).

## 3. 데이터 흐름 명세

**collect_sector** — 키움 로그인 ●, `kiwoom_env()`

```
python -m collectors.sector_index --prod --days 10 --db <timescale_dsn()>
```

- 원천: 키움 ka20003(업종 목록)·ka20006(업종 일봉). 쓰는 것: `sector_index`(최근 10일 창 upsert). 실측 ~71초.

**collect_both** — 키움 로그인 ●, `kiwoom_env()`

```
python -m collectors.combined --market all --prod --rate 0.9 --daily-days 15 --sd-days 15 --db <timescale_dsn()>
```

- 원천: ka10099(종목 목록 → `kiwoom_cli.build_universe` 가 보통주 필터 후 `stocks` upsert), ka10081(수정주가 일봉), ka10059(투자자 수급).
- 쓰는 것: `stocks`, `daily_bars`(최근 15일 창), `supply_demand`(최근 15일 창). 100종목 단위 버퍼 flush.
- 실측 ~48분(중앙 48.7분), 2,600여 요청 × `--rate 0.9`.

## 4. 태스크별 상세

| 태스크 | 하는 일 | 실패 시 |
|---|---|---|
| `collect_sector` | 업종지수 10일 재수집. 71초짜리라 자격증명이 깨졌으면 48분짜리 앞에서 먼저 죽는다(주석의 순서 근거) | 10분 뒤 1회 재시도 → 최종 실패 시 콜백 알림, `collect_both` 는 `upstream_failed`(콜백 없음). 업종지수 하나 때문에 그날 일봉·수급이 통째로 빠지는 결합이다 |
| `collect_both` | 일봉·수급 15일 창 재수집(전날까지의 잠정치도 덮는다) | 실패율 > 20% 면 `combined.main` 이 1 을 돌려 실패(`combined` 만 가진 가드). 10분 뒤 1회 재시도(전량 ~48분 다시) → 최종 실패 콜백. 하류 `daily_price_adjust` 센서는 20분 기다리다 timeout |

- 빈 응답: `combined` 는 `attempted == 0` 이면 가드를 건너뛰어 0종목도 성공이다(AUDIT H-02). `sector_index` 는 종목별 실패를 세고
  `return 0`(AUDIT H-01) — 업종 목록이 비어도 성공(H-02).
- `collect_sector` 를 `collect_both` 의 상류에 둔 것은 순서 편의이지 데이터 의존이 아니다. `sector_index` 만 실패한 날에도 일봉·수급은 받을 수
  있어야 한다면 `collect_both` 에 `trigger_rule="all_done"` 을 주는 방법이 있다(그러면 직렬은 유지된다) — 다만 자격증명이 깨져 실패한 날엔
  `collect_both` 도 바로 죽으므로 비용은 몇 초다.

## 5. 불변식·규약

- §4 공용 헬퍼 전부 사용. 두 키움 태스크 직렬(`collect_sector >> collect_both`) — 병렬이면 나중 로그인이 앞 토큰을 무효화했다(실측 40런 중 4런).
- §4 DAG 사이 키움 시각: 앞은 10:00~10:50 오전 키움 DAG 들, 뒤는 kqc nightly 17:45(다른 레포, docstring 기준·미확인)와 19:00 `daily_bars_raw`.
  재시도 경로 최악: `collect_both` 가 47분째 실패 → 10분 → 48분 = 17:46 종료로 kqc nightly 17:45 와 겹칠 수 있다(N-07 의 토큰 재발급에 기댄다).
- §3 쓰기 창: 15일 — 압축 경계 30일 안. 주석의 실측(전량 upsert 시 하루 150만 행 churn)이 창을 자른 이유다.
- §3 잠정치: T 값은 `daily_finalize` 가 고친다. 19:00 이후 이 테이블을 읽는 쪽(swing-it 저녁 신호, 16:55 조정가)은 잠정치를 읽는다.
- §5: `combined` 는 실패율 가드가 있지만 `sector_index` 는 없다.
- 시간대: 16:00 KST = 07:00 UTC, 컨테이너(UTC) 날짜와 KST 날짜가 같다 — C-01 영향 없음.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| H-01 | High | `sector_index` 가 업종별 실패를 세고 exit 0 | `collectors.sector_index.main` |
| H-02 | High | ka10099·ka20003 빈 목록이면 0건 성공. `combined` 의 20% 가드는 `attempted == 0` 을 건너뛴다 | `kiwoom_cli.build_universe`, `sector_index.fetch_sector_list`, `combined.main` |
| M-03 | Medium | **해결(#58)**: `run_collector` 가 argv 엔 `env:KR_QUANT_DB` 만 남기고 DSN 은 자식 env 로 넘긴다 — 원래: 두 태스크 argv 에 DSN | `"--db", timescale_dsn()` |
| L-01 | Low | `supply_demand` 투자자 컬럼 `INTEGER` — 한 값이 넘치면 100종목 청크가 같이 죽는다 | `combined.collect` `flush()` |
| L-02 | Low | **해결(#58)**: `TimescaleSettings.dsn` 이 사용자·비밀번호를 퍼센트 인코딩 — 원래: DSN 인코딩 없음 | `_common.timescale_dsn` |
| M-05 | Medium | 수급 빈 값이 `to_int` 로 0 저장(NULL≠0) | `supply_demand.build_sd_records` |
| 신규 N-03 | Medium | `execution_timeout` 없음 — 키움 응답이 걸리면 `collect_both` 가 무한 `running`, 다음 날 16:00 런이 `max_active_runs=1` 로 막히고 그 사이 19:00 `daily_bars_raw`·다음 날 06:30 `daily_finalize` 와 같은 앱키로 겹친다. 실측 48.7분이면 120분 정도가 상한 후보 | 두 `@task(**DEFAULT_TASK_KW)` |
| 신규 N-07 | Low(확인 필요) | 주석은 "나중 로그인이 앞 토큰을 무효화" 를 직렬화 근거로 들지만, 오전 DAG 들(화 10:00/10:05/10:10)은 세션을 겹친 채 돈다 — 실제 보호는 kiwoom-client 의 `return_code 3` 자동 재발급(형제 레포 venv 의 `kiwoom_client.base.TOKEN_ERROR_RETURN_CODES` 로 확인, 운영 이미지 버전은 미확인). 그렇다면 이 DAG 의 직렬화는 세션 겹침이 아니라 "동시 재발급 핑퐁" 비용을 피하는 것이다. 규약 문장을 하나로 맞춰야 한다 | `collect_sector` 주석, `weekly_listed_shares` docstring |
| 관찰 | — | `collect_sector` 실패가 일봉·수급까지 막는다(데이터 의존 없는 직렬). §4 의 직렬 요구는 `all_done` 으로도 지켜진다 | `collect_sector() >> collect_both()` |

## 7. 테스트 커버리지

- CI "DAG 파싱": `ast.parse` 문법 검사뿐.
- `tests/test_combined.py`: 장중 프로브가 미완성 캔들을 무시, 장후엔 오늘 봉 인정, 프로브 실패 시 오늘로 폴백, `--update` 의 테이블별
  최신 판정·0호출 스킵, 수급만 낡은 종목은 그 TR 만, 미완성 캔들이 `daily_bars` 에 안 들어감, 최신 판정 쿼리 2회 — 대부분 `--update`(catchup) 경로다.
- `tests/test_sector_index_paging.py`: 업종지수 페이지 넘김.
- 공백: 이 DAG 의 인자(`--daily-days 15 --sd-days 15`, 태스크 순서)를 고정하는 테스트 없음. `combined.main` 의 20% 가드·0종목 경로,
  `sector_index.main` 종료코드 테스트 없음(H-01·H-02).
