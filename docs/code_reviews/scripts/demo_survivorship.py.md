# scripts/demo_survivorship.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: 없음(관련 감사 항목 없음)

## 1. 개요

- 역할: README 의 "빠른 시작" 데모. 키·DB·네트워크 없이 합성 데이터 7종목(생존 4·폐지 3)을 임시 sqlite 에 넣고, "2018-01-02 에 동일가중 매수 후 보유" 수익률을 ① 지금 상장 종목만 ② 폐지 포함 전부로 계산해 생존편향 크기를 출력한다.
- 호출: 사람이 `python scripts/demo_survivorship.py`(README.md·README.en.md). 스케줄 없음. 운영 경로 밖.
- 상태: 살아 있다(문서용).

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자·env | 없음 |
| 상수 | `START="2018-01-02"`, `END="2025-12-30"`, `UNIVERSE` — (코드 9000xx, 이름, 시작가, 마지막 거래일, 마지막가, 폐지 여부). 전부 합성이며 실제 종목 코드 대역(9000xx)과 겹치지 않게 골랐다 |
| 단계 | `TemporaryDirectory` 안에 `storage.connect(<tmp>/demo.db)` → `build` → 생존·폐지 코드 목록 → `mean_return` 두 번 → 세 줄 출력 |
| 종료코드 | 0 |
| 계약 | `collectors.storage.connect` 가 sqlite 경로를 받으면 `SCHEMA` 를 만든다는 것, 그리고 `stocks`·`delisted_stocks`·`daily_bars` 의 컬럼 이름(`code,name,market`, `last_trade_date`, `code,date,close,source`) |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 것 | 없음(모듈 상수) |
| 쓰는 것 | 임시 sqlite 파일의 `stocks`·`delisted_stocks`·`daily_bars` — 디렉터리째 종료 시 삭제 |
| 외부 | 없음. 운영 DB·네트워크에 닿지 않는다 |

## 4. 함수별 상세

### `build(con)`
- 각 종목을 폐지 여부에 따라 `delisted_stocks`(market `synthetic`, `last_trade_date`) 또는 `stocks` 에 넣고, 시작일·마지막일 종가 두 행을 `daily_bars`(`source='synthetic'`)에 넣은 뒤 커밋.
- 날짜를 `YYYY-MM-DD` 로 넣는다. 수집기들이 sqlite 에 쓰는 형식은 `YYYYMMDD` 다(`storage.date_days_ago` 등). 이 데모 안에서는 정렬이 일관돼 결과가 맞지만, 같은 파일을 다른 도구(예: 삭제 예정 `sync_to_timescale._to_date`)에 넘기면 깨진다 — 데모 전용이라 실제 피해는 없다(관찰).

### `mean_return(con, codes)`
- 종목마다 `daily_bars` 종가를 날짜순으로 읽어 마지막/처음 − 1, 산술평균. 행이 하나도 없는 코드가 들어오면 `IndexError`, 빈 목록이면 0 나눗셈 — 호출자가 늘 비지 않은 목록을 준다.

### `main()`
- 임시 DB 에서 계산 후 `[합성 데이터]` 머리와 두 수익률, 차이(퍼센트포인트)를 출력한다.

## 5. 불변식·규약

- CLAUDE.md §6: 수집 데이터를 레포·공개 위치에 올리지 않는다 — 합성 데이터만 쓴다. 출력 머리에 `[합성 데이터]` 를 찍어 실제 결과로 오인되지 않게 한다.
- 운영 DB 와 무관하므로 §1·§7 대상이 아니다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| 관찰 | — | sqlite `date` 를 `YYYY-MM-DD` 로 넣는다(수집기 규약은 `YYYYMMDD`). 데모 결과에는 영향이 없다 | `build` |

결함 없음.

## 7. 테스트 커버리지

- `tests/test_demo_survivorship.py::test_survivors_only_overstates_return`: `build` 후 생존 4·폐지 3, 생존만 평균 > 전체 평균, `main()` 출력에 "생존편향" 이 있는지. 스크립트의 모든 함수를 지난다.
