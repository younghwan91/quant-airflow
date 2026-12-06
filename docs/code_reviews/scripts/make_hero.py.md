# scripts/make_hero.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: N-14, L-10

## 1. 개요

- 역할: README 히어로 이미지 생성기. 연도별로 `daily_bars_adj_v2` 에 일봉이 있는 종목 수를 "지금도 상장" / "이후 상장폐지" 로 나눠 누적막대로 그리고(light·dark PNG 2장), 그 집계를 `docs/images/hero-data.csv` 에 남긴다.
- 호출: 사람이 레포 루트에서 `.venv/bin/python scripts/make_hero.py [--from-csv]`. 스케줄 없음, 운영 경로 밖.
- 상태: 살아 있다(문서 자산). 산출물 `docs/images/hero-{light,dark}.png`·`hero-data.csv` 가 커밋돼 있다.

## 2. 구조

| 항목 | 내용 |
|---|---|
| 인자 | `--from-csv` — DB 대신 커밋된 CSV 로 다시 그린다 |
| 입력 env | `KR_QUANT_DB`(DB 모드에서 필수; 없으면 `sys.exit` 메시지). docstring 은 `set -a; . ./.env; set +a` 로 넣으라고 안내한다 |
| 상수 | `ASOF="2026-10-19"`, `FIRST_FULL_YEAR=2008`, `OUT_DIR=docs/images`, `CSV_PATH=docs/images/hero-data.csv`, `SQL` |
| 단계 | 행 로드(DB 또는 CSV) → `draw_factory(rows)` → `hero_style.render_both(..., name="hero", figsize=(12,5))` → 경로 출력 |
| 종료코드 | 0, DSN 없음은 메시지와 함께 1 |
| 계약 | `hero_style` 의 `render_both(draw, out_dir, name, figsize)`·`caption(fig, text, p)` 와 팔레트 키(`surface`·`blue`·`amber`·`ink`·`ink2`·`ink3`). CSV 열 `year,listed,delisted`, `year` 에 `all` 합계 행 |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 DB | kr_quant: `daily_bars_adj_v2`(close not null 인 (code, 연도) 고유쌍), `stocks`, `delisted_stocks`, `kind_delistings` — 읽기 전용 세션 |
| 쓰는 파일 | `docs/images/hero-data.csv`(DB 모드), `docs/images/hero-light.png`·`hero-dark.png` |
| 외부 | 없음 |

## 4. 함수별 상세

### `SQL`
- `u` = (code, 연도) 고유쌍. 폐지 집합 `d` = `delisted_stocks` ∪ `kind_delistings`, 상장 집합 `s` = `stocks`. 연도별 `listed`(s 에 있음)와 `delisted`(s 에 없고 d 에 있음) 개수, 그리고 `all` 합계(고유 코드). 둘 다에 없는 코드(ETF 3종)는 어느 쪽에도 안 센다 — docstring 의 "ETF 제외" 가 이것이다.
- `NOT IN (SELECT code FROM s)` — `stocks.code` 에 NULL 이 있으면 결과가 전부 NULL 로 무너지는 `NOT IN` 함정이 있다. PK 라 NULL 이 없어 지금은 안전하다.

### `_connect(dsn)`
- psycopg(3)가 있으면 `read_only=True`, 없으면 psycopg2 `set_session(readonly=True, autocommit=True)`. 쓰기를 세션 수준에서 막는다. statement_timeout 은 걸지 않는다 — `daily_bars_adj_v2`(1천만 행대) 전량 스캔 쿼리라 사람이 돌리는 임시 조회 규약(메모: 10-14 사고 뒤 timeout 필수)에 어긋난다(관찰).

### `load_from_db()`
- DSN 확인 → 조회 → 정수화 → CSV 덮어쓰기 → 행 반환.

### `load_from_csv()`
- CSV 를 같은 모양으로 읽는다.

### `draw_factory(rows)`
- `all` 행으로 전체 상폐 비율, `FIRST_FULL_YEAR`(2008) 이후 연도만 막대(2007 은 11-22 부터라 막대에서 뺀다, 합계엔 포함). 연도별 상폐 비중 최대 해를 직접 라벨로 짚는다.
- 내부 `draw(fig, ax, p)`: 누적막대 두 개, 제목(전체 상폐 비율), 부제, 주석, 축, 범례, `caption` — 캡션 문자열에 **기간 "2007-11-22 to 2026-10-13" 과 `ASOF`** 가 박혀 있다.

### `main()`
- 인자 파싱, 로드, 렌더, 경로 출력.

## 5. 불변식·규약

- CLAUDE.md §6(공개 레포): 원자료를 커밋하지 않는다. `hero-data.csv` 는 연도별 **종목 수 집계**(정수 몇십 개)라 원 시계열이 아니고 원천을 다시 공급하지도 않는다 — 넘지 않는 선 안쪽으로 보이지만, 그 판단이 어디에도 기록돼 있지 않다(N-14).
- 읽기 전용 세션이라 DB 정합성에 영향이 없다.
- `matplotlib`·`numpy` 는 이 스크립트(와 `hero_style`)만 쓴다 — 감사 L-10 이 런타임 이미지 의존 정리 대상으로 든 항목이다.

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| N-14 | Low | `ASOF` 와 캡션의 기간 문자열이 하드코딩이다. DB 에서 다시 뽑으면 막대 숫자는 새 값인데 캡션은 "Queried 2026-10-19, … to 2026-10-13" 그대로라 그림이 스스로 틀린 출처를 단다. 조회 시각과 `max(date)` 를 쿼리에서 받아 CSV 에 같이 저장하면 `--from-csv` 경로도 맞는다. `hero-data.csv` 공개가 §6 안쪽이라는 판단도 docstring 에 한 줄 남길 것 | `ASOF`, `draw_factory` 의 `caption` 문자열 |
| L-10 | Low(인용) | `matplotlib` 은 README 그림용으로만 쓰인다 — 런타임 이미지(`docker/requirements.txt`)에 둘 이유가 약하다 | 모듈 import(`hero_style` 경유) |
| 관찰 | — | 전량 스캔 임시 조회에 statement_timeout 이 없다 | `_connect`, `load_from_db` |

## 7. 테스트 커버리지

- 테스트 없음. `--from-csv` 경로는 DB 없이 돌아 `draw_factory` 를 CSV 로 검증하는 연기 테스트를 쉽게 붙일 수 있다(matplotlib Agg 백엔드). CI 는 `ruff` 만 이 파일을 본다.
