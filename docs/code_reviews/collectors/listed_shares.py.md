# `collectors/listed_shares.py` — 코드 리뷰 · 데이터 흐름 명세

기준 커밋 `18285dc`. 정적 읽기만 했다.

## 1. 개요

키움 **ka10001**(종목기본정보)의 `flo_stk`(상장주식수, **천 주** 단위)를 종목마다 받아 ×1,000 해 `shares_outstanding_history` 에 **그날 스냅숏**으로 쌓는다
(`source='kiwoom'`, `knowledge_date = date`). 키움은 현재값만 주므로 과거 백필은 불가 — 2016~2025 는 `dart_shares --listed` 가 채운다(`docs/schema.md`).

| DAG(KST) | 인자 |
|---|---|
| `weekly_listed_shares` 화 10:10 | `--market all --prod`(`--rate` 기본 0.9) |

10:00 `daily_short_credit`·10:05 `daily_collection_catchup` 과 5분 간격으로 로그인 시각을 벌린다(DAG docstring "토큰 가드"). 헬스체크가 `shares` `max(date)` 를 본다.
읽는 쪽: point-in-time 시총(`daily_bars_raw.close × shares_outstanding`), krx-quant-core `load_risk_inputs`.

## 2. 인터페이스

### CLI

공통 플래그(`kiwoom_cli.py.md`)에서 `--all-kinds` 만 빠진다(`add_common_args(all_kinds=False)` → 항상 보통주). 고유 플래그 없음.

| 플래그 | 기본값 | DAG 값 |
|---|---|---|
| `--prod` | 꺼짐 | 켬 |
| `--market` | `all` | `all` |
| `--limit` | 0 | — |
| `--db` | sqlite | `timescale_dsn()` |
| `--rate` | 0.9 | 기본 |

### 함수·상수

```python
_SHARES_FIELD = "flo_stk" ; _SHARES_UNIT_MULTIPLIER = 1000 ; _CHUNK_SIZE = 100
collect(api, con, stocks, *, progress_every=50) -> dict   # done·failed·rows
main() -> int
```

## 3. 데이터 흐름 명세

```
main: open_session → build_universe(보통주) → print_banner → collect
collect:
  today = time.strftime("%Y%m%d")      ← 컨테이너 UTC(10:10 KST = 01:10 UTC, 같은 날)
  for stock:
    ka10001 basic_stock_info(stk_cd) → resp["flo_stk"]  (천 주, 문자열)
    shares = to_int(raw) × 1000        (빈 값·파싱 실패 → 0)
    shares ≤ 0 → failed, "⚠️ … 상장주식수 없음 (flo_stk=…) — 적재 안 함"  (0 을 쓰지 않는다)
    else buffer += (code, today, shares) ; done += 1
    예외 → failed
    len(buffer) ≥ 100 → flush
  끝 flush
flush: upsert_shares_outstanding(con, buffer, source="kiwoom")
       → (code, date, shares, 'kiwoom', knowledge_date=date) PK (code,date) DO UPDATE → 커밋
main: "✅ 완료: done= fail= rows=" → return 0 (항상)
```

- 단위: 주(×1,000). 원천이 천 주 단위라 **끝 세 자리는 항상 000** — 실제 주식수와 최대 999주 차이(대형주엔 무의미, 초소형주 시총엔 0.0x% 수준).
- 날짜: `YYYYMMDD` 문자열 → Postgres DATE.
- point-in-time: `knowledge_date = date`(그날 받은 스냅숏). 2026-11-02 전 키움 행은 NULL 이라 읽는 쪽이 `coalesce(knowledge_date, date)` 로 본다.

## 4. 함수별 상세

### `collect(api, con, stocks, *, progress_every=50)`
- **0 거부가 핵심 불변식**: `to_int` 가 실패를 0 으로 돌려주는 함정을 이 파일만 따로 피한다(AUDIT M-05 가 "listed_shares 만 이 함정을 피한다" 고 적는다).
  0 행이 들어가면 as-of 조회가 그날부터 시총 0 을 집어 가고 분모에서 inf 가 된다(주석의 kr-quant `market_cap_asof` 사례).
- 버퍼 크기 기준(`len(buffer) >= 100`) flush — `short_credit`·`combined` 의 `done % 100` 방식보다 정확하다(실패가 섞여도 100행마다).
- flush 는 종목별 `try` 밖 — DB 예외는 런을 죽인다(exit 1).
- 진행 로그는 `progress_line` 을 쓰지 않고 직접 찍는다(`stats` 에 `skipped` 키가 없다).
- 음수는 `shares <= 0` 으로 함께 거른다.

### `main()`
`all_kinds=False` 파서 → 세션 → 유니버스 → 배너 → `collect` → 정리 → 항상 0(AUDIT H-01).

## 5. 불변식·규약

| 규약 | 상태 |
|---|---|
| 멱등 | PK `(code, date)` upsert — 같은 날 재실행은 같은 행을 덮는다 |
| NULL ≠ 0 | **지킨다** — 0 이하는 저장하지 않고 실패로 센다(행이 없으면 직전 스냅숏이 as-of 로 쓰인다) |
| point-in-time | `knowledge_date = date` 로 지킨다. 다만 PK 에 `source` 가 없어 같은 `(code, date)` 의 다른 소스 행과 충돌한다(아래 신규) |
| 수량 BIGINT(§2) | Postgres `shares_outstanding BIGINT` — 삼성전자 58억 주 안전 |
| 압축 30일 창 | 오늘 한 날짜만 쓴다 — 지킨다 |
| 빈 응답 ≠ 성공 | 종목 단위로는 지킨다(0 → failed). 실패율·빈 유니버스는 못 잡는다(H-01·H-02) |
| 키움 단일 세션 | 로그인 1회. 10:00·10:05 런과 실행 구간이 겹친다(`short_credit.py.md` §6) |

## 6. 발견 사항

| 등급 | 내용 | 근거 | 상태 |
|---|---|---|---|
| High | 전종목 `failed`(예: 응답 필드명 변경으로 전부 0)여도 exit 0 — 이 수집기는 0 을 실패로 세므로 H-01 이 그대로 "전부 실패 + 초록" 이 된다 | `listed_shares.main` | AUDIT H-01 |
| High | 빈 유니버스 성공 | `kiwoom_cli.build_universe` 경유 | AUDIT H-02 |
| Low | **신규** — `shares_outstanding_history` PK 가 `(code, date)` 라 소스가 키에 없다. 키움 런 날짜(화요일)가 DART 기준일(분기말 — 예: 화요일인 3/31·6/30)과 겹치면 키움 `DO UPDATE` 가 같은 행의 `dart` 값·`source`·`knowledge_date`(정정본 접수일)를 덮는다. 반대로 키움 행이 먼저 있으면 `dart_shares` 는 `on_conflict="nothing"` 이라 DART 값이 영영 안 들어간다. 키움 수집 시작(2026-07) 이후 해당 날짜는 2026-06-30 전후뿐이라 영향은 작다 | `storage.upsert_shares_outstanding`(kiwoom 경로) ↔ `dart_shares` `_upsert(on_conflict="nothing")` | 읽기 전용 확인: `SELECT date, source, count(*) FROM shares_outstanding_history WHERE extract(dow FROM date)=2 AND to_char(date,'MMDD') IN ('0331','0630','0930','1231') GROUP BY 1,2` |
| Low | **신규** — `flo_stk` 가 천 주 단위라 저장값이 1,000 주 단위로 잘린다. 같은 테이블의 `dart` 행은 주 단위 정확값이라 소스가 바뀌는 경계에서 시총에 미세한 계단이 생긴다 | `_SHARES_UNIT_MULTIPLIER` | `docs/schema.md` 에 정밀도 명시 |

## 7. 테스트 커버리지

- `tests/test_listed_shares.py`(3건) — 필드가 없거나 비면 0 으로 저장하지 않음, 나쁜 행 하나가 좋은 행을 같이 쓰러뜨리지 않음, 키움 행의 `knowledge_date = date`.
- `test/static-edge-cases` 브랜치의 `test_storage_edges.py::test_upsert_shares_outstanding_source_variants` 가 저장 쪽 소스 분기를 덮는다.
- 빈틈: 단위 ×1,000, 음수 거부, 100행 flush 경계, `main` 종료코드, 소스 간 PK 충돌 — 테스트 없음.
