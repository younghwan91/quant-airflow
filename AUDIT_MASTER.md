# AUDIT_MASTER — 전수 정적 감사 (2026-12-06)

[← README](README.md) · [아키텍처](ARCHITECTURE.md) · [로드맵 — 남은 항목 우선순위](ROADMAP.md)

정적 감사 결과다. 코드를 실행하지 않았다(테스트·린터·인터프리터 실행 금지 조건). 버그·보안 감사와 성능·데드코드 분석을
나눠 돌리고, 통합할 때 각 주장을 해당 줄에서 다시 읽어 확인했다. 표기:

- **확인** — 통합 단계에서 그 줄을 다시 읽고 주장이 맞음을 확인했다.
- **코드 확인 · 운영 확인 남음** — 코드상 맞다. 운영 DB 의 기존 행이 얼마나 영향받았는지는 아직 재지 않았다.
- **엔드포인트 확인 남음** — 외부 원천이 아직 살아 있는지 실제 요청으로 확인해야 한다.

모든 수정은 아직 적용하지 않았다. `CLAUDE.md` §1 승인 대상(compose·컨테이너 재생성·스케줄 변경·저장값 변경)은 항목에 표시했다.

## 요약

| 등급 | 건수 | 대표 |
|---|---|---|
| Critical | 1 | 장전 뉴스 판정의 `knowledge_date` 가 하루 앞당겨 찍힌다 (C-01) |
| High | 5 | 키움 스윕이 전종목 실패해도 exit 0 (H-01), 빈 종목 목록을 성공 처리 (H-02), `adjusted_v2` 전체 재계산이 폐지 종목을 조용히 빠뜨림 (N-01, 12-07 추가) |
| Medium | 8 | 늦게 낸 실적에 법정 마감일이 찍힘 (M-01), DSN 비밀번호가 명령줄에 노출 (M-03) |
| Low | 10 | 투자자 수급 컬럼 `INTEGER` (L-01), 데드코드·낡은 참조 |

운영 점검(같은 날)에서 따로 나온 것: 토스 뉴스가 2026-10-30부터 비브라우저 요청 차단(400 `invalid-client-state`)으로 수집 불가.
krx-news-client #30·quant-airflow #43 로 차단을 드러내고 헬스체크를 붙였다. Airflow 웹서버 stale pid 재시작 루프는 pid 파일을 지워 복구했고,
재발 방지(compose)는 §1 승인 대기다. `earnings_disclosures` 정기 수집은 #42·#44·#45 로 해결됐다.

### 해결 현황 (2026-12-07)

| ID | 상태 | 반영 |
|---|---|---|
| C-01·H-01·H-02·H-03·H-04 | 해결 | PR #48 (머지됨) |
| L-06 `upsert_daily_bars_adjusted` | 삭제 | 타입 힌트·docstring 리팩터 PR |
| L-09 `scripts/sync_to_timescale.py` | 삭제(테스트 포함) | 타입 힌트·docstring 리팩터 PR |
| `config.repo_root` `parents[2]` → `parents[1]` | 해결 | 타입 힌트·docstring 리팩터 PR |
| N-01 `adjusted_v2.collect` `start` 재사용 | 미해결 | 12-07 추가, 아래 §1 |

C-01 의 운영 DB 기존 행 점검·`legacy` 이전과 compose `TZ`(§1 승인)는 별도다.

---

## 1. 치명적 버그와 엣지 케이스

### C-01 [Critical] 장전 뉴스 판정 `knowledge_date` 가 UTC 날짜로 찍혀 하루 이르다 — 코드 확인 · 운영 확인 남음

`collectors/news_judge.py:428`

```python
today = today or datetime.now().strftime("%Y%m%d")
```

`today` 는 `_collect_ended`(`news_judge.py:399`)에서 `news_judgments.knowledge_date` 가 된다. Airflow 이미지와
`docker-compose.airflow.yml` 어디에도 `TZ` 가 없어 컨테이너 시계는 UTC 다. `premarket_news_judgment` 는 08:45 KST 에
돈다(`dags/premarket_news_judgment.py:28`, DAG 는 KST) — 그 시각 UTC 날짜는 **전날**이다. `--today` 도 넘기지 않는다
(`premarket_news_judgment.py:51-53`).

- 시나리오: 화 07:30 KST 공시 → 화 08:45 판정 → `knowledge_date = 월`. "월 종가 시점에 알 수 있던 판정" 으로 걸러도
  이 판정이 보인다 = lookahead. `cutoff`·`since` 창(`:430-433`)도 하루 밀린다.
- 같은 UTC 시계를 쓰는 곳은 더 있다(`combined.py`·`daily_bars.py`·`short_credit.py`·`dart_earnings.py`·`naver_consensus.py`·
  `storage.date_days_ago`). 09:00 KST 이후에 도는 것은 날짜가 맞아 지금은 우연히 안전하다. `daily_bars._market_latest_date`
  의 `now_hhmm < "1540"` 비교는 수동 실행 시각에 따라 틀린다.

```diff
 # collectors/news_judge.py
+from zoneinfo import ZoneInfo
 ...
-    today = today or datetime.now().strftime("%Y%m%d")
+    today = today or datetime.now(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d")
```

```diff
 # docker-compose.airflow.yml  x-airflow-common env  (§1 승인 — 컨테이너 재생성)
+  TZ: Asia/Seoul
```

이미 찍힌 행 확인(읽기 전용): `SELECT count(*) FROM news_judgments WHERE (judged_at AT TIME ZONE 'Asia/Seoul')::date <> knowledge_date;`
— 어긋난 행은 `legacy` 로 옮기고 다시 찍는다(§1 승인, migration 022 형식).

### H-01 [High] 키움 전종목 스윕 다섯 개가 전부 실패해도 exit 0 — 확인

`collectors/short_credit.py:251`, `collectors/sector_index.py:145`, `collectors/daily_bars.py:341`,
`collectors/listed_shares.py:138`, `collectors/supply_demand.py:328` 가 종목별 예외를 `stats["failed"]` 로 세고 끝에서 `return 0`.
실패율 가드는 `collectors/combined.py:205-212` 에만 있다.

- 시나리오: 로그인은 됐는데 요청마다 `8005`(토큰 무효, §4). `done=0 fail=2638`, exit 0, Airflow 초록. 헬스체크는 `max(date)`
  만 보므로 반쪽 실패(12-04 공매도 59행처럼)를 놓친다.

```diff
 # collectors/kiwoom_cli.py
+def exit_code(stats: dict[str, int], *, max_fail_ratio: float = 0.2) -> int:
+    """전종목 스윕 종료코드 — 실패율이 높거나 아무것도 못 했으면 1 (CLAUDE.md §5)."""
+    attempted = stats.get("done", 0) + stats.get("failed", 0)
+    if (attempted == 0 and not stats.get("skipped")) or (
+            attempted and stats.get("failed", 0) / attempted > max_fail_ratio):
+        print(f"❌ done={stats.get('done')} fail={stats.get('failed')} — 비정상 종료", flush=True)
+        return 1
+    return 0
```

```diff
 # short_credit.py:251 · sector_index.py:145 · daily_bars.py:341 · listed_shares.py:138 · supply_demand.py:328
-    return 0
+    return exit_code(stats)
```

`combined.py:209-212` 도 같은 헬퍼로 바꾼다. 수집기마다 가짜 API 가 `KiwoomAPIError` 를 던지면 `main()` 이 1 인지 보는 테스트를 붙인다.

### H-02 [High] 빈 종목·업종 목록을 성공으로 넘긴다 — 확인

`collectors/supply_demand.py:68-69`(`fetch_stock_list`), `collectors/kiwoom_cli.py` `build_universe`, `collectors/sector_index.py`
`fetch_sector_list`. ka10099 가 `return_code=0` 에 빈 `list` 를 주면 유니버스가 `[]` 이고, `combined.py:210` 가드는 `attempted == 0`
이라 건너뛴다 — `daily_krx_shares` 22회 rows=0 과 같은 부류(§5).

```diff
 # collectors/kiwoom_cli.py  build_universe
     stocks = fetch_stock_list(api, markets)
+    if not stocks:
+        raise RuntimeError(f"ka10099 종목 목록 0건 ({markets}) — 빈 응답을 성공으로 넘기지 않는다(CLAUDE.md §5)")
```

```diff
 # collectors/sector_index.py  fetch_sector_list
+    if not seen:
+        raise RuntimeError("ka20003 업종 목록 0건 — 빈 응답을 성공으로 넘기지 않는다")
     return [{"code": code, "name": name} for code, name in seen.items()]
```

### H-03 [High] `naver_consensus` 가 0행이어도 `DONE rows=0` exit 0 — 확인

`collectors/naver_consensus.py:149-150`. 화~금은 `--covered-days 90`(최근 컨센서스가 있던 ~650종목)이라 0행은 원천 장애다.
`consensus` 는 헬스체크 대상도 아니다(§5). 0행이 이어지면 다음 실행의 90일 유니버스가 줄어들어 스스로 굳는다.

```diff
     print(f"DONE date={today} rows={n}", flush=True)
+    if pending and n == 0:
+        print(f"❌ {len(pending)}종목 조회했는데 0행 — 원천 장애(CLAUDE.md §5)", file=sys.stderr, flush=True)
+        return 1
     return 0
```

헬스체크(`scripts/daily_health_check.sh`)에 `consensus` `max(date)` 도 넣는다.

### H-04 [High] 주간 폐지 종목 수급 백필이 없어진 `frgn.naver` 를 긁고, 실패도 "자료 없음" 으로 영구 표시 — 코드 확인 · 엔드포인트 확인 남음

`collectors/naver_supply_demand.py:44`(URL), `:205-209`, `:219-222`. 호출: `dags/weekly_delisted_stocks.py` 토요일 마지막 태스크.
`docs/schema.md` 는 옛 `frgn.naver` 가 개편으로 사라졌다고 적는다. `fetch_flow` 가 빈 본문이면 `rows == []` → `exhausted` →
`backfill_markers(naver_flow)` 마커. 통신 실패·레이아웃 변경도 "자료 없음" 으로 굳고, run 은 exit 0.
`naver_delisted_bars.py` 는 빈 본문에 마커를 찍지 않는다 — 같은 규약으로 맞춘다.

```diff
 # collectors/naver_supply_demand.py
 def fetch_flow(...):
     rows: list[tuple] = []
+    got_any_page = False
     for page in range(1, max_pages + 1):
         html = fetch_page(code, page)
         if not html:
             break
+        got_any_page = True
 ...
-    return uniq
+    return uniq if got_any_page else None   # None = 통신 실패, [] = 자료 없음
 ...
         rows = fetch_flow(code, since=args.since, sleep=args.sleep)
+        if rows is None:
+            continue                          # 일시 실패는 마커를 찍지 않는다
         if not rows:
             empty += 1
             exhausted.append(code)
 ...
+    if codes and found == 0:
+        raise SystemExit("대상 전부 0행 — frgn.naver 응답이 바뀌었거나 사라졌다(CLAUDE.md §5)")
```

엔드포인트가 정말 죽었으면 태스크 제거는 §1 승인. 그 전에 `backfill_markers WHERE source='naver_flow'` 를 날짜별로 보고, 죽은 뒤 찍힌 마커는 지운다(§1).

### N-01 [High] `adjusted_v2.collect` 의 `start` 변수 재사용 — 확인 (2026-12-07 추가)

`collectors/adjusted_v2.py` `collect` — `:244`, `:272`, `:285-286`. 수동 전용 수집기다(DAG·크론 없음, `python -m collectors.adjusted_v2`).

`start` 는 처음에 `daily_bars_raw` 의 `min(date)` 로 잡혀(`:244`) 폐지 종목 목록 쿼리(`date >= %s`)에 쓰인다. 그런데 상장 종목
루프 안에서 `start = listing_start(...)`(`:272`)로 **같은 이름을 덮어쓴다**. 루프는 `listed + delisted` 순서라, 폐지 종목 분기의
행 쿼리(`:285-286`, `... WHERE code = %s AND date >= %s`)는 마지막 상장 종목의 `listing_start` 값을 받는다.

- 시나리오: 전 종목 재계산. 마지막 상장 종목은 대개 장외 시세가 없어 `listing_start` 가 `None` → `date >= NULL` → 폐지 종목
  **전부 0행**. 오류 없이 `stats["delisted"]` 는 종목 수만큼 올라가고 `daily_bars_adj_v2` 의 폐지 종목 행은 갱신되지 않는다
  (기존 행은 그대로 남는다 — upsert 라 지우지는 않는다). 마지막 상장 종목에 `pre_listing` 이 있으면 그 날짜 이전 폐지 행만 빠진다.
- 드러나지 않는 이유: `--codes` 에 폐지 코드만 주면 `listed` 가 비어 루프가 `start` 를 덮지 않으므로 정상 동작한다. `collect` 를
  부르는 테스트가 없다(`tests/test_adjusted_v2.py` 는 순수 함수만 본다).

```diff
 # collectors/adjusted_v2.py  collect()
-            start = listing_start([r[0] for r in rows], [d for d, in fetchall(
+            krx_start = listing_start([r[0] for r in rows], [d for d, in fetchall(
                 con, "SELECT date FROM daily_bars_listed_naver WHERE code = %s", (code,))])
-            if start:
-                print(f"  상장 전 장외 시세 {code} ~{start} {sum(r[0] < start for r in rows)}행 → pre_listing", flush=True)
+            if krx_start:
+                print(f"  상장 전 장외 시세 {code} ~{krx_start} {sum(r[0] < krx_start for r in rows)}행 → pre_listing", flush=True)
                 stats["pre_listing"] += 1
-            inferred = infer_events([r for r in rows if not start or r[0] >= start], kiwoom_adj, events)
+            inferred = infer_events([r for r in rows if not krx_start or r[0] >= krx_start], kiwoom_adj, events)
 ...
-            recs = build_code(code, rows, {**events, **inferred}, minutes, start)
+            recs = build_code(code, rows, {**events, **inferred}, minutes, krx_start)
```

재발 방지: 상장 1종목(장외 시세 없음) + 폐지 1종목을 넣은 가짜 연결로 `collect` 를 돌려 폐지 행이 나오는지 보는 테스트.
이미 돈 전체 재계산이 있었다면 `daily_bars_adj_v2` 의 폐지 종목 행은 그 이전 계산값이다 — 수정 뒤 한 번 다시 돌린다.

### M-01 [Medium] `earnings_backfill --knowledge-date avail` 이 늦게 낸 실적에 법정 마감일을 찍는다 — 확인

`collectors/dart_earnings.py:351`

```python
kd = avail if knowledge_date == "avail" else today
```

`avail` = 분기말 +45/90일. 일요일 백필(`dags/earnings_backfill.py`)이 아직 `earnings` 에 없는 (종목, 분기)를 넣으면, 실제 공시가
마감 뒤였어도(같은 파일 docstring 의 226340: 2026Q2 avail 08-14, 실제 10-07) `knowledge_date = avail` 이다. 그 뒤 `daily_earnings`
는 `done_periods` 라 건너뛴다. 이제 `earnings_disclosures` 가 매일 채워지므로 실제 접수일을 쓸 수 있다.

```diff
-                kd = avail if knowledge_date == "avail" else today
+                if knowledge_date == "avail":
+                    filed = filed_dates.get((sc, period))   # earnings_disclosures periodic rcept_dt, YYYYMMDD
+                    kd = max(avail, filed) if filed else (avail if avail < recent_cutoff else today)
+                else:
+                    kd = today
```

`filed_dates` 는 `_run` 에서 한 번 읽는다. 기존 행 영향(읽기 전용): `earnings` ⋈ `earnings_disclosures` 에서 `knowledge_date < rcept_dt`.

### M-02 [Medium] `naver_mstock.get_json` 이 429 를 "자료 없음" 으로 보고, 빈 결과를 영구 저장 — 확인

`collectors/naver_mstock.py:62-64` 가 4xx 전부를 `None` 으로 돌린다. 상세 호출이 429 면 목표가·의견이 NULL 인 행이 저장되고
다음 실행은 `known` 이라 다시 받지 않는다. 백필 모드는 `mark_checked` 로 종목을 영구 건너뛴다.

```diff
         except urllib.error.HTTPError as e:
-            if 400 <= e.code < 500:
+            if 400 <= e.code < 500 and e.code not in (408, 429):
                 return None
```

```diff
             detail = get(f"/research/stock/{code}/{it['researchId']}")
+            if detail is None:
+                continue   # 다음 실행이 다시 받는다 — NULL 목표가로 고정하지 않는다
```

### M-04 [Medium] `krx_delisted`·`news_dart` 가 빈 원천 응답을 성공으로 처리 — 확인

- `collectors/krx_delisted.py:87-88`: `fetch_delisted_list()` 가 `[]` 여도 진행, exit 0.
- `collectors/news_dart.py:73-74`: 키가 없으면 `{"fetched": 0}` 반환. `:86-90`: 평일 0건도 exit 0.

```diff
 # krx_delisted.py
     delisted = fetch_delisted_list()
+    if not delisted:
+        raise SystemExit("KRX finder_listdelisu 0건 — 로그인 벽/응답 형식 변경 의심(CLAUDE.md §5)")
```

```diff
 # news_dart.py collect()
-    if not keys:
-        return {"fetched": 0, "disclosures": 0}
+    if not keys:
+        raise RuntimeError("DART_API_KEY 없음")
```

평일 0건 예외는 공휴일 오경보가 있으니 경고 수준부터 시작한다.

### M-05 [Medium] `storage.to_int` 가 빈 값·파싱 실패를 0 으로 저장 (NULL ≠ 0 위반) — 확인

`collectors/storage.py:775-781`. 투자자 수급(`supply_demand.py:104`), 공매도·신용(`short_credit.py`) 필드가 그대로 0 을 쓴다.
`listed_shares.py` 만 이 함정을 따로 피한다.

```diff
+def to_int_or_none(s: object) -> int | None:
+    """``to_int`` 과 같되 빈 값·파싱 실패는 None(모름) — CLAUDE.md §3 NULL ≠ 0."""
+    text = str(s if s is not None else "").replace("+", "").replace(",", "").strip()
+    if text in ("", "-"):
+        return None
+    try:
+        return int(text)
+    except ValueError:
+        return None
```

```diff
 # supply_demand.build_sd_records
-                *[to_int(row.get(src)) for src in INVESTOR_COLUMNS.values()],
+                *[to_int_or_none(row.get(src)) for src in INVESTOR_COLUMNS.values()],
```

저장값이 바뀌는 변경이다 — 먼저 캡처한 응답에서 필드별 `''` 빈도를 잰다.

---

## 2. 성능과 리소스 병목

`storage._upsert` 는 이미 1,000행 페이지 `execute_values` 와 배치 내 중복 제거를 하고, `combined`·`short_credit`·`listed_shares`·
`naver_consensus` 는 100종목 단위로 flush 한다. 키움·DART 의 순차 루프는 레이트리밋 때문이라 병렬화를 권하지 않는다.

### M-06 [Medium] 주간 업종 백필이 매주 압축 청크 ~97% 를 다시 쓴다 (§3 위반) — 확인

`dags/weekly_history_backfill.py:67` 가 `sector_index --days 0`(업종당 ~600거래일 전량 upsert). `sector_index` 는 30일 뒤 압축된다
(migration 008). ~65업종 × ~600행 ≈ 3.9만 행/주 중 30일 창 밖이 ~97% — 쓸 때마다 압축 해제→재압축.

```diff
 # collectors/sector_index.py
-def collect(..., until: str = "") -> dict[str, int]:
+def collect(..., until: str = "", skip_codes: frozenset[str] = frozenset()) -> dict[str, int]:
 ...
     for i, sector in enumerate(sectors, 1):
         code, name = sector["code"], sector["name"]
+        if code in skip_codes:
+            continue
 ...
+    parser.add_argument("--resume-depth", type=int, default=0,
+                        help="이미 N일 이전까지 이력이 닿은 업종은 건너뜀(주간 깊이 백필용)")
```

```diff
 # dags/weekly_history_backfill.py
-            "--prod", "--days", "0", "--db", timescale_dsn(),
+            "--prod", "--days", "0", "--resume-depth", "540", "--db", timescale_dsn(),
```

540 은 업종별 `min(date)` 로 먼저 확인한다. 스케줄·대상은 그대로라 §1 대상은 아니다.

### L-07 [Low] `daily_bars --update` 가 종목마다 `MAX(date)` 를 따로 조회 (N+1) — 확인

`collectors/daily_bars.py:235-240` → `_latest_date`(`:67-76`). 레포 실측 845ms/쿼리 × 2,628종목 ≈ 37분. 지금 DAG 는 `--update` 를
쓰지 않아 수동 실행만 영향받는다. `combined` 는 이미 `codes_current_as_of` 로 바꿨다.

```diff
+    latest_by_code: dict[str, str] = {}
+    if update:
+        latest_by_code = {c: (d.strftime("%Y%m%d") if hasattr(d, "strftime") else str(d))
+                          for c, d in fetchall(con, f"SELECT code, MAX(date) FROM {table} GROUP BY code")}
 ...
         if update:
-            latest = _latest_date(con, code, table)
+            latest = latest_by_code.get(code)
```

### L-08 [Low] `daily_bars.collect` 가 종목마다 커밋, `news_judge` 가 기사마다 같은 종목 이력 조회, `dart_earnings` 가 루프 안에서 `set()` 재생성 — 확인

- `collectors/daily_bars.py:273-276` — 종목당 upsert·커밋 ≈ 2,630회/일. `combined.collect` 의 버퍼·flush 패턴으로.
- `collectors/news_judge.py:444-447` — `_prior_context(con, ticker, cutoff)` 를 종목별로 캐시.
- `collectors/dart_earnings.py:489`

```diff
-            corp_universe = {sc: cc for sc, cc in corp.items() if sc in set(codes)}
+            code_set = set(codes)
+            corp_universe = {sc: cc for sc, cc in corp.items() if sc in code_set}
```

```diff
 # news_judge.py
+        prior_cache: dict[str, list[dict]] = {}
         for i, (source_type, source_id, item) in enumerate(targets):
-            prior = _prior_context(con, item["ticker"], cutoff)
+            t = item["ticker"]
+            if t not in prior_cache:
+                prior_cache[t] = _prior_context(con, t, cutoff)
+            prior = prior_cache[t]
```

---

## 3. 운영 안정성과 보안

### M-03 [Medium] TimescaleDB DSN(비밀번호 포함)이 모든 수집기 명령줄에 실린다 — 확인

`dags/_common.py:81-86` `timescale_dsn()` → 모든 DAG 가 `"--db", timescale_dsn()`. `_masked` 는 Airflow 로그 줄만 가린다.
자식 argv 는 `ps aux`·`/proc/<pid>/cmdline`·`docker top` 으로 보인다(운영 메모: `pgrep -af` 금지 사유). `daily_finalize` 의
`data_checks` 만 `KR_QUANT_DB` 환경변수로 넘긴다(`dags/daily_finalize.py:99-102`).

```diff
 # dags/_common.py  run_collector
+    env = dict(env or os.environ)
+    if "--db" in cmd:
+        i = cmd.index("--db") + 1
+        env["KR_QUANT_DB"], cmd = cmd[i], [*cmd[:i], "env:KR_QUANT_DB", *cmd[i + 1:]]
     rc = stream_subprocess(cmd, env=env, cwd=cwd)
```

```diff
 # collectors/storage.py  connect()
+    if db_path == "env:KR_QUANT_DB":
+        db_path = os.environ["KR_QUANT_DB"]
```

DAG 파일은 바뀌지 않는다. 센티널이 없을 때 각 수집기의 sqlite 기본 경로는 그대로 둔다.

### M-07 [Medium] `.gitignore` 에 `data/` 가 없다 — 확인

`collectors/storage.py:516-518` `default_db_path()` 는 `<repo>/data/kr_quant.db` 이고 docstring 은 "(gitignored)" 라 적지만
`.gitignore` 에 없다. 로컬에서 수집기를 돌린 뒤 `git add -A` 하면 수집 데이터가 공개 레포에 올라간다(§6 넘지 않는 선).

```diff
 # .gitignore
+data/
```

### M-08 [Medium] Airflow 웹서버가 stale pid 파일로 재시작 루프 — 운영 확인(2026-12-06)

`docker-compose.airflow.yml` 웹서버. 컨테이너가 재시작돼도 쓰기 레이어의 `/opt/airflow/airflow-webserver.pid` 가 남아 gunicorn 이
"Already running" 으로 120초 뒤 죽는다 — 2026-11-09 부터 하루 ~700회. 파일을 지워 복구했다. 재발 방지(§1 승인 — 재생성):

```diff
 # docker-compose.airflow.yml  airflow-webserver (:140)
-    command: webserver
+    command: webserver --pid /run/airflow/webserver.pid
+    tmpfs:
+      - /run/airflow:uid=${AIRFLOW_UID:-50000}   # 재시작마다 비워져 stale pid 가 남지 않는다
```

ENTRYPOINT(`/entrypoint-wrapper.sh`)는 그대로 둔다.

### L-01 [Low] `supply_demand` 투자자 11개 컬럼이 정본 DDL 에서 `INTEGER` — 코드 확인 · 운영 확인 남음

`sql/init_timescale.sql:185-195`. §2 "수량 컬럼은 BIGINT". `ALTER TABLE supply_demand` 는 migration 006 뿐이고 타입을 넓히지 않는다.
`combined.collect` 의 `flush()` 는 종목별 try 밖이라 한 값이 21억 주를 넘으면 100종목 청크 전체가 죽는다(드묾).
운영 DB 타입 확인 뒤 migration(압축 하이퍼테이블 타입 변경 — §1 승인).

```diff
-    individual   INTEGER,
+    individual   BIGINT,
   (… 나머지 투자자 컬럼 10개 동일)
```

### L-02 [Low] DSN 을 URL 인코딩 없이 만들고, 마스킹 정규식이 `/` 가 든 비밀번호를 못 가린다 — 확인

`dags/_common.py:82-86`, `collectors/config.py:85` `_DSN_RE`(`pw = [^@/\s]+`).

```diff
+from urllib.parse import quote
 def timescale_dsn() -> str:
     return (
-        f"postgresql://{os.environ['TIMESCALE_USER']}:{os.environ['TIMESCALE_PASSWORD']}"
+        f"postgresql://{quote(os.environ['TIMESCALE_USER'], safe='')}:{quote(os.environ['TIMESCALE_PASSWORD'], safe='')}"
```

### L-04 [Low] `mask_secrets` 가 `access_token=`·`myapi_key=` 를 못 가린다 — 확인

`collectors/config.py:101` `\b(api_?key|token)=` — 앞에 단어 문자가 붙으면 `\b` 가 성립하지 않는다.
`tests/test_config_edges.py` 의 `xfail(strict=True)` 가 이 동작을 고정한다(고치면 그 테스트의 xfail 표시를 지운다).

```diff
-_QUERY_SECRET_RE = re.compile(r"(?i)\b(api_?key|token)=([^&\s\"']+)")
+_QUERY_SECRET_RE = re.compile(r"(?i)\b(\w*(?:api_?key|token))=([^&\s\"']+)")
```

### L-05 [Low] 백업 스크립트가 `PGPASSWORD` 를 `docker exec` 명령줄에 싣는다 — 확인

`scripts/backup_to_gdrive.sh:117,146,181,203,237` `docker exec -e PGPASSWORD="$DBPASS" …`. 덤프 동안 호스트 `ps` 에 보인다.
단일 사용자 호스트라 위험은 낮다. 컨테이너 안 로컬 소켓 접속이면 비밀번호가 필요 없다.

```diff
-docker exec -e PGPASSWORD="$DBPASS" "$CONTAINER" pg_dump -U "$DBUSER" ...
+docker exec "$CONTAINER" pg_dump -U "$DBUSER" ...   # 로컬 소켓(trust/peer) — pg_hba 확인 후
```

### 표준 로거 대신 `print` — 문제 아님

수집기는 `python -m` CLI 이고 stdout 을 `collectors/proc.stream_subprocess` 가 줄 단위로 마스킹해 태스크 로그에 다시 찍는다.
`print(..., flush=True)` 가 이 구조의 계약이다. 로거로 바꿀 이유가 없다.

### 외부 API 타임아웃·재시도

키움(`kiwoom_cli` `max_retries=5`·레이트리밋), DART(`dart_filing_dates` 30초 타임아웃·키 로테이션), `alert.py`(10초), `naver_mstock`
(타임아웃·재시도)는 갖췄다. 빠진 것은 재시도 분류(M-02 의 429)다.

---

## 4. 데드코드와 의존성

| ID | 위치 | 상태 | 조치 |
|---|---|---|---|
| L-03 | `collectors/storage.py:792` `to_float_or_none` | 운영 코드에서 호출 없음(테스트만). 게다가 숫자 `0` 을 `None` 으로 바꾼다 — `xfail` 테스트로 고정 | 쓰지 않으면 삭제, 쓸 거면 `str(s) if s is not None else ""` |
| L-06 | `collectors/storage.py:1008` `upsert_daily_bars_adjusted` | 호출 없음(`daily_bars_adjusted` 는 swing-it `price_adjust` 가 쓴다) | 삭제 |
| L-09 | `scripts/sync_to_timescale.py` | DAG·크론 호출 없음, 옛 kr-quant sqlite → Timescale 다리. 돌리면 낡은 sqlite 값으로 `DO UPDATE` 덮어쓰기 위험. `tests/test_sync_to_timescale.py` 가 있다 | 다른 레포 크론에서 안 부르는지 확인 후 스크립트·테스트 삭제 |
| L-10 | `docker/requirements.txt:31-37` | `scipy`·`tenacity`·`yfinance` 는 이 레포에서 import 없음(꺼진 Sharadar 의 `opt_portfolio` 용). `duckdb` 는 `sharadar_build.py`, `matplotlib` 은 `scripts/hero_style.py`(README 그림, 런타임 아님)만 씀 | Sharadar 블록을 주석으로 묶어 `schedule` 과 함께 되살리게. 이미지 재빌드라 §1 승인 |
| — | `collectors/supply_demand.py` `collect`·`main` | 정기 호출 없음(수동 깊이 백필 CLI). `fetch_stock_list`·`build_sd_records` 는 살아 있다 | 유지. 비공개 kiwoom_client 속성(`_client`·`_build_headers`)을 쓰는 부분은 kiwoom-client 로 올린다(§3) |
| — | `collectors/dart_earnings.py:14-17,116,152`, `dags/monthly_listed_shares_backfill.py:34` | 삭제된 `collectors/dart.py` 를 아직 인용 | 주석 정정 |
| — | `dags/_common.py:132-133` | 없는 `collectors.sharadar_us` 를 PYTHONPATH 이유로 든다 | `sharadar_bulk`/`sharadar_build` 로 정정 |
| — | `collectors/config.py:31-32` `repo_root()` | `parents[2]` 는 레포의 **상위** 디렉터리 — `.env` 폴백이 엉뚱한 곳을 읽는다. 운영은 env 주입이라 무영향 | `parents[1]` |

---

## 5. 패치 로드맵

| 순서 | ID | 등급 | 승인 | 메모 |
|---|---|---|---|---|
| 1 | C-01 | Critical | `news_judge.py` 는 바로 / compose `TZ` 는 §1 | 기존 어긋난 행 측정 → `legacy` 이동은 §1 |
| 2 | H-01·H-02 | High | 불필요 | 공용 `exit_code` + 빈 목록 예외, 테스트 동반 |
| 3 | H-03 | High | 불필요 | 헬스체크에 `consensus` 추가 |
| 4 | H-04 | High | 태스크 제거면 §1 | 먼저 엔드포인트 실측 |
| 5 | M-07 | Medium | 불필요 | `.gitignore` 한 줄 |
| 6 | M-01 | Medium | 불필요(코드), 기존 행 정정은 §1 | `earnings_disclosures` 이제 매일 채워짐 |
| 7 | M-02·M-04 | Medium | 불필요 | |
| 8 | M-03·L-02 | Medium·Low | 불필요 | `_common` + `storage.connect` |
| 9 | M-06 | Medium | 불필요 | 깊이 기준 540 확인 |
| 10 | M-08·L-10 | Medium·Low | §1(재생성·재빌드) | 한 번의 `up -d --build` 로 묶는다 |
| 11 | M-05·L-01 | Medium·Low | 저장값·타입 변경 — §1 | 빈도 측정 먼저 |
| 12 | L-03~L-09 | Low | 불필요(문서·데드코드) | |

정적 테스트(`tests/test_*_edges.py`, 4파일 81건 — 그중 3건은 L-03·L-04 를 고정하는 `xfail(strict=True)`)는 실행하지 않았다. CI 가 처음 돌릴 때 결과를 확인한다.
