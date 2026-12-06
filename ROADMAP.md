# ROADMAP — 남은 감사 항목과 다음 작업

[← README](README.md) · [감사 결과](AUDIT_MASTER.md) · [아키텍처](ARCHITECTURE.md) · [파일별 코드 리뷰](docs/code_reviews/README.md)

이 문서는 2026-12-06 정적 감사([`AUDIT_MASTER.md`](AUDIT_MASTER.md))와 파일별 코드 리뷰([`docs/code_reviews/`](docs/code_reviews/README.md))에서
아직 닫히지 않은 항목을 우선순위로 줄 세우고, 소유자 결정이 필요한 것과 구조적으로 넓힐 방향을 한곳에 모은다. 감사의
Critical·High 대부분(C-01·H-01~H-04)은 PR #48 에서, 데드코드 L-06·L-09 와 `config.repo_root` 는 타입 힌트 리팩터 PR(#50)에서 고쳤다
(`AUDIT_MASTER.md` "해결 현황 (2026-12-07)"). 여기 적힌 항목은 2026-12-07 `main`(7d7748b) 기준으로 코드에서 다시 확인했다.
새 문제를 만들어 넣지 않는다 — 모든 줄은 괄호 안 문서·파일에서 확인할 수 있다.

## 우선순위 기준

| 등급 | 뜻 | 예 |
|---|---|---|
| **P1** | 저장되는 값이 틀리거나(point-in-time·lookahead), 데이터가 조용히 빠지거나, 공개 레포로 수집 데이터가 샐 수 있다. 다음 작업으로 잡는다 | `knowledge_date` 오기, 폐지 종목 행 누락, `.gitignore` 누락 |
| **P2** | 실패가 초록불로 보이거나(§5), 경보가 묻히거나, 비밀번호가 프로세스 목록에 보이거나, 매주 불필요한 압축 해제를 한다. 운영은 돌지만 다음 사고를 늦게 알게 된다 | 빈 응답 성공 처리, 헬스체크 맹점, DSN argv 노출 |
| **P3** | 수동 실행 경로의 성능, 데드코드, 문서·주석 정정. 여유 있을 때 묶어서 | N+1 조회, `xfail` 로 고정된 정규식 |

"승인" 열이 **§1** 이면 `CLAUDE.md` §1 대상(컨테이너 재생성·이미지 재빌드, `schedule` 변경·수집 대상 축소, 저장값·컬럼 타입 변경,
`DROP`/`DELETE`/`legacy` 이전)이라 코드를 짜기 전에 소유자 승인을 받는다.

## 남은 항목

### High (미해결)

| ID | 우선 | 한 줄 요약 | 영향 | 제안 조치 | 승인 | 이슈 |
|---|---|---|---|---|---|---|
| 리뷰 N-01 (`premarket_news_judgment`) | P1 | `judge_news` 가 기본 `trigger_rule=all_success` (`dags/premarket_news_judgment.py:52`) | 토스 차단(2026-10-30~)으로 `collect_toss_news` 가 평일마다 실패 → 판정이 `upstream_failed`, 장전 판정이 한 건도 안 생긴다. 콜백도 없어 "실행 0회" 와 같다(§5) | `daily_news.judge_news`(`dags/daily_news.py:55`)처럼 `all_done`, 두 DAG 의 trigger_rule 을 AST 테스트로 고정. C-01 수정(PR #48)이 먼저 들어가 있어 지금 켜도 날짜는 맞다 | 불필요 | #53 |
| N-01 | P1 | `adjusted_v2.collect` 가 `start` 를 상장 종목 루프에서 덮어써(`collectors/adjusted_v2.py:244`·`:272`) 폐지 종목 쿼리가 마지막 상장 종목의 값을 받는다 | 전 종목 재계산 때 `daily_bars_adj_v2` 의 폐지 종목 행이 조용히 갱신되지 않는다(`date >= NULL` → 0행, 오류 없음) | 지역 변수 이름 분리(`krx_start`), 상장 1·폐지 1 가짜 연결로 `collect` 테스트. 수정 뒤 한 번 재계산 | 코드 불필요 · 재계산 실행은 운영 판단 | #54 |

H-04 는 코드가 고쳐졌지만(PR #48) 엔드포인트가 죽었다면 태스크를 빼는 결정이 남았다 — 아래 "운영 결정 대기". C-01 의 기존 행 이전과 compose `TZ` 도 같다.

### Medium

| ID | 우선 | 한 줄 요약 | 영향 | 제안 조치 | 승인 | 이슈 |
|---|---|---|---|---|---|---|
| M-07 | P1 | `.gitignore` 에 `data/` 가 없다(`collectors/storage.py` `default_db_path()` 는 `<repo>/data/kr_quant.db`) | 로컬 수집 뒤 `git add -A` 하면 수집 데이터가 공개 레포로 간다(§6 넘지 않는 선) | `.gitignore` 에 `data/` 한 줄 | 불필요 | #55 |
| M-01 | P1 | `earnings_backfill --knowledge-date avail` 이 늦게 낸 실적에도 법정 마감일을 `knowledge_date` 로 찍는다(`collectors/dart_earnings.py:438`) | 실제 공시가 마감 뒤인 분기가 백테스트에서 일찍 보인다(point-in-time 위반, docstring 예: 2026Q2 avail 08-14·실제 10-07) | `earnings_disclosures` 접수일과 `max(avail, filed)`. 기존 행 영향은 읽기 전용 조인으로 먼저 잰다 | 코드 불필요 · 기존 행 정정 §1 | #56 |
| M-02 | P2 | `naver_mstock.get_json` 이 4xx 전부(429 포함)를 `None` 으로(`collectors/naver_mstock.py:78`) | 레이트리밋이 "자료 없음" 으로 굳어 목표가·의견 NULL 행이 영구 저장, 백필은 종목을 영구 건너뛴다 | 408·429 는 재시도, 상세가 `None` 이면 저장하지 않음 | 불필요 | #57 |
| M-04 | P2 | `krx_delisted`·`news_dart` 가 빈 원천 응답을 성공 처리(`collectors/krx_delisted.py:101`, `collectors/news_dart.py:104`) | 폐지 목록·공시가 0건이어도 초록불(§5 반복 사고 부류) | 폐지 목록 0건은 예외, DART 키 없음은 예외, 평일 0건은 경고부터(공휴일 오경보) | 불필요 | #57 |
| M-03 | P2 | TimescaleDB DSN(비밀번호 포함)이 모든 수집기 argv 에 실린다(`dags/_common.py:87` `timescale_dsn()` → `"--db", timescale_dsn()`) | `ps`·`/proc/<pid>/cmdline`·`docker top` 에 비밀번호가 보인다. `_masked` 는 로그만 가린다 | `run_collector` 가 `--db` 값을 `KR_QUANT_DB` env 로 옮기고 `storage.connect` 가 `env:KR_QUANT_DB` 센티널을 읽는다(DAG 파일 무변경) | 불필요 | #58 |
| M-06 | P2 | 주간 업종 백필이 `sector_index --days 0` 으로 매주 ~600거래일 전량 upsert(`dags/weekly_history_backfill.py:69`) | 30일 압축 경계 밖 ~97% 청크를 매주 해제→재압축(§3 위반) | `--resume-depth` 로 이미 깊이가 닿은 업종 건너뛰기. 540 은 업종별 `min(date)` 로 먼저 확인 | 불필요(스케줄·대상 그대로) | #60 |
| M-08 | P2 | Airflow 웹서버가 stale pid 파일로 재시작 루프(2026-11-09~ 하루 ~700회, 12-06 수동 복구) | 재발하면 UI 가 다시 죽는다 | compose 웹서버 `--pid` 를 tmpfs 경로로(`docker-compose.airflow.yml:140`) | **§1** 재생성 | #61 |
| M-05 | P2 | `storage.to_int` 가 빈 값·파싱 실패를 0 으로(`collectors/storage.py:860`) | 투자자 수급·공매도·신용에 "모름" 이 "없음(0)" 으로 저장(§3 NULL ≠ 0) | `to_int_or_none` 도입. 먼저 캡처한 응답에서 필드별 `''` 빈도를 잰다 | **§1** 저장값 변경 | — |

### Low

| ID | 우선 | 한 줄 요약 | 영향 | 제안 조치 | 승인 | 이슈 |
|---|---|---|---|---|---|---|
| L-01 | P2 | `supply_demand` 투자자 11개 컬럼이 정본 DDL 에서 `INTEGER`(`sql/init_timescale.sql:185-195`) | 한 값이 21억을 넘으면 100종목 청크 flush 전체가 죽는다(드묾). §2 "수량은 BIGINT" | 운영 DB 타입 확인 뒤 migration | **§1** 압축 하이퍼테이블 타입 변경 | — |
| L-02 | P3 | DSN 을 URL 인코딩 없이 조립, 마스킹 정규식이 `/` 든 비밀번호를 못 가린다(`dags/_common.py:97`, `collectors/config.py:106`) | 특수문자 비밀번호면 접속 실패·마스킹 누락 | `urllib.parse.quote` | 불필요 | #58 |
| L-03 | P3 | `to_float_or_none` 이 숫자 `0` 을 `None` 으로(`collectors/storage.py:892`), 운영 호출 없음 | 쓰는 순간 NULL ≠ 0 위반 | 삭제하거나 `str(s) if s is not None else ""`. 고치면 `tests/test_storage_edges.py:81` 의 `xfail` 제거 | 불필요 | — |
| L-04 | P3 | `mask_secrets` 가 `access_token=`·`myapi_key=` 를 못 가린다(`collectors/config.py:128`) | 그런 쿼리 문자열이 로그에 남는다 | 정규식 `\w*(?:api_?key\|token)`. `tests/test_config_edges.py:54` `xfail` 제거 | 불필요 | — |
| L-05 | P3 | 백업 스크립트가 `PGPASSWORD` 를 `docker exec` 명령줄에(`scripts/backup_to_gdrive.sh:117` 외 4곳) | 덤프 동안 호스트 `ps` 에 보인다(단일 사용자 호스트라 낮음) | 컨테이너 안 로컬 소켓 접속 — `pg_hba` 확인 후 | 불필요 | — |
| L-07 | P3 | `daily_bars --update` 가 종목마다 `MAX(date)`(`collectors/daily_bars.py:309`) | 수동 실행 ~37분(DAG 는 `--update` 안 씀) | `GROUP BY code` 한 번 | 불필요 | — |
| L-08 | P3 | `news_judge` 기사마다 같은 종목 이력 재조회(`collectors/news_judge.py:623`), `dart_earnings` 루프 안 `set(codes)`(`collectors/dart_earnings.py:649`), `daily_bars` 종목당 커밋 | 불필요한 쿼리·커밋 | 종목별 캐시, `set` 밖으로, 버퍼·flush | 불필요 | — |
| L-10 | P3 | `scipy`·`tenacity`·`yfinance` 는 이 레포에서 import 없음(`docker/requirements.txt:32-36`, 꺼진 Sharadar 용) | 이미지 비대 | Sharadar 블록을 주석으로 묶는다 | **§1** 재빌드 | #61 |

### 리뷰에서 나온 그 밖의 항목

| 출처 | 우선 | 요약 | 승인 | 이슈 |
|---|---|---|---|---|
| `scripts/daily_health_check.sh` 리뷰 N-02 | P2 | `report_failures` 창이 "오늘 00:00 KST 이후" 라 18:10 이후 시작한 태스크(`daily_bars_raw`·`daily_dart_filing_dates`·`weekly_wics`·`daily_index_notices`) 실패가 어느 점검에도 안 잡힌다. `daily_bars_raw` 는 신선도 점검도 없다 | 불필요 | #59 |
| 같은 리뷰 N-08 | P2 | Airflow import error 점검이 없다 — `_common.py` 가 깨지면 전 DAG 가 사라져도 `report_failures`·`report_paused` 로 안 보인다 | 불필요 | #59 |
| `dags/daily_news.py`·`daily_toss_company_news.py` 리뷰 N-04 | P2 | **결정·처리(2026-12-07)**: 토스 수집을 코드에서 껐다 — 원래: 토스 차단으로 평일 최종 실패 4건 + 헬스체크 경보가 매 실행 울려 새 실패가 묻힌다 | §1 승인 받음(2026-12-07) | #62 |
| 여러 DAG 리뷰 N-03 | P3 | `execution_timeout` 없음 — 장전 판정이 09:00 을 넘겨도 돌고, `weekly_delisted_stocks` 가 걸리면 다음 주 런을 막는다 | 불필요 | — |
| `collectors/adjusted_v2.py` 리뷰 | P3 | 종목별 예외 격리 없음 — 한 종목 예외가 재계산을 중간에 멈춰 테이블이 반은 새 규칙이 된다 | 불필요 | — |
| `ARCHITECTURE.md` §6 | P3 | 문서·코드 어긋남: `docs/operations.md` "저장소 구조"(17개 DAG·migration 001~013), `earnings_backfill` docstring "월 1회", `docker/Dockerfile` 머리말 "1 DAG", 센서 주석 "PARALLELISM 3", DAG docstring 의 `wait_and_stop.sh` `report_failures` 인용 | 불필요 | — |

## 운영 결정 대기

코드보다 소유자 판단이 먼저인 것들이다. 전부 §1 대상이다.

1. **compose 재생성·이미지 재빌드 한 번으로 묶기** — M-08(웹서버 pid 를 tmpfs 로), L-10(Sharadar 의존 주석), 그리고 아래 `TZ`·웹훅 URL 반영이
   모두 `docker compose -f docker-compose.airflow.yml up -d [--build]` 를 요구한다(`docs/operations.md` "받은 코드가 언제 효력을 갖나").
   `AUDIT_MASTER.md` §5 도 M-08·L-10 을 한 번의 `up -d --build` 로 묶자고 적었다. 장 마감 뒤 한 번에. → #61
2. **컨테이너 시계(UTC) — C-01 후속** — PR #48 은 `news_judge` 만 KST 로 고쳤고 compose `TZ` 는 일부러 두었다(모든 수집기 시계가 함께 바뀐다).
   같은 UTC 시계를 쓰는 곳(`combined`·`daily_bars`·`short_credit`·`dart_earnings`·`naver_consensus`·`storage.date_days_ago`)은 09:00 KST 이후에
   돌아 우연히 안전하다(`AUDIT_MASTER.md` C-01, `ARCHITECTURE.md` §3). 결정할 것: compose `TZ: Asia/Seoul` 을 넣을지, 아니면 수집기마다
   `ZoneInfo("Asia/Seoul")` 로 명시할지. 함께 C-01 이전에 찍힌 `news_judgments` 행을 읽기 전용 쿼리로 재고 `legacy` 로 옮길지.
3. **토스 뉴스 수집을 끌지 — 결정(2026-12-07): 끈다.** `daily_toss_company_news` 는 `schedule=None`, `daily_news`·`premarket_news_judgment`
   의 `collect_toss_news` 태스크 제거, 헬스체크 `report_toss_news_freshness` 삭제(수집기 모듈은 휴면으로 남김). 배경: 토스가 2026-10-30 부터 비브라우저 요청을 막았고 우회하지 않는다(`ARCHITECTURE.md` §5.1). `daily_news`·
   `premarket_news_judgment`·`daily_toss_company_news` 의 토스 태스크가 평일마다 최종 실패한다(리뷰 N-04). 선택지: 토스 태스크·DAG 를
   `schedule=None`(§4 "켜고 끄는 상태는 코드에")으로 끄고 `report_toss_news_freshness` 를 정리하거나, 차단을 "알려진 장애" 한 줄로 접는다.
   → #62
4. **대체 뉴스 원천** — (2026-12-07: 토스를 껐으니 판정 입력은 이제 DART 공시뿐이다. 대체 원천은 붙이지 않은 채 열어 둔다.) 토스를 끄면 기사 판정 입력은 DART 공시만 남는다(`ARCHITECTURE.md` §4 수집기 표). 다른 원천을 붙일지, 붙인다면
   어느 것인지는 열린 질문이다. 로그인이 필요한 소스는 긁지 않는다(`CLAUDE.md` §6). → #62 에서 결정만 기록
5. **H-04 후속 — `frgn.naver` 태스크 제거 — 결정(2026-12-07): 뺐다.** 같은 날 `frgn.naver?code=005930&page=1` 이 302 →
   `stock.naver.com/domestic/stock/005930/investmentinfo` 로 사라진 것을 확인하고 `backfill_delisted_flow` 를 뺐다(수집기는 휴면).
   `naver_flow` 마커 정리는 별도 DB 작업. 배경: PR #48 이 실패를 마커로 굳히지 않고 exit 1 로 바꿨고, 10-24 이후 주간 런이 전 대상 0건이었다
   (PR #48 커밋 메시지). 엔드포인트가 죽었으면 `weekly_delisted_stocks` 마지막 태스크가 매주 실패한다. 태스크 제거와 죽은 뒤 찍힌
   `backfill_markers(source='naver_flow')` 삭제는 §1(`AUDIT_MASTER.md` H-04). → #62
6. **알림 웹훅 개통** — `ALERT_WEBHOOK_URL` 이 비어 모든 알림이 `alerts.log` 에만 쌓인다(`docs/operations.md` "알림"). 넣는 날 컨테이너 재생성이
   필요하다(같은 절 3단계). → #61
7. **저장값·타입 변경** — M-05(`to_int` → NULL)와 L-01(`INTEGER` → `BIGINT`)은 측정 먼저, 그다음 승인.
8. **레거시 정리** — `scripts/wait_and_stop.sh` 는 크론 참조가 없고 실행하면 승인 없이 Airflow 를 내릴 수 있는 경로가 있어 삭제 후보다
   (리뷰 N-11; `docs/operations.md` 는 되살릴 수 있게 남겨 두었다고 적는다). `daily_toss_company_news` docstring 의 옛 16:30 rlnews 크론
   병행 확인·삭제도 열린 일이다(그 DAG 리뷰). M-01 을 고친 뒤 `earnings` 기존 행 정정, N-01 을 고친 뒤 `daily_bars_adj_v2` 재계산도 여기 속한다.

## 아키텍처 확장 방향

- **타입 검사를 차단 단계로.** #50 이 `collectors/`·`dags/`·`scripts/` 에 타입 힌트를 붙였지만 "Static-only pass … GitHub CI is the first
  execution" 이었다(커밋 메시지). #52 가 mypy 를 비차단 단계로 들였다(첫 런 2026-12-07: 12개 파일 51건, collectors 커버리지 80%). 0 건으로 내린 뒤 `continue-on-error` 를 지워 차단으로 올린다.
- **설정·스키마를 타입으로.** 환경변수 이름이 여러 곳에 흩어져 있고(`ARCHITECTURE.md` §5.4), 이미 한 번 어긋났다 —
  `DART_KEY_ENV_VARS` 는 `_4` 까지 알지만 `airflow-init` 은 `_3` 까지만 시딩한다(`docker-compose.airflow.yml:91-93`, `ARCHITECTURE.md` §2).
  설정을 한 타입으로 모으고 compose 시딩 목록과 같은지 테스트로 묶는다. sqlite `SCHEMA` 와 Postgres DDL 이 둘인 것(`CLAUDE.md` §2)도
  같은 방향의 대상이다.
- **헬스체크 커버리지.** `earnings` 실패는 태스크 상태로만 잡힌다(`CLAUDE.md` §5). 18:10 이후 태스크 실패·`daily_bars_raw` 신선도·import error
  는 맹점이다(리뷰 N-02·N-08). 평일 틱·호가 0행도 백업 스크립트 stderr 한 줄뿐이다(`scripts/backup_to_gdrive.sh` 리뷰 N-18).
- **Postgres 경로 통합 테스트.** 테스트는 sqlite·mock 이라 `ON CONFLICT` 한 문장 내 중복 키, `%s`/`?`, date 타입 같은 PG 전용 동작을 못
  잡는다(`CLAUDE.md` §6, 4e2de05·0068e64). `storage.py` 리뷰도 `mark_checked` PG 중복 코드·`_upsert` 컬럼 보존 비대칭에 테스트가 없다고
  적는다. CI 에 일회용 TimescaleDB 서비스 컨테이너를 띄워 `init_timescale.sql`+migrations 를 적용하고 upsert 를 돌리는 단계가 후보다.
- **DB 사본은 하나.** 두 번째 사본이 없고 디스크가 죽으면 구글 드라이브 백업뿐이다(`docs/operations.md` "머신 가동"). 문서는 "백업에서
  복원한다" 고만 적는다(`docs/guide.md:120`) — 복원 절차와 리허설 기록이 없다. `dump_core` 검증이 제외 목록 교집합만 본다는 관찰(백업 리뷰)도
  있다. 별도 볼륨에 덤프를 복원해 행 수를 대조하는 정기 리허설을 둔다.
- **swing-it 라이브 마운트.** swing-it 작업 트리를 그대로 실행해 버전 핀이 없다(2026-09-14 사고). 근본 해결은 태그로 핀해 이미지에 설치하는
  것으로 적혀 있고 미적용이다(`docs/operations.md` "swing-it 과의 경계"). 이미지 재빌드라 §1.
- **태스크 시간 상한.** `execution_timeout` 이 없는 DAG 가 많다(리뷰 N-03). 공용 `DEFAULT_TASK_KW` 에 기본값을 두고 DAG 별로 덮어쓰는 방식이 가장 작다.

## 진행 방식

- 한 항목(또는 같은 파일을 만지는 두세 항목)을 한 PR 로. 수집기를 고치면 대응 `tests/test_*.py` 도 같은 PR 에(`CLAUDE.md` §6).
- §1 항목은 PR 전에 **무엇이·왜·기존 데이터에 어떤 영향인지** 를 이슈에 적고 승인을 받는다. 행을 지우거나 고칠 때는 `BEGIN` → 예상 행 수
  단언 → `COMMIT`, 지울 행은 `legacy` 스키마로(`CLAUDE.md` §1).
- 테이블·컬럼 변경은 migration + `init_timescale.sql` + `storage.SCHEMA` + `docs/schema.md` 넷을 함께(`CLAUDE.md` §2).
- 항목을 닫으면 `AUDIT_MASTER.md` "해결 현황" 표와 이 문서의 해당 줄을 같이 고친다.
