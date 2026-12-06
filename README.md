<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/brand/wordmark-dark.svg">
  <img alt="quant-airflow" src="docs/images/brand/wordmark-light.svg" height="52">
</picture>

# quant-airflow

**상장폐지 종목까지 되살려 TimescaleDB에 적재하는 한국 주식 Airflow 파이프라인입니다.**

시세·수급·실적·주식수·뉴스 판정을 point-in-time으로 모아 백테스트의 생존편향을 저장 층에서 막습니다.

[![CI](https://github.com/younghwan91/quant-airflow/actions/workflows/ci.yml/badge.svg)](https://github.com/younghwan91/quant-airflow/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-younghwan--chae-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/in/younghwan-chae/)

[가이드](docs/guide.md) · [바로 해 보기](#바로-해-보기-키db-없이) · [Quick start](#quick-start) · [스키마](docs/schema.md) · [운영](docs/operations.md) · [English](README.en.md)

</div>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/hero-dark.png">
  <img alt="연도별 일봉이 있는 종목 수 — 지금도 상장(파랑)과 이후 상장폐지(주황). 거래됐던 종목의 31%가 폐지됐고 데이터에 남아 있습니다" src="docs/images/hero-light.png" width="100%">
</picture>

<p align="center"><sub>거래된 적 있는 종목의 31%는 이미 상장폐지됐습니다. 2008년 유니버스의 37%가 빠지지 않도록 상장·폐지 이력을 함께 보관합니다 (<a href="docs/images/hero-data.csv">데이터</a>).</sub></p>

## 바로 해 보기 (키·DB 없이)

```bash
git clone https://github.com/younghwan91/quant-airflow.git && cd quant-airflow
python scripts/demo_survivorship.py
```

```text
[합성 데이터] 2018-01-02 동일가중 매수 후 보유
  지금 상장된 4종목만      : +110.0%
  폐지 3종목 포함 7종목   : +22.6%
  생존편향              : +87.4%p 과대평가
```

실제 종목이 아닌 합성 데이터이고, 편향 크기는 설명용으로 과장했습니다. 폐지 종목이 빠진 유니버스가 수익률을 얼마나 부풀리는지를 파이프라인의 `stocks`/`delisted_stocks` 스키마 위에서 보여 줍니다. 실제 데이터 규모는 위 그림을 참고하시기 바랍니다.

## Quick start

```bash
git clone https://github.com/younghwan91/quant-airflow.git
git clone https://github.com/younghwan91/swing-it.git ../swing-it                       # compose가 읽기 전용으로 마운트합니다
git clone https://github.com/younghwan91/portfolio-research.git ../portfolio-research  # sibling 저장소
cd quant-airflow
cp .env.example .env   # TIMESCALE_HOST·KR_QUANT_DB 추가, TIMESCALE_PORT=5433 설정

docker compose -f docker-compose.replica.yml up -d   # TimescaleDB (PRIMARY, external 볼륨)
docker compose -f docker-compose.airflow.yml up -d   # Airflow 스케줄러·웹서버
```

적재된 데이터는 Postgres 클라이언트로 바로 조회할 수 있습니다.

```python
import os
import pandas as pd, psycopg2

conn = psycopg2.connect(
    host=os.environ["TIMESCALE_HOST"], port=5433, dbname="kr_quant",
    user=os.environ["TIMESCALE_USER"], password=os.environ["TIMESCALE_PASSWORD"],
)
df = pd.read_sql(
    "SELECT * FROM daily_bars_adjusted WHERE code = %s ORDER BY date",
    conn, params=("005930",),
)
```

위 DB 명령은 이미 데이터가 들어 있는 볼륨을 띄우는 방식입니다. 새 머신에 처음 구축할 때는 [설정·운영 가이드](docs/guide.md#설정운영)를 참고하시기 바랍니다.

## 무엇을 수집하나

Airflow(LocalExecutor) DAG 23개 가운데 21개가 스케줄로 동작합니다. 모든 수집기는 `(code, date)` 기준 멱등 upsert로 동작하며 행마다 `source`(`kiwoom`/`naver`/`krx`/`dart`)를 기록합니다.

- **일봉·수급·업종지수**: 키움 REST에서 장 마감 후 잠정치를 받고, 다음 날 새벽 `daily_finalize`가 확정치로 덮습니다.
- **상장폐지 종목 복원**: KRX 폐지 마스터, 네이버 과거 일봉, DART 상장주식수를 3층으로 복원해 생존편향을 막습니다.
- **실적·상장주식수 (point-in-time)**: DART 공시 정정 이력을 `knowledge_date` 기준으로 쌓아 과거 조회 시 미래 참조를 막습니다.
- **공매도·신용·컨센서스·지수 공지**: 키움, 네이버, wiseindex, KRX에서 일별·주별 시장 지표를 수집합니다.
- **뉴스·공시 LLM 판정**: 토스증권 뉴스와 DART 공시를 Batch API로 판정해 `news_judgments` 테이블에 기록합니다. 토스는 2026-10-30부터 브라우저 밖 요청을 막고 있어 지금은 DART 공시만 들어옵니다.

전체 DAG 일정과 테이블 목록은 [가이드의 수집 목록](docs/guide.md#무엇을-수집하나)에서, 하루 시간표와 모듈 호출 관계는 [`ARCHITECTURE.md`](ARCHITECTURE.md)에서 확인할 수 있습니다.

## 저장소 구조

```text
quant-airflow/
├── dags/                        # Airflow DAG 23개 + 공용 헬퍼 _common.py (run_collector·timescale_dsn·*_env)
├── collectors/                  # 수집기 — `python -m collectors.<이름>` 으로 실행, 조립·적재만 담당
│   ├── storage.py               #   upsert 전체와 sqlite 스키마, Postgres/sqlite 이중 백엔드
│   ├── config.py                #   키 로딩·키움 클라이언트 생성·DSN 마스킹·DART 키 목록
│   ├── kiwoom_cli.py            #   키움 전종목 스윕 공통 CLI
│   ├── proc.py · alert.py       #   자식 프로세스 스트리밍·마스킹 / Discord 알림
│   └── data_checks.py           #   daily_finalize 품질 검사(세션·항등식·카나리아)
├── sql/
│   ├── init_timescale.sql       # 새 DB 를 세우는 전체 DDL(hypertable·압축 정책)
│   └── migrations/              # 기존 DB 변경분, 번호 순서대로 손으로 적용
├── scripts/                     # 헬스체크·백업·알림·크론 래퍼, README 데모·그림
├── deploy/crontab.simnode       # 호스트 크론 정본(헬스체크 2회·백업 2종)
├── docker/                      # Airflow 이미지(Dockerfile·requirements.txt·entrypoint-wrapper.sh)
├── docker-compose.replica.yml   # TimescaleDB PRIMARY(:5433, 이름만 replica)
├── docker-compose.airflow.yml   # Airflow 스케줄러·웹서버·init·메타DB
├── docker-compose.timescale.yml # 새 호스트에 DB 를 처음 세울 때의 참고본(initdb)
├── tests/                       # pytest(sqlite·mock 경로)
└── docs/                        # 가이드·스키마·운영·Sharadar 문서
```

## 처음부터 구축하기

Quick start 의 `.env` 와 compose 두 개 다음에 필요한 것입니다.

1. **빈 DB 를 세울 때**: `docker-compose.replica.yml` 은 external 볼륨을 쓰고 initdb 를 하지 않습니다. `docker-compose.timescale.yml`(initdb 와 `sql/init_timescale.sql` 마운트가 있습니다)을 쓰거나 백업에서 복원합니다. `SELECT pg_is_in_recovery();` 가 `f` 이면 PRIMARY 입니다.
2. **마이그레이션**: 이미 있는 DB 에는 `sql/migrations/NNN_*.sql` 을 번호 순서대로 적용합니다. 적용 기록 테이블이 없으니 각 파일 하단의 검증 쿼리로 확인합니다.

   ```bash
   set -a; . ./.env; set +a
   docker exec -i quant-airflow-timescaledb-replica-1 \
     psql -U "$TIMESCALE_USER" -d "$TIMESCALE_DB" -v ON_ERROR_STOP=1 < sql/migrations/NNN_이름.sql
   ```

3. **Airflow**: `docker compose -f docker-compose.airflow.yml up -d --build`. `airflow-init` 이 메타DB 를 올리고, `.env` 의 키를 Fernet 암호화 Variables 로 등록하고, `dags/*.py` 를 전부 unpause 합니다. 웹 UI 는 `:8080` 입니다. `.env`·`docker/requirements.txt`·`Dockerfile` 을 바꾸면 이 명령을 다시 실행해야 반영되고, `dags/`·`collectors/`·`scripts/` 는 bind-mount 라 바로 반영됩니다(DAG 재파싱은 최대 30분).
4. **호스트 크론**: `deploy/crontab.simnode` 가 정본입니다(헬스체크 11:35·18:10, 백업 16:15·19:00). 파일 안 절대경로를 환경에 맞게 바꿔 설치합니다. 백업 줄은 `rclone` 의 `gdrive:` 원격이 필요합니다.
5. **상태 확인**:

   ```bash
   docker exec quant-airflow-airflow-scheduler-1 airflow dags list-import-errors
   docker exec quant-airflow-airflow-scheduler-1 airflow dags trigger <dag_id>
   tail -40 ~/logs/quant-airflow/daily_health_check.log
   tail ~/logs/quant-airflow/alerts.log   # ALERT_WEBHOOK_URL 이 비어 있으면 알림은 여기에만 쌓입니다
   ```

6. **개발**: `ruff check collectors/ dags/ tests/ scripts/`(0.14.0, CI 와 같은 버전)와 `python -m pytest -q`. 테스트는 sqlite·mock 경로라 Postgres 전용 동작(`ON CONFLICT`, 플레이스홀더, date 타입)은 잡지 못합니다.

키움을 쓰는 수집기를 손으로 돌릴 때는 키움 DAG(06:30, 10:00~10:10, 16:00, 19:00, 일 11:00)와 시각을 겹치지 않습니다. 같은 앱키로 로그인하면 먼저 받은 토큰이 무효가 됩니다.

## 핵심 설정값

DAG 는 수집기를 `python -m collectors.<이름> … --db <DSN>` 으로 부릅니다. 결과에 가장 큰 영향을 주는 인자입니다.

| 인자 | 수집기 | 뜻 | 지금 DAG 값 |
|---|---|---|---|
| `--prod` | 키움 수집기 전부 | 실서버. 없으면 모의서버라 실제 시세가 아닙니다 | 항상 |
| `--rate` | 키움 수집기 | TR 당 초당 요청 수 | 0.9 |
| `--daily-days` · `--sd-days` | `combined` | 최근 N일만 다시 씁니다. **압축 경계 30일 안**으로 둡니다 — 넘기면 upsert 마다 압축 해제→재압축 | 16:00 15 · 06:30 3 |
| `--days` | `sector_index`·`short_credit`·`daily_bars` | 최근 N일(`sector_index` 는 0 = 전체) | 10 · 10 · 5 |
| `--resume-depth` | `short_credit` | 이미 N일 깊이가 있는 종목은 건너뜁니다 | 330 |
| `--knowledge-date` | `dart_earnings` | `today` = 오늘 알게 된 것으로, `avail` = 공시 가능일로 기록. **과거 백필은 `avail`** — `today` 면 과거 시점 백테스트에서 보이지 않습니다 | 백필 `avail` |
| `--corrections-days` | `dart_earnings` | 최근 N일 정정공시는 이미 있어도 다시 받습니다(백필에는 쓰지 않습니다) | 45 |
| `--max-calls` | `dart_filing_dates` | 한 실행의 DART 호출 상한(키당 하루 20,000 을 나눠 씁니다) | 400 |
| `--covered-days` | `naver_consensus` | 최근 N일 안에 컨센서스가 있던 종목만 | 화~금 90 |

`.env` 값은 [가이드의 설정·운영](docs/guide.md#설정운영)에, 전체 환경변수·외부 API·경로 명세는 [`ARCHITECTURE.md`](ARCHITECTURE.md) 5절에 있습니다. `.env` 키 이름은 같은 호스트의 다른 저장소 크론이 그대로 읽으므로 바꾸지 않고, 값에 공백·따옴표를 넣지 않습니다.

## 읽을 때 주의할 점

- **잠정치와 확정치**: 평일 16:00 수집값은 잠정치입니다. 다음 날 새벽 `daily_finalize`가 확정치로 덮어쓰고 조정주가를 다시 계산합니다.
- **NULL ≠ 0**: 원천이 제공하지 않는 값(예: 네이버 폐지 종목 수급의 개인 항목)은 `0`이 아니라 `NULL`로 남깁니다.
- **주문 미실행**: 이 저장소는 원본 데이터 수집·적재만 담당합니다. 전략과 매매 실행은 이 DB를 읽는 별도 저장소에서 처리합니다.
- **미국(Sharadar) 중단**: 구독 해지로 `daily_sharadar` DAG는 비활성화되어 있습니다([상세 안내](docs/sharadar.md)).

설계 원칙, 아키텍처 다이어그램, 품질 검사 기준은 [가이드의 설계 원칙](docs/guide.md#왜-이렇게-만들었나)에 정리되어 있습니다.

## 문서

| 문서 | 내용 |
|---|---|
| [`docs/guide.md`](docs/guide.md) | 전체 DAG 목록, 설계 원칙, 아키텍처 다이어그램, `.env` 설정·운영 |
| [`docs/schema.md`](docs/schema.md) | 테이블, PK, 단위, 압축 설계, 마이그레이션 목록 |
| [`docs/operations.md`](docs/operations.md) | 24/7 단일 호스트 운영, 배포 경로, 알림, 백업 |
| [`docs/sharadar.md`](docs/sharadar.md) | 미국(Sharadar) 파이프라인 설계(중단 상태) |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | 데이터 흐름, DAG 시간표(KST), 모듈 호출 관계, 외부 API·DB·경로·환경변수 명세 |
| [`AUDIT_MASTER.md`](AUDIT_MASTER.md) | 2026-12-06 정적 감사 — 등급별 이슈와 수정 diff, 패치 로드맵 |
| [`docs/code_reviews/`](docs/code_reviews/README.md) | 소스 파일별 심층 코드 리뷰·데이터 흐름 명세(69개) |

## 기여 및 이슈

- 버그 제보와 파이프라인 개선 제안은 [GitHub Issues](https://github.com/younghwan91/quant-airflow/issues)에 남겨 주시기 바랍니다.
- 만든 사람: **채영환 (Younghwan Chae)** · [GitHub @younghwan91](https://github.com/younghwan91) · [LinkedIn](https://www.linkedin.com/in/younghwan-chae/)

## 같은 저자의 도구

- [kiwoom-client](https://github.com/younghwan91/kiwoom-client): 이 파이프라인이 시세를 받는 키움 REST 클라이언트입니다.
- [fin-checkup](https://github.com/younghwan91/fin-checkup): DART 공시로 상장사 재무 신호등을 계산합니다.
- [krx-quant-core](https://github.com/younghwan91/krx-quant-core): 시장 규칙·비용·주문 가드·검증 통계를 맞추는 한국 주식 퀀트 공통 코어입니다.
- [swing-it](https://github.com/younghwan91/swing-it): 알파 가설을 랜덤 버전과 겨루어 심사하는 통계 검증 프레임워크입니다.

## 라이선스

[MIT](LICENSE)
