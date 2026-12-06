# 파일별 심층 코드 리뷰

[← README](../../README.md) · [아키텍처](../../ARCHITECTURE.md) · [감사 결과](../../AUDIT_MASTER.md)

소스 파일마다 1:1 로 대응하는 코드 리뷰와 데이터 흐름 명세다. 기준 커밋은 `18285dc`(2026-12-06)이고, 각 문서는 개요·인터페이스·데이터 흐름·함수별 상세·불변식·발견 사항·테스트 커버리지 7절로 되어 있다. 코드는 실행하지 않고 정적으로 읽었다. 위치는 줄 번호가 아니라 심볼(`모듈.함수`)로 가리킨다.

발견 사항의 `AUDIT` ID 는 [`AUDIT_MASTER.md`](../../AUDIT_MASTER.md) 항목이고, C-01·H-01~H-04 는 PR #48 에서 고쳤다. "신규" 표시는 이 리뷰에서 처음 나온 것이다.

## collectors/

- [`collectors/adjusted_v2.py`](collectors/adjusted_v2.py.md)
- [`collectors/alert.py`](collectors/alert.py.md)
- [`collectors/combined.py`](collectors/combined.py.md)
- [`collectors/config.py`](collectors/config.py.md)
- [`collectors/daily_bars.py`](collectors/daily_bars.py.md)
- [`collectors/dart_doc.py`](collectors/dart_doc.py.md)
- [`collectors/dart_doc_run.py`](collectors/dart_doc_run.py.md)
- [`collectors/dart_earnings.py`](collectors/dart_earnings.py.md)
- [`collectors/dart_filing_dates.py`](collectors/dart_filing_dates.py.md)
- [`collectors/dart_shares.py`](collectors/dart_shares.py.md)
- [`collectors/data_checks.py`](collectors/data_checks.py.md)
- [`collectors/delisted_history.py`](collectors/delisted_history.py.md)
- [`collectors/flow_history.py`](collectors/flow_history.py.md)
- [`collectors/kiwoom_cli.py`](collectors/kiwoom_cli.py.md)
- [`collectors/krx_delisted.py`](collectors/krx_delisted.py.md)
- [`collectors/krx_index_changes.py`](collectors/krx_index_changes.py.md)
- [`collectors/krx_shares.py`](collectors/krx_shares.py.md)
- [`collectors/listed_naver_ref.py`](collectors/listed_naver_ref.py.md)
- [`collectors/listed_shares.py`](collectors/listed_shares.py.md)
- [`collectors/naver_consensus.py`](collectors/naver_consensus.py.md)
- [`collectors/naver_delisted_bars.py`](collectors/naver_delisted_bars.py.md)
- [`collectors/naver_mstock.py`](collectors/naver_mstock.py.md)
- [`collectors/naver_supply_demand.py`](collectors/naver_supply_demand.py.md)
- [`collectors/news_dart.py`](collectors/news_dart.py.md)
- [`collectors/news_judge.py`](collectors/news_judge.py.md)
- [`collectors/news_toss_company.py`](collectors/news_toss_company.py.md)
- [`collectors/news_toss.py`](collectors/news_toss.py.md)
- [`collectors/proc.py`](collectors/proc.py.md)
- [`collectors/sector_index.py`](collectors/sector_index.py.md)
- [`collectors/sharadar_build.py`](collectors/sharadar_build.py.md)
- [`collectors/sharadar_bulk.py`](collectors/sharadar_bulk.py.md)
- [`collectors/short_credit.py`](collectors/short_credit.py.md)
- [`collectors/storage.py`](collectors/storage.py.md)
- [`collectors/supply_demand.py`](collectors/supply_demand.py.md)
- [`collectors/wics.py`](collectors/wics.py.md)

## dags/

- [`dags/_common.py`](dags/_common.py.md)
- [`dags/daily_bars_raw.py`](dags/daily_bars_raw.py.md)
- [`dags/daily_collection_catchup.py`](dags/daily_collection_catchup.py.md)
- [`dags/daily_collection.py`](dags/daily_collection.py.md)
- [`dags/daily_consensus.py`](dags/daily_consensus.py.md)
- [`dags/daily_dart_filing_dates.py`](dags/daily_dart_filing_dates.py.md)
- [`dags/daily_earnings.py`](dags/daily_earnings.py.md)
- [`dags/daily_finalize.py`](dags/daily_finalize.py.md)
- [`dags/daily_index_notices.py`](dags/daily_index_notices.py.md)
- [`dags/daily_krx_shares.py`](dags/daily_krx_shares.py.md)
- [`dags/daily_naver_research.py`](dags/daily_naver_research.py.md)
- [`dags/daily_news.py`](dags/daily_news.py.md)
- [`dags/daily_price_adjust.py`](dags/daily_price_adjust.py.md)
- [`dags/daily_sharadar.py`](dags/daily_sharadar.py.md)
- [`dags/daily_short_credit.py`](dags/daily_short_credit.py.md)
- [`dags/daily_toss_company_news.py`](dags/daily_toss_company_news.py.md)
- [`dags/earnings_backfill.py`](dags/earnings_backfill.py.md)
- [`dags/monthly_listed_shares_backfill.py`](dags/monthly_listed_shares_backfill.py.md)
- [`dags/premarket_news_judgment.py`](dags/premarket_news_judgment.py.md)
- [`dags/weekly_delisted_stocks.py`](dags/weekly_delisted_stocks.py.md)
- [`dags/weekly_history_backfill.py`](dags/weekly_history_backfill.py.md)
- [`dags/weekly_listed_shares.py`](dags/weekly_listed_shares.py.md)
- [`dags/weekly_price_adjust.py`](dags/weekly_price_adjust.py.md)
- [`dags/weekly_wics.py`](dags/weekly_wics.py.md)

## scripts/

- [`scripts/alert.sh`](scripts/alert.sh.md)
- [`scripts/backup_to_gdrive.sh`](scripts/backup_to_gdrive.sh.md)
- [`scripts/cron_run.sh`](scripts/cron_run.sh.md)
- [`scripts/daily_health_check.sh`](scripts/daily_health_check.sh.md)
- [`scripts/demo_survivorship.py`](scripts/demo_survivorship.py.md)
- [`scripts/hero_style.py`](scripts/hero_style.py.md)
- [`scripts/make_hero.py`](scripts/make_hero.py.md)
- [`scripts/sync_to_timescale.py`](scripts/sync_to_timescale.py.md)
- [`scripts/wait_and_stop.sh`](scripts/wait_and_stop.sh.md)

## deploy/

- [`deploy/crontab.simnode`](deploy/crontab.simnode.md)
