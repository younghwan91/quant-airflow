-- backfill_markers 의 source='naver_flow' 6행을 legacy 로 옮긴다 (2026-12-07, 사용자 승인)
--
-- 왜: naver_supply_demand(폐지 종목 수급 백필)가 쓰던 finance.naver.com/item/frgn.naver 는 개편으로
-- 사라졌다(2026-12-07 확인: stock.naver.com/domestic/stock/<code>/investmentinfo 로 302). 10-24 이후
-- 주간 런은 전 대상 0건이었고, #48 전에는 그 실패가 "자료 없음" 마커로 굳었다(AUDIT H-04).
-- 남은 6행은 전부 10-31~11-21 에 찍힌 거짓 마커다 — 원천이 살아나거나 대체 원천으로 다시 받을 때
-- 이 종목들이 영구히 건너뛰어지지 않게 지운다. backfill_delisted_flow 태스크는 #76 에서 뺐다.
-- 원래 행은 legacy.backfill_markers_naver_flow 에 보관한다(CLAUDE.md §1, 025 형식).
--
-- 적용(호스트에 psql 이 없다, CLAUDE.md §2):
--   docker exec -i quant-airflow-timescaledb-replica-1 psql -U "$TIMESCALE_USER" -d "$TIMESCALE_DB" \
--     -v ON_ERROR_STOP=1 < sql/migrations/041_archive_naver_flow_markers.sql

BEGIN;

CREATE TABLE legacy.backfill_markers_naver_flow (LIKE public.backfill_markers INCLUDING DEFAULTS);

INSERT INTO legacy.backfill_markers_naver_flow
SELECT * FROM public.backfill_markers WHERE source = 'naver_flow';

DELETE FROM public.backfill_markers WHERE source = 'naver_flow';

DO $$
BEGIN
    IF (SELECT count(*) FROM legacy.backfill_markers_naver_flow) <> 6 THEN
        RAISE EXCEPTION '041: 옮긴 행이 6 이 아니다 — 롤백';
    END IF;
    IF (SELECT min(checked_date) FROM legacy.backfill_markers_naver_flow) < DATE '2026-10-24' THEN
        RAISE EXCEPTION '041: 원천이 죽기 전(10-24 전) 마커가 섞였다 — 롤백';
    END IF;
END $$;

COMMIT;

-- 검증:  SELECT count(*) FROM backfill_markers WHERE source = 'naver_flow';      -- 0
--        SELECT count(*) FROM legacy.backfill_markers_naver_flow;                 -- 6
-- 롤백:  INSERT INTO backfill_markers SELECT * FROM legacy.backfill_markers_naver_flow;
--        DROP TABLE legacy.backfill_markers_naver_flow;
