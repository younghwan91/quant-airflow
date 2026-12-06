-- earnings 의 knowledge_date 가 정기보고서 접수일보다 이른 12,700행을 접수일로 옮긴다 (2026-12-07, 사용자 승인)
--
-- 왜: `dart_earnings --knowledge-date avail` 백필(일요일 earnings_backfill)이 법정 마감일(avail_date)로
-- knowledge_date 를 찍어, 실제 정기보고서가 마감보다 늦게 접수된 분기는 point-in-time 조회에서 실제보다
-- 일찍 보였다(AUDIT M-01, 이슈 #56). 값은 정기보고서(사업·반기·분기)에서 오므로 접수일 전에는 알 수 없다.
-- 코드는 #69 가 고쳤다(max(avail, 접수일)). 이 파일은 이미 들어간 행을 고친다.
--
-- 실측(2026-12-07, earnings ⋈ earnings_disclosures kind='periodic'):
--   knowledge_date < rcept_dt 12,700행 = 12,700 (code, period) — 전부 knowledge_date = avail_date,
--   (code, period) 당 한 행, rcept_dt 에 이미 행이 있거나 더 늦은 행이 있는 경우 0 → PK 충돌 없음.
--   분기 2018Q4~2026Q3, 지연 중앙값 2일·최대 214일. earnings 는 hypertable 이 아니다(압축 없음).
-- 원래 행은 legacy.earnings_kd_before_filing 에 접수일과 함께 그대로 보관한다(CLAUDE.md §1, 022·025 형식).
--
-- 적용(호스트에 psql 이 없다, CLAUDE.md §2):
--   docker exec -i quant-airflow-timescaledb-replica-1 psql -U "$TIMESCALE_USER" -d "$TIMESCALE_DB" \
--     -v ON_ERROR_STOP=1 < sql/migrations/040_earnings_kd_to_filing_date.sql

BEGIN;

CREATE TABLE legacy.earnings_kd_before_filing (LIKE public.earnings INCLUDING DEFAULTS);
ALTER TABLE legacy.earnings_kd_before_filing ADD COLUMN rcept_dt DATE;

INSERT INTO legacy.earnings_kd_before_filing
SELECT e.*, d.rcept_dt
  FROM public.earnings e
  JOIN public.earnings_disclosures d
    ON d.code = e.code AND d.period = e.period AND d.kind = 'periodic'
 WHERE e.knowledge_date < d.rcept_dt;

UPDATE public.earnings e
   SET knowledge_date = d.rcept_dt
  FROM public.earnings_disclosures d
 WHERE d.code = e.code AND d.period = e.period AND d.kind = 'periodic'
   AND e.knowledge_date < d.rcept_dt;

DO $$
DECLARE
    moved bigint := (SELECT count(*) FROM legacy.earnings_kd_before_filing);
    early bigint := (SELECT count(*) FROM public.earnings e
                       JOIN public.earnings_disclosures d
                         ON d.code = e.code AND d.period = e.period AND d.kind = 'periodic'
                      WHERE e.knowledge_date < d.rcept_dt);
BEGIN
    IF moved <> 12700 THEN
        RAISE EXCEPTION '040: 보관 행이 12700 이 아니다(%) — 롤백', moved;
    END IF;
    IF early <> 0 THEN
        RAISE EXCEPTION '040: 접수일보다 이른 행이 남았다(%) — 롤백', early;
    END IF;
END $$;

COMMIT;

-- 검증:
--   SELECT count(*) FROM legacy.earnings_kd_before_filing;                                  -- 12700
--   SELECT count(*) FROM earnings e JOIN earnings_disclosures d ON d.code = e.code
--      AND d.period = e.period AND d.kind = 'periodic' WHERE e.knowledge_date < d.rcept_dt;  -- 0
-- 롤백:
--   BEGIN;
--   UPDATE earnings e SET knowledge_date = l.knowledge_date
--     FROM legacy.earnings_kd_before_filing l
--    WHERE e.code = l.code AND e.period = l.period AND e.knowledge_date = l.rcept_dt;
--   DROP TABLE legacy.earnings_kd_before_filing;
--   COMMIT;
