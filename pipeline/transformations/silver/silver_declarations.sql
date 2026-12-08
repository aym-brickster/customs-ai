-- ============================================================================================
-- SILVER 2 - Trusted declarations (data quality)
-- Business logic: records that would make the numbers wrong are DROPPED; records that are
-- compliance risks are KEPT but counted, because the audit team must see them.
--   DROP  invalid HS code (no duty rate can apply)            -> 160 dropped
--   DROP  customs value <= 0 (duty is calculated on value)    -> 79 dropped
--   DROP  missing declaration date (FX month, period)         -> 0 dropped
--   WARN  missing origin (decides rate and preference)        -> 101 flagged
--   WARN  preference claimed without proof of origin          -> 124 flagged
-- ============================================================================================
-- Data quality rules as code (expectations). Metrics appear in the pipeline's Data quality tab.
-- DROP = invalid records are kept out of downstream analytics; WARN = record kept but tracked for audit follow-up.
CREATE OR REFRESH STREAMING TABLE silver_declarations (
  CONSTRAINT valid_hs_code EXPECT (coalesce(hs_code RLIKE '^[0-9]{6}$', false)) ON VIOLATION DROP ROW,
  CONSTRAINT positive_customs_value EXPECT (customs_value_local > 0) ON VIOLATION DROP ROW,
  CONSTRAINT declaration_date_present EXPECT (declaration_date IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT origin_country_present EXPECT (origin_country IS NOT NULL),
  CONSTRAINT preference_supported_by_certificate EXPECT (NOT preference_claimed OR origin_certificate IS NOT NULL)
)
COMMENT 'Validated customs declarations from all brokers. Invalid HS codes, non-positive values and missing dates are dropped; missing origin and unsupported preference claims are flagged (warn).'
AS SELECT * FROM STREAM silver_declarations_harmonized;
