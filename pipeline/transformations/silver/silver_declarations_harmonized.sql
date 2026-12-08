-- ============================================================================================
-- SILVER 1 - One common declaration model (broker data hub)
-- Business logic: every broker describes the same thing differently. Each flow below maps one
-- broker into the same model: one row per declaration line with broker, declaration, date,
-- material, 6-digit HS code, origin, destination, quantity, customs value and duty (local
-- currency), preference claimed yes/no, FTA and proof-of-origin reference.
--   Rhein (EU)        CSV, EUR, already one row per line
--   Atlantic (US, BR) nested JSON: lines are exploded; 10-digit US tariff code -> 6-digit HS; USD
--   AsiaPac (CN, IN)  semicolon CSV, dd.MM.yyyy dates, CNY / INR
-- "Preference claimed" = a free trade agreement rate was requested, whatever the broker calls it.
-- A new broker = one more flow; the target model stays the same.
-- ============================================================================================
CREATE OR REFRESH STREAMING TABLE silver_declarations_harmonized
COMMENT 'All broker declarations harmonized to a common data model (one row per declaration line, local currency). Before data quality rules.';

CREATE FLOW rhein_to_harmonized AS INSERT INTO silver_declarations_harmonized BY NAME
SELECT
  'Rhein Customs Services' AS broker,
  decl_id AS declaration_id,
  to_date(decl_date) AS declaration_date,
  material_id,
  hs_code,
  origin_country,
  dest_country AS destination,
  CAST(quantity_kg AS DOUBLE) AS quantity_kg,
  CAST(customs_value_eur AS DOUBLE) AS customs_value_local,
  CAST(duty_eur AS DOUBLE) AS duty_local,
  'EUR' AS currency,
  lower(preference_claimed) = 'true' AS preference_claimed,
  fta_name,
  origin_certificate,
  incoterm,
  _source_file,
  _ingested_at
FROM STREAM bronze_rhein_declarations;

CREATE FLOW atlantic_to_harmonized AS INSERT INTO silver_declarations_harmonized BY NAME
SELECT
  'Atlantic Brokerage' AS broker,
  declarationNumber AS declaration_id,
  to_date(substr(filingDate, 1, 10)) AS declaration_date,
  l.sku AS material_id,
  substr(regexp_replace(l.tariffCode, '[.]', ''), 1, 6) AS hs_code,  -- HTS 10-digit -> HS 6-digit
  l.countryOfOrigin AS origin_country,
  importCountry AS destination,
  CAST(l.netWeightKg AS DOUBLE) AS quantity_kg,
  CAST(l.enteredValueUSD AS DOUBLE) AS customs_value_local,
  CAST(l.dutyUSD AS DOUBLE) AS duty_local,
  'USD' AS currency,
  l.specialProgram IS NOT NULL AS preference_claimed,
  l.specialProgram AS fta_name,
  l.originDocument AS origin_certificate,
  terms AS incoterm,
  _source_file,
  _ingested_at
FROM (SELECT *, explode(lines) AS l FROM STREAM bronze_atlantic_declarations);

CREATE FLOW asiapac_to_harmonized AS INSERT INTO silver_declarations_harmonized BY NAME
SELECT
  'AsiaPac Clearing' AS broker,
  ref AS declaration_id,
  to_date(date, 'dd.MM.yyyy') AS declaration_date,
  product_code AS material_id,
  hs AS hs_code,
  coo AS origin_country,
  cod AS destination,
  CAST(kg AS DOUBLE) AS quantity_kg,
  CAST(value_local AS DOUBLE) AS customs_value_local,
  CAST(duty_local AS DOUBLE) AS duty_local,
  currency,
  pref_scheme IS NOT NULL AS preference_claimed,
  pref_scheme AS fta_name,
  coo_cert AS origin_certificate,
  incoterm,
  _source_file,
  _ingested_at
FROM STREAM bronze_asiapac_declarations;
