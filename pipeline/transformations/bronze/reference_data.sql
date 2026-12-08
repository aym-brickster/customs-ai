-- Reference and master data (small static files) loaded as materialized views.

CREATE OR REFRESH MATERIALIZED VIEW ref_products
COMMENT 'Product / material master: description, business unit, HS code from ERP (erp_hs_code) and expert-confirmed HS code (true_hs_code, used as ML label). Synthetic sample data.'
AS SELECT material_id, trade_name, material_description, business_unit, true_hs_code, erp_hs_code, packaging,
  CAST(dual_use_flag AS BOOLEAN) AS dual_use_flag
FROM read_files('${raw_path}/master/products',
  format => 'csv', header => true, schemaHints => 'true_hs_code STRING, erp_hs_code STRING, dual_use_flag STRING');

CREATE OR REFRESH MATERIALIZED VIEW ref_hs_nomenclature
COMMENT 'Harmonized System nomenclature (6-digit subheadings) with chapter descriptions.'
AS SELECT hs_code, hs_chapter, chapter_description, description
FROM read_files('${raw_path}/reference/hs_nomenclature',
  format => 'csv', header => true, schemaHints => 'hs_code STRING, hs_chapter STRING');

CREATE OR REFRESH MATERIALIZED VIEW ref_duty_rates
COMMENT 'MFN and preferential (FTA) duty rates by HS code, origin country and destination. Rates are fractions (0.05 = 5%). Synthetic.'
AS SELECT hs_code, origin_country, destination, CAST(mfn_rate AS DOUBLE) AS mfn_rate,
  CAST(preferential_rate AS DOUBLE) AS preferential_rate, fta_name, CAST(valid_from AS DATE) AS valid_from
FROM read_files('${raw_path}/reference/duty_rates',
  format => 'csv', header => true, schemaHints => 'hs_code STRING, preferential_rate DOUBLE, fta_name STRING');

CREATE OR REFRESH MATERIALIZED VIEW ref_fx_rates
COMMENT 'Monthly customs exchange rates to EUR.'
AS SELECT month, currency, CAST(rate_to_eur AS DOUBLE) AS rate_to_eur
FROM read_files('${raw_path}/reference/fx_rates',
  format => 'csv', header => true, schemaHints => 'month STRING');
