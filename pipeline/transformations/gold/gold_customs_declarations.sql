-- ============================================================================================
-- GOLD 1 - Certified customs declaration fact
-- Business logic:
--   * One row per unique declaration line (broker + declaration + material); a resent line keeps
--     the first version received -> 19,762 lines.
--   * Enriched with material master (incl. our own ERP HS code), HS chapter, FX of the declaration
--     month (all amounts in EUR), duty rates for code/origin/destination, and the ERP shipment.
--   * Three duty views per line:
--       duty_paid_eur            what the broker declared
--       duty_at_mfn_eur          without any FTA  -> difference = FTA savings
--       duty_at_master_code_eur  if our ERP master code had been declared -> classification risk
--   * Row filter: every user and tool only sees the destinations they are entitled to.
-- ============================================================================================
-- Gold data product: one row per unique declaration line, enriched with master data, nomenclature,
-- duty rates, FX (all amounts in EUR) and supply-chain shipment data. Basis for the metric view, BI and AI.
CREATE OR REFRESH MATERIALIZED VIEW gold_customs_declarations
COMMENT 'Certified customs declaration fact (one row per unique declaration line). Amounts in EUR. duty_at_mfn_eur = duty without any preference; duty_at_master_code_eur = duty if the HS code from the material master had been declared.'
-- Row-level security: Users only see destinations they are entitled to (see access_entitlements).
WITH ROW FILTER ${catalog}.${schema}.rf_destination ON (destination)
AS
WITH dedup AS (
  SELECT * FROM silver_declarations
  QUALIFY row_number() OVER (PARTITION BY broker, declaration_id, material_id ORDER BY _ingested_at) = 1
),
enriched AS (
  SELECT
    d.broker,
    d.declaration_id,
    d.declaration_date,
    CAST(date_trunc('MONTH', d.declaration_date) AS DATE) AS declaration_month,
    d.material_id,
    p.trade_name,
    p.material_description,
    p.business_unit,
    p.dual_use_flag,
    d.hs_code AS declared_hs_code,
    n.hs_chapter,
    n.chapter_description,
    n.description AS hs_description,
    p.erp_hs_code AS master_hs_code,
    d.origin_country,
    d.destination,
    d.incoterm,
    d.quantity_kg,
    d.currency,
    d.customs_value_local,
    d.duty_local,
    round(d.customs_value_local * fx.rate_to_eur, 2) AS customs_value_eur,
    round(d.duty_local * fx.rate_to_eur, 2) AS duty_paid_eur,
    d.preference_claimed,
    d.fta_name,
    d.origin_certificate,
    r.mfn_rate,
    r.preferential_rate,
    r.fta_name AS available_fta,
    CASE WHEN d.preference_claimed THEN coalesce(r.preferential_rate, r.mfn_rate) ELSE r.mfn_rate END AS applicable_rate,
    CASE WHEN d.preference_claimed THEN coalesce(rm.preferential_rate, rm.mfn_rate) ELSE rm.mfn_rate END AS master_code_rate,
    s.shipment_id,
    s.transport_mode,
    s.port_of_entry,
    s.carrier,
    s.plant
  FROM dedup d
  LEFT JOIN ref_products p ON d.material_id = p.material_id
  LEFT JOIN ref_hs_nomenclature n ON d.hs_code = n.hs_code
  LEFT JOIN ref_fx_rates fx ON fx.month = date_format(d.declaration_date, 'yyyy-MM') AND fx.currency = d.currency
  LEFT JOIN ref_duty_rates r ON r.hs_code = d.hs_code AND r.origin_country = d.origin_country AND r.destination = d.destination
  LEFT JOIN ref_duty_rates rm ON rm.hs_code = p.erp_hs_code AND rm.origin_country = d.origin_country AND rm.destination = d.destination
  LEFT JOIN bronze_shipments s ON s.customs_ref = d.declaration_id
)
SELECT
  * EXCEPT (master_code_rate),
  round(customs_value_eur * mfn_rate, 2) AS duty_at_mfn_eur,
  round(customs_value_eur * master_code_rate, 2) AS duty_at_master_code_eur
FROM enriched;
