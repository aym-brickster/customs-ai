-- ============================================================================================
-- GOLD 2 - Compliance findings
-- Business logic: the post-clearance audit checklist as rules, each with an estimated duty impact
-- (positive = potential underpayment, negative = overpayment).
--   HS_CODE_MISMATCH          declared code <> ERP master code  High    master-code duty - paid   255
--   PREFERENCE_WITHOUT_PROOF  FTA claimed, no proof reference   High    MFN duty - paid           124
--   MISSING_ORIGIN            no origin country                 Medium  not estimable             101
--   MISSING_HS_IN_MASTER      material has no ERP code          Low     -                       3,444
-- "Duty at risk" on the dashboard sums only positive impacts (294.1K EUR).
-- ============================================================================================
-- Audit Copilot foundation: rule-based compliance findings with estimated financial impact.
-- Rules follow the internal post-clearance audit checklist (document 04 in the raw/documents folder of the volume).
CREATE OR REFRESH MATERIALIZED VIEW gold_audit_findings
COMMENT 'Compliance findings per declaration line with estimated duty impact in EUR (positive = potential underpayment). Rules from the post-clearance audit checklist.'
AS
SELECT broker, declaration_id, declaration_date, material_id, declared_hs_code, master_hs_code, origin_country, destination,
  'HS_CODE_MISMATCH' AS finding_type,
  'Declared HS code differs from the HS code in the material master' AS finding_description,
  'High' AS severity,
  round(duty_at_master_code_eur - duty_paid_eur, 2) AS estimated_duty_impact_eur
FROM gold_customs_declarations
WHERE master_hs_code IS NOT NULL AND declared_hs_code <> master_hs_code

UNION ALL
SELECT broker, declaration_id, declaration_date, material_id, declared_hs_code, master_hs_code, origin_country, destination,
  'PREFERENCE_WITHOUT_PROOF' AS finding_type,
  'Preferential duty claimed without proof of origin reference' AS finding_description,
  'High' AS severity,
  round(duty_at_mfn_eur - duty_paid_eur, 2) AS estimated_duty_impact_eur
FROM gold_customs_declarations
WHERE preference_claimed AND origin_certificate IS NULL

UNION ALL
SELECT broker, declaration_id, declaration_date, material_id, declared_hs_code, master_hs_code, origin_country, destination,
  'MISSING_ORIGIN' AS finding_type,
  'Country of origin missing - duty rate cannot be verified' AS finding_description,
  'Medium' AS severity,
  CAST(NULL AS DOUBLE) AS estimated_duty_impact_eur
FROM gold_customs_declarations
WHERE origin_country IS NULL

UNION ALL
SELECT broker, declaration_id, declaration_date, material_id, declared_hs_code, master_hs_code, origin_country, destination,
  'MISSING_HS_IN_MASTER' AS finding_type,
  'Material has no HS code in the ERP master - classification not documented' AS finding_description,
  'Low' AS severity,
  CAST(NULL AS DOUBLE) AS estimated_duty_impact_eur
FROM gold_customs_declarations
WHERE master_hs_code IS NULL;
