# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 00 Setup
# MAGIC Creates the Unity Catalog schema and volume, the access entitlement table, the broker master and the security functions (row filter and column mask) that the pipeline and governance notebooks use.
# MAGIC
# MAGIC Set the `catalog` and `schema` widgets once; all other notebooks use the same widget names and defaults. You need `USE CATALOG` and `CREATE SCHEMA` on the catalog.

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"
print(FQ)

# COMMAND ----------

# DBTITLE 1,Explain: schema and volume
# MAGIC %md
# MAGIC #### Step 1 - Schema and landing volume
# MAGIC **What happens:** Creates the schema and a Unity Catalog volume `raw`, the governed landing zone for all source files (broker feeds, master data, documents).

# COMMAND ----------

# DBTITLE 1,Schema and volume
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Customs AI Accelerator - synthetic customs data, pipeline, AI and governance assets'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.raw COMMENT 'Landing zone for broker feeds, master data, reference data and documents'")
print(f"/Volumes/{CATALOG}/{SCHEMA}/raw")

# COMMAND ----------

# DBTITLE 1,Explain: entitlements
# MAGIC %md
# MAGIC #### Step 2 - Who may see what: the entitlement table
# MAGIC **What happens:** Creates `access_entitlements` (principal, allowed destination or `*`, may see personal data yes/no) and grants the current user access to all destinations. It also creates `dim_broker`, the broker master with fictional contact persons.
# MAGIC
# MAGIC **Why it matters:** Access rules are driven by data the business can maintain (or by group membership), not hard-coded per report. In production, maintain this table from your identity directory or replace the check with `is_account_group_member()`.

# COMMAND ----------

# DBTITLE 1,Entitlements and broker master
spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.access_entitlements (
  principal STRING COMMENT 'User or service principal (email / application id)',
  allowed_destination STRING COMMENT 'Destination code the principal may see, or * for all',
  can_view_personal_data BOOLEAN COMMENT 'May see unmasked contact details'
) COMMENT 'Customs data entitlements used by row filters and column masks'""")
spark.sql(f"""MERGE INTO {FQ}.access_entitlements t
USING (SELECT current_user() AS principal, '*' AS allowed_destination, true AS can_view_personal_data) s
ON t.principal = s.principal
WHEN NOT MATCHED THEN INSERT *""")

spark.sql(f"""CREATE OR REPLACE TABLE {FQ}.dim_broker (
  broker STRING COMMENT 'Customs broker name (join key to gold_customs_declarations.broker)',
  region STRING COMMENT 'Regions served by the broker',
  data_format STRING COMMENT 'Format of the declaration feed',
  contact_name STRING COMMENT 'Account manager at the broker (personal data)',
  contact_email STRING COMMENT 'E-mail of the account manager (personal data)',
  contact_phone STRING COMMENT 'Phone of the account manager (personal data)',
  sla_delivery_days INT COMMENT 'Contractual delivery time of declaration data in business days'
) COMMENT 'Customs broker master data incl. contact persons. Synthetic sample data.'""")
spark.sql(f"""INSERT INTO {FQ}.dim_broker VALUES
  ('Rhein Customs Services', 'EU', 'CSV (comma), EUR', 'Julia Becker', 'julia.becker@rhein-customs.example', '+49 621 555 0101', 2),
  ('Atlantic Brokerage', 'US, BR', 'JSON lines, USD, HTS-10', 'Michael Turner', 'm.turner@atlantic-brokerage.example', '+1 713 555 0199', 2),
  ('AsiaPac Clearing', 'CN, IN', 'CSV (semicolon), CNY/INR', 'Li Wei', 'li.wei@asiapac-clearing.example', '+86 21 5555 0123', 3)""")
display(spark.table(f"{FQ}.access_entitlements"))

# COMMAND ----------

# DBTITLE 1,Explain: row filter and mask
# MAGIC %md
# MAGIC #### Step 3 - Row filter and column mask
# MAGIC **What happens:**
# MAGIC * `rf_destination` returns true only if the current user is entitled to a declaration's destination. The pipeline attaches it as a **row filter** to `gold_customs_declarations`, so it survives every refresh.
# MAGIC * `mask_personal_data` returns the real value only to users allowed to see personal data, otherwise `*** masked ***`. It is attached as a **column mask** to the contact columns of `dim_broker`.
# MAGIC
# MAGIC **Why it matters:** The rule lives on the table, so SQL, dashboards, Genie, notebooks, apps and agents all get the same filtered and masked result.

# COMMAND ----------

# DBTITLE 1,Row filter and column mask functions
spark.sql(f"""CREATE OR REPLACE FUNCTION {FQ}.rf_destination(destination STRING)
RETURNS BOOLEAN
COMMENT 'Row filter: restricts customs declarations to the destinations a user is entitled to (access_entitlements)'
RETURN EXISTS (
  SELECT 1 FROM {FQ}.access_entitlements e
  WHERE e.principal = current_user() AND (e.allowed_destination = '*' OR e.allowed_destination = destination)
)""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {FQ}.mask_personal_data(value STRING)
RETURNS STRING
COMMENT 'Column mask: shows personal data only to principals with can_view_personal_data = true'
RETURN CASE WHEN EXISTS (
  SELECT 1 FROM {FQ}.access_entitlements e WHERE e.principal = current_user() AND e.can_view_personal_data
) THEN value ELSE '*** masked ***' END""")
for col in ["contact_name", "contact_email", "contact_phone"]:
    spark.sql(f"ALTER TABLE {FQ}.dim_broker ALTER COLUMN {col} SET MASK {FQ}.mask_personal_data")
print("Setup complete. Next: 01_generate_synthetic_data")
