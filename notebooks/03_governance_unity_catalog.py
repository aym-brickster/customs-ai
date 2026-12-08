# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 03 Governance with Unity Catalog
# MAGIC Shows how the customs data foundation is governed centrally: entitlement-driven row filters (users only see declarations for the destinations they are responsible for), column masks for personal data, tags and comments for discovery, and lineage captured automatically.
# MAGIC
# MAGIC Run after `02_create_and_run_pipeline`. The entitlement table, row filter and column mask were created in `00_setup`.

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# DBTITLE 1,Explain: tags
# MAGIC %md
# MAGIC #### Step 1 - Classify and document the data
# MAGIC **What happens:** Adds tags to the schema, tables and columns (medallion tier, broker feed, use case, PII classes on contact columns).
# MAGIC
# MAGIC **Note:** if your account defines *governed tags* with the same keys and restricted values, a statement may be rejected. The cell reports such statements and continues.

# COMMAND ----------

# DBTITLE 1,Tags
stmts = [
  f"ALTER SCHEMA {FQ} SET TAGS ('domain' = 'supply_chain', 'environment' = 'demo')",
  f"ALTER TABLE {FQ}.bronze_rhein_declarations SET TAGS ('quality_tier' = 'bronze', 'broker_feed' = 'rhein')",
  f"ALTER TABLE {FQ}.bronze_atlantic_declarations SET TAGS ('quality_tier' = 'bronze', 'broker_feed' = 'atlantic')",
  f"ALTER TABLE {FQ}.bronze_asiapac_declarations SET TAGS ('quality_tier' = 'bronze', 'broker_feed' = 'asiapac')",
  f"ALTER TABLE {FQ}.silver_declarations SET TAGS ('quality_tier' = 'silver')",
  f"ALTER TABLE {FQ}.gold_customs_declarations SET TAGS ('quality_tier' = 'gold', 'certified' = 'true', 'customs_use_case' = 'tariff_simulation,broker_data_hub,audit,data_platform')",
  f"ALTER TABLE {FQ}.gold_audit_findings SET TAGS ('quality_tier' = 'gold', 'customs_use_case' = 'audit')",
  f"ALTER TABLE {FQ}.dim_broker SET TAGS ('contains_pii' = 'true')",
  f"ALTER TABLE {FQ}.dim_broker ALTER COLUMN contact_email SET TAGS ('pii' = 'email')",
  f"ALTER TABLE {FQ}.dim_broker ALTER COLUMN contact_phone SET TAGS ('pii' = 'phone')",
  f"ALTER TABLE {FQ}.dim_broker ALTER COLUMN contact_name SET TAGS ('pii' = 'name')",
  f"ALTER TABLE {FQ}.gold_customs_declarations ALTER COLUMN customs_value_eur SET TAGS ('unit' = 'EUR')",
  f"ALTER TABLE {FQ}.gold_customs_declarations ALTER COLUMN duty_paid_eur SET TAGS ('unit' = 'EUR')",
]
for s in stmts:
    try: spark.sql(s)
    except Exception as e: print("skipped:", s.split(" SET ")[0], "->", str(e).splitlines()[0][:150])
display(spark.sql(f"SELECT table_name, tag_name, tag_value FROM system.information_schema.table_tags WHERE catalog_name = '{CATALOG}' AND schema_name = '{SCHEMA}' ORDER BY ALL"))

# COMMAND ----------

# DBTITLE 1,Explain: full access
# MAGIC %md
# MAGIC #### Step 2 - What a fully entitled user sees
# MAGIC **What happens:** Counts the visible declarations, lists the visible destinations and reads one broker contact e-mail.
# MAGIC
# MAGIC **Expected output (default data):** 19,762 declarations, destinations `BR,CN,EU,IN,US`, e-mail in clear text.

# COMMAND ----------

# DBTITLE 1,Check: full access
CHECK = f"""SELECT 'declarations visible' AS check, CAST(count(*) AS STRING) AS result FROM {FQ}.gold_customs_declarations
UNION ALL SELECT 'destinations visible', array_join(array_sort(collect_set(destination)), ',') FROM {FQ}.gold_customs_declarations
UNION ALL SELECT 'broker contact (first row)', first(contact_email) FROM {FQ}.dim_broker"""
display(spark.sql(CHECK))

# COMMAND ----------

# DBTITLE 1,Explain: restricted user
# MAGIC %md
# MAGIC #### Step 3 - Same query, restricted user
# MAGIC **What happens:** Temporarily restricts your own entitlement to *EU only, no personal data*, runs exactly the same query, and restores full access in the same cell.
# MAGIC
# MAGIC **Expected output (default data):** 7,853 declarations, only `EU`, e-mail `*** masked ***`. Only the entitlement changed, not the query or the table.

# COMMAND ----------

# DBTITLE 1,Check: restricted user (auto-restore)
try:
    spark.sql(f"UPDATE {FQ}.access_entitlements SET allowed_destination = 'EU', can_view_personal_data = false WHERE principal = current_user()")
    display(spark.sql(CHECK))
finally:
    spark.sql(f"UPDATE {FQ}.access_entitlements SET allowed_destination = '*', can_view_personal_data = true WHERE principal = current_user()")
    print("Full access restored")

# COMMAND ----------

# DBTITLE 1,Explain: lineage
# MAGIC %md
# MAGIC #### Step 4 - Lineage, captured automatically
# MAGIC **What happens:** Reads the Unity Catalog lineage system table: which tables were built from which, recorded automatically for pipelines, notebooks, SQL and models. The same information is shown in Catalog Explorer > *Lineage*. Every query and permission change is also recorded in `system.access.audit`.
# MAGIC
# MAGIC **Note:** system tables are populated with a short delay. If the result is empty right after the pipeline run, re-run the cell later. Requires access to the `system.access` schema.

# COMMAND ----------

# DBTITLE 1,Lineage
display(spark.sql(f"""SELECT DISTINCT source_table_full_name, target_table_full_name, entity_type
FROM system.access.table_lineage
WHERE target_table_catalog = '{CATALOG}' AND target_table_schema = '{SCHEMA}' AND event_date >= current_date() - INTERVAL 7 DAYS
ORDER BY target_table_full_name"""))
