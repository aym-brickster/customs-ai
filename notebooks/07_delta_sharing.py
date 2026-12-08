# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 07 Delta Sharing with a broker
# MAGIC Shares declarations and data quality feedback back to one broker (Rhein Customs Services) with Delta Sharing: no file transfers, no copies, access can be revoked at any time.
# MAGIC
# MAGIC Requires `CREATE SHARE` and `CREATE RECIPIENT` on the metastore. Run after `02_create_and_run_pipeline`.

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"
dbutils.widgets.text("share_name", "customs_ai_broker_rhein", "Share name")
dbutils.widgets.text("recipient_name", "rhein_customs_services", "Recipient name")
SHARE, RECIPIENT = dbutils.widgets.get("share_name"), dbutils.widgets.get("recipient_name")

# COMMAND ----------

# DBTITLE 1,Explain: shared table
# MAGIC %md
# MAGIC #### Step 1 - What the broker may see
# MAGIC **What happens:** Builds `share_rhein_declarations`: the broker's own declarations with the compliance findings that concern them (one row per declaration line and finding). No internal values, no personal data.

# COMMAND ----------

# DBTITLE 1,Create the shared table
spark.sql(f"""CREATE OR REPLACE TABLE {FQ}.share_rhein_declarations
COMMENT 'Declarations and data quality feedback shared back to broker Rhein Customs Services via Delta Sharing. Synthetic sample data.'
AS SELECT g.declaration_id, g.declaration_date, g.material_id, g.declared_hs_code, g.origin_country, g.destination,
          g.preference_claimed, g.origin_certificate, f.finding_type, f.finding_description
FROM {FQ}.gold_customs_declarations g
LEFT JOIN {FQ}.gold_audit_findings f
  ON f.broker = g.broker AND f.declaration_id = g.declaration_id AND f.material_id = g.material_id
WHERE g.broker = 'Rhein Customs Services'""")
display(spark.sql(f"SELECT count(*) AS rows, count(DISTINCT declaration_id) AS declarations, count(finding_type) AS findings FROM {FQ}.share_rhein_declarations"))

# COMMAND ----------

# DBTITLE 1,Explain: share and recipient
# MAGIC %md
# MAGIC #### Step 2 - Share and recipient
# MAGIC **What happens:** Creates the share (with history, so the broker can read changes incrementally), an open-sharing recipient for the broker and grants it read access. The broker opens the activation link once to download its credential file and can then read the table from any Delta Sharing client (Databricks, Spark, pandas, Power BI).

# COMMAND ----------

# DBTITLE 1,Create share and recipient
spark.sql(f"CREATE SHARE IF NOT EXISTS {SHARE} COMMENT 'Customs declarations and data quality feedback for Rhein Customs Services'")
try:
    spark.sql(f"ALTER SHARE {SHARE} ADD TABLE {FQ}.share_rhein_declarations AS customs_feedback.rhein_declarations WITH HISTORY")
except Exception as e:
    print("table already in share:", str(e).splitlines()[0][:120])
spark.sql(f"CREATE RECIPIENT IF NOT EXISTS {RECIPIENT} COMMENT 'Customs broker Rhein Customs Services (open sharing)'")
spark.sql(f"GRANT SELECT ON SHARE {SHARE} TO RECIPIENT {RECIPIENT}")
display(spark.sql(f"DESCRIBE RECIPIENT {RECIPIENT}"))  # activation_link: send it to the broker over a secure channel
