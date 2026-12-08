# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 02 Create and run the pipeline
# MAGIC Creates a serverless Lakeflow Spark Declarative Pipeline from the SQL files in `pipeline/transformations` and runs it once.
# MAGIC
# MAGIC | Layer | Tables | Business logic |
# MAGIC | --- | --- | --- |
# MAGIC | Bronze | `bronze_rhein_declarations`, `bronze_atlantic_declarations`, `bronze_asiapac_declarations`, `bronze_shipments`, `ref_*` | Files ingested incrementally with Auto Loader, unchanged; source file and load time kept for traceability |
# MAGIC | Silver | `silver_declarations_harmonized` | Three broker formats mapped into one declaration model |
# MAGIC | Silver | `silver_declarations` | Data quality rules: invalid records dropped, compliance risks kept and flagged |
# MAGIC | Gold | `gold_customs_declarations` | De-duplicated, enriched (master data, HS chapter, EUR via FX, duty rates, shipments), duty paid vs. duty without FTA vs. duty at the ERP master code; row filter by destination |
# MAGIC | Gold | `gold_audit_findings` | Post-clearance audit checklist as rules, each with an estimated duty impact |
# MAGIC
# MAGIC Each SQL file starts with a short header explaining its business logic.

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"
import os
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = "/Workspace" + os.path.dirname(os.path.dirname(nb_path))
TRANSFORMATIONS = f"{REPO_ROOT}/pipeline/transformations"
PIPELINE_NAME = f"customs_ai_pipeline_{SCHEMA}"
print(TRANSFORMATIONS)

# COMMAND ----------

# DBTITLE 1,Explain: create pipeline
# MAGIC %md
# MAGIC #### Step 1 - Create (or update) the pipeline
# MAGIC **What happens:** Creates a serverless pipeline that publishes to `<catalog>.<schema>` and passes three parameters to the SQL files: `catalog`, `schema` and `raw_path` (the volume). Re-running the cell updates the existing pipeline instead of creating a second one.

# COMMAND ----------

# DBTITLE 1,Create or update the pipeline
spec = {
    "name": PIPELINE_NAME, "catalog": CATALOG, "schema": SCHEMA, "serverless": True, "continuous": False,
    "photon": True, "channel": "CURRENT", "root_path": f"{REPO_ROOT}/pipeline",
    "libraries": [{"glob": {"include": f"{TRANSFORMATIONS}/**"}}],
    "configuration": {"catalog": CATALOG, "schema": SCHEMA, "raw_path": f"/Volumes/{CATALOG}/{SCHEMA}/raw"},
}
# REST calls keep this notebook independent of the installed SDK version
existing = [x for x in w.api_client.do("GET", "/api/2.0/pipelines", query={"filter": f"name LIKE '{PIPELINE_NAME}'"}).get("statuses", [])
            if x["name"] == PIPELINE_NAME]
if existing:
    PIPELINE_ID = existing[0]["pipeline_id"]
    w.api_client.do("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**spec, "id": PIPELINE_ID})
else:
    PIPELINE_ID = w.api_client.do("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]
print("pipeline:", PIPELINE_ID)

# COMMAND ----------

# DBTITLE 1,Explain: run
# MAGIC %md
# MAGIC #### Step 2 - Run it and check the result
# MAGIC **What happens:** Starts an update, waits until it finishes (typically 3-6 minutes) and prints the row counts per layer.
# MAGIC
# MAGIC **Expected output (default data):** 20,024 harmonized lines, 19,785 after quality rules (160 invalid HS codes and 79 non-positive values dropped), 19,762 gold lines after de-duplication. Open the pipeline in *Jobs & Pipelines* to see the graph and the *Data quality* tab.

# COMMAND ----------

# DBTITLE 1,Run and validate
import time
upd = w.api_client.do("POST", f"/api/2.0/pipelines/{PIPELINE_ID}/updates", body={})["update_id"]
while True:
    st = w.api_client.do("GET", f"/api/2.0/pipelines/{PIPELINE_ID}/updates/{upd}")["update"]["state"]
    if st in ("COMPLETED", "FAILED", "CANCELED"): break
    time.sleep(20)
print("update", upd, st)
assert st == "COMPLETED", "Pipeline update failed - open the pipeline to see the error"
for t in ["silver_declarations_harmonized", "silver_declarations", "gold_customs_declarations", "gold_audit_findings"]:
    print(f"{t:35s}", spark.table(f"{FQ}.{t}").count())
