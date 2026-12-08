# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 04 Metric view, dashboard and Genie space
# MAGIC Creates the governed KPI layer and the self-service analytics on top of `gold_customs_declarations`:
# MAGIC * **Metric view** `customs_duty_metrics`: one definition of duty, customs value, effective rate and FTA savings, plus a parameterised tariff what-if (`rate_change`, `sim_hs_chapter`, `sim_origin`).
# MAGIC * **Genie space** for natural-language questions on duty and compliance.
# MAGIC * **AI/BI dashboard** with three pages (duty overview, tariff simulation, compliance findings), linked to the Genie space.
# MAGIC
# MAGIC Requires a SQL warehouse (`warehouse_id` widget).

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id")
assert WAREHOUSE_ID, "Set the warehouse_id widget (SQL Warehouses > your warehouse > Connection details)"
import json, os
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
USER = spark.sql("SELECT current_user()").first()[0]
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
REPO_ROOT = "/Workspace" + os.path.dirname(os.path.dirname(nb_path))
def fill(text): return text.replace("__CATALOG__", CATALOG).replace("__SCHEMA__", SCHEMA)

# COMMAND ----------

# DBTITLE 1,Explain: metric view
# MAGIC %md
# MAGIC #### Step 1 - Metric view
# MAGIC **What happens:** Creates the metric view from `metric_view/customs_duty_metrics.yaml`. Measures are queried with `MEASURE()`; the what-if parameters default to *no change*.
# MAGIC
# MAGIC **Expected output (default data):** duty 44.79M EUR, effective rate 5.81%; +10 percentage points on chapter 39 from CN adds about 1.95M EUR.

# COMMAND ----------

# DBTITLE 1,Create the metric view
yaml_text = fill(open(f"{REPO_ROOT}/metric_view/customs_duty_metrics.yaml").read())
spark.sql(f"CREATE OR REPLACE VIEW {FQ}.customs_duty_metrics WITH METRICS LANGUAGE YAML AS $$\n{yaml_text}\n$$")
display(spark.sql(f"SELECT MEASURE(duty_paid_eur) AS duty_eur, MEASURE(effective_duty_rate) AS rate FROM {FQ}.customs_duty_metrics"))
display(spark.sql(f"""SELECT MEASURE(simulated_duty_impact_eur) AS impact_eur
FROM {FQ}.customs_duty_metrics(rate_change => 0.10, sim_hs_chapter => '39', sim_origin => 'CN')"""))

# COMMAND ----------

# DBTITLE 1,Explain: Genie
# MAGIC %md
# MAGIC #### Step 2 - Genie space
# MAGIC **What happens:** Creates a Genie space from `genie/genie_space.json` (tables, instructions and sample questions) in your home folder.

# COMMAND ----------

# DBTITLE 1,Create the Genie space
space = json.loads(fill(open(f"{REPO_ROOT}/genie/genie_space.json").read()))
resp = w.api_client.do("POST", "/api/2.0/genie/spaces", body={
    "title": f'{space["title"]} ({SCHEMA})', "description": space["description"], "warehouse_id": WAREHOUSE_ID,
    "parent_path": f"/Users/{USER}", "serialized_space": json.dumps(space["serialized_space"])})
GENIE_SPACE_ID = resp["space_id"]
print("Genie space:", GENIE_SPACE_ID)

# COMMAND ----------

# DBTITLE 1,Explain: dashboard
# MAGIC %md
# MAGIC #### Step 3 - AI/BI dashboard
# MAGIC **What happens:** Creates the dashboard from `dashboards/customs_duty_and_tariff_simulation.lvdash.json`, links *Ask Genie* to the space from step 2, and publishes it without embedded credentials, so every viewer sees data with their own permissions (row filter applies).

# COMMAND ----------

# DBTITLE 1,Create and publish the dashboard
dash = fill(open(f"{REPO_ROOT}/dashboards/customs_duty_and_tariff_simulation.lvdash.json").read()).replace("__GENIE_SPACE_ID__", GENIE_SPACE_ID)
d = w.api_client.do("POST", "/api/2.0/lakeview/dashboards", body={
    "display_name": f"Customs AI - Duty and Tariff Simulation ({SCHEMA})", "warehouse_id": WAREHOUSE_ID,
    "parent_path": f"/Users/{USER}", "serialized_dashboard": dash})
w.api_client.do("POST", f"/api/2.0/lakeview/dashboards/{d['dashboard_id']}/published",
                body={"warehouse_id": WAREHOUSE_ID, "embed_credentials": False})
print("Dashboard:", d["dashboard_id"], "- open it from Dashboards in the sidebar")
