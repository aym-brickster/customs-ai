# Databricks notebook source

# COMMAND ----------

# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 08 Deploy the Customs AI Workbench app
# MAGIC Deploys the Databricks App in `app/` with two pages:
# MAGIC * **Classification review:** experts accept or correct AI suggestions for HS codes (from `05_hs_code_classification`). Decisions are stored in **Lakebase** (Postgres) with reviewer and timestamp.
# MAGIC * **Audit Copilot:** chat with the agent deployed in `06_audit_copilot_agent`, with sources and feedback (stored in Lakebase).
# MAGIC
# MAGIC **Identity model:** Unity Catalog data and the agent are called with the signed-in user's own identity (user authorization: scopes `sql`, `model-serving`), so row filters apply per user. Lakebase is written by the app's service principal; the reviewer's e-mail is recorded on every row.
# MAGIC
# MAGIC The notebook copies `app/` into a build folder in your home directory and sets the catalog and schema in that copy's `app.yaml`, so the repository stays unchanged.

# COMMAND ----------

# DBTITLE 1,Install a current Databricks SDK (Lakebase API)
# MAGIC %pip install -q --upgrade "databricks-sdk>=0.118.0" databricks-agents
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Configuration
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CATALOG}.{SCHEMA}"
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")
dbutils.widgets.text("app_name", "customs-ai-workbench", "App name")
dbutils.widgets.text("lakebase_project", "customs-ai-workbench", "Lakebase project id")
WAREHOUSE_ID, APP, PROJECT = dbutils.widgets.get("warehouse_id"), dbutils.widgets.get("app_name"), dbutils.widgets.get("lakebase_project")
assert WAREHOUSE_ID, "Set the warehouse_id widget"
import os, time, re
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
import io, re
from databricks.sdk.service.workspace import ImportFormat
REPO_APP = "/Workspace" + os.path.dirname(os.path.dirname(nb_path)) + "/app"
USER = spark.sql("SELECT current_user()").first()[0]
APP_SOURCE = f"/Workspace/Users/{USER}/.customs_ai_accelerator/app_build/{APP}"
w.workspace.mkdirs(APP_SOURCE)
for fn in sorted(os.listdir(REPO_APP)):
    text = open(f"{REPO_APP}/{fn}").read()
    if fn == "app.yaml":
        text = re.sub(r"(name: UC_CATALOG\n\s+value: ).*", rf"\g<1>{CATALOG}", text)
        text = re.sub(r"(name: UC_SCHEMA\n\s+value: ).*", rf"\g<1>{SCHEMA}", text)
    w.workspace.upload(f"{APP_SOURCE}/{fn}", io.BytesIO(text.encode()), format=ImportFormat.AUTO, overwrite=True)
from databricks import agents
AGENT_ENDPOINT = agents.get_deployments(f"{FQ}.audit_copilot_agent")[0].endpoint_name
print("agent endpoint:", AGENT_ENDPOINT, "| app source:", APP_SOURCE)

# COMMAND ----------

# DBTITLE 1,Explain: Lakebase
# MAGIC %md
# MAGIC #### Step 1 - Lakebase project
# MAGIC **What happens:** Creates a Lakebase Autoscaling project (Postgres 17) with a `production` branch and a scale-to-zero compute. The app creates its own schema `customs_review` on first use.

# COMMAND ----------

# DBTITLE 1,Create the Lakebase project
from databricks.sdk.service.postgres import Project, ProjectSpec
existing = [x.name for x in w.postgres.list_projects()]
if f"projects/{PROJECT}" not in existing:
    w.postgres.create_project(project=Project(spec=ProjectSpec(display_name="Customs AI Workbench", pg_version=17)), project_id=PROJECT).wait()
BRANCH = f"projects/{PROJECT}/branches/production"
DATABASE = [d.name for d in w.postgres.list_databases(parent=BRANCH)][0]
print(BRANCH, DATABASE)

# COMMAND ----------

# DBTITLE 1,Explain: app
# MAGIC %md
# MAGIC #### Step 2 - Create, configure and deploy the app
# MAGIC **What happens:** Creates the app with three resources (SQL warehouse, agent endpoint, Lakebase database) and the user authorization scopes, waits for its compute, and deploys the configured copy of `app/`. On first open, each user is asked once to consent to the scopes.

# COMMAND ----------

# DBTITLE 1,Create and deploy the app
resources = [
    {"name": "sql-warehouse", "sql_warehouse": {"id": WAREHOUSE_ID, "permission": "CAN_USE"}},
    {"name": "audit-copilot", "serving_endpoint": {"name": AGENT_ENDPOINT, "permission": "CAN_QUERY"}},
    {"name": "postgres", "postgres": {"branch": BRANCH, "database": DATABASE, "permission": "CAN_CONNECT_AND_CREATE"}},
]
body = {"name": APP, "description": "Customs AI Workbench: HS classification review and Audit Copilot chat",
        "resources": resources, "user_api_scopes": ["sql", "model-serving"]}
try:
    w.api_client.do("GET", f"/api/2.0/apps/{APP}")
    w.api_client.do("PATCH", f"/api/2.0/apps/{APP}", body=body)
except Exception:
    w.api_client.do("POST", "/api/2.0/apps", body=body)
for _ in range(60):
    state = w.api_client.do("GET", f"/api/2.0/apps/{APP}")["compute_status"]["state"]
    if state == "ACTIVE": break
    if state == "STOPPED": w.api_client.do("POST", f"/api/2.0/apps/{APP}/start")
    time.sleep(20)
dep = w.api_client.do("POST", f"/api/2.0/apps/{APP}/deployments", body={"source_code_path": APP_SOURCE})
while dep.get("status", {}).get("state") == "IN_PROGRESS":
    time.sleep(10); dep = w.api_client.do("GET", f"/api/2.0/apps/{APP}/deployments/{dep['deployment_id']}")
print("deployment:", dep["status"])
print("open:", w.api_client.do("GET", f"/api/2.0/apps/{APP}")["url"])
