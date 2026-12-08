# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 06 Audit Copilot (RAG agent)
# MAGIC
# MAGIC A retrieval-augmented Audit Copilot over the customs compliance handbook (10 synthetic regulation/guideline PDFs): documents are parsed with `ai_parse_document`, split into sections, indexed in Mosaic AI Vector Search, and answered by an LLM that must cite its sources. The copilot also pulls live compliance findings from the governed gold tables. Every call is traced with MLflow and the copilot is evaluated on 10 questions.

# COMMAND ----------

# DBTITLE 1,Install libraries
# MAGIC %pip install -q "mlflow[databricks]>=3.1" databricks-agents "databricks-sdk>=0.118.0"
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Explain: parse and chunk
# MAGIC %md
# MAGIC #### Step 1 - Turn PDFs into searchable sections
# MAGIC **What happens:**
# MAGIC * `ai_parse_document` reads each PDF from the volume and returns its structure: titles, section headings, paragraphs and page headers, not just raw text.
# MAGIC * The sections are cut at the numbered headings (e.g. *2. Accepted proofs*), so every piece is one self-contained rule with its document title and section name. Page headers and disclaimers are dropped.
# MAGIC * The result is saved as the table `compliance_doc_chunks`, with change tracking switched on so the search index can follow updates.
# MAGIC
# MAGIC **Expected output:** `35 chunks from 10 documents`, and in the sample rows how each chunk keeps its document and section, which is what makes citations possible later.

# COMMAND ----------

# DBTITLE 1,Parse PDFs and build section chunks
import re, json
import pandas as pd
dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")
dbutils.widgets.text("vs_endpoint", "customs_ai_vs", "Vector Search endpoint")
dbutils.widgets.text("llm_endpoint", "databricks-claude-sonnet-4-6", "LLM endpoint")
WAREHOUSE_ID, LLM_ENDPOINT = dbutils.widgets.get("warehouse_id"), dbutils.widgets.get("llm_endpoint")
CAT, SCH = CATALOG, SCHEMA
DOCS = f"/Volumes/{CAT}/{SCH}/raw/documents"

# 1) Parse every PDF into structured elements (text, titles, headers) with ai_parse_document
parsed = spark.sql(f"""
  SELECT regexp_extract(path, '([^/]+)\\.pdf$', 1) AS doc_id, e.value:type::STRING AS type, e.value:content::STRING AS content, e.pos AS pos
  FROM (SELECT path, ai_parse_document(content, MAP('version','2.0')) AS p FROM read_files('{DOCS}', format => 'binaryFile')),
  LATERAL variant_explode(p:document:elements) AS e
""").toPandas().sort_values(["doc_id", "pos"])

# 2) Section-aware chunking: a heading like '2. Accepted proofs' starts a new chunk
rows = []
for doc_id, g in parsed.groupby("doc_id"):
    g = g[g.type != "page_header"]
    title = g.content.iloc[0].strip()
    section, buf = "Introduction", []
    for c in g.content.iloc[1:]:
        c = c.strip()
        if re.match(r"^\d+\.\s+\S", c) and len(c) < 80:
            if buf: rows.append((doc_id, title, section, " ".join(buf)))
            section, buf = c, []
        elif not c.startswith("Customs Compliance Handbook"):
            buf.append(c.replace("\n", " "))
    if buf: rows.append((doc_id, title, section, " ".join(buf)))
chunks = pd.DataFrame(rows, columns=["doc_id", "doc_title", "section", "text"])
chunks.insert(0, "chunk_id", [f"{d}#{i}" for i, d in enumerate(chunks.doc_id)])
chunks["chunk_text"] = chunks.doc_title + " - " + chunks.section + ": " + chunks.text

spark.createDataFrame(chunks).write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{CAT}.{SCH}.compliance_doc_chunks")
spark.sql(f"ALTER TABLE {CAT}.{SCH}.compliance_doc_chunks SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
print(len(chunks), "chunks from", chunks.doc_id.nunique(), "documents")
display(chunks.head(6))

# COMMAND ----------

# DBTITLE 1,Explain: vector search index
# MAGIC %md
# MAGIC #### Step 2 - Semantic search index
# MAGIC **What happens:** Waits for the Vector Search endpoint, then creates `compliance_doc_index`, a Delta Sync index on the chunks table. Databricks computes the embeddings itself (model `databricks-gte-large-en`) and keeps the index in sync when the table changes: a new or updated handbook only needs the parse step to be re-run. The index is a Unity Catalog object with its own permissions.
# MAGIC
# MAGIC **Expected output:** the index state. The first index on a new endpoint can take up to about 30 minutes; the cell waits for it. When ready, 35 rows are indexed, one per chunk.

# COMMAND ----------

# DBTITLE 1,Create Vector Search index (managed embeddings)
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn,
    EndpointType, PipelineType, VectorIndexType)
w = WorkspaceClient()
ENDPOINT, INDEX = dbutils.widgets.get("vs_endpoint"), f"{CAT}.{SCH}.compliance_doc_index"

if ENDPOINT not in [e.name for e in w.vector_search_endpoints.list_endpoints()]:
    w.vector_search_endpoints.create_endpoint(name=ENDPOINT, endpoint_type=EndpointType.STANDARD)
for _ in range(60):  # wait for the endpoint (first creation takes a few minutes)
    if w.vector_search_endpoints.get_endpoint(ENDPOINT).endpoint_status.state.value == "ONLINE": break
    time.sleep(20)

try:
    w.vector_search_indexes.get_index(INDEX)
    w.vector_search_indexes.sync_index(INDEX)
except Exception:
    w.vector_search_indexes.create_index(name=INDEX, endpoint_name=ENDPOINT, primary_key="chunk_id",
        index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=f"{CAT}.{SCH}.compliance_doc_chunks", pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[EmbeddingSourceColumn(name="chunk_text", embedding_model_endpoint_name="databricks-gte-large-en")],
            columns_to_sync=["chunk_id", "doc_id", "doc_title", "section", "chunk_text"]))
for _ in range(135):  # the first index on a new endpoint can take up to ~30 minutes
    st = w.vector_search_indexes.get_index(INDEX).status
    if st.ready: break
    time.sleep(20)
print("index ready:", st.ready, "| rows indexed:", st.indexed_row_count)
assert st.ready, "The vector index is still being built. Wait a few minutes and re-run this notebook from here."

# COMMAND ----------

# DBTITLE 1,Explain: copilot logic
# MAGIC %md
# MAGIC #### Step 3 - The Audit Copilot: retrieve, add live data, answer with citations
# MAGIC **What happens:** For each question, three traced steps run:
# MAGIC 1. **Retrieve:** the 4 most relevant handbook sections from the index.
# MAGIC 2. **Findings tool:** a live SQL query on `gold_audit_findings` (findings and duty at risk per type and broker). It runs through Unity Catalog, so the row filter applies: an EU-only user only gets EU findings.
# MAGIC 3. **Answer:** an LLM (Claude Sonnet) is instructed to answer only from these excerpts and data, cite every statement as [document, section], and say so when the handbook has no answer.
# MAGIC
# MAGIC Every step is recorded as an MLflow trace (inputs, outputs, latency) that you can open below the cell.
# MAGIC
# MAGIC **Expected output:** 124 preference claims without proof across the three brokers, the accepted proofs (EUR.1, REX statement), the three-year recovery rule, each with its citation, and the list of retrieved sources.

# COMMAND ----------

# DBTITLE 1,Audit Copilot: retrieve, ground in live findings, answer with citations
import mlflow
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
USER = spark.sql("SELECT current_user()").first()[0]
from databricks.sdk import WorkspaceClient as _WC
_WC().workspace.mkdirs(f"/Users/{USER}/customs_ai_accelerator")
mlflow.set_experiment(f"/Users/{USER}/customs_ai_accelerator/audit_copilot")
LLM = LLM_ENDPOINT

@mlflow.trace(span_type="RETRIEVER")
def retrieve(question, k=4):
    r = w.vector_search_indexes.query_index(index_name=INDEX, columns=["chunk_id", "doc_id", "doc_title", "section", "chunk_text"],
                                            query_text=question, num_results=k)
    cols = [c.name for c in r.manifest.columns]
    return [dict(zip(cols, row)) for row in r.result.data_array]

@mlflow.trace(span_type="TOOL")
def findings_summary():
    # Live, governed data: respects the row filter of the calling user
    df = spark.sql(f"""SELECT finding_type, broker, count(*) AS findings,
        round(sum(estimated_duty_impact_eur) FILTER (WHERE estimated_duty_impact_eur > 0), 0) AS duty_at_risk_eur
        FROM {CAT}.{SCH}.gold_audit_findings GROUP BY ALL ORDER BY findings DESC""").toPandas()
    return df.to_csv(index=False)

SYSTEM = ("You are the Audit Copilot of the customs compliance team. Answer ONLY from the provided handbook excerpts and data. "
          "Cite every statement with [doc_id, section]. If the excerpts do not contain the answer, say so. Be concise.")

@mlflow.trace(span_type="CHAT_MODEL")
def call_llm(system, user):
    r = w.serving_endpoints.query(name=LLM, temperature=0, max_tokens=500, messages=[
        ChatMessage(role=ChatMessageRole.SYSTEM, content=system), ChatMessage(role=ChatMessageRole.USER, content=user)])
    return r.choices[0].message.content

@mlflow.trace(span_type="AGENT")
def audit_copilot(question, use_findings=False):
    ctx = retrieve(question)
    excerpts = "\n\n".join(f"[{c['doc_id']}, {c['section']}]\n{c['chunk_text']}" for c in ctx)
    data = f"\n\nCurrent compliance findings (gold_audit_findings):\n{findings_summary()}" if use_findings else ""
    answer = call_llm(SYSTEM, f"Handbook excerpts:\n{excerpts}{data}\n\nQuestion: {question}")
    return {"answer": answer, "sources": [c["doc_id"] for c in ctx]}

out = audit_copilot("Which compliance risks do we currently have with preference claims, and what does our guideline require?", use_findings=True)
print(out["answer"]); print("Sources:", out["sources"])

# COMMAND ----------

# DBTITLE 1,Explain: evaluation
# MAGIC %md
# MAGIC #### Step 4 - Measure quality before trusting it
# MAGIC **What happens:** Asks 10 typical audit questions, each with the document that should answer it. Two checks per question: was that document among the 4 retrieved sections, and does the answer cite it? The results are logged to MLflow, so every new version of the copilot can be compared with this baseline.
# MAGIC
# MAGIC **Expected output:** retrieval 100% and citation 100%, plus the answer table (e.g. records retained for ten years, voluntary disclosure within 30 days).
# MAGIC
# MAGIC **Next step in a real project:** add LLM judges for correctness and groundedness, and questions from the customs team themselves.

# COMMAND ----------

# DBTITLE 1,Evaluate the copilot on 10 questions
eval_set = [
 ("What proof of origin is accepted for a preferential duty claim?", "02_preferential_origin_guideline"),
 ("What happens if a preference claim cannot be supported in an audit?", "02_preferential_origin_guideline"),
 ("How must polyethylene and polypropylene be classified?", "01_tariff_classification_rules"),
 ("Which General Interpretative Rule applies when goods fit two headings?", "01_tariff_classification_rules"),
 ("Which costs must be added to the customs value under EXW terms?", "03_customs_valuation"),
 ("What is the tolerance for checking the duty amount in a post-clearance audit?", "04_post_clearance_audit_checklist"),
 ("How long must customs records be retained?", "05_record_keeping_policy"),
 ("Can AI-generated classification suggestions be used without expert review?", "06_binding_tariff_information"),
 ("What data quality KPIs must brokers meet?", "08_broker_data_exchange_sla"),
 ("Within how many days must a voluntary disclosure be filed?", "10_voluntary_disclosure_procedure"),
]
res = []
for q, doc in eval_set:
    o = audit_copilot(q)
    res.append({"question": q, "expected_doc": doc, "retrieved_top4": doc in o["sources"],
                "cited_expected_doc": doc in o["answer"], "answer": o["answer"][:300]})
ev = pd.DataFrame(res)
with mlflow.start_run(run_name="audit_copilot_eval"):
    mlflow.log_metrics({"retrieval_hit_at_4": ev.retrieved_top4.mean(), "citation_rate": ev.cited_expected_doc.mean()})
print(f"Retrieval hit@4: {ev.retrieved_top4.mean():.0%} | Answers citing the expected document: {ev.cited_expected_doc.mean():.0%}")
display(ev)

# COMMAND ----------

# DBTITLE 1,Deploy the Audit Copilot as an agent
# MAGIC %md
# MAGIC ## Deploy the Audit Copilot as an agent
# MAGIC The same logic is packaged in [audit_copilot_agent.py](../agent/audit_copilot_agent.py) as an MLflow `ResponsesAgent`, logged with its dependent resources (Vector Search index, LLM and embedding endpoints, SQL warehouse, findings table) for automatic authentication, registered in Unity Catalog and deployed with Mosaic AI Agent Framework (REST endpoint + Review App). The cells below are self-contained and can be run after a restart.

# COMMAND ----------

# DBTITLE 1,Explain: install uv
# MAGIC %md
# MAGIC #### Step 5 - Prepare a clean test environment
# MAGIC **What happens:** Installs `uv`, a fast Python package installer, so the next steps can test the agent in a fresh, empty environment. Restarting Python clears the notebook state, which is why the cells below are self-contained.

# COMMAND ----------

# DBTITLE 1,Install uv for the isolated validation
# MAGIC %pip install -q uv "mlflow[databricks]>=3.1" databricks-agents "databricks-sdk>=0.118.0"
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Explain: log the agent
# MAGIC %md
# MAGIC #### Step 6 - Package the copilot as an agent
# MAGIC **What happens:** The copilot logic lives in the file `agent/audit_copilot_agent.py` as an MLflow `ResponsesAgent`, the standard interface for chat agents. Logging it records the code, the package versions and the **resources** it uses: the search index, the LLM and embedding endpoints, the SQL warehouse and the findings table. Databricks uses that list to give the deployed agent short-lived, least-privilege credentials automatically: no passwords or tokens in the code.
# MAGIC
# MAGIC **Expected output:** the model URI of the logged agent.

# COMMAND ----------

# DBTITLE 1,Log the agent with its resources
import importlib.metadata, mlflow
SDK_VERSION = importlib.metadata.version("databricks-sdk")
from mlflow.models.resources import (DatabricksServingEndpoint, DatabricksSQLWarehouse,
    DatabricksTable, DatabricksVectorSearchIndex)

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
dbutils.widgets.text("warehouse_id", "", "SQL warehouse ID")
dbutils.widgets.text("vs_endpoint", "customs_ai_vs", "Vector Search endpoint")
dbutils.widgets.text("llm_endpoint", "databricks-claude-sonnet-4-6", "LLM endpoint")
WAREHOUSE_ID, LLM_ENDPOINT = dbutils.widgets.get("warehouse_id"), dbutils.widgets.get("llm_endpoint")
CAT, SCH = CATALOG, SCHEMA
AGENT_MODEL = f"{CAT}.{SCH}.audit_copilot_agent"
mlflow.set_registry_uri("databricks-uc")
USER = spark.sql("SELECT current_user()").first()[0]
from databricks.sdk import WorkspaceClient as _WC
_WC().workspace.mkdirs(f"/Users/{USER}/customs_ai_accelerator")
mlflow.set_experiment(f"/Users/{USER}/customs_ai_accelerator/audit_copilot")

resources = [
    DatabricksVectorSearchIndex(index_name=f"{CAT}.{SCH}.compliance_doc_index"),
    DatabricksServingEndpoint(endpoint_name=LLM_ENDPOINT),
    DatabricksServingEndpoint(endpoint_name="databricks-gte-large-en"),
    DatabricksSQLWarehouse(warehouse_id=WAREHOUSE_ID),
    DatabricksTable(table_name=f"{CAT}.{SCH}.gold_audit_findings"),
]
input_example = {"input": [{"role": "user", "content": "What proof of origin is accepted for a preferential duty claim?"}]}

with mlflow.start_run(run_name="audit_copilot_agent"):
    model_info = mlflow.pyfunc.log_model(
        name="agent", python_model="../agent/audit_copilot_agent.py", input_example=input_example,
        model_config={"catalog": CAT, "schema": SCH, "warehouse_id": WAREHOUSE_ID, "llm_endpoint": LLM_ENDPOINT},
        resources=resources, pip_requirements=[f"mlflow=={mlflow.__version__}", f"databricks-sdk=={SDK_VERSION}"])
print(model_info.model_uri)

# COMMAND ----------

# DBTITLE 1,Explain: isolated validation
# MAGIC %md
# MAGIC #### Step 7 - Test it like the server will run it
# MAGIC **What happens:** Installs exactly the declared packages into a brand-new environment, loads the agent and answers the example question. This catches missing or wrong dependencies before deployment, rather than after.
# MAGIC
# MAGIC **Expected output:** a cited answer about accepted proofs of origin, produced outside the notebook's environment.

# COMMAND ----------

# DBTITLE 1,Validate in an isolated environment
# Installs the declared requirements from scratch, like the serving container does
mlflow.models.predict(model_uri=model_info.model_uri, input_data=input_example, env_manager="uv")

# COMMAND ----------

# DBTITLE 1,Explain: register and deploy
# MAGIC %md
# MAGIC #### Step 8 - Register and deploy
# MAGIC **What happens:**
# MAGIC * Registers the tested agent in Unity Catalog as `audit_copilot_agent` (version 1), next to the data it uses and with the same governance.
# MAGIC * `agents.deploy` creates, in one call: a REST endpoint that scales to zero when idle, tracing of every request, and a **Review App** where customs experts can chat with the agent and rate answers without any setup.
# MAGIC
# MAGIC **Expected output:** version 1, the endpoint name and the Review App link.

# COMMAND ----------

# DBTITLE 1,Register in Unity Catalog and deploy
from databricks import agents
mv = mlflow.register_model(model_info.model_uri, AGENT_MODEL, await_registration_for=300)
deployment = agents.deploy(AGENT_MODEL, mv.version, scale_to_zero=True,
                           tags={"project": "customs_ai_accelerator", "use_case": "audit_copilot"})
print("version", mv.version, "| endpoint", deployment.endpoint_name)
print("Review App:", deployment.review_app_url)

# COMMAND ----------

# DBTITLE 1,Explain: test the endpoint
# MAGIC %md
# MAGIC #### Step 9 - Wait for the endpoint and call it like an application would
# MAGIC **What happens:** Polls the endpoint until it is ready (about 12 minutes on first deployment), then sends the same preference-claim question over the REST API, the way a portal, Teams bot or another application would.
# MAGIC
# MAGIC **Expected output:** the same answer as in step 3, now served by the endpoint: 124 preference claims (Rhein 58, AsiaPac 56, Atlantic 10), the guideline requirements with citations, and the list of sources.

# COMMAND ----------

# DBTITLE 1,Wait for the endpoint and test it
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointStateConfigUpdate, EndpointStateReady
w = WorkspaceClient()
EP = deployment.endpoint_name
start = time.time()
while True:
    st = w.serving_endpoints.get(EP).state
    if st.ready == EndpointStateReady.READY and st.config_update == EndpointStateConfigUpdate.NOT_UPDATING: break
    if st.config_update in (EndpointStateConfigUpdate.UPDATE_FAILED, EndpointStateConfigUpdate.UPDATE_CANCELED):
        raise RuntimeError(f"{EP} deployment failed: {st.config_update}")
    if time.time() - start > 2400: raise TimeoutError(EP)
    print(f"{int(time.time()-start)}s: ready={st.ready}, config_update={st.config_update}"); time.sleep(30)

resp = w.api_client.do("POST", f"/serving-endpoints/{EP}/invocations", body={"input": [{"role": "user",
    "content": "Which compliance risks do we currently have with preference claims, and what does our guideline require?"}]})
print(resp["output"][0]["content"][0]["text"]); print("Sources:", resp.get("custom_outputs", {}).get("sources"))