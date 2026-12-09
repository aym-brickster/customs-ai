# Customs AI Accelerator on Databricks

An end-to-end, runnable example of a customs data and AI platform on Databricks: from raw broker declarations to governed KPIs, tariff simulation, AI-supported tariff classification, a grounded audit copilot, a review app and data sharing with brokers.

All data is **fully synthetic** (a fictional chemicals company, fictional brokers and fictional regulation documents). Nothing in this repository is legal or customs advice.

## What you get

| Customs use case | What the accelerator shows | Databricks capabilities |
| --- | --- | --- |
| Broker connectivity and data hub | Three brokers with three file formats (CSV, nested JSON, semicolon CSV) harmonized into one declaration model, with data quality rules | Unity Catalog volumes, Auto Loader, Lakeflow Spark Declarative Pipelines, expectations |
| Data and AI platform | Central governance: row filters by destination, masking of personal data, tags, lineage, audit | Unity Catalog row filters, column masks, tags, system tables |
| End-to-end analysis and tariff simulation | One definition of duty KPIs and a parameterised what-if (e.g. +10 percentage points on plastics from one origin) | Metric views, AI/BI dashboards, Genie |
| Customs code classification | Trained model vs. zero-shot LLM classification; flags declarations whose HS code looks wrong, for expert review | MLflow, Unity Catalog model registry, `ai_classify` |
| Audit copilot and compliance | Answers questions from a compliance handbook with citations, combined with live findings | `ai_parse_document`, Vector Search, Mosaic AI Agent Framework, MLflow tracing and evaluation |
| Human in the loop | Experts accept or correct AI suggestions; decisions and chat feedback are stored transactionally | Databricks Apps (user authorization), Lakebase (Postgres) |
| Collaboration with brokers | Declarations and data quality feedback shared back to a broker without file transfers | Delta Sharing |

## Architecture

![Customs AI Accelerator - end-to-end architecture](docs/architecture.svg)

1. **Sources:** synthetic broker feeds in three formats, ERP and reference data, and a compliance handbook land in a Unity Catalog volume.
2. **Pipeline:** a serverless Lakeflow Spark Declarative Pipeline ingests them (bronze), maps all brokers into one declaration model with data quality rules (silver), and builds the certified declaration fact and the audit findings (gold).
3. **Document intelligence:** the PDFs are parsed with `ai_parse_document`, split into sections and indexed in Vector Search.
4. **Governed KPIs and BI:** a metric view defines duty KPIs and the tariff what-if once; the AI/BI dashboard and Genie use it.
5. **AI and agents:** HS code classification (trained model and `ai_classify`) flags suspicious declarations; the Audit Copilot agent answers compliance questions with citations and live findings.
6. **Collaboration:** Delta Sharing returns declarations and data quality feedback to the broker.
7. **Workbench app:** experts review AI suggestions and chat with the Audit Copilot; decisions and feedback are stored in Lakebase.

Unity Catalog governs every layer: row filters, column masks, tags, lineage and audit logs apply to tables, models, the vector index, the agent, the dashboard, Genie and the app.

<details>
<summary>Text version of the diagram</summary>

```
 Volume raw/ (files)             Lakeflow Spark Declarative Pipeline                    Consumption
 ------------------              -------------------------------------                  -----------
 brokers/rhein (CSV)  ---+
 brokers/atlantic (JSON) +-> bronze_* --> silver_declarations_harmonized --> silver_declarations --> gold_customs_declarations --+--> metric view --> dashboard / Genie
 brokers/asiapac (CSV) --+                 (one common model)               (quality rules)      (row filter, EUR, duty views) +--> gold_audit_findings --> Audit Copilot agent
 master/, reference/, erp/ --> ref_*, bronze_shipments ----------------------------------------------------------^             +--> HS classification --> review app (Lakebase)
 documents/ (PDF) --> ai_parse_document --> chunks --> Vector Search index --> Audit Copilot agent --> app chat     +--> Delta Sharing --> broker
```

</details>

## Repository structure

```
notebooks/
  00_setup                         schema, volume, entitlements, row filter and column mask functions
  01_generate_synthetic_data       synthetic master data, broker feeds, shipments and regulation PDFs
  02_create_and_run_pipeline       creates and runs the pipeline from pipeline/transformations
  03_governance_unity_catalog      tags, full vs. restricted access, lineage
  04_metric_view_dashboard_genie   metric view, Genie space, AI/BI dashboard
  05_hs_code_classification        trained classifier, ai_classify, flagged declarations
  06_audit_copilot_agent           parsing, vector index, copilot, evaluation, agent deployment
  07_delta_sharing                 share declarations and feedback with a broker
  08_deploy_workbench_app          Lakebase project and the Customs AI Workbench app
pipeline/transformations/          bronze, silver and gold SQL (each file starts with its business logic)
agent/audit_copilot_agent.py       MLflow ResponsesAgent used by notebook 06
app/                               Databricks App (Streamlit): classification review and Audit Copilot chat
metric_view/                       metric view definition (YAML template)
dashboards/                        AI/BI dashboard definition (template)
genie/                             Genie space definition (template)
docs/architecture.svg              architecture diagram
```

Templates contain the placeholders `__CATALOG__`, `__SCHEMA__` and `__GENIE_SPACE_ID__`; notebook 04 fills them in.

## Prerequisites

* A Unity Catalog-enabled workspace with serverless compute for notebooks and pipelines.
* A catalog where you can create a schema (default: `main`); the schema defaults to `customs_ai`.
* A SQL warehouse (serverless or pro) for notebooks 04, 06 and 08.
* Access to Foundation Model APIs: `databricks-claude-sonnet-4-6` (or set another chat model in notebook 06) and `databricks-gte-large-en`.
* For notebook 03 lineage: read access to `system.access`.
* For notebook 07: `CREATE SHARE` and `CREATE RECIPIENT` privileges.
* For notebook 08: Databricks Apps and Lakebase enabled in the workspace.

## Quickstart

1. Clone this repository into a Databricks Git folder.
2. Run the notebooks in order, `00` to `08`. Every notebook has `catalog` and `schema` widgets (defaults `main` / `customs_ai`); keep them identical across notebooks. Notebooks 04, 06 and 08 also need a `warehouse_id`.
3. Approximate run times: 00-01 about 2 minutes, 02 about 5 minutes, 04 about 1 minute, 05 about 3 minutes, 06 about 25 minutes (vector index and agent endpoint), 08 about 10 minutes.

Each notebook explains every step in a markdown cell above the code: *what happens*, *why it matters*, and the *expected output* for the default synthetic data (random seed 42).

Notebook 08 deploys a copy of `app/` with your catalog and schema filled in, so the repository files stay unchanged. Use distinct names (schema, app, Lakebase project, share) to install the accelerator more than once in a workspace.

## What to look at after the run

* **Jobs & Pipelines:** the pipeline graph and the *Data quality* tab (dropped and flagged records per rule).
* **Catalog Explorer:** tags, comments, row filter and masks on the tables, and the *Lineage* tab of `gold_customs_declarations`.
* **Dashboards:** *Customs AI - Duty and Tariff Simulation*, including the tariff simulation page and *Ask Genie*.
* **Genie:** *Customs AI - Duty and Compliance Genie* with sample questions.
* **Serving / Review App:** the Audit Copilot endpoint and its Review App (link printed by notebook 06).
* **Apps:** *customs-ai-workbench* with the classification review and the Audit Copilot chat.
* **Delta Sharing:** the share and recipient created by notebook 07.

## Security notes

* Access to declarations is controlled by the row filter `rf_destination` and the table `access_entitlements`; personal data in `dim_broker` is masked by `mask_personal_data`. Replace the entitlement table with group membership checks for production use.
* The dashboard is published without embedded credentials, and the app uses each user's own identity for Unity Catalog and the agent, so every user sees only the data they are entitled to.
* The deployed agent reads `gold_audit_findings` with the credentials of its deployment, not with the end user's identity.
* Treat the Delta Sharing activation link as a secret: send it to the recipient over a secure channel.

## Clean up

Delete, in this order: the app and the Lakebase project (Apps and Lakebase UI), the agent serving endpoint, the Vector Search endpoint, the share and recipient, the dashboard and Genie space, the pipeline, and finally the schema (`DROP SCHEMA <catalog>.<schema> CASCADE`).

## Disclaimer

This accelerator is provided as an example, without warranty. Company names, brokers, people, products, rates and regulation texts are fictional. Review and adapt the code, security model and rules before using any part of it with real data.
