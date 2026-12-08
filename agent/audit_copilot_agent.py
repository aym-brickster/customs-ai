"""Customs AI Accelerator - Audit Copilot agent (MLflow ResponsesAgent).

Retrieves sections of the customs compliance handbook from Vector Search, adds the current
compliance findings from the governed gold table (via a SQL warehouse), and answers with an LLM
that must cite [doc_id, section] for every statement.
"""
from uuid import uuid4

import mlflow
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import ResponsesAgentRequest, ResponsesAgentResponse

# Configuration is passed via model_config when the agent is logged (see notebooks/06_audit_copilot_agent).
CFG = mlflow.models.ModelConfig(development_config={"catalog": "main", "schema": "customs_ai", "warehouse_id": "",
                                                    "llm_endpoint": "databricks-claude-sonnet-4-6"})
CAT, SCH = CFG.get("catalog"), CFG.get("schema")
INDEX = f"{CAT}.{SCH}.compliance_doc_index"
FINDINGS_TABLE = f"{CAT}.{SCH}.gold_audit_findings"
LLM = CFG.get("llm_endpoint")
WAREHOUSE_ID = CFG.get("warehouse_id")

SYSTEM = (
    "You are the Audit Copilot of the customs compliance team. Answer ONLY from the provided handbook "
    "excerpts and the current findings data. Cite every statement from the handbook with [doc_id, section] "
    "and every number from the data with [gold_audit_findings]. Use the findings data only when the question "
    "is about the current situation, risks, brokers or numbers. If the excerpts do not contain the answer, "
    "say so. Be concise."
)


class AuditCopilot(ResponsesAgent):
    def __init__(self):
        self.w = WorkspaceClient()

    @mlflow.trace(span_type="RETRIEVER")
    def retrieve(self, question: str, k: int = 4):
        r = self.w.vector_search_indexes.query_index(
            index_name=INDEX, columns=["chunk_id", "doc_id", "doc_title", "section", "chunk_text"],
            query_text=question, num_results=k)
        cols = [c.name for c in r.manifest.columns]
        return [dict(zip(cols, row)) for row in (r.result.data_array or [])]

    @mlflow.trace(span_type="TOOL")
    def findings_summary(self) -> str:
        # Runs with the caller's or the endpoint's identity, so Unity Catalog row filters apply
        sql = (f"SELECT finding_type, broker, count(*) AS findings, "
               f"round(sum(estimated_duty_impact_eur) FILTER (WHERE estimated_duty_impact_eur > 0), 0) AS duty_at_risk_eur "
               f"FROM {FINDINGS_TABLE} GROUP BY ALL ORDER BY finding_type, broker")
        res = self.w.statement_execution.execute_statement(warehouse_id=WAREHOUSE_ID, statement=sql, wait_timeout="30s")
        cols = [c.name for c in res.manifest.schema.columns]
        rows = res.result.data_array or []
        return "\n".join([",".join(cols)] + [",".join(str(v) for v in r) for r in rows])

    @mlflow.trace(span_type="CHAT_MODEL")
    def call_llm(self, user: str) -> str:
        r = self.w.serving_endpoints.query(name=LLM, temperature=0, max_tokens=700, messages=[
            ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
            ChatMessage(role=ChatMessageRole.USER, content=user)])
        return r.choices[0].message.content

    @staticmethod
    def _last_user_text(request: ResponsesAgentRequest) -> str:
        for item in reversed(request.input):
            d = item.model_dump() if hasattr(item, "model_dump") else dict(item)
            if d.get("role") == "user":
                c = d.get("content")
                if isinstance(c, list):
                    return " ".join(p.get("text", "") for p in c if isinstance(p, dict))
                return c or ""
        return ""

    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        question = self._last_user_text(request)
        ctx = self.retrieve(question)
        excerpts = "\n\n".join(f"[{c['doc_id']}, {c['section']}]\n{c['chunk_text']}" for c in ctx)
        findings = self.findings_summary()
        answer = self.call_llm(
            f"Handbook excerpts:\n{excerpts}\n\nCurrent compliance findings (gold_audit_findings):\n{findings}\n\nQuestion: {question}")
        return ResponsesAgentResponse(
            output=[self.create_text_output_item(text=answer, id=str(uuid4()))],
            custom_outputs={"sources": [f"{c['doc_id']} | {c['section']}" for c in ctx]})


mlflow.models.set_model(AuditCopilot())
