"""Backend helpers for the Customs AI Workbench.

Identity model:
* Unity Catalog data (SQL warehouse) and the Audit Copilot endpoint are called with the
  signed-in user's own token (user authorization), so row filters and permissions apply per user.
* Review decisions and chat feedback are written to Lakebase (Postgres) by the app's service
  principal; the reviewer's e-mail is recorded on every row.
"""
import json
import logging
import os
import time

import pandas as pd
import psycopg
import requests
import streamlit as st
from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

log = logging.getLogger("workbench")
logging.basicConfig(level=logging.INFO)

CATALOG = os.getenv("UC_CATALOG", "main")
SCHEMA = os.getenv("UC_SCHEMA", "customs_ai")
FQ = f"{CATALOG}.{SCHEMA}"
WAREHOUSE_ID = os.getenv("WAREHOUSE_ID")
AGENT_ENDPOINT = os.getenv("AGENT_ENDPOINT")
LAKEBASE_ENDPOINT = os.getenv("LAKEBASE_ENDPOINT")
PG_SCHEMA = "customs_review"

_cfg = Config()
HOST = _cfg.host.rstrip("/")


# ---------------------------------------------------------------- user identity
def user_token() -> str | None:
    return st.context.headers.get("x-forwarded-access-token")


def user_email() -> str:
    h = st.context.headers
    return h.get("x-forwarded-email") or h.get("x-forwarded-preferred-username") or "unknown"


def require_user_token() -> str:
    tok = user_token()
    if not tok:
        st.error("No user token was forwarded. Enable user authorization (scopes: sql, model-serving) for this app.")
        st.stop()
    return tok


# ---------------------------------------------------------------- Unity Catalog via SQL warehouse (as the user)
def run_sql(query: str, params: dict | None = None) -> pd.DataFrame:
    with sql.connect(server_hostname=HOST.replace("https://", ""),
                     http_path=f"/sql/1.0/warehouses/{WAREHOUSE_ID}",
                     access_token=require_user_token()) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params or {})
            return cur.fetchall_arrow().to_pandas()


# ---------------------------------------------------------------- Audit Copilot endpoint (as the user)
def ask_copilot(messages: list[dict]) -> dict:
    r = requests.post(f"{HOST}/serving-endpoints/{AGENT_ENDPOINT}/invocations",
                      headers={"Authorization": f"Bearer {require_user_token()}"},
                      json={"input": messages}, timeout=180)
    r.raise_for_status()
    body = r.json()
    texts = []
    for item in body.get("output", []):
        for c in item.get("content", []) or []:
            if c.get("type") in ("output_text", "text") and c.get("text"):
                texts.append(c["text"])
    return {"answer": "\n\n".join(texts) or json.dumps(body)[:2000],
            "sources": (body.get("custom_outputs") or {}).get("sources", [])}


# ---------------------------------------------------------------- Lakebase (as the app service principal)
_sp = WorkspaceClient()
_token = {"value": None, "ts": 0.0}


def _pg_password() -> str:
    if not _token["value"] or time.time() - _token["ts"] > 40 * 60:  # tokens live ~1 h
        _token["value"] = _sp.postgres.generate_database_credential(endpoint=LAKEBASE_ENDPOINT).token
        _token["ts"] = time.time()
    return _token["value"]


def pg_connect():
    return psycopg.connect(host=os.environ["PGHOST"], dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
                           port=os.getenv("PGPORT", "5432"), password=_pg_password(), sslmode="require",
                           connect_timeout=30)


@st.cache_resource
def init_lakebase() -> str:
    """Create the OLTP schema once per app process and log a self-test."""
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA}")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {PG_SCHEMA}.hs_reviews (
            review_id BIGSERIAL PRIMARY KEY,
            declaration_id TEXT NOT NULL, material_id TEXT NOT NULL, broker TEXT,
            declared_hs_code TEXT, suggested_hs_code TEXT,
            decision TEXT NOT NULL CHECK (decision IN ('ACCEPT_SUGGESTION','KEEP_DECLARED','CORRECTED')),
            final_hs_code TEXT NOT NULL, comment TEXT,
            reviewer TEXT NOT NULL, reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
        cur.execute(f"CREATE INDEX IF NOT EXISTS hs_reviews_key ON {PG_SCHEMA}.hs_reviews (declaration_id, material_id, reviewed_at DESC)")
        cur.execute(f"""CREATE TABLE IF NOT EXISTS {PG_SCHEMA}.copilot_feedback (
            feedback_id BIGSERIAL PRIMARY KEY, question TEXT, answer TEXT, sources TEXT,
            rating SMALLINT, user_email TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
        cur.execute(f"SELECT count(*) FROM {PG_SCHEMA}.hs_reviews")
        n = cur.fetchone()[0]
        conn.commit()
    msg = f"Lakebase ready: schema {PG_SCHEMA}, {n} review rows"
    log.info(msg)
    return msg


def latest_reviews() -> pd.DataFrame:
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(f"""SELECT DISTINCT ON (declaration_id, material_id) declaration_id, material_id, decision,
                         final_hs_code, comment, reviewer, reviewed_at
                         FROM {PG_SCHEMA}.hs_reviews ORDER BY declaration_id, material_id, reviewed_at DESC""")
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def save_review(row: dict, decision: str, final_code: str, comment: str) -> None:
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(f"""INSERT INTO {PG_SCHEMA}.hs_reviews (declaration_id, material_id, broker, declared_hs_code,
                         suggested_hs_code, decision, final_hs_code, comment, reviewer)
                         VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (row["declaration_id"], row["material_id"], row["broker"], row["declared_hs_code"],
                     row["suggested_hs_code"], decision, final_code, comment or None, user_email()))
        conn.commit()


def save_feedback(question: str, answer: str, sources: list, rating: int) -> None:
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute(f"INSERT INTO {PG_SCHEMA}.copilot_feedback (question, answer, sources, rating, user_email) VALUES (%s,%s,%s,%s,%s)",
                    (question, answer, json.dumps(sources), rating, user_email()))
        conn.commit()
