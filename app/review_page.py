"""Page 1 - HS classification review queue. Experts confirm or correct AI suggestions."""
import json

import pandas as pd
import streamlit as st

import backend as be

DECISIONS = {"Accept suggestion": "ACCEPT_SUGGESTION", "Keep declared code": "KEEP_DECLARED", "Correct to another code": "CORRECTED"}

st.title("HS classification review")
with st.expander("What happens on this page", expanded=False):
    st.markdown(
        """
* The queue lists declaration lines where the **declared HS code differs from the AI suggestion** (model `hs_code_classifier`, table `hs_classification_suggestions`).
* The queue is read from Unity Catalog **with your own identity**: the row filter on `gold_customs_declarations` applies, so you only see the destinations you are entitled to.
* Your decision is written to **Lakebase** (Postgres, table `customs_review.hs_reviews`) with your e-mail and a timestamp: an audit trail and new training labels. The final code always stays with the expert.
* *Get AI rationale* calls `ai_classify` for one material and shows confidence and reasoning.
""")


@st.cache_data(ttl=300, show_spinner="Loading review queue from Unity Catalog ...")
def load_queue(_user: str) -> pd.DataFrame:  # cached per user, because results depend on the user's row filter
    return be.run_sql(f"""
        SELECT s.declaration_id, s.material_id, s.broker, g.destination, g.origin_country, g.hs_chapter,
               g.declaration_date, p.trade_name, p.material_description,
               s.declared_hs_code, nd.description AS declared_description,
               s.suggested_hs_code, ns.description AS suggested_description,
               g.customs_value_eur, g.duty_paid_eur,
               round(g.customs_value_eur * CASE WHEN g.preference_claimed THEN coalesce(r.preferential_rate, r.mfn_rate)
                     ELSE r.mfn_rate END - g.duty_paid_eur, 2) AS est_duty_diff_eur
        FROM {be.FQ}.hs_classification_suggestions s
        JOIN {be.FQ}.gold_customs_declarations g
          ON g.broker = s.broker AND g.declaration_id = s.declaration_id AND g.material_id = s.material_id
        LEFT JOIN {be.FQ}.ref_products p ON p.material_id = s.material_id
        LEFT JOIN {be.FQ}.ref_hs_nomenclature nd ON nd.hs_code = s.declared_hs_code
        LEFT JOIN {be.FQ}.ref_hs_nomenclature ns ON ns.hs_code = s.suggested_hs_code
        LEFT JOIN {be.FQ}.ref_duty_rates r ON r.hs_code = s.suggested_hs_code
             AND r.origin_country = g.origin_country AND r.destination = g.destination
        ORDER BY abs(est_duty_diff_eur) DESC NULLS LAST""")


@st.cache_data(ttl=3600)
def load_codes(_user: str) -> pd.DataFrame:
    return be.run_sql(f"SELECT hs_code, description, hs_chapter, chapter_description FROM {be.FQ}.ref_hs_nomenclature ORDER BY hs_code")


queue = load_queue(be.user_email())
codes = load_codes(be.user_email())
try:
    reviews = be.latest_reviews()
except Exception as e:
    st.warning(f"Could not read reviews from Lakebase: {e}")
    reviews = pd.DataFrame(columns=["declaration_id", "material_id", "decision", "final_hs_code", "comment", "reviewer", "reviewed_at"])

df = queue.merge(reviews, on=["declaration_id", "material_id"], how="left")
df["status"] = df["decision"].map(lambda d: "Reviewed" if isinstance(d, str) else "Open")

# ---------------------------------------------------------------- filters + KPIs
f1, f2, f3, f4 = st.columns(4)
broker = f1.multiselect("Broker", sorted(df.broker.dropna().unique()))
dest = f2.multiselect("Destination", sorted(df.destination.dropna().unique()))
chapter = f3.multiselect("HS chapter", sorted(df.hs_chapter.dropna().unique()))
status = f4.selectbox("Status", ["Open", "Reviewed", "All"])
view = df.copy()
if broker: view = view[view.broker.isin(broker)]
if dest: view = view[view.destination.isin(dest)]
if chapter: view = view[view.hs_chapter.isin(chapter)]
if status != "All": view = view[view.status == status]

changed = df[df.decision.isin(["ACCEPT_SUGGESTION", "CORRECTED"])]
k1, k2, k3, k4 = st.columns(4)
k1.metric("Lines in your queue", f"{len(df):,}")
k2.metric("Reviewed", f"{(df.status == 'Reviewed').sum():,}")
k3.metric("Open", f"{(df.status == 'Open').sum():,}")
k4.metric("Est. duty difference of accepted fixes", f"EUR {changed.est_duty_diff_eur.fillna(0).sum():,.0f}")
if set(df.destination.dropna().unique()) != {"BR", "CN", "EU", "IN", "US"}:
    st.info(f"Row filter active: you see destinations {', '.join(sorted(df.destination.dropna().unique()))} only.")

# ---------------------------------------------------------------- queue table
show_cols = ["status", "broker", "declaration_id", "destination", "origin_country", "trade_name",
             "declared_hs_code", "suggested_hs_code", "customs_value_eur", "est_duty_diff_eur", "final_hs_code", "reviewer"]
event = st.dataframe(view[show_cols], hide_index=True, use_container_width=True, height=330,
                     on_select="rerun", selection_mode="single-row",
                     column_config={"customs_value_eur": st.column_config.NumberColumn("Customs value EUR", format="%.0f"),
                                    "est_duty_diff_eur": st.column_config.NumberColumn("Est. duty diff EUR", format="%.0f")})
rows = event.selection.rows if event and event.selection else []
if not rows:
    st.caption("Select a line in the table to review it.")
    st.stop()
line = view.iloc[rows[0]].to_dict()

# ---------------------------------------------------------------- detail + decision
st.divider()
st.subheader(f"{line['trade_name']} - {line['declaration_id']}")
st.caption(line["material_description"])
c1, c2, c3 = st.columns(3)
c1.markdown(f"**Declared:** `{line['declared_hs_code']}`  \n{line['declared_description']}")
c2.markdown(f"**AI suggestion:** `{line['suggested_hs_code']}`  \n{line['suggested_description']}")
c3.markdown(f"**Customs value:** EUR {line['customs_value_eur']:,.2f}  \n**Est. duty difference:** EUR {0 if pd.isna(line['est_duty_diff_eur']) else line['est_duty_diff_eur']:,.2f}  \n{line['broker']} | {line['origin_country']} -> {line['destination']}")
if isinstance(line.get("decision"), str):
    st.success(f"Last decision: {line['decision']} -> {line['final_hs_code']} by {line['reviewer']} at {line['reviewed_at']}")

if st.button("Get AI rationale (ai_classify)", icon=":material/psychology:"):
    labels = json.dumps({r.hs_code: f"{r.description} (chapter {r.hs_chapter}: {r.chapter_description})" for r in codes.itertuples()})
    with st.spinner("Asking ai_classify ..."):
        res = be.run_sql("""SELECT c:response[0].value::STRING AS code, c:response[0].confidence_score::DOUBLE AS confidence,
                                   c:response[0].rationale::STRING AS rationale
                            FROM (SELECT ai_classify(:txt, :labels, MAP('version','2.1','enableConfidenceScores','true','enableRationales','true',
                                  'instructions','Return the 6-digit HS subheading for this chemical product, following the General Interpretative Rules.')) AS c)""",
                         {"txt": f"{line['trade_name']} | {line['material_description']}", "labels": labels})
    r = res.iloc[0]
    st.info(f"**ai_classify:** `{r.code}` (confidence {r.confidence:.2f})  \n{r.rationale}")

with st.form("decision", clear_on_submit=True):
    choice = st.radio("Decision", list(DECISIONS), horizontal=True)
    code_opts = [f"{r.hs_code} - {r.description}" for r in codes.itertuples()]
    corrected = st.selectbox("Corrected code (only for 'Correct to another code')", code_opts)
    comment = st.text_area("Comment / reasoning for the classification file")
    if st.form_submit_button("Save decision to Lakebase", type="primary"):
        decision = DECISIONS[choice]
        final = {"ACCEPT_SUGGESTION": line["suggested_hs_code"], "KEEP_DECLARED": line["declared_hs_code"]}.get(decision, corrected.split(" - ")[0])
        be.save_review(line, decision, final, comment)
        st.toast(f"Saved: {decision} -> {final}")
        st.rerun()
