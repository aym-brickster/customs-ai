"""Page 2 - chat with the deployed Audit Copilot agent."""
import streamlit as st

import backend as be

st.title("Audit Copilot")
with st.expander("What happens on this page", expanded=False):
    st.markdown(
        """
* Your question is sent **with your identity** to the deployed agent endpoint (UC model `audit_copilot_agent`).
* The agent retrieves the most relevant sections of the customs compliance handbook from Vector Search, adds the current findings from `gold_audit_findings`, and answers with citations `[document, section]`.
* Every request is traced in MLflow. Your thumbs up / down is stored in **Lakebase** (`customs_review.copilot_feedback`) to improve the agent.
* Note: the agent reads the findings table with its own deployment credentials; the per-user row filter applies to the review page.
""")

SAMPLES = [
    "Which compliance risks do we currently have with preference claims, and what does our guideline require?",
    "What proof of origin is accepted for a preferential duty claim?",
    "How long must customs records be retained?",
    "Can AI-generated classification suggestions be used without expert review?",
]

if "chat" not in st.session_state:
    st.session_state.chat = []  # list of {role, content, sources, question}

cols = st.columns(len(SAMPLES))
picked = None
for c, q in zip(cols, SAMPLES):
    if c.button(q, use_container_width=True):
        picked = q

for i, m in enumerate(st.session_state.chat):
    with st.chat_message(m["role"]):
        st.markdown(m["content"])
        if m["role"] == "assistant":
            if m.get("sources"):
                with st.expander("Sources"):
                    for s in m["sources"]:
                        st.markdown(f"* {s}")
            rating = st.feedback("thumbs", key=f"fb_{i}")
            if rating is not None and not m.get("rated"):
                try:
                    be.save_feedback(m["question"], m["content"], m.get("sources", []), int(rating))
                    m["rated"] = True
                    st.toast("Feedback saved to Lakebase")
                except Exception as e:
                    st.warning(f"Could not save feedback: {e}")

prompt = st.chat_input("Ask the Audit Copilot ...") or picked
if prompt:
    st.session_state.chat.append({"role": "user", "content": prompt})
    with st.chat_message("user"):
        st.markdown(prompt)
    with st.chat_message("assistant"):
        with st.spinner("Searching the handbook and current findings ... (first call can take a minute if the endpoint was idle)"):
            try:
                history = [{"role": m["role"], "content": m["content"]} for m in st.session_state.chat]
                res = be.ask_copilot(history)
            except Exception as e:
                res = {"answer": f"The agent endpoint could not be reached: {e}", "sources": []}
    st.session_state.chat.append({"role": "assistant", "content": res["answer"], "sources": res["sources"], "question": prompt})
    st.rerun()

if st.session_state.chat and st.button("Clear conversation"):
    st.session_state.chat = []
    st.rerun()
