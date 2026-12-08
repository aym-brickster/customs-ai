# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 05 HS code classification
# MAGIC
# MAGIC Two complementary approaches to AI-supported tariff classification of materials: (1) a classic ML model trained on expert-confirmed codes, tracked with MLflow and registered in Unity Catalog, and (2) zero-shot classification with the SQL function `ai_classify` using the HS nomenclature as labels. Both are evaluated on the same holdout set, then used to flag declarations whose declared code disagrees with the AI suggestion.

# COMMAND ----------

# DBTITLE 1,Install libraries
# MAGIC %pip install -q "mlflow[databricks]>=3.1" scikit-learn
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Explain: training data and holdout
# MAGIC %md
# MAGIC #### Step 1 - Labelled examples and a fair test set
# MAGIC **What happens:** Reads the 500 materials from the governed `ref_products` table. The input is the text a classifier would see (trade name + description), the label is the expert-confirmed code. 70% of the materials are used for training, 30% are held back as a test set the model never sees. The split is stratified, so every code appears in both. The test set is saved as a table so both approaches are scored on exactly the same materials. Runs are recorded in an MLflow experiment.
# MAGIC
# MAGIC **Expected output:** `350 train / 150 test materials, 28 HS codes`.

# COMMAND ----------

# DBTITLE 1,Load labelled materials and split
import mlflow, numpy as np, pandas as pd
from sklearn.model_selection import train_test_split

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
CAT, SCH = CATALOG, SCHEMA
mlflow.set_registry_uri("databricks-uc")
USER = spark.sql("SELECT current_user()").first()[0]
from databricks.sdk import WorkspaceClient as _WC
_WC().workspace.mkdirs(f"/Users/{USER}/customs_ai_accelerator")
mlflow.set_experiment(f"/Users/{USER}/customs_ai_accelerator/hs_code_classification")

products = spark.table(f"{CAT}.{SCH}.ref_products").toPandas()
products["text"] = products.trade_name + " | " + products.material_description
# true_hs_code = code confirmed by the customs classification experts (label)
train, test = train_test_split(products, test_size=0.3, random_state=7, stratify=products.true_hs_code)
spark.createDataFrame(test[["material_id", "text", "true_hs_code"]]).write.mode("overwrite").saveAsTable(f"{CAT}.{SCH}.hs_classification_holdout")
print(len(train), "train /", len(test), "test materials,", products.true_hs_code.nunique(), "HS codes")

# COMMAND ----------

# DBTITLE 1,Explain: ML model with MLflow
# MAGIC %md
# MAGIC #### Step 2 - Approach 1: a trained model, tracked and governed
# MAGIC **What happens:**
# MAGIC * Trains a lightweight text classifier: character n-grams (robust to spelling variants and chemical names) plus logistic regression.
# MAGIC * MLflow records the parameters, the test accuracy and F1, and the model itself with its input/output signature.
# MAGIC * The model is registered in Unity Catalog as `hs_code_classifier`, so it is versioned, permissioned and has lineage back to its training data, just like a table.
# MAGIC
# MAGIC **Expected output:** holdout accuracy 1.000, the link to the MLflow run and to the registered model version.
# MAGIC
# MAGIC **Be transparent:** the synthetic descriptions contain the tariff wording, which makes the task easy. Real master data is messier; the value shown here is the workflow (track, compare, register, govern), not the score.

# COMMAND ----------

# DBTITLE 1,Approach 1: ML model with MLflow and UC registry
from sklearn.pipeline import Pipeline
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from mlflow.models import infer_signature

with mlflow.start_run(run_name="tfidf_logreg_hs6") as run:
    model = Pipeline([
        ("tfidf", TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 5), min_df=1, sublinear_tf=True)),
        ("clf", LogisticRegression(max_iter=2000, C=10)),
    ])
    model.fit(train.text, train.true_hs_code)
    pred = model.predict(test.text)
    acc, f1 = accuracy_score(test.true_hs_code, pred), f1_score(test.true_hs_code, pred, average="macro")
    mlflow.log_params({"vectorizer": "char_wb 2-5", "classifier": "LogisticRegression C=10", "n_train": len(train)})
    mlflow.log_metrics({"holdout_accuracy": acc, "holdout_macro_f1": f1})
    mlflow.sklearn.log_model(model, name="model", input_example=test.text.head(3).to_frame(),
        signature=infer_signature(test.text.to_frame(), pred),
        registered_model_name=f"{CAT}.{SCH}.hs_code_classifier")
ml_acc = acc
print(f"ML model holdout accuracy: {acc:.3f}, macro F1: {f1:.3f}, run {run.info.run_id}")

# COMMAND ----------

# DBTITLE 1,Explain: ai_classify
# MAGIC %md
# MAGIC #### Step 3 - Approach 2: zero-shot classification with `ai_classify`
# MAGIC **What happens:** A single SQL function call sends each test description to an LLM together with the 28 possible codes and their official descriptions, plus an instruction to follow the General Interpretative Rules. No training data is needed. For every answer it returns a confidence score and a short rationale. The accuracy is logged to the same MLflow experiment for comparison.
# MAGIC
# MAGIC **Expected output:** accuracy 0.993 vs. 1.000 for the trained model, and the one miss: a crop-protection preparation suggested as 380893 instead of 382499, with confidence 0.72 and a rationale explaining why. A low confidence like this is exactly what routes a case to an expert.
# MAGIC
# MAGIC **Why it matters:** useful for new products with no history, and the rationale supports the expert's classification file.

# COMMAND ----------

# DBTITLE 1,Approach 2: zero-shot ai_classify over the HS nomenclature
import json
labels = {r.hs_code: f"{r.description} (chapter {r.hs_chapter}: {r.chapter_description})"
          for r in spark.table(f"{CAT}.{SCH}.ref_hs_nomenclature").collect()}

ai = spark.sql(f"""
  SELECT material_id, text, true_hs_code, c:response[0].value::STRING AS ai_hs_code,
         c:response[0].confidence_score::DOUBLE AS confidence, c:response[0].rationale::STRING AS rationale
  FROM (
    SELECT *, ai_classify(text, :labels,
      MAP('version', '2.1', 'enableConfidenceScores', 'true', 'enableRationales', 'true',
          'instructions', 'Inputs are chemical product master data descriptions (trade name | description). Return the 6-digit HS subheading that applies, following the General Interpretative Rules.')) AS c
    FROM {CAT}.{SCH}.hs_classification_holdout)
""", args={"labels": json.dumps(labels)}).toPandas()
ai_acc = (ai.ai_hs_code == ai.true_hs_code).mean()
with mlflow.start_run(run_name="ai_classify_zero_shot"):
    mlflow.log_metric("holdout_accuracy", ai_acc)
print(f"ai_classify holdout accuracy: {ai_acc:.3f} | ML model: {ml_acc:.3f}")
errors = ai[ai.ai_hs_code != ai.true_hs_code]
print(len(errors), "ai_classify errors on", len(ai), "holdout materials")
display(errors if len(errors) else ai.sort_values("confidence").head(10))  # errors, or the least confident predictions

# COMMAND ----------

# DBTITLE 1,Explain: flag suspicious declarations
# MAGIC %md
# MAGIC #### Step 4 - Put it to work: flag suspicious declarations
# MAGIC **What happens:** Scores every material with the model, joins the suggestion to all gold declarations and keeps the lines where the code the broker declared differs from the suggestion. The result is saved as `hs_classification_suggestions`, a review queue for the classification team. Finally it compares the flags with the answer key from the data generator.
# MAGIC
# MAGIC **Expected output:** 317 declaration lines flagged, all 317 real misclassifications (precision 100%, recall 100%). 320 were generated; 3 had already been stopped by the data quality rules in the pipeline.
# MAGIC
# MAGIC **Why it matters:** the rule-based check in the gold layer compares declarations with the ERP master code and finds 255 mismatches, but it can only check materials that have a master code. The model checks every line. The final decision stays with the expert, as the handbook (document 06) requires.

# COMMAND ----------

# DBTITLE 1,Use the model: flag suspicious declarations
# Score every material once, then compare with the declared code on each declaration line
products["suggested_hs_code"] = model.predict(products.text)
sugg = spark.createDataFrame(products[["material_id", "suggested_hs_code"]])
decl = spark.table(f"{CAT}.{SCH}.gold_customs_declarations").select("broker", "declaration_id", "material_id", "declared_hs_code", "customs_value_eur")
flags = decl.join(sugg, "material_id").where("declared_hs_code <> suggested_hs_code")
flags.write.mode("overwrite").saveAsTable(f"{CAT}.{SCH}.hs_classification_suggestions")

# Validate against the ground truth kept aside in the generator (true code per declaration)
# (Spark ignores files starting with '_', so read with pandas)
gt = spark.createDataFrame(pd.read_csv(f"/Volumes/{CAT}/{SCH}/raw/reference/_ground_truth_classification.csv", dtype=str))
chk = flags.join(gt.selectExpr("customs_ref AS declaration_id", "true_hs"), "declaration_id")
n_flag = flags.count(); n_true = chk.where("true_hs <> declared_hs_code").count()
n_actual = decl.join(gt.selectExpr("customs_ref AS declaration_id", "true_hs"), "declaration_id").where("true_hs <> declared_hs_code").count()
print(f"Flagged {n_flag} declaration lines; {n_true} are real misclassifications (precision {n_true/max(n_flag,1):.2%}); recall {n_true/max(n_actual,1):.2%} of {n_actual}")