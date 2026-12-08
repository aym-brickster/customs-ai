# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Customs AI Accelerator - 01 Synthetic data generator
# MAGIC
# MAGIC Generates fully synthetic customs data for a fictional chemicals company (products/materials, HS nomenclature, duty rates, 3 broker declaration feeds in different formats, shipments, FX rates) plus short regulatory/audit PDFs. Files land in the UC volume `<catalog>.<schema>.raw` (created by `00_setup`). Deliberate data quality issues and ~5% misclassifications are injected to support the data quality, classification and audit chapters.

# COMMAND ----------

# DBTITLE 1,Explain: install PDF library
# MAGIC %md
# MAGIC #### Step 1 - Install a PDF library
# MAGIC **What happens:** Installs `fpdf2`, a small Python library used later to write the regulation handbook as real PDF files, then restarts Python so the library can be imported.
# MAGIC
# MAGIC **Why it matters:** On serverless compute, notebook-scoped libraries are installed in seconds without touching a shared cluster. Nothing else depends on it.

# COMMAND ----------

# DBTITLE 1,Install PDF library
# MAGIC %pip install fpdf2 -q
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Explain: config and reference data
# MAGIC %md
# MAGIC #### Step 2 - Landing zone and reference data
# MAGIC **What happens:**
# MAGIC * Creates the folder structure in the Unity Catalog volume `raw` (master data, reference data, one folder per broker, ERP, documents). A volume is governed file storage: the same permissions and audit as tables.
# MAGIC * Writes the **HS nomenclature**: 28 six-digit customs codes in 8 chemistry chapters (28 inorganic, 29 organic, 31 fertilisers, 32 paints, 34 surfactants, 38 misc. chemical products, 39 plastics, 40 rubber).
# MAGIC * Writes **duty rates** per code, origin and destination, both the standard (MFN) rate and, where a free trade agreement applies, the preferential rate.
# MAGIC * Writes monthly **FX rates** for USD, CNY, INR and BRL to EUR.
# MAGIC
# MAGIC **Expected output:** `28 HS codes | 980 duty rate rows | 92 fx rows`.

# COMMAND ----------

# DBTITLE 1,Config and reference data
import os, json, random
import numpy as np
import pandas as pd

dbutils.widgets.text("catalog", "main", "Catalog")
dbutils.widgets.text("schema", "customs_ai", "Schema")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
rng = np.random.default_rng(42); random.seed(42)
for d in ["master/products", "reference/hs_nomenclature", "reference/duty_rates", "reference/fx_rates",
          "brokers/rhein_customs", "brokers/atlantic_brokerage", "brokers/asiapac_clearing",
          "erp/shipments", "documents"]:
    os.makedirs(f"{RAW}/{d}", exist_ok=True)

# HS nomenclature (6-digit) with chapter, description and typical unit price (EUR/kg)
hs = pd.DataFrame([
    ("280410","Hydrogen",3.5),("280700","Sulphuric acid; oleum",0.15),("281511","Sodium hydroxide (caustic soda), solid",0.45),
    ("290211","Cyclohexane",1.1),("290220","Benzene",0.9),("290511","Methanol (methyl alcohol)",0.4),
    ("290512","Propan-1-ol (propyl alcohol) and propan-2-ol",1.2),("290531","Ethylene glycol (ethanediol)",0.8),
    ("291511","Formic acid",0.9),("291521","Acetic acid",0.6),("292910","Isocyanates",2.4),
    ("293399","Heterocyclic compounds with nitrogen hetero-atom(s), other",12.0),("310210","Urea",0.35),
    ("310530","Diammonium hydrogenorthophosphate (DAP)",0.55),("320411","Disperse dyes and preparations",8.5),
    ("320890","Paints and varnishes based on synthetic polymers, other",4.2),("340211","Anionic organic surface-active agents",1.6),
    ("340213","Non-ionic organic surface-active agents",1.9),("380893","Herbicides, anti-sprouting products and plant-growth regulators",9.5),
    ("380894","Disinfectants",3.1),("381121","Additives for lubricating oils containing petroleum oils",3.8),
    ("382499","Chemical products and preparations n.e.s.",5.0),("390110","Polyethylene, specific gravity < 0.94, primary forms",1.3),
    ("390210","Polypropylene, primary forms",1.2),("390311","Expansible polystyrene, primary forms",1.5),
    ("390740","Polycarbonates, primary forms",2.9),("390950","Polyurethanes, primary forms",3.3),("400211","Styrene-butadiene rubber (SBR) latex",1.7),
], columns=["hs_code","description","unit_price_eur_kg"])
hs["hs_chapter"] = hs.hs_code.str[:2]
chapter_names = {"28":"Inorganic chemicals","29":"Organic chemicals","31":"Fertilisers","32":"Tanning, dyeing, paints",
                 "34":"Soap, surface-active agents","38":"Miscellaneous chemical products","39":"Plastics","40":"Rubber"}
hs["chapter_description"] = hs.hs_chapter.map(chapter_names)
hs[["hs_code","hs_chapter","chapter_description","description"]].to_csv(f"{RAW}/reference/hs_nomenclature/hs_nomenclature.csv", index=False)

# Duty rates: MFN by destination + preferential rates for FTA corridors
DEST = ["EU","US","CN","IN","BR"]
ORIG = ["DE","US","CN","IN","KR","JP","BR","MY"]
chapter_base = {"28":0.045,"29":0.055,"31":0.02,"32":0.065,"34":0.04,"38":0.06,"39":0.065,"40":0.03}
dest_mult = {"EU":1.0,"US":0.8,"CN":1.3,"IN":1.9,"BR":2.0}
fta = {("KR","EU"):"EU-Korea FTA",("JP","EU"):"EU-Japan EPA",("KR","US"):"KORUS FTA",("KR","CN"):"China-Korea FTA",
       ("MY","CN"):"ASEAN-China FTA",("JP","IN"):"India-Japan CEPA",("KR","IN"):"India-Korea CEPA",("MY","IN"):"ASEAN-India FTA"}
rows = []
for _, h in hs.iterrows():
    for d in DEST:
        mfn = round(chapter_base[h.hs_chapter] * dest_mult[d] * rng.uniform(0.6, 1.4), 4)
        for o in ORIG:
            if (o == "DE" and d == "EU") or (o == d):
                continue
            name = fta.get((o, d))
            pref = round(mfn * rng.choice([0.0, 0.0, 0.5]), 4) if name else None
            rows.append((h.hs_code, o, d, mfn, pref, name, "2025-01-01"))
duty_rates = pd.DataFrame(rows, columns=["hs_code","origin_country","destination","mfn_rate","preferential_rate","fta_name","valid_from"])
duty_rates.to_csv(f"{RAW}/reference/duty_rates/duty_rates.csv", index=False)

# Monthly FX rates to EUR
months = pd.date_range("2025-01-01", "2026-11-01", freq="MS")
base_fx = {"EUR":1.0,"USD":0.92,"CNY":0.128,"INR":0.011}
fx = pd.DataFrame([(m.strftime("%Y-%m"), c, round(r * rng.uniform(0.97, 1.03), 5)) for m in months for c, r in base_fx.items()],
                  columns=["month","currency","rate_to_eur"])
fx.to_csv(f"{RAW}/reference/fx_rates/fx_rates.csv", index=False)
print(len(hs), "HS codes |", len(duty_rates), "duty rate rows |", len(fx), "fx rows")

# COMMAND ----------

# DBTITLE 1,Explain: products master
# MAGIC %md
# MAGIC #### Step 3 - Product / material master
# MAGIC **What happens:** Builds 500 materials with a trade name, a technical description (grade, physical form, use), a business unit and two customs codes:
# MAGIC * `true_hs_code` - the code a classification expert would confirm (the "right answer", used to train and test the AI in `05_hs_code_classification`).
# MAGIC * `erp_hs_code` - the code as stored in the ERP master. For some materials it is missing, which later shows up as a `MISSING_HS_IN_MASTER` finding.
# MAGIC
# MAGIC **Expected output:** `(500, 9)` and the sample rows, e.g. *Novasol 859 - Hydrogen industrial grade, flakes* with code 280410.

# COMMAND ----------

# DBTITLE 1,Products and materials master
grades = ["technical grade","high purity","industrial grade","pharma grade","electronic grade","food grade","standard"]
forms = {"28":["aqueous solution 50%","flakes","compressed gas","pearls"],"29":["liquid, 99.5%","anhydrous liquid","liquid in ISO tank"],
         "31":["granules","prilled","crystalline powder"],"32":["paste","powder","water-based dispersion","solvent-based"],
         "34":["paste 70%","liquid concentrate","powder"],"38":["emulsifiable concentrate","liquid formulation","granular formulation","additive package"],
         "39":["pellets","granules","beads","powder"],"40":["latex dispersion","bales"]}
uses = {"28":"for chemical synthesis","29":"used as solvent and intermediate","31":"for agricultural use","32":"for coatings and textiles",
        "34":"for detergent and personal care formulations","38":"for crop protection / industrial applications","39":"for injection moulding and film extrusion","40":"for paper coating and carpets"}
brands = ["Ultra","Nova","Neo","Kora","Kemo","Vita","Poly","Aqua","Terra","Sol"]
bus = {"28":"Basic Chemicals","29":"Intermediates","31":"Agricultural Solutions","32":"Coatings","34":"Care Chemicals","38":"Agricultural Solutions","39":"Performance Materials","40":"Dispersions & Resins"}
prods = []
for i in range(500):
    h = hs.iloc[i % len(hs)] if i < len(hs) else hs.sample(1, random_state=i).iloc[0]
    ch = h.hs_chapter
    name = f"{random.choice(brands)}{random.choice(['sol','mer','tex','cap','fin','pur','lan'])} {random.randint(100,999)}"
    desc = f"{h.description.split(',')[0]} {random.choice(grades)}, {random.choice(forms[ch])}, {uses[ch]}"
    prods.append((f"MAT-{100000+i}", name, desc, bus[ch], h.hs_code, round(h.unit_price_eur_kg * rng.uniform(0.7, 1.4), 3),
                  random.choice(["25 kg bag","1000 L IBC","200 L drum","bulk","ISO tank"]), random.random() < 0.06))
products = pd.DataFrame(prods, columns=["material_id","trade_name","material_description","business_unit","true_hs_code","unit_price_eur_kg","packaging","dual_use_flag"])
# true_hs_code is ground truth (as confirmed by the customs expert team); ERP master only carries the code 85% of the time
products["erp_hs_code"] = np.where(rng.random(len(products)) < 0.85, products.true_hs_code, None)
products.drop(columns=["unit_price_eur_kg"]).to_csv(f"{RAW}/master/products/products.csv", index=False)
print(products.shape); display(products.head())

# COMMAND ----------

# DBTITLE 1,Explain: broker declarations and shipments
# MAGIC %md
# MAGIC #### Step 4 - 20,000 declaration lines from three brokers, plus ERP shipments
# MAGIC **What happens:**
# MAGIC * Simulates two years of imports (2025-01 to 2026-11). Each line gets a material, origin, destination, customs value, the applicable duty rate and the duty paid.
# MAGIC * Splits the lines by destination across three brokers, each in its **own format**, written as monthly files like a real feed:
# MAGIC   * Rhein Customs Services (EU): comma CSV, amounts in EUR.
# MAGIC   * Atlantic Brokerage (US, BR): nested JSON (one declaration with several lines), amounts in USD, 10-digit US tariff codes.
# MAGIC   * AsiaPac Clearing (CN, IN): semicolon CSV, amounts in CNY / INR, different column names.
# MAGIC * Injects realistic errors on purpose: 320 lines declared with a neighbouring, wrong code (e.g. anionic vs. non-ionic surfactant), invalid codes, negative values, missing origin, preference claims without a certificate reference, and 24 duplicate rows.
# MAGIC * Writes 20,000 ERP shipments, and keeps an answer key of the true code per declaration aside for testing.
# MAGIC
# MAGIC **Expected output:** `rhein 7966 | atlantic 6124 | asiapac 5934 | shipments 20000` and `misclassified (valid codes): 320`.

# COMMAND ----------

# DBTITLE 1,Broker declarations (3 formats) and shipments
N = 20000
confusable = {"340211":"340213","340213":"340211","390110":"390210","390210":"390110","380894":"380893","380893":"382499",
              "290511":"290512","320890":"382499","390950":"390740","291521":"291511"}
orig_w = {"EU":[0,.20,.25,.12,.15,.15,.05,.08],"US":[.35,0,.25,.10,.12,.10,.04,.04],"CN":[.30,.20,0,.05,.20,.15,.02,.08],
          "IN":[.30,.15,.25,0,.10,.10,.02,.08],"BR":[.40,.30,.15,.05,.03,.05,0,.02]}
rate_lu = duty_rates.set_index(["hs_code","origin_country","destination"])
fx_lu = fx.set_index(["month","currency"]).rate_to_eur
prod_price = products.set_index("material_id").unit_price_eur_kg

recs = []
dates = pd.to_datetime("2025-01-01") + pd.to_timedelta(rng.integers(0, 699, N), unit="D")
for i in range(N):
    dest = rng.choice(DEST, p=[.40,.22,.18,.12,.08])
    orig = rng.choice(ORIG, p=orig_w[dest])
    p = products.iloc[rng.integers(0, len(products))]
    declared = confusable.get(p.true_hs_code, p.true_hs_code) if rng.random() < 0.05 else p.true_hs_code
    qty = float(np.round(rng.lognormal(9, 1.0), 1))
    value_eur = round(qty * prod_price[p.material_id] * rng.uniform(0.95, 1.05), 2)
    r = rate_lu.loc[(declared, orig, dest)]
    claimed = bool(r.fta_name) and isinstance(r.fta_name, str) and rng.random() < 0.85
    rate = r.preferential_rate if claimed else r.mfn_rate
    cert = (f"EUR1-{rng.integers(1e6, 9e6)}" if rng.random() > 0.04 else None) if claimed else None
    recs.append(dict(seq=i, dest=dest, orig=orig, material_id=p.material_id, declared_hs=declared, true_hs=p.true_hs_code,
                     date=dates[i], qty=qty, value_eur=value_eur, duty_eur=round(value_eur * rate, 2), pref=claimed,
                     fta=r.fta_name if claimed else None, cert=cert, incoterm=rng.choice(["FCA","CIF","DAP","EXW","FOB","DDP"])))
df = pd.DataFrame(recs)

# Inject data quality issues
bad = rng.random(N)
df.loc[bad < 0.008, "declared_hs"] = rng.choice(["99999","ABC123","3902",""], size=(bad < 0.008).sum())
df.loc[(bad >= 0.008) & (bad < 0.012), "value_eur"] *= -1
df.loc[(bad >= 0.012) & (bad < 0.017), "orig"] = None
df["broker"] = df.dest.map({"EU":"rhein","US":"atlantic","BR":"atlantic","CN":"asiapac","IN":"asiapac"})

# Broker 1: Rhein Customs Services (EU) - comma CSV, EUR, ISO dates
rh = df[df.broker == "rhein"].copy()
rh_out = pd.DataFrame({"decl_id": [f"RCS-{2025000000+s}" for s in rh.seq], "decl_date": rh.date.dt.strftime("%Y-%m-%d"),
    "material_id": rh.material_id, "hs_code": rh.declared_hs, "origin_country": rh.orig, "dest_country": rh.dest,
    "quantity_kg": rh.qty, "customs_value_eur": rh.value_eur, "duty_eur": rh.duty_eur, "preference_claimed": rh.pref,
    "fta_name": rh.fta, "origin_certificate": rh.cert, "incoterm": rh.incoterm})
rh_out = pd.concat([rh_out, rh_out.sample(frac=0.003, random_state=1)])  # duplicates

# Broker 2: Atlantic Brokerage (US, BR) - nested JSON lines, USD, 10-digit tariff codes with dots
at = df[df.broker == "atlantic"].copy()
at_out = []
for _, r in at.iterrows():
    usd = fx_lu[(r.date.strftime("%Y-%m"), "USD")]
    htsus = f"{r.declared_hs[:4]}.{r.declared_hs[4:6]}.{rng.integers(10,99)}00" if len(r.declared_hs) == 6 and r.declared_hs.isdigit() else r.declared_hs
    at_out.append({"declarationNumber": f"ATB{3000000+r.seq}", "filingDate": r.date.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "importCountry": r.dest, "lines": [{"sku": r.material_id, "tariffCode": htsus, "countryOfOrigin": r.orig,
        "netWeightKg": r.qty, "enteredValueUSD": round(r.value_eur / usd, 2), "dutyUSD": round(r.duty_eur / usd, 2),
        "specialProgram": r.fta, "originDocument": r.cert}], "terms": r.incoterm})

# Broker 3: AsiaPac Clearing (CN, IN) - semicolon CSV, local currency, dd.mm.yyyy dates
ap = df[df.broker == "asiapac"].copy()
ap["ccy"] = ap.dest.map({"CN":"CNY","IN":"INR"})
ap["fx"] = [fx_lu[(d.strftime("%Y-%m"), c)] for d, c in zip(ap.date, ap.ccy)]
ap_out = pd.DataFrame({"ref": [f"APC/{s:06d}" for s in ap.seq], "date": ap.date.dt.strftime("%d.%m.%Y"), "product_code": ap.material_id,
    "hs": ap.declared_hs, "coo": ap.orig, "cod": ap.dest, "kg": ap.qty, "value_local": (ap.value_eur / ap.fx).round(2),
    "duty_local": (ap.duty_eur / ap.fx).round(2), "currency": ap.ccy, "pref_scheme": ap.fta, "coo_cert": ap.cert, "incoterm": ap.incoterm})

# Write files in monthly batches so Auto Loader picks up multiple files
for m, g in rh_out.groupby(rh_out.decl_date.str[:7]):
    g.to_csv(f"{RAW}/brokers/rhein_customs/rhein_{m}.csv", index=False)
for m in sorted({d["filingDate"][:7] for d in at_out}):
    with open(f"{RAW}/brokers/atlantic_brokerage/atlantic_{m}.json", "w") as f:
        for d in at_out:
            if d["filingDate"][:7] == m:
                f.write(json.dumps(d) + "\n")
ap_out["_m"] = ap.date.dt.strftime("%Y-%m").values
for m, g in ap_out.groupby("_m"):
    g.drop(columns="_m").to_csv(f"{RAW}/brokers/asiapac_clearing/asiapac_{m}.csv", sep=";", index=False)

# ERP shipments linked by broker reference
broker_ref = np.where(df.broker == "rhein", "RCS-" + (2025000000 + df.seq).astype(str),
             np.where(df.broker == "atlantic", "ATB" + (3000000 + df.seq).astype(str), "APC/" + df.seq.astype(str).str.zfill(6)))
ports = {"EU":["Rotterdam","Antwerp","Hamburg"],"US":["Houston","New York/Newark","Savannah"],"BR":["Santos"],"CN":["Shanghai","Ningbo"],"IN":["Nhava Sheva","Mundra"]}
mode = rng.choice(["Sea","Air","Rail","Road"], size=N, p=[.78,.08,.06,.08])
transit = np.where(mode == "Sea", rng.integers(18, 40, N), np.where(mode == "Air", rng.integers(1, 4, N), rng.integers(5, 18, N)))
shipments = pd.DataFrame({"shipment_id": [f"SHP-{7000000+s}" for s in df.seq], "customs_ref": broker_ref, "material_id": df.material_id,
    "transport_mode": mode, "port_of_entry": [random.choice(ports[d]) for d in df.dest],
    "carrier": rng.choice(["Maersk","MSC","Hapag-Lloyd","CMA CGM","Lufthansa Cargo","DB Cargo","DSV Road"], size=N),
    "departure_date": (df.date - pd.to_timedelta(transit, unit="D")).dt.strftime("%Y-%m-%d"), "arrival_date": df.date.dt.strftime("%Y-%m-%d"),
    "supplier_country": df.orig, "plant": rng.choice(["Ludwigshafen","Antwerp","Geismar","Zhanjiang","Dahej","Guaratingueta"], size=N)})
shipments.to_csv(f"{RAW}/erp/shipments/shipments.csv", index=False)

# Ground-truth labels for validation (not used by the pipeline)
df.assign(customs_ref=broker_ref)[["customs_ref","material_id","true_hs","declared_hs"]].to_csv(f"{RAW}/reference/_ground_truth_classification.csv", index=False)
print("rhein", len(rh_out), "| atlantic", len(at_out), "| asiapac", len(ap_out), "| shipments", len(shipments))
print("misclassified (valid codes):", ((df.declared_hs != df.true_hs) & df.declared_hs.str.fullmatch(r"\d{6}")).sum())

# COMMAND ----------

# DBTITLE 1,Explain: regulation PDFs
# MAGIC %md
# MAGIC #### Step 5 - Customs compliance handbook (10 PDFs)
# MAGIC **What happens:** Writes 10 short, numbered-section PDFs: classification rules (GIR), preferential origin, valuation, post-clearance audit checklist, record keeping, BTI, export control, broker SLA, trade remedies, voluntary disclosure. Every page carries a disclaimer that the content is fictional.
# MAGIC
# MAGIC **Why it matters:** These are the unstructured documents the Audit Copilot (`06_audit_copilot_agent`) parses, indexes and cites.
# MAGIC
# MAGIC **Expected output:** the list of 10 file names.

# COMMAND ----------

# DBTITLE 1,Regulatory and audit documents (PDF)
from fpdf import FPDF

def mc(pdf, h, text):
    # full-width paragraph, cursor back to left margin on next line
    pdf.multi_cell(0, h, text, new_x="LMARGIN", new_y="NEXT")

DISCLAIMER = "SYNTHETIC SAMPLE DOCUMENT - fictional content created for a Databricks solution accelerator. Not legal advice and not an official regulation."
docs = {
"01_tariff_classification_rules": ("Tariff Classification Rules and General Interpretative Rules", [
 ("1. Purpose", "This guideline explains how goods are classified in the Harmonized System (HS). Correct classification determines the duty rate, preferential eligibility, trade statistics and any prohibitions or restrictions. The importer remains legally responsible for the declared code, even when a customs broker files the declaration."),
 ("2. General Interpretative Rules (GIR)", "GIR 1: classification is determined by the terms of the headings and any relative section or chapter notes. GIR 2: incomplete or unassembled goods and mixtures are classified as the complete article or by the predominant material. GIR 3: when goods are prima facie classifiable under two or more headings, the most specific description is preferred (3a), then the material giving essential character (3b), then the heading which occurs last in numerical order (3c). GIR 6: classification at subheading level follows the same principles."),
 ("3. Chemicals specific notes", "Separate chemically defined organic compounds are classified in Chapter 29. Mixtures and preparations, for example formulated herbicides or disinfectants put up for retail sale, are classified in heading 3808. Surface-active agents are split by ionic character: anionic agents in 3402.11 and non-ionic agents in 3402.13. Polyethylene with a specific gravity below 0.94 falls in 3901.10, polypropylene in 3902.10. Misclassification between these neighbouring subheadings is the most frequent audit finding."),
 ("4. Required evidence", "For every material the classification file must contain the safety data sheet, composition, the reasoning per GIR, and where available a Binding Tariff Information (BTI) decision. Classification must be reviewed whenever the composition or the use of a product changes.")]),
"02_preferential_origin_guideline": ("Preferential Origin and Proof of Origin", [
 ("1. Principle", "A reduced or zero preferential duty rate under a free trade agreement (FTA) may only be claimed if the goods meet the product-specific rules of origin and a valid proof of origin is available at the time of the declaration."),
 ("2. Accepted proofs", "Accepted proofs are a movement certificate EUR.1, a statement on origin by a registered exporter (REX), or the importer's knowledge where the agreement allows it. The reference of the proof must be stated in the customs declaration. A preference claim without an origin certificate reference is considered unsupported."),
 ("3. Agreements in scope", "Relevant agreements in this example include the EU-Korea FTA, the EU-Japan EPA, KORUS FTA, China-Korea FTA, ASEAN-China FTA, India-Japan CEPA, India-Korea CEPA and the ASEAN-India FTA."),
 ("4. Consequences", "If a preference claim cannot be supported in a post-clearance audit, the difference between the MFN duty and the preferential duty is recovered for up to three years, plus interest. Repeated unsupported claims can lead to penalties and the loss of simplified procedures.")]),
"03_customs_valuation": ("Customs Valuation Guideline", [
 ("1. Transaction value", "The primary basis for customs value is the transaction value, i.e. the price actually paid or payable for the goods when sold for export to the customs territory, adjusted according to the valuation rules."),
 ("2. Incoterms and adjustments", "In the EU and most destinations the customs value is CIF at the border. For EXW, FCA or FOB terms, freight and insurance up to the place of entry must be added. For DAP or DDP terms, transport costs after arrival may be deducted if shown separately. Royalties and assists may need to be added."),
 ("3. Currency conversion", "Values invoiced in foreign currency are converted using the official monthly exchange rate published for customs purposes."),
 ("4. Plausibility checks", "Declared values must be positive. Unit values deviating by more than 30 percent from the internal reference price for the same material require a documented explanation.")]),
"04_post_clearance_audit_checklist": ("Internal Post-Clearance Audit Checklist", [
 ("1. Scope", "The internal customs audit team reviews a risk-based sample of declarations each quarter across all brokers and destinations."),
 ("2. Checklist", "(a) Declared HS code matches the classification master and BTI. (b) Preference claimed only with a valid proof of origin reference. (c) Customs value reconciles to invoice and incoterm. (d) Duty amount equals customs value multiplied by the applicable rate, tolerance 1 percent. (e) Origin country is populated and consistent with the supplier. (f) Dual-use materials were screened before export. (g) Duplicate declarations for the same shipment are identified and corrected."),
 ("3. Risk indicators", "High risk: preference claimed without certificate, HS code differing from the material master, negative or zero customs values, missing origin, effective duty rate far below the MFN rate."),
 ("4. Reporting", "Findings are logged with declaration reference, broker, financial impact (duty difference in EUR) and a remediation owner. Material errors must be assessed for voluntary disclosure within 30 days.")]),
"05_record_keeping_policy": ("Customs Record Keeping and Retention Policy", [
 ("1. Retention period", "All customs declarations, commercial invoices, transport documents, origin proofs and classification files are retained for at least ten years in a tamper-proof central repository."),
 ("2. Data ownership", "Customs data is owned by the Customs function. Brokers deliver declaration data electronically within 2 business days of release. Access is granted on a need-to-know basis per country and broker."),
 ("3. Personal data", "Declarations can contain personal data of contact persons. Such fields must be masked for analytical users who do not need them.")]),
"06_binding_tariff_information": ("Binding Tariff Information (BTI) Procedure", [
 ("1. When to apply", "A BTI should be requested when the classification of a new or high-volume product is uncertain, in particular for mixtures, preparations and polymers near a subheading boundary."),
 ("2. Process", "The product owner provides composition, safety data sheet and intended use. The customs classification expert drafts the proposed code with GIR reasoning. The application is filed with the authority; the decision is valid for three years and binding for all EU member states."),
 ("3. Use of AI-assisted suggestions", "AI-generated classification suggestions may be used to prioritise expert review, but the final code must be confirmed by a qualified classification expert and documented in the classification master.")]),
"07_export_control_dual_use": ("Export Control and Dual-Use Screening", [
 ("1. Principle", "Certain chemicals are listed as dual-use items because they can be used for civil and military purposes. Exports of such items require screening and possibly an export licence."),
 ("2. Process", "Each material carries a dual-use flag in the material master. Orders with flagged materials are blocked until the export control officer has screened destination, end user and end use against sanctions lists."),
 ("3. Record", "Screening results, licence numbers and end-user statements are retained for ten years.")]),
"08_broker_data_exchange_sla": ("Customs Broker Data Exchange Requirements", [
 ("1. Scope", "This document describes the minimum data each customs broker must deliver to the central customs data hub."),
 ("2. Mandatory fields", "Declaration reference, filing date, material or SKU, HS code at least 6 digits, country of origin, country of destination, net weight in kg, customs value, duty amount and currency, preference scheme and proof of origin reference, incoterm."),
 ("3. Delivery", "Files are delivered daily via secure transfer or Delta Sharing. Formats may differ per broker (CSV, JSON) but must be documented. Data quality KPIs: completeness above 99 percent, valid HS codes above 99.5 percent, no duplicates."),
 ("4. Feedback", "The hub returns data quality findings to the broker monthly. Persistent issues are escalated in the quarterly service review.")]),
"09_trade_remedies_chemicals": ("Trade Remedies: Anti-Dumping and Additional Tariffs on Chemicals", [
 ("1. Overview", "In addition to ordinary duties, destinations can impose anti-dumping, countervailing or safeguard duties, or additional tariffs on specific origins. These can change at short notice and have a major impact on landed cost."),
 ("2. Simulation", "Before entering new supply routes, the Customs function simulates the impact of tariff changes by HS chapter and origin country on the annual duty spend, and evaluates alternative origins or FTA routes."),
 ("3. Example scenario", "A hypothetical additional tariff of 10 percentage points on Chapter 39 plastics from origin CN would increase duty on affected flows proportionally to their customs value. Shifting volume to origins covered by an FTA can mitigate the impact.")]),
"10_voluntary_disclosure_procedure": ("Error Correction and Voluntary Disclosure Procedure", [
 ("1. Trigger", "When an internal audit identifies an error resulting in underpaid duties, for example a wrong HS code or an unsupported preference claim, the Customs function evaluates a voluntary disclosure."),
 ("2. Steps", "Quantify the duty difference per declaration, identify root cause (broker, master data, process), correct the master data, inform the broker, and file the amended declarations or disclosure with the authority within 30 days of discovery."),
 ("3. Prevention", "Root causes are tracked centrally. Systematic issues trigger master-data corrections, broker training or automated validation rules in the data platform.")]),
}

for fname, (title, sections) in docs.items():
    pdf = FPDF(); pdf.set_auto_page_break(True, 15); pdf.add_page()
    pdf.set_font("Helvetica", "I", 8); mc(pdf, 4, DISCLAIMER); pdf.ln(3)
    pdf.set_font("Helvetica", "B", 15); mc(pdf, 8, title); pdf.ln(2)
    pdf.set_font("Helvetica", "", 9); mc(pdf, 5, "Customs Compliance Handbook - Contoso Chemicals Group - Version 2026.1"); pdf.ln(3)
    for head, body in sections:
        pdf.set_font("Helvetica", "B", 11); mc(pdf, 6, head)
        pdf.set_font("Helvetica", "", 10); mc(pdf, 5, body); pdf.ln(2)
    pdf.output(f"{RAW}/documents/{fname}.pdf")
print(sorted(os.listdir(f"{RAW}/documents")))

# COMMAND ----------

# DBTITLE 1,Explain: validation
# MAGIC %md
# MAGIC #### Step 6 - Check what was generated
# MAGIC **What happens:** Counts the files per folder, reads each broker feed back with Spark in its own format (CSV, JSON, semicolon CSV) and checks that every product code exists in the nomenclature and the duty rate table.
# MAGIC
# MAGIC **Expected output:** 23 monthly files per broker, 10 documents, `rhein: 7966 atlantic: 6124 asiapac: 5934` and `HS consistency check passed`. Next, run `02_create_and_run_pipeline`.

# COMMAND ----------

# DBTITLE 1,Validate generated files
for d in ["master/products","reference/hs_nomenclature","reference/duty_rates","reference/fx_rates","brokers/rhein_customs",
          "brokers/atlantic_brokerage","brokers/asiapac_clearing","erp/shipments","documents"]:
    files = os.listdir(f"{RAW}/{d}")
    print(f"{d:28s} files={len(files)}")

rh_chk = spark.read.option("header", True).csv(f"{RAW}/brokers/rhein_customs")
at_chk = spark.read.json(f"{RAW}/brokers/atlantic_brokerage")
ap_chk = spark.read.option("header", True).option("sep", ";").csv(f"{RAW}/brokers/asiapac_clearing")
print("rows -> rhein:", rh_chk.count(), "atlantic:", at_chk.count(), "asiapac:", ap_chk.count())
# HS consistency: every true HS code of products exists in nomenclature and duty rates
assert set(products.true_hs_code) <= set(hs.hs_code) <= set(duty_rates.hs_code)
print("HS consistency check passed")