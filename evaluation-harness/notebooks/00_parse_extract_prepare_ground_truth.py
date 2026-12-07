# Databricks notebook source
# MAGIC %md
# MAGIC # Recipe 00 — Parse + Extract + Prepare Ground-Truth Tables
# MAGIC
# MAGIC The **data-prep front-end** for the evaluation harness. It runs the AI Functions
# MAGIC once and builds the ground-truth tables that Recipes **03** (flat) and **04**
# MAGIC (nested) consume, so those two recipes stay self-contained and measure-only.
# MAGIC
# MAGIC Pipeline:
# MAGIC
# MAGIC 1. **`ai_parse_document`** on the sample paystub PDFs → one parsed VARIANT per doc.
# MAGIC 2. **`ai_extract` twice** on that parsed output:
# MAGIC    - a **nested** schema (`PAYSTUB_SCHEMA`, objects + arrays) → feeds Recipe 04.
# MAGIC    - a **flat** schema (scalars + `gross`/`net_pay`, projected to the 13 columns of
# MAGIC      `paystub_ground_truth.csv`) → feeds Recipe 03.
# MAGIC 3. **Join** the parse/extract output with the two curated answer files that ship in
# MAGIC    `../sample_data/` to write **four tables**:
# MAGIC
# MAGIC | Table | Columns | Consumer |
# MAGIC |---|---|---|
# MAGIC | `{prefix}_bronze_parsed` | `path`, `parsed` | shared / Recipe 01 |
# MAGIC | `{prefix}_extracted_flat` | `path`, `<field>`, `<field>_extract_conf` | Recipe 03 (predictions) |
# MAGIC | `{prefix}_ground_truth_simple` | `doc_id`, `<field>` … | Recipe 03 (labels) |
# MAGIC | `{prefix}_extracted_nested` | `path`, `input`, `extracted`, `ground_truth` | Recipe 04 (self-contained) |
# MAGIC
# MAGIC The nested table is built by joining the extraction output with the labels in
# MAGIC `sample_data/paystub_ground_truth_ai_extract.jsonl`, so no pre-built nested CSV is
# MAGIC needed.
# MAGIC
# MAGIC > **Sample-data caveat:** the curated ground truth covers only scalar fields plus
# MAGIC > the `gross` / `net_pay` objects. The nested schema's `array` fields
# MAGIC > (`income_item`, `deduction_item`) and address objects are extracted but have **no
# MAGIC > labels**, so Recipe 04's array paths are not exercised until richer ground truth
# MAGIC > exists.
# MAGIC
# MAGIC Requires **DBR 18.2+ / serverless v3+** for `ai_extract` 2.1.
# MAGIC
# MAGIC > **Sample PDFs.** This recipe reads the paystub PDFs from the UC volume set by
# MAGIC > the widgets below — the documents themselves live in
# MAGIC > `../../ai-extract-word-level-citation/sample_data/` (`paystub_synth_[1-4].pdf`,
# MAGIC > synthetic, generated with the ground truth below). Upload them to your volume
# MAGIC > first with `scripts/upload_pdfs.sh` (see `../README.md`).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_documents")
dbutils.widgets.text("volume", "paystubs")
# subfolder of PDFs under the volume; "" = volume root
dbutils.widgets.text("volume_subdir", "")
dbutils.widgets.text("table_prefix", "paystub_eval")
# curated answer files (repo-relative workspace paths)
dbutils.widgets.text("simple_gt_csv", "../sample_data/paystub_ground_truth.csv")
dbutils.widgets.text("nested_gt_jsonl", "../sample_data/paystub_ground_truth_ai_extract.jsonl")
dbutils.widgets.text("extract_version", "2.1")
dbutils.widgets.dropdown("reset_data", "true", ["true", "false"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
volume_subdir = dbutils.widgets.get("volume_subdir").strip("/")
table_prefix = dbutils.widgets.get("table_prefix")
simple_gt_csv = dbutils.widgets.get("simple_gt_csv").strip()
nested_gt_jsonl = dbutils.widgets.get("nested_gt_jsonl").strip()
extract_version = dbutils.widgets.get("extract_version")
reset_data = dbutils.widgets.get("reset_data") == "true"

_vol_root = f"/Volumes/{catalog}/{schema}/{volume}"
source_path = f"{_vol_root}/{volume_subdir}" if volume_subdir else _vol_root
image_path = f"{source_path}/images"

tables = {
    "bronze": f"{catalog}.{schema}.{table_prefix}_bronze_parsed",
    "extracted_flat": f"{catalog}.{schema}.{table_prefix}_extracted_flat",
    "gt_simple": f"{catalog}.{schema}.{table_prefix}_ground_truth_simple",
    "extracted_nested": f"{catalog}.{schema}.{table_prefix}_extracted_nested",
}
print(f"source_path = {source_path}")
for k, v in tables.items():
    print(f"  {k:15s} -> {v}")

# COMMAND ----------

if reset_data:
    for t in tables.values():
        print(f"DROP TABLE IF EXISTS {t}")
        spark.sql(f"DROP TABLE IF EXISTS {t}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas — single source of truth
# MAGIC
# MAGIC `PAYSTUB_SCHEMA` (nested) is copied from
# MAGIC `ai-extract-word-level-citation/notebooks/01_parse_extract_citations.py`; the same
# MAGIC dict drives Recipe 04's scoring. The **flat** schema is a strict subset — the
# MAGIC scalar fields plus `gross`/`net_pay` — projected to the exact 13 columns of
# MAGIC `paystub_ground_truth.csv`, so the flat predictions and the simple ground truth
# MAGIC line up column-for-column.

# COMMAND ----------

# DBTITLE 1,PAYSTUB_SCHEMA (nested) + INSTRUCTIONS
PAYSTUB_SCHEMA = {
    "employee_name": {"type": "string", "description": "The employee's full name printed on the paystub."},
    "employer_name": {"type": "string", "description": "The employer / company legal name printed on the paystub."},
    "social_security_number": {"type": "string", "description": "The employee's Social Security Number (taxpayer identifier) as printed."},
    "taxable_marital_status": {"type": "string", "description": "The taxable marital status (e.g. Married | Unmarried | Separated | Single)."},
    "borrower_employee_address": {
        "type": "object",
        "description": "Employee address information.",
        "properties": {
            "address_line": {"type": "string", "description": "The street address line in the employee address block."},
            "city_name": {"type": "string", "description": "The city in the employee address block."},
            "state_code": {"type": "string", "description": "The state code in the employee address block."},
            "zip_code": {"type": "string", "description": "The ZIP / postal code in the employee address block."},
        },
    },
    "borrower_employer_address": {
        "type": "object",
        "description": "Employer address information.",
        "properties": {
            "address_line": {"type": "string", "description": "The street address line in the employer address block."},
            "city_name": {"type": "string", "description": "The city in the employer address block."},
            "state_code": {"type": "string", "description": "The state code in the employer address block."},
            "zip_code": {"type": "string", "description": "The ZIP / postal code in the employer address block."},
        },
    },
    "hire_date": {"type": "string", "description": "The employee hire date as printed."},
    "ets_date": {"type": "string", "description": "The ETS (term-of-service expiration) date as printed, if present."},
    "pay_date": {"type": "string", "description": "The paycheck date as printed."},
    "period_start_date": {"type": "string", "description": "The pay-period start date as printed."},
    "period_end_date": {"type": "string", "description": "The pay-period end date as printed."},
    "payment_frequency": {"type": "string", "description": "The payment frequency type (e.g. Weekly | Biweekly | Monthly)."},
    "income_source_type": {"type": "string", "description": "Whether the employee is paid Hourly or Salaried."},
    "gross": {
        "type": "object",
        "description": "Gross pay amounts.",
        "properties": {
            "current_amount": {"type": "number", "description": "The gross pay for the current pay period."},
            "year_to_date_amount": {"type": "number", "description": "The year-to-date gross pay."},
        },
    },
    "net_pay": {
        "type": "object",
        "description": "Net pay amounts.",
        "properties": {
            "current_amount": {"type": "number", "description": "The net pay for the current pay period."},
            "year_to_date_amount": {"type": "number", "description": "The year-to-date net pay."},
        },
    },
    "adjustments_gross_income": {
        "type": "object",
        "description": "Adjustments to gross income amounts.",
        "properties": {
            "current_amount": {"type": "number", "description": "The current-period adjustments gross income amount."},
            "year_to_date_amount": {"type": "number", "description": "The year-to-date adjustments gross income amount."},
        },
    },
    "income_item": {
        "type": "array",
        "description": "Repeating earning/income rows on the paystub; one object per printed row.",
        "items": {
            "type": "object",
            "properties": {
                "description": {"type": "string", "description": "The earning item description (e.g. Regular, Overtime)."},
                "period_hours": {"type": "number", "description": "The hours for this earning item this period."},
                "rate": {"type": "number", "description": "The pay rate for this earning item."},
                "current_amount": {"type": "number", "description": "The current-period amount for this earning item."},
                "year_to_date_amount": {"type": "number", "description": "The year-to-date amount for this earning item."},
            },
        },
    },
    "deduction_item": {
        "type": "array",
        "description": "Repeating deduction rows on the paystub; one object per printed row.",
        "items": {
            "type": "object",
            "properties": {
                "description": {"type": "string", "description": "The deduction item description (e.g. Federal Tax, Medicare)."},
                "period_amount": {"type": "number", "description": "The current-period amount for this deduction item."},
                "year_to_date_amount": {"type": "number", "description": "The year-to-date amount for this deduction item."},
            },
        },
    },
}

INSTRUCTIONS = (
    "The uploaded documents are US consumer paystubs (monthly or weekly). "
    "Extract the named fields. Use the exact text as printed; do not reformat "
    "dates or amounts. Leave a field blank if it is not present. income_item, "
    "deduction_item are repeating rows: emit one object per printed row, "
    "including zero-activity rows that are actually present."
)

# COMMAND ----------

# DBTITLE 1,Flat schema + FIELD_SPECS (projection to the CSV's 13 columns)
# The flat schema is the subset of PAYSTUB_SCHEMA that the simple ground-truth CSV
# labels. FIELD_SPECS maps each flat column to its dotted path under $.response and
# the SQL type used when flattening the ai_extract VARIANT.
# deepcopy so the flat subset owns its nodes — an in-place edit here (e.g. adding an
# enum or normalization to a field) must not silently mutate the nested schema.
import copy

_FLAT_FIELDS = [
    "employee_name", "employer_name", "social_security_number", "taxable_marital_status",
    "hire_date", "pay_date", "period_start_date", "period_end_date", "payment_frequency",
    "gross", "net_pay",
]
FLAT_SCHEMA = {f: copy.deepcopy(PAYSTUB_SCHEMA[f]) for f in _FLAT_FIELDS}

# (flat_column_name, dotted response path, sql_type) — matches paystub_ground_truth.csv
FIELD_SPECS = [
    ("employee_name",              "employee_name",              "string"),
    ("employer_name",              "employer_name",              "string"),
    ("social_security_number",     "social_security_number",     "string"),
    ("taxable_marital_status",     "taxable_marital_status",     "string"),
    ("hire_date",                  "hire_date",                  "string"),
    ("pay_date",                   "pay_date",                   "string"),
    ("period_start_date",          "period_start_date",          "string"),
    ("period_end_date",            "period_end_date",            "string"),
    ("payment_frequency",          "payment_frequency",          "string"),
    ("gross__current_amount",      "gross.current_amount",       "double"),
    ("gross__year_to_date_amount", "gross.year_to_date_amount",  "double"),
    ("net_pay__current_amount",    "net_pay.current_amount",     "double"),
    ("net_pay__year_to_date_amount", "net_pay.year_to_date_amount", "double"),
]
print(f"nested schema: {len(PAYSTUB_SCHEMA)} top-level fields")
print(f"flat schema:   {len(FLAT_SCHEMA)} fields -> {len(FIELD_SPECS)} flat columns")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parse the PDFs (`ai_parse_document`)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, expr

dbutils.fs.mkdirs(image_path)

raw = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "false")
    .option("pathGlobFilter", "*.pdf")
    .load(source_path)
    .filter(~col("path").contains("/images/"))
)

parsed = (
    raw.withColumn(
        "parsed",
        expr(
            "ai_parse_document(content, "
            "map('version', '2.0', "
            f"'imageOutputPath', '{image_path}', "
            "'descriptionElementTypes', '*'))"
        ),
    )
    .select("path", "parsed")
)

(
    parsed.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(tables["bronze"])
)

display(spark.sql(f"""
SELECT
  path,
  parsed:metadata:file_metadata:file_name::string AS file_name,
  size(variant_get(parsed, '$.document.elements', 'array<variant>')) AS element_count
FROM {tables['bronze']}
ORDER BY file_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Extract — nested + flat schemas
# MAGIC
# MAGIC Two `ai_extract` passes over the same parsed VARIANT. The nested pass keeps the
# MAGIC whole objects/arrays; the flat pass runs the subset schema and is flattened to the
# MAGIC 13 CSV columns in the next step.

# COMMAND ----------

# DBTITLE 1,Nested extract -> {prefix}_extracted_nested (input + extracted, GT joined below)
import json

nested_schema_sql = json.dumps(PAYSTUB_SCHEMA).replace("'", "''")
flat_schema_sql = json.dumps(FLAT_SCHEMA).replace("'", "''")
instr_sql = INSTRUCTIONS.replace("'", "''")

# Nested + flat extraction in one pass over the bronze table.
spark.sql(f"""
CREATE OR REPLACE TABLE {tables['extracted_nested']}_staging AS
SELECT
  path,
  to_json(parsed) AS input,
  ai_extract(
    parsed, '{nested_schema_sql}',
    options => map('version', '{extract_version}', 'enableConfidenceScores', 'true',
                   'instructions', '{instr_sql}')
  ) AS extracted,
  ai_extract(
    parsed, '{flat_schema_sql}',
    options => map('version', '{extract_version}', 'enableConfidenceScores', 'true',
                   'instructions', '{instr_sql}')
  ) AS extracted_flat_variant
FROM {tables['bronze']}
""")
print(f"staged extraction -> {tables['extracted_nested']}_staging")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Flatten the flat-schema extraction → `{prefix}_extracted_flat`
# MAGIC
# MAGIC One value column `<field>` and one confidence column `<field>_extract_conf` per
# MAGIC flat field — the exact contract Recipe 03 reads.

# COMMAND ----------

select_clauses = ["path"]
for col_name, variant_path, sql_type in FIELD_SPECS:
    select_clauses.append(
        f"variant_get(extracted_flat_variant, '$.response.{variant_path}.value', '{sql_type}') AS {col_name}"
    )
    select_clauses.append(
        f"variant_get(extracted_flat_variant, '$.response.{variant_path}.confidence_score', 'double') AS {col_name}_extract_conf"
    )

spark.sql(f"""
CREATE OR REPLACE TABLE {tables['extracted_flat']} AS
SELECT {', '.join(select_clauses)}
FROM {tables['extracted_nested']}_staging
""")
display(spark.table(tables["extracted_flat"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Load curated answers & build ground-truth tables
# MAGIC
# MAGIC Both answer files ship in `../sample_data/` and are read with pandas (robust to
# MAGIC the multi-line JSON in the nested file). We normalize the doc id to a join key —
# MAGIC basename → strip extension → lowercase → drop non-alphanumerics — the same key
# MAGIC Recipes 03/04 use, so `.../paystub_synth_1.pdf` matches `paystub_synth_1`.

# COMMAND ----------

import re

import pandas as pd


def norm_key(s):
    base = re.sub(r"^.*/", "", str(s))
    base = re.sub(r"\.[^.]+$", "", base)
    return re.sub(r"[^A-Za-z0-9]", "", base).lower()


norm_key_udf = F.udf(norm_key)

# --- simple ground truth (flat CSV) -> {prefix}_ground_truth_simple ---
simple_pdf = pd.read_csv(simple_gt_csv, dtype=str).dropna(how="all")
gt_simple = spark.createDataFrame(simple_pdf).withColumn("join_key", norm_key_udf(F.col("doc_id")))
gt_simple.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    tables["gt_simple"]
)
print(f"{tables['gt_simple']}: {gt_simple.count()} rows")
display(spark.table(tables["gt_simple"]))

# COMMAND ----------

# --- nested ground truth (JSONL) joined with parse+extract -> {prefix}_extracted_nested ---
nested_pdf = pd.read_json(nested_gt_jsonl, lines=True)
# ground_truth is a dict per row; store as a JSON string column for a stable schema.
nested_pdf["ground_truth"] = nested_pdf["ground_truth"].map(json.dumps)
gt_nested = (
    spark.createDataFrame(nested_pdf[["doc_id", "ground_truth"]])
    .withColumn("join_key", norm_key_udf(F.col("doc_id")))
)

staging = spark.table(f"{tables['extracted_nested']}_staging").withColumn(
    "join_key", norm_key_udf(F.col("path"))
)

extracted_nested = (
    staging.join(gt_nested, "join_key", "inner")
    .select("path", "input", "extracted", "ground_truth")
)
extracted_nested.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    tables["extracted_nested"]
)

matched = extracted_nested.count()
print(f"{tables['extracted_nested']}: {matched} rows (input + extracted + ground_truth)")
assert matched == gt_nested.count(), (
    f"join dropped rows: {matched} joined vs {gt_nested.count()} labels — check doc ids."
)
display(spark.sql(f"SELECT path, to_json(extracted) AS extracted_json, ground_truth FROM {tables['extracted_nested']}"))

# COMMAND ----------

# DBTITLE 1,Drop the staging table
spark.sql(f"DROP TABLE IF EXISTS {tables['extracted_nested']}_staging")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Summary — what to point the recipes at
# MAGIC
# MAGIC | Recipe | Widget(s) | Value |
# MAGIC |---|---|---|
# MAGIC | **03** | `extracted_flat_table` | `{prefix}_extracted_flat` (`doc_id_col=path`) |
# MAGIC | **03** | `ground_truth_table` | `{prefix}_ground_truth_simple` (`gt_id_col=doc_id`) |
# MAGIC | **04** | `eval_source` | `{prefix}_extracted_nested` (`id_col=path`, `input_col=input`, `gt_col=ground_truth`) |
# MAGIC
# MAGIC Recipe 04 can either re-extract from `input` **or** read the cached `extracted`
# MAGIC column.

# COMMAND ----------

for k, v in tables.items():
    if spark.catalog.tableExists(v):
        print(f"✓ {v}  ({spark.table(v).count()} rows)")
