# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Explore Excel workbook processing
# MAGIC
# MAGIC An illustration of the Excel pattern: why a sheet needs profiling before the built-in Spark Excel
# MAGIC reader can read it well, how the profiler finds the tables on a sheet, how forms become Markdown,
# MAGIC and what the job writes.
# MAGIC
# MAGIC - **Production** is the bundle job (`bundle/`); this notebook writes nothing.
# MAGIC - It imports the job's helpers from `../bundle/src`, so open it from a Git folder or the deployed bundle.
# MAGIC - Run the preparation job and the Excel job once first (README, Quickstart).
# MAGIC
# MAGIC Serverless environment v4 or later. No AI functions are called.

# COMMAND ----------

# MAGIC %pip install -q openpyxl==3.1.5

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("source_subdir", "excel_samples")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source = f"/Volumes/{catalog}/{schema}/{dbutils.widgets.get('volume')}/{dbutils.widgets.get('source_subdir')}"
S = f"{catalog}.{schema}"
print(f"source = {source}")

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../bundle/src"))

import pandas as pd

from excel_profile import profile_workbook, render_sheet_markdown

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. A sheet with several tables: the default read doesn't work
# MAGIC
# MAGIC `02_claim_summary_islands.xlsx` has a merged title, three tables side by side and below, and a
# MAGIC hidden lookup sheet. Read with defaults, the title becomes the header and the tables run together:

# COMMAND ----------

islands = f"{source}/02_claim_summary_islands.xlsx"
display(spark.sql(f"SELECT * FROM read_files('{islands}', format => 'excel', headerRows => 1)"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The profiler finds the "data islands"
# MAGIC
# MAGIC Blocks of cells separated by an empty row or column. Each gets a kind and a `dataAddress` for the
# MAGIC reader. Note the hidden sheet, which the reader's `listSheets` doesn't mark as hidden.

# COMMAND ----------

with open(islands, "rb") as f:
    prof = profile_workbook(f.read())

display(pd.DataFrame([{
    "sheet": s.name, "state": s.state, "address": r.address, "kind": r.kind, "header_row": r.header_row,
    "data_address": r.data_address, "read_with_reader": r.read_with_reader, "merged": r.merged_ranges,
} for s in prof.sheets for r in s.regions]))

# COMMAND ----------

# MAGIC %md
# MAGIC Each table read on its own. The `dataAddress` is **unquoted** even though the sheet name has a
# MAGIC space: the reader rejects Excel's quoted form `'Claim Summary'!G4:H6` with "sheet not found".

# COMMAND ----------

payees = next(r for r in prof.regions if r.header == ["Payee", "Paid"])
display(spark.read.format("excel").option("headerRows", 1).option("dataAddress", payees.data_address).load(islands))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Forms and models become Markdown
# MAGIC
# MAGIC A key-value form read as cells is two loose columns. The Markdown keeps each label with its value
# MAGIC and cell reference, ready for `ai_extract` (citations point back to cells).

# COMMAND ----------

with open(f"{source}/03_claim_intake_form.xlsx", "rb") as f:
    form = profile_workbook(f.read())
print(render_sheet_markdown(form.sheets[0], "03_claim_intake_form.xlsx"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Formulas without a cached value
# MAGIC
# MAGIC A workbook written by a program and never opened in Excel has formulas but no results. The reader
# MAGIC returns `""` for them, and the column becomes text. The profiler flags the cells instead of letting
# MAGIC them pass as blanks.

# COMMAND ----------

calc = f"{source}/06_formulas_not_calculated.xlsx"
display(spark.sql(f"SELECT * FROM read_files('{calc}', format => 'excel', headerRows => 1)"))
with open(calc, "rb") as f:
    print("formulas without a cached value:", profile_workbook(f.read()).regions[0].formulas_without_cache)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. What the job wrote
# MAGIC
# MAGIC `excel_regions`: every region and how it was read.

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(path, '[^/]+$', 0) AS workbook, read_mode, sheet, address, kind, header_row,
       formulas_without_cache
FROM {S}.excel_regions ORDER BY workbook, sheet, address"""))

# COMMAND ----------

# MAGIC %md
# MAGIC `excel_table_rows`: cell values as VARIANT, with file, sheet, and range lineage. Query fields with
# MAGIC `row:<column>`. (VARIANT drops trailing decimal zeros: `185.00` reads back as `185`.)

# COMMAND ----------

display(spark.sql(f"""
SELECT data_address, row_ordinal, row:Payee::STRING AS payee, row:Paid::DECIMAL(12,2) AS paid
FROM {S}.excel_table_rows
WHERE data_address = 'Claim Summary!G4:H6' ORDER BY row_ordinal"""))

# COMMAND ----------

# MAGIC %md
# MAGIC Workbooks extracted from emails go through the same job. The manifest links each one back to the
# MAGIC email it came from:

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(root.path, '[^/]+$', 0) AS landing_file, w.member_path AS workbook,
       g.data_address, g.kind, count(t.row_ordinal) AS rows_read
FROM {S}.prepared_files w
JOIN {S}.prepared_files root ON root.root_file_id = w.root_file_id AND root.depth = 0
JOIN {S}.excel_regions g ON g.file_id = w.file_id
LEFT JOIN {S}.excel_table_rows t ON t.file_id = g.file_id AND t.data_address = g.data_address
WHERE w.route = 'excel' AND w.depth > 0
GROUP BY ALL ORDER BY landing_file, workbook, g.data_address"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The visual-content gap
# MAGIC
# MAGIC The reader ignores images, charts, and text boxes. When the requirements say workbooks contain them,
# MAGIC the job flags `excel_visual_content` and recommends a way to get that content in (PDF export at the
# MAGIC source, or a conversion step outside this pipeline). Excel → PDF conversion isn't part of this
# MAGIC serverless solution.

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(path, '[^/]+$', 0) AS workbook, skip_reason,
       array_contains(flags, 'excel_visual_content') AS visual_content_gap
FROM {S}.prepared_files WHERE route = 'excel' ORDER BY workbook"""))
