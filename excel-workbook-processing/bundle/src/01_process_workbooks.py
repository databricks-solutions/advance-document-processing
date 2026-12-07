# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Excel workbooks: profile, read with the built-in reader, render forms as Markdown
# MAGIC
# MAGIC Reads every `route = 'excel'` row of the prepared-file manifest (loose workbooks and workbooks
# MAGIC extracted from emails) and:
# MAGIC
# MAGIC 1. **Profiles** each `.xlsx` / `.xlsm` (openpyxl, on the executors): sheets and hidden state, the
# MAGIC    "data islands" on each sheet with a `dataAddress`, region kinds, and formulas with no cached value.
# MAGIC    Results go to `excel_regions`.
# MAGIC 2. **Renders Markdown** for sheets that hold a form or a financial model, with cell references, as
# MAGIC    `route = 'text'` children in the manifest, for `ai_extract` / `ai_query`.
# MAGIC 3. **Reads cell values with the built-in Spark Excel reader**: one read per distinct region address,
# MAGIC    loading every workbook that shares it; `.xls` sheets are listed and read whole; CSV with the CSV
# MAGIC    reader. Rows go to `excel_table_rows` as VARIANT, with file, sheet, and range lineage.
# MAGIC
# MAGIC **Visual content is a gap, not processed.** The reader ignores images, charts, and text boxes. When
# MAGIC the requirements say workbooks contain them (`visual_content_gap = true`), the workbooks are flagged
# MAGIC `excel_visual_content` and the run summary carries the recommendation.
# MAGIC
# MAGIC Serverless environment v4. Run the preparation job (email unpacking) first, so the manifest lists
# MAGIC the workbooks.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("prepared_subdir", "prepared")
dbutils.widgets.text("manifest_table", "prepared_files")
dbutils.widgets.text("regions_table", "excel_regions")
dbutils.widgets.text("rows_table", "excel_table_rows")
dbutils.widgets.dropdown("markdown", "auto", ["auto", "always", "never"])
dbutils.widgets.dropdown("visual_content_gap", "false", ["false", "true"])

catalog, schema, volume = (dbutils.widgets.get(k) for k in ("catalog", "schema", "volume"))
fq = lambda name: f"{catalog}.{schema}.{dbutils.widgets.get(name)}"  # noqa: E731
manifest_table, regions_table, rows_table = fq("manifest_table"), fq("regions_table"), fq("rows_table")
out_dir = f"/Volumes/{catalog}/{schema}/{volume}/{dbutils.widgets.get('prepared_subdir').strip('/')}"
markdown_mode = dbutils.widgets.get("markdown")
visual_gap = dbutils.widgets.get("visual_content_gap") == "true"
staging = f"{regions_table}__staging"

# COMMAND ----------

import json

import cloudpickle
from pyspark.sql import functions as F
from pyspark.sql.window import Window

import excel_process
import excel_profile
import manifest

for m in (manifest, excel_profile, excel_process):
    cloudpickle.register_pickle_by_value(m)  # executors don't have this folder; addPyFile doesn't work on serverless

spark.sql(f"CREATE TABLE IF NOT EXISTS {manifest_table} ({manifest.TABLE_DDL}) CLUSTER BY (root_file_id)")
spark.sql(f"CREATE TABLE IF NOT EXISTS {regions_table} ({excel_process.REGION_DDL}, processed_at TIMESTAMP) CLUSTER BY (file_id)")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {rows_table} (
  file_id STRING, root_file_id STRING, path STRING, read_mode STRING, sheet STRING, data_address STRING,
  row_ordinal BIGINT, row VARIANT, processed_at TIMESTAMP) CLUSTER BY (file_id)""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Workbooks to process
# MAGIC New, changed, or processed by an older processor version.

# COMMAND ----------

todo = spark.sql(f"""
SELECT w.file_id, w.root_file_id, w.depth, w.member_path, w.path, w.file_name, w.ext, w.content_sha256,
       r.path AS root_path
FROM {manifest_table} w
JOIN {manifest_table} r ON r.root_file_id = w.root_file_id AND r.depth = 0
WHERE w.route = 'excel' AND w.skip_reason IS NULL
  AND NOT EXISTS (SELECT 1 FROM {regions_table} g
                  WHERE g.file_id = w.file_id AND g.content_sha256 = w.content_sha256
                    AND g.processor_version = '{excel_process.PROCESSOR_VERSION}')
""")
todo_rows = todo.collect()
print(f"{len(todo_rows)} workbooks to process")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1–2. Profile and render Markdown on the executors

# COMMAND ----------

OUT_DIR, MARKDOWN = out_dir, markdown_mode


def process_partition(batches):
    import json
    import os

    import pandas as pd

    for pdf in batches:
        out = []
        for rec in pdf.to_dict("records"):
            content = rec.pop("content")
            res = excel_process.process_workbook(rec, bytes(content), rec["root_path"], OUT_DIR, MARKDOWN)
            out += [{"kind": "region", "payload": json.dumps(r, default=str)} for r in res.regions]
            for row, data in res.children:
                os.makedirs(os.path.dirname(row.path), exist_ok=True)
                with open(row.path, "wb") as f:
                    f.write(data)
                out.append({"kind": "manifest", "payload": json.dumps(row.to_record(), default=str)})
            if res.skip_reason:
                out.append({"kind": "error", "payload": json.dumps(
                    {"file_id": rec["file_id"], "skip_reason": res.skip_reason, "detail": res.error_detail})})
        yield pd.DataFrame(out, columns=["kind", "payload"])


if todo_rows:
    paths = sorted({r["path"] for r in todo_rows})
    content = (spark.read.format("binaryFile").load(paths)
               .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content"))
    (todo.join(content, "path")
         .repartition(max(1, min(len(todo_rows), 64)))
         .mapInPandas(process_partition, schema="kind STRING, payload STRING")
         .write.mode("overwrite").saveAsTable(staging))

    done_ids = [r["file_id"] for r in todo_rows]
    ids_sql = ", ".join(f"'{i}'" for i in done_ids)
    region_schema = excel_process.REGION_DDL

    # Regions: replace this run's workbooks.
    spark.sql(f"DELETE FROM {regions_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"""INSERT INTO {regions_table}
      SELECT r.*, current_timestamp() FROM (SELECT from_json(payload, '{region_schema}') AS r FROM {staging} WHERE kind = 'region')""")

    # Markdown children: replace this run's, then add.
    spark.sql(f"""DELETE FROM {manifest_table} WHERE parent_file_id IN ({ids_sql})
                  AND get_json_object(source_meta, '$.markdown_of') IS NOT NULL""")
    spark.sql(f"""INSERT INTO {manifest_table}
      SELECT m.*, current_timestamp() FROM (SELECT from_json(payload, '{manifest.ROW_DDL}') AS m FROM {staging} WHERE kind = 'manifest')""")

    # Errors (encrypted, unreadable) are recorded on the workbook's manifest row.
    spark.sql(f"""MERGE INTO {manifest_table} t
      USING (SELECT from_json(payload, 'file_id STRING, skip_reason STRING, detail STRING') AS e FROM {staging} WHERE kind = 'error') s
      ON t.file_id = s.e.file_id
      WHEN MATCHED THEN UPDATE SET skip_reason = s.e.skip_reason,
        source_meta = to_json(map_concat(coalesce(from_json(t.source_meta, 'MAP<STRING, STRING>'), map()),
                                         map('error', s.e.detail)))""")

    # The visual-content gap comes from the requirements, not from inspecting each file.
    if visual_gap:
        spark.sql(f"""UPDATE {manifest_table}
          SET flags = array_union(coalesce(flags, array()), array('{manifest.FLAG_EXCEL_VISUAL_CONTENT}'))
          WHERE file_id IN ({ids_sql})""")

    spark.sql(manifest.duplicate_merge_sql(manifest_table))
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read cell values with the built-in reader
# MAGIC One read per distinct `(dataAddress, headerRows)`, loading every workbook that shares it.
# MAGIC `dataAddress` is unquoted even when the sheet name has spaces (the reader rejects `'Sheet'!A1:B2`).

# COMMAND ----------


def as_rows(df, read_mode, sheet, data_address):
    """Reader output -> (file, sheet, range, ordinal, VARIANT row). Column sets differ per read,
    so each row is stored as a VARIANT object."""
    data_cols = [c for c in df.columns if c not in ("_rescued_data", "_file")]
    w = Window.partitionBy("_file").orderBy(F.monotonically_increasing_id())
    return (df.withColumn("row_ordinal", F.row_number().over(w))
              .select(F.regexp_replace("_file", "^dbfs:", "").alias("path"),
                      F.lit(read_mode).alias("read_mode"), F.lit(sheet).alias("sheet"),
                      F.lit(data_address).alias("data_address"), "row_ordinal",
                      F.expr("parse_json(to_json(struct(" + ", ".join(f"`{c}`" for c in data_cols) + ")))").alias("row")))


def read_excel(paths, header_rows, data_address=None, fmt="excel"):
    r = spark.read.format(fmt).option("headerRows" if fmt == "excel" else "header",
                                       header_rows if fmt == "excel" else bool(header_rows))
    if data_address:
        r = r.option("dataAddress", data_address)
    # _metadata.file_path is a URL-encoded URI ("Claim%20Summary.xlsx"); the manifest holds plain paths.
    # Protect "+" first: url_decode would turn it into a space.
    return r.load(paths).withColumn(
        "_file", F.expr("url_decode(replace(_metadata.file_path, '+', '%2B'))"))


reads, failures = [], []
if todo_rows:
    regions = spark.table(regions_table).where(F.col("file_id").isin(done_ids))

    # One read per region shape: same address, header row, sheet, and header names, so only real
    # copies of one template share a read (unrelated workbooks can share an address like A1:D20).
    groups = (regions.where("read_mode = 'region'")
              .groupBy("data_address", "header_row", "sheet", F.to_json("header").alias("header_key"))
              .agg(F.collect_set("path").alias("paths")).collect())
    for g in groups:
        try:
            reads.append(as_rows(read_excel(sorted(g["paths"]), 1 if g["header_row"] else 0, g["data_address"]),
                                 "region", g["sheet"], g["data_address"]))
        except Exception as e:  # one bad region must not lose the others; recorded in the summary
            failures.append({"data_address": g["data_address"], "error": str(e)[:300]})

    for w in regions.where("read_mode = 'whole_sheets'").select("path", "sheet").distinct().collect():
        sheets = [w["sheet"]] if w["sheet"] else [
            s["sheetName"] for s in spark.read.format("excel").option("operation", "listSheets").load(w["path"]).collect()]
        for sheet in sheets:
            try:
                reads.append(as_rows(read_excel([w["path"]], 1, sheet), "whole_sheets", sheet, sheet))
            except Exception as e:
                failures.append({"path": w["path"], "sheet": sheet, "error": str(e)[:300]})

    for c in regions.where("read_mode = 'csv'").select("path").distinct().collect():
        reads.append(as_rows(read_excel([c["path"]], 1, fmt="csv"), "csv", None, None))

    if reads:
        all_rows = reads[0]
        for r in reads[1:]:
            all_rows = all_rows.unionByName(r)
        ids = spark.table(manifest_table).select("file_id", "root_file_id", "path")
        spark.sql(f"DELETE FROM {rows_table} WHERE file_id IN ({ids_sql})")
        (all_rows.join(ids, "path")
                 .select("file_id", "root_file_id", "path", "read_mode", "sheet", "data_address", "row_ordinal", "row",
                         F.current_timestamp().alias("processed_at"))
                 .write.mode("append").saveAsTable(rows_table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

display(spark.sql(f"""
SELECT g.read_mode, g.kind, count(*) AS regions, count(DISTINCT g.file_id) AS workbooks,
       count_if(size(g.formulas_without_cache) > 0) AS regions_with_uncached_formulas
FROM {regions_table} g GROUP BY ALL ORDER BY 1, 2"""))

summary = {
    "processed_workbooks": len(todo_rows),
    "reads": len(reads),
    "read_failures": failures,
    "rows": spark.table(rows_table).count(),
    "markdown_documents": spark.sql(f"SELECT count(*) AS n FROM {manifest_table} "
                                    "WHERE get_json_object(source_meta, '$.markdown_of') IS NOT NULL").first()["n"],
}
if visual_gap:
    summary["gaps"] = [{
        "gap": manifest.FLAG_EXCEL_VISUAL_CONTENT,
        "detail": "Workbooks contain embedded images or charts (per requirements). Cell data was read; "
                  "images, charts, and text boxes were not processed.",
        "recommendation": [
            "Export the workbooks to PDF at the source and land the PDFs in the UC volume; they are parsed "
            "through the parse route (ai_parse_document).",
            "Or add a conversion step outside this pipeline (LibreOffice headless on a classic job cluster, "
            "or a conversion service) that writes PDFs to the UC volume.",
            "Or use a commercial Excel renderer (e.g. Aspose.Cells), subject to licensing.",
        ],
    }]
print(json.dumps(summary, indent=2, default=str))
dbutils.notebook.exit(json.dumps(summary, default=str))
