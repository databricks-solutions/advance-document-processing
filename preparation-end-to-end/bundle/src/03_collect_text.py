# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze: collect text documents
# MAGIC
# MAGIC Every `route = 'text'` row of the manifest becomes one row of `text_documents`, with a `kind`:
# MAGIC `email_body`, `excel_markdown`, `transcript`, or `text_file` (a text file that arrived as is). Silver
# MAGIC steps (classification, extraction, `ai_mask`) read text from this one table, whichever pattern made it.
# MAGIC
# MAGIC Runs after the email, Excel, and audio tasks (they add the text documents to the manifest). Rebuilt in
# MAGIC full each run: it's a copy of small files, with no AI calls. Serverless environment v4.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation_demo")
dbutils.widgets.text("manifest_table", "prepared_files")
dbutils.widgets.text("text_table", "text_documents")

catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
manifest_table = f"{catalog}.{schema}.{dbutils.widgets.get('manifest_table')}"
text_table = f"{catalog}.{schema}.{dbutils.widgets.get('text_table')}"

# COMMAND ----------

import bronze_text

docs = spark.sql(f"""
SELECT file_id, root_file_id, parent_file_id,
       {bronze_text.source_sql()} AS source_file_id,
       {bronze_text.kind_sql()} AS kind,
       path, member_path, content_sha256, source_meta
FROM {manifest_table}
WHERE route = 'text' AND skip_reason IS NULL""")
paths = sorted({r["path"] for r in docs.select("path").collect()})
print(f"{len(paths)} text documents")

# COMMAND ----------

if paths:
    content = (spark.read.format("binaryFile").load(paths)
               .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "decode(content, 'UTF-8') AS text"))
    (docs.join(content, "path")
         .selectExpr(*[n for n, _ in bronze_text.TEXT_COLUMNS if n not in ("text", "n_chars")],
                     "text", "CAST(length(text) AS INT) AS n_chars")
         .select(*[n for n, _ in bronze_text.TEXT_COLUMNS])
         .selectExpr("*", "current_timestamp() AS collected_at")
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(text_table))
else:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {text_table} ({bronze_text.TEXT_DDL}, collected_at TIMESTAMP)")

summary = {r["kind"]: r["n"] for r in spark.sql(
    f"SELECT kind, count(*) AS n FROM {text_table} GROUP BY kind ORDER BY kind").collect()}
print(summary)
dbutils.notebook.exit(str(summary))
