# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: parse documents with `ai_parse_document`
# MAGIC
# MAGIC Every `route = 'parse'` row of the prepared-file manifest (PDFs, images, Word and PowerPoint files,
# MAGIC loose or extracted from emails) is parsed once into `parsed_documents`. Duplicates (`duplicate_of:` in
# MAGIC `flags`) aren't parsed again: their canonical copy is. Files whose content hasn't changed since the last
# MAGIC run are skipped. `ai_parse_document` is billed per document, so results are written once and never
# MAGIC recomputed. Errors are kept per row (`parse_error`). Serverless environment v4.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation_demo")
dbutils.widgets.text("manifest_table", "prepared_files")
dbutils.widgets.text("parsed_table", "parsed_documents")

catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
manifest_table = f"{catalog}.{schema}.{dbutils.widgets.get('manifest_table')}"
parsed_table = f"{catalog}.{schema}.{dbutils.widgets.get('parsed_table')}"
staging = f"{parsed_table}__staging"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {parsed_table} (
  file_id STRING, root_file_id STRING, path STRING, ext STRING, content_sha256 STRING,
  parsed VARIANT, parse_error STRING, parsed_at TIMESTAMP) CLUSTER BY (file_id)""")

# COMMAND ----------

todo = spark.sql(f"""
SELECT m.file_id, m.root_file_id, m.path, m.ext, m.content_sha256
FROM {manifest_table} m
WHERE m.route = 'parse' AND m.skip_reason IS NULL
  AND NOT exists(coalesce(m.flags, array()), f -> startswith(f, 'duplicate_of:'))
  AND NOT EXISTS (SELECT 1 FROM {parsed_table} p
                  WHERE p.file_id = m.file_id AND p.content_sha256 <=> m.content_sha256)
""")
todo_rows = todo.collect()
print(f"{len(todo_rows)} documents to parse")

# COMMAND ----------

if todo_rows:
    content = (spark.read.format("binaryFile").load(sorted({r["path"] for r in todo_rows}))
               .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content"))
    (todo.join(content, "path")
         .selectExpr("file_id", "root_file_id", "path", "ext", "content_sha256",
                     "ai_parse_document(content, map('version', '2.0')) AS parsed")
         .write.mode("overwrite").saveAsTable(staging))  # materialized once: billed per document
    ids_sql = ", ".join(f"'{r['file_id']}'" for r in todo_rows)
    spark.sql(f"DELETE FROM {parsed_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"""INSERT INTO {parsed_table}
      SELECT file_id, root_file_id, path, ext, content_sha256, parsed,
             -- error_status is absent, empty, or a list of errors (to_json keeps whatever shape it has)
             nullif(nullif(nullif(to_json(parsed:error_status), '[]'), 'null'), '{{}}') AS parse_error,
             current_timestamp()
      FROM {staging}""")
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

# COMMAND ----------

summary = spark.sql(f"""
SELECT count(*) AS documents, count_if(parse_error IS NOT NULL) AS errors,
       sum(array_size(try_variant_get(parsed, '$.document.pages', 'ARRAY<VARIANT>'))) AS pages
FROM {parsed_table}""").first().asDict()
print(summary)
dbutils.notebook.exit(str(summary))
