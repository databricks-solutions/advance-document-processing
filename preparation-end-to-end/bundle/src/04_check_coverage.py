# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Check: every prepared file is accounted for
# MAGIC
# MAGIC Each manifest row must end up somewhere: an email that was unpacked, a row in its route's Bronze table
# MAGIC (`parsed_documents`, `excel_regions`, `audio_files`, `text_documents`), covered by another row (a
# MAGIC duplicate, or an audio part of a transcribed file), or skipped with a reason. The result goes to
# MAGIC `coverage_report`; the task **fails** if any row is `missing`. Serverless environment v4.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation_demo")
dbutils.widgets.text("manifest_table", "prepared_files")

catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
S = f"{catalog}.{schema}"
manifest_table = f"{S}.{dbutils.widgets.get('manifest_table')}"

# COMMAND ----------

import json

import bronze_coverage as coverage

ids = lambda sql: {r[0] for r in spark.sql(sql).collect()}  # noqa: E731
bronze = {
    "unpacked_emails": ids(f"SELECT DISTINCT parent_file_id FROM {manifest_table} WHERE parent_file_id IS NOT NULL"),
    "parsed_documents": ids(f"SELECT file_id FROM {S}.parsed_documents"),
    "excel_regions": ids(f"SELECT DISTINCT file_id FROM {S}.excel_regions"),
    "audio_files": ids(f"SELECT file_id FROM {S}.audio_files"),
    "text_documents": ids(f"SELECT file_id FROM {S}.text_documents"),
}
parse_failed = ids(f"SELECT file_id FROM {S}.parsed_documents WHERE parse_error IS NOT NULL")

rows = spark.sql(f"""SELECT file_id, parent_file_id, root_file_id, depth, member_path, path, route, skip_reason,
                            flags, source_meta FROM {manifest_table}""").collect()
report = []
for r in rows:
    row = r.asDict()
    row["source_meta"] = json.loads(row["source_meta"] or "{}")
    report.append((row["file_id"], row["root_file_id"], row["depth"], row["member_path"], row["path"], row["route"],
                   row["skip_reason"], coverage.status(row, bronze, parse_failed)))

(spark.createDataFrame(report, "file_id STRING, root_file_id STRING, depth INT, member_path STRING, path STRING, "
                               "route STRING, skip_reason STRING, status STRING")
      .selectExpr("*", "current_timestamp() AS checked_at")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{S}.coverage_report"))

# COMMAND ----------

summary = coverage.summarize([s for *_, s in report])
by_route = spark.sql(f"""SELECT route, status, count(*) AS n FROM {S}.coverage_report
                         GROUP BY route, status ORDER BY route, status""")
display(by_route)
missing = [r for r in report if r[-1] == coverage.MISSING]
for m in missing[:20]:
    print("MISSING", m[5], m[4])
print(json.dumps({"rows": len(report), "by_status": summary}))
assert not missing, f"{len(missing)} manifest rows aren't in any Bronze table and have no skip reason"
dbutils.notebook.exit(json.dumps({"rows": len(report), "by_status": summary}))
