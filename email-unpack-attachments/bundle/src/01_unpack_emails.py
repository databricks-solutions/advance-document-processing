# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Preparation: unpack emails into the prepared-file manifest
# MAGIC
# MAGIC Reads every file under the source folder of a UC volume and writes one manifest row per file to
# MAGIC process. Emails (`.eml` and `.msg`) are unpacked recursively: each gets a body document, and every
# MAGIC attachment and nested email (either format, inside either format) becomes its own file under the
# MAGIC prepared folder, with a row that links it to its parent and root. Loose files get one row each.
# MAGIC
# MAGIC - **Deterministic:** stdlib `email`; `.msg` via `olefile` + `compressed-rtf`; no LLM.
# MAGIC - **Keeps everything:** inline images, quoted replies, and duplicates stay, marked with `flags`.
# MAGIC   `skip_reason` is only for files that can't be processed (encrypted, unsupported, depth limit).
# MAGIC - **Incremental:** a root file is unpacked again only when its content or `preparer_version` changes.
# MAGIC - **Duplicates** are flagged across the whole manifest: the shallowest copy (a loose file beats an
# MAGIC   attachment), then the first by root path, is canonical; the others get `duplicate_of:<file_id>`.
# MAGIC
# MAGIC Serverless, environment v4, with `olefile` and `compressed-rtf` installed by the job environment.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("source_subdir", "email_samples")
dbutils.widgets.text("prepared_subdir", "prepared")
dbutils.widgets.text("manifest_table", "prepared_files")
dbutils.widgets.text("max_depth", "5")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
source_path = f"/Volumes/{catalog}/{schema}/{volume}/{dbutils.widgets.get('source_subdir').strip('/')}"
out_dir = f"/Volumes/{catalog}/{schema}/{volume}/{dbutils.widgets.get('prepared_subdir').strip('/')}"
table = f"{catalog}.{schema}.{dbutils.widgets.get('manifest_table')}"
staging = f"{table}__staging"
max_depth = int(dbutils.widgets.get("max_depth"))

if out_dir == source_path or out_dir.startswith(source_path + "/"):
    raise ValueError("prepared_subdir must not be inside source_subdir, or extracted files get re-read")
print(f"source  = {source_path}\nprepared= {out_dir}\nmanifest= {table}")

# COMMAND ----------

# The helpers sit next to this notebook. Executors don't have this folder on their path, so the
# mapInPandas function is pickled together with the modules (addPyFile doesn't work on serverless).
import cloudpickle

import email_unpack
import manifest
import msg_ole

cloudpickle.register_pickle_by_value(manifest)
cloudpickle.register_pickle_by_value(msg_ole)
cloudpickle.register_pickle_by_value(email_unpack)

spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({manifest.TABLE_DDL}) CLUSTER BY (root_file_id)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Find root files that are new or changed

# COMMAND ----------

files = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")
    .load(source_path)
    .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content", "sha2(content, 256) AS sha")
)
done = spark.sql(
    f"SELECT path, content_sha256 AS sha FROM {table} "
    f"WHERE depth = 0 AND preparer_version = '{manifest.PREPARER_VERSION}'"
)
todo = files.join(done, ["path", "sha"], "left_anti").select("path", "content")
n_todo = todo.count()
print(f"{n_todo} root files to prepare")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unpack on the executors and write extracted files to the volume

# COMMAND ----------

COLS = [n for n, _ in manifest.COLUMNS]
OUT_DIR, MAX_DEPTH = out_dir, max_depth


def unpack_partition(batches):
    import os

    import pandas as pd

    for pdf in batches:
        records = []
        for path, content in zip(pdf["path"], pdf["content"]):
            items = email_unpack.unpack_email(bytes(content), path.rsplit("/", 1)[-1], path, OUT_DIR, MAX_DEPTH)
            for item in items:
                if item.content is not None:
                    os.makedirs(os.path.dirname(item.row.path), exist_ok=True)
                    with open(item.row.path, "wb") as f:
                        f.write(item.content)
                records.append(item.row.to_record())
        yield pd.DataFrame.from_records(records, columns=COLS)


if n_todo:
    # Small partitions: each holds whole files in memory, and emails can be large.
    (
        todo.repartition(max(1, min(n_todo, 64)))
        .mapInPandas(unpack_partition, schema=manifest.ROW_DDL)
        .selectExpr("*", "current_timestamp() AS prepared_at")
        .write.mode("overwrite")
        .saveAsTable(staging)
    )
    # Replace every row of a root that was prepared again, then add the new rows.
    spark.sql(f"DELETE FROM {table} WHERE root_file_id IN (SELECT DISTINCT root_file_id FROM {staging})")
    spark.sql(f"INSERT INTO {table} SELECT {', '.join(COLS)}, prepared_at FROM {staging}")
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Flag duplicates across the whole manifest
# MAGIC
# MAGIC Same rule as `manifest.flag_duplicates`: order copies by depth, then root path, then member path.

# COMMAND ----------

spark.sql(manifest.duplicate_merge_sql(table))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

summary = spark.sql(f"""
SELECT route, coalesce(skip_reason, '-') AS skip_reason, count(*) AS files,
       count_if(depth = 0) AS roots, max(depth) AS max_depth,
       count_if(exists(flags, x -> startswith(x, 'duplicate_of:'))) AS duplicates,
       count_if(array_contains(flags, 'inline_image')) AS inline_images
FROM {table} GROUP BY ALL ORDER BY route, skip_reason
""")
display(summary)

import json

dbutils.notebook.exit(json.dumps({
    "prepared_roots": n_todo,
    "manifest_rows": spark.table(table).count(),
    "by_route": {r["route"]: r["files"] for r in spark.sql(f"SELECT route, count(*) AS files FROM {table} GROUP BY route").collect()},
}))
