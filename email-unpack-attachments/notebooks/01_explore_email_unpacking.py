# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Explore email unpacking
# MAGIC
# MAGIC An illustration of the email preparation step. It unpacks one email interactively, so you can see
# MAGIC what the unpacker produces, then explores the `prepared_files` manifest the bundle job maintains.
# MAGIC
# MAGIC - **Production** is the bundle job (`bundle/`); this notebook doesn't write the manifest.
# MAGIC - It imports the same helpers the job uses, from `../bundle/src`, so open it from a Git folder or
# MAGIC   the deployed bundle.
# MAGIC - Run the bundle job once first (README, Quickstart), so the manifest and sample files exist.
# MAGIC
# MAGIC Serverless environment v4 or later.

# COMMAND ----------

# MAGIC %pip install -q olefile==0.47 compressed-rtf==1.0.7

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("source_subdir", "email_samples")
dbutils.widgets.text("manifest_table", "prepared_files")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume = dbutils.widgets.get("volume")
source_path = f"/Volumes/{catalog}/{schema}/{volume}/{dbutils.widgets.get('source_subdir')}"
table = f"{catalog}.{schema}.{dbutils.widgets.get('manifest_table')}"
print(f"source   = {source_path}\nmanifest = {table}")

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../bundle/src"))

import pandas as pd

from email_unpack import parse_email, unpack_email
from manifest import sniff_ext

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Unpack one email in memory
# MAGIC
# MAGIC `07_three_level_chain.msg` is an Outlook message with an embedded Outlook message, which has an
# MAGIC `.eml` attached, which has a PDF attached. `unpack_email` returns one item per file: the manifest
# MAGIC row, plus the bytes the job would write to the volume. Nothing is written here.

# COMMAND ----------

sample = f"{source_path}/emails/07_three_level_chain.msg"
with open(sample, "rb") as f:
    data = f.read()

items = unpack_email(data, os.path.basename(sample), sample, out_dir="/tmp/preview/prepared")

tree = pd.DataFrame(
    [{
        "tree": "    " * i.row.depth + i.row.file_name,
        "route": i.row.route,
        "ext": i.row.ext,
        "depth": i.row.depth,
        "skip_reason": i.row.skip_reason,
        "flags": i.row.flags,
        "member_path": i.row.member_path,
    } for i in items]
)
display(tree)

# COMMAND ----------

# MAGIC %md
# MAGIC Each email row carries its headers in `source_meta`, from either format, in the same shape:

# COMMAND ----------

display(pd.DataFrame([{"member_path": i.row.member_path, **i.row.source_meta}
                      for i in items if i.row.route == "email"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Body documents keep quoted history
# MAGIC
# MAGIC Every email gets a `body.txt`: a short header block, then the full body. Nothing is stripped in
# MAGIC preparation; `quote_start` marks where quoted reply history begins, so Silver can split it.

# COMMAND ----------

reply = f"{source_path}/emails/11_reply_thread.eml"
with open(reply, "rb") as f:
    body_item = next(i for i in unpack_email(f.read(), "11_reply_thread.eml", reply, "/tmp/preview")
                     if i.row.file_name == "body.txt")

text = body_item.content.decode("utf-8")
qs = body_item.row.source_meta["quote_start"]
print("---- new text ----\n" + text[:qs])
print("---- quoted history (kept) ----\n" + text[qs:])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Routing is decided by content
# MAGIC
# MAGIC The extension is only a fallback. In `14_odd_attachments.eml`, an email saved as `witness.dat`
# MAGIC is still routed as an email and unpacked:

# COMMAND ----------

odd = f"{source_path}/emails/14_odd_attachments.eml"
with open(odd, "rb") as f:
    rec = parse_email(f.read(), "eml")
display(pd.DataFrame([{"file_name": a.file_name, "declared_mime": a.mime_type,
                       "detected_ext": sniff_ext(a.data, a.file_name, a.mime_type)} for a in rec.attachments]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. The manifest table
# MAGIC
# MAGIC What the job wrote for the whole sample folder: files by route, and what was flagged or skipped.

# COMMAND ----------

display(spark.sql(f"""
SELECT route, coalesce(skip_reason, '-') AS skip_reason, count(*) AS files,
       count_if(depth = 0) AS landing_files, max(depth) AS max_depth,
       count_if(exists(flags, f -> startswith(f, 'duplicate_of:'))) AS duplicates,
       count_if(array_contains(flags, 'inline_image')) AS inline_images
FROM {table}
WHERE root_file_id IN (SELECT root_file_id FROM {table} WHERE depth = 0 AND startswith(path, '{source_path}/'))
GROUP BY ALL ORDER BY route, skip_reason
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC Lineage of one landing file, as a tree:

# COMMAND ----------

display(spark.sql(f"""
SELECT concat(repeat('    ', depth), file_name) AS tree, route, ext, skip_reason, flags, path
FROM {table}
WHERE root_file_id = (SELECT root_file_id FROM {table} WHERE depth = 0 AND path = '{sample}')
ORDER BY member_path
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC Duplicates: the loose `police_report.pdf` is canonical; every attached copy points to it.

# COMMAND ----------

display(spark.sql(f"""
WITH dups AS (
  SELECT file_id, root_file_id, member_path,
         substring(element_at(filter(flags, f -> startswith(f, 'duplicate_of:')), 1), 14) AS canonical_id
  FROM {table}
  WHERE exists(flags, f -> startswith(f, 'duplicate_of:'))
)
SELECT d.member_path AS duplicate, r.path AS in_landing_file, c.path AS canonical_copy
FROM dups d
JOIN {table} c ON c.file_id = d.canonical_id
JOIN {table} r ON r.root_file_id = d.root_file_id AND r.depth = 0
ORDER BY canonical_copy, in_landing_file
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Hand-off to Bronze
# MAGIC
# MAGIC Each Bronze stage selects its route. Leaving out duplicates is a Silver-style choice you make
# MAGIC here, not something preparation decided for you. This only lists files; it calls no AI function.

# COMMAND ----------

display(spark.sql(f"""
SELECT route, path, file_name, size_bytes
FROM {table}
WHERE route IN ('parse', 'excel', 'transcribe') AND skip_reason IS NULL
  AND NOT exists(flags, f -> startswith(f, 'duplicate_of:'))
ORDER BY route, path
"""))
