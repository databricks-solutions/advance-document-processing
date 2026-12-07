# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Audio: prepare for `ai_transcribe`, transcribe, stitch
# MAGIC
# MAGIC Reads every `route = 'transcribe'` row of the prepared-file manifest (loose audio and audio extracted
# MAGIC from emails) and:
# MAGIC
# MAGIC 1. **Prepares** each file on the executors: reads the headers (`tinytag`), then transcribes it as is,
# MAGIC    rewrites uncompressed AIFF as WAV, or **splits** WAV under the 1-hour / 512 MB limit. Formats
# MAGIC    `ai_transcribe` rejects and compressed audio over 1 hour / 512 MB are recorded as gaps on the manifest
# MAGIC    (`skip_reason`), not sent. Parts and conversions become manifest children; decisions go to
# MAGIC    `audio_files`.
# MAGIC 2. **Transcribes** each file or part with `ai_transcribe` (speaker diarization is always on).
# MAGIC 3. **Stitches** parts back together on the original file's timeline: `audio_transcripts` (one row per
# MAGIC    file, speaker turns as text) and `audio_segments` (one row per segment). With several parts, speakers
# MAGIC    are labelled per part (`p2:1`) and flagged, since ids are consistent only within one call.
# MAGIC 4. Adds each transcript to the manifest as a `route = 'text'` document, for the Silver steps.
# MAGIC
# MAGIC `ai_transcribe` is Beta (enable **AI Transcribe** under Previews), tuned for English and Spanish,
# MAGIC and billed under AI Functions. Serverless environment v4.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("prepared_subdir", "prepared")
dbutils.widgets.text("manifest_table", "prepared_files")
dbutils.widgets.text("files_table", "audio_files")
dbutils.widgets.text("transcripts_table", "audio_transcripts")
dbutils.widgets.text("segments_table", "audio_segments")
dbutils.widgets.text("max_part_seconds", "3540")

catalog, schema, volume = (dbutils.widgets.get(k) for k in ("catalog", "schema", "volume"))
fq = lambda name: f"{catalog}.{schema}.{dbutils.widgets.get(name)}"  # noqa: E731
manifest_table, files_table = fq("manifest_table"), fq("files_table")
transcripts_table, segments_table = fq("transcripts_table"), fq("segments_table")
out_dir = f"/Volumes/{catalog}/{schema}/{volume}/{dbutils.widgets.get('prepared_subdir').strip('/')}"
max_part_seconds = float(dbutils.widgets.get("max_part_seconds"))
staging, raw = f"{files_table}__staging", f"{files_table}__transcribe_raw"
print(f"manifest={manifest_table} max_part_seconds={max_part_seconds}")

# COMMAND ----------

import json

import cloudpickle

import audio_prep
import audio_transcript
import manifest

for m in (manifest, audio_prep, audio_transcript):
    cloudpickle.register_pickle_by_value(m)  # executors don't have this folder; addPyFile doesn't work on serverless

spark.sql(f"CREATE TABLE IF NOT EXISTS {manifest_table} ({manifest.TABLE_DDL}) CLUSTER BY (root_file_id)")
spark.sql(f"CREATE TABLE IF NOT EXISTS {files_table} ({audio_prep.PLAN_DDL}, processed_at TIMESTAMP) CLUSTER BY (file_id)")
spark.sql(f"CREATE TABLE IF NOT EXISTS {transcripts_table} ({audio_transcript.TRANSCRIPT_DDL}, processed_at TIMESTAMP) CLUSTER BY (file_id)")
spark.sql(f"CREATE TABLE IF NOT EXISTS {segments_table} ({audio_transcript.SEGMENT_DDL}) CLUSTER BY (file_id)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Audio files to process
# MAGIC Original files only (parts and transcodes this job wrote carry `part_of`), new or changed.

# COMMAND ----------

# Done = prepared by this processor version for this content, and either transcribed or not sent.
# A file prepared but not transcribed (ai_transcribe failed, preview off) is picked up again.
# Duplicates (duplicate_of: in flags) aren't transcribed again: their canonical copy is.
NOT_SENT_SQL = ", ".join(f"'{a}'" for a in audio_prep.NOT_SENT)
todo = spark.sql(f"""
SELECT a.file_id, a.root_file_id, a.depth, a.member_path, a.path, a.file_name, a.ext, a.size_bytes,
       a.content_sha256, r.path AS root_path
FROM {manifest_table} a
JOIN {manifest_table} r ON r.root_file_id = a.root_file_id AND r.depth = 0
LEFT JOIN (SELECT file_id, content_sha256, action FROM {files_table}
           WHERE processor_version = '{audio_prep.PROCESSOR_VERSION}') f
       ON f.file_id = a.file_id AND f.content_sha256 = a.content_sha256
LEFT JOIN (SELECT DISTINCT file_id FROM {transcripts_table}) t ON t.file_id = a.file_id
-- skip_reason on transcribe rows comes only from this job: reconsider them under a new version
WHERE a.route = 'transcribe' AND (a.skip_reason IS NULL OR f.file_id IS NULL)
  AND get_json_object(a.source_meta, '$.part_of') IS NULL
  AND NOT exists(coalesce(a.flags, array()), x -> startswith(x, 'duplicate_of:'))
  AND NOT (f.file_id IS NOT NULL AND (f.action IN ({NOT_SENT_SQL}) OR t.file_id IS NOT NULL))
""")
todo_rows = todo.collect()
ids_sql = ", ".join(f"'{r['file_id']}'" for r in todo_rows) or "''"
print(f"{len(todo_rows)} audio files to process")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Prepare on the executors

# COMMAND ----------

OUT_DIR, MAX_PART = out_dir, max_part_seconds


def prepare_partition(batches):
    import json
    import os

    import pandas as pd

    for pdf in batches:
        out = []
        for rec in pdf.to_dict("records"):
            data = bytes(rec.pop("content"))
            plan = audio_prep.prepare_audio(rec, data, rec["root_path"], OUT_DIR, MAX_PART)
            out.append({"kind": "plan", "payload": json.dumps(audio_prep.plan_record(rec, plan), default=str)})
            for row, blob in plan.children:
                os.makedirs(os.path.dirname(row.path), exist_ok=True)
                with open(row.path, "wb") as f:
                    f.write(blob)
                out.append({"kind": "manifest", "payload": json.dumps(row.to_record(), default=str)})
        yield pd.DataFrame(out, columns=["kind", "payload"])


if todo_rows:
    content = (spark.read.format("binaryFile").load(sorted({r["path"] for r in todo_rows}))
               .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content"))
    (todo.join(content, "path").repartition(max(1, min(len(todo_rows), 64)))
         .mapInPandas(prepare_partition, schema="kind STRING, payload STRING")
         .write.mode("overwrite").saveAsTable(staging))

    spark.sql(f"DELETE FROM {files_table} WHERE file_id IN ({ids_sql})")
    # A re-prepared file's old transcript no longer matches it; if transcription fails below,
    # no transcript is left, so the next run picks the file up again.
    spark.sql(f"DELETE FROM {transcripts_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"DELETE FROM {segments_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"""INSERT INTO {files_table} SELECT p.*, current_timestamp()
      FROM (SELECT from_json(payload, '{audio_prep.PLAN_DDL}') AS p FROM {staging} WHERE kind = 'plan')""")
    spark.sql(f"""DELETE FROM {manifest_table} WHERE parent_file_id IN ({ids_sql})
                  AND get_json_object(source_meta, '$.part_of') IS NOT NULL""")
    spark.sql(f"""INSERT INTO {manifest_table} SELECT m.*, current_timestamp()
      FROM (SELECT from_json(payload, '{manifest.ROW_DDL}') AS m FROM {staging} WHERE kind = 'manifest')""")
    # The decision goes onto the file's manifest row: audio that isn't sent (unreadable, too short,
    # a format or length gap) gets its skip reason and error; audio that is sent gets them cleared
    # (a newer processor version can change the decision).
    skip_case = " ".join(f"WHEN '{a}' THEN '{r}'" for a, r in audio_prep.NOT_SENT.items())
    meta = "map_filter(coalesce(from_json(t.source_meta, 'MAP<STRING, STRING>'), map()), (k, v) -> k <> 'error')"
    spark.sql(f"""MERGE INTO {manifest_table} t
      USING (SELECT file_id, error, action FROM {files_table} WHERE file_id IN ({ids_sql})) s
      ON t.file_id = s.file_id
      WHEN MATCHED THEN UPDATE SET
        skip_reason = CASE s.action {skip_case} ELSE NULL END,
        source_meta = to_json(CASE WHEN s.action IN ({NOT_SENT_SQL})
                                   THEN map_concat({meta}, map('error', s.error)) ELSE {meta} END)""")
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Transcribe each file or part
# MAGIC Materialized once: `ai_transcribe` is billed per call, so the results are never recomputed.

# COMMAND ----------

transcribed = False
if todo_rows:
    targets = spark.sql(f"""
      SELECT f.file_id, p.part_index, p.offset_s, p.path
      FROM {files_table} f LATERAL VIEW explode(f.parts) AS p
      WHERE f.file_id IN ({ids_sql}) AND f.action NOT IN ({NOT_SENT_SQL})""")
    target_paths = sorted({r["path"] for r in targets.select("path").collect()})
    if target_paths:
        audio = (spark.read.format("binaryFile").load(target_paths)
                 .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content"))
        (targets.join(audio, "path")
                .selectExpr("file_id", "part_index", "offset_s", "to_json(ai_transcribe(content)) AS result")
                .write.mode("overwrite").saveAsTable(raw))
        transcribed = True

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3–4. Stitch parts, write transcripts and segments, add transcript documents to the manifest

# COMMAND ----------


def stitch_group(pdf):
    import json
    import os

    import pandas as pd

    first = pdf.iloc[0].to_dict()
    parts = [{"part_index": int(r["part_index"]), "offset_s": float(r["offset_s"]), "result": r["result"]}
             for r in pdf.to_dict("records")]
    t, segs = audio_transcript.stitch(first["file_id"], parts, duration_s=float(first["duration_s"]),
                                      root_file_id=first["root_file_id"], path=first["path"])
    out = [{"kind": "transcript", "payload": json.dumps(t)}]
    out += [{"kind": "segment", "payload": json.dumps(s)} for s in segs]
    if t["text"]:
        doc = audio_transcript.transcript_document(t, first["file_name"]).encode("utf-8")
        member = f"{first['member_path']}/transcript.txt" if first["member_path"] else "transcript.txt"
        fid = manifest.make_file_id(first["root_path"], member)
        path = f"{OUT_DIR.rstrip('/')}/{first['root_file_id']}/{fid}/transcript.txt"
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(doc)
        row = manifest.ManifestRow(
            file_id=fid, root_file_id=first["root_file_id"], parent_file_id=first["file_id"],
            depth=int(first["depth"]) + 1, member_path=member, path=path, file_name="transcript.txt", ext="txt",
            mime_type="text/plain", size_bytes=len(doc), route=manifest.ROUTE_TEXT,
            content_sha256=manifest.sha256(doc),
            source_meta={"transcript_of": first["file_id"], "n_parts": t["n_parts"], "speakers": t["speakers"],
                         "flags": t["flags"]})
        out.append({"kind": "manifest", "payload": json.dumps(row.to_record(), default=str)})
    return pd.DataFrame(out, columns=["kind", "payload"])


if transcribed:
    grouped = spark.sql(f"""
      SELECT x.file_id, x.part_index, x.offset_s, x.result, f.duration_s, f.root_file_id, f.path,
             a.member_path, a.depth, a.file_name, r.path AS root_path
      FROM {raw} x
      JOIN {files_table} f ON f.file_id = x.file_id
      JOIN {manifest_table} a ON a.file_id = x.file_id
      JOIN {manifest_table} r ON r.root_file_id = a.root_file_id AND r.depth = 0""")
    (grouped.groupBy("file_id").applyInPandas(stitch_group, schema="kind STRING, payload STRING")
            .write.mode("overwrite").saveAsTable(staging))

    spark.sql(f"DELETE FROM {transcripts_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"""INSERT INTO {transcripts_table} SELECT t.*, current_timestamp()
      FROM (SELECT from_json(payload, '{audio_transcript.TRANSCRIPT_DDL}') AS t FROM {staging} WHERE kind = 'transcript')""")
    spark.sql(f"DELETE FROM {segments_table} WHERE file_id IN ({ids_sql})")
    spark.sql(f"""INSERT INTO {segments_table} SELECT s.*
      FROM (SELECT from_json(payload, '{audio_transcript.SEGMENT_DDL}') AS s FROM {staging} WHERE kind = 'segment')""")
    spark.sql(f"""DELETE FROM {manifest_table} WHERE parent_file_id IN ({ids_sql})
                  AND get_json_object(source_meta, '$.transcript_of') IS NOT NULL""")
    spark.sql(f"""INSERT INTO {manifest_table} SELECT m.*, current_timestamp()
      FROM (SELECT from_json(payload, '{manifest.ROW_DDL}') AS m FROM {staging} WHERE kind = 'manifest')""")
    spark.sql(manifest.duplicate_merge_sql(manifest_table))
    spark.sql(f"DROP TABLE IF EXISTS {staging}")
    spark.sql(f"DROP TABLE IF EXISTS {raw}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

display(spark.sql(f"""
SELECT f.action, count(*) AS files, round(sum(f.duration_s), 1) AS seconds,
       count_if(size(t.errors) > 0) AS with_errors,
       count_if(array_contains(t.flags, '{audio_transcript.FLAG_SPEAKERS_NOT_ALIGNED}')) AS split_speaker_flags
FROM {files_table} f LEFT JOIN {transcripts_table} t USING (file_id)
GROUP BY ALL ORDER BY 1"""))

summary = {
    "processed_files": len(todo_rows),
    "by_action": {r["action"]: r["n"] for r in spark.sql(
        f"SELECT action, count(*) AS n FROM {files_table} WHERE file_id IN ({ids_sql}) GROUP BY action").collect()},
    "transcripts": spark.table(transcripts_table).count(),
    "segments": spark.table(segments_table).count(),
    "transcribe_errors": [r.asDict() for r in spark.sql(
        f"SELECT file_id, errors FROM {transcripts_table} WHERE size(errors) > 0").collect()],
}
print(json.dumps(summary, indent=2, default=str))
dbutils.notebook.exit(json.dumps(summary, default=str))
