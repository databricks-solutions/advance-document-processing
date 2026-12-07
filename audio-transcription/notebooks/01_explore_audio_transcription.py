# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Explore audio transcription
# MAGIC
# MAGIC An illustration of the audio pattern: how each file is prepared for `ai_transcribe` (as is, converted,
# MAGIC split, or recorded as a gap), what the stitched transcripts and segments look like, and how transcripts
# MAGIC join the manifest.
# MAGIC
# MAGIC - **Production** is the bundle job (`bundle/`); this notebook writes nothing.
# MAGIC - It imports the job's helpers from `../bundle/src`, so open it from a Git folder or the deployed bundle.
# MAGIC - Run the preparation job and the audio job once first (README, Quickstart).
# MAGIC - **No `ai_transcribe` calls:** it reads what the job stored. (Section 2 shows the call, commented out.)
# MAGIC
# MAGIC Serverless environment v4 or later (set it in the notebook's Environment panel).

# COMMAND ----------

# MAGIC %pip install -q tinytag==2.3.2

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_genai")
dbutils.widgets.text("schema", "unstructured_preparation")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("source_subdir", "audio_samples")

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

from audio_prep import plan_boundaries, probe

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Prepare: as is, convert, split, or record a gap
# MAGIC
# MAGIC `ai_transcribe` takes MP3, WAV, FLAC, Opus, and M4A, up to 1 hour and 512 MB per call. Every file's
# MAGIC headers are read (`tinytag`; nothing is decoded), then:
# MAGIC - **direct**: a supported format within the limits;
# MAGIC - **transcode**: uncompressed AIFF is rewritten as WAV (same samples, no codec);
# MAGIC - **split**: WAV longer than `max_part_seconds` (default 59 minutes) becomes equal WAV parts with offsets;
# MAGIC - **over_limit** / **unsupported_format**: compressed audio over 1 hour or 512 MB, or a format `ai_transcribe`
# MAGIC   rejects (WMA, AMR, ...). Both need an audio codec library, so they're recorded as gaps (README);
# MAGIC - **too_short** / **error**: under 0.5 s, or unreadable headers. None of these four are sent.

# COMMAND ----------

rows = []
for name in sorted(os.listdir(source)):
    with open(f"{source}/{name}", "rb") as f:
        data = f.read()
    try:
        info = probe(data)
        rows.append({"file": name, "codec": info.codec, "seconds": round(info.duration_s, 1),
                     "sample_rate": info.sample_rate, "channels": info.channels})
    except Exception as e:  # illustration: show the undecodable sample instead of failing the cell
        rows.append({"file": name, "codec": f"unreadable: {type(e).__name__}"})
display(pd.DataFrame(rows))

# COMMAND ----------

# MAGIC %md
# MAGIC How a long recording would be split (pure arithmetic, nothing decoded): 2 h 10 min with the default
# MAGIC 59-minute limit gives three equal parts.

# COMMAND ----------

display(pd.DataFrame([{"part": i + 1, "offset_min": round(o / 60, 1), "length_min": round(n / 60, 1)}
                      for i, (o, n) in enumerate(plan_boundaries(130 * 60, 3540))]))

# COMMAND ----------

# MAGIC %md
# MAGIC What the job decided, in `audio_files`. The job ran with `max_part_seconds = 60`, so the 83-second
# MAGIC follow-up call was split into two parts as WAV; its MP3 copy fits one call and was sent as is:

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(path, '[^/]+$', 0) AS file, ext, codec, round(duration_s, 1) AS seconds, action,
       transform(parts, p -> named_struct('part', p.part_index + 1, 'offset_s', round(p.offset_s, 1),
                                          'length_s', round(p.duration_s, 1))) AS parts,
       error
FROM {S}.audio_files ORDER BY file"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Transcribe
# MAGIC
# MAGIC One call per file or part. The job stores each result once (`ai_transcribe` is billed per call). This
# MAGIC is the call, for one file; uncomment to run it (it costs a call):

# COMMAND ----------

# display(spark.sql(f"""
#   SELECT ai_transcribe(content) AS t
#   FROM read_files('{source}/04_voicemail_en.wav', format => 'binaryFile')"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Stitched transcripts and segments
# MAGIC
# MAGIC `audio_transcripts`: one row per file, speaker turns as text. Split files are joined in order;
# MAGIC because speaker ids are consistent only within one call, their speakers are labelled per part
# MAGIC (`p2:1` is speaker 1 of part 2) and the transcript is flagged.

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(path, '[^/]+$', 0) AS file, round(duration_s, 1) AS seconds, n_parts, n_segments,
       speakers, flags, errors, text
FROM {S}.audio_transcripts ORDER BY file"""))

# COMMAND ----------

# MAGIC %md
# MAGIC `audio_segments`: every segment on the **original file's timeline**. Around the cut between the two parts
# MAGIC of the follow-up call (WAV), times continue past 41 s and no words are lost:

# COMMAND ----------

display(spark.sql(f"""
SELECT s.part_index + 1 AS part, s.speaker, s.start_s, s.end_s, s.text
FROM {S}.audio_segments s JOIN {S}.audio_files f USING (file_id)
WHERE f.path LIKE '%08_long_followup_call_en.wav' AND s.start_s BETWEEN 30 AND 55
ORDER BY s.start_s"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transcripts join the manifest as text
# MAGIC
# MAGIC Each transcript is a `route = 'text'` child of its audio file, next to email bodies and Excel Markdown,
# MAGIC so the Silver steps (classify, extract, `ai_mask`) read one place for all text. Audio extracted from an
# MAGIC email keeps its lineage back to the email:

# COMMAND ----------

display(spark.sql(f"""
SELECT regexp_extract(root.path, '[^/]+$', 0) AS landing_file, t.member_path AS transcript, t.flags,
       get_json_object(t.source_meta, '$.speakers') AS speakers
FROM {S}.prepared_files t
JOIN {S}.prepared_files root ON root.root_file_id = t.root_file_id AND root.depth = 0
WHERE get_json_object(t.source_meta, '$.transcript_of') IS NOT NULL
ORDER BY landing_file"""))
