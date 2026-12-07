---
name: unpack-email-attachments
description: Use when a Databricks document pipeline must process emails (.eml, Outlook .msg) and their attachments, including forwarded or nested emails of either format, inline images, or S/MIME-signed and encrypted messages; when ai_query or an LLM on raw MIME loses attachments or truncates bodies; or when a landing folder mixes emails with loose files and needs one prepared-file manifest that routes each file to ai_parse_document, ai_transcribe, or Excel handling.
---

# Unpacking Emails and Attachments

## Overview

No Databricks AI function reads email, and the attachments usually hold most of the
content. Unpack each `.eml` / `.msg` **deterministically** (Python's `email` package;
`olefile` + `compressed_rtf` for `.msg`; no LLM) into a **prepared-file manifest**: one row
per file to process, including a body document per email and every attachment, recursively
through nested emails of **either format inside either format**. Each row says where the
file is, how it's related to its parent and root, and which Bronze stage handles it (`route`).

Preparation **keeps everything**. Quoted replies, signatures, inline images, and duplicate
attachments stay, marked in `flags` / `source_meta`; filtering, de-duplication, and PII
masking (`ai_mask`) are Silver decisions. `skip_reason` is set only when a file can't be
processed.

For `ai_parse_document`, `ai_transcribe`, and other AI-function syntax, use the
`databricks-ai-functions` skill if it's installed.

## When to use

- A landing folder contains `.eml` or `.msg` files, or a mix of emails and loose files.
- Emails forward other emails (`.eml` in `.eml`, `.msg` in `.msg`, `.msg` in `.eml`,
  `.eml` in `.msg`), possibly several levels deep.
- An existing pipeline sends raw MIME to `ai_query` to "get the body"; that drops
  attachments, truncates, and isn't reproducible. Replace it with this.
- Not needed when the source system already exports attachments as separate files with
  lineage.

## Core pattern

1. Read the landing folder as `binaryFile`. Skip root files whose path, `content_sha256`,
   and `preparer_version` are already in the manifest (incremental).
2. For each root file, call `unpack_email(content, file_name, root_path, out_dir,
   max_depth=5)`. It detects the type from the **content first** (magic bytes, OLE streams,
   MIME headers), falling back to the extension, so an email saved as `.dat` is still
   unpacked. An email at depth `max_depth` gets `depth_limit` and isn't expanded.
3. For each returned item whose `content` is not `None`, write the bytes to `item.row.path`:
   `<out_dir>/<root_file_id>/<file_id>/<file_name>`. One folder per file, because a nested
   email is both a file and a parent. Root rows have `content = None`: they stay where they
   are.
4. Write the rows to the manifest table, **replacing** the rows of a root that was prepared
   again: `manifest.replace_prepared_sql(table, staging)`. Don't delete every row of the root:
   later stages (Excel Markdown, audio parts, transcripts) add rows and skip reasons under it,
   and they won't rebuild them for unchanged files.
5. Flag duplicates across the **whole** manifest (`manifest.duplicate_merge_sql`): shallowest
   copy first (a loose file beats an attachment), then root path, then member path. Others
   get `duplicate_of:<file_id>`; no row is removed.
6. Bronze stages select their route:
   - `parse` → `ai_parse_document`; `excel` → Excel handling; `transcribe` → `ai_transcribe`;
   - `text` → text-like files: email bodies (plain UTF-8) and `txt`, `html`, `htm`, `rtf`,
     `json`, `xml`, `md` attachments. Convert HTML and RTF (`email_unpack.html_to_text`,
     `strip_rtf`) before using them as text;
   - `email` → containers; their content is in the child rows. `unsupported` → always has a
     `skip_reason`.

## Where the code runs

The helpers are plain Python; the example below is **Databricks notebook code** (`spark`,
`/Volumes`).

- **Genie Code:** the skill is installed at
  `/Workspace/Users/<you>/.assistant/skills/unpack-email-attachments/scripts` (or
  `/Workspace/.assistant/skills/...` when an admin installs it for the workspace). Put that
  folder on `sys.path`.
- **Claude Code, Codex** (the agent runs locally): copy `scripts/*.py` into the bundle's `src/`
  next to the job notebook (bundles upload them as files, not notebooks), declare
  `olefile==0.47` and `compressed-rtf==1.0.7` in the job's serverless environment, and run the
  job. Test the helpers locally with `uv run --with olefile==0.47 --with compressed-rtf==1.0.7`.
- Run `%pip install` in its own cell and `dbutils.library.restartPython()` in the next one;
  the restart clears everything defined before it.

## Implementation

`scripts/manifest.py` (the manifest contract), `scripts/msg_ole.py` (the `.msg` reader), and
`scripts/email_unpack.py` (the unpacker) are unit-tested, pure Python. `email_unpack` imports
the other two, so keep them **side by side and import them**; don't paste them into cells.

Cell 1:

```
%pip install -q olefile==0.47 compressed-rtf==1.0.7
```

Cell 2:

```python
dbutils.library.restartPython()
```

Cell 3 (incremental: safe to rerun):

```python
import sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/unpack-email-attachments/scripts")

import cloudpickle, manifest, msg_ole, email_unpack
for module in (manifest, msg_ole, email_unpack):  # executors don't have this folder;
    cloudpickle.register_pickle_by_value(module)  # addPyFile doesn't work on serverless

SRC = "/Volumes/<catalog>/<schema>/<volume>/<landing_folder>"
OUT_DIR = "/Volumes/<catalog>/<schema>/<volume>/prepared"
assert not (OUT_DIR == SRC or OUT_DIR.startswith(SRC + "/")), "output inside the landing folder"
table, MAX_DEPTH = "<catalog>.<schema>.prepared_files", 5
COLS = [n for n, _ in manifest.COLUMNS]
spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({manifest.TABLE_DDL}) CLUSTER BY (root_file_id)")

files = (spark.read.format("binaryFile").option("recursiveFileLookup", "true").load(SRC)
         .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content", "sha2(content, 256) AS sha"))
done = spark.sql(f"SELECT path, content_sha256 AS sha FROM {table} "
                 f"WHERE depth = 0 AND preparer_version = '{manifest.PREPARER_VERSION}'")
todo = files.join(done, ["path", "sha"], "left_anti").select("path", "content")
n = todo.count()

def unpack_partition(batches):
    import os, pandas as pd
    for pdf in batches:
        recs = []
        for path, content in zip(pdf["path"], pdf["content"]):
            for item in email_unpack.unpack_email(bytes(content), path.rsplit("/", 1)[-1], path, OUT_DIR, MAX_DEPTH):
                if item.content is not None:
                    os.makedirs(os.path.dirname(item.row.path), exist_ok=True)
                    with open(item.row.path, "wb") as f:
                        f.write(item.content)
                recs.append(item.row.to_record())
        yield pd.DataFrame.from_records(recs, columns=COLS)

if n:
    staging = f"{table}__staging"
    (todo.repartition(max(1, min(n, 64)))           # small partitions: whole emails in memory
         .mapInPandas(unpack_partition, schema=manifest.ROW_DDL)
         .selectExpr("*", "current_timestamp() AS prepared_at")
         .write.mode("overwrite").saveAsTable(staging))
    for statement in manifest.replace_prepared_sql(table, staging):  # keeps later stages' rows
        spark.sql(statement)
    spark.sql(f"DROP TABLE {staging}")
spark.sql(manifest.duplicate_merge_sql(table))      # duplicates across the whole manifest
```

Serverless environment v4 runs it; `olefile` and `compressed-rtf` are the only dependencies.

## Manifest columns

| Column | Meaning |
|---|---|
| `file_id`, `root_file_id`, `parent_file_id`, `depth`, `member_path` | Stable id and lineage. `member_path` is readable: `attachments/FW.msg/attachments/x.pdf` |
| `path`, `file_name` | Where the file is in the volume (roots stay where they are) |
| `ext`, `mime_type`, `size_bytes`, `content_sha256` | `ext` from the content, falling back to the name |
| `route` | `email`, `parse`, `excel`, `transcribe`, `text`, `unsupported` |
| `skip_reason` | From this step: `encrypted`, `unsupported_format`, `unsupported_attachment`, `over_100mb`, `depth_limit`, `parse_error`. Other preparation patterns add more (see `manifest.py`) |
| `flags` | `inline_image`, `duplicate_of:<file_id>`, `needs_transcode` (other patterns add more) |
| `source_meta` | JSON, by row: **email rows** `email_format`, `message_class` (`.msg`), `subject`, `from`, `to`, `cc`, `date`, `message_id`, `in_reply_to`, `references`, `body_source`, `attachment_count`; **body rows** `body_of`, `body_source`, `quote_start`; **attachment rows** `content_id`, `attachment_kind` (`by_reference`, `web_reference`, `ole_object`); **failed rows** `error` |
| `preparer_version`, `prepared_at` | `prepared_at` is added when the rows are written, not by `to_record()` |

Body documents (`body.txt`, `route = text`) hold a short header block, then the full
body (plain → HTML as text → RTF). `quote_start` is the **character** offset (not byte) in
`body.txt`, header included, where quoted history begins.

## Common mistakes

| Mistake | Fix |
|---|---|
| `ai_query` on raw MIME to get the body | Attachments, nested emails, and long bodies are lost. Unpack deterministically |
| Routing by file extension | Sniff content: renamed PDFs, extension-less attachments, and emails saved as `.dat` are common |
| Handling only `.eml` | Outlook `.msg` is common in financial services; both formats nest inside each other |
| `msg.walk()` to find attachments | It descends into attached emails and flattens them into the parent. Treat `message/rfc822` parts as attachments and recurse explicitly |
| Writing a nested email's children under its own path | The email is a file, so its path can't also be a folder. Use one folder per file: `<root_id>/<file_id>/<name>` |
| Expecting an embedded `.msg` to be a byte range | It's a storage inside the parent's compound file. Export it (`msg_ole.export_embedded(att)`) to get a standalone `.msg` |
| Appending on every run, or deleting every row of a re-prepared root | Appending duplicates rows; deleting all of them loses what later stages added. Skip unchanged roots, `replace_prepared_sql`, then re-flag duplicates |
| Writing the output folder inside the landing folder | A recursive read picks the extracted files up again |
| Dropping inline images or duplicates in preparation | Keep the rows and flag them; Silver decides |
| Deleting quoted reply history | Keep it; record `quote_start` so Silver can split it |
| Failing the batch on one bad email | Record `parse_error` / `encrypted` on that file's row and continue |
| Choosing the canonical duplicate by output path | Output paths contain hashes; order by depth, root path, member path |
| Importing the helpers in a UDF without `register_pickle_by_value` | Executors raise `ModuleNotFoundError`; `addPyFile` doesn't work on serverless. Register all three modules |

## Notes

- Only permissively licensed packages are used. Not covered without a copyleft package: HTML
  stored only inside the RTF body comes out as plain text, and calendar or contact items are
  read as plain messages (`message_class` says which). `extract-msg` (GPL-3.0) covers those; if
  the project needs them, adopting it is the customer's choice and license review.
- Signed (S/MIME) messages are unpacked; the signature (`smime.p7s`) is kept as an attachment
  row with `unsupported_format`. Encrypted ones can't be read without the key; they're kept
  with `skip_reason = encrypted`.
- Attachments stored as links or OLE objects have no bytes; they're kept as
  `unsupported_attachment` rows. TNEF `winmail.dat` and archives (zip) are `unsupported`
  (`unsupported_format`) for now.

## Reference implementation

`email-unpack-attachments/` in the source repo (advance-document-processing): the serverless
bundle job (`bundle/src/01_unpack_emails.py`), an illustration notebook, a synthetic sample
set covering every case above, and the expected manifest the tests check against.
