---
name: unpack-email-attachments
description: Use when a document pipeline has to process emails (.eml or Outlook .msg) or their attachments, when emails contain nested emails or forwarded messages with attachments, when attachments are being lost because an LLM or ai_query extracts only the email body, or when files of many types must be routed to ai_parse_document, ai_transcribe, or Excel handling from one landing folder.
---

# Unpacking Emails and Attachments

## Overview

No Databricks AI function reads email, and the attachments usually hold most of the
content. Unpack each `.eml` / `.msg` **deterministically** (Python's `email` package;
`olefile` + `compressed_rtf` for `.msg`; no LLM) into a **prepared-file manifest**: one row per file to process,
including a body document per email and every attachment, recursively through nested
emails of **either format inside either format**. Each row says where the file is, how
it's related to its parent and root, and which Bronze stage handles it (`route`).

Preparation **keeps everything**. Quoted replies, signatures, inline images, and duplicate
attachments stay, marked in `flags` / `source_meta`; filtering, de-duplication, and PII
masking (`ai_mask`) are Silver decisions. `skip_reason` is set only when a file can't be
processed.

For `ai_parse_document`, `ai_transcribe`, and other AI-function syntax, use the
`databricks-ai-functions` skill.

## When to use

- A landing folder contains `.eml` or `.msg` files, or a mix of emails and loose files.
- Emails forward other emails (`.eml` in `.eml`, `.msg` in `.msg`, `.msg` in `.eml`,
  `.eml` in `.msg`), possibly several levels deep.
- An existing pipeline sends raw MIME to `ai_query` to "get the body"; that drops
  attachments, truncates, and isn't reproducible. Replace it with this.
- Not needed when the source system already exports attachments as separate files with
  lineage.

## Core pattern

1. Read the landing folder as `binaryFile`. Skip root files whose `content_sha256` and
   `preparer_version` are already in the manifest (incremental).
2. For each root file, call `unpack_email(content, file_name, root_path, out_dir)`. It
   detects the type from the **content** (magic bytes, OLE streams, MIME headers), not
   the extension, so an email saved as `.dat` is still unpacked.
3. Write each returned item's bytes to `item.row.path`:
   `<out_dir>/<root_file_id>/<file_id>/<file_name>`. One folder per file, because a
   nested email is both a file and a parent.
4. Write the rows to the manifest table. Replace all rows of a root that was prepared
   again.
5. Flag duplicates across the **whole** manifest: shallowest copy first (a loose file
   beats an attachment), then root path, then member path. Others get
   `duplicate_of:<file_id>`; no row is removed.
6. Bronze stages select their route: `parse` → `ai_parse_document`, `excel` → Excel
   handling, `transcribe` → `ai_transcribe`, `text` → already text (email bodies).

## Implementation

`scripts/manifest.py` (the manifest contract), `scripts/msg_ole.py` (the `.msg` reader), and
`scripts/email_unpack.py` (the unpacker) are unit-tested, pure Python. `email_unpack` imports
the other two, so keep them **side by side as workspace files and import them**; don't paste
them into cells.

```python
%pip install -q olefile==0.47 compressed-rtf==1.0.7   # own cell; then dbutils.library.restartPython()

import sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/unpack-email-attachments/scripts")
# or the folder you copied the three files into, next to your notebook

import cloudpickle, manifest, msg_ole, email_unpack
for module in (manifest, msg_ole, email_unpack):  # executors don't have this folder;
    cloudpickle.register_pickle_by_value(module)  # addPyFile doesn't work on serverless

table = "<catalog>.<schema>.prepared_files"
spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({manifest.TABLE_DDL}) CLUSTER BY (root_file_id)")
COLS, OUT_DIR = [n for n, _ in manifest.COLUMNS], "/Volumes/<catalog>/<schema>/<volume>/prepared"

def unpack_partition(batches):
    import os, pandas as pd
    for pdf in batches:
        recs = []
        for path, content in zip(pdf["path"], pdf["content"]):
            for item in email_unpack.unpack_email(bytes(content), path.rsplit("/", 1)[-1], path, OUT_DIR):
                if item.content is not None:
                    os.makedirs(os.path.dirname(item.row.path), exist_ok=True)
                    with open(item.row.path, "wb") as f:
                        f.write(item.content)
                recs.append(item.row.to_record())
        yield pd.DataFrame.from_records(recs, columns=COLS)

files = (spark.read.format("binaryFile").option("recursiveFileLookup", "true")
         .load("/Volumes/<catalog>/<schema>/<volume>/<landing_folder>")
         .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "content"))
(files.repartition(64).mapInPandas(unpack_partition, schema=manifest.ROW_DDL)
      .selectExpr("*", "current_timestamp() AS prepared_at")
      .write.mode("append").saveAsTable(table))
```

The output folder must not be inside the landing folder. For production (incremental
runs, replacing reprocessed roots, the duplicate `MERGE`), use the job notebook in the
reference implementation below rather than this minimal version.

Serverless environment v4 runs it; `olefile` and `compressed-rtf` are the only dependencies to install.

## Manifest columns

| Column | Meaning |
|---|---|
| `file_id`, `root_file_id`, `parent_file_id`, `depth`, `member_path` | Stable id and lineage. `member_path` is readable: `attachments/FW.msg/attachments/x.pdf` |
| `path` | Where the file is in the volume (roots stay where they are) |
| `ext`, `mime_type`, `size_bytes`, `content_sha256` | `ext` from the content, falling back to the name |
| `route` | `email`, `parse`, `excel`, `transcribe`, `text`, `unsupported` |
| `skip_reason` | `encrypted`, `unsupported_format`, `unsupported_attachment`, `over_100mb`, `depth_limit`, `parse_error` |
| `flags` | `inline_image`, `duplicate_of:<file_id>`, `needs_transcode` |
| `source_meta` | JSON: email headers (format, subject, from, to, cc, date, ids), `body_source`, `quote_start` |

Body documents (`body.txt`, `route = text`) hold a short header block, then the full
body (plain → HTML as text → RTF). `quote_start` is where quoted history begins in it.

## Common mistakes

| Mistake | Fix |
|---|---|
| `ai_query` on raw MIME to get the body | Attachments, nested emails, and long bodies are lost. Unpack deterministically |
| Routing by file extension | Sniff content: renamed PDFs, extension-less attachments, and emails saved as `.dat` are common |
| Handling only `.eml` | Outlook `.msg` is common in financial services; both formats nest inside each other |
| `msg.walk()` to find attachments | It descends into attached emails and flattens them into the parent. Treat `message/rfc822` parts as attachments and recurse explicitly |
| Writing a nested email's children under its own path | The email is a file, so its path can't also be a folder. Use one folder per file: `<root_id>/<file_id>/<name>` |
| Expecting an embedded `.msg` to be a byte range | It's a storage inside the parent's compound file. Export it (`msg_ole.export_embedded`) to get a standalone `.msg` |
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
- Attachments stored as links or OLE objects have no bytes; they're kept as
  `unsupported_attachment` rows.
- Encrypted (S/MIME) emails can't be read without the key; they're kept with
  `skip_reason = encrypted`. TNEF `winmail.dat` and archives are `unsupported` for now.

## Reference implementation

`email-unpack-attachments/` in the advance-document-processing repo: the serverless
bundle job (`bundle/src/01_unpack_emails.py`), an illustration notebook, a synthetic
sample set covering every case above, and the expected manifest the tests check against.
