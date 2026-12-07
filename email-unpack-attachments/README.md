# Email Unpacking (Preparation)

A preparation step that turns a folder of emails into one uniform list of files to
process. No Databricks AI function reads email, and in most email-heavy pipelines
(claims, loan files, KYC, correspondence) the attachments hold most of the content.
This pattern unpacks `.eml` and Outlook `.msg` files, recursively, into a **prepared-file
manifest** that the Bronze layer reads: every attachment becomes a file routed to
`ai_parse_document`, the Excel pattern, `ai_transcribe`, or text handling.

- **Both formats, nested either way:** `.eml` in `.eml`, `.msg` in `.msg`, `.msg` attached
  to an `.eml`, and `.eml` attached to a `.msg`, to any depth (default limit 5).
- **Deterministic:** Python's `email` package; `.msg` files are read with `olefile` and
  `compressed_rtf` (both permissively licensed). No LLM reads the raw MIME,
  so attachments aren't lost and reruns give the same result.
- **Keeps everything:** quoted replies, signatures, inline images, and duplicate attachments
  all stay, marked with `flags` or `source_meta`. Filtering, de-duplication, and PII masking
  (`ai_mask`) belong in Silver.
- **Routes by content, not extension:** a PDF named `.txt`, or an email saved as `.dat`, is
  still routed correctly.
- **Incremental:** a file is unpacked again only when its content or the preparer version
  changes.

The same logic ships as:

- **Bundle** under `bundle/`: a serverless job that unpacks a volume folder and maintains
  the manifest table (production).
- **Notebook** under `notebooks/`: an illustration that unpacks one email interactively and
  explores the manifest.
- **Skill** [`skills/unpack-email-attachments`](../skills/unpack-email-attachments/SKILL.md):
  the same helpers, for Claude Code, Codex, or Genie Code building this step into another
  pipeline (install: [Agent skills](../README.md#agent-skills)).

## Architecture

```mermaid
flowchart LR
    L["Landing volume<br/>.eml · .msg · loose files"]
    U["Unpack job<br/>serverless, env v4"]
    P["prepared/&lt;root_id&gt;/&lt;file_id&gt;/&lt;name&gt;<br/>bodies + attachments"]
    M["prepared_files<br/>manifest table"]
    B1["ai_parse_document<br/>route = parse"]
    B2["Excel pattern<br/>route = excel"]
    B3["ai_transcribe<br/>route = transcribe"]
    B4["text<br/>route = text"]

    L --> U
    U --> P
    U --> M
    M --> B1 & B2 & B3 & B4
```

## The manifest

One row per file to process, in `<catalog>.<schema>.prepared_files`. Every preparation
pattern writes this shape.

| Column | Meaning |
|---|---|
| `file_id` | Stable id: hash of the root file's path and the member path |
| `root_file_id`, `parent_file_id`, `depth` | Lineage: the landing file, the direct container (null for roots), and the nesting level |
| `member_path` | Readable path inside the root, e.g. `attachments/Subro sent.msg/attachments/demand.pdf` |
| `path` | Where the file is in the volume. Roots stay put; extracted files go to `prepared/<root_file_id>/<file_id>/<file_name>` |
| `file_name`, `ext`, `mime_type`, `size_bytes` | `ext` comes from the content (magic bytes), falling back to the name |
| `route` | `email` (unpacked container), `parse`, `excel`, `transcribe`, `text`, `unsupported` |
| `skip_reason` | Only when a file can't be processed: `encrypted`, `unsupported_format`, `unsupported_attachment`, `over_100mb`, `depth_limit`, `parse_error` |
| `flags` | Markers for later layers: `inline_image`, `duplicate_of:<file_id>`, `needs_transcode` |
| `content_sha256` | For incremental runs and duplicate detection |
| `source_meta` | JSON string. Emails: format, subject, from, to, cc, date, message id, in-reply-to, references, body source, attachment count. Body documents: `body_source` and `quote_start` |
| `prepared_at`, `preparer_version` | When and by which version |

Each email also gets a **body document** (`body.txt`, `route = text`): a short header
block (From, To, Cc, Date, Subject) followed by the full body. The body is chosen in the
order plain text, HTML (converted to text), RTF. `quote_start` is the character offset
where quoted reply or forward history begins, so Silver can separate it without the
preparation step deleting anything.

**Duplicates:** when the same content appears more than once, the shallowest copy is
canonical (a loose file beats an attachment), then the first by root path and member path.
The others keep their rows and get `duplicate_of:<canonical file_id>`.

Query it from Bronze, for example:

```sql
SELECT path, file_name FROM fins_genai.unstructured_preparation.prepared_files
WHERE route = 'parse' AND skip_reason IS NULL
  AND NOT exists(flags, f -> startswith(f, 'duplicate_of:'))
```

## Quickstart

Defaults: catalog `fins_genai`, schema `unstructured_preparation`, volume `landing`,
source folder `email_samples/`, output folder `prepared/`.

```bash
# 1. Upload the sample set (sample_data/landing) to the landing volume
P=<your-profile>
databricks fs mkdirs dbfs:/Volumes/fins_genai/unstructured_preparation/landing/email_samples --profile $P
databricks fs cp -r email-unpack-attachments/sample_data/landing \
    dbfs:/Volumes/fins_genai/unstructured_preparation/landing/email_samples --profile $P

# 2. Deploy and run
cd email-unpack-attachments/bundle
databricks bundle deploy -t dev --profile $P
databricks bundle run email_unpack_attachments -t dev --profile $P

# 3. Check the table against the expected manifest
cd ../..
uv run python email-unpack-attachments/scripts/check_workspace_manifest.py --profile $P \
    --warehouse <warehouse-id> --table fins_genai.unstructured_preparation.prepared_files \
    --root /Volumes/fins_genai/unstructured_preparation/landing/email_samples
```

Override the defaults with `--var`, e.g. `--var source_subdir=claims_inbox`. The output
folder must not be inside the source folder, or extracted files would be read again.

## Sample set

`sample_data/landing/` holds one synthetic auto claim (`CLM-2026-05101`, invented people
and values) as 16 files that cover every case:

| File | Case |
|---|---|
| `01` / `02` | The same email as `.eml` and `.msg`: plain body; PDF, Excel, audio, photo attachments |
| `03`–`06` | All four nesting combinations |
| `07` | Three levels across formats: `.msg` → `.msg` → `.eml` → PDF |
| `08`–`10` | HTML-only body, RTF-only body, inline signature images |
| `11` | Reply with quoted history and `In-Reply-To` |
| `12` + `documents/police_report.pdf` | An attachment identical to a loose file (duplicate) |
| `13` | S/MIME encrypted (kept, skipped with a reason) |
| `14` | Non-ASCII name, missing name, repeated name, an `.eml` disguised as `.dat` |
| `15` | Spanish body in ISO-8859-1 |

`sample_data/expected_manifest.json` lists the 66 expected rows. They were written by hand
for each case when the samples were made, so the tests don't just compare the unpacker
with itself.

## Tests

```bash
uv run pytest email-unpack-attachments/tests skills/tests -q
```

- `test_manifest.py`: ids, content sniffing, routes, safe names, duplicate rule.
- `test_email_unpack.py`: both parsers, body selection, RTF fallback, all four nesting
  combinations, inline images, depth limit, encrypted, signed, and corrupt files, link
  attachments, calendar items. `.eml` inputs are
  built in the test; `.msg` inputs are small files in `tests/fixtures/`.
- `test_msg_ole.py`: the compound-file writer round-trips (including files over 7 MB),
  property reading, and exporting embedded messages.
- `test_sample_data.py`: the unpacker over the whole sample set equals the expected
  manifest.

## Limits and gotchas

| Topic | Detail |
|---|---|
| Encrypted email | S/MIME-encrypted messages are kept with `skip_reason = encrypted`; they can't be read without the key. Signed messages are unpacked, and the signature (`smime.p7s`) is kept as an attachment |
| TNEF `winmail.dat` | Routed as `unsupported` for now |
| Zip and other archives | Routed as `unsupported`; not unpacked in this version |
| RTF-only `.msg` bodies | The compressed RTF is decompressed and stripped to plain text |
| Dates | `.msg` dates are returned in UTC; `.eml` dates keep the offset in their `Date` header |
| Nested emails on disk | A nested email is both a file and a parent, so each extracted file gets its own folder (`<root_id>/<file_id>/<name>`); writing children under the email's own path fails |
| Serverless imports | The helper modules are registered with `cloudpickle.register_pickle_by_value` so the executors can unpickle the `mapInPandas` function (`addPyFile` doesn't work on serverless) |
| Deleted landing files | Rows for files removed from the landing folder aren't removed yet |

## Notes

- **Sample data is synthetic**, and the code that generated it isn't part of this repo.
- Third-party libraries: `olefile` (BSD) and `compressed-rtf` (MIT), installed by the job
  environment. `msg_ole.py` holds the `.msg` property reader and a small compound-file writer
  (standard library) that exports embedded messages.

## Limits without copyleft packages, and the OSS alternative

This pattern uses only permissively licensed packages. What a GPL package would add:

| What a `.msg` can hold | Here | With `extract-msg` (GPL-3.0) |
|---|---|---|
| Headers, recipients, plain / HTML / RTF body, by-value attachments, embedded `.msg` (exported as a standalone `.msg`), signed (S/MIME) messages | Yes | Yes |
| HTML body stored only inside the RTF (`\\fromhtml`) | Plain-text rendering of the RTF | De-encapsulated HTML (via RTFDE, LGPL-3.0) |
| Attachments stored as links or embedded OLE objects | Kept with `skip_reason = unsupported_attachment` (`attachment_kind` = `by_reference`, `web_reference`, `ole_object`) | Same: there are no bytes to extract |
| Calendar, contact, and task items | Read as messages; `message_class` (e.g. `IPM.Appointment`) is in `source_meta` | Typed objects (meeting times, contact fields) |

If you need those, [`extract-msg`](https://pypi.org/project/extract-msg/) can replace
`parse_msg` in your own copy. It's GPL-3.0 (and pulls in `RTFDE`, LGPL-3.0, and `pcodedmp`,
GPL-3.0), so adopting it is your choice and your license review.

## Layout

```
email-unpack-attachments/
├── bundle/
│   ├── databricks.yml
│   ├── resources/email_unpack.job.yml
│   └── src/
│       ├── 01_unpack_emails.py      # job notebook
│       ├── email_unpack.py          # .eml/.msg -> manifest rows (pure Python)
│       ├── msg_ole.py               # .msg property reader + compound-file writer (olefile)
│       └── manifest.py              # manifest contract (shared by all preparation patterns)
├── notebooks/
│   └── 01_explore_email_unpacking.py
├── sample_data/
│   ├── expected_manifest.json
│   └── landing/                     # synthetic sample files
├── scripts/check_workspace_manifest.py
└── tests/
    └── fixtures/                    # small synthetic .msg inputs for the unit tests
```
