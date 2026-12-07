# Preparation End to End (Landing → Manifest → Bronze)

One serverless job takes a landing folder of mixed files (emails with attachments, workbooks,
recordings, documents) through the three preparation patterns and into a Bronze table for every
route, then checks that no file was lost.

| Route | Bronze table | Made by |
|---|---|---|
| `email` | rows in `prepared_files` (bodies and attachments) | [email-unpack-attachments](../email-unpack-attachments/) |
| `excel` | `excel_regions`, `excel_table_rows` (+ Markdown in `text_documents`) | [excel-workbook-processing](../excel-workbook-processing/) |
| `transcribe` | `audio_files`, `audio_transcripts`, `audio_segments` (+ transcripts in `text_documents`) | [audio-transcription](../audio-transcription/) |
| `parse` | `parsed_documents` (`ai_parse_document`) | this job |
| `text` | `text_documents`: email bodies, Excel Markdown, transcripts, text files | this job |

Silver steps (classification, extraction, `ai_mask`) read `parsed_documents`, `text_documents`,
and the Excel tables; the manifest links every row back to the landing file it came from.

## Architecture

```mermaid
flowchart LR
    L["Landing folder<br/>emails · workbooks · audio · documents"]
    U["unpack_emails<br/>prepared_files"]
    X["process_workbooks"]
    A["transcribe_audio"]
    P["parse_documents<br/>ai_parse_document"]
    T["collect_text<br/>text_documents"]
    C["check_coverage<br/>coverage_report"]

    L --> U
    U --> X --> A --> T --> C
    U --> P --> C
```

The email, Excel, and audio tasks run the patterns' own job notebooks (synced from their
`bundle/src` folders, not copied). The Excel and audio tasks run one after the other because both
write to the manifest; parsing only reads it, so it runs alongside them.

## Coverage check

`check_coverage` gives every manifest row a status and writes it to `coverage_report`:

| Status | Meaning |
|---|---|
| `unpacked` | An email whose bodies and attachments are in the manifest |
| `parsed`, `excel`, `transcribed`, `text` | Found in its route's Bronze table |
| `parse_failed` | In `parsed_documents` with a `parse_error` (reported, not lost) |
| `duplicate` | Same content as another row (`duplicate_of:`), which is processed instead |
| `audio_part` | A WAV part or conversion of an audio file that's in `audio_files` |
| `skipped` | Has a `skip_reason` (encrypted, unsupported format, audio gaps, ...) |
| `missing` | None of the above: **the task fails** |

## Quickstart

```bash
P=<your-profile>
S=fins_genai.unstructured_preparation_demo
V=dbfs:/Volumes/fins_genai/unstructured_preparation_demo/landing/e2e_demo

# 1. A schema and volume of its own, so the demo doesn't mix with the per-pattern runs
databricks schemas create unstructured_preparation_demo fins_genai --profile $P
databricks volumes create fins_genai unstructured_preparation_demo landing MANAGED --profile $P

# 2. One landing folder from the three committed sample sets
databricks fs mkdirs $V --profile $P
databricks fs cp -r email-unpack-attachments/sample_data/landing $V/email_samples --profile $P
databricks fs cp -r excel-workbook-processing/sample_data/landing $V/excel_samples --profile $P
databricks fs cp -r audio-transcription/sample_data/landing $V/audio_samples --profile $P

# 3. Deploy and run (max_part_seconds=60 splits the 83-second sample call; omit it in production)
cd preparation-end-to-end/bundle
databricks bundle deploy -t dev --profile $P
databricks bundle run preparation_end_to_end -t dev --profile $P --params max_part_seconds=60

# 4. Each pattern's own check, on its part of the landing folder
cd ../..
R=/Volumes/fins_genai/unstructured_preparation_demo/landing/e2e_demo
uv run python email-unpack-attachments/scripts/check_workspace_manifest.py --profile $P --warehouse <id> \
    --table $S.prepared_files --root $R/email_samples
uv run python excel-workbook-processing/scripts/check_workspace_output.py --profile $P --warehouse <id> \
    --schema $S --root $R/excel_samples
uv run --with jiwer python audio-transcription/scripts/check_workspace_output.py --profile $P --warehouse <id> \
    --schema $S --root $R/audio_samples
```

The job takes job parameters, so `--params` works here (the per-pattern jobs use notebook
parameters: `--notebook-params`). Billed calls: `ai_parse_document` once per new document
(duplicates aren't parsed) and `ai_transcribe` once per new audio file or part; reruns only process
new or changed files.

Requires everything the three patterns need: serverless environment v4, the **AI Transcribe**
preview, and `ai_parse_document` (DBR 17.3+ / serverless). Dependencies (`olefile`,
`compressed-rtf`, `openpyxl`, `tinytag`) are all permissively licensed.

## Results on `fevm-classic-stable`

One landing folder with the three committed sample sets (16 email files, 10 workbooks, 8
recordings), one job run, serverless environment v4:

| Task | Result |
|---|---|
| `unpack_emails` | 98 manifest rows (22 email, 18 parse, 13 excel, 13 transcribe, 32 text) |
| `process_workbooks` | 13 workbooks (10 loose, 3 from emails), 55 table rows, 2 Markdown documents |
| `transcribe_audio` | 10 audio files: 6 direct (the 83-second MP3 included, it fits one call), 1 AIFF → WAV, 1 split, 1 unreadable, 1 duplicate not transcribed again; 9 transcripts |
| `parse_documents` | 13 documents parsed, 0 errors (duplicates not parsed) |
| `collect_text` | 32 text documents: 21 email bodies, 2 Excel Markdown, 9 transcripts |
| `check_coverage` | 98 of 98 rows accounted for: 21 unpacked, 13 parsed, 11 excel, 8 transcribed, 31 text, 3 audio parts, 8 duplicates, 3 skipped; **0 missing** |

The three pattern checks pass on the same tables (email 66 rows, Excel 10 workbooks, audio WER
0.000-0.040). A second run processes nothing and makes no AI calls. Re-landing a changed email re-prepares only that
email and keeps the rows later stages added under it (its attachment's transcript, Excel flags).

## Tests

```bash
uv run pytest preparation-end-to-end/tests -q
```

- `test_bronze_coverage.py`: every status, and that route names match the manifest contract.
- `test_bronze_text.py`: text kinds, their SQL form, and that the `source_meta` keys are the ones the
  patterns write.

## Layout

```
preparation-end-to-end/
├── bundle/
│   ├── databricks.yml               # syncs the three patterns' bundle/src folders
│   ├── resources/preparation_end_to_end.job.yml
│   └── src/
│       ├── 02_parse_documents.py    # route = 'parse' -> parsed_documents
│       ├── 03_collect_text.py       # route = 'text'  -> text_documents
│       ├── 04_check_coverage.py     # every row accounted for -> coverage_report
│       ├── bronze_coverage.py       # coverage rules (pure Python)
│       └── bronze_text.py           # text kinds (pure Python)
└── tests/
```
