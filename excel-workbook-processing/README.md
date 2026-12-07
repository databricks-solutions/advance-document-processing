# Excel Workbook Processing (Preparation → Bronze)

`ai_parse_document` doesn't read Excel. This pattern reads workbooks with Databricks'
**built-in Spark Excel reader** (`read_files(format => 'excel')` / `spark.read.excel`), which
keeps exact numbers, and adds what the reader can't do on its own:

- **Finds the tables on a sheet.** Real workbooks put a title, several tables, and notes on one
  sheet ("data islands"). Read with defaults, the title becomes the header and the tables run
  together. A profiler (openpyxl) finds each block and gives the reader a `dataAddress` for it.
- **Renders forms and financial models as Markdown**, with a cell reference on every value, as
  `route = 'text'` documents for `ai_extract` / `ai_query`.
- **Flags formulas with no cached value.** The reader returns `""` for them (and turns the column
  into text); the profiler lists the cells instead of letting them pass as blanks.
- **Reports hidden sheets**, which the reader's `listSheets` doesn't mark.

It reads the `route = 'excel'` rows of the shared prepared-file manifest, so it handles loose
workbooks and workbooks extracted from emails alike (run the
[email preparation job](../email-unpack-attachments/) first; it registers every landing file).

**Visual content is a gap, not processed.** The reader ignores embedded images, charts, and text
boxes. Converting Excel to PDF for `ai_parse_document` needs a renderer (LibreOffice) that only
runs on classic compute, and this solution is serverless-only. When the requirements say workbooks
contain visual content, the job flags `excel_visual_content` and recommends a solution (below).

The same logic ships as:

- **Bundle** under `bundle/`: a serverless job (production).
- **Notebook** under `notebooks/`: an illustration of each step.
- **Skill** [`skills/process-excel-workbooks`](../skills/process-excel-workbooks/SKILL.md): the
  same helpers for Claude Code, Codex, or Genie Code (install: [Agent skills](../README.md#agent-skills)).

## Architecture

```mermaid
flowchart LR
    M["prepared_files<br/>route = 'excel'"]
    P["Profile (openpyxl, executors)<br/>sheets · regions · uncached formulas"]
    R["excel_regions<br/>one row per region"]
    X["Built-in Spark Excel reader<br/>one read per dataAddress"]
    T["excel_table_rows<br/>VARIANT rows + lineage"]
    D["Markdown per sheet<br/>route = 'text' (forms, models)"]
    G["Gap report<br/>excel_visual_content"]

    M --> P --> R --> X --> T
    P --> D --> M
    M -. requirements .-> G
```

## How each shape is read

| Shape (from the requirements) | How | Output |
|---|---|---|
| One table per sheet | Reader, `headerRows => 1`, one region | `excel_table_rows` |
| Several tables on a sheet | Reader, one `dataAddress` per region the profiler found | `excel_table_rows`, one range per table |
| Forms (label: value) | Reader (raw cells) **plus** Markdown with cell references | `excel_table_rows` + a `text` document |
| Financial models (row-labelled metrics by period) | Reader **plus** Markdown | `excel_table_rows` + a `text` document |
| Titles and notes | Markdown only | part of the sheet's `text` document |
| `.xls` (not profiled) | Sheets listed with `listSheets`, each read whole | `excel_table_rows` |
| `.csv` | CSV reader | `excel_table_rows` |
| Embedded images, charts, text boxes | **Gap**: not processed | `excel_visual_content` flag + recommendation |
| Password-protected | Kept, `skip_reason = encrypted` | — |

One read is issued per distinct `(dataAddress, headerRows)`, loading every workbook that shares
it, so workbooks from the same template cost one read per range, not one per file.

## The visual-content gap

When the requirements say workbooks contain images or charts (`visual_content_gap = true`), the
workbooks are flagged `excel_visual_content` and the run summary carries this recommendation, in
the order to try:

1. **Export to PDF at the source** (the system or people producing the workbooks) and land the PDFs
   in the UC volume next to the workbooks; the pipeline parses them through the `parse` route.
2. **A conversion step outside this pipeline**: LibreOffice headless on a classic job cluster, or a
   conversion service, writing PDFs to the UC volume.
3. **A commercial Excel renderer** (e.g. Aspose.Cells), subject to licensing.

This iteration follows the requirements only; files aren't checked one by one. A cheap per-file
check (`xl/media/`, `xl/drawings/` inside the `.xlsx`) could later report mismatches.

## Tables

| Table | Grain | Key columns |
|---|---|---|
| `excel_regions` | One row per region (or per `.xls` / CSV file, or too-large sheet) | `file_id`, `read_mode` (`region`, `whole_sheets`, `csv`, `none`), `sheet`, `sheet_state`, `address`, `data_address`, `kind` (`table`, `financial_model`, `key_value`, `text_block`), `header_row`, `header`, `merged_ranges`, `formulas_without_cache`, `content_sha256`, `processor_version` |
| `excel_table_rows` | One row per row read | `file_id`, `root_file_id`, `path`, `read_mode`, `sheet`, `data_address`, `row_ordinal`, `row` (VARIANT) |
| `prepared_files` (shared) | Markdown documents are added as children of their workbook | `source_meta.markdown_of`, `sheet`, `regions` |

Query values with `row:<column>`, e.g.
`SELECT row:Paid::DECIMAL(12,2) FROM excel_table_rows WHERE data_address = 'Claim Summary!G4:H6'`.

## Quickstart

```bash
# 1. Upload the sample workbooks (sample_data/landing) and register them in the manifest (the email preparation job registers every file)
P=<your-profile>
databricks fs mkdirs dbfs:/Volumes/fins_genai/unstructured_preparation/landing/excel_samples --profile $P
databricks fs cp -r excel-workbook-processing/sample_data/landing \
    dbfs:/Volumes/fins_genai/unstructured_preparation/landing/excel_samples --profile $P
(cd email-unpack-attachments/bundle && databricks bundle deploy -t dev --profile $P &&
 databricks bundle run email_unpack_attachments -t dev --profile $P --notebook-params source_subdir=excel_samples)

# 2. Deploy and run the Excel job (the samples include visual content, so the gap applies)
cd excel-workbook-processing/bundle
databricks bundle deploy -t dev --profile $P
databricks bundle run excel_workbook_processing -t dev --profile $P --notebook-params visual_content_gap=true

# 3. Check the tables against the expected output
cd ../..
uv run python excel-workbook-processing/scripts/check_workspace_output.py --profile $P \
    --warehouse <warehouse-id> --schema fins_genai.unstructured_preparation \
    --root /Volumes/fins_genai/unstructured_preparation/landing/excel_samples
```

The jobs take notebook parameters, so use `--notebook-params`, not `--params`.

## Sample set

`sample_data/landing/` holds 10 synthetic workbooks for one claim (`CLM-2026-05101`):
a clean ledger with a cached total; a summary sheet with a merged title, three tables, and a hidden
lookup sheet; an intake form; an underwriting model with an assumptions block; an estimate with an
image, a chart, and a text box; formulas with no cached value; `.xlsm`, `.xls`, and `.csv`; and a
password-protected workbook. They were written with a library that stores cached formula results.
`sample_data/expected_output.json` holds the hand-written expected regions, row counts, exact values,
and Markdown documents.

## Tests

```bash
uv run pytest excel-workbook-processing/tests skills/tests -q
```

- `test_excel_profile.py`: region detection (data islands, sparse tables, merged titles), kinds,
  headers, uncached formulas, Markdown, unquoted `dataAddress`, errors.
- `test_excel_process.py`: region records, Markdown children and their lineage, read modes.
- `test_sample_workbooks.py`: the profiler over the sample set equals the expected output.
- `test_shared_manifest.py`: every copy of `manifest.py` is identical.

## Limits and gotchas

| Topic | Detail |
|---|---|
| `dataAddress` quoting | Write it **unquoted** even when the sheet name has spaces: `Claim Summary!G4:H6`. Excel's `'Claim Summary'!G4:H6` fails with `EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND`. A sheet name containing `!` can't be addressed |
| Uncached formulas | Read as `""`, and the column becomes text. Flagged in `formulas_without_cache`; never computed |
| Merged cells | The reader keeps the value in the top-left cell only |
| Hidden sheets | Read like visible ones; `sheet_state` says which they are |
| Decimals in VARIANT | Rows are stored as VARIANT, which drops trailing zeros: `185.00` reads back as `185`. Cast with `row:col::DECIMAL(p,s)` |
| Row order | `row_ordinal` follows the reader's output order within a file |
| Large sheets | Sheets over 2 million cells aren't profiled; they're read whole |
| Visual content | Not processed; see the gap above |

## Notes

- **Sample data is synthetic**, and the code that generated it isn't part of this repo.
- Third-party libraries: `openpyxl` (MIT) profiles workbooks in the job; `xlsxwriter` (BSD) builds
  workbooks in the unit tests.

## Layout

```
excel-workbook-processing/
├── bundle/
│   ├── databricks.yml
│   ├── resources/excel_workbooks.job.yml
│   └── src/
│       ├── 01_process_workbooks.py   # job notebook
│       ├── excel_process.py          # per-workbook processing (pure Python)
│       ├── excel_profile.py          # profiler + Markdown renderer (pure Python)
│       └── manifest.py               # shared manifest contract (copy)
├── notebooks/01_explore_excel_workbooks.py
├── sample_data/
│   ├── expected_output.json
│   └── landing/                      # synthetic sample files
├── scripts/check_workspace_output.py
└── tests/
```
