---
name: process-excel-workbooks
description: Use when a Databricks document pipeline must ingest Excel workbooks or spreadsheets (.xlsx, .xlsm, .xls, and CSVs that arrive with them), since ai_parse_document doesn't read Excel; when a sheet holds several tables, titles, or notes that the built-in Spark Excel reader garbles; when Excel forms or financial models need fields extracted with ai_extract; when hidden sheets or merged cells matter; or when read_files(format => 'excel') fails with EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND or returns blanks for formulas. Not for creating Excel files or plain CSV loads.
---

# Processing Excel Workbooks

## Overview

Read cell values with Databricks' **built-in Spark Excel reader**
(`read_files(format => 'excel')`, `spark.read.format("excel")`): exact decimals, cached
formula values, `.xlsx` / `.xlsm` / `.xls`. Don't convert Excel to PDF for
`ai_parse_document`: a faithful conversion needs LibreOffice on classic compute.

The reader alone isn't enough for real workbooks. **Profile each workbook first**
(openpyxl) to find what to ask the reader for:

- the **data islands** on each sheet (title, tables, notes separated by empty rows or
  columns), each with its own `dataAddress`;
- whether a region is a `table`, `financial_model`, `key_value` form, or `text_block`;
- **formulas with no cached value** (the reader returns `""` for them);
- **hidden sheets** (`listSheets` doesn't mark them).

Then read each region with the reader, and render sheets that hold forms or models as
**Markdown with cell references** for `ai_extract` / `ai_query`.

Images, charts, and text boxes are **ignored by the reader** and not processed here. When the
requirements say workbooks contain them, flag it as a gap with a recommendation (below).

For `ai_extract` / `ai_query` syntax, use the `databricks-ai-functions` skill if it's installed.

## When to use

- Workbooks land in a UC volume, or come out of emails (see the `unpack-email-attachments`
  skill), and their contents must reach Delta tables or AI functions.
- A default reader call returns the sheet title as the header, merges several tables, or
  shows `_c1`, `_c2`… columns full of nulls.
- Not needed for clean, single-table workbooks: read those directly with the reader.

## Core pattern

1. Branch on the type first. **Only `.xlsx` / `.xlsm` go to `profile_workbook(bytes)`**: an
   `.xls` is an OLE file, like a password-protected `.xlsx`, so profiling it returns
   `encrypted`. The profile gives sheets, regions, uncached formulas, or an error
   (`encrypted`, `unreadable`).
2. For each region with `read_with_reader`, read it with its `data_address` and
   `headerRows = 1 if header_row else 0`. Regions with the same `data_address`, `header_row`,
   sheet, **and header names** are copies of one template: load all their files in **one
   read**. Don't group by address alone: unrelated workbooks often share `Sheet1!A1:D20`.
3. Store each row as VARIANT, `parse_json(to_json(struct(<data columns>)))` (leave out
   `_rescued_data` and any lineage columns you added), with lineage:
   `regexp_replace(url_decode(replace(_metadata.file_path, '+', '%2B')), '^dbfs:', '')`: the reader
   reports a URL-encoded URI with a `dbfs:` prefix, while manifest paths are plain,
   sheet, and range.
4. For sheets with `needs_markdown` (forms, models), write `render_sheet_markdown(sheet, name)`
   as a text document; run `ai_extract` on it.
5. `.xls`, and sheets with `too_large` (over 2 million cells, not profiled): list the sheets
   (`spark.read.format("excel").option("operation", "listSheets").load(path)`, column
   `sheetName`) and read each whole, `dataAddress` = the bare sheet name, `headerRows = 1`.
   `.csv`: the CSV reader.

## Where the code runs

The helpers are plain Python; the example below is **Databricks notebook code** (`spark`,
`display`, `/Volumes`).

- **Genie Code:** the skill is installed at
  `/Workspace/Users/<you>/.assistant/skills/process-excel-workbooks/scripts` (or
  `/Workspace/.assistant/skills/...` when an admin installs it for the workspace). Put that
  folder on `sys.path`.
- **Claude Code, Codex** (the agent runs locally): copy `scripts/*.py` into the bundle's `src/`
  next to the job notebook (bundles upload them as files, not notebooks), declare
  `openpyxl==3.1.5` in the job's serverless environment, and run the job. Test the helpers
  locally with `uv run --with openpyxl==3.1.5`.
- Run `%pip install` in its own cell and `dbutils.library.restartPython()` in the next one;
  the restart clears everything defined before it.

## Implementation

`scripts/excel_profile.py` (profiler, Markdown), `scripts/excel_process.py` (per-workbook
records), and `scripts/manifest.py` (the prepared-file manifest contract) are unit-tested, pure
Python. `excel_process` imports the other two, so keep them side by side.

Cell 1:

```
%pip install -q openpyxl==3.1.5
```

Cell 2:

```python
dbutils.library.restartPython()
```

Cell 3:

```python
import sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/process-excel-workbooks/scripts")
from excel_profile import profile_workbook, render_sheet_markdown

path = "/Volumes/<catalog>/<schema>/<volume>/claims/summary.xlsx"   # .xlsx or .xlsm only

def read(address, header=True):
    return (spark.read.format("excel").option("headerRows", 1 if header else 0)
            .option("dataAddress", address)                  # UNQUOTED, even with spaces
            .load(path))

with open(path, "rb") as f:
    prof = profile_workbook(f.read())
if prof.error:                                               # "encrypted" / "unreadable"
    print("skip:", path, prof.error, prof.error_detail)
else:
    for sheet in prof.sheets:
        if sheet.too_large:                                  # not profiled: read it whole
            display(read(sheet.name))
            continue
        for r in sheet.regions:
            if r.read_with_reader:                           # text blocks: Markdown only
                display(read(r.data_address, r.header_row))
        if sheet.needs_markdown:
            print(render_sheet_markdown(sheet, "summary.xlsx"))
```

**Many workbooks:** run `excel_process.process_workbook(wb, data, root_path, out_dir,
markdown="auto")` on the executors with `mapInPandas`.

- `wb` is the workbook's manifest row: `file_id, root_file_id, depth, member_path, path,
  file_name, ext, content_sha256`. `root_path` is the top-level file's path (the workbook, or
  the email it came from), for stable child ids.
- It branches `.xls` / `.csv` itself and returns a `WorkbookResult`:
  - `regions`: dicts matching `REGION_DDL`, with `read_mode` `region`, `whole_sheets`, `csv`,
    or `none`;
  - `children`: `(ManifestRow, bytes)` Markdown documents. **Write each `bytes` to
    `row.path` yourself**; the function doesn't write files;
  - `skip_reason`, `error_detail`.
- `markdown` is `auto` (sheets with forms or models), `always`, or `never`.
- Register `manifest`, `excel_profile`, and `excel_process` with
  `cloudpickle.register_pickle_by_value`; `addPyFile` doesn't work on serverless.

Then issue one reader call per region shape (step 2) with all matching paths.

## Region kinds

| Kind | Detected when | Read |
|---|---|---|
| `table` | First row all text (a header), or any other block of values | Reader |
| `financial_model` | Header row, at least 3 columns, at least 2 text row labels in the first column, ≥ 70 % of the body numeric | Reader + Markdown |
| `key_value` | Exactly two columns of text labels and values, and either at least half the labels end in `:`, or the values mix types (not a header over one-typed values) | Reader (raw) + Markdown |
| `text_block` | All text, with at most one value per row, or a single row or column of text | Markdown only |

Blocks are split by at least one fully empty row or column; a sparse table with blank cells
stays one region, and a title with an empty row under it stays separate.

## Common mistakes

| Mistake | Fix |
|---|---|
| Converting Excel to PDF for `ai_parse_document` | Needs LibreOffice (classic compute). Read cells with the built-in reader; treat visual content as a gap |
| One default read per sheet | Titles become headers and tables merge. Profile, then read each region with its own `dataAddress` |
| `dataAddress => "'Claim Summary'!A4:C6"` (Excel quoting) | Fails with `EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND`. Write it unquoted: `Claim Summary!A4:C6` |
| Profiling an `.xls` | It's an OLE file, so the profile says `encrypted`. List its sheets and read them whole |
| Trusting blanks in formula columns | A formula with no cached value (workbook never saved by Excel) reads as `""` and turns the column into text. Check `formulas_without_cache`; never compute formulas yourself |
| Reading a folder of different workbooks in one call | Every file's columns merge into one schema. Read per region shape (or per file) |
| One reader call per file | Group template copies by address, header row, sheet, and header names; load them at once |
| Joining reader output to the manifest on `_metadata.file_path` | It's URL-encoded (`Claim%20Summary.xlsx`) and starts with `dbfs:`; decode it and strip the prefix, or files with spaces silently lose their rows |
| Running `ai_extract` on raw cells of a form | Labels and values come apart. Render the sheet as Markdown with cell references first |
| Assuming `listSheets` shows only visible sheets | Hidden sheets are listed too; take `state` from the profile |
| Comparing VARIANT decimals as strings | VARIANT drops trailing zeros (`185.00` → `185`); cast with `row:col::DECIMAL(p,s)` |
| Expecting the reader to raise on images or charts | It ignores them silently (text-box text is lost too). If they matter, it's a gap to report |

## The visual-content gap

When the requirements say workbooks contain embedded images, charts, or text boxes, record a
gap and recommend, in this order:

1. Export to PDF at the source and land the PDFs in the UC volume; parse them with
   `ai_parse_document`.
2. A conversion step outside the pipeline: LibreOffice headless on a classic job cluster, or a
   conversion service, writing PDFs to the UC volume.
3. A commercial Excel renderer (e.g. Aspose.Cells), subject to licensing.

## Notes

- Merged cells: the reader keeps the top-left value only.
- Password-protected workbooks aren't supported by the reader; they're reported as `encrypted`.
- A sheet whose name contains `!` can't be addressed (`addressable` is False); its regions
  aren't read with the reader.

## Reference implementation

`excel-workbook-processing/` in the source repo (advance-document-processing): the serverless
bundle job (`bundle/src/01_process_workbooks.py`) that reads the prepared-file manifest, writes
`excel_regions` and `excel_table_rows`, adds Markdown documents to the manifest, and reports the
gap; an illustration notebook; and a synthetic sample set with the expected output.
