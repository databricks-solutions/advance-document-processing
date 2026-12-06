---
name: process-excel-workbooks
description: Use when a document pipeline must process Excel workbooks (.xlsx, .xlsm, .xls, .csv), since ai_parse_document doesn't read Excel; when a sheet holds several tables, titles, or notes and the built-in Spark Excel reader returns a garbled table; when Excel forms or financial models need fields extracted with ai_extract; or when read_files(format => 'excel') fails with EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND or returns blanks for formulas.
---

# Processing Excel Workbooks

## Overview

Read cell values with Databricks' **built-in Spark Excel reader**
(`read_files(format => 'excel')`, `spark.read.format("excel")`): exact decimals, cached
formula values, `.xlsx` / `.xlsm` / `.xls`, batch or Auto Loader. Don't convert Excel to PDF
for `ai_parse_document`: a faithful conversion needs LibreOffice on classic compute.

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

For `ai_extract` / `ai_query` syntax, use the `databricks-ai-functions` skill.

## When to use

- Workbooks land in a UC volume, or come out of emails (see the `unpack-email-attachments`
  skill), and their contents must reach Delta tables or AI functions.
- A default reader call returns the sheet title as the header, merges several tables, or
  shows `_c1`, `_c2`… columns full of nulls.
- Not needed for clean, single-table workbooks arriving continuously: read those directly
  with Auto Loader (`cloudFiles.format = excel`, `schemaEvolutionMode = none`).

## Core pattern

1. `profile_workbook(bytes)` → sheets, regions, uncached formulas, or an error
   (`encrypted`, `unreadable`).
2. For each region with `read_with_reader`, read it with its `data_address` and
   `headerRows = 1 if header_row else 0`. Group regions by `(data_address, header_row)` and
   load **all files that share an address in one read**: template workbooks cost one read
   per range, not one per file.
3. Store each row as VARIANT (`parse_json(to_json(struct(*)))`) with file, sheet, and range
   lineage, since every region has different columns.
4. For sheets with `needs_markdown` (forms, models), write `render_sheet_markdown(sheet, name)`
   as a text document; run `ai_extract` on it.
5. `.xls` isn't profiled: list its sheets (`operation => 'listSheets'`) and read each whole
   (`dataAddress` = the bare sheet name). `.csv`: the CSV reader.

## Implementation

`scripts/excel_profile.py` (profiler, Markdown), `scripts/excel_process.py` (per-workbook
records), and `scripts/manifest.py` (the prepared-file manifest contract they use) are
unit-tested, pure Python. Keep them side by side as workspace files and import them.

```python
%pip install -q openpyxl==3.1.5   # own cell; then dbutils.library.restartPython()

import sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/process-excel-workbooks/scripts")
from excel_profile import profile_workbook, render_sheet_markdown

path = "/Volumes/<catalog>/<schema>/<volume>/claims/summary.xlsx"
with open(path, "rb") as f:
    prof = profile_workbook(f.read())
assert prof.error is None, prof.error            # "encrypted" / "unreadable": record and skip

for sheet in prof.sheets:
    for r in sheet.regions:
        if not r.read_with_reader:               # titles and notes: Markdown only
            continue
        df = (spark.read.format("excel")
              .option("headerRows", 1 if r.header_row else 0)
              .option("dataAddress", r.data_address)   # UNQUOTED, even with spaces
              .load(path))
        display(df)
    if sheet.needs_markdown:
        print(render_sheet_markdown(sheet, "summary.xlsx"))
```

To run it over many workbooks, profile on the executors with `mapInPandas` (register the
modules with `cloudpickle.register_pickle_by_value`; `addPyFile` doesn't work on serverless),
collect the regions, then issue one reader call per distinct `(data_address, header_row)`
with all matching paths: `.load(paths)` plus `_metadata.file_path` for lineage. The reference
implementation below does exactly this, incrementally.

## Region kinds

| Kind | Detected when | Read |
|---|---|---|
| `table` | First row all text (header), or a block of values | Reader |
| `financial_model` | Header row, text row labels in the first column, ≥ 70 % numbers | Reader + Markdown |
| `key_value` | Two columns: labels (mostly ending in `:`) next to values of different types | Reader (raw) + Markdown |
| `text_block` | One value per row, all text (titles, notes) | Markdown only |

Blocks are split by at least one fully empty row or column; a sparse table with blank cells
stays one region, and a title with an empty row under it stays separate.

## Common mistakes

| Mistake | Fix |
|---|---|
| Converting Excel to PDF for `ai_parse_document` | Needs LibreOffice (classic compute). Read cells with the built-in reader; treat visual content as a gap |
| One default read per sheet | Titles become headers and tables merge. Profile, then read each region with its own `dataAddress` |
| `dataAddress => "'Claim Summary'!A4:C6"` (Excel quoting) | Fails with `EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND`. Write it unquoted: `Claim Summary!A4:C6` |
| Trusting blanks in formula columns | A formula with no cached value (workbook never saved by Excel) reads as `""` and turns the column into text. Check `formulas_without_cache`; never compute formulas yourself |
| Reading a folder of different workbooks in one call | Every file's columns merge into one schema. Read per range (or per file) |
| One reader call per file | Group by `(data_address, header_row)` and load all matching files at once |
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
- Sheets over 2 million cells aren't profiled; read them whole.

## Reference implementation

`excel-workbook-processing/` in the advance-document-processing repo: the serverless bundle job
(`bundle/src/01_process_workbooks.py`) that reads the prepared-file manifest, writes
`excel_regions` and `excel_table_rows`, adds Markdown documents to the manifest, and reports the
gap; an illustration notebook; and a synthetic sample set with the expected output.
