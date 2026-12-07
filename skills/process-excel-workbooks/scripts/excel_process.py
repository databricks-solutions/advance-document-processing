"""Per-workbook processing for the Excel pattern, between the manifest and the
built-in Spark Excel reader. Pure Python: the job runs it on the executors.

For one workbook (a ``route = 'excel'`` manifest row) it returns:

- **region records** for the ``excel_regions`` table: what to read, with which
  ``dataAddress`` and ``headerRows``, and why;
- **Markdown documents** as manifest children (``route = 'text'``), one per sheet
  that holds a form or a financial model, for ``ai_extract`` / ``ai_query``;
- an **error** to record on the workbook's manifest row (encrypted, unreadable).

``.xls`` and ``.csv`` aren't profiled here: the job lists ``.xls`` sheets with the
reader (``operation => 'listSheets'``) and reads them whole, and reads CSV with
the CSV reader. They get a single ``read_mode`` record.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from excel_profile import ERR_ENCRYPTED, WorkbookProfile, profile_workbook, render_sheet_markdown
from manifest import ROUTE_TEXT, SKIP_ENCRYPTED, SKIP_PARSE_ERROR, ManifestRow, make_file_id, safe_name, sha256

PROCESSOR_VERSION = "0.1.1"  # 0.1.1: region reads grouped by header too

READ_REGION = "region"  # one dataAddress per profiled region
READ_WHOLE_SHEETS = "whole_sheets"  # .xls, or sheets too large to profile: list sheets, read each whole
READ_CSV = "csv"
READ_NONE = "none"  # nothing to read (error, or text-only regions)

MARKDOWN_AUTO, MARKDOWN_ALWAYS, MARKDOWN_NEVER = "auto", "always", "never"

REGION_COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("root_file_id", "STRING"),
    ("path", "STRING"),
    ("read_mode", "STRING"),
    ("sheet", "STRING"),
    ("sheet_index", "INT"),
    ("sheet_state", "STRING"),
    ("address", "STRING"),
    ("data_address", "STRING"),
    ("kind", "STRING"),
    ("n_rows", "INT"),
    ("n_cols", "INT"),
    ("header_row", "BOOLEAN"),
    ("header", "ARRAY<STRING>"),
    ("merged_ranges", "ARRAY<STRING>"),
    ("formulas_without_cache", "ARRAY<STRING>"),
    ("read_with_reader", "BOOLEAN"),
    ("content_sha256", "STRING"),
    ("processor_version", "STRING"),
]
REGION_DDL = ", ".join(f"{n} {t}" for n, t in REGION_COLUMNS)


@dataclass
class WorkbookResult:
    regions: list[dict] = field(default_factory=list)
    children: list[tuple[ManifestRow, bytes]] = field(default_factory=list)  # (row, content to write)
    skip_reason: str | None = None
    error_detail: str | None = None


def _base(wb: dict) -> dict:
    return {"file_id": wb["file_id"], "root_file_id": wb["root_file_id"], "path": wb["path"],
            "content_sha256": wb["content_sha256"], "processor_version": PROCESSOR_VERSION}


def _empty_region(wb: dict, read_mode: str) -> dict:
    rec = {n: None for n, _ in REGION_COLUMNS}
    rec.update(_base(wb), read_mode=read_mode, read_with_reader=read_mode in (READ_WHOLE_SHEETS, READ_CSV),
               header=[], merged_ranges=[], formulas_without_cache=[])
    return rec


def process_workbook(wb: dict, data: bytes, root_path: str, out_dir: str,
                     markdown: str = MARKDOWN_AUTO) -> WorkbookResult:
    """``wb`` is the workbook's manifest row (``file_id``, ``root_file_id``, ``depth``,
    ``member_path``, ``path``, ``file_name``, ``ext``, ``content_sha256``).
    ``root_path`` is the path of its root file (for stable child ids)."""
    ext = (wb.get("ext") or "").lower()
    if ext == "csv":
        return WorkbookResult(regions=[_empty_region(wb, READ_CSV)])
    if ext == "xls":
        return WorkbookResult(regions=[_empty_region(wb, READ_WHOLE_SHEETS)])

    prof: WorkbookProfile = profile_workbook(data)
    if prof.error:
        res = WorkbookResult(regions=[_empty_region(wb, READ_NONE)], error_detail=prof.error_detail)
        res.skip_reason = SKIP_ENCRYPTED if prof.error == ERR_ENCRYPTED else SKIP_PARSE_ERROR
        return res

    res = WorkbookResult()
    for sheet in prof.sheets:
        if sheet.too_large:
            rec = _empty_region(wb, READ_WHOLE_SHEETS)
            rec.update(sheet=sheet.name, sheet_index=sheet.index, sheet_state=sheet.state)
            res.regions.append(rec)
            continue
        for reg in sheet.regions:
            rec = _base(wb)
            rec.update(read_mode=READ_REGION if reg.read_with_reader else READ_NONE, sheet_state=sheet.state,
                       **{k: v for k, v in reg.to_record().items() if k in dict(REGION_COLUMNS)})
            res.regions.append(rec)

        if markdown == MARKDOWN_NEVER or not sheet.regions:
            continue
        if markdown == MARKDOWN_AUTO and not sheet.needs_markdown:
            continue
        md = render_sheet_markdown(sheet, wb["file_name"]).encode("utf-8")
        prefix = f"{wb['member_path']}/" if wb["member_path"] else ""
        name = f"{sheet.index + 1:02d}-{safe_name(sheet.name, 'sheet')}.md"
        member = f"{prefix}sheets/{name}"
        file_id = make_file_id(root_path, member)
        res.children.append((
            ManifestRow(
                file_id=file_id,
                root_file_id=wb["root_file_id"],
                parent_file_id=wb["file_id"],
                depth=wb["depth"] + 1,
                member_path=member,
                path=f"{out_dir.rstrip('/')}/{wb['root_file_id']}/{file_id}/{name}",
                file_name=name,
                ext="md",
                mime_type="text/markdown",
                size_bytes=len(md),
                route=ROUTE_TEXT,
                content_sha256=sha256(md),
                source_meta={"markdown_of": wb["file_id"], "sheet": sheet.name, "sheet_index": sheet.index,
                             "sheet_state": sheet.state,
                             "regions": [r.address for r in sheet.regions]},
            ),
            md,
        ))
    return res
