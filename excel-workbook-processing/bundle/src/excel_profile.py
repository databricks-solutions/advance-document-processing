"""Profile Excel workbooks so the built-in Spark Excel reader can read them well,
and render sheets as Markdown for ai_extract / ai_query.

The built-in reader (``read_files(format => 'excel')``) reads cell values; this
module only works out *what to ask it for*:

- every sheet, with its hidden state (``listSheets`` doesn't report it);
- the "data islands" on each sheet (blocks of cells separated by empty rows or
  columns), each with a ``dataAddress`` the reader accepts, a kind
  (``table``, ``financial_model``, ``key_value``, ``text_block``), and whether
  its first row is a header;
- formulas with no cached value (the reader returns ``""`` for them and turns
  the column into strings), so they're flagged rather than silently blank.

openpyxl reads the workbook twice: once for formulas, once for cached values.
It never computes formulas. Pure Python, no Spark.
"""

from __future__ import annotations

import io
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time
from decimal import Decimal

from openpyxl import load_workbook
from openpyxl.utils import get_column_letter

KIND_TABLE = "table"
KIND_FINANCIAL_MODEL = "financial_model"
KIND_KEY_VALUE = "key_value"
KIND_TEXT_BLOCK = "text_block"
TABLE_KINDS = (KIND_TABLE, KIND_FINANCIAL_MODEL)

ERR_ENCRYPTED = "encrypted"
ERR_UNREADABLE = "unreadable"

MAX_SHEET_CELLS = 2_000_000  # larger sheets are read whole, not profiled cell by cell

_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"


@dataclass
class Region:
    sheet: str
    sheet_index: int
    address: str  # e.g. "A4:C6"
    kind: str
    n_rows: int
    n_cols: int
    header_row: bool
    header: list[str] = field(default_factory=list)
    merged_ranges: list[str] = field(default_factory=list)
    formulas_without_cache: list[str] = field(default_factory=list)  # cell refs, e.g. "C2"

    @property
    def data_address(self) -> str:
        """The reader's dataAddress. Unquoted even with spaces: the reader rejects
        Excel-style 'Sheet Name'!A1:B2 with EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND."""
        return f"{self.sheet}!{self.address}"

    @property
    def addressable(self) -> bool:
        # A "!" in the sheet name makes the unquoted address ambiguous.
        return "!" not in self.sheet

    @property
    def read_with_reader(self) -> bool:
        """Text blocks (titles, notes) go to Markdown only."""
        return self.kind != KIND_TEXT_BLOCK and self.addressable

    def to_record(self) -> dict:
        rec = asdict(self)
        rec.update(data_address=self.data_address, addressable=self.addressable,
                   read_with_reader=self.read_with_reader)
        return rec


@dataclass
class SheetProfile:
    name: str
    index: int
    state: str  # "visible", "hidden", "veryHidden"
    used_range: str | None
    regions: list[Region] = field(default_factory=list)
    too_large: bool = False
    # Cell values (cached, or "=formula" when there's no cached value), for Markdown rendering.
    values: dict = field(default_factory=dict, repr=False, compare=False)
    formulas_without_cache: set = field(default_factory=set, repr=False, compare=False)

    @property
    def needs_markdown(self) -> bool:
        """Render Markdown when a sheet holds a form or a model, not just tables."""
        return any(r.kind in (KIND_KEY_VALUE, KIND_FINANCIAL_MODEL) for r in self.regions)


@dataclass
class WorkbookProfile:
    sheets: list[SheetProfile] = field(default_factory=list)
    error: str | None = None  # "encrypted" or "unreadable"
    error_detail: str | None = None

    @property
    def regions(self) -> list[Region]:
        return [r for s in self.sheets for r in s.regions]


# --------------------------------------------------------------------------- profiling


def _is_empty(v) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def _is_number(v) -> bool:
    return isinstance(v, (int, float, Decimal)) and not isinstance(v, bool)


class _Uncached:
    """Stands in for a formula with no cached value while classifying a region:
    it has no type, so it doesn't make a numeric column look mixed."""

    def __repr__(self) -> str:
        return "<uncached formula>"


UNCACHED = _Uncached()


def _value_kind(v) -> str | None:
    if v is UNCACHED:
        return None
    if _is_number(v):
        return "number"
    if isinstance(v, (date, datetime, time)):
        return "date"
    return "text"


def _components(occupied: set[tuple[int, int]]) -> list[tuple[int, int, int, int]]:
    """Bounding boxes (r1, c1, r2, c2) of the "data islands": blocks of cells
    separated by at least one empty row or column. Cells are grouped 8-connected,
    then boxes that overlap or share an edge (no empty row or column between them)
    are merged, so a sparse table with blank cells stays one region while a title
    with an empty row under it stays separate."""
    seen: set[tuple[int, int]] = set()
    boxes = []
    for start in sorted(occupied):
        if start in seen:
            continue
        stack, r1, c1, r2, c2 = [start], start[0], start[1], start[0], start[1]
        seen.add(start)
        while stack:
            r, c = stack.pop()
            r1, c1, r2, c2 = min(r1, r), min(c1, c), max(r2, r), max(c2, c)
            for dr in (-1, 0, 1):
                for dc in (-1, 0, 1):
                    n = (r + dr, c + dc)
                    if n in occupied and n not in seen:
                        seen.add(n)
                        stack.append(n)
        boxes.append((r1, c1, r2, c2))
    merged = True
    while merged:
        merged = False
        for i in range(len(boxes)):
            for j in range(i + 1, len(boxes)):
                a, b = boxes[i], boxes[j]
                rows_touch = a[0] <= b[2] + 1 and b[0] <= a[2] + 1
                cols_touch = a[1] <= b[3] + 1 and b[1] <= a[3] + 1
                rows_overlap = a[0] <= b[2] and b[0] <= a[2]
                cols_overlap = a[1] <= b[3] and b[1] <= a[3]
                if (rows_touch and cols_overlap) or (cols_touch and rows_overlap):
                    boxes[i] = (min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3]))
                    del boxes[j]
                    merged = True
                    break
            if merged:
                break
    return sorted(boxes)


def _classify(grid: list[list]) -> tuple[str, bool]:
    """(kind, header_row) for a region's cached-value grid."""
    n_rows, n_cols = len(grid), len(grid[0])
    per_row = [[v for v in row if not _is_empty(v)] for row in grid]
    all_text = all(isinstance(v, str) for row in per_row for v in row)
    if all(len(r) <= 1 for r in per_row) and all_text:
        return KIND_TEXT_BLOCK, False
    if n_rows < 2 or n_cols < 2:
        return (KIND_TEXT_BLOCK, False) if all_text else (KIND_TABLE, False)

    first = grid[0]
    header = all(isinstance(v, str) and v.strip() for v in first)

    if n_cols == 2:
        # A form: labels on the left, values of different types on the right.
        # Not a form: a header row over values of one type (a two-column table).
        labels = [row[0] for row in grid if not _is_empty(row[0])]
        colon = sum(1 for v in labels if isinstance(v, str) and v.rstrip().endswith(":"))
        below = [row[1] for row in grid[1:] if not _is_empty(row[1])]
        kinds_below = {_value_kind(v) for v in below} - {None}
        values = [row[1] for row in grid if not _is_empty(row[1])]
        mixed = len({_value_kind(v) for v in values} - {None}) > 1
        one_typed_table = header and len(kinds_below) <= 1
        if all(isinstance(v, str) for v in labels) and labels and (
                colon >= len(labels) / 2 or (mixed and not one_typed_table)):
            return KIND_KEY_VALUE, False

    if header:
        body = [row[1:] for row in grid[1:]]
        cells = [v for row in body for v in row if not _is_empty(v) and v is not UNCACHED]
        labels_col = [row[0] for row in grid[1:] if not _is_empty(row[0])]
        numeric = sum(1 for v in cells if _is_number(v))
        if (n_cols >= 3 and labels_col and all(isinstance(v, str) for v in labels_col)
                and cells and numeric / len(cells) >= 0.7 and len(labels_col) >= 2):
            return KIND_FINANCIAL_MODEL, True
        return KIND_TABLE, True
    return KIND_TABLE, False


def _a1(r1: int, c1: int, r2: int, c2: int) -> str:
    return f"{get_column_letter(c1)}{r1}:{get_column_letter(c2)}{r2}"


def profile_workbook(data: bytes) -> WorkbookProfile:
    """Profile an .xlsx / .xlsm workbook. ``.xls`` isn't supported by openpyxl;
    the caller reads those sheets whole with the built-in reader."""
    if data[:8] == _OLE_MAGIC:
        # A password-protected .xlsx is an OLE container, not a zip.
        return WorkbookProfile(error=ERR_ENCRYPTED, error_detail="OLE container (password-protected workbook)")
    try:
        wb_f = load_workbook(io.BytesIO(data), data_only=False)
        wb_v = load_workbook(io.BytesIO(data), data_only=True)
    except Exception as e:  # any corrupt workbook (bad zip, malformed XML, ...): recorded, not raised
        return WorkbookProfile(error=ERR_UNREADABLE, error_detail=f"{type(e).__name__}: {e}")

    out = WorkbookProfile()
    for idx, (ws_f, ws_v) in enumerate(zip(wb_f.worksheets, wb_v.worksheets)):
        sheet = SheetProfile(name=ws_f.title, index=idx, state=ws_f.sheet_state,
                             used_range=ws_f.dimensions if ws_f.max_row else None)
        out.sheets.append(sheet)
        if ws_f.max_row * ws_f.max_column > MAX_SHEET_CELLS:
            sheet.too_large = True
            continue

        values: dict[tuple[int, int], object] = {}
        formulas_no_cache: set[tuple[int, int]] = set()
        for row in ws_f.iter_rows():
            for c in row:
                if c.value is None:
                    continue
                cached = ws_v.cell(c.row, c.column).value
                if c.data_type == "f":
                    if cached is None:
                        formulas_no_cache.add((c.row, c.column))
                        values[(c.row, c.column)] = f"={str(c.value).lstrip('=')}"
                    else:
                        values[(c.row, c.column)] = cached
                elif not _is_empty(c.value):
                    values[(c.row, c.column)] = cached if cached is not None else c.value

        sheet.values, sheet.formulas_without_cache = values, formulas_no_cache
        occupied = set(values)
        merged_by_cell: dict[tuple[int, int], str] = {}
        for mr in ws_f.merged_cells.ranges:
            if (mr.min_row, mr.min_col) in values:
                for r in range(mr.min_row, mr.max_row + 1):
                    for c in range(mr.min_col, mr.max_col + 1):
                        occupied.add((r, c))
                        merged_by_cell[(r, c)] = mr.coord

        for r1, c1, r2, c2 in _components(occupied):
            grid = [[UNCACHED if (r, c) in formulas_no_cache else values.get((r, c))
                     for c in range(c1, c2 + 1)] for r in range(r1, r2 + 1)]
            kind, header_row = _classify(grid)
            sheet.regions.append(Region(
                sheet=ws_f.title, sheet_index=idx, address=_a1(r1, c1, r2, c2), kind=kind,
                n_rows=r2 - r1 + 1, n_cols=c2 - c1 + 1, header_row=header_row,
                header=[str(v) for v in grid[0]] if header_row else [],
                merged_ranges=sorted({m for (r, c), m in merged_by_cell.items() if r1 <= r <= r2 and c1 <= c <= c2}),
                formulas_without_cache=sorted(f"{get_column_letter(c)}{r}" for r, c in formulas_no_cache
                                              if r1 <= r <= r2 and c1 <= c <= c2),
            ))
    return out


# --------------------------------------------------------------------------- Markdown


def _fmt(v) -> str:
    if v is None:
        return ""
    if isinstance(v, datetime):
        return v.date().isoformat() if v.time() == time(0) else v.isoformat(sep=" ")
    if isinstance(v, (date, time)):
        return v.isoformat()
    if isinstance(v, float):
        return repr(v) if v != int(v) else str(int(v))
    return str(v).replace("|", "\\|").replace("\r\n", "\n").replace("\n", "<br>")


def _parse_a1(address: str) -> tuple[int, int, int, int]:
    from openpyxl.utils.cell import range_boundaries

    c1, r1, c2, r2 = range_boundaries(address)
    return r1, c1, r2, c2


def render_sheet_markdown(sheet: SheetProfile, workbook_name: str) -> str:
    """One Markdown document per sheet. Every value keeps its cell reference, so
    ai_extract output can be traced back to the sheet (citations)."""
    values, no_cache = sheet.values, sheet.formulas_without_cache

    def cell(r, c):
        v = values.get((r, c))
        s = _fmt(v)
        return f"{s} [not calculated]" if (r, c) in no_cache else s

    state = "" if sheet.state == "visible" else f" ({sheet.state})"
    lines = [f'# {workbook_name}: sheet "{sheet.name}"{state}', ""]
    for reg in sheet.regions:
        r1, c1, r2, c2 = _parse_a1(reg.address)
        lines += [f"## {reg.address} · {reg.kind.replace('_', ' ')}", ""]
        if reg.kind == KIND_TEXT_BLOCK:
            for r in range(r1, r2 + 1):
                for c in range(c1, c2 + 1):
                    if not _is_empty(values.get((r, c))):
                        lines.append(f"{cell(r, c)} ({get_column_letter(c)}{r})  ")
        elif reg.kind == KIND_KEY_VALUE:
            for r in range(r1, r2 + 1):
                k, v = values.get((r, c1)), values.get((r, c1 + 1))
                if _is_empty(k) and _is_empty(v):
                    continue
                label = _fmt(k).rstrip(":")
                lines.append(f"- **{label}**: {cell(r, c1 + 1)} ({get_column_letter(c1 + 1)}{r})")
        else:
            cols = range(c1, c2 + 1)
            if reg.header_row:
                head = [f"{cell(r1, c)} ({get_column_letter(c)})" for c in cols]
                body_rows = range(r1 + 1, r2 + 1)
            else:
                head = [get_column_letter(c) for c in cols]
                body_rows = range(r1, r2 + 1)
            lines.append("| row | " + " | ".join(head) + " |")
            lines.append("|---|" + "---|" * len(head))
            for r in body_rows:
                lines.append(f"| {r} | " + " | ".join(cell(r, c) for c in cols) + " |")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"
