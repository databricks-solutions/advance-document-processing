from __future__ import annotations

import io
from datetime import datetime

import openpyxl
import pytest
import xlsxwriter

from excel_profile import (
    ERR_ENCRYPTED,
    ERR_UNREADABLE,
    KIND_FINANCIAL_MODEL,
    KIND_KEY_VALUE,
    KIND_TABLE,
    KIND_TEXT_BLOCK,
    Region,
    profile_workbook,
    render_sheet_markdown,
)


def _xlsx(build) -> bytes:
    buf = io.BytesIO()
    wb = xlsxwriter.Workbook(buf, {"in_memory": True})
    build(wb)
    wb.close()
    return buf.getvalue()


def _tiny_png() -> bytes:
    """A valid 1x1 PNG, built with the standard library."""
    import struct
    import zlib

    def chunk(tag, data):
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    ihdr = struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(b"\x00\xc8\x00\x00")) + chunk(b"IEND", b"")


def _regions(data, sheet=0):
    return [(r.address, r.kind, r.header_row) for r in profile_workbook(data).sheets[sheet].regions]


# --------------------------------------------------------------------------- regions


def test_clean_table_with_cached_total():
    def build(wb):
        ws = wb.add_worksheet("Ledger")
        ws.write_row(0, 0, ["Date", "Account", "Amount"])
        ws.write_row(1, 0, ["2026-01-05", "Cash", 1250.25])
        ws.write_row(2, 0, ["2026-01-06", "AR", 310.0])
        ws.write(3, 1, "Total")
        ws.write_formula(3, 2, "=SUM(C2:C3)", None, 1560.25)

    prof = profile_workbook(_xlsx(build))
    (reg,) = prof.regions
    assert (reg.address, reg.kind, reg.header_row) == ("A1:C4", KIND_TABLE, True)
    assert reg.header == ["Date", "Account", "Amount"]
    assert reg.formulas_without_cache == []
    assert prof.sheets[0].values[(4, 3)] == 1560.25  # cached value, not the formula


def test_data_islands_title_and_three_tables_hidden_sheet():
    def build(wb):
        ws = wb.add_worksheet("Claim Summary")
        ws.merge_range("A1:D1", "Claim CLM-2026-05101 summary")
        ws.write("A2", "Prepared 2026-03-20")
        ws.write_row("A4", ["Line", "Item", "Amount"])
        ws.write_row("A5", [1, "Bumper", 612.4])
        ws.write_row("A6", [2, "Lamp", 389.15])
        ws.write_row("F4", ["Payee", "Paid"])
        ws.write_row("F5", ["Ridgeview", 1109.05])
        ws.write_row("A9", ["Party", "Role"])
        ws.write_row("A10", ["M. Okonjo", "Claimant"])
        h = wb.add_worksheet("Lookup")
        h.write_row(0, 0, ["code", "label"])
        h.write_row(1, 0, ["A", "Approved"])
        h.hide()

    prof = profile_workbook(_xlsx(build))
    assert _regions(_xlsx(build)) == [
        ("A1:D2", KIND_TEXT_BLOCK, False),
        ("A4:C6", KIND_TABLE, True),
        ("F4:G5", KIND_TABLE, True),
        ("A9:B10", KIND_TABLE, True),
    ]
    title = prof.sheets[0].regions[0]
    assert title.merged_ranges == ["A1:D1"] and not title.read_with_reader
    assert [(s.name, s.state) for s in prof.sheets] == [("Claim Summary", "visible"), ("Lookup", "hidden")]


def test_sparse_table_stays_one_region():
    def build(wb):
        ws = wb.add_worksheet("S")
        ws.write_row(0, 0, ["a", "b", "c"])
        ws.write_row(1, 0, [1, None, 3])
        ws.write(2, 0, 4)  # B3, C3 empty
        ws.write(3, 2, 9)  # C4: only B3/C3 above it are empty, row 3 still has A3 -> same table

    assert _regions(_xlsx(build)) == [("A1:C4", KIND_TABLE, True)]


def test_key_value_form():
    def build(wb):
        ws = wb.add_worksheet("Form")
        ws.write_column("A1", ["Claim number:", "Date of loss:", "Insured:", "Estimate total:"])
        ws.write("B1", "CLM-2026-05101")
        ws.write_datetime("B2", datetime(2026, 3, 2), wb.add_format({"num_format": "yyyy-mm-dd"}))
        ws.write("B3", "Marcus Okonjo")
        ws.write("B4", 1609.05)

    prof = profile_workbook(_xlsx(build))
    (reg,) = prof.regions
    assert reg.kind == KIND_KEY_VALUE and prof.sheets[0].needs_markdown
    md = render_sheet_markdown(prof.sheets[0], "form.xlsx")
    assert "- **Claim number**: CLM-2026-05101 (B1)" in md
    assert "- **Date of loss**: 2026-03-02 (B2)" in md
    assert "- **Estimate total**: 1609.05 (B4)" in md


def test_two_column_string_table_is_not_a_form():
    def build(wb):
        ws = wb.add_worksheet("P")
        ws.write_row(0, 0, ["Party", "Role"])
        ws.write_row(1, 0, ["M. Okonjo", "Claimant"])
        ws.write_row(2, 0, ["Keystone", "Adverse carrier"])

    assert _regions(_xlsx(build)) == [("A1:B3", KIND_TABLE, True)]


def test_financial_model():
    def build(wb):
        ws = wb.add_worksheet("Model")
        ws.write_row(0, 0, ["Metric", "FY2024", "FY2025", "FY2026E"])
        ws.write_row(1, 0, ["Gross written premium", 1200.0, 1310.5, 1405.0])
        ws.write_row(2, 0, ["Loss ratio", 0.62, 0.59, 0.6])
        ws.write_row(3, 0, ["Expense ratio", 0.28, 0.27, 0.27])

    prof = profile_workbook(_xlsx(build))
    (reg,) = prof.regions
    assert (reg.kind, reg.header_row) == (KIND_FINANCIAL_MODEL, True)
    assert prof.sheets[0].needs_markdown
    md = render_sheet_markdown(prof.sheets[0], "model.xlsx")
    assert "| row | Metric (A) | FY2024 (B) | FY2025 (C) | FY2026E (D) |" in md
    assert "| 3 | Loss ratio | 0.62 | 0.59 | 0.6 |" in md


def test_formula_without_cached_value_is_flagged():
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Calc"
    ws.append(["a", "b", "sum"])
    ws.append([1, 2, "=A2+B2"])
    buf = io.BytesIO()
    wb.save(buf)
    prof = profile_workbook(buf.getvalue())
    (reg,) = prof.regions
    assert reg.formulas_without_cache == ["C2"]
    assert "=A2+B2 [not calculated]" in render_sheet_markdown(prof.sheets[0], "calc.xlsx")


# --------------------------------------------------------------------------- addresses and errors


def test_data_address_is_unquoted_even_with_spaces():
    r = Region(sheet="Claim Summary", sheet_index=0, address="F4:G6", kind=KIND_TABLE, n_rows=3, n_cols=2, header_row=True)
    assert r.data_address == "Claim Summary!F4:G6"
    assert r.addressable and r.read_with_reader
    bang = Region(sheet="Q1!draft", sheet_index=0, address="A1:B2", kind=KIND_TABLE, n_rows=2, n_cols=2, header_row=True)
    assert not bang.addressable and not bang.read_with_reader


def test_encrypted_and_unreadable():
    assert profile_workbook(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 512).error == ERR_ENCRYPTED
    assert profile_workbook(b"not a workbook").error == ERR_UNREADABLE


def test_images_and_charts_do_not_change_regions():
    """The reader ignores drawn objects; the profiler must too."""
    def table(ws):
        ws.write_row(0, 0, ["Part", "Cost"])
        ws.write_row(1, 0, ["Bumper", 612.4])
        ws.write_row(2, 0, ["Lamp", 389.15])

    def plain(wb):
        table(wb.add_worksheet("Estimate"))

    def with_visuals(wb):
        ws = wb.add_worksheet("Estimate")
        table(ws)
        ws.insert_image("E2", "dent.png", {"image_data": io.BytesIO(_tiny_png())})
        ch = wb.add_chart({"type": "column"})
        ch.add_series({"categories": "=Estimate!$A$2:$A$3", "values": "=Estimate!$B$2:$B$3"})
        ws.insert_chart("E8", ch)
        ws.insert_textbox("A6", "note")

    assert _regions(_xlsx(with_visuals)) == _regions(_xlsx(plain)) == [("A1:B3", KIND_TABLE, True)]


@pytest.mark.parametrize("name", ["Ledger", "Claim Summary"])
def test_markdown_header_and_hidden_marker(name):
    def build(wb):
        wb.add_worksheet("First")  # xlsxwriter won't hide the first (active) sheet
        ws = wb.add_worksheet(name)
        ws.write_row(0, 0, ["k", "v"])
        ws.write_row(1, 0, ["x", 1])
        if name == "Claim Summary":
            ws.hide()

    sheet = profile_workbook(_xlsx(build)).sheets[1]
    md = render_sheet_markdown(sheet, "wb.xlsx")
    expected = f'# wb.xlsx: sheet "{name}"' + (" (hidden)" if name == "Claim Summary" else "")
    assert md.splitlines()[0] == expected


def test_malformed_sheet_xml_is_unreadable_not_an_exception():
    import io
    import zipfile

    import xlsxwriter

    buf = io.BytesIO()
    wb = xlsxwriter.Workbook(buf)
    wb.add_worksheet().write("A1", "x")
    wb.close()
    src, out = zipfile.ZipFile(io.BytesIO(buf.getvalue())), io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name in src.namelist():
            data = src.read(name)
            z.writestr(name, b"<worksheet><sheetData><row>" if name == "xl/worksheets/sheet1.xml" else data)
    prof = profile_workbook(out.getvalue())
    assert prof.error == "unreadable" and prof.error_detail
