from __future__ import annotations

import io

import xlsxwriter

import excel_profile
from excel_process import (
    MARKDOWN_ALWAYS,
    MARKDOWN_NEVER,
    READ_CSV,
    READ_NONE,
    READ_REGION,
    READ_WHOLE_SHEETS,
    REGION_COLUMNS,
    process_workbook,
)
from manifest import ROUTE_TEXT, SKIP_ENCRYPTED, SKIP_PARSE_ERROR, make_file_id

ROOT = "/Volumes/c/s/landing/emails/claim.eml"
OUT = "/Volumes/c/s/landing/prepared"


def _xlsx(build) -> bytes:
    buf = io.BytesIO()
    wb = xlsxwriter.Workbook(buf, {"in_memory": True})
    build(wb)
    wb.close()
    return buf.getvalue()


def _wb_row(ext="xlsx", member="attachments/intake.xlsx", depth=1, name="intake.xlsx"):
    return {"file_id": make_file_id(ROOT, member), "root_file_id": make_file_id(ROOT), "depth": depth,
            "member_path": member, "path": f"{OUT}/x/y/{name}", "file_name": name, "ext": ext,
            "content_sha256": "abc"}


def _form(wb):
    ws = wb.add_worksheet("Intake")
    ws.write_column("A1", ["Claim number:", "Insured:"])
    ws.write_column("B1", ["CLM-1", "M. Okonjo"])
    t = wb.add_worksheet("Lines")
    t.write_row(0, 0, ["Item", "Amount"])
    t.write_row(1, 0, ["Bumper", 612.4])


def test_regions_have_every_column_and_read_modes():
    res = process_workbook(_wb_row(), _xlsx(_form), ROOT, OUT)
    assert res.skip_reason is None
    for rec in res.regions:
        assert set(rec) == {n for n, _ in REGION_COLUMNS}
    by_sheet = {r["sheet"]: r for r in res.regions}
    assert by_sheet["Intake"]["kind"] == "key_value" and by_sheet["Intake"]["read_mode"] == READ_REGION
    assert by_sheet["Lines"]["data_address"] == "Lines!A1:B2" and by_sheet["Lines"]["header_row"] is True


def test_markdown_child_for_form_sheet_only_with_nested_lineage():
    wb = _wb_row()
    res = process_workbook(wb, _xlsx(_form), ROOT, OUT)
    (row, content) = res.children[0]
    assert len(res.children) == 1  # "Lines" is a plain table: no Markdown in auto mode
    assert row.member_path == "attachments/intake.xlsx/sheets/01-Intake.md"
    assert row.file_id == make_file_id(ROOT, row.member_path)
    assert (row.parent_file_id, row.root_file_id, row.depth) == (wb["file_id"], wb["root_file_id"], 2)
    assert row.route == ROUTE_TEXT and row.ext == "md"
    assert row.path == f"{OUT}/{wb['root_file_id']}/{row.file_id}/01-Intake.md"
    assert "- **Claim number**: CLM-1 (B1)" in content.decode()
    assert row.source_meta["sheet"] == "Intake"


def test_markdown_modes():
    data = _xlsx(_form)
    assert len(process_workbook(_wb_row(), data, ROOT, OUT, MARKDOWN_ALWAYS).children) == 2
    assert process_workbook(_wb_row(), data, ROOT, OUT, MARKDOWN_NEVER).children == []


def test_loose_workbook_member_path():
    wb = _wb_row(member="", depth=0, name="intake.xlsx")
    ((row, _),) = process_workbook(wb, _xlsx(_form), ROOT, OUT).children
    assert row.member_path == "sheets/01-Intake.md" and row.depth == 1


def test_csv_and_xls_are_not_profiled():
    assert [r["read_mode"] for r in process_workbook(_wb_row(ext="csv"), b"a,b\n1,2\n", ROOT, OUT).regions] == [READ_CSV]
    assert [r["read_mode"] for r in process_workbook(_wb_row(ext="xls"), b"\xd0\xcf", ROOT, OUT).regions] == [READ_WHOLE_SHEETS]


def test_errors_are_recorded():
    enc = process_workbook(_wb_row(), b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64, ROOT, OUT)
    assert enc.skip_reason == SKIP_ENCRYPTED and [r["read_mode"] for r in enc.regions] == [READ_NONE]
    bad = process_workbook(_wb_row(), b"junk", ROOT, OUT)
    assert bad.skip_reason == SKIP_PARSE_ERROR and bad.error_detail


def test_text_block_is_not_read(monkeypatch):
    res = process_workbook(_wb_row(), _xlsx(lambda wb: wb.add_worksheet("T").write("A1", "Title only")), ROOT, OUT)
    (rec,) = res.regions
    assert rec["kind"] == "text_block" and rec["read_mode"] == READ_NONE and rec["read_with_reader"] is False


def test_too_large_sheet_is_read_whole(monkeypatch):
    monkeypatch.setattr(excel_profile, "MAX_SHEET_CELLS", 1)
    res = process_workbook(_wb_row(), _xlsx(_form), ROOT, OUT)
    assert {(r["sheet"], r["read_mode"]) for r in res.regions} == {("Intake", READ_WHOLE_SHEETS), ("Lines", READ_WHOLE_SHEETS)}
