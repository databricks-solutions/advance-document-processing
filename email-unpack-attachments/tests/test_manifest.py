from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path

from manifest import (
    FLAG_DUPLICATE_OF,
    FLAG_NEEDS_TRANSCODE,
    PARSE_MAX_BYTES,
    ROUTE_EMAIL,
    ROUTE_EXCEL,
    ROUTE_PARSE,
    ROUTE_TEXT,
    ROUTE_TRANSCRIBE,
    ROUTE_UNSUPPORTED,
    SKIP_OVER_100MB,
    SKIP_UNSUPPORTED_FORMAT,
    ManifestRow,
    flag_duplicates,
    make_file_id,
    route_for,
    safe_name,
    sniff_ext,
    unique_name,
)
PLAIN_MSG = Path(__file__).parent / "fixtures" / "plain.msg"


def _zip(*names: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for n in names:
            z.writestr(n, "x")
    return buf.getvalue()


def test_file_id_is_stable_and_distinct():
    a = make_file_id("/Volumes/c/s/v/a.eml")
    assert a == make_file_id("/Volumes/c/s/v/a.eml")
    assert a != make_file_id("/Volumes/c/s/v/a.eml", "attachments/x.pdf")
    assert len(a) == 32


def test_sniff_uses_content_over_extension():
    assert sniff_ext(b"%PDF-1.7 ...", "renamed.txt") == "pdf"
    assert sniff_ext(b"\x89PNG\r\n\x1a\n", "logo.jpg") == "png"
    assert sniff_ext(_zip("word/document.xml"), "file.bin") == "docx"
    assert sniff_ext(_zip("xl/workbook.xml"), "file.bin") == "xlsx"
    assert sniff_ext(_zip("xl/workbook.xml", "xl/vbaProject.bin"), "file.xlsx") == "xlsm"
    assert sniff_ext(_zip("ppt/presentation.xml"), None) == "pptx"
    assert sniff_ext(_zip("readme.txt"), "a.zip") == "zip"
    assert sniff_ext(b"ID3\x04\x00", "call") == "mp3"
    assert sniff_ext(b"RIFF\x00\x00\x00\x00WAVEfmt ", None) == "wav"
    assert sniff_ext(b"\x00\x00\x00\x20ftypM4A \x00", None) == "m4a"
    assert sniff_ext(b"FORM\x00\x00\x00\x00AIFF", None) == "aiff"
    assert sniff_ext(b"{\\rtf1\\ansi hi}", "x") == "rtf"


def test_sniff_email_formats():
    eml = b"From: a@x.com\r\nTo: b@x.com\r\nSubject: hi\r\nMIME-Version: 1.0\r\n\r\nbody"
    assert sniff_ext(eml, "attachment-1") == "eml"
    assert sniff_ext(b"anything", "x", mime_hint="message/rfc822") == "eml"
    # Outlook .msg detected from OLE content even with no extension.
    msg = PLAIN_MSG.read_bytes()
    assert sniff_ext(msg, "noext") == "msg"
    # A text file with one header-like line is not an email.
    assert sniff_ext(b"Note: call back tomorrow\n\nthanks", "note.txt") == "txt"


def test_routes():
    assert route_for("pdf", 10) == (ROUTE_PARSE, None, [])
    assert route_for("pdf", PARSE_MAX_BYTES + 1) == (ROUTE_PARSE, SKIP_OVER_100MB, [])
    assert route_for("xlsx", 10)[0] == ROUTE_EXCEL
    assert route_for("m4a", 10)[0] == ROUTE_TRANSCRIBE
    assert route_for("aiff", 10) == (ROUTE_TRANSCRIBE, None, [FLAG_NEEDS_TRANSCODE])
    assert route_for("msg", 10)[0] == ROUTE_EMAIL
    assert route_for("html", 10)[0] == ROUTE_TEXT
    assert route_for("zip", 10) == (ROUTE_UNSUPPORTED, SKIP_UNSUPPORTED_FORMAT, [])
    assert route_for(None, 10)[1] == SKIP_UNSUPPORTED_FORMAT


def test_safe_and_unique_names():
    assert safe_name("../../etc/passwd", "f") == "passwd"
    assert safe_name("C:\\Users\\x\\estimate.pdf", "f") == "estimate.pdf"
    assert safe_name("", "attachment-1") == "attachment-1"
    assert safe_name("a\x00b?.pdf", "f") == "a_b_.pdf"
    taken: set[str] = set()
    assert [unique_name("x.pdf", taken) for _ in range(3)] == ["x.pdf", "x-2.pdf", "x-3.pdf"]


def _row(path, depth, sha):
    return ManifestRow(file_id=make_file_id(path), root_file_id="r", parent_file_id=None, depth=depth,
                       member_path="", path=path, file_name=path.rsplit("/", 1)[-1], ext="pdf",
                       mime_type="application/pdf", size_bytes=1, route=ROUTE_PARSE, content_sha256=sha)


def test_flag_duplicates_keeps_all_rows_and_prefers_loose_file():
    loose = _row("/v/claims/estimate.pdf", 0, "h1")
    attached = _row("/v/prepared/x/attachments/estimate.pdf", 1, "h1")
    other = _row("/v/claims/other.pdf", 0, "h2")
    rows = flag_duplicates([attached, loose, other])
    assert len(rows) == 3
    assert loose.flags == [] and other.flags == []
    assert attached.flags == [FLAG_DUPLICATE_OF + loose.file_id]


def test_to_record_serializes_source_meta():
    r = _row("/v/a.pdf", 0, "h")
    r.source_meta = {"subject": "hi"}
    rec = r.to_record()
    assert json.loads(rec["source_meta"]) == {"subject": "hi"}
    assert rec["flags"] == []


def test_columns_match_row_fields():
    import dataclasses

    from manifest import COLUMNS, TABLE_DDL

    assert [n for n, _ in COLUMNS] == [f.name for f in dataclasses.fields(ManifestRow)]
    assert set(_row("/v/a.pdf", 0, "h").to_record()) == {n for n, _ in COLUMNS}
    assert TABLE_DDL.endswith("prepared_at TIMESTAMP")


def test_replace_prepared_sql_keeps_later_stages_rows():
    from manifest import COLUMNS, DOWNSTREAM_META_KEYS, replace_prepared_sql

    merge, delete, insert = replace_prepared_sql("c.s.m", "c.s.m__staging")
    assert merge.startswith("MERGE INTO c.s.m__staging") and "s.content_sha256 <=> o.content_sha256" in merge
    assert "s.route IN ('excel', 'transcribe')" in merge  # only skip reasons later stages set
    assert delete.startswith("DELETE FROM c.s.m ")
    for key in DOWNSTREAM_META_KEYS:  # Markdown, audio parts, transcripts are never deleted here
        assert f"'$.{key}') IS NULL" in delete
    assert insert == f"INSERT INTO c.s.m SELECT {', '.join(n for n, _ in COLUMNS)}, prepared_at FROM c.s.m__staging"
