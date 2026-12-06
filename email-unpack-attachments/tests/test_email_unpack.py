from __future__ import annotations

from email.message import EmailMessage
from pathlib import Path

import pytest

from email_unpack import EncryptedEmailError, html_to_text, parse_eml, parse_msg, quote_start, strip_rtf, unpack_email
from manifest import (
    FLAG_INLINE_IMAGE,
    ROUTE_EMAIL,
    ROUTE_EXCEL,
    ROUTE_PARSE,
    ROUTE_TEXT,
    ROUTE_TRANSCRIBE,
    SKIP_DEPTH_LIMIT,
    SKIP_ENCRYPTED,
    SKIP_PARSE_ERROR,
    SKIP_UNSUPPORTED_ATTACHMENT,
    make_file_id,
)
FIXTURES = Path(__file__).parent / "fixtures"  # .msg files; built outside the repo


def _msg(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


ROOT = "/Volumes/c/s/landing/claims"
OUT = "/Volumes/c/s/landing/prepared"
PDF = b"%PDF-1.4 fake pdf"
PNG = b"\x89PNG\r\n\x1a\nfake"
MP3 = b"ID3\x04\x00fake audio"


def _xlsx() -> bytes:
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("xl/workbook.xml", "x")
    return buf.getvalue()


def _eml(subject="Claim update", body="Please see attached.", html=None, attachments=(), attach_emails=()):
    m = EmailMessage()
    m["From"] = "Ann Adjuster <ann@example.com>"
    m["To"] = "Bob <bob@example.com>"
    m["Cc"] = "cat@example.com"
    m["Subject"] = subject
    m["Date"] = "Wed, 04 Mar 2026 10:00:00 +0000"
    m["Message-ID"] = f"<{subject.replace(' ', '-')}@example.com>"
    if body is not None:
        m.set_content(body)
    if html is not None:
        if body is None:
            m.set_content(html, subtype="html")
        else:
            m.add_alternative(html, subtype="html")
    for name, data, maintype, subtype in attachments:
        m.add_attachment(data, maintype=maintype, subtype=subtype, filename=name)
    for inner in attach_emails:
        m.add_attachment(inner)  # message/rfc822 part
    return m


def _rows(items):
    return {i.row.member_path: i.row for i in items}


def _unpack(data, name):
    return unpack_email(data, name, f"{ROOT}/{name}", OUT)


# --------------------------------------------------------------------------- parsers


def test_parse_eml_headers_body_and_attachments():
    m = _eml(attachments=[("estimate.pdf", PDF, "application", "pdf")])
    rec = parse_eml(m.as_bytes())
    assert rec.subject == "Claim update"
    assert rec.sender == "Ann Adjuster <ann@example.com>"
    assert rec.to == ["Bob <bob@example.com>"] and rec.cc == ["cat@example.com"]
    assert rec.date.year == 2026 and rec.message_id == "<Claim-update@example.com>"
    assert rec.body_source == "plain" and "Please see attached." in rec.body_text
    assert [(a.file_name, a.data) for a in rec.attachments] == [("estimate.pdf", PDF)]


def test_parse_eml_html_only_body():
    rec = parse_eml(_eml(body=None, html="<html><body><p>Hi&nbsp;there</p><p>Line 2</p></body></html>").as_bytes())
    assert rec.body_source == "html"
    assert rec.body_text == "Hi there\n\nLine 2"


def test_parse_eml_inline_cid_image():
    m = _eml(html="<p>Thanks <img src='cid:sig1'></p>")
    html_part = m.get_body(preferencelist=("html",))
    html_part.add_related(PNG, maintype="image", subtype="png", cid="<sig1>")
    rec = parse_eml(m.as_bytes())
    (att,) = rec.attachments
    assert att.inline and att.content_id == "sig1" and att.data == PNG


def test_parse_eml_encrypted():
    m = EmailMessage()
    m["From"], m["Subject"] = "a@x.com", "secret"
    m.set_content(b"\x30\x80opaque", maintype="application", subtype="pkcs7-mime")
    from email_unpack import EncryptedEmailError

    with pytest.raises(EncryptedEmailError):
        parse_eml(m.as_bytes())


def test_parse_msg_plain_html_rtf():
    plain = parse_msg(_msg("plain.msg"))
    assert (plain.body_source, plain.body_text.strip()) == ("plain", "plain body")
    html = parse_msg(_msg("html.msg"))
    assert (html.body_source, html.body_text) == ("html", "html body")
    rtf = parse_msg(_msg("rtf.msg"))
    assert (rtf.body_source, rtf.body_text.strip()) == ("rtf", "Hello from RTF only.")


def test_parse_msg_rtf_without_font_table_falls_back():
    rec = parse_msg(_msg("rtf_no_font_table.msg"))
    assert rec.body_source == "rtf" and rec.body_text == "hi there"


def test_parse_msg_headers_and_inline():
    rec = parse_msg(_msg("headers_inline.msg"))
    assert rec.email_format == "msg" and rec.subject == "Claim"
    assert "ann@example.com" in rec.sender
    assert any("bob@example.com" in t for t in rec.to) and any("cat@example.com" in c for c in rec.cc)
    assert rec.message_id == "<m1@example.com>"
    (att,) = rec.attachments
    assert att.inline and att.content_id == "sig1"


# --------------------------------------------------------------------------- text helpers


def test_strip_rtf():
    assert strip_rtf(r"{\rtf1{\fonttbl{\f0 Arial;}}{\*\generator x;}Caf\'e9 \u8364? ok\par next}") == "Café € ok\nnext"


def test_html_to_text_skips_style_and_script():
    assert html_to_text("<style>p{}</style><script>x()</script><div>A</div><div>B</div>") == "A\n\nB"


def test_quote_start():
    body = "Thanks, see below.\n\nOn Tue, Mar 3, 2026 at 9:00 AM Bob <b@x.com> wrote:\n> earlier"
    assert body[quote_start(body):].startswith("On Tue")
    assert quote_start("No history here.") is None
    assert quote_start("Hi\n-----Original Message-----\nFrom: x") == 3


# --------------------------------------------------------------------------- unpacking


def test_unpack_eml_with_attachments_routes_everything():
    m = _eml(attachments=[("estimate.pdf", PDF, "application", "pdf"),
                          ("ledger.xlsx", _xlsx(), "application", "vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
                          ("voicemail.mp3", MP3, "audio", "mpeg")])
    items = _unpack(m.as_bytes(), "claim.eml")
    rows = _rows(items)
    root = rows[""]
    assert (root.route, root.depth, root.path, root.parent_file_id) == (ROUTE_EMAIL, 0, f"{ROOT}/claim.eml", None)
    assert root.source_meta["subject"] == "Claim update" and root.source_meta["attachment_count"] == 3
    assert rows["body.txt"].route == ROUTE_TEXT and rows["body.txt"].parent_file_id == root.file_id
    assert rows["attachments/estimate.pdf"].route == ROUTE_PARSE
    assert rows["attachments/ledger.xlsx"].route == ROUTE_EXCEL
    assert rows["attachments/voicemail.mp3"].route == ROUTE_TRANSCRIBE
    child = rows["attachments/estimate.pdf"]
    assert child.path == f"{OUT}/{root.file_id}/{child.file_id}/estimate.pdf"
    assert child.file_id == make_file_id(f"{ROOT}/claim.eml", "attachments/estimate.pdf")
    # Root content isn't rewritten; every child carries its bytes.
    content = {i.row.member_path: i.content for i in items}
    assert content[""] is None and content["attachments/estimate.pdf"] == PDF
    assert content["body.txt"].decode().endswith("Please see attached.\n")


@pytest.mark.parametrize("outer_fmt,inner_fmt", [("eml", "eml"), ("eml", "msg"), ("msg", "eml"), ("msg", "msg")])
def test_unpack_all_four_nesting_combinations(outer_fmt, inner_fmt):
    if inner_fmt == "eml":
        inner_eml = _eml(subject="Inner", attachments=[("deep.pdf", PDF, "application", "pdf")])
        inner_bytes = inner_eml.as_bytes()
    else:
        inner_bytes = _msg("inner.msg")

    if outer_fmt == "eml":
        if inner_fmt == "eml":
            outer = _eml(subject="Outer", attach_emails=[inner_eml]).as_bytes()  # message/rfc822 part
        else:
            outer = _eml(subject="Outer", attachments=[("Inner.msg", inner_bytes, "application", "vnd.ms-outlook")]).as_bytes()
    else:  # fixtures: inner.msg embedded, or the same Inner .eml attached
        outer = _msg(f"outer_with_{inner_fmt}.msg")

    rows = _rows(_unpack(outer, f"outer.{outer_fmt}"))
    inner_row = rows[f"attachments/Inner.{inner_fmt}"]
    assert inner_row.route == ROUTE_EMAIL and inner_row.depth == 1
    assert inner_row.source_meta["email_format"] == inner_fmt
    assert inner_row.source_meta["subject"] == "Inner"
    deep = rows[f"attachments/Inner.{inner_fmt}/attachments/deep.pdf"]
    assert (deep.route, deep.depth, deep.parent_file_id) == (ROUTE_PARSE, 2, inner_row.file_id)
    assert rows[f"attachments/Inner.{inner_fmt}/body.txt"].route == ROUTE_TEXT


def test_extracted_paths_never_nest_under_a_file():
    """A nested email is a file and a parent; no child path may sit under another file's path."""
    inner = _eml(subject="Inner", attachments=[("deep.pdf", PDF, "application", "pdf")])
    rows = [i.row for i in _unpack(_eml(subject="Outer", attach_emails=[inner]).as_bytes(), "o.eml")]
    paths = [r.path for r in rows if r.depth > 0]
    assert len(set(paths)) == len(paths)
    assert not any(q.startswith(p + "/") for p in paths for q in paths)


def test_unpack_three_level_cross_format_chain():
    """.msg -> embedded .msg -> attached .eml -> PDF"""
    top = _msg("chain.msg")  # Level 1 is RTF-only and attaches "Level 2.eml"
    rows = _rows(_unpack(top, "chain.msg"))
    deep = rows["attachments/Level 1.msg/attachments/Level 2.eml/attachments/deep.pdf"]
    assert deep.depth == 3 and deep.route == ROUTE_PARSE
    assert rows["attachments/Level 1.msg"].source_meta["body_source"] == "rtf"


def test_unpack_inline_image_kept_and_flagged():
    m = _eml(html="<p>Thanks <img src='cid:sig1'></p>")
    m.get_body(preferencelist=("html",)).add_related(PNG, maintype="image", subtype="png", cid="<sig1>")
    rows = _rows(_unpack(m.as_bytes(), "sig.eml"))
    img = next(r for p, r in rows.items() if p.startswith("attachments/"))
    assert FLAG_INLINE_IMAGE in img.flags and img.route == ROUTE_PARSE and img.skip_reason is None
    assert img.source_meta["content_id"] == "sig1"


def test_unpack_duplicate_attachment_names_get_unique_paths():
    m = _eml(attachments=[("scan.pdf", PDF, "application", "pdf"), ("scan.pdf", PDF + b"2", "application", "pdf")])
    rows = _rows(_unpack(m.as_bytes(), "dup.eml"))
    assert {"attachments/scan.pdf", "attachments/scan-2.pdf"} <= rows.keys()


def test_unpack_missing_attachment_name_uses_fallback():
    m = _eml()
    m.add_attachment(PDF, maintype="application", subtype="pdf")  # no filename
    rows = _rows(_unpack(m.as_bytes(), "noname.eml"))
    assert rows["attachments/attachment-1"].route == ROUTE_PARSE
    assert rows["attachments/attachment-1"].ext == "pdf"


def test_unpack_quoted_history_is_kept_with_offset():
    body = "Approved.\n\nOn Tue, Mar 3, 2026 at 9:00 AM Bob <b@x.com> wrote:\n> Please approve the estimate."
    items = _unpack(_eml(body=body).as_bytes(), "reply.eml")
    body_item = next(i for i in items if i.row.member_path == "body.txt")
    text = body_item.content.decode()
    assert "> Please approve the estimate." in text
    assert text[body_item.row.source_meta["quote_start"]:].startswith("On Tue")


def test_unpack_depth_limit():
    inner = _eml(subject="L3")
    for level in (2, 1):
        inner = _eml(subject=f"L{level}", attach_emails=[inner])
    rows = _rows(unpack_email(inner.as_bytes(), "deep.eml", f"{ROOT}/deep.eml", OUT, max_depth=2))
    stopped = rows["attachments/L2.eml/attachments/L3.eml"]
    assert stopped.depth == 2 and stopped.skip_reason == SKIP_DEPTH_LIMIT
    assert not any(p.startswith("attachments/L2.eml/attachments/L3.eml/") for p in rows)


def test_unpack_encrypted_and_corrupt_emails_are_recorded_not_raised():
    m = EmailMessage()
    m["From"], m["Subject"] = "a@x.com", "secret"
    m.set_content(b"\x30\x80opaque", maintype="application", subtype="pkcs7-mime")
    enc = _rows(_unpack(m.as_bytes(), "enc.eml"))[""]
    assert enc.skip_reason == SKIP_ENCRYPTED and enc.route == ROUTE_EMAIL

    corrupt = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 600  # OLE magic, broken body
    bad = _rows(_unpack(corrupt, "broken.msg"))[""]
    assert bad.skip_reason == SKIP_PARSE_ERROR and "error" in bad.source_meta


# --------------------------------------------------------------------------- .msg edge cases


def test_parse_msg_smime_encrypted_raises():
    with pytest.raises(EncryptedEmailError):
        parse_msg(_msg("smime_encrypted.msg"))
    row = _rows(_unpack(_msg("smime_encrypted.msg"), "secret.msg"))[""]
    assert row.skip_reason == SKIP_ENCRYPTED


def test_parse_msg_smime_signed_reads_the_signed_content():
    rec = parse_msg(_msg("smime_signed.msg"))
    assert rec.message_class == "IPM.Note.SMIME.MultipartSigned"
    assert (rec.body_source, rec.body_text.strip()) == ("plain", "Signed body.")
    names = [a.file_name for a in rec.attachments]
    assert "signed.pdf" in names and "smime.p7s" in names  # the signature is kept too
    rows = _rows(_unpack(_msg("smime_signed.msg"), "signed.msg"))
    assert rows["attachments/signed.pdf"].route == ROUTE_PARSE


def test_parse_msg_link_attachment_is_kept_without_bytes():
    rows = _rows(_unpack(_msg("by_reference.msg"), "link.msg"))
    link = rows["attachments/claim_photos.zip"]
    assert link.skip_reason == SKIP_UNSUPPORTED_ATTACHMENT and link.size_bytes is None
    assert link.source_meta["attachment_kind"] == "by_reference"


def test_parse_msg_non_mail_item_records_its_class():
    rec = parse_msg(_msg("appointment.msg"))
    assert rec.message_class == "IPM.Appointment" and rec.body_text.strip() == "Inspection at 10am."
    assert rec.meta()["message_class"] == "IPM.Appointment"


def test_embedded_msg_is_exported_as_a_standalone_msg():
    (att,) = parse_msg(_msg("outer_with_msg.msg")).attachments
    inner = parse_msg(att.data)
    assert att.file_name == "Inner.msg" and inner.subject == "Inner"
    assert [a.file_name for a in inner.attachments] == ["deep.pdf"] and inner.attachments[0].data == PDF
