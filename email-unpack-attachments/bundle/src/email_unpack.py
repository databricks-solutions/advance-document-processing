"""Unpack .eml and .msg emails into manifest rows: the email itself, a body
document, and every attachment, recursively through nested emails of either
format (.eml in .eml, .msg in .msg, .msg in .eml, .eml in .msg).

Pure Python (stdlib ``email``; ``.msg`` via ``msg_ole``: ``olefile`` + ``compressed_rtf``),
no LLM, no Spark. The caller
(the bundle's notebook task) reads each root file, calls ``unpack_email``, writes
the returned bytes into the volume, and writes the rows to the manifest table.

    items = unpack_email(data, file_name="claim.msg",
                         root_path="/Volumes/c/s/landing/inbox/claim.msg",
                         out_dir="/Volumes/c/s/landing/prepared")   # not inside the landing folder
    for item in items:
        if item.content is not None:
            write(item.row.path, item.content)
        rows.append(item.row)

Preparation keeps everything: quoted replies, signatures, and inline images stay,
marked in ``source_meta`` or ``flags`` for Silver to use.
"""

from __future__ import annotations

import email
import email.parser
import email.policy
import re
from dataclasses import dataclass, field
from datetime import datetime
from email.message import EmailMessage
from email.utils import getaddresses, parsedate_to_datetime
from html import unescape
from html.parser import HTMLParser

import compressed_rtf

from manifest import (
    FLAG_INLINE_IMAGE,
    ROUTE_EMAIL,
    ROUTE_TEXT,
    SKIP_DEPTH_LIMIT,
    SKIP_ENCRYPTED,
    SKIP_PARSE_ERROR,
    SKIP_UNSUPPORTED_ATTACHMENT,
    ManifestRow,
    make_file_id,
    mime_for,
    route_for,
    safe_name,
    sha256,
    sniff_ext,
    unique_name,
)
from msg_ole import (
    ATTACH_BY_VALUE,
    ATTACH_EMBEDDED_MSG,
    ATTACH_MHTML_REF,
    PR_ATTACHMENT_HIDDEN,
    PR_ATTACH_CONTENT_ID,
    PR_ATTACH_DATA,
    PR_ATTACH_FILENAME,
    PR_ATTACH_FLAGS,
    PR_ATTACH_LONG_FILENAME,
    PR_ATTACH_METHOD,
    PR_ATTACH_MIME_TAG,
    PR_BODY,
    PR_CLIENT_SUBMIT_TIME,
    PR_DISPLAY_NAME,
    PR_EMAIL_ADDRESS,
    PR_HTML,
    PR_INTERNET_MESSAGE_ID,
    PR_INTERNET_REFERENCES,
    PR_IN_REPLY_TO_ID,
    PR_MESSAGE_CLASS,
    PR_MESSAGE_DELIVERY_TIME,
    PR_RECIPIENT_TYPE,
    PR_RTF_COMPRESSED,
    PR_SENDER_EMAIL_ADDRESS,
    PR_SENDER_NAME,
    PR_SENDER_SMTP_ADDRESS,
    PR_SMTP_ADDRESS,
    PR_SUBJECT,
    PR_TRANSPORT_MESSAGE_HEADERS,
    export_embedded,
    open_msg,
)

DEFAULT_MAX_DEPTH = 5
_IMAGE_EXTS = {"png", "jpg", "jpeg", "gif", "tif", "tiff", "bmp"}


class EncryptedEmailError(Exception):
    """S/MIME-encrypted content that can't be read without the key."""


# --------------------------------------------------------------------------- #
# Normalized email record
# --------------------------------------------------------------------------- #


@dataclass
class EmailAttachment:
    file_name: str | None
    data: bytes | None  # None when the attachment can't be read (web/reference attachment)
    mime_type: str | None = None
    content_id: str | None = None
    inline: bool = False
    note: str | None = None  # why data is None


@dataclass
class EmailRecord:
    email_format: str  # "eml" or "msg"
    message_class: str | None = None  # .msg only: IPM.Note, IPM.Appointment, IPM.Note.SMIME.MultipartSigned, ...
    subject: str | None = None
    sender: str | None = None
    to: list[str] = field(default_factory=list)
    cc: list[str] = field(default_factory=list)
    date: datetime | None = None
    message_id: str | None = None
    in_reply_to: str | None = None
    references: str | None = None
    body_text: str | None = None
    body_html: str | None = None
    body_source: str = "none"  # "plain", "html", "rtf", or "none"
    attachments: list[EmailAttachment] = field(default_factory=list)

    def meta(self) -> dict:
        return {
            "email_format": self.email_format,
            "message_class": self.message_class,
            "subject": self.subject,
            "from": self.sender,
            "to": self.to,
            "cc": self.cc,
            "date": self.date.isoformat() if self.date else None,
            "message_id": self.message_id,
            "in_reply_to": self.in_reply_to,
            "references": self.references,
            "body_source": self.body_source,
            "attachment_count": len(self.attachments),
        }


# --------------------------------------------------------------------------- #
# Text helpers (deterministic, no LLM)
# --------------------------------------------------------------------------- #


class _HTMLText(HTMLParser):
    _BLOCK = {"p", "div", "br", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "table", "blockquote", "hr"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style", "head"):
            self._skip += 1
        elif tag in self._BLOCK:
            self.parts.append("\n")
        elif tag == "img":
            alt = dict(attrs).get("alt")
            if alt:
                self.parts.append(f"[image: {alt}]")

    def handle_endtag(self, tag):
        if tag in ("script", "style", "head") and self._skip:
            self._skip -= 1
        elif tag in self._BLOCK:
            self.parts.append("\n")
        elif tag in ("td", "th"):
            self.parts.append("\t")

    def handle_data(self, data):
        if not self._skip:
            self.parts.append(data)


def html_to_text(html: str) -> str:
    p = _HTMLText()
    p.feed(html)
    p.close()
    text = "".join(p.parts)
    text = re.sub(r"[ \t\xa0]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


_RTF_SKIP_DESTS = {"fonttbl", "colortbl", "stylesheet", "info", "pict", "object", "header", "footer",
                   "listtable", "listoverridetable", "rsidtbl", "generator", "themedata", "datastore"}
_RTF_TOKEN = re.compile(r"\\([a-zA-Z]+)(-?\d+)? ?|\\'([0-9a-fA-F]{2})|\\(.)|([{}])|([^\\{}]+)", re.S)


def strip_rtf(rtf: str) -> str:
    """Plain text from RTF (the body of RTF-only .msg files). HTML encapsulated in
    RTF (``\\fromhtml``) comes out as its plain-text rendering."""
    out: list[str] = []
    stack: list[bool] = []
    skipping = False
    uc = 1  # replacement characters after each \uN (\ucN changes it)
    pending_skip = 0
    for word, arg, hexch, sym, brace, text in _RTF_TOKEN.findall(rtf):
        if pending_skip and (hexch or text):
            if text:
                text = text[pending_skip:]
                pending_skip = 0
            else:
                pending_skip -= 1
                continue
        if brace == "{":
            stack.append(skipping)
        elif brace == "}":
            skipping = stack.pop() if stack else False
        elif sym:
            if sym == "*":
                skipping = True
            elif not skipping and sym in "\\{}":
                out.append(sym)
            elif not skipping and sym == "~":
                out.append(" ")
        elif word:
            if word in _RTF_SKIP_DESTS:
                skipping = True
            elif skipping:
                continue
            elif word in ("par", "line", "row"):
                out.append("\n")
            elif word in ("tab", "cell"):
                out.append("\t")
            elif word == "uc" and arg:
                uc = int(arg)
            elif word == "u" and arg:
                out.append(chr(int(arg) % 65536))
                pending_skip = uc
        elif hexch and not skipping:
            out.append(bytes.fromhex(hexch).decode("cp1252", "replace"))
        elif text and not skipping:
            out.append(text.replace("\r", "").replace("\n", ""))
    return re.sub(r"\n{3,}", "\n\n", "".join(out)).strip()


_QUOTE_START = re.compile(
    r"^(-{2,}\s*Original Message\s*-{2,}"
    r"|-{2,}\s*Forwarded message\s*-{2,}"
    r"|On .{4,200}wrote:"
    r"|From: .+\n(Sent|Date): .+"
    r"|>.*)$",
    re.M | re.I,
)


def quote_start(body: str | None) -> int | None:
    """Character offset where quoted reply/forward history starts, if any.
    The text is kept; Silver can use the offset to separate it."""
    if not body:
        return None
    m = _QUOTE_START.search(body)
    return m.start() if m else None


def _decode_text_part(part) -> str:
    try:
        return part.get_content()
    except (LookupError, UnicodeDecodeError, KeyError):
        payload = part.get_payload(decode=True) or b""
        return payload.decode(part.get_content_charset() or "utf-8", "replace")


def _parse_date(value) -> datetime | None:
    if not value:
        return None
    try:
        return parsedate_to_datetime(str(value))
    except (TypeError, ValueError, IndexError):
        return None


def _addresses(values) -> list[str]:
    return [f"{n} <{a}>" if n else a for n, a in getaddresses([str(v) for v in values if v]) if a or n]


# --------------------------------------------------------------------------- #
# Parsers: .eml and .msg -> EmailRecord
# --------------------------------------------------------------------------- #


def parse_eml(data: bytes) -> EmailRecord:
    msg: EmailMessage = email.message_from_bytes(data, policy=email.policy.default)
    ctype = msg.get_content_type()
    if ctype in ("application/pkcs7-mime", "application/x-pkcs7-mime", "multipart/encrypted"):
        raise EncryptedEmailError(ctype)

    plain = msg.get_body(preferencelist=("plain",))
    html = msg.get_body(preferencelist=("html",))
    rec = EmailRecord(
        email_format="eml",
        subject=msg.get("Subject"),
        sender=(_addresses(msg.get_all("From", [])) or [None])[0],
        to=_addresses(msg.get_all("To", [])),
        cc=_addresses(msg.get_all("Cc", [])),
        date=_parse_date(msg.get("Date")),
        message_id=msg.get("Message-ID"),
        in_reply_to=msg.get("In-Reply-To"),
        references=msg.get("References"),
    )
    if plain is not None:
        rec.body_text, rec.body_source = _decode_text_part(plain), "plain"
    if html is not None:
        rec.body_html = _decode_text_part(html)
        if rec.body_text is None:
            rec.body_text, rec.body_source = html_to_text(rec.body_html), "html"

    body_parts = {id(p) for p in (plain, html) if p is not None}

    def visit(part) -> None:
        ptype = part.get_content_type()
        if ptype == "message/rfc822":
            inner = part.get_payload(0) if part.is_multipart() else part.get_content()
            name = part.get_filename() or f"{inner.get('Subject') or 'attached-email'}.eml"
            rec.attachments.append(EmailAttachment(name, inner.as_bytes(), "message/rfc822"))
            return
        if part.is_multipart():
            for sub in part.iter_parts():
                visit(sub)
            return
        if id(part) in body_parts:
            return
        cid = (part.get("Content-ID") or "").strip("<> ") or None
        disposition = part.get_content_disposition()
        inline = disposition == "inline" or (cid is not None and disposition != "attachment")
        rec.attachments.append(
            EmailAttachment(part.get_filename(), part.get_payload(decode=True) or b"", ptype, cid, inline)
        )

    visit(msg)
    return rec


_ATTACH_KINDS = {2: "by_reference", 3: "by_reference", 4: "by_reference", 6: "ole_object", 7: "web_reference"}


def _mapi_address(name: str | None, address: str | None) -> str | None:
    if address and name and name != address:
        return f"{name} <{address}>"
    return address or name


def parse_msg(data: bytes) -> EmailRecord:
    msg = open_msg(data)
    cls = msg.get(PR_MESSAGE_CLASS) or ""
    if cls.upper().startswith("IPM.NOTE.SMIME") and "SIGNED" not in cls.upper():
        raise EncryptedEmailError(cls)
    headers = email.parser.HeaderParser(policy=email.policy.default).parsestr(
        msg.get(PR_TRANSPORT_MESSAGE_HEADERS) or "")

    to, cc = [], []
    for r in msg.recipients():
        addr = _mapi_address(r.get(PR_DISPLAY_NAME), r.get(PR_SMTP_ADDRESS) or r.get(PR_EMAIL_ADDRESS))
        kind = r.get(PR_RECIPIENT_TYPE)  # 1 To, 2 Cc, 3 Bcc
        if addr and kind == 2:
            cc.append(addr)
        elif addr and kind in (1, None):
            to.append(addr)
    sender = _mapi_address(msg.get(PR_SENDER_NAME),
                           msg.get(PR_SENDER_SMTP_ADDRESS) or msg.get(PR_SENDER_EMAIL_ADDRESS))
    rec = EmailRecord(
        email_format="msg",
        message_class=cls or None,
        subject=msg.get(PR_SUBJECT) or headers.get("Subject"),
        sender=(_addresses(headers.get_all("From", [])) or _addresses([sender]) or [None])[0],
        to=_addresses(to) or _addresses(headers.get_all("To", [])),
        cc=_addresses(cc) or _addresses(headers.get_all("Cc", [])),
        date=(_parse_date(headers.get("Date")) or msg.get(PR_CLIENT_SUBMIT_TIME)
              or msg.get(PR_MESSAGE_DELIVERY_TIME)),
        message_id=msg.get(PR_INTERNET_MESSAGE_ID) or headers.get("Message-ID"),
        in_reply_to=msg.get(PR_IN_REPLY_TO_ID) or headers.get("In-Reply-To"),
        references=msg.get(PR_INTERNET_REFERENCES) or headers.get("References"),
    )

    atts = msg.attachments()
    if "SIGNED" in cls.upper() and atts and isinstance(atts[0].get(PR_ATTACH_DATA), bytes):
        # A signed .msg carries the whole signed MIME entity as its one attachment.
        inner = parse_eml(atts[0].get(PR_ATTACH_DATA))
        rec.body_text, rec.body_html, rec.body_source = inner.body_text, inner.body_html, inner.body_source
        rec.attachments = inner.attachments
        return rec

    html = msg.get(PR_HTML)
    if html:
        rec.body_html = html.decode(msg.codec, "replace") if isinstance(html, bytes) else html
    plain = msg.get(PR_BODY)
    rtf = msg.get(PR_RTF_COMPRESSED)
    if plain and plain.strip():
        rec.body_text, rec.body_source = plain, "plain"
    elif rec.body_html:
        rec.body_text, rec.body_source = html_to_text(rec.body_html), "html"
    elif isinstance(rtf, bytes) and rtf:
        rec.body_text, rec.body_source = strip_rtf(compressed_rtf.decompress(rtf).decode("cp1252", "replace")), "rtf"

    html_text = rec.body_html or ""
    for att in atts:
        method = att.get(PR_ATTACH_METHOD) or ATTACH_BY_VALUE
        name = att.get(PR_ATTACH_LONG_FILENAME) or att.get(PR_ATTACH_FILENAME) or att.get(PR_DISPLAY_NAME)
        mime = att.get(PR_ATTACH_MIME_TAG)
        payload = att.get(PR_ATTACH_DATA)
        if method == ATTACH_EMBEDDED_MSG:
            inner = att.embedded()
            rec.attachments.append(EmailAttachment(f"{inner.get(PR_SUBJECT) or 'attached-email'}.msg",
                                                   export_embedded(att), "application/vnd.ms-outlook"))
        elif method == ATTACH_BY_VALUE and isinstance(payload, bytes):
            cid = att.get(PR_ATTACH_CONTENT_ID)
            inline = (bool(att.get(PR_ATTACHMENT_HIDDEN)) or bool((att.get(PR_ATTACH_FLAGS) or 0) & ATTACH_MHTML_REF)
                      or bool(cid and f"cid:{cid}" in html_text))
            rec.attachments.append(EmailAttachment(name, payload, mime, cid, inline))
        else:  # by reference, web link, or OLE object: nothing to extract
            rec.attachments.append(EmailAttachment(name, None, mime, note=_ATTACH_KINDS.get(method, f"method_{method}")))
    return rec


def parse_email(data: bytes, email_format: str) -> EmailRecord:
    return parse_msg(data) if email_format == "msg" else parse_eml(data)


# --------------------------------------------------------------------------- #
# Unpacking -> manifest rows
# --------------------------------------------------------------------------- #


@dataclass
class PreparedItem:
    row: ManifestRow
    content: bytes | None  # bytes to write at row.path; None for the root (already in the volume)


def _body_document(rec: EmailRecord) -> tuple[str, int | None]:
    """The body document (a short header block, then the body as-is) and the
    offset in it where quoted history starts, if any."""
    lines = [f"From: {rec.sender or ''}", f"To: {', '.join(rec.to)}"]
    if rec.cc:
        lines.append(f"Cc: {', '.join(rec.cc)}")
    lines += [f"Date: {rec.date.isoformat() if rec.date else ''}", f"Subject: {rec.subject or ''}", "", ""]
    header = "\n".join(lines)
    qs = quote_start(rec.body_text)
    return header + (rec.body_text or ""), (len(header) + qs if qs is not None else None)


def unpack_email(
    data: bytes,
    file_name: str,
    root_path: str,
    out_dir: str,
    max_depth: int = DEFAULT_MAX_DEPTH,
) -> list[PreparedItem]:
    """Manifest rows for one root file and, if it's an email, everything inside it.

    Any landing file can be passed: a loose PDF gets its one root row (so the
    manifest lists every file and duplicates can be matched against it); an
    email is unpacked recursively.

    ``root_path`` is where the file sits in the volume; ``out_dir`` is where
    extracted children go: ``<out_dir>/<root_file_id>/<file_id>/<file_name>``.
    Each file gets its own folder because a nested email is both a file and the
    parent of other files; ``member_path`` and ``parent_file_id`` keep the
    hierarchy.
    """
    root_id = make_file_id(root_path)
    items: list[PreparedItem] = []

    def child_path(member: str, name: str) -> str:
        return f"{out_dir.rstrip('/')}/{root_id}/{make_file_id(root_path, member)}/{name}"

    def add_file(blob: bytes | None, name: str, member: str, parent_id: str | None, depth: int,
                 mime_hint: str | None = None, flags: list[str] | None = None,
                 skip: str | None = None, meta: dict | None = None) -> None:
        path = root_path if depth == 0 else child_path(member, name)
        ext = sniff_ext(blob, name, mime_hint) if blob is not None else None
        route, skip_r, route_flags = route_for(ext, len(blob) if blob is not None else None)
        row = ManifestRow(
            file_id=make_file_id(root_path, member),
            root_file_id=root_id,
            parent_file_id=parent_id,
            depth=depth,
            member_path=member,
            path=path,
            file_name=name,
            ext=ext,
            mime_type=mime_for(ext, mime_hint),
            size_bytes=len(blob) if blob is not None else None,
            route=route,
            skip_reason=skip or skip_r,
            flags=[*(flags or []), *route_flags],
            content_sha256=sha256(blob) if blob is not None else None,
            source_meta=meta or {},
        )
        items.append(PreparedItem(row, None if depth == 0 else blob))
        if route == ROUTE_EMAIL and row.skip_reason is None:
            expand(blob, ext, row, member, depth)

    def expand(blob: bytes, fmt: str, email_row: ManifestRow, member: str, depth: int) -> None:
        if depth >= max_depth:
            email_row.skip_reason = SKIP_DEPTH_LIMIT
            return
        try:
            rec = parse_email(blob, fmt)
        except EncryptedEmailError as e:
            email_row.skip_reason = SKIP_ENCRYPTED
            email_row.source_meta["error"] = str(e)
            return
        except Exception as e:  # one bad file must not stop the batch; recorded on its row
            email_row.skip_reason = SKIP_PARSE_ERROR
            email_row.source_meta["error"] = f"{type(e).__name__}: {e}"
            return
        email_row.source_meta.update(rec.meta())
        prefix = f"{member}/" if member else ""

        body_doc, body_quote_start = _body_document(rec)
        body = body_doc.encode("utf-8")
        body_member = f"{prefix}body.txt"
        items.append(PreparedItem(
            ManifestRow(
                file_id=make_file_id(root_path, body_member),
                root_file_id=root_id,
                parent_file_id=email_row.file_id,
                depth=depth + 1,
                member_path=body_member,
                path=child_path(body_member, "body.txt"),
                file_name="body.txt",
                ext="txt",
                mime_type="text/plain",
                size_bytes=len(body),
                route=ROUTE_TEXT,
                content_sha256=sha256(body),
                source_meta={"body_of": email_row.file_id, "body_source": rec.body_source,
                             "quote_start": body_quote_start},
            ),
            body,
        ))

        taken: set[str] = {"body.txt"}
        for i, att in enumerate(rec.attachments, start=1):
            fallback = f"attachment-{i}"
            name = unique_name(safe_name(att.file_name, fallback), taken)
            att_member = f"{prefix}attachments/{name}"
            if att.data is None:
                add_file(None, name, att_member, email_row.file_id, depth + 1, att.mime_type,
                         skip=SKIP_UNSUPPORTED_ATTACHMENT, meta={"attachment_kind": att.note})
                continue
            flags = []
            meta = {"content_id": att.content_id} if att.content_id else {}
            if att.inline and sniff_ext(att.data, name, att.mime_type) in _IMAGE_EXTS:
                flags.append(FLAG_INLINE_IMAGE)
            add_file(att.data, name, att_member, email_row.file_id, depth + 1, att.mime_type, flags, meta=meta)

    add_file(data, file_name, "", None, 0)
    return items
