"""The prepared-file manifest: one row per file to process, including files
extracted from containers (email attachments, embedded emails, email bodies).

Every preparation pattern (email, Excel, audio) writes rows in this shape, so
Bronze reads one uniform input whatever the original format was. Pure Python:
no Spark here, so the rules are unit-testable locally.

Rules:
- Preparation keeps everything. Nothing is dropped because it looks unimportant;
  inline images, duplicates, and quoted replies stay, marked with ``flags``.
  ``skip_reason`` is only for files that can't be processed.
- ``file_id`` is stable: a hash of the root file's path and the member path
  inside it, so reruns produce the same ids.
- Routing is decided from the content (magic bytes), falling back to the
  extension, never from the extension alone.
"""

from __future__ import annotations

import hashlib
import io
import json
import mimetypes
import re
import zipfile
from dataclasses import asdict, dataclass, field
from pathlib import PurePosixPath

PREPARER_VERSION = "0.1.0"

# Routes: which Bronze stage handles the file next.
ROUTE_EMAIL = "email"  # container: unpacked by the email pattern
ROUTE_PARSE = "parse"  # ai_parse_document
ROUTE_EXCEL = "excel"  # Excel pattern
ROUTE_TRANSCRIBE = "transcribe"  # ai_transcribe
ROUTE_TEXT = "text"  # already text (email bodies, txt, html, json, xml, ...)
ROUTE_UNSUPPORTED = "unsupported"
ROUTES = (ROUTE_EMAIL, ROUTE_PARSE, ROUTE_EXCEL, ROUTE_TRANSCRIBE, ROUTE_TEXT, ROUTE_UNSUPPORTED)

# Flags: markers for later layers. Nothing flagged is dropped.
FLAG_INLINE_IMAGE = "inline_image"
FLAG_DUPLICATE_OF = "duplicate_of:"  # + canonical file_id
FLAG_NEEDS_TRANSCODE = "needs_transcode"  # audio format ai_transcribe doesn't take
FLAG_EXCEL_VISUAL_CONTENT = "excel_visual_content"  # gap: images/charts not processed (requirements say they exist)

# Rows later stages add under a root (Excel Markdown, audio parts and conversions, transcripts)
# carry one of these source_meta keys; the email/preparation step doesn't own them.
DOWNSTREAM_META_KEYS = ("part_of", "markdown_of", "transcript_of")
# Flags the preparation step sets itself; any other flag on a row came from a later stage.
PREPARER_FLAGS = (FLAG_INLINE_IMAGE, FLAG_NEEDS_TRANSCODE)
# Routes whose skip_reason is set by a later stage (Excel: encrypted / parse_error; audio gaps).
DOWNSTREAM_SKIP_ROUTES = ("excel", "transcribe")

# Skip reasons: the file can't be processed as it is.
SKIP_OVER_100MB = "over_100mb"  # ai_parse_document input limit
SKIP_ENCRYPTED = "encrypted"
SKIP_UNSUPPORTED_FORMAT = "unsupported_format"
SKIP_UNSUPPORTED_ATTACHMENT = "unsupported_attachment"  # e.g. Outlook web/reference attachment
SKIP_DEPTH_LIMIT = "depth_limit"
SKIP_PARSE_ERROR = "parse_error"
SKIP_AUDIO_TOO_SHORT = "audio_too_short"  # nothing to transcribe (under a fraction of a second)
SKIP_AUDIO_FORMAT = "audio_format_not_supported"  # ai_transcribe rejects it; converting needs a codec library
SKIP_AUDIO_OVER_LIMIT = "audio_over_call_limit"  # over 1 hour / 512 MB and can't be split without re-encoding

PARSE_MAX_BYTES = 100 * 1024 * 1024

# ext -> route. ai_parse_document: PDF, images, DOC/DOCX, PPT/PPTX.
# ai_transcribe: MP3, WAV, FLAC, Opus, M4A.
_EXT_ROUTE = {
    **dict.fromkeys(["pdf", "doc", "docx", "ppt", "pptx", "png", "jpg", "jpeg", "tif", "tiff"], ROUTE_PARSE),
    **dict.fromkeys(["xlsx", "xlsm", "xls", "csv"], ROUTE_EXCEL),
    **dict.fromkeys(["mp3", "wav", "flac", "opus", "m4a"], ROUTE_TRANSCRIBE),
    **dict.fromkeys(["aiff", "aif", "wma", "aac", "ogg", "amr"], ROUTE_TRANSCRIBE),  # + needs_transcode
    **dict.fromkeys(["txt", "html", "htm", "rtf", "json", "xml", "md"], ROUTE_TEXT),
    **dict.fromkeys(["eml", "msg"], ROUTE_EMAIL),
}
_TRANSCODE_EXTS = {"aiff", "aif", "wma", "aac", "ogg", "amr"}

_MIME_OVERRIDES = {
    "eml": "message/rfc822",
    "msg": "application/vnd.ms-outlook",
    "m4a": "audio/mp4",
    "opus": "audio/ogg",
    "xlsm": "application/vnd.ms-excel.sheet.macroEnabled.12",
}

COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("root_file_id", "STRING"),
    ("parent_file_id", "STRING"),
    ("depth", "INT"),
    ("member_path", "STRING"),
    ("path", "STRING"),
    ("file_name", "STRING"),
    ("ext", "STRING"),
    ("mime_type", "STRING"),
    ("size_bytes", "BIGINT"),
    ("route", "STRING"),
    ("skip_reason", "STRING"),
    ("flags", "ARRAY<STRING>"),
    ("content_sha256", "STRING"),
    ("source_meta", "STRING"),
    ("preparer_version", "STRING"),
]
"""Columns a preparer writes, in order. ``source_meta`` is a JSON string; Bronze
reads it with ``parse_json`` (VARIANT) or ``from_json``."""

ROW_DDL = ", ".join(f"{n} {t}" for n, t in COLUMNS)
"""Schema of the rows a preparer emits (e.g. the ``mapInPandas`` output)."""

TABLE_DDL = ROW_DDL + ", prepared_at TIMESTAMP"
"""The manifest table: the rows plus ``prepared_at``, set by the job."""


@dataclass
class ManifestRow:
    file_id: str
    root_file_id: str
    parent_file_id: str | None
    depth: int
    member_path: str
    path: str
    file_name: str
    ext: str | None
    mime_type: str | None
    size_bytes: int | None
    route: str
    skip_reason: str | None = None
    flags: list[str] = field(default_factory=list)
    content_sha256: str | None = None
    source_meta: dict = field(default_factory=dict)
    preparer_version: str = PREPARER_VERSION

    def to_record(self) -> dict:
        """A dict with one key per ``COLUMNS`` entry."""
        rec = asdict(self)
        rec["source_meta"] = json.dumps(self.source_meta, default=str, sort_keys=True)
        return rec


def make_file_id(root_path: str, member_path: str = "") -> str:
    """Stable id: the same root path and member path always give the same id."""
    return hashlib.sha256(f"{root_path}\x00{member_path}".encode("utf-8")).hexdigest()[:32]


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


_UNSAFE = re.compile(r"[\x00-\x1f/\\:*?\"<>|]+")


def safe_name(name: str | None, fallback: str) -> str:
    """A file name safe to write into a volume: no path parts or control chars."""
    name = (name or "").replace("\\", "/").split("/")[-1].strip()
    name = _UNSAFE.sub("_", name).strip(" .")
    return name[:200] or fallback


def unique_name(name: str, taken: set[str]) -> str:
    """``name``, or ``name-2.ext``, ``name-3.ext``... if already used in this container."""
    if name not in taken:
        taken.add(name)
        return name
    p = PurePosixPath(name)
    i = 2
    while f"{p.stem}-{i}{p.suffix}" in taken:
        i += 1
    out = f"{p.stem}-{i}{p.suffix}"
    taken.add(out)
    return out


def _zip_kind(data: bytes) -> str:
    try:
        names = zipfile.ZipFile(io.BytesIO(data)).namelist()
    except zipfile.BadZipFile:
        return "zip"
    if any(n.startswith("word/") for n in names):
        return "docx"
    if any(n.startswith("ppt/") for n in names):
        return "pptx"
    if any(n.startswith("xl/") for n in names):
        return "xlsm" if any(n.endswith("vbaProject.bin") for n in names) else "xlsx"
    return "zip"


def _ole_kind(data: bytes, ext_hint: str | None) -> str:
    if ext_hint in {"msg", "doc", "xls", "ppt"}:
        return ext_hint
    import olefile  # BSD; installed by the email job (only that job sniffs OLE files without a name)

    try:
        ole = olefile.OleFileIO(io.BytesIO(data))
    except OSError:
        return ext_hint or "ole"
    with ole:
        if ole.exists("__properties_version1.0"):
            return "msg"
        if ole.exists("WordDocument"):
            return "doc"
        if ole.exists("Workbook") or ole.exists("Book"):
            return "xls"
        if ole.exists("PowerPoint Document"):
            return "ppt"
    return ext_hint or "ole"


_HEADER_LINE = re.compile(rb"^[A-Za-z][A-Za-z0-9-]{1,40}:[ \t]", re.M)
_EMAIL_HEADERS = (b"from:", b"subject:", b"received:", b"mime-version:", b"message-id:", b"date:", b"to:")


def _looks_like_eml(head: bytes) -> bool:
    top = head[:4096].lstrip()
    first_block = top.split(b"\r\n\r\n", 1)[0].split(b"\n\n", 1)[0]
    lines = [ln for ln in first_block.splitlines() if ln.strip()]
    if not lines or not _HEADER_LINE.match(lines[0]):
        return False
    known = sum(1 for ln in lines if ln.lower().startswith(_EMAIL_HEADERS))
    return known >= 2


def sniff_ext(data: bytes, file_name: str | None = None, mime_hint: str | None = None) -> str | None:
    """The file's real type as an extension, from its content first."""
    ext_hint = PurePosixPath(file_name or "").suffix.lower().lstrip(".") or None
    head = data[:16]
    if head.startswith(b"%PDF"):
        return "pdf"
    if head.startswith(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"):
        return _ole_kind(data, ext_hint)
    if head.startswith(b"PK\x03\x04"):
        return _zip_kind(data)
    if head.startswith(b"\x89PNG"):
        return "png"
    if head.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if head.startswith((b"II*\x00", b"MM\x00*")):
        return "tif"
    if head.startswith(b"GIF8"):
        return "gif"
    if head.startswith(b"ID3") or head[:2] in (b"\xff\xfb", b"\xff\xf3", b"\xff\xf2"):
        return "mp3"
    if head.startswith(b"RIFF") and data[8:12] == b"WAVE":
        return "wav"
    if head.startswith(b"fLaC"):
        return "flac"
    if head.startswith(b"OggS"):
        return "opus" if b"OpusHead" in data[:128] else "ogg"
    if data[4:8] == b"ftyp":
        return "m4a" if data[8:12] in (b"M4A ", b"M4B ") or ext_hint == "m4a" else (ext_hint or "mp4")
    if head.startswith(b"FORM") and data[8:12] in (b"AIFF", b"AIFC"):
        return "aiff"
    if head.lstrip().startswith(b"{\\rtf"):
        return "rtf"
    if (mime_hint or "").lower() == "message/rfc822" or _looks_like_eml(data):
        return "eml"
    low = data[:512].lstrip().lower()
    if low.startswith((b"<!doctype html", b"<html")):
        return "html"
    return ext_hint


def mime_for(ext: str | None, mime_hint: str | None = None) -> str | None:
    if ext in _MIME_OVERRIDES:
        return _MIME_OVERRIDES[ext]
    guessed = mimetypes.guess_type(f"x.{ext}")[0] if ext else None
    return guessed or mime_hint


def route_for(ext: str | None, size_bytes: int | None) -> tuple[str, str | None, list[str]]:
    """(route, skip_reason, flags) for a file of this type and size."""
    route = _EXT_ROUTE.get(ext or "", ROUTE_UNSUPPORTED)
    flags: list[str] = []
    skip = None
    if route == ROUTE_UNSUPPORTED:
        skip = SKIP_UNSUPPORTED_FORMAT
    elif route == ROUTE_PARSE and size_bytes is not None and size_bytes > PARSE_MAX_BYTES:
        skip = SKIP_OVER_100MB
    if ext in _TRANSCODE_EXTS:
        flags.append(FLAG_NEEDS_TRANSCODE)
    return route, skip, flags


def flag_duplicates(rows: list[ManifestRow]) -> list[ManifestRow]:
    """Mark rows whose content already appears in another row.

    The canonical copy is the shallowest one (a loose file beats an attachment),
    then the first by root file path and member path, so the choice doesn't
    depend on the hashed folder names children are written to. Duplicates keep
    their row and get ``duplicate_of:<canonical file_id>``; nothing is removed.
    """
    root_paths = {r.root_file_id: r.path for r in rows if r.depth == 0}
    by_hash: dict[str, list[ManifestRow]] = {}
    for r in rows:
        if r.content_sha256:
            by_hash.setdefault(r.content_sha256, []).append(r)
    for group in by_hash.values():
        if len(group) < 2:
            continue
        canonical = min(group, key=lambda r: (r.depth, root_paths.get(r.root_file_id, ""), r.member_path))
        for r in group:
            tag = FLAG_DUPLICATE_OF + canonical.file_id
            if r is not canonical and tag not in r.flags:
                r.flags.append(tag)
    return rows


def preparer_owned_sql(alias: str = "") -> str:
    """SQL condition: the row was written by the preparation step, not a later stage."""
    return " AND ".join(f"get_json_object({alias}source_meta, '$.{k}') IS NULL" for k in DOWNSTREAM_META_KEYS)


def replace_prepared_sql(table: str, staging: str) -> list[str]:
    """Statements that replace the rows of re-prepared roots with the rows in ``staging``
    (same columns as ``table``), without losing what later stages added:

    1. carry over, onto unchanged files (same ``file_id`` and ``content_sha256``), the
       skip reason a later stage set (Excel and audio rows only) with its ``error``, and
       flags other stages added (e.g. ``excel_visual_content``);
    2. delete only the preparer's own rows of those roots (rows with a
       DOWNSTREAM_META_KEYS key stay, e.g. Excel Markdown and transcripts);
    3. insert the staged rows.
    """
    roots = f"SELECT DISTINCT root_file_id FROM {staging}"
    own_flags = ", ".join(f"'{f}'" for f in PREPARER_FLAGS)
    later_flags = (f"filter(coalesce(o.flags, array()), f -> NOT array_contains(array({own_flags}), f) "
                   f"AND NOT startswith(f, '{FLAG_DUPLICATE_OF}'))")
    flags = f"array_distinct(concat(coalesce(s.flags, array()), {later_flags}))"
    routes = ", ".join(f"'{r}'" for r in DOWNSTREAM_SKIP_ROUTES)
    keep_error = ("CASE WHEN get_json_object(o.source_meta, '$.error') IS NULL THEN s.source_meta ELSE "
                  "to_json(map_concat(coalesce(from_json(s.source_meta, 'MAP<STRING, STRING>'), map()), "
                  "map('error', get_json_object(o.source_meta, '$.error')))) END")
    cols = ", ".join(n for n, _ in COLUMNS)
    return [
        f"""MERGE INTO {staging} s
USING (SELECT file_id, content_sha256, skip_reason, flags, source_meta FROM {table}
       WHERE root_file_id IN ({roots}) AND {preparer_owned_sql()}) o
ON s.file_id = o.file_id AND s.content_sha256 <=> o.content_sha256
WHEN MATCHED AND s.skip_reason IS NULL AND o.skip_reason IS NOT NULL AND s.route IN ({routes}) THEN
  UPDATE SET skip_reason = o.skip_reason, source_meta = {keep_error}, flags = {flags}
WHEN MATCHED THEN UPDATE SET flags = {flags}""",
        f"DELETE FROM {table} WHERE root_file_id IN ({roots}) AND {preparer_owned_sql()}",
        f"INSERT INTO {table} SELECT {cols}, prepared_at FROM {staging}",
    ]


def duplicate_merge_sql(table: str) -> str:
    """SQL that re-flags duplicates across the whole manifest table, with the same
    rule as ``flag_duplicates``: order copies by depth, then root path, then member
    path; every copy but the first gets ``duplicate_of:<file_id>``."""
    return f"""
MERGE INTO {table} t
USING (
  WITH roots AS (SELECT root_file_id, path AS root_path FROM {table} WHERE depth = 0),
  ranked AS (
    SELECT f.file_id,
           first_value(f.file_id) OVER (
             PARTITION BY f.content_sha256
             ORDER BY f.depth, coalesce(r.root_path, ''), f.member_path) AS canonical
    FROM {table} f LEFT JOIN roots r USING (root_file_id)
    WHERE f.content_sha256 IS NOT NULL
  )
  SELECT file_id, CASE WHEN file_id <> canonical THEN canonical END AS dup FROM ranked
) s
ON t.file_id = s.file_id
WHEN MATCHED THEN UPDATE SET flags = concat(
  filter(coalesce(t.flags, array()), x -> NOT startswith(x, '{FLAG_DUPLICATE_OF}')),
  CASE WHEN s.dup IS NULL THEN array() ELSE array(concat('{FLAG_DUPLICATE_OF}', s.dup)) END)
"""
