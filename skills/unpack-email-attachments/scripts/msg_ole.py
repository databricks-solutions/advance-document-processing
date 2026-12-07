"""Outlook .msg files without a GPL dependency.

A .msg file is an OLE compound file ([MS-CFB]) holding MAPI properties
([MS-OXMSG]). This module reads those properties with ``olefile`` (BSD), and
writes an embedded message out as a standalone .msg with a small compound-file
writer (standard library only).

    msg = open_msg(data)                # MsgPart for the top-level message
    msg.get(PR_SUBJECT)                 # a property's value, or None
    for att in msg.attachments():       # MsgPart per attachment storage
        if att.get(PR_ATTACH_METHOD) == ATTACH_EMBEDDED_MSG:
            data = export_embedded(att)     # bytes of a standalone .msg
"""

from __future__ import annotations

import io
import math
import struct
from datetime import datetime, timedelta, timezone

import olefile

# Property types
PT_SHORT, PT_LONG, PT_BOOLEAN, PT_OBJECT = 0x0002, 0x0003, 0x000B, 0x000D
PT_STRING8, PT_UNICODE, PT_SYSTIME, PT_BINARY = 0x001E, 0x001F, 0x0040, 0x0102

# Property ids
PR_MESSAGE_CLASS = 0x001A
PR_SUBJECT = 0x0037
PR_CLIENT_SUBMIT_TIME = 0x0039
PR_TRANSPORT_MESSAGE_HEADERS = 0x007D
PR_RECIPIENT_TYPE = 0x0C15
PR_SENDER_NAME = 0x0C1A
PR_SENDER_EMAIL_ADDRESS = 0x0C1F
PR_DISPLAY_CC = 0x0E03
PR_DISPLAY_TO = 0x0E04
PR_MESSAGE_DELIVERY_TIME = 0x0E06
PR_BODY = 0x1000
PR_RTF_COMPRESSED = 0x1009
PR_HTML = 0x1013
PR_INTERNET_MESSAGE_ID = 0x1035
PR_INTERNET_REFERENCES = 0x1039
PR_IN_REPLY_TO_ID = 0x1042
PR_DISPLAY_NAME = 0x3001
PR_EMAIL_ADDRESS = 0x3003
PR_ATTACH_DATA = 0x3701
PR_ATTACH_FILENAME = 0x3704
PR_ATTACH_METHOD = 0x3705
PR_ATTACH_LONG_FILENAME = 0x3707
PR_ATTACH_MIME_TAG = 0x370E
PR_ATTACH_CONTENT_ID = 0x3712
PR_ATTACH_FLAGS = 0x3714
PR_SMTP_ADDRESS = 0x39FE
PR_INTERNET_CPID = 0x3FDE
PR_MESSAGE_CODEPAGE = 0x3FFD
PR_SENDER_SMTP_ADDRESS = 0x5D01
PR_ATTACHMENT_HIDDEN = 0x7FFE

# PR_ATTACH_METHOD values
ATTACH_BY_VALUE, ATTACH_EMBEDDED_MSG, ATTACH_OLE = 1, 5, 6
ATTACH_MHTML_REF = 0x4  # PR_ATTACH_FLAGS: referenced from the HTML body

_PROPS = "__properties_version1.0"
_NAMEID = "__nameid_version1.0"
_EMBEDDED = f"__substg1.0_{PR_ATTACH_DATA:04X}{PT_OBJECT:04X}"
# Bytes before the property entries in __properties_version1.0 ([MS-OXMSG] 2.4.1)
_HEADER_TOP, _HEADER_EMBEDDED, _HEADER_SUB = 32, 24, 8

_CODECS = {65001: "utf-8", 1200: "utf-16-le", 20127: "ascii", 28591: "latin-1", 28592: "iso8859_2",
           28605: "iso8859_15", 50220: "iso2022_jp", 51932: "euc_jp", 936: "gbk", 949: "cp949", 950: "big5"}
_FILETIME_EPOCH = datetime(1601, 1, 1, tzinfo=timezone.utc)


def codec_for(codepage: int | None) -> str:
    if not codepage:
        return "cp1252"
    name = _CODECS.get(codepage, f"cp{codepage}")
    try:
        "".encode(name)
    except LookupError:
        return "cp1252"
    return name


class MsgPart:
    """One property set: the message, a recipient, or an attachment.

    ``prefix`` is the storage path inside the file ([] for the top-level message)."""

    def __init__(self, ole: olefile.OleFileIO, prefix: list[str], header: int, codec: str = "cp1252"):
        self.ole, self.prefix, self.codec = ole, prefix, codec
        self._fixed: dict[int, tuple[int, bytes]] = {}
        path = [*prefix, _PROPS]
        if ole.exists(path):
            raw = ole.openstream(path).read()
            for off in range(header, len(raw) - 15, 16):
                tag, _flags, value = struct.unpack_from("<II8s", raw, off)
                self._fixed[tag >> 16] = (tag & 0xFFFF, value)

    def _stream(self, prop: int, ptype: int) -> bytes | None:
        path = [*self.prefix, f"__substg1.0_{prop:04X}{ptype:04X}"]
        return self.ole.openstream(path).read() if self.ole.exists(path) else None

    def get(self, prop: int):
        """The property's value (str, int, bool, datetime, or bytes), or None."""
        data = self._stream(prop, PT_UNICODE)
        if data is not None:
            return data.decode("utf-16-le", "replace").rstrip("\x00")
        data = self._stream(prop, PT_STRING8)
        if data is not None:
            return data.decode(self.codec, "replace").rstrip("\x00")
        data = self._stream(prop, PT_BINARY)
        if data is not None:
            return data
        if prop not in self._fixed:
            return None
        ptype, value = self._fixed[prop]
        if ptype == PT_LONG:
            return struct.unpack_from("<i", value)[0]
        if ptype == PT_SHORT:
            return struct.unpack_from("<h", value)[0]
        if ptype == PT_BOOLEAN:
            return bool(struct.unpack_from("<H", value)[0])
        if ptype == PT_SYSTIME:
            ticks = struct.unpack_from("<Q", value)[0]
            return _FILETIME_EPOCH + timedelta(microseconds=ticks // 10) if ticks else None
        return None

    def has_storage(self, name: str) -> bool:
        return self.ole.exists([*self.prefix, name]) and self.ole.get_type([*self.prefix, name]) == olefile.STGTY_STORAGE

    def _children(self, kind: str) -> list[str]:
        names = {e[len(self.prefix)] for e in self.ole.listdir(streams=True, storages=True)
                 if len(e) > len(self.prefix) and e[:len(self.prefix)] == self.prefix
                 and e[len(self.prefix)].startswith(kind)}
        return sorted(names)

    def recipients(self) -> list[MsgPart]:
        return [MsgPart(self.ole, [*self.prefix, n], _HEADER_SUB, self.codec)
                for n in self._children("__recip_version1.0_")]

    def attachments(self) -> list[MsgPart]:
        return [MsgPart(self.ole, [*self.prefix, n], _HEADER_SUB, self.codec)
                for n in self._children("__attach_version1.0_")]

    def embedded(self) -> MsgPart:
        """The message inside an attachment whose method is ATTACH_EMBEDDED_MSG."""
        return message_part(self.ole, [*self.prefix, _EMBEDDED], _HEADER_EMBEDDED)


def message_part(ole: olefile.OleFileIO, prefix: list[str], header: int) -> MsgPart:
    part = MsgPart(ole, prefix, header)
    part.codec = codec_for(part.get(PR_INTERNET_CPID) or part.get(PR_MESSAGE_CODEPAGE))
    return part


def open_msg(data: bytes) -> MsgPart:
    """The top-level message of a .msg file."""
    return message_part(olefile.OleFileIO(io.BytesIO(data)), [], _HEADER_TOP)


def export_embedded(att: MsgPart) -> bytes:
    """A standalone .msg for an embedded message: its storage tree, with the
    property header widened to the top-level size and the named-property map
    copied from the root (embedded messages share the root's map)."""
    ole, base = att.ole, [*att.prefix, _EMBEDDED]
    tree: dict = {}
    for entry in ole.listdir(streams=True, storages=False):
        if len(entry) > len(base) and entry[:len(base)] == base:
            _put(tree, entry[len(base):], ole.openstream(entry).read())
        elif entry[0] == _NAMEID:
            _put(tree, entry, ole.openstream(entry).read())
    props = tree.get(_PROPS, b"\x00" * _HEADER_EMBEDDED)
    tree[_PROPS] = props[:_HEADER_EMBEDDED] + b"\x00" * (_HEADER_TOP - _HEADER_EMBEDDED) + props[_HEADER_EMBEDDED:]
    return write_cfb(tree)


def _put(tree: dict, path: list[str], data: bytes) -> None:
    for name in path[:-1]:
        tree = tree.setdefault(name, {})
    tree[path[-1]] = data


# --------------------------------------------------------------------------- #
# Compound-file writer ([MS-CFB], version 3, 512-byte sectors)
# --------------------------------------------------------------------------- #

_SECTOR, _MINI, _CUTOFF = 512, 64, 4096
_FREE, _END, _FAT, _DIFAT, _NONE = 0xFFFFFFFF, 0xFFFFFFFE, 0xFFFFFFFD, 0xFFFFFFFC, 0xFFFFFFFF
_MSG_CLSID = bytes.fromhex("0B0D020000000000C000000000000046")  # CLSID_MailMessage


def _cfb_key(name: str) -> tuple[int, str]:
    return (len(name), name.upper())  # sibling order: length first, then case-insensitive


def write_cfb(tree: dict) -> bytes:
    """Bytes of a compound file for ``tree``: {name: bytes (stream) | dict (storage)}."""
    entries: list[dict] = [{"name": "Root Entry", "type": 5, "children": []}]

    def add(node: dict, parent: int) -> None:
        for name, value in node.items():
            idx = len(entries)
            entries.append({"name": name, "type": 1 if isinstance(value, dict) else 2,
                            "data": None if isinstance(value, dict) else value, "children": []})
            entries[parent]["children"].append(idx)
            if isinstance(value, dict):
                add(value, idx)

    add(tree, 0)

    # Small streams go in the mini stream (64-byte mini sectors), large ones in regular sectors.
    mini, minifat = bytearray(), []
    for e in entries:
        data = e.get("data")
        if data is not None and len(data) < _CUTOFF:
            n = math.ceil(len(data) / _MINI)
            e["start"] = len(minifat) if n else _END
            minifat += [len(minifat) + i + 1 for i in range(n - 1)] + ([_END] if n else [])
            mini += data + b"\x00" * (n * _MINI - len(data))

    sectors: list[bytes] = []
    fat: list[int] = []

    def place(blob: bytes) -> int:
        n = math.ceil(len(blob) / _SECTOR)
        if not n:
            return _END
        start = len(sectors)
        for i in range(n):
            sectors.append(blob[i * _SECTOR:(i + 1) * _SECTOR].ljust(_SECTOR, b"\x00"))
            fat.append(start + i + 1 if i < n - 1 else _END)
        return start

    for e in entries:
        data = e.get("data")
        if data is not None and len(data) >= _CUTOFF:
            e["start"] = place(data)
    entries[0]["start"] = place(bytes(mini)) if mini else _END
    entries[0]["size"] = len(mini)
    minifat_bytes = struct.pack(f"<{len(minifat)}I", *minifat) if minifat else b""
    minifat_start = place(minifat_bytes.ljust(math.ceil(len(minifat_bytes) / _SECTOR) * _SECTOR, b"\xff"))

    # Sibling trees: a balanced binary search tree per storage (all nodes black).
    for e in entries:
        e.setdefault("left", _NONE), e.setdefault("right", _NONE), e.setdefault("child", _NONE)

    def balance(ids: list[int]) -> int:
        if not ids:
            return _NONE
        mid = len(ids) // 2
        entries[ids[mid]]["left"] = balance(ids[:mid])
        entries[ids[mid]]["right"] = balance(ids[mid + 1:])
        return ids[mid]

    for e in entries:
        if e["children"]:
            e["child"] = balance(sorted(e["children"], key=lambda i: _cfb_key(entries[i]["name"])))

    directory = b"".join(_dir_entry(e) for e in entries)
    directory += _dir_entry(None) * ((-len(entries)) % 4)
    dir_start = place(directory)

    # FAT sectors (and DIFAT sectors past the 109 the header holds) describe every sector,
    # themselves included; grow the counts until they cover everything.
    n_fat = n_difat = 0
    while True:
        total = len(sectors) + n_fat + n_difat
        need_fat = math.ceil(total / 128)
        need_difat = max(0, math.ceil((need_fat - 109) / 127))
        if (need_fat, need_difat) == (n_fat, n_difat):
            break
        n_fat, n_difat = need_fat, need_difat
    fat_ids = list(range(len(sectors), len(sectors) + n_fat))
    difat_ids = list(range(len(sectors) + n_fat, len(sectors) + n_fat + n_difat))
    fat += [_FAT] * n_fat + [_DIFAT] * n_difat
    fat += [_FREE] * (n_fat * 128 - len(fat))
    fat_bytes = struct.pack(f"<{len(fat)}I", *fat)
    sectors += [fat_bytes[i * _SECTOR:(i + 1) * _SECTOR] for i in range(n_fat)]
    rest = fat_ids[109:]
    for i, sid in enumerate(difat_ids):
        chunk = rest[i * 127:(i + 1) * 127]
        chunk += [_FREE] * (127 - len(chunk))
        nxt = difat_ids[i + 1] if i + 1 < len(difat_ids) else _END
        sectors.append(struct.pack("<128I", *chunk, nxt))

    head_difat = fat_ids[:109] + [_FREE] * (109 - min(109, n_fat))
    header = struct.pack(
        "<8s16sHHHHH6sIIIIIIIII",
        bytes.fromhex("D0CF11E0A1B11AE1"), b"\x00" * 16, 0x003E, 0x0003, 0xFFFE, 9, 6, b"\x00" * 6,
        0, n_fat, dir_start, 0, _CUTOFF,
        minifat_start if minifat else _END, math.ceil(len(minifat_bytes) / _SECTOR),
        difat_ids[0] if difat_ids else _END, n_difat,
    ) + struct.pack("<109I", *head_difat)
    return header + b"".join(sectors)


def _dir_entry(e: dict | None) -> bytes:
    if e is None:  # unused slot
        return b"\x00" * 64 + struct.pack("<HBBIII16sIQQIQ", 0, 0, 0, _NONE, _NONE, _NONE, b"\x00" * 16, 0, 0, 0, 0, 0)
    name = e["name"].encode("utf-16-le")[:62]
    if e["type"] == 1:  # storage: no data
        start, size = 0, 0
    elif e["type"] == 5:  # root: the mini stream
        start, size = e["start"], e["size"]
    else:
        start, size = e["start"], len(e["data"])
    clsid = _MSG_CLSID if e["type"] == 5 else b"\x00" * 16
    return name.ljust(64, b"\x00") + struct.pack(
        "<HBBIII16sIQQIQ", len(name) + 2, e["type"], 1, e["left"], e["right"], e["child"],
        clsid, 0, 0, 0, start, size)
