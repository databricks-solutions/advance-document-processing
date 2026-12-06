from __future__ import annotations

import io
import os
from pathlib import Path

import olefile

import msg_ole
from msg_ole import (
    PR_ATTACH_METHOD,
    PR_MESSAGE_CLASS,
    PR_SUBJECT,
    ATTACH_EMBEDDED_MSG,
    codec_for,
    export_embedded,
    open_msg,
    write_cfb,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _read_back(data: bytes) -> dict[str, bytes]:
    ole = olefile.OleFileIO(io.BytesIO(data))
    return {"/".join(e): ole.openstream(e).read() for e in ole.listdir()}


def test_write_cfb_round_trips_small_large_and_empty_streams():
    tree = {"a": b"x" * 10, "big": os.urandom(9000), "s": {"b": b"y" * 5000, "empty": b"", "t": {"c": b"z"}}}
    assert _read_back(write_cfb(tree)) == {"a": tree["a"], "big": tree["big"], "s/b": tree["s"]["b"],
                                           "s/empty": b"", "s/t/c": b"z"}


def test_write_cfb_past_109_fat_sectors_uses_difat():
    huge = os.urandom(8_000_000)  # > 109 FAT sectors (about 7 MB)
    assert _read_back(write_cfb({"h": huge, "m": b"q" * 100})) == {"h": huge, "m": b"q" * 100}


def test_write_cfb_many_siblings_are_all_found():
    tree = {f"__substg1.0_{i:04X}001F": f"v{i}".encode() for i in range(300)}
    assert _read_back(write_cfb(tree)) == tree


def test_open_msg_reads_properties_and_embedded_message():
    msg = open_msg((FIXTURES / "outer_with_msg.msg").read_bytes())
    assert msg.get(PR_SUBJECT) == "Outer" and msg.get(PR_MESSAGE_CLASS) == "IPM.Note"
    (att,) = msg.attachments()
    assert att.get(PR_ATTACH_METHOD) == ATTACH_EMBEDDED_MSG
    assert att.embedded().get(PR_SUBJECT) == "Inner"


def test_export_embedded_is_a_top_level_msg():
    (att,) = open_msg((FIXTURES / "outer_with_msg.msg").read_bytes()).attachments()
    exported = open_msg(export_embedded(att))
    assert exported.get(PR_SUBJECT) == "Inner"
    assert [a.get(msg_ole.PR_ATTACH_LONG_FILENAME) for a in exported.attachments()] == ["deep.pdf"]
    ole = olefile.OleFileIO(io.BytesIO(export_embedded(att)))
    assert ole.exists("__nameid_version1.0")  # named-property map copied from the root
    props = ole.openstream("__properties_version1.0").read()
    assert (len(props) - 32) % 16 == 0  # top-level header


def test_codec_for():
    assert codec_for(65001) == "utf-8" and codec_for(1252) == "cp1252"
    assert codec_for(None) == "cp1252" and codec_for(12345678) == "cp1252"
