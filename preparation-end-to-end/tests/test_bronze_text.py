from __future__ import annotations

import re
from pathlib import Path

from bronze_text import KIND_FILE, KIND_KEYS, TEXT_COLUMNS, kind_sql, source_sql, text_kind


def test_text_kind():
    assert text_kind({"body_of": "e1", "body_source": "plain"}) == "email_body"
    assert text_kind({"markdown_of": "w1", "sheet": "Intake"}) == "excel_markdown"
    assert text_kind({"transcript_of": "a1"}) == "transcript"
    assert text_kind({}) == KIND_FILE and text_kind(None) == KIND_FILE


def test_kind_sql_has_one_branch_per_key_in_order():
    sql = kind_sql()
    assert re.findall(r"\$\.(\w+)", sql) == [k for k, _ in KIND_KEYS]
    assert sql.endswith(f"ELSE '{KIND_FILE}' END")


def test_source_sql_falls_back_to_the_parent():
    assert source_sql().endswith(", parent_file_id)")


def test_keys_are_the_ones_the_patterns_write():
    """The patterns name their generated documents with these source_meta keys."""

    repo = Path(__file__).resolve().parents[2]
    written = {
        "body_of": repo / "email-unpack-attachments/bundle/src/email_unpack.py",
        "markdown_of": repo / "excel-workbook-processing/bundle/src/excel_process.py",
        "transcript_of": repo / "audio-transcription/bundle/src/01_transcribe_audio.py",
    }
    assert [k for k, _ in KIND_KEYS] == list(written)
    for key, path in written.items():
        assert f'"{key}"' in path.read_text(), (key, path)


def test_text_columns():
    names = [n for n, _ in TEXT_COLUMNS]
    assert names[0] == "file_id" and "kind" in names and "text" in names and len(set(names)) == len(names)
