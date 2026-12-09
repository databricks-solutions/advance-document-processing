import json
import shutil
import sys
from pathlib import Path

import pytest
from intake_engine import AnswerError
from intake_schema_file import ingest_schema_file, summarize_schema_file
from pipeline_intake_helpers import FIX
from test_pipeline_intake_cli import cli, ok


def test_csv_summary():
    s = summarize_schema_file(FIX / "schema_loan_partial.csv")
    assert {k: s[k] for k in ("format", "doc_types", "fields", "missing_type", "missing_description")} == {
        "format": "csv", "doc_types": 2, "fields": 6, "missing_type": 2, "missing_description": 3}
    assert "6 fields" in s["evidence"]
    assert s["evidence"] == "csv: 2 document types, 6 fields; 2 missing a type, 3 missing a description"


def test_json_summary_counts_leaves():
    s = summarize_schema_file(FIX / "schema_loan.json")
    assert (s["doc_types"], s["fields"], s["missing_description"]) == (2, 5, 1)


def test_single_schema_is_one_doc_type(tmp_path):
    p = tmp_path / "s.yaml"
    p.write_text("type: object\nproperties:\n  a: {type: string}\n  b: {description: x}\n")
    s = summarize_schema_file(p)
    assert (s["doc_types"], s["fields"], s["missing_type"], s["missing_description"]) == (1, 2, 1, 1)


def test_csv_without_expected_columns_passes_through(tmp_path):
    p = tmp_path / "s.csv"
    p.write_text("a,b\n1,2\n")
    s = summarize_schema_file(p)
    assert s["doc_types"] is None and "forge" in s["evidence"]


def test_other_format_passes_through():
    s = summarize_schema_file(FIX / "schema_notes.md")
    assert s["doc_types"] is None and s["fields"] is None and "lines" in s["evidence"]


def test_bad_files_rejected(tmp_path):
    empty = tmp_path / "e.csv"
    empty.write_text("")
    bad = tmp_path / "b.json"
    bad.write_text('{"a": ')
    binary = tmp_path / "x.txt"
    binary.write_bytes(b"\xff\xfe\x00\x80")
    proj = tmp_path / "proj"
    proj.mkdir()
    for p in (tmp_path / "nope.csv", empty, bad, binary):
        with pytest.raises(AnswerError):
            ingest_schema_file(proj, p)
    assert not (proj / "inputs").exists()


def test_cli_copies_and_records_evidence(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    src = FIX / "schema_loan_partial.csv"
    ok(tmp_path, "answer", "stage.goal", '["extract_fields"]')
    ok(tmp_path, "answer", "stage.schema_status", "partial")
    ok(tmp_path, "answer", "stage.schema_file", src)
    assert (tmp_path / "inputs" / "provided_schema.csv").read_bytes() == src.read_bytes()
    a = json.loads((tmp_path / ".intake" / "state.json").read_text())["answers"]["stage.schema_file"]
    assert a["value"] == "inputs/provided_schema.csv" and "missing" in a["evidence"]


def test_cli_bad_schema_changes_nothing(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    ok(tmp_path, "answer", "stage.goal", '["extract_fields"]')
    ok(tmp_path, "answer", "stage.schema_status", "partial")
    code, out = cli(tmp_path, "answer", "stage.schema_file", tmp_path / "nope.csv")
    assert code == 2 and "error" in out and not (tmp_path / "inputs").exists()


def test_template_roundtrip(tmp_path):
    out = ok(tmp_path, "schema-template", "--out", tmp_path / "t.csv")
    assert out == {"path": str(tmp_path / "t.csv")}
    s = summarize_schema_file(tmp_path / "t.csv")
    assert (s["doc_types"], s["fields"], s["missing_type"], s["missing_description"]) == (1, 3, 1, 1)
