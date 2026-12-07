from __future__ import annotations

import pytest

import bronze_coverage as cov
import manifest
from bronze_coverage import (
    AUDIO_PART,
    DUPLICATE,
    MISSING,
    PARSE_FAILED,
    SKIPPED,
    status,
    summarize,
)

BRONZE = {
    "unpacked_emails": {"email1"},
    "parsed_documents": {"pdf1", "png_bad"},
    "excel_regions": {"wb1"},
    "audio_files": {"call1"},
    "text_documents": {"body1"},
}


def _row(file_id, route, skip=None, flags=(), meta=None, parent=None):
    return {"file_id": file_id, "parent_file_id": parent, "route": route, "skip_reason": skip,
            "flags": list(flags), "source_meta": meta or {}}


@pytest.mark.parametrize("row,expected", [
    (_row("email1", "email"), "unpacked"),
    (_row("pdf1", "parse"), "parsed"),
    (_row("wb1", "excel"), "excel"),
    (_row("call1", "transcribe"), "transcribed"),
    (_row("body1", "text", meta={"body_of": "email1"}), "text"),
])
def test_each_route_found_in_its_bronze_table(row, expected):
    assert status(row, BRONZE) == expected


def test_not_found_is_missing():
    assert status(_row("pdf2", "parse"), BRONZE) == MISSING
    assert status(_row("email2", "email"), BRONZE) == MISSING  # an email with no children wasn't unpacked


def test_skipped_and_duplicates_are_accounted_for():
    assert status(_row("x", "parse", skip="over_100mb"), BRONZE) == SKIPPED
    assert status(_row("x", "unsupported", skip="unsupported_format"), BRONZE) == SKIPPED
    assert status(_row("x", "parse", flags=["inline_image", "duplicate_of:pdf1"]), BRONZE) == DUPLICATE


def test_audio_parts_follow_their_original_file():
    assert status(_row("p1", "transcribe", meta={"part_of": "call1"}), BRONZE) == AUDIO_PART
    assert status(_row("p2", "transcribe", meta={"part_of": "call9"}), BRONZE) == MISSING


def test_parse_errors_are_reported_not_missing():
    assert status(_row("png_bad", "parse"), BRONZE, parse_failed={"png_bad"}) == PARSE_FAILED


def test_unsupported_without_a_reason_is_missing():
    assert status(_row("x", "unsupported"), BRONZE) == MISSING


def test_summarize():
    assert summarize(["parsed", "missing", "parsed"]) == {"missing": 1, "parsed": 2}


def test_names_match_the_manifest_contract():
    assert (cov.ROUTE_EMAIL, cov.ROUTE_PARSE, cov.ROUTE_EXCEL, cov.ROUTE_TRANSCRIBE, cov.ROUTE_TEXT) == (
        manifest.ROUTE_EMAIL, manifest.ROUTE_PARSE, manifest.ROUTE_EXCEL, manifest.ROUTE_TRANSCRIBE, manifest.ROUTE_TEXT)
    assert cov.FLAG_DUPLICATE_OF == manifest.FLAG_DUPLICATE_OF
    routes = {v for v in vars(manifest).values() if isinstance(v, str)} & set(cov.BRONZE_FOR_ROUTE)
    assert routes == set(cov.BRONZE_FOR_ROUTE)
