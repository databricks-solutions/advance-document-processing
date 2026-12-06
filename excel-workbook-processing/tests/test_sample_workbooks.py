"""Profile every sample workbook and compare with the hand-written expected output."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from excel_profile import profile_workbook

SAMPLE = Path(__file__).resolve().parents[1] / "sample_data"
LANDING = SAMPLE / "landing"
EXPECTED = json.loads((SAMPLE / "expected_output.json").read_text())


PROFILED = [n for n, e in EXPECTED.items() if e["read"] in ("regions", "none")]


@pytest.mark.parametrize("name", PROFILED)
def test_profile_matches_expected(name):
    exp = EXPECTED[name]
    prof = profile_workbook((LANDING / name).read_bytes())
    assert prof.error == exp["error"]
    assert [{"name": s.name, "state": s.state} for s in prof.sheets] == exp["sheets"]
    got = []
    for r in prof.regions:
        item = {"sheet": r.sheet, "address": r.address, "kind": r.kind, "header_row": r.header_row,
                "read_with_reader": r.read_with_reader, "formulas_without_cache": r.formulas_without_cache}
        got.append(item)
    want = [{k: v for k, v in r.items() if k not in ("header", "data_rows")} for r in exp["regions"]]
    assert got == want
    for r, e in zip(prof.regions, exp["regions"]):
        if "header" in e:
            assert r.header == e["header"], r.address
    assert [s.name for s in prof.sheets if s.needs_markdown] == exp["markdown_sheets"]


def test_every_sample_has_an_expectation():
    assert sorted(p.name for p in LANDING.iterdir()) == sorted(EXPECTED)
