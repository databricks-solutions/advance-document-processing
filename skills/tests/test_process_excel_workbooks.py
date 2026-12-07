"""The process-excel-workbooks skill ships copies of the Excel bundle's helpers. They
must stay identical, or the skill and the job would read workbooks differently."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SKILL = REPO / "skills" / "process-excel-workbooks"
BUNDLE_SRC = REPO / "excel-workbook-processing" / "bundle" / "src"


@pytest.mark.parametrize("name", ["manifest.py", "excel_profile.py", "excel_process.py"])
def test_skill_scripts_match_bundle(name):
    assert (SKILL / "scripts" / name).read_bytes() == (BUNDLE_SRC / name).read_bytes(), (
        f"skills/process-excel-workbooks/scripts/{name} drifted from bundle/src; copy it again"
    )


def test_helpers_are_not_notebooks():
    for f in (SKILL / "scripts").glob("*.py"):
        assert not f.read_text().startswith("# Databricks notebook source"), f


def test_skill_scripts_import_on_their_own():
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import excel_profile, excel_process; "
            "print(excel_process.PROCESSOR_VERSION)")
    out = subprocess.run([sys.executable, "-I", "-c", code, str(SKILL / "scripts")],
                         capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "0.1.1"


def test_frontmatter_has_only_name_and_description():
    head = (SKILL / "SKILL.md").read_text().split("---", 2)[1]
    assert [ln.split(":", 1)[0] for ln in head.strip().splitlines()] == ["name", "description"]
    assert "name: process-excel-workbooks" in head
