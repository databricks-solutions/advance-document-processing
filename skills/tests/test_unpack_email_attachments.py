"""The unpack-email-attachments skill ships copies of the bundle's helpers. They must
stay identical, or the skill and the job would unpack emails differently."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SKILL = REPO / "skills" / "unpack-email-attachments"
BUNDLE_SRC = REPO / "email-unpack-attachments" / "bundle" / "src"


@pytest.mark.parametrize("name", ["manifest.py", "msg_ole.py", "email_unpack.py"])
def test_skill_scripts_match_bundle(name):
    assert (SKILL / "scripts" / name).read_bytes() == (BUNDLE_SRC / name).read_bytes(), (
        f"skills/unpack-email-attachments/scripts/{name} drifted from bundle/src; copy it again"
    )


def test_helpers_are_not_notebooks():
    """The Genie Code installer converts files starting with this header into notebooks."""
    for f in (SKILL / "scripts").glob("*.py"):
        assert not f.read_text().startswith("# Databricks notebook source"), f


def test_skill_scripts_import_on_their_own():
    """The skill folder works without the repo on sys.path (as installed for Genie Code)."""
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import email_unpack, manifest, msg_ole; "
            "print(len(manifest.COLUMNS))")
    out = subprocess.run([sys.executable, "-I", "-c", code, str(SKILL / "scripts")],
                         capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "16"


def test_frontmatter_has_only_name_and_description():
    text = (SKILL / "SKILL.md").read_text()
    head = text.split("---", 2)[1]
    keys = [ln.split(":", 1)[0] for ln in head.strip().splitlines()]
    assert keys == ["name", "description"]
    assert "name: unpack-email-attachments" in head
