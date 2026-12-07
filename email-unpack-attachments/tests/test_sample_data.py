"""Run the unpacker over the sample set and compare with the hand-written expected
manifest. Structural fields only (routes, paths, flags), not bytes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from email_unpack import unpack_email
from manifest import FLAG_DUPLICATE_OF, flag_duplicates

SAMPLE = Path(__file__).resolve().parents[1] / "sample_data"
LANDING = SAMPLE / "landing"
VOLUME = "/Volumes/test/schema/landing"
OUT = f"{VOLUME}/prepared"



@pytest.fixture(scope="module")
def actual():
    rows = []
    for f in sorted(p for p in LANDING.rglob("*") if p.is_file()):
        rel = f.relative_to(LANDING).as_posix()
        rows += [i.row for i in unpack_email(f.read_bytes(), f.name, f"{VOLUME}/{rel}", OUT)]
    flag_duplicates(rows)
    root_rel = {r.root_file_id: r.path.removeprefix(f"{VOLUME}/") for r in rows if r.depth == 0}
    by_id = {r.file_id: r for r in rows}
    out: dict[str, list[dict]] = {}
    for r in rows:
        flags = sorted(f for f in r.flags if not f.startswith(FLAG_DUPLICATE_OF))
        item = {"member_path": r.member_path, "route": r.route, "ext": r.ext, "depth": r.depth,
                "skip_reason": r.skip_reason, "flags": flags}
        dup = next((f.removeprefix(FLAG_DUPLICATE_OF) for f in r.flags if f.startswith(FLAG_DUPLICATE_OF)), None)
        if dup:
            canon = by_id[dup]
            item["duplicate_of"] = [root_rel[canon.root_file_id], canon.member_path]
        out.setdefault(root_rel[r.root_file_id], []).append(item)
    return out


@pytest.fixture(scope="module")
def expected():
    return json.loads((SAMPLE / "expected_manifest.json").read_text())


def _key(rows):
    return sorted(rows, key=lambda r: r["member_path"])


def test_same_root_files(actual, expected):
    assert sorted(actual) == sorted(expected)


@pytest.mark.parametrize("root", json.loads((SAMPLE / "expected_manifest.json").read_text()).keys()
                         if (SAMPLE / "expected_manifest.json").exists() else [])
def test_rows_match(actual, expected, root):
    assert _key(actual[root]) == _key(expected[root])
