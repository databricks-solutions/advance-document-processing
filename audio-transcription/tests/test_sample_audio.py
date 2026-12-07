"""Run audio preparation over the samples (with the test split threshold) and compare
with the expected output."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from audio_prep import NOT_SENT, prepare_audio
from manifest import make_file_id, sniff_ext

SAMPLE = Path(__file__).resolve().parents[1] / "sample_data"
LANDING = SAMPLE / "landing"
EXPECTED = json.loads((SAMPLE / "expected_output.json").read_text())
TEST_MAX_PART_SECONDS = 60



@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_prepare_matches_expected(name):
    exp = EXPECTED[name]
    data = (LANDING / name).read_bytes()
    root = f"/Volumes/t/s/landing/audio_samples/{name}"
    row = {"file_id": make_file_id(root), "root_file_id": make_file_id(root), "depth": 0, "member_path": "",
           "path": root, "ext": sniff_ext(data, name), "size_bytes": len(data), "content_sha256": "h"}
    plan = prepare_audio(row, data, root, "/Volumes/t/s/landing/prepared", TEST_MAX_PART_SECONDS)
    assert plan.action == exp["action"]
    assert NOT_SENT.get(plan.action) == exp["skip_reason"]
    assert len(plan.parts) == exp["n_parts"]
    if exp["duration_s"]:
        assert plan.info.duration_s == pytest.approx(exp["duration_s"], abs=0.1)
        if plan.action == "split":  # compressed audio within one call isn't split
            assert all(p.duration_s <= TEST_MAX_PART_SECONDS for p in plan.parts)


def test_routes_are_transcribe():
    from manifest import route_for

    for name in EXPECTED:
        data = (LANDING / name).read_bytes()
        assert route_for(sniff_ext(data, name), len(data))[0] == "transcribe", name
