from __future__ import annotations

import json

from audio_transcript import FLAG_PARTIAL, FLAG_SPEAKERS_NOT_ALIGNED, SEGMENT_COLUMNS, TRANSCRIPT_COLUMNS, stitch, transcript_document


def _res(*segs, duration=10.0, error=None):
    return json.dumps({"error_message": error, "response": None if error else {
        "duration_seconds": duration,
        "segments": [{"start": s, "end": e, "speaker_id": sp, "text": t} for s, e, sp, t in segs]}})


def test_single_part_keeps_speaker_ids_and_merges_turns():
    t, segs = stitch("f1", [{"part_index": 0, "offset_s": 0.0,
                             "result": _res((0, 2, "1", "Hello,"), (2, 4, "1", "I'm calling about a claim."), (4, 6, "2", "Sure."))}],
                     duration_s=6.0)
    assert t["text"] == "Speaker 1: Hello, I'm calling about a claim.\nSpeaker 2: Sure."
    assert t["speakers"] == ["1", "2"] and t["flags"] == [] and t["n_segments"] == 3
    assert set(t) == {n for n, _ in TRANSCRIPT_COLUMNS}
    assert all(set(s) == {n for n, _ in SEGMENT_COLUMNS} for s in segs)


def test_parts_are_shifted_and_speakers_labelled_per_part():
    t, segs = stitch("f1", [
        {"part_index": 1, "offset_s": 60.0, "result": _res((1.5, 3.0, "1", "second part"))},
        {"part_index": 0, "offset_s": 0.0, "result": _res((0.0, 2.0, "1", "first part"), (2.0, 4.0, "2", "reply"))},
    ])
    assert [(s["speaker"], s["start_s"], s["end_s"]) for s in segs] == [("p1:1", 0.0, 2.0), ("p1:2", 2.0, 4.0), ("p2:1", 61.5, 63.0)]
    assert [s["segment_index"] for s in segs] == [0, 1, 2]
    assert t["flags"] == [FLAG_SPEAKERS_NOT_ALIGNED] and t["n_parts"] == 2


def test_failed_part_makes_a_partial_transcript():
    t, segs = stitch("f1", [
        {"part_index": 0, "offset_s": 0.0, "result": _res((0, 1, "1", "ok"))},
        {"part_index": 1, "offset_s": 60.0, "result": _res(error="audio too long")},
    ])
    assert FLAG_PARTIAL in t["flags"] and t["errors"] == ["part 2: audio too long"] and len(segs) == 1


def test_all_parts_failed():
    t, segs = stitch("f1", [{"part_index": 0, "offset_s": 0.0, "result": _res(error="unsupported")}])
    assert segs == [] and t["text"] == "" and t["errors"] and FLAG_PARTIAL not in t["flags"]


def test_transcript_document():
    t, _ = stitch("f1", [{"part_index": 0, "offset_s": 0, "result": _res((0, 1, "1", "Hi"))}], duration_s=1.0)
    doc = transcript_document(t, "call.mp3")
    assert doc.startswith("Transcript: call.mp3\nDuration: 1.0 s\nSpeakers: 1\n\nSpeaker 1: Hi")
