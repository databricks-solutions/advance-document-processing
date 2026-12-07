from __future__ import annotations

import io
import wave

import pytest

from audio_prep import (
    ACTION_DIRECT,
    ACTION_ERROR,
    ACTION_OVER_LIMIT,
    ACTION_SPLIT,
    ACTION_TOO_SHORT,
    ACTION_TRANSCODE,
    ACTION_UNSUPPORTED_FORMAT,
    NOT_SENT,
    PLAN_COLUMNS,
    aiff_to_wav,
    plan_boundaries,
    plan_record,
    prepare_audio,
    probe,
    split_wav,
)
from manifest import ROUTE_TRANSCRIBE, SKIP_AUDIO_FORMAT, SKIP_AUDIO_OVER_LIMIT, make_file_id

ROOT = "/Volumes/c/s/landing/emails/claim.eml"
OUT = "/Volumes/c/s/landing/prepared"


def _row(ext, data, member="attachments/call.x", depth=1):
    return {"file_id": make_file_id(ROOT, member), "root_file_id": make_file_id(ROOT), "depth": depth,
            "member_path": member, "path": f"/v/{member}", "ext": ext, "size_bytes": len(data), "content_sha256": "h"}


def _wav_params(blob):
    with wave.open(io.BytesIO(blob)) as r:
        return r.getnchannels(), r.getsampwidth(), r.getframerate(), r.getnframes()


# --------------------------------------------------------------------------- probe and arithmetic


def test_probe_reads_headers(audio, sample):
    info = probe(audio["wav"](3.0))
    assert (info.codec, info.channels, info.sample_rate) == ("wav", 1, 22050)
    assert info.duration_s == pytest.approx(3.0, abs=0.01)
    assert probe(sample("01_fnol_call_en.mp3")).codec == "mp3"
    assert probe(sample("02_recorded_statement_en.m4a")).codec == "mp4"
    assert probe(audio["aiff"](2.0)).codec == "aiff"


def test_plan_boundaries():
    assert plan_boundaries(180, 60) == [(0, 60), (60, 60), (120, 60)]
    b = plan_boundaries(125, 60)
    assert len(b) == 3 and all(length <= 60 for _, length in b)
    assert sum(length for _, length in b) == pytest.approx(125)
    assert plan_boundaries(30, 3540) == [(0, 30)]
    assert len(plan_boundaries(30, 3540, min_parts=2)) == 2


# --------------------------------------------------------------------------- conversions


@pytest.mark.parametrize("compression", [None, b"NONE", b"sowt"])
def test_aiff_to_wav_keeps_the_samples(audio, compression):
    wav = aiff_to_wav(audio["aiff"](1.0, compression=compression))
    assert _wav_params(wav) == (1, 2, 22050, 22050)
    with wave.open(io.BytesIO(wav)) as r:
        assert r.readframes(r.getnframes()) == audio["wav"](1.0)[44:]  # same little-endian samples


def test_aiff_stereo(audio):
    assert _wav_params(aiff_to_wav(audio["aiff"](0.5, rate=16000, channels=2))) == (2, 2, 16000, 8000)


def test_split_wav_cuts_on_frames_without_loss(audio):
    wav = audio["wav"](10.0)
    parts = split_wav(wav, 3)
    assert [round(o, 3) for o, _, _ in parts] == [0.0, 3.333, 6.667]
    assert sum(_wav_params(b)[3] for _, _, b in parts) == 220500
    joined = b"".join(wave.open(io.BytesIO(b)).readframes(10**9) for _, _, b in parts)
    assert joined == wave.open(io.BytesIO(wav)).readframes(10**9)


# --------------------------------------------------------------------------- decisions


def test_supported_short_file_is_direct(audio):
    data = audio["wav"](2.0)
    row = _row("wav", data)
    plan = prepare_audio(row, data, ROOT, OUT)
    assert plan.action == ACTION_DIRECT and plan.children == []
    assert [(p.part_file_id, p.offset_s, p.path) for p in plan.parts] == [(row["file_id"], 0.0, row["path"])]


def test_mp3_and_m4a_are_direct(sample):
    for name, ext in [("01_fnol_call_en.mp3", "mp3"), ("02_recorded_statement_en.m4a", "m4a")]:
        data = sample(name)
        assert prepare_audio(_row(ext, data), data, ROOT, OUT).action == ACTION_DIRECT


def test_aiff_is_transcoded_to_wav(audio):
    data = audio["aiff"](3.0)
    row = _row("aiff", data, member="attachments/dictation.aiff")
    plan = prepare_audio(row, data, ROOT, OUT)
    assert plan.action == ACTION_TRANSCODE
    ((child, blob),) = plan.children
    assert _wav_params(blob)[:3] == (1, 2, 22050) and probe(blob).duration_s == pytest.approx(3.0, abs=0.01)
    assert child.member_path == "attachments/dictation.aiff/audio/transcoded.wav"
    assert (child.parent_file_id, child.depth, child.route, child.ext) == (row["file_id"], 2, ROUTE_TRANSCRIBE, "wav")
    assert child.path == f"{OUT}/{row['root_file_id']}/{child.file_id}/transcoded.wav"
    assert child.source_meta["part_of"] == row["file_id"] and child.source_meta["action"] == ACTION_TRANSCODE


def test_long_wav_is_split_into_parts_with_offsets(audio):
    data = audio["wav"](10.0)
    plan = prepare_audio(_row("wav", data), data, ROOT, OUT, max_part_seconds=4.0)
    assert plan.action == ACTION_SPLIT and len(plan.parts) == 3
    assert [p.offset_s for p in plan.parts] == pytest.approx([0.0, 3.333, 6.667], abs=0.001)
    assert sum(p.duration_s for p in plan.parts) == pytest.approx(10.0, abs=0.001)
    assert [c.member_path for c, _ in plan.children] == [f"attachments/call.x/audio/part-0{i}.wav" for i in (1, 2, 3)]


def test_long_aiff_is_converted_and_split(audio):
    data = audio["aiff"](6.0)
    plan = prepare_audio(_row("aiff", data), data, ROOT, OUT, max_part_seconds=4.0)
    assert plan.action == ACTION_SPLIT and len(plan.parts) == 2


def test_compressed_audio_is_held_to_the_call_limit_not_the_split_size(sample, monkeypatch):
    import audio_prep

    data = sample("06_long_followup_call_en.mp3")  # 83 s
    # Over max_part_seconds but within one call: sent as is (compressed audio isn't split).
    assert prepare_audio(_row("mp3", data), data, ROOT, OUT, max_part_seconds=60).action == ACTION_DIRECT
    # Over the per-call limit (lowered here instead of using an hour of audio): a gap.
    monkeypatch.setattr(audio_prep, "MAX_CALL_SECONDS", 60.0)
    plan = prepare_audio(_row("mp3", data), data, ROOT, OUT, max_part_seconds=60)
    assert plan.action == ACTION_OVER_LIMIT and plan.parts == [] and "re-encoding" in plan.error
    assert NOT_SENT[plan.action] == SKIP_AUDIO_OVER_LIMIT


def test_corrupt_aiff_is_an_error_not_an_exception(audio):
    data = audio["aiff"](1.0)
    truncated = data[:12] + b"COMM" + (18).to_bytes(4, "big") + b"\x00\x01"  # COMM chunk cut short
    plan = prepare_audio(_row("aiff", truncated), truncated, ROOT, OUT)
    assert plan.action in (ACTION_ERROR, ACTION_UNSUPPORTED_FORMAT) and plan.parts == []


def test_formats_ai_transcribe_rejects_are_a_format_gap(audio):
    data = audio["aiff"](1.0, compression=b"ulaw")
    plan = prepare_audio(_row("aiff", data), data, ROOT, OUT)
    assert plan.action == ACTION_UNSUPPORTED_FORMAT and "ulaw" in plan.error
    amr = b"#!AMR\n" + b"\x00" * 200
    plan = prepare_audio(_row("amr", amr), amr, ROOT, OUT)
    assert plan.action == ACTION_UNSUPPORTED_FORMAT and NOT_SENT[plan.action] == SKIP_AUDIO_FORMAT


def test_max_part_seconds_is_capped_at_one_hour(audio):
    data = audio["wav"](1.0)
    assert prepare_audio(_row("wav", data), data, ROOT, OUT, max_part_seconds=99999).action == ACTION_DIRECT


def test_unreadable_audio_is_an_error_not_an_exception(sample):
    for data in (b"ID3not really audio", sample("07_corrupt_audio.mp3")):
        plan = prepare_audio(_row("mp3", data), data, ROOT, OUT)
        assert plan.action == ACTION_ERROR and plan.error and plan.parts == []


def test_too_short_audio_is_not_sent_to_ai_transcribe(audio):
    data = audio["wav"](0.1)
    plan = prepare_audio(_row("wav", data), data, ROOT, OUT)
    assert plan.action == ACTION_TOO_SHORT and plan.parts == [] and "too short" in plan.error


def test_plan_record_has_every_column(audio):
    data = audio["wav"](1.0)
    row = _row("wav", data)
    rec = plan_record(row, prepare_audio(row, data, ROOT, OUT))
    assert set(rec) == {n for n, _ in PLAN_COLUMNS}
    assert rec["parts"][0]["part_file_id"] == row["file_id"]
