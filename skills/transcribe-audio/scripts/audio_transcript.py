"""Stitch ai_transcribe results back into one transcript per audio file.

ai_transcribe returns, per call, a VARIANT shaped like::

    {"error_message": null,
     "response": {"duration_seconds": 61.2,
                  "segments": [{"start": 0.0, "end": 3.1, "speaker_id": "1", "text": "Hi..."}, ...]}}

A file transcribed in parts (split for the 1-hour limit) has one result per part.
``stitch`` shifts each part's segment times by the part's offset, so every time
is on the original file's timeline, and joins the parts in order.

Speaker ids are consistent within one call only. With several parts, speakers are
labelled per part (``p2:1`` is speaker 1 of part 2) and the transcript is flagged
``speakers_not_aligned_across_parts``; aligning them is out of scope.

Pure Python on JSON; no Spark.
"""

from __future__ import annotations

import json

FLAG_SPEAKERS_NOT_ALIGNED = "speakers_not_aligned_across_parts"
FLAG_PARTIAL = "partial_transcript"  # some parts failed

TRANSCRIPT_COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("root_file_id", "STRING"),
    ("path", "STRING"),
    ("duration_s", "DOUBLE"),
    ("n_parts", "INT"),
    ("n_segments", "INT"),
    ("speakers", "ARRAY<STRING>"),
    ("text", "STRING"),
    ("flags", "ARRAY<STRING>"),
    ("errors", "ARRAY<STRING>"),
]
SEGMENT_COLUMNS: list[tuple[str, str]] = [
    ("file_id", "STRING"),
    ("part_index", "INT"),
    ("segment_index", "INT"),
    ("speaker", "STRING"),
    ("start_s", "DOUBLE"),
    ("end_s", "DOUBLE"),
    ("text", "STRING"),
]
TRANSCRIPT_DDL = ", ".join(f"{n} {t}" for n, t in TRANSCRIPT_COLUMNS)
SEGMENT_DDL = ", ".join(f"{n} {t}" for n, t in SEGMENT_COLUMNS)


def _load(result) -> dict:
    if result is None:
        return {"error_message": "no result"}
    return json.loads(result) if isinstance(result, str) else result


def stitch(file_id: str, parts: list[dict], duration_s: float | None = None,
           root_file_id: str | None = None, path: str | None = None) -> tuple[dict, list[dict]]:
    """``parts``: ``[{"part_index", "offset_s", "result"}]``, ``result`` being the
    ai_transcribe VARIANT as JSON (string or dict). Returns (transcript, segments)."""
    parts = sorted(parts, key=lambda p: p["part_index"])
    multi = len(parts) > 1
    segments: list[dict] = []
    errors: list[str] = []
    for p in parts:
        res = _load(p.get("result"))
        if res.get("error_message"):
            errors.append(f"part {p['part_index'] + 1}: {res['error_message']}")
            continue
        for seg in (res.get("response") or {}).get("segments") or []:
            sid = str(seg.get("speaker_id"))
            segments.append({
                "file_id": file_id,
                "part_index": p["part_index"],
                "segment_index": len(segments),
                "speaker": f"p{p['part_index'] + 1}:{sid}" if multi else sid,
                "start_s": round(float(seg.get("start") or 0.0) + p["offset_s"], 3),
                "end_s": round(float(seg.get("end") or 0.0) + p["offset_s"], 3),
                "text": (seg.get("text") or "").strip(),
            })

    # Readable text: one line per speaker turn (consecutive segments of one speaker joined).
    lines: list[str] = []
    last = None
    for s in segments:
        if s["speaker"] == last and lines:
            lines[-1] += " " + s["text"]
        else:
            lines.append(f"Speaker {s['speaker']}: {s['text']}")
            last = s["speaker"]

    flags = []
    if multi:
        flags.append(FLAG_SPEAKERS_NOT_ALIGNED)
    if errors and segments:
        flags.append(FLAG_PARTIAL)
    speakers = list(dict.fromkeys(s["speaker"] for s in segments))
    transcript = {
        "file_id": file_id, "root_file_id": root_file_id, "path": path, "duration_s": duration_s,
        "n_parts": len(parts), "n_segments": len(segments), "speakers": speakers,
        "text": "\n".join(lines), "flags": flags, "errors": errors,
    }
    return transcript, segments


def transcript_document(t: dict, file_name: str) -> str:
    """The transcript as a text document for the manifest (Silver reads it like any text)."""
    head = [f"Transcript: {file_name}",
            f"Duration: {t['duration_s']:.1f} s" if t.get("duration_s") is not None else "Duration: unknown",
            f"Speakers: {', '.join(t['speakers']) or 'none'}"]
    if t["flags"]:
        head.append(f"Flags: {', '.join(t['flags'])}")
    return "\n".join(head) + "\n\n" + t["text"] + "\n"
