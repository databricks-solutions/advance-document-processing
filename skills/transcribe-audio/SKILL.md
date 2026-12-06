---
name: transcribe-audio
description: Use when a pipeline must transcribe audio (call recordings, voicemails, recorded statements, dictation) with ai_transcribe; when recordings are longer than 1 hour or larger than 512 MB; when audio arrives in formats ai_transcribe rejects (AIFF, WMA, AAC, Ogg Vorbis, AMR) and must be converted or reported as a gap; when ai_transcribe returns "An unknown error occurred."; or when speaker labels must be kept consistent and times kept on the original recording's timeline after splitting.
---

# Transcribing Audio with ai_transcribe

## Overview

`ai_transcribe(content)` returns diarized segments (`speaker_id`, `start`, `end`, `text`). It has
**no options** and hard limits: MP3, WAV, FLAC, Opus, M4A only; **1 hour and 512 MB per call**;
tuned for English and Spanish. So **prepare every file before calling it**:

| Decision | When | What |
|---|---|---|
| `direct` | Supported format, within the limits | Transcribe as is |
| `transcode` | Uncompressed AIFF | Rewritten as WAV (same samples) |
| `split` | WAV/AIFF over `max_part_seconds` (default 59 min) or 512 MB | Equal WAV parts, each with its time offset |
| `unsupported_format` | WMA, AMR, AAC, Ogg Vorbis, compressed AIFF-C | Gap: not sent; converting needs a codec library |
| `over_limit` | MP3, M4A, FLAC, Opus over the limits | Gap: not sent; splitting needs re-encoding |
| `too_short` | Under 0.5 s | Skip: ai_transcribe returns "An unknown error occurred." |
| `error` | Unreadable headers | Skip, record the error |

Then transcribe each file or part once, **store the results** (each call is billed), and stitch parts
back together: shift segment times by the part's offset, and label speakers per part, because
`speaker_id` is consistent only within one call.

`tinytag` (MIT, pure Python) reads the headers; the AIFF rewrite and WAV split use the standard
library, so nothing is decoded and only permissively licensed code runs. The two gaps are what an
FFmpeg-based library (e.g. PyAV, whose wheels bundle LGPL FFmpeg and GPL encoders) would close; if
the project needs that, it's the customer's choice and license review. For `ai_transcribe` itself
and other AI functions, use the `databricks-ai-functions` skill.

## When to use

- Audio lands in a UC volume, or comes out of emails (see the `unpack-email-attachments` skill).
- Recordings may run longer than an hour (claims calls, hearings, meetings), or arrive as AIFF/WMA;
  each one gets a decision, and the ones that can't be sent are reported, not lost.
- Transcripts feed classification, extraction, sentiment, or `ai_mask` downstream.
- Not needed when every file is a short, supported format: call `ai_transcribe` directly.

## Core pattern

1. `prepare_audio(row, bytes, root_path, out_dir, max_part_seconds)` → an `AudioPlan`: the decision,
   the parts to transcribe (`direct` = the file itself), and WAV files to write for transcodes and
   splits. `NOT_SENT` maps the other decisions to their manifest `skip_reason`.
2. Write the WAV files; call `ai_transcribe` once per part, and **materialize the results**
   (`to_json(ai_transcribe(content))` into a table) before doing anything else with them.
3. `stitch(file_id, parts)` → one transcript (speaker turns as text, flags, errors) and segments on
   the original file's timeline.
4. Write the transcript as a text document for the next steps.

## Implementation

`scripts/audio_prep.py`, `scripts/audio_transcript.py`, and `scripts/manifest.py` (the prepared-file
manifest contract) are unit-tested, pure Python. Keep them side by side as workspace files and import
them.

```python
%pip install -q tinytag==2.3.2   # own cell; then dbutils.library.restartPython()

import json, os, sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/transcribe-audio/scripts")
from audio_prep import prepare_audio, NOT_SENT
from audio_transcript import stitch

src = "/Volumes/<catalog>/<schema>/<volume>/calls/hearing.mp3"
out_dir = "/Volumes/<catalog>/<schema>/<volume>/prepared"
with open(src, "rb") as f:
    data = f.read()
row = {"file_id": "hearing", "root_file_id": "hearing", "depth": 0, "member_path": "", "path": src,
       "ext": "mp3", "size_bytes": len(data)}
plan = prepare_audio(row, data, src, out_dir)
assert plan.action not in NOT_SENT, (plan.action, plan.error)

for child, blob in plan.children:                      # transcodes and parts
    os.makedirs(os.path.dirname(child.path), exist_ok=True)
    with open(child.path, "wb") as f:
        f.write(blob)

audio = spark.read.format("binaryFile").load([p.path for p in plan.parts])
results = {r["path"].removeprefix("dbfs:"): r["t"]                     # store these: billed per call
           for r in audio.selectExpr("path", "to_json(ai_transcribe(content)) AS t").collect()}
transcript, segments = stitch("hearing", [
    {"part_index": p.part_index, "offset_s": p.offset_s, "result": results[p.path]} for p in plan.parts],
    duration_s=plan.info.duration_s)
print(transcript["text"])
```

At scale, run `prepare_audio` on the executors with `mapInPandas` (register the modules with
`cloudpickle.register_pickle_by_value`; `addPyFile` doesn't work on serverless), write the
`ai_transcribe` results to a table once, then stitch per file with `groupBy(...).applyInPandas`. The
reference implementation below does exactly this, incrementally.

## Common mistakes

| Mistake | Fix |
|---|---|
| Sending recordings over 1 hour or 512 MB | The call errors. Split WAV into parts under the limit; report compressed audio over the limit as a gap |
| Sending AIFF, WMA, AAC, Ogg Vorbis, AMR | Only MP3, WAV, FLAC, Opus, M4A are accepted. Rewrite uncompressed AIFF as WAV; report the rest as a gap |
| Cutting an MP3 or M4A by bytes | Frames and containers break; compressed audio can't be split without re-encoding |
| Sending near-empty audio | A few milliseconds returns "An unknown error occurred." Skip audio under 0.5 s |
| Recomputing `ai_transcribe` (e.g. a lazy DataFrame used twice) | Each call is billed. Write the results to a table once, then read them |
| Keeping part-local segment times | Add each part's offset, so times are on the original recording |
| Treating `speaker_id` as global across parts | Ids are consistent within one call only. Label per part (`p2:1`) and flag the transcript |
| Expecting a language or model option | There are none; it's tuned for English and Spanish |
| Installing ffmpeg on serverless | Not possible; FFmpeg-based wheels (PyAV) bundle it, but with LGPL/GPL licenses to review |
| Trusting diarization on synthetic (TTS) test audio | Speaker counts on TTS voices are unreliable; score words (WER), not speaker counts |
| Generating TTS samples with `say` and no voice | The default voice can write a near-empty file and still succeed. Pass `-v <voice>` and check the duration |

## Notes

- Requires the **AI Transcribe** preview (enabled by a workspace admin under Previews), a supported
  region, and serverless environment v3 or later. Billed under AI Functions.
- WAV parts are cut on sample frames with no overlap; a word straddling a cut can be split.
- Durations come from the headers; for MP3 without a VBR header they're estimated from the bitrate.
- Returned shape: `{error_message, response: {duration_seconds, segments: [{start, end, speaker_id, text}]}}`.

## Reference implementation

`audio-transcription/` in the advance-document-processing repo: the serverless bundle job
(`bundle/src/01_transcribe_audio.py`) that reads the prepared-file manifest, writes `audio_files`,
`audio_transcripts`, and `audio_segments`, and adds each transcript to the manifest as text; an
illustration notebook; and synthetic sample audio with reference scripts for word error rate.
