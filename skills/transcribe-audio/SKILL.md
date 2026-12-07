---
name: transcribe-audio
description: Use when a Databricks pipeline transcribes audio (call recordings, voicemails, recorded statements, dictation) with ai_transcribe - recordings over 1 hour or 512 MB that must be split, formats ai_transcribe rejects (AIFF, WMA, AAC, Ogg Vorbis, AMR) that must be converted or reported as gaps, ai_transcribe returning "An unknown error occurred.", or split recordings whose segments must be stitched back onto the original timeline with per-part speaker labels.
---

# Transcribing Audio with ai_transcribe

## Overview

`ai_transcribe(content)` returns diarized segments (`speaker_id`, `start`, `end`, `text`). It has
**no options** and hard limits: MP3, WAV, FLAC, Opus, M4A only; **1 hour and 512 MB per call**;
tuned for English and Spanish. So **prepare every file before calling it**:

| Decision | When | What | Manifest `skip_reason` |
|---|---|---|---|
| `direct` | Supported format within one call: compressed up to 1 hour, WAV up to `max_part_seconds`; up to 512 MB | Transcribe as is | |
| `transcode` | Uncompressed AIFF | Rewritten as WAV (same samples) | |
| `split` | WAV/AIFF over `max_part_seconds` (default 59 min) or 512 MB | Equal WAV parts, each with its time offset | |
| `unsupported_format` | WMA, AMR, AAC, Ogg Vorbis, compressed AIFF-C (also when their headers are unreadable) | Gap: not sent; converting needs a codec library | `audio_format_not_supported` |
| `over_limit` | MP3, M4A, FLAC, Opus over 1 hour or 512 MB | Gap: not sent; splitting needs re-encoding | `audio_over_call_limit` |
| `too_short` | Under 0.5 s | Skip: ai_transcribe returns "An unknown error occurred." | `audio_too_short` |
| `error` | Unreadable headers (including zero duration) | Skip, record the error | `parse_error` |

`NOT_SENT` in `audio_prep.py` maps the last four decisions to their `skip_reason`.

Then transcribe each file or part once, **store the results** (each call is billed), and stitch
parts back together: shift segment times by the part's offset, and label speakers per part,
because `speaker_id` is consistent only within one call. Aligning speakers across parts is out
of scope.

`tinytag` (MIT, pure Python) reads the headers; the AIFF rewrite and WAV split use the standard
library, so nothing is decoded and only permissively licensed code runs. The two gaps are what an
FFmpeg-based library (e.g. PyAV, whose wheels bundle LGPL FFmpeg and GPL encoders) would close; if
the project needs that, it's the customer's choice and license review. For `ai_transcribe` itself
and other AI functions, use the `databricks-ai-functions` skill if it's installed.

## When to use

- Audio lands in a UC volume, or comes out of emails (see the `unpack-email-attachments` skill).
- Recordings may run longer than an hour (claims calls, hearings, meetings), or arrive as AIFF/WMA;
  each one gets a decision, and the ones that can't be sent are reported, not lost.
- Transcripts feed classification, extraction, sentiment, or `ai_mask` downstream.
- Not needed when every file is a short, supported format: call `ai_transcribe` directly.

## Core pattern

1. `prepare_audio(row, data, root_path, out_dir, max_part_seconds=3540)` → an `AudioPlan`: the
   decision, the parts to transcribe (`direct` = the file itself), and WAV files to write for
   transcodes and splits (`plan.children`). `row` needs `file_id, root_file_id, depth,
   member_path, path, ext, size_bytes`, with `ext` **from the content**
   (`manifest.sniff_ext`): an `.ogg` holding Opus is accepted, Ogg Vorbis isn't. `root_path` is
   the top-level file's path (the audio file, or the email it came from).
2. Write the WAV files; call `ai_transcribe` once per part, and **materialize the results**
   (`to_json(ai_transcribe(content))` into a table) before doing anything else with them.
3. `stitch(file_id, parts, duration_s)` → one transcript (speaker turns as text) and segments on
   the original file's timeline. Flags: `speakers_not_aligned_across_parts` (several parts) and
   `partial_transcript` (a part failed); a failed part's message is in `transcript["errors"]` as
   `"part N: ..."`, not raised.
4. `transcript_document(transcript, file_name)` returns the transcript as text (a header with
   duration, speakers, and flags, then the turns). Write it as `transcript.txt`; with a manifest,
   add it as a `route = 'text'` child with `source_meta.transcript_of`.

## Where the code runs

The helpers are plain Python; the example below is **Databricks notebook code** (`spark`,
`/Volumes`, `ai_transcribe`).

- **Genie Code:** the skill is installed at
  `/Workspace/Users/<you>/.assistant/skills/transcribe-audio/scripts` (or
  `/Workspace/.assistant/skills/...` when an admin installs it for the workspace). Put that
  folder on `sys.path`.
- **Claude Code, Codex** (the agent runs locally): copy `scripts/*.py` into the bundle's `src/`
  next to the job notebook (bundles upload them as files, not notebooks), declare
  `tinytag==2.3.2` in the job's serverless environment, and run the job. Test the helpers locally
  with `uv run --with tinytag==2.3.2`.
- Run `%pip install` in its own cell and `dbutils.library.restartPython()` in the next one;
  the restart clears everything defined before it.

## Implementation

`scripts/audio_prep.py`, `scripts/audio_transcript.py`, and `scripts/manifest.py` (the prepared-file
manifest contract) are unit-tested, pure Python. Keep them side by side and import them.

Cell 1:

```
%pip install -q tinytag==2.3.2
```

Cell 2:

```python
dbutils.library.restartPython()
```

Cell 3:

```python
import os, sys
sys.path.insert(0, "/Workspace/Users/<you>/.assistant/skills/transcribe-audio/scripts")
from audio_prep import prepare_audio, NOT_SENT
from audio_transcript import stitch, transcript_document
from manifest import make_file_id, sniff_ext

src = "/Volumes/<catalog>/<schema>/<volume>/calls/claim_call.mp3"
out_dir = "/Volumes/<catalog>/<schema>/<volume>/prepared"
raw_table = "<catalog>.<schema>.audio_transcribe_raw"
with open(src, "rb") as f:
    data = f.read()
fid = make_file_id(src)
row = {"file_id": fid, "root_file_id": fid, "depth": 0, "member_path": "", "path": src,
       "ext": sniff_ext(data, src), "size_bytes": len(data)}
plan = prepare_audio(row, data, src, out_dir)

if plan.action in NOT_SENT:
    print(f"not sent: {plan.action} -> skip_reason {NOT_SENT[plan.action]}: {plan.error}")
else:
    for child, blob in plan.children:                  # transcodes and parts
        os.makedirs(os.path.dirname(child.path), exist_ok=True)
        with open(child.path, "wb") as f:
            f.write(blob)
    # Billed per call: write the results to a table once, then read them back.
    (spark.read.format("binaryFile").load([p.path for p in plan.parts])
          .selectExpr("regexp_replace(path, '^dbfs:', '') AS path", "to_json(ai_transcribe(content)) AS t")
          .write.mode("overwrite").saveAsTable(raw_table))
    results = {r.path: r.t for r in spark.table(raw_table).collect()}
    transcript, segments = stitch(fid, [
        {"part_index": p.part_index, "offset_s": p.offset_s, "result": results[p.path]} for p in plan.parts],
        duration_s=plan.info.duration_s)
    print(transcript_document(transcript, os.path.basename(src)))
```

At scale, run `prepare_audio` on the executors with `mapInPandas` (register `manifest`,
`audio_prep`, and `audio_transcript` with `cloudpickle.register_pickle_by_value`; `addPyFile`
doesn't work on serverless), write the `ai_transcribe` results to a table once, then stitch per
file with `groupBy(...).applyInPandas`. The reference implementation below does exactly this,
incrementally.

## Common mistakes

| Mistake | Fix |
|---|---|
| Sending recordings over 1 hour or 512 MB | The call errors. Split WAV into parts under the limit; report compressed audio over the limit as a gap |
| Sending AIFF, WMA, AAC, Ogg Vorbis, AMR | Only MP3, WAV, FLAC, Opus, M4A are accepted. Rewrite uncompressed AIFF as WAV; report the rest as a gap |
| Taking the format from the file name | Sniff it (`sniff_ext`): `.ogg` can hold Opus (accepted) or Vorbis (not) |
| Cutting an MP3 or M4A by bytes | Frames and containers break; compressed audio can't be split without re-encoding |
| Sending near-empty audio | A few milliseconds returns "An unknown error occurred." Skip audio under 0.5 s |
| Recomputing `ai_transcribe` (e.g. a lazy DataFrame used twice) | Each call is billed. Write the results to a table once, then read them |
| Keeping part-local segment times | Add each part's offset, so times are on the original recording |
| Treating `speaker_id` as global across parts | Ids are consistent within one call only. Label per part (`p2:1`) and flag the transcript |
| Expecting a language or model option | There are none; it's tuned for English and Spanish |
| Installing ffmpeg on serverless | Not possible; FFmpeg-based wheels (PyAV) bundle it, but with LGPL/GPL licenses to review |
| Trusting diarization on synthetic (TTS) test audio | Speaker counts on TTS voices are unreliable; score words (WER), not speaker counts |

## Notes

- Requires the **AI Transcribe** preview (enabled by a workspace admin under Previews), a supported
  region, and serverless environment v3 or later (verified on v4). Billed under AI Functions.
- WAV parts are cut on sample frames with no overlap; a word straddling a cut can be split.
- Durations come from the headers; for MP3 without a VBR header they're estimated from the bitrate.
- Memory: the file and, for a split, every part are held in memory, so a WAV near 512 MB needs
  about 2-3 times its size. At scale, prepare on the executors.
- Returned shape: `{error_message, response: {duration_seconds, segments: [{start, end, speaker_id, text}]}}`.

## Reference implementation

`audio-transcription/` in the source repo (advance-document-processing): the serverless bundle
job (`bundle/src/01_transcribe_audio.py`) that reads the prepared-file manifest, writes
`audio_files`, `audio_transcripts`, and `audio_segments`, and adds each transcript to the
manifest as text; an illustration notebook; and synthetic sample audio with reference scripts for
word error rate.
