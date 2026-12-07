# Audio Transcription (Preparation → Bronze)

Transcribes call recordings, voicemails, recorded statements, and dictation with the built-in
**`ai_transcribe`** AI function, which returns diarized segments (speaker, start, end, text). The
function takes no options and has hard limits, so this pattern prepares every file first:

- **Supported as is** (MP3, WAV, FLAC, Opus, M4A, within limits): transcribed directly.
- **Uncompressed AIFF**: rewritten as WAV (same samples, no codec needed).
- **WAV or AIFF over 1 hour or 512 MB**: **split** into equal WAV parts under the limit; segment
  times are shifted back onto the original file's timeline when the parts are stitched.
- **Gaps, recorded and not sent** (see [Limits without an audio codec library](#limits-without-an-audio-codec-library-and-the-oss-alternative)):
  formats `ai_transcribe` rejects (WMA, AMR, AAC, Ogg Vorbis, compressed AIFF-C) get
  `skip_reason = audio_format_not_supported`; compressed audio (MP3, M4A, FLAC, Opus) over 1 hour
  or 512 MB gets `audio_over_call_limit`.
- **Under 0.5 s or unreadable headers**: kept, with `skip_reason = audio_too_short` or
  `parse_error` (`ai_transcribe` returns "An unknown error occurred." on a few milliseconds).

Each transcript is also added to the shared prepared-file manifest as a `route = 'text'` document,
next to email bodies and Excel Markdown, so the Silver steps (classification, extraction,
`ai_mask`) read all text from one place.

It reads the `route = 'transcribe'` rows of the manifest, so it covers loose audio and audio
extracted from emails (run the [email preparation job](../email-unpack-attachments/) first; it
registers every landing file). `tinytag` (MIT, pure Python) reads the audio headers; the AIFF
rewrite and the WAV split use the standard library, so nothing is decoded or re-encoded.

The same logic ships as:

- **Bundle** under `bundle/`: a serverless job (production).
- **Notebook** under `notebooks/`: an illustration of each step (no `ai_transcribe` calls).
- **Skill** [`skills/transcribe-audio`](../skills/transcribe-audio/SKILL.md): the same helpers for a
  Claude Code, Codex, or Genie Code (install: [Agent skills](../README.md#agent-skills)).

## Architecture

```mermaid
flowchart LR
    M["prepared_files<br/>route = 'transcribe'"]
    P["Prepare (executors)<br/>direct · transcode · split · gap"]
    F["audio_files<br/>decision + parts"]
    X["ai_transcribe<br/>one call per file or part"]
    S["Stitch<br/>offsets, per-part speakers"]
    T["audio_transcripts<br/>audio_segments"]
    D["transcript.txt<br/>route = 'text'"]

    M --> P --> F --> X --> S --> T
    P -. parts, transcodes .-> M
    S --> D --> M
```

## Speakers across parts

`ai_transcribe` keeps speaker ids consistent within one call only. A split file's speakers are
labelled per part (`p2:1` is speaker 1 of part 2) and the transcript is flagged
`speakers_not_aligned_across_parts`. Aligning speakers across parts is out of scope.

## Tables

| Table | Grain | Key columns |
|---|---|---|
| `audio_files` | One row per original audio file | `action` (`direct`, `transcode`, `split`, `too_short`, `unsupported_format`, `over_limit`, `error`), `codec`, `duration_s`, `parts` (`part_file_id`, `part_index`, `offset_s`, `duration_s`, `path`), `error`, `content_sha256`, `processor_version` |
| `audio_transcripts` | One row per transcribed file | `duration_s`, `n_parts`, `n_segments`, `speakers`, `text` (one line per speaker turn), `flags`, `errors` |
| `audio_segments` | One row per diarized segment | `file_id`, `part_index`, `segment_index`, `speaker`, `start_s`, `end_s` (original timeline), `text` |
| `prepared_files` (shared) | Parts, transcodes (`source_meta.part_of`) and transcripts (`transcript_of`) are children of the audio file | |

## Quickstart

```bash
# 1. Upload the sample audio (sample_data/landing) and register it in the manifest
P=<your-profile>
databricks fs mkdirs dbfs:/Volumes/fins_genai/unstructured_preparation/landing/audio_samples --profile $P
databricks fs cp -r audio-transcription/sample_data/landing \
    dbfs:/Volumes/fins_genai/unstructured_preparation/landing/audio_samples --profile $P
(cd email-unpack-attachments/bundle && databricks bundle deploy -t dev --profile $P &&
 databricks bundle run email_unpack_attachments -t dev --profile $P --notebook-params source_subdir=audio_samples)

# 2. Deploy and run. max_part_seconds=60 makes the 83-second sample call (WAV) split into two
#    parts without an hour of audio (its MP3 copy is within one call, so it's sent as is). Omit it in production.
cd audio-transcription/bundle
databricks bundle deploy -t dev --profile $P
databricks bundle run audio_transcription -t dev --profile $P --notebook-params max_part_seconds=60

# 3. Check decisions, parts, errors, and word error rate against the reference scripts
cd ../..
uv run --with jiwer python audio-transcription/scripts/check_workspace_output.py --profile $P \
    --warehouse <warehouse-id> --schema fins_genai.unstructured_preparation \
    --root /Volumes/fins_genai/unstructured_preparation/landing/audio_samples
```

Requires the **AI Transcribe** preview (a workspace admin enables it under Previews), a region where
`ai_transcribe` is available, and serverless environment v3 or later. It's billed under AI Functions.

## Sample set and results

`sample_data/landing/` holds synthetic text-to-speech recordings (one voice per speaker), so every
file's exact words are known; they're in `expected_output.json`:

| File | Case | Result on `fevm-classic-stable` (WER) |
|---|---|---|
| `01_fnol_call_en.mp3` | English two-voice call | direct, 0.012 |
| `02_recorded_statement_en.m4a` | English, M4A | direct, 0.020 |
| `03_llamada_reclamo_es.mp3` | Spanish two-voice call | direct, 0.000 |
| `04_voicemail_en.wav` | English voicemail, WAV | direct, 0.000 |
| `05_adjuster_dictation.aiff` | AIFF | rewritten as WAV, 0.040 |
| `06_long_followup_call_en.mp3` | 83-second call, MP3 | over the 60 s split size but within one call: direct, 0.016 |
| `07_corrupt_audio.mp3` | Unreadable headers | `parse_error`, not sent |
| `08_long_followup_call_en.wav` | The same call, WAV | split into 2 parts (test threshold 60 s), 0.021, no words lost at the cut |

Word error rate is scored after removing speaker labels, punctuation, and case; numbers come back as
digits ("ten" → "10"), which counts as an error. Diarization on synthetic voices isn't reliable (the
Spanish call came back as one speaker), so the check reports speaker counts but doesn't enforce them.

## Tests

```bash
uv run pytest audio-transcription/tests skills/tests -q
```

- `test_audio_prep.py`: header probing, part boundaries, the AIFF rewrite (AIFF, AIFF-C `NONE` and
  `sowt`, stereo), frame-exact WAV splits, every decision including both gaps, lineage. Inputs are
  tones built with the standard library and the committed samples.
- `test_audio_transcript.py`: stitching (offsets, per-part speakers, partial failures, turn merging).
- `test_sample_audio.py`: preparation over the sample set equals the expected output.

## Limits and gotchas

| Topic | Detail |
|---|---|
| Limits | 1 hour and 512 MB per call; longer or larger audio returns an error, so WAV is split first and compressed audio is a gap |
| Formats | MP3, WAV, FLAC, Opus, M4A only; uncompressed AIFF is rewritten as WAV, other formats are a gap |
| Durations | Read from the headers. For MP3 without a VBR header the duration is estimated from the bitrate |
| Languages | Tuned for English and Spanish; others may be inaccurate |
| Options | None: no language hint, model choice, or diarization settings |
| Very short audio | A few milliseconds returns "An unknown error occurred."; audio under 0.5 s is skipped |
| Split cuts | WAV parts are cut on sample frames with no overlap; a word straddling the cut can be split |
| Speakers | Consistent within one call only; labelled per part for split files |
| Cost | One call per file or part; results are stored once and never recomputed |

## Notes

- **Sample data is synthetic**, and the code that generated it isn't part of this repo.
- Third-party libraries: `tinytag` (MIT) reads audio headers in the job. `jiwer` (Apache-2.0) is
  only used to score WER.

## Limits without an audio codec library, and the OSS alternative

This pattern uses only permissively licensed code, so it never decodes or re-encodes audio. What
that leaves out:

| Audio | Here | With an FFmpeg-based library |
|---|---|---|
| MP3, WAV, FLAC, Opus, M4A within 1 hour / 512 MB | Transcribed as is | Same |
| Uncompressed AIFF | Rewritten as WAV | Transcoded |
| WAV or AIFF over the limits | Split into WAV parts | Split |
| WMA, AMR, AAC, Ogg Vorbis, compressed AIFF-C | Gap: `audio_format_not_supported` | Transcoded (e.g. to FLAC) |
| MP3, M4A, FLAC, Opus over 1 hour or 512 MB | Gap: `audio_over_call_limit` | Decoded and split |

If your recordings include those, the options are to export them as MP3 or WAV (under an hour) at
the source, or to add an FFmpeg-based library such as [PyAV](https://pypi.org/project/av/) to your
own copy of `audio_prep.py`. PyAV is BSD-3-Clause, but its wheels bundle FFmpeg (LGPL-3.0) and the
GPL-2.0 `x264` / `x265` encoders, so adopting it is your choice and your license review.

## Layout

```
audio-transcription/
├── bundle/
│   ├── databricks.yml
│   ├── resources/audio_transcription.job.yml
│   └── src/
│       ├── 01_transcribe_audio.py   # job notebook
│       ├── audio_prep.py            # read headers, AIFF to WAV, WAV split, gaps (pure Python)
│       ├── audio_transcript.py      # stitch results into transcripts and segments
│       └── manifest.py              # shared manifest contract (copy)
├── notebooks/01_explore_audio_transcription.py
├── sample_data/
│   ├── expected_output.json
│   └── landing/                     # synthetic sample files
├── scripts/check_workspace_output.py
└── tests/
```
