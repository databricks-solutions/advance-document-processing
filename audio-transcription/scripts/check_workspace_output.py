"""Compare the audio job's tables with sample_data/expected_output.json, and score
transcription quality as word error rate (WER) against the reference scripts.

    uv run --with jiwer python audio-transcription/scripts/check_workspace_output.py \
        --profile fevm-classic-stable --warehouse <id> \
        --schema fins_genai.unstructured_preparation \
        --root /Volumes/fins_genai/unstructured_preparation/landing/audio_samples

Hard checks: decision (direct / transcode / split / too_short / unsupported_format /
over_limit / error), number of parts, the skip reason recorded on the manifest (and
no transcript for files that aren't sent), the split-speaker flag, a transcript document in
the manifest, and WER at or under each file's threshold. The speaker count is
reported, not enforced (diarization on synthetic voices isn't ours to control).
Exits 1 on any failed hard check.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import unicodedata
from pathlib import Path

import jiwer

EXPECTED = Path(__file__).resolve().parents[1] / "sample_data" / "expected_output.json"


def query(sql, a):
    out = subprocess.run(["databricks", "experimental", "aitools", "tools", "query", "--warehouse", a.warehouse,
                          "--profile", a.profile, sql], check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def normalize(text: str) -> str:
    # Speaker labels: "Speaker 1:" or, for split files, "Speaker p2:1:".
    text = re.sub(r"^Speaker (?:p\d+:)?[^:\s]+:\s*", "", text, flags=re.M)
    text = unicodedata.normalize("NFKC", text).lower()
    text = re.sub(r"[^\w\s']", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def main() -> int:
    ap = argparse.ArgumentParser()
    for k in ("--profile", "--warehouse", "--schema", "--root"):
        ap.add_argument(k, required=True)
    a = ap.parse_args()
    s, root = a.schema, a.root.rstrip("/")
    name = lambda p: p.removeprefix(root + "/")  # noqa: E731

    files = {name(r["path"]): r for r in query(
        f"""SELECT m.path, m.skip_reason, f.action, size(f.parts) AS n_parts, t.text, to_json(t.speakers) AS speakers,
                   to_json(t.flags) AS flags, to_json(t.errors) AS errors,
                   (SELECT count(*) FROM {s}.prepared_files d WHERE d.parent_file_id = m.file_id
                      AND get_json_object(d.source_meta, '$.transcript_of') IS NOT NULL) AS docs
            FROM {s}.prepared_files m
            LEFT JOIN {s}.audio_files f ON f.file_id = m.file_id
            LEFT JOIN {s}.audio_transcripts t ON t.file_id = m.file_id
            WHERE m.depth = 0 AND startswith(m.path, '{root}/')""", a)}

    problems, rows = [], []
    for wb, exp in json.loads(EXPECTED.read_text()).items():
        got = files.get(wb)
        if not got:
            problems.append(f"{wb}: not in the manifest")
            continue
        if got["action"] != exp["action"]:
            problems.append(f"{wb}: action {got['action']} != {exp['action']}")
        if int(got["n_parts"] or 0) != exp["n_parts"]:
            problems.append(f"{wb}: parts {got['n_parts']} != {exp['n_parts']}")
        if (got["skip_reason"] or None) != exp["skip_reason"]:  # the query tool returns NULL as ""
            problems.append(f"{wb}: skip_reason {got['skip_reason']!r} != {exp['skip_reason']!r}")
        if exp["skip_reason"]:  # not sent to ai_transcribe: no transcript expected
            if got["text"] or int(got["docs"] or 0):
                problems.append(f"{wb}: has a transcript but should not have been sent")
            rows.append((wb, "-", "-", f"not sent ({exp['skip_reason']})"))
            continue
        flags = json.loads(got["flags"] or "[]")
        if (exp["n_parts"] > 1) != ("speakers_not_aligned_across_parts" in flags):
            problems.append(f"{wb}: split-speaker flag {flags}")
        if int(got["docs"]) != 1:
            problems.append(f"{wb}: {got['docs']} transcript documents in the manifest, expected 1")
        if json.loads(got["errors"] or "[]"):
            problems.append(f"{wb}: transcribe errors {got['errors']}")
        wer = jiwer.wer(normalize(exp["reference"]), normalize(got["text"] or ""))
        if wer > exp["max_wer"]:
            problems.append(f"{wb}: WER {wer:.3f} > {exp['max_wer']}")
        speakers = json.loads(got["speakers"] or "[]")
        rows.append((wb, f"{wer:.3f}", f"<= {exp['max_wer']}", f"{len(speakers)} (script: {exp['speakers']}) {speakers}"))

    print(f"{'file':34} {'WER':>6}  {'limit':8} speakers")
    for r in rows:
        print(f"{r[0]:34} {r[1]:>6}  {r[2]:8} {r[3]}")
    for p in problems:
        print("MISMATCH " + p)
    print(f"{len(rows)} files checked; {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
