"""Compare the manifest table in the workspace with sample_data/expected_manifest.json.

    uv run email-unpack-attachments/scripts/check_workspace_manifest.py \
        --profile fevm-classic-stable --warehouse <id> \
        --table fins_genai.unstructured_preparation.prepared_files \
        --root /Volumes/fins_genai/unstructured_preparation/landing/email_samples

Only what the email preparer owns is compared: rows that later patterns add under
the same roots (transcripts, audio parts, Excel Markdown: ``transcript_of``,
``part_of``, ``markdown_of`` in ``source_meta``) are left out, and so are flags
other patterns set (such as ``excel_visual_content``).

Exits 1 and prints the differences when they don't match.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

EXPECTED = Path(__file__).resolve().parents[1] / "sample_data" / "expected_manifest.json"
PREPARER_FLAGS = {"inline_image", "needs_transcode"}  # plus duplicate_of:<file_id>
DOWNSTREAM_KEYS = ("transcript_of", "part_of", "markdown_of")


def query(sql: str, profile: str, warehouse: str) -> list[dict]:
    out = subprocess.run(
        ["databricks", "experimental", "aitools", "tools", "query", "--warehouse", warehouse, "--profile", profile, sql],
        check=True, capture_output=True, text=True,
    ).stdout
    return json.loads(out)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--root", required=True, help="the job's source folder, as a /Volumes path")
    a = ap.parse_args()

    rows = query(
        f"SELECT file_id, root_file_id, depth, member_path, path, route, ext, skip_reason, to_json(flags) AS flags "
        f"FROM {a.table} WHERE root_file_id IN (SELECT root_file_id FROM {a.table} "
        f"WHERE depth = 0 AND startswith(path, '{a.root.rstrip('/')}/')) "
        + "".join(f"AND get_json_object(source_meta, '$.{k}') IS NULL " for k in DOWNSTREAM_KEYS),
        a.profile, a.warehouse,
    )
    root_rel = {r["root_file_id"]: r["path"].removeprefix(a.root.rstrip("/") + "/") for r in rows if r["depth"] == "0"}
    by_id = {r["file_id"]: r for r in rows}
    actual: dict[str, list[dict]] = {}
    for r in rows:
        flags = json.loads(r["flags"] or "[]")
        item = {"member_path": r["member_path"], "route": r["route"], "ext": r["ext"] or None,
                "depth": int(r["depth"]), "skip_reason": r["skip_reason"] or None,
                "flags": sorted(f for f in flags if f in PREPARER_FLAGS)}
        dup = next((f.removeprefix("duplicate_of:") for f in flags if f.startswith("duplicate_of:")), None)
        if dup:
            canon = by_id[dup]
            item["duplicate_of"] = [root_rel[canon["root_file_id"]], canon["member_path"]]
        actual.setdefault(root_rel[r["root_file_id"]], []).append(item)

    expected = json.loads(EXPECTED.read_text())
    key = lambda rs: sorted(rs, key=lambda x: x["member_path"])  # noqa: E731
    problems = []
    for root in sorted(set(expected) | set(actual)):
        if key(expected.get(root, [])) != key(actual.get(root, [])):
            problems.append(root)
            print(f"MISMATCH {root}\n  expected: {key(expected.get(root, []))}\n  actual:   {key(actual.get(root, []))}")
    n = sum(len(v) for v in actual.values())
    print(f"{len(actual)} root files, {n} rows; {len(problems)} mismatched root files")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
