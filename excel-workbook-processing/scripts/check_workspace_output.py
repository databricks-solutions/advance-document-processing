"""Compare the Excel job's tables in the workspace with sample_data/expected_output.json.

    uv run python excel-workbook-processing/scripts/check_workspace_output.py \
        --profile fevm-classic-stable --warehouse <id> \
        --schema fins_genai.unstructured_preparation \
        --root /Volumes/fins_genai/unstructured_preparation/landing/excel_samples

Checks, per sample workbook: the manifest error, profiled regions, rows read per
region (or per sheet / CSV), exact values, and Markdown documents. Exits 1 on any
mismatch.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

EXPECTED = Path(__file__).resolve().parents[1] / "sample_data" / "expected_output.json"


def query(sql, a):
    out = subprocess.run(["databricks", "experimental", "aitools", "tools", "query", "--warehouse", a.warehouse,
                          "--profile", a.profile, sql], check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def main() -> int:
    ap = argparse.ArgumentParser()
    for k in ("--profile", "--warehouse", "--schema", "--root"):
        ap.add_argument(k, required=True)
    a = ap.parse_args()
    s, root = a.schema, a.root.rstrip("/")
    name = lambda p: p.removeprefix(root + "/")  # noqa: E731

    wbs = {name(r["path"]): r for r in query(
        f"SELECT file_id, path, skip_reason FROM {s}.prepared_files WHERE startswith(path, '{root}/') AND depth = 0", a)}
    regions = query(f"""SELECT path, sheet, address, kind, header_row, read_with_reader,
        to_json(formulas_without_cache) AS fwc, to_json(header) AS header FROM {s}.excel_regions
        WHERE startswith(path, '{root}/') AND read_mode IN ('region', 'none') AND kind IS NOT NULL""", a)
    counts = query(f"""SELECT path, coalesce(data_address, '') AS addr, read_mode, sheet, count(*) AS n
        FROM {s}.excel_table_rows WHERE startswith(path, '{root}/') GROUP BY ALL""", a)
    md = query(f"""SELECT p.path, get_json_object(c.source_meta, '$.sheet') AS sheet FROM {s}.prepared_files c
        JOIN {s}.prepared_files p ON p.file_id = c.parent_file_id
        WHERE startswith(p.path, '{root}/') AND get_json_object(c.source_meta, '$.markdown_of') IS NOT NULL""", a)

    expected = json.loads(EXPECTED.read_text())
    problems = []
    for wb, exp in expected.items():
        got_err = (wbs.get(wb) or {}).get("skip_reason") or None
        if wb not in wbs:
            problems.append(f"{wb}: not in the manifest")
            continue
        if got_err != exp["error"]:
            problems.append(f"{wb}: skip_reason {got_err!r} != {exp['error']!r}")
        got_regions = sorted(
            ({"sheet": r["sheet"], "address": r["address"], "kind": r["kind"], "header_row": r["header_row"] == "true",
              "read_with_reader": r["read_with_reader"] == "true", "formulas_without_cache": json.loads(r["fwc"] or "[]")}
             for r in regions if name(r["path"]) == wb), key=lambda r: (r["sheet"], r["address"]))
        want_regions = sorted(({k: v for k, v in r.items() if k not in ("header", "data_rows")} for r in exp["regions"]),
                              key=lambda r: (r["sheet"], r["address"]))
        if got_regions != want_regions:
            problems.append(f"{wb}: regions\n    got  {got_regions}\n    want {want_regions}")
        n = {(c["addr"] or c["sheet"] or c["read_mode"]): int(c["n"]) for c in counts if name(c["path"]) == wb}
        for r in exp["regions"]:
            if "data_rows" in r and r["read_with_reader"]:
                addr = f"{r['sheet']}!{r['address']}"
                if n.get(addr) != r["data_rows"]:
                    problems.append(f"{wb}: {addr} rows {n.get(addr)} != {r['data_rows']}")
        for sheet, rows in exp["whole_sheet_rows"].items():
            if n.get(sheet) != rows:
                problems.append(f"{wb}: {sheet} rows {n.get(sheet)} != {rows} (got {n})")
        got_md = sorted(m["sheet"] for m in md if name(m["path"]) == wb)
        if got_md != sorted(exp["markdown_sheets"]):
            problems.append(f"{wb}: markdown sheets {got_md} != {exp['markdown_sheets']}")
        for c in exp["checks"]:
            where = " AND ".join(f"row:`{k}`::STRING = '{v}'" for k, v in c["row_where"].items())
            val = query(f"""SELECT row:`{c['column']}`::STRING AS v FROM {s}.excel_table_rows
                WHERE path = '{root}/{wb}' AND data_address = '{c['address']}' AND {where}""", a)
            got = [v["v"] for v in val]
            if got != [c["value"]]:
                problems.append(f"{wb}: {c['address']} {c['column']} = {got} != [{c['value']!r}]")

    for p in problems:
        print("MISMATCH " + p)
    print(f"{len(expected)} workbooks checked; {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
