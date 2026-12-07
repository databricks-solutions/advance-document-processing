"""Where each prepared file ended up: the rules behind the end-to-end check.

Every manifest row must be accounted for: unpacked (an email), in the Bronze
table for its route, covered by another row (a duplicate, or an audio part of a
transcribed file), or skipped with a reason. ``status`` gives the answer for
one row; ``MISSING`` means the pipeline lost it.

Pure Python, no Spark. The route names and flag prefix match ``manifest.py``
(a test checks).
"""

from __future__ import annotations

ROUTE_EMAIL, ROUTE_PARSE, ROUTE_EXCEL = "email", "parse", "excel"
ROUTE_TRANSCRIBE, ROUTE_TEXT = "transcribe", "text"
FLAG_DUPLICATE_OF = "duplicate_of:"

# Where each route's Bronze output lives (keys of the ``bronze`` argument to ``status``).
BRONZE_FOR_ROUTE = {
    ROUTE_EMAIL: "unpacked_emails",  # emails with at least one child row
    ROUTE_PARSE: "parsed_documents",
    ROUTE_EXCEL: "excel_regions",
    ROUTE_TRANSCRIBE: "audio_files",
    ROUTE_TEXT: "text_documents",
}

SKIPPED, DUPLICATE, AUDIO_PART, MISSING = "skipped", "duplicate", "audio_part", "missing"
PARSE_FAILED = "parse_failed"
STATUS_FOR_ROUTE = {ROUTE_EMAIL: "unpacked", ROUTE_PARSE: "parsed", ROUTE_EXCEL: "excel",
                    ROUTE_TRANSCRIBE: "transcribed", ROUTE_TEXT: "text"}


def status(row: dict, bronze: dict[str, set[str]], parse_failed: set[str] = frozenset()) -> str:
    """The row's status. ``row`` has ``file_id``, ``parent_file_id``, ``route``,
    ``skip_reason``, ``flags`` (list), ``source_meta`` (dict); ``bronze`` maps each
    value of BRONZE_FOR_ROUTE to the file ids found there."""
    if row.get("skip_reason"):
        return SKIPPED
    if any(f.startswith(FLAG_DUPLICATE_OF) for f in row.get("flags") or []):
        return DUPLICATE
    meta = row.get("source_meta") or {}
    if meta.get("part_of"):  # an audio part or conversion: covered by its original file
        return AUDIO_PART if meta["part_of"] in bronze.get("audio_files", set()) else MISSING
    route = row.get("route")
    if route not in BRONZE_FOR_ROUTE:
        return MISSING  # unsupported without a skip reason shouldn't happen
    if row["file_id"] not in bronze.get(BRONZE_FOR_ROUTE[route], set()):
        return MISSING
    if route == ROUTE_PARSE and row["file_id"] in parse_failed:
        return PARSE_FAILED
    return STATUS_FOR_ROUTE[route]


def summarize(statuses: list[str]) -> dict[str, int]:
    out: dict[str, int] = {}
    for s in statuses:
        out[s] = out.get(s, 0) + 1
    return dict(sorted(out.items()))
