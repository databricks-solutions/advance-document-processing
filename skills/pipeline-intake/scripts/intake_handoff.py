"""Spec -> forge sidecar (<workdir>/factory-inputs.json). Pure: no file or network access.

One mapping function per forge use-case skill turns the spec into that skill's ucs.yaml inputs, plus `not_passed`:
every answered spec item forge has no input for, so nothing the customer said is dropped silently. The adapter
never invents a value and never renames a customer's label: an item it can't pass is listed instead.
"""
from __future__ import annotations

import re
from typing import Any, Callable

from intake_forge import ForgeRelease

NAME_RE = re.compile(r"^[a-z0-9-]{1,40}$")
PREFIX_RE = re.compile(r"^[a-z0-9_]+$")
TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
# Table suffixes forge's structured skill owns (extract.py RESERVED_TYPES); a document type can't reuse one.
RESERVED_TYPES = {"parsed", "page_files", "pages", "segments", "extracted", "fields", "progress", "review", "localized",
                  "decisions", "review_candidates", "review_queue", "other"}
MASKING_PATTERN = "ai-mask-silver"
REVIEW = {"review_app": True, "queue_table": False, "no": False}  # down.review options
UNKNOWN = "unknown"  # how the spec writes a don't-know answer
DONT_KNOW = "the customer didn't know; forge asks"
WRITTEN_BY = "intake handoff"

# Spec paths the structured mapping reads; every other answered leaf is listed as not passed.
CONSUMED = {
    "project.name", "project.workspace", "sources.location", "sources.path", "profile.layout",
    "profile.multi_file_docs", "profile.grouping_key", "requirements.silver.doc_types",
    "requirements.silver.multi_page_types", "requirements.silver.domain_context", "requirements.silver.schema_file",
    "requirements.silver.fields_needed", "requirements.downstream.review", "stages.silver.options.ai_extract_mode",
}
# Sections walked for not-passed items, and keys inside them that are metadata, not answers.
SECTIONS = ("business", "sources", "profile", "requirements", "governance", "quality", "stages")
METADATA = {"provenance", "evidence", "to_confirm", "patterns"}
REASONS = {
    "stages.silver.options.enable_citations": "forge always turns citations on",
    "stages.silver.options.enable_confidence_scores": "forge always turns confidence scores on",
    "stages.silver.options.classify_scope": "forge decides it from layout",
    "stages.silver.options.extract_scope": "forge decides it from layout",
    "stages.silver.options.document_start_mark": "forge decides it from layout",
    "stages.silver.options.schema_source": "passed as provided_schema",
    "stages.bronze.options.description_element_types": "forge module 01 decides figure descriptions",
    "stages.bronze.options.large_file_guard": "forge parses PDFs over 500 pages in slices on its own",
    "quality.location": "forge wants a labels JSONL, not a folder of labeled documents",
}


class HandoffError(ValueError):
    """The spec can't be handed off as it stands (a label forge would reject, a schema that doesn't match)."""


def _get(spec: dict, path: str) -> Any:
    node: Any = spec
    for part in path.split("."):
        if not isinstance(node, dict) or part not in node:
            return None
        node = node[part]
    return node


def _container(path: str) -> bool:
    """Spec nodes that group answers; anything below them is one answer (a quantity, an object, an option)."""
    parts = path.split(".")
    return (len(parts) == 1 or path in ("business.constraints", "requirements.silver", "requirements.gold",
                                         "requirements.downstream") or (parts[0] == "stages" and len(parts) <= 3))


def _leaves(node: Any, path: str):
    if isinstance(node, dict) and node and _container(path):
        for k, v in node.items():
            if k not in METADATA:
                yield from _leaves(v, f"{path}.{k}")
    elif node not in (None, [], {}, ""):
        yield path


def _not_passed_answers(spec: dict) -> list[dict]:
    out = []
    for section in SECTIONS:
        for path in _leaves(spec.get(section), section):
            if path in CONSUMED or any(path.startswith(c + ".") for c in CONSUMED):
                continue
            out.append({"key": path, "reason": REASONS.get(path, "no forge input; kept in the spec")})
    return out


def _known(v: Any) -> bool:
    return v not in (None, UNKNOWN, "", [])


def _check_type_label(label: Any) -> str:
    if not isinstance(label, str) or not TYPE_RE.match(label) or "__" in label or label in RESERVED_TYPES:
        raise HandoffError(f"document type {label!r} breaks forge's type-name rules (snake_case, at most 40 characters, "
                           f"no '__', not one of {', '.join(sorted(RESERVED_TYPES))}); rename it in the intake")
    return label


def structured_inputs(spec: dict, schema_labels: list[str] | None) -> tuple[dict, list[dict]]:
    """forge-structured-doc-extraction inputs from a spec, and the items not passed."""
    inputs: dict[str, Any] = {}
    missing: list[dict] = []

    def skip(key: str, reason: str) -> None:
        missing.append({"key": key, "reason": reason})

    if spec["sources"].get("location") == "uc_volume" and spec["sources"].get("path"):
        inputs["volume_path"] = spec["sources"]["path"]
    else:
        skip("volume_path", "the source isn't a Unity Catalog volume")
    ws = spec["project"].get("workspace") or {}
    if ws.get("profile"):
        inputs["profile"] = ws["profile"]
    if ws.get("catalog") and ws.get("schema"):
        inputs["target_schema"] = f"{ws['catalog']}.{ws['schema']}"
    else:
        skip("target_schema", "the spec has no catalog and schema")
    name = spec["project"].get("name")
    if isinstance(name, str) and NAME_RE.match(name) and PREFIX_RE.match(name.replace("-", "_")):
        inputs["name"], inputs["prefix"] = name, name.replace("-", "_")
    else:
        reason = f"project name {name!r} isn't lowercase letters, digits, and hyphens (at most 40)"
        skip("name", reason)
        skip("prefix", reason)
    layout = spec["profile"].get("layout")
    if layout in ("packet", "one_per_file", "single_type"):
        inputs["layout"] = layout
    else:
        skip("layout", "the layout is unknown; forge proposes one from the files")
    review = _get(spec, "requirements.downstream.review")
    if review in REVIEW:
        inputs["review_app"] = REVIEW[review]
    else:
        skip("review_app", DONT_KNOW if review == UNKNOWN else "no review answer; forge asks (it has no default)")
    multi, key = spec["profile"].get("multi_file_docs"), spec["profile"].get("grouping_key")
    if multi is False:
        inputs["split_pages"] = False
    elif multi is True and key == "folder":
        inputs["split_pages"] = True
    else:
        skip("split_pages", "forge stitches files grouped by folder only")

    silver = spec["requirements"].get("silver") or {}
    types = silver.get("doc_types")
    if types == UNKNOWN:
        skip("document_types", DONT_KNOW)
    elif types:
        labels = [_check_type_label(t.get("label")) for t in types]
        if schema_labels is not None:
            unknown = [x for x in schema_labels if x not in labels]
            if unknown:
                raise HandoffError(f"the provided schema names document types the intake doesn't list: "
                                   f"{', '.join(unknown)} (intake types: {', '.join(labels)}); make them match")
        multi_types = silver.get("multi_page_types")
        multi_types = multi_types if isinstance(multi_types, list) else None  # unanswered or don't know
        precision = _get(spec, "stages.silver.options.ai_extract_mode.value") == "precision"
        doc_types = {}
        for t in types:
            entry: dict[str, Any] = {"description": t.get("description", "")}
            if layout == "packet" and multi_types is not None:
                entry["pages"] = "multi" if t["label"] in multi_types else "single"
            if precision:
                entry["mode"] = "precision"
            doc_types[t["label"]] = entry
        if layout == "packet" and multi_types is None:
            skip("document_types.pages", DONT_KNOW if silver.get("multi_page_types") == UNKNOWN
                 else "the intake has no multi-page answer; forge asks per type")
        inputs["document_types"] = doc_types
    for field, key in (("domain_context", "classify_instructions"), ("fields_needed", "fields_needed")):
        if _known(silver.get(field)):
            inputs[key] = silver[field]
        elif silver.get(field) == UNKNOWN:
            skip(key, DONT_KNOW)
    if _known(silver.get("schema_file")):
        inputs["provided_schema"] = "provided_schema" + _suffix(silver["schema_file"])
    elif silver.get("schema_file") == UNKNOWN:
        skip("provided_schema", DONT_KNOW)
    return inputs, missing + _not_passed_answers(spec)


def _suffix(path: str) -> str:
    m = re.search(r"(\.[A-Za-z0-9]+)$", path)
    return m.group(1).lower() if m else ""


MAPPERS: dict[str, Callable[[dict, list[str] | None], tuple[dict, list[dict]]]] = {
    "forge-structured-doc-extraction": structured_inputs,
}


def pick_skill(spec: dict, release: ForgeRelease) -> str:
    names = [p["name"] for p in _get(spec, "stages.silver.patterns") or []]
    for n in names:
        skill = release.covering(n)
        if skill in MAPPERS:
            return skill
    raise HandoffError(f"no forge skill in {release.tag} covers the spec's silver patterns: {', '.join(names) or 'none'}")


def privacy_gaps(spec: dict, release: ForgeRelease) -> list[str]:
    pii = _get(spec, "requirements.silver.pii")
    if pii == UNKNOWN:  # the customer doesn't know whether the documents hold personal data: stop to be safe
        return [] if release.covering(MASKING_PATTERN) else ["privacy.unknown"]
    kinds = [k for k in (pii or []) if k != "none"]
    if not kinds or release.covering(MASKING_PATTERN):
        return []
    return [f"privacy.{k}" for k in kinds]


def build_sidecar(spec: dict, spec_sha256: str, release: ForgeRelease, schema_labels: list[str] | None,
                  accepted_gaps: list[str]) -> dict:
    skill = pick_skill(spec, release)
    inputs, not_passed = MAPPERS[skill](spec, schema_labels)
    allowed = release.skills[skill].inputs
    for key in [k for k in inputs if k not in allowed]:
        del inputs[key]
        not_passed.insert(0, {"key": key, "reason": f"not an input of forge {release.tag}"})
    factory = {"written_by": WRITTEN_BY, "spec": "spec.yaml", "spec_version": spec["spec_version"], "stage": "extract",
               "forge_release": release.tag, "spec_sha256": spec_sha256, "not_passed": not_passed}
    if accepted_gaps:
        factory["accepted_gaps"] = list(accepted_gaps)
    return {"factory": factory, "skill": skill, "inputs": inputs}
