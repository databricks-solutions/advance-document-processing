"""The playback: a plain-text read-back of the intake so far, built from state, never from a model."""
from __future__ import annotations

import re
import textwrap
from typing import Any

from intake_bank import Bank
from intake_catalog import derive
from intake_engine import _resolve, detect_conflicts, ranking_required
from intake_spec import build_spec

_STAGES = ("preparation", "bronze", "silver", "gold", "quality")
_TO_CONFIRM = "⚠ to confirm with stakeholder"


def _fmt(v: Any) -> str:
    if v is None or v == "":
        return "(none)"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, list):
        return ", ".join(_fmt(x) for x in v)
    if isinstance(v, dict):
        if set(v) == {"value", "unit"}:
            unit = v["unit"][:-1] if v["value"] == 1 and v["unit"].endswith("s") else v["unit"]
            return f"{_fmt(v['value'])} {unit}"
        return ", ".join(f"{k}={_fmt(x)}" for k, x in v.items())
    return str(v)


def _answer(state: dict, qid: str) -> dict | None:
    a = state["answers"].get(qid)
    return a if a and a["status"] in ("confirmed", "to_confirm", "draft") else None


def _value(state: dict, qid: str) -> Any:
    a = _answer(state, qid)
    return a["value"] if a else None


_KINDS = {"stakeholder_doc": "stakeholder document", "conversation": "conversation",
          "own_understanding": "your own understanding"}
_LABELS = {
    "biz.problem": "problem statement", "biz.success_measure": "success measure",
    "biz.accuracy_target": "accuracy target", "biz.freshness_sla": "freshness target",
    "biz.throughput_daily": "daily volume", "biz.backlog": "backlog", "biz.consumers_named": "named consumers",
    "src.location": "source location", "src.path": "source path", "gt.level": "labeled documents",
    "prof.file_size": "file size", "prof.page_count": "page count", "prof.scan_quality": "scan quality",
}
_CLASSIFY = {"per_page": "classify each page", "full_document": "classify the whole document"}
_OPTION_WORDS = {
    "classify_scope": lambda v: _CLASSIFY.get(v, f"classify: {_words(v)}"),
    "document_start_mark": lambda v: "mark where each document starts" if v is True else None,
    "extract_scope": lambda v: f"extract per {v}",
    "ai_extract_mode": lambda v: f"{v} extraction mode",
    "schema_source": lambda v: "uses your schema" if v == "provided_schema" else f"schema: {_words(v)}",
    "enable_citations": lambda v: "source citations" if v is True else None,
    "enable_confidence_scores": lambda v: "confidence scores" if v is True else None,
    "flag": lambda v: f"{_words(v)} quality flag",
    "large_file_guard": lambda v: f"large-file guard: ≤{v['max_pages']} pages, ≤{v['max_mb']} MB",
}
_WIDTH = 100
_PAD = 12


def _words(v: Any) -> str:
    return str(v).replace("_", " ")


def _label(bank: Bank, qid: str) -> str:
    return _LABELS.get(qid, _words(qid.split(".", 1)[-1]))


def _empty(v: Any) -> bool:
    return v is None or v is False or v == "" or v == [] or v == {}


def _option_text(key: str, v: Any) -> str | None:
    if _empty(v):
        return None
    if key in _OPTION_WORDS:
        return _OPTION_WORDS[key](v)
    return _words(key) if v is True else f"{_words(key)}: {_fmt(v)}"


def _details(options: dict) -> list[str]:
    out = []
    for k, o in options.items():
        if k == "classify_pages" and (options.get("classify_scope") or {}).get("value") == "first_n_pages":
            continue
        if k == "classify_scope" and o["value"] == "first_n_pages":
            n = (options.get("classify_pages") or {}).get("value")
            out.append(f"classify on the first {n} pages" if n else "classify on the first pages")
        elif t := _option_text(k, o["value"]):
            out.append(t)
    return out


def _source(state: dict, bank: Bank) -> str | None:
    loc = _value(state, "src.location")
    if loc is None:
        return None
    labels = {o.value: o.label for o in bank.by_id["src.location"].options}
    place = {"uc_volume": "UC volume"}.get(loc, labels.get(loc, _words(loc)))
    path = _value(state, "src.path")
    arrival = _value(state, "src.arrival")
    when = None
    if arrival == "batch_schedule":
        iv = _value(state, "src.batch_interval")
        when = f"batch, every {_fmt(iv)}" if iv else "batch"
    elif arrival:
        when = _words(arrival)
    return " ".join(x for x in (place, path) if x) + (f"  ({when})" if when else "")


def _consume(state: dict, bank: Bank) -> str | None:
    def labels(qid: str, v: Any) -> list[str]:
        m = {o.value: o.label for o in bank.by_id[qid].options}
        return [m.get(x, _words(x)) for x in (v if isinstance(v, list) else [v])]

    parts = []
    gold = _value(state, "gold.shape")
    if gold:
        parts += [x[0].lower() + x[1:] for x in labels("gold.shape", gold)]
    cons = _value(state, "down.consumers")
    if cons:
        parts.append("read by " + ", ".join(labels("down.consumers", cons)))
    review = _value(state, "down.review")
    if review and review != "no":
        parts.append("review: " + labels("down.review", review)[0].lower())
    return "; ".join(parts) or None


def _mark(state: dict, qid: str, text: str) -> str:
    a = _answer(state, qid)
    return f"{text} {_TO_CONFIRM}" if a and a["status"] == "to_confirm" else text


def _evidence(state: dict) -> list[str]:
    def get(qid: str) -> Any:
        a = state["answers"].get(qid)
        return a["value"] if a and a.get("evidence") and a["status"] != "stale" else None

    out = []
    pc, fs = get("prof.page_count"), get("prof.file_size")
    if pc:
        out.append(f"up to {pc['max']} pages per file (median {pc['median']}, p95 {pc['p95']})")
    if fs:
        out.append(f"largest file {fs['max_mb']} MB, {fs['count_over_100mb']} over 100 MB")
    if get("prof.scan_quality"):
        out.append("scans: " + _fmt([_words(x) for x in get("prof.scan_quality")]))
    pq = get("prof.parse_confidence")
    if pq:
        out.append("parse confidence: " + ", ".join(f"{_words(k)} {v}" for k, v in pq.items()))
    if get("prof.layout"):
        out.append(f"layout: {_words(get('prof.layout'))}")
    return out


def _applicable(bank: Bank, state: dict, profile: dict | None) -> dict:
    """A view of the state without answers to questions that no longer apply (as in the spec)."""
    on = _resolve(bank, state, profile)[0]
    return {**state, "answers": {k: v for k, v in state["answers"].items() if k in on}}


def playback(bank: Bank, state: dict, profile: dict | None) -> dict:
    state = _applicable(bank, state, profile)
    derived = derive(bank, state, profile)
    flow = []
    src = _source(state, bank)
    if src:
        flow.append({"stage": "source", "items": [src]})
    for stage in _STAGES:
        s = derived["stages"].get(stage) or {"patterns": [], "options": {}}
        details = _details(s["options"])
        if s["patterns"] or details:
            flow.append({"stage": stage, "items": [p["name"] for p in s["patterns"]], "details": details})
    cons = _consume(state, bank)
    if cons:
        flow.append({"stage": "consume", "items": [cons]})
    why_a = _answer(state, "biz.problem")
    prov = why_a["provenance"] if why_a else None
    success = _answer(state, "biz.success_measure")
    constraints = []
    sla = _value(state, "biz.freshness_sla")
    if sla is not None:
        constraints.append(_mark(state, "biz.freshness_sla", f"ready ≤ {_fmt(sla)} after landing"))
    tp = _value(state, "biz.throughput_daily")
    if tp is not None:
        constraints.append(_mark(state, "biz.throughput_daily", f"~{tp:,} files/day"))
    bl = _value(state, "biz.backlog")
    if bl:
        constraints.append(_mark(state, "biz.backlog", f"{bl['files']:,}-file backlog by {bl['deadline']}"))
    open_items = []
    for item in build_spec(bank, state, profile)["open_items"]:
        m = re.match(r"^([\w.]+): (.*)$", item)
        if m and m.group(1) in bank.by_id:
            item = f"{_label(bank, m.group(1))}: {m.group(2)}"
        open_items.append(re.sub(r" \[[\w.]+\]$", "", item))
    return {
        "project": state["project"],
        "why": {"text": why_a["value"] if why_a else None,
                "source": (f"{_KINDS.get(prov['kind'], _words(prov['kind']))} {prov.get('ref', '')}".strip()
                           if prov else None),
                "to_confirm": bool(why_a and why_a["status"] == "to_confirm")},
        "success": {"text": success["value"] if success else None,
                    "to_confirm": bool(success and success["status"] == "to_confirm")},
        "constraints": constraints,
        "flow": flow,
        "evidence": _evidence(state),
        "conflicts": detect_conflicts(bank, state),
        "tradeoff_required": ranking_required(bank, state),
        "ranking": state["ranking"],
        "gaps": [f"{g['id'].split('.', 1)[-1]} — {g['recommendation']}" for g in derived["gaps"]],
        "open": open_items,
        "notes": [f"{n['kind']}: {n['text']}" for n in state["notes"]],
    }


def _wrap(text: str, first: str, rest: str) -> list[str]:
    return textwrap.wrap(text, _WIDTH - 1, initial_indent=first, subsequent_indent=rest,
                         break_long_words=False, break_on_hyphens=False) or [first.rstrip()]


def _section(label: str, lines: list[str]) -> list[str]:
    out: list[str] = []
    for i, line in enumerate(lines or ["(none)"]):
        out += _wrap(line, f"{label:<{_PAD}}" if i == 0 else " " * _PAD, " " * (_PAD + 2) if i else " " * _PAD)
    return out


def render_playback(pb: dict) -> str:
    out = [f"YOUR PIPELINE — {pb['project']} (draft)", ""]
    w = pb["why"]
    why = [w["text"] + (f"   {_TO_CONFIRM}" if w.get("to_confirm") else "")] if w["text"] else []
    if why and w["source"]:
        why.append(f"(source: {w['source']})")
    out += _section("Why", why)
    s = pb["success"]
    out += _section("Success", [s["text"] + (f"   {_TO_CONFIRM}" if s["to_confirm"] else "")] if s["text"] else [])
    out += _section("Constraints", ["; ".join(pb["constraints"])] if pb["constraints"] else [])
    out.append("")
    flow: list[str] = []
    for i, f in enumerate(pb["flow"]):
        arrow = "→ " if i else ""
        if f["stage"] in ("source", "consume"):
            flow.append(arrow + f["items"][0])
            continue
        flow.append(f"{arrow}{f['stage']}: {', '.join(f['items']) or '(built-in steps)'}")
        if f.get("details"):
            flow.append("    (" + "; ".join(f["details"]) + ")")
    for i, line in enumerate(flow):
        indented = line.startswith("    ")
        out += _wrap(line.strip() if indented else line, f"{'Flow':<{_PAD}}" if i == 0 else " " * (_PAD + (2 if indented else 0)), " " * (_PAD + 4))
    if not flow:
        out += _section("Flow", [])
    out += _section("Evidence", ["; ".join(pb["evidence"])] if pb["evidence"] else [])
    out.append("")
    out.append(f"⚠ Conflicts ({len(pb['conflicts'])})" if pb["conflicts"] else "Conflicts   (none)")
    for i, c in enumerate(pb["conflicts"], 1):
        out += _wrap(c["message"], f" {i}. ", "    ")
        choices = " | ".join(("✓ " if r["value"] == c["resolved"] else "") + r["label"] for r in c["resolutions"])
        out += _wrap(choices, "    → ", "      ")
    r = pb["ranking"]
    if r:
        trade = [f"Rank: {' · '.join(r['order'])}   (reason: {r['reason']})"]
    elif pb["tradeoff_required"]:
        trade = ["ranking required: accuracy · freshness · throughput"]
    else:
        trade = []
    out += _section("Trade-off", trade)
    out += _section("Gaps", pb["gaps"])
    out += _section("Open", pb["open"])
    out += _section("Notes", pb["notes"])
    return "\n".join(out) + "\n"
