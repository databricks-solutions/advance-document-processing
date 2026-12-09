"""The playback: a plain-text read-back of the intake so far, built from state, never from a model."""
from __future__ import annotations

from typing import Any

from intake_bank import Bank
from intake_catalog import derive
from intake_engine import detect_conflicts, ranking_required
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
            return f"{_fmt(v['value'])} {v['unit']}"
        return ", ".join(f"{k}={_fmt(x)}" for k, x in v.items())
    return str(v)


def _answer(state: dict, qid: str) -> dict | None:
    a = state["answers"].get(qid)
    return a if a and a["status"] in ("confirmed", "to_confirm", "draft") else None


def _value(state: dict, qid: str) -> Any:
    a = _answer(state, qid)
    return a["value"] if a else None


def playback(bank: Bank, state: dict, profile: dict | None) -> dict:
    derived = derive(bank, state, profile)
    flow = []
    for stage in _STAGES:
        s = derived["stages"].get(stage) or {"patterns": [], "options": {}}
        items = [p["name"] for p in s["patterns"]]
        items += [f"{k}={_fmt(o['value'])}" for k, o in s["options"].items()]
        if items:
            flow.append({"stage": stage, "items": items})
    why = _value(state, "biz.problem")
    prov = (_answer(state, "biz.problem") or {}).get("provenance")
    success = _answer(state, "biz.success_measure")
    constraints = []
    for label, qid in (("freshness", "biz.freshness_sla"), ("throughput/day", "biz.throughput_daily"),
                       ("backlog", "biz.backlog")):
        v = _value(state, qid)
        if v is not None:
            constraints.append(f"{label} {_fmt(v)}")
    evidence = [f"{qid}: {_fmt(a['value'])}" for qid, a in state["answers"].items()
                if a.get("evidence") and a["status"] != "stale"]
    open_items = build_spec(bank, state, profile)["open_items"]
    return {
        "project": state["project"],
        "why": {"text": why, "source": f"{prov['kind']} {prov.get('ref', '')}".strip() if prov else None},
        "success": {"text": success["value"] if success else None,
                    "to_confirm": bool(success and success["status"] == "to_confirm")},
        "constraints": constraints,
        "flow": flow,
        "evidence": sorted(evidence),
        "conflicts": detect_conflicts(bank, state),
        "tradeoff_required": ranking_required(bank, state),
        "ranking": state["ranking"],
        "gaps": [f"{g['id']} ({g['kind']})" for g in derived["gaps"]],
        "open": open_items,
        "notes": [f"{n['kind']}: {n['text']}" for n in state["notes"]],
    }


def _section(label: str, lines: list[str]) -> list[str]:
    lines = lines or ["(none)"]
    pad = " " * 12
    return [f"{label:<12}{lines[0]}", *[pad + x for x in lines[1:]]]


def render_playback(pb: dict) -> str:
    out = [f"YOUR PIPELINE — {pb['project']} (draft)", ""]
    why = [pb["why"]["text"]] if pb["why"]["text"] else []
    if why and pb["why"]["source"]:
        why.append(f"(source: {pb['why']['source']})")
    out += _section("Why", why)
    s = pb["success"]
    out += _section("Success", [f"{s['text']}{'   ' + _TO_CONFIRM if s['to_confirm'] else ''}"] if s["text"] else [])
    out += _section("Constraints", ["; ".join(pb["constraints"])] if pb["constraints"] else [])
    out.append("")
    flow = [f"{'→ ' if i else ''}{f['stage']}: {'; '.join(f['items'])}" for i, f in enumerate(pb["flow"])]
    out += _section("Flow", flow)
    out += _section("Evidence", pb["evidence"])
    out.append("")
    out.append(f"⚠ Conflicts ({len(pb['conflicts'])})" if pb["conflicts"] else "Conflicts   (none)")
    for i, c in enumerate(pb["conflicts"], 1):
        out.append(f" {i}. {c['message']}")
        choices = " | ".join(r["label"] for r in c["resolutions"])
        out.append(f"    → {choices}" + (f"   [chosen: {c['resolved']}]" if c["resolved"] else ""))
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
