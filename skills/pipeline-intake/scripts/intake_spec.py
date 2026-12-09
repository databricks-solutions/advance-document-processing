"""Turn intake state into a validated, byte-stable spec.yaml."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

from intake_bank import Bank
from intake_catalog import derive
from intake_engine import _resolve, detect_conflicts, ranking_required, recorded

_SCHEMA = Path(__file__).resolve().parent.parent / "schema" / "spec.schema.json"


def _put(root: dict, path: str, value: Any) -> None:
    *parents, leaf = path.split(".")
    node = root
    for p in parents:
        node = node.setdefault(p, {})
    if isinstance(node.get(leaf), dict) and isinstance(value, dict):
        node[leaf].update(value)
    else:
        node[leaf] = value


def build_spec(bank: Bank, state: dict, profile: dict | None) -> dict:
    live = _resolve(bank, state, None)[0]
    spec: dict[str, Any] = {
        "spec_version": state["spec_version"],
        "project": {"reference_date": state["reference_date"], "storage": state["storage"]},
        "business": {"provenance": {}, "to_confirm": []},
        "sources": {}, "profile": {"evidence": {}}, "requirements": {}, "governance": {},
    }
    open_items: list[str] = []
    for q in bank.questions:
        if q.id not in live:
            continue
        a = state["answers"].get(q.id)
        if a is None:
            if q.default is not None:
                _put(spec, q.spec_field, q.default)
            continue
        if a["status"] == "stale":
            continue
        if a["status"] == "dont_know":
            _put(spec, q.spec_field, "unknown")
            open_items.append(f"{q.id}: don't know")
            continue
        _put(spec, q.spec_field, a["value"])
        if a["status"] == "to_confirm":
            spec["business"]["to_confirm"].append(q.id)
            open_items.append(f"{q.id}: to confirm with stakeholder")
        if a.get("provenance"):
            spec["business"]["provenance"][q.id] = {"kind": a["provenance"].get("kind"),
                                                    "ref": a["provenance"].get("ref", "")}
        if a.get("evidence"):
            spec["profile"]["evidence"][q.id] = a["evidence"]
    spec["business"]["to_confirm"].sort()

    conflicts = detect_conflicts(bank, state)
    for path, value in recorded(bank, state).items():
        _put(spec, path, value)
    derived = derive(bank, state, profile)
    quality = spec.setdefault("quality", {})
    quality.setdefault("acceptance", "measured")
    flag = derived["stages"]["quality"]["options"].get("flag")
    if flag is not None:
        quality["flag"] = flag["value"]
    open_items += [f"{o['text']} [{o['id']}]" for o in derived["open_items"]]

    ranking = state["ranking"]
    spec.update({
        "stages": derived["stages"],
        "tradeoffs": {"ranking": ranking["order"], "reason": ranking["reason"]} if ranking else None,
        "conflicts": [{"id": c["id"], "resolution": c["resolved"]} for c in conflicts],
        "gaps": derived["gaps"],
        "open_items": sorted(open_items),
        "notes": state["notes"],
        "gates": {f"G{i}": None for i in range(1, 6)},
        "lock": {"bank_version": state["bank_version"], **state["lock"]},
    })
    return spec


def validate(bank: Bank, state: dict, profile: dict | None) -> list[str]:
    spec = build_spec(bank, state, profile)
    errors = [f"{'/'.join(map(str, e.absolute_path)) or '-'}: {e.message}"
              for e in Draft202012Validator(json.loads(_SCHEMA.read_text())).iter_errors(spec)]
    live = _resolve(bank, state, None)[0]
    for q in bank.questions:
        if q.id not in live:
            continue
        a = state["answers"].get(q.id)
        status = a["status"] if a else None
        if q.required_known and status in (None, "dont_know", "stale"):
            errors.append(f"{q.id}: required")
        if status is None and q.source != "derived" and q.default is None:
            errors.append(f"{q.id}: unanswered")
        if status in ("draft", "stale"):
            errors.append(f"{q.id}: not confirmed")
    for c in detect_conflicts(bank, state):
        if c["resolved"] is None:
            errors.append(f"{c['id']}: unresolved")
    if ranking_required(bank, state) and state["ranking"] is None:
        errors.append("tradeoffs: ranking required")
    return errors


def write_spec(path: Path, spec: dict) -> None:
    Path(path).write_text(yaml.safe_dump(spec, sort_keys=True, allow_unicode=True, default_flow_style=False))
