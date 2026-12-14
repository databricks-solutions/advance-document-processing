"""Catalog derivation: intake answers + profile facts -> patterns, options, gaps, open items."""
from __future__ import annotations

from datetime import date
from typing import Any

from intake_bank import STAGES, Bank, option_labels
from intake_engine import env as build_env
from intake_functions import bind
from intake_rules import render_template, render_value

_NOT_IN_FORGE = {
    "repo_skill": "Not in forge yet; build it from a skill in this repo, or add a forge use-case skill",
    "repo_example": "Not in forge yet; build it from an example in this repo, or add a forge use-case skill",
    "not_built": "Not in forge yet and nothing exists yet; build it as a forge use-case skill",
}


class CatalogConflictError(ValueError):
    """Two catalog rules set the same (stage, key) to different values."""


def _render(value: Any, e: dict, fns: dict, labels: dict | None = None) -> Any:
    if isinstance(value, str):
        return render_value(value, e, fns, labels)
    if isinstance(value, dict):
        return {k: _render(v, e, fns, labels) for k, v in value.items()}
    if isinstance(value, list):
        return [_render(v, e, fns, labels) for v in value]
    return value


def derive(bank: Bank, state: dict, profile: dict | None) -> dict:
    e = build_env(bank, state, profile)
    fns = bind(e, date.fromisoformat(state["reference_date"]))
    stages: dict[str, dict] = {s: {"patterns": [], "options": {}} for s in STAGES}
    gaps: list[dict] = []
    open_items: list[dict] = []
    labels = option_labels(bank)
    release, pinned = None, (state.get("lock") or {}).get("forge_release")
    if bank.forge:
        if pinned and pinned not in bank.forge.releases:
            release = bank.forge.release(None)  # a pin this bank doesn't know: judge coverage by the newest release
            open_items.append({"id": "open.forge_release_unknown",
                               "text": f"The project is pinned to forge {pinned}, which this factory doesn't know; "
                                       f"coverage is shown for {release.tag}.",
                               "reason": f"bank/forge.yaml lists {', '.join(bank.forge.releases)}"})
        else:
            release = bank.forge.release(pinned)
    for rule in bank.catalog_rules:
        if not rule.when.evaluate(e, fns):
            continue
        reason = render_template(rule.reason, e, fns, labels)
        for add in rule.adds if isinstance(rule.adds, list) else [rule.adds]:
            if "pattern" in add:
                _add_pattern(bank, stages, gaps, rule.id, reason, add, release)
            elif "option" in add:
                _add_option(stages, rule.id, reason, add["option"], e, fns)
            elif "gap" in add:
                g = _render(add["gap"], e, fns, labels)  # shape checked by load_bank
                gaps.append({"id": g.pop("id", rule.id), "trigger": rule.id, "evidence": reason, **g})
            else:
                open_items.append({"id": rule.id, "text": _render(add["open_item"], e, fns, labels), "reason": reason})
    return {"stages": stages, "gaps": gaps, "open_items": open_items}


def _add_pattern(bank: Bank, stages: dict, gaps: list, rule_id: str, reason: str, add: dict, release) -> None:
    name, stage = add["pattern"], add["stage"]
    if any(p["name"] == name for p in stages[stage]["patterns"]):
        return
    availability = bank.patterns[name].availability
    entry = {"name": name, "availability": availability, "rule": rule_id, "reason": reason}
    covered_by = release.covering(name) if release else None
    if covered_by:  # the forge release in use implements it
        entry["availability"] = availability = "forge_skill"
        entry["covered_by"] = covered_by
    stages[stage]["patterns"].append(entry)
    gap_id = f"not_in_forge.{name}"
    if availability != "forge_skill" and not any(g["id"] == gap_id for g in gaps):
        gaps.append({"id": gap_id, "kind": "capability", "availability": availability, "trigger": rule_id,
                     "evidence": reason, "recommendation": _NOT_IN_FORGE[availability]})


def _add_option(stages: dict, rule_id: str, reason: str, opt: dict, e: dict, fns: dict) -> None:
    stage, key = opt["stage"], opt["key"]
    value = _render(opt["value"], e, fns)
    options = stages[stage]["options"]
    have = options.get(key)
    if have is not None:
        if have["value"] == value and type(have["value"]) is type(value):
            return
        raise CatalogConflictError(
            f"{stage}.{key}: rule {have['rule']} sets {have['value']!r}, rule {rule_id} sets {value!r}")
    options[key] = {"value": value, "rule": rule_id, "reason": reason}
    if opt.get("recommend"):
        options[key]["recommended"] = True
