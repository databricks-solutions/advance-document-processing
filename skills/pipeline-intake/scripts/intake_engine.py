"""The ask/answer loop: which question is next, and how answers are validated and stored."""
from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from intake_bank import Bank, Question
from intake_functions import bind
from intake_rules import UNKNOWN

_SCHEMA = Path(__file__).resolve().parent.parent / "schema" / "profile.schema.json"
_BOOLS = {"yes": True, "true": True, "no": False, "false": False}


class AnswerError(ValueError):
    """The answer or profile fact is not acceptable; the message says what would be."""


# ---- type normalization ------------------------------------------------------------------

def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _text(v: Any) -> str:
    if not isinstance(v, str) or not v.strip():
        raise AnswerError("expected non-empty text")
    return v.strip()


def _bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, str) and v.strip().lower() in _BOOLS:
        return _BOOLS[v.strip().lower()]
    raise AnswerError("expected yes or no")


def _number(v: Any) -> float | int:
    if not _is_num(v):
        raise AnswerError("expected a number")
    return v


def _date(v: Any) -> str:
    try:
        if isinstance(v, str) and date.fromisoformat(v).isoformat() == v:
            return v
    except ValueError:
        pass
    raise AnswerError("expected a date as YYYY-MM-DD")


_SCALARS = {"text": _text, "number": _number, "date": _date, "bool": _bool}


def _enum(q: Question, v: Any) -> Any:
    allowed = [o.value for o in q.options]
    for o in allowed:
        if type(o) is type(v) and o == v:
            return o
    if isinstance(v, (str, int, float)) and not isinstance(v, bool):
        key = str(v).strip().lower().replace(" ", "_")
        for o in allowed:
            if str(o) == key:
                return o
    raise AnswerError(f"expected one of: {', '.join(str(o) for o in allowed)}")


def _object(q: Question, v: Any) -> dict:
    if not isinstance(v, dict) or set(v) != set(q.fields):
        raise AnswerError(f"expected an object with exactly the fields: {', '.join(q.fields)}")
    out = {}
    for name, kind in q.fields.items():
        try:
            out[name] = _SCALARS[kind](v[name])
        except AnswerError as e:
            raise AnswerError(f"field {name!r}: {e}") from None
    return out


def normalize(q: Question, v: Any) -> Any:
    t = q.type
    if v is None and q.nullable:
        return None
    if t == "enum":
        return _enum(q, v)
    if t == "multi_enum":
        if not isinstance(v, list) or not v:
            raise AnswerError("expected a non-empty list")
        picked = {_enum(q, x) for x in v}
        return [o.value for o in q.options if o.value in picked]
    if t == "bool":
        return _bool(v)
    if t == "number":
        return _number(v)
    if t == "quantity":
        if not isinstance(v, dict) or set(v) != {"value", "unit"}:
            raise AnswerError("expected {value, unit}")
        if not _is_num(v["value"]) or v["value"] <= 0:
            raise AnswerError("value must be a number above 0")
        if v["unit"] not in q.units:
            raise AnswerError(f"unit must be one of: {', '.join(q.units)}")
        return {"value": v["value"], "unit": v["unit"]}
    if t == "list":
        if not isinstance(v, list) or not v:
            raise AnswerError("expected a non-empty list of text")
        return [_text(x) for x in v]
    if t == "text":
        return _text(v)
    if t == "path":
        if not isinstance(v, str) or not v.strip():
            raise AnswerError("expected a non-empty path")
        return v
    if t == "date":
        return _date(v)
    if t == "object":
        return _object(q, v)
    if t == "records":
        if not isinstance(v, list) or not v:
            raise AnswerError("expected a non-empty list of objects")
        return [_object(q, r) for r in v]
    raise AnswerError(f"unsupported question type {t!r}")  # pragma: no cover


# ---- active set and rule environment -----------------------------------------------------

_LIVE = {"draft", "confirmed", "to_confirm"}


def _resolve(bank: Bank, state: dict, profile: dict | None) -> tuple[set[str], dict]:
    """One pass in bank order (a `when` only uses earlier questions): the active ids and the env."""
    env: dict[str, Any] = {}
    fns = bind(env, date.fromisoformat(state["reference_date"]))
    active: set[str] = set()
    for q in bank.questions:
        on = q.when is None or (all(r in active or r not in bank.by_id for r in q.when.refs)
                                and bool(q.when.evaluate({**env, "test": _tests(profile)}, fns)))
        if on:
            active.add(q.id)
        a = state["answers"].get(q.id)
        if not on or a is None or a["status"] == "stale":
            env[q.id] = None
        elif a["status"] == "dont_know":
            env[q.id] = UNKNOWN
        else:
            env[q.id] = a["value"] if a["status"] in _LIVE else None
    return active, env


def _tests(profile: dict | None) -> dict:
    return (profile or {}).get("sample_tests") or {}


def active(bank: Bank, state: dict, qid: str) -> bool:
    return qid in _resolve(bank, state, None)[0]


def env(bank: Bank, state: dict, profile: dict | None = None) -> dict:
    return {**_resolve(bank, state, profile)[1], "test": _tests(profile)}


# ---- the loop ----------------------------------------------------------------------------

def next_question(bank: Bank, state: dict) -> dict:
    live = _resolve(bank, state, None)[0]
    for q in bank.questions:
        if q.id not in live or q.source == "derived":
            continue
        a = state["answers"].get(q.id)
        if a is not None and a["status"] not in ("draft", "stale"):
            continue
        return {
            "kind": "confirm" if a and a["status"] == "draft" else "ask",
            "id": q.id, "layer": q.layer, "ask": q.ask, "why": q.why, "type": q.type,
            "options": [{"value": o.value, "label": o.label} for o in q.options],
            "units": list(q.units), "fields": dict(q.fields),
            "prefilled": a["value"] if a else None, "evidence": a["evidence"] if a else None,
            "provenance_required": q.provenance,
        }
    return {"kind": "playback"}


def _log(state: dict, action: str, qid: str | None) -> None:
    state["log"].append({"seq": len(state["log"]) + 1, "action": action, "id": qid})


def _question(bank: Bank, state: dict, qid: str) -> Question:
    q = bank.by_id.get(qid)
    if q is None:
        raise AnswerError(f"unknown question {qid!r}")
    if not active(bank, state, qid):
        raise AnswerError(f"{qid} does not apply given the earlier answers")
    return q


def _record(value: Any, status: str, q: Question, provenance: dict | None, evidence: str | None) -> dict:
    return {"value": value, "status": status, "source": q.source, "provenance": provenance, "evidence": evidence}


def answer(bank: Bank, state: dict, qid: str, value: Any, provenance: dict | None = None) -> dict:
    q = _question(bank, state, qid)
    if q.provenance and not (isinstance(provenance, dict) and provenance.get("kind")):
        raise AnswerError(f"provenance required for {qid}")
    try:
        value = normalize(q, value)
    except AnswerError as e:
        raise AnswerError(f"{qid}: {e}") from None
    own = bool(provenance) and provenance.get("kind") == "own_understanding"
    state["answers"][qid] = _record(value, "to_confirm" if own else "confirmed", q, provenance, None)
    _log(state, "answer", qid)
    return state


def dont_know(bank: Bank, state: dict, qid: str) -> dict:
    q = _question(bank, state, qid)
    if q.required_known:
        raise AnswerError(f"{qid} must be answered; it cannot be marked don't know")
    state["answers"][qid] = _record(None, "dont_know", q, None, None)
    _log(state, "dont_know", qid)
    return state


def confirm(bank: Bank, state: dict, qid: str) -> dict:
    _question(bank, state, qid)
    a = state["answers"].get(qid)
    if a is None or a["status"] != "draft":
        raise AnswerError(f"{qid} has no draft to confirm")
    a["status"] = "confirmed"
    _log(state, "confirm", qid)
    return state


def add_note(state: dict, kind: str, text: str) -> dict:
    state["notes"].append({"kind": kind, "text": text})
    return state


def load_profile(bank: Bank, state: dict, profile: dict) -> dict:
    errors = [f"profile: {'/'.join(map(str, e.absolute_path)) or '-'}: {e.message}"
              for e in Draft202012Validator(json.loads(_SCHEMA.read_text())).iter_errors(profile)]
    staged: dict[str, tuple[Question, Any, str]] = {}
    if not errors:
        for qid, fact in profile["facts"].items():
            q = bank.by_id.get(qid)
            if q is None:
                errors.append(f"{qid}: unknown question")
            elif q.source == "ask":
                errors.append(f"{qid}: not a profile or derived question")
            else:
                try:
                    staged[qid] = (q, normalize(q, fact["value"]), fact["evidence"])
                except AnswerError as e:
                    errors.append(f"{qid}: {e}")
    if errors:
        raise AnswerError("; ".join(errors))
    for qid, (q, value, evidence) in staged.items():
        current = state["answers"].get(qid)
        if q.source == "profile" and current and current["status"] == "confirmed":
            continue
        status = "confirmed" if q.source == "derived" else "draft"
        state["answers"][qid] = _record(value, status, q, None, evidence)
    _log(state, "load_profile", None)
    return state
