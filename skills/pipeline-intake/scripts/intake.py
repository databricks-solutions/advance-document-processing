# /// script
# requires-python = ">=3.10"
# dependencies = ["pyyaml>=6", "jsonschema>=4"]
# ///
"""CLI for the pipeline intake: one JSON object per command on stdout; exit 2 on user errors."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import intake_engine as eng  # noqa: E402
from intake_bank import BankError, load_bank  # noqa: E402
from intake_catalog import CatalogConflictError  # noqa: E402
from intake_rules import RuleError  # noqa: E402
from intake_playback import playback, render_playback  # noqa: E402
from intake_schema_file import commit_schema_file, prepare_schema_file, write_template  # noqa: E402
from intake_spec import build_spec, validate, write_spec  # noqa: E402
from intake_state import load_state, new_state, save_state  # noqa: E402

BANK_DIR = Path(__file__).resolve().parent.parent / "bank"


class UsageError(ValueError):
    pass


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise UsageError(message)


def _value(raw: str, qtype: str | None = None):
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return raw
    if qtype in ("text", "path"):
        return parsed if isinstance(parsed, str) else raw
    return parsed


def _parser() -> argparse.ArgumentParser:
    p = _Parser(prog="intake.py")
    p.add_argument("--dir", default=".")
    sub = p.add_subparsers(dest="cmd", required=True, parser_class=_Parser)
    s = sub.add_parser("init")
    s.add_argument("--project", required=True)
    s.add_argument("--storage", choices=["local", "uc_volume"], default="local")
    s.add_argument("--reference-date")
    s.add_argument("--forge-release")
    sub.add_parser("next")
    s = sub.add_parser("answer")
    s.add_argument("id")
    s.add_argument("value")
    s.add_argument("--provenance")
    s.add_argument("--ref", default="")
    for name in ("dont-know", "confirm", "revise"):
        sub.add_parser(name).add_argument("id")
    s = sub.add_parser("note")
    s.add_argument("kind")
    s.add_argument("text")
    sub.add_parser("load-profile").add_argument("path")
    sub.add_parser("conflicts")
    s = sub.add_parser("resolve")
    s.add_argument("conflict")
    s.add_argument("value")
    s = sub.add_parser("rank")
    s.add_argument("order")
    s.add_argument("reason")
    sub.add_parser("playback").add_argument("--text", action="store_true")
    sub.add_parser("validate")
    sub.add_parser("write-spec")
    sub.add_parser("schema-template").add_argument("--out", required=True)
    return p


def _init(d: Path, bank, a) -> dict:
    state_path = d / ".intake" / "state.json"
    if state_path.exists():
        raise UsageError(f"already initialised: {state_path}")
    try:
        ref = date.fromisoformat(a.reference_date) if a.reference_date else date.today()
    except ValueError:
        raise UsageError(f"--reference-date must be YYYY-MM-DD, got {a.reference_date!r}") from None
    save_state(state_path, new_state(a.project, ref, a.storage, bank.version, a.forge_release))
    (d / ".intake" / "config.json").write_text(json.dumps({"storage": a.storage}) + "\n")
    if a.storage == "local":
        gi = d / ".gitignore"
        lines = gi.read_text().splitlines() if gi.exists() else []
        if ".intake/cache/" not in lines:
            gi.write_text("\n".join([*lines, ".intake/cache/"]) + "\n")
    return {"state": str(state_path), "storage": a.storage, "reference_date": ref.isoformat()}


def _run(a) -> dict:
    d = Path(a.dir)
    if a.cmd == "schema-template":
        write_template(Path(a.out))
        return {"path": a.out}
    bank = load_bank(BANK_DIR)
    if a.cmd == "init":
        return _init(d, bank, a)
    state_path = d / ".intake" / "state.json"
    if not state_path.exists():
        raise UsageError(f"not initialised: run init in {d}")
    state = load_state(state_path, bank)
    prof_path = d / ".intake" / "profile.json"
    profile = json.loads(prof_path.read_text()) if prof_path.exists() else None
    save = True
    c = a.cmd
    if c == "next":
        save, out = False, eng.next_question(bank, state)
    elif c == "answer":
        prov = {"kind": a.provenance, "ref": a.ref} if a.provenance else None
        q = bank.by_id.get(a.id)
        value, src = _value(a.value, q.type if q else None), None
        if a.id == "stage.schema_file":
            src, value, evidence = prepare_schema_file(d, value)
        eng.answer(bank, state, a.id, value, prov)  # validates before anything is copied
        if src:
            state["answers"][a.id]["evidence"] = evidence
            commit_schema_file(d, src, value)
        out = eng.next_question(bank, state)
    elif c in ("dont-know", "confirm", "revise"):
        {"dont-know": eng.dont_know, "confirm": eng.confirm, "revise": eng.revise}[c](bank, state, a.id)
        out = eng.next_question(bank, state)
    elif c == "note":
        eng.add_note(state, a.kind, a.text)
        out = {"notes": state["notes"]}
    elif c == "load-profile":
        try:
            new = json.loads(Path(a.path).read_text())
        except (OSError, json.JSONDecodeError) as e:
            raise UsageError(f"cannot read profile {a.path}: {e}") from None
        eng.load_profile(bank, state, new)
        prof_path.write_text(json.dumps(new, indent=2, sort_keys=True) + "\n")
        out = eng.next_question(bank, state)
    elif c == "conflicts":
        out = eng.detect_conflicts(bank, state)  # may drop stale resolutions, so save
    elif c == "resolve":
        eng.resolve(bank, state, a.conflict, _value(a.value))
        out = {"resolved": a.conflict, "ranking_required": eng.ranking_required(bank, state)}
    elif c == "rank":
        eng.rank(state, [x.strip() for x in a.order.split(",")], a.reason)
        out = {"ranking": state["ranking"]}
    elif c == "playback":
        pb = playback(bank, state, profile)
        out = {"text": render_playback(pb)} if a.text else pb
    elif c == "validate":
        issues = validate(bank, state, profile)
        out = {"ready": not issues, "issues": issues}
    else:  # write-spec
        spec = build_spec(bank, state, profile)
        issues = validate(bank, state, profile, spec)
        path = d / "spec.yaml"
        write_spec(path, spec)
        out = {"path": str(path), "ready": not issues, "issues": issues}
    if save:
        save_state(state_path, state)
    return out


def main(argv=None) -> int:
    try:
        out = _run(_parser().parse_args(argv))
    except (eng.AnswerError, BankError, UsageError, CatalogConflictError, RuleError) as e:
        print(json.dumps({"error": str(e)}))
        return 2
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
