# /// script
# requires-python = ">=3.10"
# dependencies = ["pyyaml>=6", "jsonschema>=4"]
# ///
"""CLI for the pipeline intake: one JSON object per command on stdout; exit 2 on user errors."""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import intake_engine as eng  # noqa: E402
import yaml  # noqa: E402
from intake_bank import BankError, load_bank  # noqa: E402
from intake_catalog import CatalogConflictError  # noqa: E402
from intake_forge import ForgeError  # noqa: E402
from intake_handoff import WRITTEN_BY, HandoffError, build_sidecar, privacy_gaps  # noqa: E402
from intake_rules import RuleError  # noqa: E402
from intake_playback import playback, render_playback  # noqa: E402
from intake_schema_file import commit_schema_file, prepare_schema_file, schema_labels, write_template  # noqa: E402
from intake_spec import build_spec, validate, write_spec  # noqa: E402
from intake_state import load_state, new_state, save_state  # noqa: E402

BANK_DIR = Path(__file__).resolve().parent.parent / "bank"
SKILL_DIR = Path(__file__).resolve().parent.parent


def installed_pin(skill_dir: Path | None = None) -> str | None:
    """forge_release from the factory.json an installer wrote next to this skill, if any."""
    import os
    d = skill_dir or Path(os.environ.get("INTAKE_SKILL_DIR") or SKILL_DIR)
    try:
        pin = json.loads((d / "factory.json").read_text()).get("forge_release")
    except (OSError, json.JSONDecodeError, AttributeError):
        return None
    return pin if isinstance(pin, str) and pin else None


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
    s = sub.add_parser("handoff")
    s.add_argument("--workdir")
    s.add_argument("--forge-release")
    s.add_argument("--accept-gaps", action="store_true")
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
    forge_release = a.forge_release or installed_pin()
    if forge_release and bank.forge is not None:
        bank.forge.release(forge_release)  # ForgeError (exit 2) for a release the adapter doesn't know
    save_state(state_path, new_state(a.project, ref, a.storage, bank.version, forge_release))
    (d / ".intake" / "config.json").write_text(json.dumps({"storage": a.storage}) + "\n")
    if a.storage == "local":
        gi = d / ".gitignore"
        lines = gi.read_text().splitlines() if gi.exists() else []
        if ".intake/cache/" not in lines:
            gi.write_text("\n".join([*lines, ".intake/cache/"]) + "\n")
    return {"state": str(state_path), "storage": a.storage, "reference_date": ref.isoformat(),
            "forge_release": forge_release}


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
    elif c == "handoff":
        save, out = False, _handoff(d, bank, state, profile, a)
    else:  # write-spec
        spec = build_spec(bank, state, profile)
        issues = validate(bank, state, profile, spec)
        path = d / "spec.yaml"
        write_spec(path, spec)
        out = {"path": str(path), "ready": not issues, "issues": issues}
    if save:
        save_state(state_path, state)
    return out


SIDECAR = "factory-inputs.json"


def _handoff(d: Path, bank, state: dict, profile: dict | None, a) -> dict:
    """Write <workdir>/factory-inputs.json for forge from the spec on disk (it must match the current state)."""
    spec = build_spec(bank, state, profile)
    issues = validate(bank, state, profile, spec)
    if issues:
        raise UsageError(f"the spec isn't ready ({len(issues)} issues); run validate, fix them, then write-spec")
    spec_path = d / "spec.yaml"
    if not spec_path.is_file() or yaml.safe_load(spec_path.read_text(encoding="utf-8")) != spec:
        raise UsageError("spec.yaml is missing or older than the answers; run write-spec first")
    pinned = state["lock"].get("forge_release")
    if not pinned and a.forge_release:
        # Pin an unpinned project to the release it is handed to, so later handoffs and the spec's coverage agree.
        if bank.forge is None:
            raise UsageError("bank/forge.yaml is missing")
        bank.forge.release(a.forge_release)  # ForgeError for an unknown tag, before anything changes
        state["lock"]["forge_release"] = pinned = a.forge_release
        spec = build_spec(bank, state, profile)
        if validate(bank, state, profile, spec):
            raise UsageError(f"pinning forge {pinned} changes the spec; run write-spec, then handoff")
        write_spec(spec_path, spec)
        save_state(d / ".intake" / "state.json", state)
    if pinned and a.forge_release and a.forge_release != pinned:
        raise UsageError(f"the project is pinned to forge {pinned}; drop --forge-release or use {pinned}")
    tag = pinned or a.forge_release
    if not tag:
        raise UsageError("no forge release pinned for this project; pass --forge-release <tag>")
    if bank.forge is None:
        raise UsageError("bank/forge.yaml is missing")
    release = bank.forge.release(tag)
    gaps = privacy_gaps(spec, release)
    if gaps and not a.accept_gaps:
        if gaps == ["privacy.unknown"]:
            what = "the customer doesn't know whether the documents hold personal data, and forge can't mask it"
        else:
            what = f"forge would write unmasked {', '.join(g.removeprefix('privacy.') for g in gaps)} data into tables"
        raise UsageError(f"{what} (no masking in forge {tag}); rerun with --accept-gaps to accept")
    workdir = Path(a.workdir) if a.workdir else d
    target = workdir / SIDECAR
    if target.exists():
        try:
            existing = json.loads(target.read_text())
        except (json.JSONDecodeError, UnicodeDecodeError):
            existing = None
        if not (isinstance(existing, dict) and isinstance(existing.get("factory"), dict)
                and existing["factory"].get("written_by") == WRITTEN_BY):
            raise UsageError(f"{target} was not written by handoff; move it away first")
    schema_rel = (spec["requirements"].get("silver") or {}).get("schema_file")
    schema_rel = schema_rel if isinstance(schema_rel, str) and schema_rel != "unknown" else None
    labels = schema_labels(d / schema_rel) if schema_rel else None
    sidecar = build_sidecar(spec, hashlib.sha256(spec_path.read_bytes()).hexdigest(), release, labels,
                            gaps if a.accept_gaps else [])
    workdir.mkdir(parents=True, exist_ok=True)
    if schema_rel and "provided_schema" in sidecar["inputs"]:
        shutil.copyfile(d / schema_rel, workdir / sidecar["inputs"]["provided_schema"])
    target.write_text(json.dumps(sidecar, indent=2) + "\n")
    by_section: dict[str, list[str]] = {}
    for n in sidecar["factory"]["not_passed"]:
        by_section.setdefault(n["key"].split(".")[0], []).append(n["key"])
    warnings = []
    pin = installed_pin()
    if pin and pin != tag:
        warnings.append(f"this project is pinned to forge {tag}; the installed factory pins {pin}: "
                        f"install forge {tag} or start a new project")
    return {"path": str(target), "skill": sidecar["skill"], "forge_release": tag, "warnings": warnings, "passed": sorted(sidecar["inputs"]),
            "not_passed": by_section, "accepted_gaps": sidecar["factory"].get("accepted_gaps", []),
            "gaps": [g["id"] for g in spec["gaps"]], "open_items": list(spec["open_items"])}


def main(argv=None) -> int:
    try:
        out = _run(_parser().parse_args(argv))
    except (eng.AnswerError, BankError, UsageError, CatalogConflictError, RuleError, ForgeError, HandoffError) as e:
        print(json.dumps({"error": str(e)}))
        return 2
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
