"""Intake state: the JSON document on disk at <dir>/.intake/state.json."""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from intake_bank import Bank

STATE_VERSION = "0.1.0"
SPEC_VERSION = "0.1.0"
FACTORY_VERSION = "0.1.0"


def new_state(project: str, reference_date: date, storage: str, bank_version: str,
              forge_release: str | None) -> dict:
    return {
        "state_version": STATE_VERSION, "bank_version": bank_version, "spec_version": SPEC_VERSION,
        "project": project, "reference_date": reference_date.isoformat(), "storage": storage,
        "lock": {"factory_version": FACTORY_VERSION, "forge_release": forge_release},
        "answers": {}, "resolutions": {}, "ranking": None, "notes": [], "orphaned": {}, "log": [],
    }


def load_state(path: Path, bank: Bank) -> dict:
    state = json.loads(Path(path).read_text())
    for qid in [q for q in state["answers"] if q not in bank.by_id]:
        state["orphaned"][qid] = state["answers"].pop(qid)
    return state


def save_state(path: Path, state: dict) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        json.dump(state, f, indent=2, sort_keys=True)
        f.write("\n")
