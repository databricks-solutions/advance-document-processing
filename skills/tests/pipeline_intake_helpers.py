"""Replay an intake answers fixture through the engine (tests only)."""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import yaml
from intake_engine import answer, confirm, dont_know, load_profile, rank, resolve
from intake_schema_file import ingest_schema_file
from intake_state import new_state

FIX = Path(__file__).resolve().parent / "fixtures" / "pipeline_intake"
REPO = FIX.parents[3]


def load_answers(path: Path) -> dict:
    return yaml.safe_load(Path(path).read_text())


def replay(bank, spec: dict, project_dir: Path | None = None) -> tuple[dict, dict | None]:
    """Apply a loaded fixture dict: profile first, then answers in order, resolutions, ranking."""
    state = new_state("fixture", date.fromisoformat(spec["reference_date"]), "local", bank.version, None)
    profile = json.loads((FIX / spec["profile"]).read_text()) if spec.get("profile") else None
    if profile:
        load_profile(bank, state, profile)
    for a in spec["answers"]:
        if a.get("confirm"):
            confirm(bank, state, a["id"])
        elif a.get("dont_know"):
            dont_know(bank, state, a["id"])
        elif project_dir is not None and a["id"] == "stage.schema_file":
            src = Path(a["value"])
            rel, evidence = ingest_schema_file(project_dir, src if src.is_absolute() else REPO / src)
            answer(bank, state, a["id"], rel, a.get("provenance"))
            state["answers"][a["id"]]["evidence"] = evidence
        else:
            answer(bank, state, a["id"], a["value"], a.get("provenance"))
    for cid, value in (spec.get("resolutions") or {}).items():
        resolve(bank, state, cid, value)
    if spec.get("ranking"):
        rank(state, spec["ranking"]["order"], spec["ranking"]["reason"])
    return state, profile


def run_answers(bank, fixture_path: Path, project_dir: Path | None = None) -> tuple[dict, dict | None]:
    return replay(bank, load_answers(fixture_path), project_dir)
