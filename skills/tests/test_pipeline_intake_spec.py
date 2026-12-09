import copy
from datetime import date
from pathlib import Path

import intake_catalog
import intake_engine
import pytest
import yaml
from intake_bank import load_bank
from intake_engine import dont_know, revise
from intake_spec import build_spec, validate, write_spec
from pipeline_intake_helpers import FIX, load_answers, replay, run_answers

BANK_DIR = Path(__file__).resolve().parent.parent / "pipeline-intake" / "bank"
LOAN = FIX / "answers_loan_packets.yaml"
CLAIMS = FIX / "answers_claims_stitched.yaml"


@pytest.fixture(scope="module")
def bank():
    return load_bank(BANK_DIR)


def confirmed(bank, state, profile):
    """The user's step after the profile prefill: confirm every active draft."""
    for qid, a in list(state["answers"].items()):
        if a["status"] == "draft" and intake_engine.active(bank, state, qid):
            intake_engine.confirm(bank, state, qid)
    return state, profile


def replay_ready(bank, fx):
    return confirmed(bank, *replay(bank, fx))


def loan_spec(**changes):
    spec = copy.deepcopy(load_answers(LOAN))
    spec.update(changes)
    return spec


def test_spec_validates_against_schema(bank):
    state, profile = replay_ready(bank, load_answers(LOAN))
    assert validate(bank, state, profile) == []


def test_spec_fields_placed(bank):
    state, profile = replay_ready(bank, load_answers(LOAN))
    spec = build_spec(bank, state, profile)
    assert spec["sources"]["location"] == "uc_volume"
    assert spec["requirements"]["silver"]["schema_depth"] == "nested_or_line_items"
    assert spec["quality"]["acceptance"] == "initial_assessment"
    assert spec["business"]["constraints"]["freshness_sla"] == {"value": 24, "unit": "hours"}
    assert "peak_daily" in spec["business"]["constraints"]
    assert spec["tradeoffs"]["ranking"] == ["accuracy", "freshness", "throughput"]
    assert set(spec["gates"]) == {"G1", "G2", "G3", "G4", "G5"}


def _write_twice(bank, tmp_path, fixture, mutate=None):
    out = []
    for i in range(2):
        state, profile = replay_ready(bank, load_answers(fixture)) if mutate is None else mutate(i)
        p = tmp_path / str(i) / "spec.yaml"
        p.parent.mkdir()
        write_spec(p, build_spec(bank, state, profile))
        out.append(p.read_bytes())
    return out


@pytest.mark.parametrize("fixture", [LOAN, CLAIMS])
def test_determinism_byte_identical(bank, tmp_path, fixture):
    a, b = _write_twice(bank, tmp_path, fixture)
    assert a == b


def test_determinism_with_revised_answers(bank, tmp_path):
    base = load_answers(LOAN)
    plain, _ = replay(bank, base)
    state, profile = replay(bank, base)
    reanswer = [a for a in base["answers"] if a["id"].startswith("biz.")]
    from intake_engine import answer
    for a in reanswer:
        revise(bank, state, a["id"])
        answer(bank, state, a["id"], a["value"], a.get("provenance"))
    from intake_engine import resolve
    for cid, v in base["resolutions"].items():
        if cid not in state["resolutions"]:
            resolve(bank, state, cid, v)
    p1, p2 = tmp_path / "a.yaml", tmp_path / "b.yaml"
    write_spec(p1, build_spec(bank, plain, profile))
    write_spec(p2, build_spec(bank, state, profile))
    assert p1.read_bytes() == p2.read_bytes()


def test_unicode_text_is_stable(bank, tmp_path):
    fx = loan_spec()
    for a in fx["answers"]:
        if a["id"] == "biz.problem":
            a["value"] = "Prüfung – Schäden"
    paths = []
    for i in range(2):
        state, profile = replay_ready(bank, fx)
        p = tmp_path / f"{i}.yaml"
        write_spec(p, build_spec(bank, state, profile))
        paths.append(p)
    text = paths[0].read_text(encoding="utf-8")
    assert "Prüfung – Schäden" in text
    assert paths[0].read_bytes() == paths[1].read_bytes()


def test_validate_reports_blockers(bank):
    fx = loan_spec(resolutions={}, ranking=None)
    fx["answers"] = [a for a in fx["answers"] if a["id"] != "gov.approvers"]
    state, profile = replay_ready(bank, fx)
    errors = validate(bank, state, profile)
    assert "gov.approvers: required" in errors
    assert "gov.approvers: unanswered" in errors
    assert "conflict.accuracy_vs_labels: unresolved" in errors
    assert "tradeoffs: ranking required" in errors


def test_validate_reports_unconfirmed_profile_draft(bank):
    state, profile = run_answers(bank, LOAN)
    errors = validate(bank, state, profile)
    drafts = [q for q, a in state["answers"].items() if a["status"] == "draft"
              and intake_engine.active(bank, state, q)]
    assert drafts
    assert all(f"{q}: not confirmed" in errors for q in drafts)
    assert "prof.file_types: not confirmed" in errors


def test_not_confirmed_applies_only_to_active_questions(bank):
    state, profile = replay_ready(bank, load_answers(LOAN))
    inactive = next(q.id for q in bank.questions
                    if q.id not in intake_engine._resolve(bank, state, None)[0])
    state["answers"][inactive] = {"value": "x", "status": "draft", "source": "ask",
                                  "provenance": None, "evidence": None}
    assert f"{inactive}: not confirmed" not in validate(bank, state, profile)


def test_schema_file_open_item_not_a_blocker(bank):
    fx = loan_spec()
    for a in fx["answers"]:
        if a["id"] == "stage.schema_file":
            a.pop("value")
            a["dont_know"] = True
    state, profile = replay_ready(bank, fx)
    errors = validate(bank, state, profile)
    assert not any(e.startswith("stage.schema_file") for e in errors)
    spec = build_spec(bank, state, profile)
    assert any("required before G2" in o for o in spec["open_items"])
    assert spec["open_items"] == sorted(spec["open_items"])


def test_dont_know_and_to_confirm_open_items(bank):
    state, profile = replay_ready(bank, load_answers(LOAN))
    dont_know(bank, state, "stage.schema_file")
    state["answers"]["biz.problem"]["status"] = "to_confirm"
    spec = build_spec(bank, state, profile)
    assert "stage.schema_file: don't know" in spec["open_items"]
    assert "biz.problem: to confirm with stakeholder" in spec["open_items"]
    assert spec["requirements"]["silver"]["schema_file"] == "unknown"
    assert spec["business"]["to_confirm"] == ["biz.problem"]
    assert validate(bank, state, profile) == []


def test_write_spec_always_succeeds(bank, tmp_path):
    state, profile = replay(bank, loan_spec(answers=load_answers(LOAN)["answers"][:3], resolutions={}, ranking=None))
    spec = build_spec(bank, state, profile)
    p = tmp_path / "spec.yaml"
    write_spec(p, spec)
    assert validate(bank, state, profile)
    assert yaml.safe_load(p.read_text())["project"]["storage"] == "local"


def test_no_wall_clock(bank, monkeypatch):
    class NoToday(date):
        @classmethod
        def today(cls):
            raise AssertionError("wall clock read")

    class NoNow:
        def __getattr__(self, name):
            raise AssertionError("wall clock read")

    for mod in (intake_engine, intake_catalog):
        monkeypatch.setattr(mod, "date", NoToday)
        monkeypatch.setattr(mod, "datetime", NoNow(), raising=False)
    state, profile = replay_ready(bank, load_answers(LOAN))
    assert build_spec(bank, state, profile)["project"]["reference_date"] == "2026-12-07"
