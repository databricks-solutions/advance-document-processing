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


def loan_spec(**changes):
    spec = copy.deepcopy(load_answers(LOAN))
    spec.update(changes)
    return spec


def test_spec_validates_against_schema(bank):
    state, profile = run_answers(bank, LOAN)
    assert validate(bank, state, profile) == []


def test_spec_fields_placed(bank):
    state, profile = run_answers(bank, LOAN)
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
        state, profile = replay(bank, load_answers(fixture)) if mutate is None else mutate(i)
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
        state, profile = replay(bank, fx)
        p = tmp_path / f"{i}.yaml"
        write_spec(p, build_spec(bank, state, profile))
        paths.append(p)
    text = paths[0].read_text(encoding="utf-8")
    assert "Prüfung – Schäden" in text
    assert paths[0].read_bytes() == paths[1].read_bytes()


def test_validate_reports_blockers(bank):
    fx = loan_spec(resolutions={}, ranking=None)
    fx["answers"] = [a for a in fx["answers"] if a["id"] != "gov.approvers"]
    state, profile = replay(bank, fx)
    errors = validate(bank, state, profile)
    assert "gov.approvers: required" in errors
    assert "gov.approvers: unanswered" in errors
    assert "conflict.accuracy_vs_labels: unresolved" in errors
    assert "tradeoffs: ranking required" in errors


def test_validate_reports_unconfirmed_profile_draft(bank):
    fx = loan_spec()
    fx["answers"] = [a for a in fx["answers"] if not a.get("confirm")]
    state, profile = replay(bank, fx)
    errors = validate(bank, state, profile)
    assert "prof.layout: not confirmed" in errors
    assert "prof.file_types: not confirmed" in errors


def test_defaulted_question_is_unanswered_not_silent(bank):
    fx = loan_spec()
    fx["answers"] = [a for a in fx["answers"] if a["id"] != "gov.environments"]
    state, profile = replay(bank, fx)
    assert "gov.environments: unanswered" in validate(bank, state, profile)
    assert "environments" not in build_spec(bank, state, profile)["governance"]


def test_not_confirmed_applies_only_to_active_questions(bank):
    state, profile = run_answers(bank, LOAN)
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
    state, profile = replay(bank, fx)
    errors = validate(bank, state, profile)
    assert not any(e.startswith("stage.schema_file") for e in errors)
    spec = build_spec(bank, state, profile)
    assert any("required before G2" in o for o in spec["open_items"])
    assert spec["open_items"] == sorted(spec["open_items"])


def test_dont_know_and_to_confirm_open_items(bank):
    state, profile = run_answers(bank, LOAN)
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
    import time

    import intake_spec

    class NoToday(date):
        @classmethod
        def today(cls):
            raise AssertionError("wall clock read")

    def tick(*a, **k):
        raise AssertionError("wall clock read")

    state, profile = run_answers(bank, LOAN)
    for mod in (intake_engine, intake_catalog, intake_spec):
        if hasattr(mod, "date"):
            monkeypatch.setattr(mod, "date", NoToday)
        if hasattr(mod, "datetime"):
            monkeypatch.setattr(mod, "datetime", NoToday)
    for name in ("time", "monotonic", "perf_counter", "time_ns"):
        monkeypatch.setattr(time, name, tick)
    assert build_spec(bank, state, profile)["project"]["reference_date"] == "2026-12-07"


def test_validate_reuses_a_built_spec(bank):
    from intake_spec import build_spec, validate
    state, profile = run_answers(bank, LOAN)
    spec = build_spec(bank, state, profile)
    assert validate(bank, state, profile, spec=spec) == validate(bank, state, profile) == []
