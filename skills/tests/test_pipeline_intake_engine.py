import copy
import json
from datetime import date
from pathlib import Path

import pytest
from intake_bank import load_bank
from intake_engine import AnswerError, active, answer, confirm, dont_know, env, load_profile, next_question
from intake_rules import UNKNOWN
from intake_state import load_state, new_state, save_state

ROOT = Path(__file__).resolve().parent
FIX = ROOT / "fixtures" / "pipeline_intake"
OWN = {"kind": "own_understanding", "ref": ""}


@pytest.fixture(scope="module")
def bank():
    return load_bank(ROOT.parent / "pipeline-intake" / "bank")


@pytest.fixture
def st(bank):
    return new_state("loan-packets", date(2026, 12, 7), "local", bank.version, None)


def fixture(name):
    return json.loads((FIX / name).read_text())


def test_first_question_is_project_name(bank, st):
    assert next_question(bank, st)["id"] == "proj.name"


def test_business_requires_provenance(bank, st):
    with pytest.raises(AnswerError, match="provenance required"):
        answer(bank, st, "biz.problem", "Triage loans")
    answer(bank, st, "biz.problem", "Triage loans", OWN)
    assert st["answers"]["biz.problem"]["status"] == "to_confirm"


def test_enum_normalization_and_rejection(bank, st):
    answer(bank, st, "src.location", "UC Volume")
    assert st["answers"]["src.location"]["value"] == "uc_volume"
    with pytest.raises(AnswerError) as e:
        answer(bank, st, "src.location", "lakehouse")
    assert "uc_volume" in str(e.value) and "external" in str(e.value)


def test_accuracy_target_accepts_string_number(bank, st):
    answer(bank, st, "biz.accuracy_target", "95", OWN)
    assert st["answers"]["biz.accuracy_target"]["value"] == 95
    answer(bank, st, "biz.accuracy_target", "none", OWN)
    assert st["answers"]["biz.accuracy_target"]["value"] == "none"


def test_when_skips_inactive(bank, st):
    answer(bank, st, "src.location", "uc_volume")
    assert not active(bank, st, "src.external_system")
    seen = set()
    for _ in range(60):
        n = next_question(bank, st)
        if n["kind"] == "playback":
            break
        seen.add(n["id"])
        st["answers"][n["id"]] = {"value": None, "status": "dont_know", "source": "ask",
                                  "provenance": None, "evidence": None}
    assert "src.external_system" not in seen and "src.path" in seen
    with pytest.raises(AnswerError):
        answer(bank, st, "src.external_system", "sharepoint")


def test_dont_know_rules(bank, st):
    dont_know(bank, st, "biz.success_measure")
    assert st["answers"]["biz.success_measure"]["status"] == "dont_know"
    assert env(bank, st)["biz.success_measure"] is UNKNOWN
    with pytest.raises(AnswerError):
        dont_know(bank, st, "src.path")  # inactive until src.location is answered
    answer(bank, st, "src.location", "uc_volume")
    with pytest.raises(AnswerError, match="cannot be marked"):
        dont_know(bank, st, "src.path")


def answer_until_profile(bank, st):
    canned = {"proj.name": "loan-packets", "src.location": "uc_volume", "src.path": "/Volumes/a/b/c",
              "src.arrival": "one_time", "src.sample_ready": True,
              "proj.workspace": {"profile": "p", "catalog": "c", "schema": "s"}}
    while not next_question(bank, st)["id"].startswith("prof."):
        qid = next_question(bank, st)["id"]
        if qid in canned:
            answer(bank, st, qid, canned[qid])
        else:
            dont_know(bank, st, qid)


def test_profile_prefills_as_draft_then_confirm(bank, st):
    answer_until_profile(bank, st)
    load_profile(bank, st, fixture("profile_loan_packets.json"))
    n = next_question(bank, st)
    assert n["kind"] == "confirm" and n["id"] == "prof.file_types" and n["prefilled"] == ["pdf"]
    assert n["evidence"]
    assert st["answers"]["prof.page_count"]["status"] == "confirmed"
    confirm(bank, st, "prof.file_types")
    assert st["answers"]["prof.file_types"]["status"] == "confirmed"
    seen = []
    while (n := next_question(bank, st))["id"].startswith("prof."):
        seen.append(n["id"])
        confirm(bank, st, n["id"]) if n["kind"] == "confirm" else dont_know(bank, st, n["id"])
    assert "prof.page_count" not in seen


def test_bad_profile_lists_all_errors(bank, st):
    before = copy.deepcopy(st)
    with pytest.raises(AnswerError) as e:
        load_profile(bank, st, fixture("profile_bad_types.json"))
    assert "prof.page_count" in str(e.value) and "prof.file_types" in str(e.value)
    assert st["answers"] == before["answers"]


def test_unknown_fact_and_schema_errors(bank, st):
    p = fixture("profile_loan_packets.json")
    p["facts"]["prof.nope"] = {"value": 1, "evidence": "x"}
    with pytest.raises(AnswerError, match="prof.nope"):
        load_profile(bank, st, p)
    with pytest.raises(AnswerError):
        load_profile(bank, st, {"facts": {}})


def test_confirmed_profile_answer_not_overwritten(bank, st):
    answer_until_profile(bank, st)
    answer(bank, st, "prof.languages", ["es"])
    load_profile(bank, st, fixture("profile_loan_packets.json"))
    assert st["answers"]["prof.languages"]["value"] == ["es"]


def test_normalizers(bank, st):
    answer(bank, st, "biz.freshness_sla", {"value": 2, "unit": "hours"}, OWN)
    with pytest.raises(AnswerError):
        answer(bank, st, "biz.freshness_sla", {"value": 0, "unit": "hours"}, OWN)
    with pytest.raises(AnswerError):
        answer(bank, st, "biz.freshness_sla", {"value": 1, "unit": "weeks"}, OWN)
    with pytest.raises(AnswerError):
        answer(bank, st, "biz.throughput_daily", True, OWN)
    answer(bank, st, "biz.backlog", None, OWN)
    answer(bank, st, "biz.backlog", {"files": 10, "deadline": "2026-12-31"}, OWN)
    with pytest.raises(AnswerError):
        answer(bank, st, "biz.backlog", {"files": 10, "deadline": "12/31"}, OWN)
    answer(bank, st, "biz.consumers_named", ["ops", "risk"], OWN)
    with pytest.raises(AnswerError):
        answer(bank, st, "biz.consumers_named", [""], OWN)
    answer(bank, st, "src.sample_ready", "Yes")
    assert st["answers"]["src.sample_ready"]["value"] is True
    answer(bank, st, "prof.scan_quality", ["handwritten", "born_digital", "handwritten"])
    assert st["answers"]["prof.scan_quality"]["value"] == ["born_digital", "handwritten"]


def test_orphaned_answers_survive_bank_change(bank, st, tmp_path):
    answer(bank, st, "src.location", "uc_volume")
    st["answers"]["src.volume_per_month"] = dict(st["answers"]["src.location"], value=5)
    save_state(tmp_path / ".intake" / "state.json", st)
    loaded = load_state(tmp_path / ".intake" / "state.json", bank)
    assert "src.volume_per_month" in loaded["orphaned"] and "src.volume_per_month" not in loaded["answers"]
    assert next_question(bank, loaded)["id"]


def test_state_roundtrip_is_stable(bank, st, tmp_path):
    answer(bank, st, "src.location", "uc_volume")
    p = tmp_path / ".intake" / "state.json"
    save_state(p, st)
    first = p.read_bytes()
    save_state(p, load_state(p, bank))
    assert p.read_bytes() == first and first.endswith(b"}\n")
