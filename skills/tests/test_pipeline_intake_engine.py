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


# ---- Task 6: conflicts, resolutions, revision, ranking ------------------------------------

from intake_engine import detect_conflicts, rank, ranking_required, recorded, resolve, revise  # noqa: E402

CONV = {"kind": "conversation", "ref": ""}


def fill(bank, st, answers):
    for q in bank.questions:
        if q.id in answers:
            v = answers[q.id]
            if v is UNKNOWN:
                dont_know(bank, st, q.id)
            else:
                answer(bank, st, q.id, v, CONV if q.id.startswith("biz.") else None)
    return st


def ids(bank, st):
    return [c["id"] for c in detect_conflicts(bank, st)]


def accuracy_state(bank, st, target=95):
    return fill(bank, st, {"biz.accuracy_target": target, "gt.level": "none"})


def test_accuracy_conflict_fires_and_records(bank, st):
    accuracy_state(bank, st)
    assert ids(bank, st) == ["conflict.accuracy_vs_labels"]
    resolve(bank, st, "conflict.accuracy_vs_labels", "accept_initial_assessment")
    assert recorded(bank, st) == {"quality.acceptance": "initial_assessment"}
    c = detect_conflicts(bank, st)[0]
    assert c["resolved"] == "accept_initial_assessment"
    assert c["resolutions"][0].keys() == {"value", "label"}


def backlog_state(bank, st):
    return fill(bank, st, {"biz.throughput_daily": 3000,
                           "biz.backlog": {"files": 400000, "deadline": "2027-01-06"}})


def test_backlog_plan_for_peak_records_int(bank, st):
    backlog_state(bank, st)
    cs = detect_conflicts(bank, st)
    assert [c["id"] for c in cs] == ["conflict.backlog_vs_throughput"]
    assert "2027-01-06" in cs[0]["message"] and "16334" in cs[0]["message"]
    resolve(bank, st, "conflict.backlog_vs_throughput", "plan_for_peak")
    assert recorded(bank, st)["business.constraints.peak_daily"] == 16334
    json.dumps(st)


def test_move_deadline_reopens_only_backlog(bank, st):
    canned = {"proj.name": "loan-packets", "proj.workspace": {"profile": "p", "catalog": "c", "schema": "s"},
              "biz.problem": "Triage loans", "biz.throughput_daily": 3000,
              "biz.backlog": {"files": 400000, "deadline": "2027-01-06"}}
    while "biz.backlog" not in st["answers"]:
        qid = next_question(bank, st)["id"]
        prov = CONV if qid.startswith("biz.") else None
        if qid in canned:
            answer(bank, st, qid, canned[qid], prov)
        else:
            dont_know(bank, st, qid)
    before = st["answers"]["biz.problem"]["status"]
    resolve(bank, st, "conflict.backlog_vs_throughput", "move_deadline")
    assert next_question(bank, st)["id"] == "biz.backlog"
    assert st["answers"]["biz.problem"]["status"] == before


def test_revise_marks_dependents_stale(bank, st):
    fill(bank, st, {"src.location": "uc_volume", "src.arrival": "batch_schedule"})
    answer(bank, st, "src.batch_interval", {"value": 1, "unit": "days"})
    revise(bank, st, "src.arrival")
    assert st["answers"]["src.arrival"]["status"] == "stale"
    assert st["answers"]["src.batch_interval"]["status"] == "stale"
    assert st["answers"]["src.location"]["status"] == "confirmed"
    answer(bank, st, "src.arrival", "continuous")
    assert not active(bank, st, "src.batch_interval")
    assert next_question(bank, st)["id"] != "src.batch_interval"


def test_revise_without_answer_still_stales_dependents(bank, st):
    fill(bank, st, {"src.arrival": "batch_schedule"})
    answer(bank, st, "src.batch_interval", {"value": 1, "unit": "days"})
    del st["answers"]["src.arrival"]
    revise(bank, st, "src.arrival")
    assert "src.arrival" not in st["answers"]
    assert st["answers"]["src.batch_interval"]["status"] == "stale"


def test_resolution_cleared_when_involved_answer_changes(bank, st):
    accuracy_state(bank, st, 95)
    resolve(bank, st, "conflict.accuracy_vs_labels", "accept_initial_assessment")
    revise(bank, st, "biz.accuracy_target")
    answer(bank, st, "biz.accuracy_target", 99, CONV)
    c = detect_conflicts(bank, st)
    assert [x["id"] for x in c] == ["conflict.accuracy_vs_labels"] and c[0]["resolved"] is None
    assert st["resolutions"] == {}
    assert recorded(bank, st) == {}


def test_ranking_required_only_with_tradeoff_conflict(bank, st):
    assert ranking_required(bank, st) is False
    accuracy_state(bank, st)
    assert ranking_required(bank, st) is True
    with pytest.raises(AnswerError):
        rank(st, ["accuracy", "throughput"], "x")
    with pytest.raises(AnswerError):
        rank(st, ["accuracy", "freshness", "throughput"], " ")
    assert st["ranking"] is None
    rank(st, ["freshness", "accuracy", "throughput"], "speed matters")
    assert st["ranking"]["order"][0] == "freshness"


def test_unknown_never_fires(bank, st):
    fill(bank, st, {"biz.accuracy_target": 99, "gt.level": UNKNOWN})
    assert ids(bank, st) == []


def test_resolve_rejects_bad_requests_without_mutation(bank, st):
    with pytest.raises(AnswerError):
        resolve(bank, st, "conflict.accuracy_vs_labels", "bootstrap_labels")
    accuracy_state(bank, st)
    snap = copy.deepcopy(st)
    with pytest.raises(AnswerError):
        resolve(bank, st, "conflict.accuracy_vs_labels", "nope")
    with pytest.raises(AnswerError):
        resolve(bank, st, "conflict.nope", "x")
    assert st == snap


# ---- final-review fixes ------------------------------------------------------------------

def sla_state(bank, st):
    fill(bank, st, {"biz.freshness_sla": {"value": 1, "unit": "hours"}, "src.location": "uc_volume",
                    "src.arrival": "batch_schedule"})
    answer(bank, st, "src.batch_interval", {"value": 1, "unit": "days"})
    assert ids(bank, st) == ["conflict.sla_vs_arrival"]
    return st


def resolved_of(bank, st, cid):
    return next(c["resolved"] for c in detect_conflicts(bank, st) if c["id"] == cid)


def test_relax_sla_then_same_value_reopens_conflict(bank, st):
    sla_state(bank, st)
    resolve(bank, st, "conflict.sla_vs_arrival", "relax_sla")
    answer(bank, st, "biz.freshness_sla", {"value": 1, "unit": "hours"}, CONV)
    assert resolved_of(bank, st, "conflict.sla_vs_arrival") is None


def test_relax_sla_kept_while_revised_answer_is_pending(bank, st):
    sla_state(bank, st)
    resolve(bank, st, "conflict.sla_vs_arrival", "relax_sla")
    assert detect_conflicts(bank, st) == [] and "conflict.sla_vs_arrival" in st["resolutions"]
    answer(bank, st, "biz.freshness_sla", {"value": 2, "unit": "days"}, CONV)
    assert detect_conflicts(bank, st) == []


def test_move_deadline_then_same_value_reopens_conflict(bank, st):
    backlog_state(bank, st)
    resolve(bank, st, "conflict.backlog_vs_throughput", "move_deadline")
    answer(bank, st, "biz.backlog", {"files": 400000, "deadline": "2027-01-06"}, CONV)
    assert resolved_of(bank, st, "conflict.backlog_vs_throughput") is None


def test_batch_interval_change_invalidates_sla_resolution(bank, st):
    fill(bank, st, {"biz.freshness_sla": {"value": 1, "unit": "hours"}, "src.location": "uc_volume",
                    "src.arrival": "batch_schedule"})
    answer(bank, st, "src.batch_interval", {"value": 1, "unit": "days"})
    resolve(bank, st, "conflict.sla_vs_arrival", "change_arrival")
    answer(bank, st, "src.arrival", "batch_schedule")
    answer(bank, st, "src.batch_interval", {"value": 1, "unit": "days"})
    assert resolved_of(bank, st, "conflict.sla_vs_arrival") is None
    resolve(bank, st, "conflict.sla_vs_arrival", "change_arrival")
    answer(bank, st, "src.arrival", "batch_schedule")
    answer(bank, st, "src.batch_interval", {"value": 2, "unit": "days"})
    assert resolved_of(bank, st, "conflict.sla_vs_arrival") is None


def test_resolution_snapshot_includes_check_reads(bank, st):
    sla_state(bank, st)
    resolve(bank, st, "conflict.sla_vs_arrival", "relax_sla")
    assert "src.batch_interval" in st["resolutions"]["conflict.sla_vs_arrival"]["involved"]


def test_resolution_survives_state_roundtrip(bank, st, tmp_path):
    accuracy_state(bank, st)
    resolve(bank, st, "conflict.accuracy_vs_labels", "accept_initial_assessment")
    sla = sla_state(bank, new_state("p", date(2026, 12, 7), "local", bank.version, None))
    resolve(bank, sla, "conflict.sla_vs_arrival", "relax_sla")
    for s in (st, sla):
        p = tmp_path / ".intake" / "state.json"
        save_state(p, s)
        loaded = load_state(p, bank)
        assert loaded["resolutions"] == s["resolutions"]
        assert detect_conflicts(bank, loaded) == detect_conflicts(bank, s)
        assert loaded["resolutions"] == s["resolutions"]


def test_revise_does_not_strand_derived_dependents(bank, st):
    answer_until_profile(bank, st)
    p = fixture("profile_loan_packets.json")
    p["facts"]["prof.file_types"]["value"] = ["pdf", "audio"]
    p["facts"]["prof.audio_profile"] = {"value": {"has_unsupported_format": False, "compressed_over_limit": False,
                                                  "max_minutes": 10}, "evidence": "headers"}
    load_profile(bank, st, p)
    confirm(bank, st, "prof.file_types")
    revise(bank, st, "prof.file_types")
    assert st["answers"]["prof.file_types"]["status"] == "stale"
    assert st["answers"]["prof.audio_profile"]["status"] == "confirmed"


@pytest.mark.parametrize("prov,msg", [
    ({"kind": "own-understanding", "ref": ""}, "stakeholder_doc, conversation, own_understanding"),
    ({"kind": "banana", "ref": ""}, "banana"),
    ({"kind": "stakeholder_doc", "ref": ""}, "ref"),
    ({"kind": "stakeholder_doc", "ref": "  "}, "ref"),
    ({"kind": "stakeholder_doc"}, "ref"),
])
def test_bad_provenance_rejected(bank, st, prov, msg):
    with pytest.raises(AnswerError, match=msg):
        answer(bank, st, "biz.problem", "Triage loans", prov)
    assert "biz.problem" not in st["answers"]


def test_good_provenance_kinds(bank, st):
    answer(bank, st, "biz.problem", "Triage loans", {"kind": "stakeholder_doc", "ref": "UW-212"})
    assert st["answers"]["biz.problem"]["status"] == "confirmed"
    answer(bank, st, "biz.problem", "Triage loans", {"kind": "conversation", "ref": ""})
    assert st["answers"]["biz.problem"]["status"] == "confirmed"


def test_provenance_on_question_without_it_rejected(bank, st):
    with pytest.raises(AnswerError, match="provenance"):
        answer(bank, st, "src.location", "uc_volume", CONV)
    assert "src.location" not in st["answers"]


def test_backlog_deadline_passed_conflict(bank, st):
    fill(bank, st, {"biz.throughput_daily": 3000, "biz.backlog": {"files": 400000, "deadline": "2026-12-07"}})
    cs = detect_conflicts(bank, st)
    assert [c["id"] for c in cs] == ["conflict.backlog_deadline_passed"]
    assert "2026-12-07" in cs[0]["message"] and "none" not in cs[0]["message"]
    assert cs[0]["tradeoff"] is False
    assert [r["value"] for r in cs[0]["resolutions"]] == ["move_deadline"]
    assert ranking_required(bank, st) is False
    resolve(bank, st, "conflict.backlog_deadline_passed", "move_deadline")
    assert st["answers"]["biz.backlog"]["status"] == "stale"
    answer(bank, st, "biz.backlog", {"files": 400000, "deadline": "2027-06-01"}, CONV)
    assert ids(bank, st) == []


def test_backlog_deadline_before_reference_date(bank, st):
    fill(bank, st, {"biz.throughput_daily": 3000, "biz.backlog": {"files": 10, "deadline": "2026-01-01"}})
    assert ids(bank, st) == ["conflict.backlog_deadline_passed"]


def test_enum_answer_with_leading_space(bank, st):
    answer(bank, st, "src.location", " uc_volume")
    assert st["answers"]["src.location"]["value"] == "uc_volume"


def test_sla_conflict_message_is_readable(bank, st):
    sla_state(bank, st)
    m = detect_conflicts(bank, st)[0]["message"]
    assert "1 hour " in m and "1 hours" not in m and "batch_schedule" not in m and "In batches on a schedule" in m


def test_reloading_a_profile_replaces_the_old_one(bank, st):
    import copy, json as _json
    a = _json.loads((FIX / "profile_loan_packets.json").read_text())
    load_profile(bank, st, a)
    confirm(bank, st, "prof.file_types")
    b = copy.deepcopy(a)
    b["facts"]["prof.file_types"] = {"value": ["excel"], "evidence": "12 workbooks"}
    del b["facts"]["prof.page_count"]
    load_profile(bank, st, b)
    ft = st["answers"]["prof.file_types"]
    assert ft["value"] == ["excel"] and ft["status"] == "draft"   # changed → reconfirm
    assert "prof.page_count" not in st["answers"]                 # gone from the new sample
    assert st["answers"]["prof.layout"]["value"] == a["facts"]["prof.layout"]["value"]


def test_reloading_the_same_profile_keeps_confirmations(bank, st):
    import json as _json
    a = _json.loads((FIX / "profile_loan_packets.json").read_text())
    load_profile(bank, st, a)
    confirm(bank, st, "prof.file_types")
    load_profile(bank, st, a)
    assert st["answers"]["prof.file_types"]["status"] == "confirmed"


def test_resolution_watches_the_conflicts_when_inputs(bank):
    import dataclasses
    from intake_engine import _watched
    from intake_rules import compile_rule
    c = next(c for c in bank.conflicts if c.id == "conflict.accuracy_vs_labels")
    c2 = dataclasses.replace(c, when=compile_rule(
        "biz.accuracy_target in [95, 99] and gt.level == 'none' and src.location == 'uc_volume'"))
    assert "src.location" in _watched(c2)
    sla = next(c for c in bank.conflicts if c.id == "conflict.sla_vs_arrival")
    assert {"biz.freshness_sla", "src.arrival", "src.batch_interval"} <= set(_watched(sla))


DOC_TYPES = [{"label": "loan_application", "description": "Application"},
             {"label": "income_verification", "description": "Income"},
             {"label": "bank_statement", "description": "Statements"}]


def _to_doc_types(bank, st, layout):
    st["answers"]["prof.layout"] = {"value": layout, "status": "confirmed", "source": "derived"}
    st["answers"]["stage.goal"] = {"value": ["extract_fields"], "status": "confirmed", "source": "ask"}
    answer(bank, st, "stage.doc_types", DOC_TYPES)
    return st


def test_multi_page_types_only_for_packets(bank, st):
    assert active(bank, _to_doc_types(bank, st, "packet"), "stage.multi_page_types")
    assert not active(bank, _to_doc_types(bank, copy.deepcopy(st), "one_per_file"), "stage.multi_page_types")


def test_multi_page_types_rejects_unknown_label(bank, st):
    _to_doc_types(bank, st, "packet")
    with pytest.raises(AnswerError) as e:
        answer(bank, st, "stage.multi_page_types", ["w2"])
    assert "loan_application, income_verification, bank_statement" in str(e.value)


def test_multi_page_types_allows_empty(bank, st):
    _to_doc_types(bank, st, "packet")
    answer(bank, st, "stage.multi_page_types", [])
    assert st["answers"]["stage.multi_page_types"]["value"] == []
    answer(bank, st, "stage.multi_page_types", ["bank_statement"])
    assert st["answers"]["stage.multi_page_types"]["value"] == ["bank_statement"]


def test_multi_page_types_stale_after_doc_types_revision(bank, st):
    from intake_engine import revise
    _to_doc_types(bank, st, "packet")
    answer(bank, st, "stage.multi_page_types", ["bank_statement"])
    revise(bank, st, "stage.doc_types")
    assert st["answers"]["stage.multi_page_types"]["status"] == "stale"


def test_values_from_needs_a_current_source_answer(bank, st):
    from intake_engine import revise
    _to_doc_types(bank, st, "packet")
    revise(bank, st, "stage.doc_types")  # stale: its labels may change
    with pytest.raises(AnswerError) as e:
        answer(bank, st, "stage.multi_page_types", ["bank_statement"])
    assert "stage.doc_types" in str(e.value) and "first" in str(e.value)
