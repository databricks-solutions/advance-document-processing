import copy
from datetime import date
from pathlib import Path

import pytest
from intake_bank import load_bank
from intake_catalog import CatalogConflictError, derive
from intake_engine import answer, detect_conflicts, ranking_required
from intake_state import new_state
from pipeline_intake_helpers import FIX, load_answers, replay, run_answers

BANK_DIR = Path(__file__).resolve().parent.parent / "pipeline-intake" / "bank"


@pytest.fixture(scope="module")
def bank():
    return load_bank(BANK_DIR)


@pytest.fixture(scope="module")
def loan(bank):
    state, profile = run_answers(bank, FIX / "answers_loan_packets.yaml")
    return state, profile, derive(bank, state, profile)


@pytest.fixture(scope="module")
def claims(bank):
    state, profile = run_answers(bank, FIX / "answers_claims_stitched.yaml")
    return derive(bank, state, profile)


def names(stage):
    return {p["name"] for p in stage["patterns"]}


def opt(d, stage, key):
    return d["stages"][stage]["options"][key]["value"]


def gap_ids(d):
    return {g["id"] for g in d["gaps"]}


def test_loan_fixture_is_ready(bank, loan):
    state, _, _ = loan
    assert all(c["resolved"] for c in detect_conflicts(bank, state))
    assert len(detect_conflicts(bank, state)) == 2
    assert ranking_required(bank, state) and state["ranking"]["order"][0] == "accuracy"


def test_loan_packets_routes(loan):
    d = loan[2]
    silver = d["stages"]["silver"]
    assert {"page-classify-segment-extract", "forge-structured-doc-extraction"} <= names(silver)
    assert opt(d, "silver", "extract_scope") == "segment"
    assert opt(d, "silver", "ai_extract_mode") == "precision"
    assert silver["options"]["ai_extract_mode"]["rule"] == "option.precision_mode"
    assert opt(d, "silver", "enable_confidence_scores") is True
    assert opt(d, "quality", "flag") == "combined_confidence"
    assert "parse-large-pdfs" in names(d["stages"]["bronze"])
    assert opt(d, "bronze", "large_file_guard") == {"max_pages": 500, "max_mb": 100}
    assert "not_in_forge.page-classify-segment-extract" not in gap_ids(d)  # forge covers it (bank/forge.yaml)
    assert not [g for g in d["gaps"] if g["kind"] == "uc"]
    assert list(d["stages"]) == ["preparation", "bronze", "silver", "gold", "quality"]


def test_gap_shape(loan):
    g = next(g for g in loan[2]["gaps"] if g["id"] == "not_in_forge.ground-truth-bootstrap")
    assert g["kind"] == "capability" and g["availability"] == "not_built"
    assert g["recommendation"] == "Not in forge yet and nothing exists yet; build it as a forge use-case skill"
    assert g["trigger"] == "quality.bootstrap" and g["evidence"]


def test_claims_stitched_routes(claims):
    d = claims
    assert "combine-document-pages" in names(d["stages"]["bronze"])
    assert opt(d, "silver", "extract_scope") == "document"
    assert "page-classify-segment-extract" not in names(d["stages"]["silver"])
    assert "not_in_forge.combine-document-pages" not in gap_ids(d)  # forge split_pages: folder
    assert "flag" not in d["stages"]["quality"]["options"]
    assert "analyze-extraction-confidence" not in names(d["stages"]["quality"])


def test_grouping_unknown_is_a_gap(bank):
    spec = load_answers(FIX / "answers_claims_stitched.yaml")
    spec["answers"] = [{"id": "prof.grouping_key", "dont_know": True} if a["id"] == "prof.grouping_key" else a
                       for a in spec["answers"]]
    state, profile = replay(bank, spec)
    d = derive(bank, state, profile)
    assert "gap.multi_file_grouping" in gap_ids(d)
    assert "combine-document-pages" not in names(d["stages"]["bronze"])


def test_classify_full_until_sample_test(bank):
    spec = load_answers(FIX / "answers_loan_packets.yaml")
    spec["answers"].append({"id": "prof.layout", "value": "single_type"})
    state, profile = replay(bank, spec)
    assert opt(derive(bank, state, profile), "silver", "classify_scope") == "full_document"
    profile = copy.deepcopy(profile)
    profile["sample_tests"] = {"classify_first_n": {"n": 2, "agreement": 0.97, "evidence": "40 files"}}
    d = derive(bank, state, profile)
    assert opt(d, "silver", "classify_scope") == "first_n_pages"
    assert opt(d, "silver", "classify_pages") == 2
    profile["sample_tests"]["classify_first_n"]["agreement"] = 0.9
    assert opt(derive(bank, state, profile), "silver", "classify_scope") == "full_document"


def test_external_source_gap_names_system(bank):
    state = new_state("p", date(2026, 12, 7), "local", bank.version, None)
    answer(bank, state, "src.location", "external")
    answer(bank, state, "src.external_system", "sharepoint")
    g = next(g for g in derive(bank, state, None)["gaps"] if g["kind"] == "uc")
    assert "SharePoint or OneDrive" in g["recommendation"] and "SharePoint or OneDrive" in g["evidence"]


def test_conflicting_options_raise(bank, tmp_path):
    (tmp_path / "questions.yaml").write_text((BANK_DIR / "questions.yaml").read_text())
    (tmp_path / "catalog.yaml").write_text(
        "patterns: []\nrules:\n"
        "  - {id: a.one, when: 'true', reason: r, adds: {option: {stage: silver, key: x, value: 1}}}\n"
        "  - {id: a.two, when: 'true', reason: r, adds: {option: {stage: silver, key: x, value: 2}}}\n")
    state = new_state("p", date(2026, 12, 7), "local", "0", None)
    with pytest.raises(CatalogConflictError) as e:
        derive(load_bank(tmp_path), state, None)
    assert "a.one" in str(e.value) and "a.two" in str(e.value)


def test_same_value_from_two_rules_is_fine(loan):
    # option.citations and quality.combined_flag both set enable_citations = true
    assert opt(loan[2], "silver", "enable_citations") is True


def test_every_catalog_rule_has_reason(bank):
    assert bank.catalog_rules
    assert all(r.reason.strip() for r in bank.catalog_rules)


def test_precision_is_a_recommendation(loan):
    assert loan[2]["stages"]["silver"]["options"]["ai_extract_mode"]["recommended"] is True
    assert "recommended" not in loan[2]["stages"]["silver"]["options"]["extract_scope"]


def test_schema_handoff(bank, loan, claims):
    assert opt(loan[2], "silver", "schema_source") == "provided_schema"
    assert opt(claims, "silver", "schema_source") == "design_in_forge"
    spec = load_answers(FIX / "answers_loan_packets.yaml")
    spec["answers"] = [{"id": "stage.schema_file", "dont_know": True} if a["id"] == "stage.schema_file" else a
                       for a in spec["answers"]]
    d = derive(bank, *replay(bank, spec))
    assert any("required before G2" in o["text"] for o in d["open_items"])
    assert "schema_source" not in d["stages"]["silver"]["options"]


def test_figure_descriptions_follow_charts_and_search(loan):
    assert opt(loan[2], "bronze", "description_element_types") == ""


def test_pattern_added_twice_keeps_first(bank, tmp_path):
    (tmp_path / "questions.yaml").write_text((BANK_DIR / "questions.yaml").read_text())
    (tmp_path / "catalog.yaml").write_text(
        "patterns: [{name: ai-mask-silver, availability: not_built}]\nrules:\n"
        "  - {id: a.one, when: 'true', reason: first, adds: {pattern: ai-mask-silver, stage: silver}}\n"
        "  - {id: a.two, when: 'true', reason: second, adds: {pattern: ai-mask-silver, stage: silver}}\n")
    state = new_state("p", date(2026, 12, 7), "local", "0", None)
    d = derive(load_bank(tmp_path), state, None)
    assert [p["rule"] for p in d["stages"]["silver"]["patterns"]] == ["a.one"]
    assert [g["id"] for g in d["gaps"]] == ["not_in_forge.ai-mask-silver"]


def test_oss_gaps_name_alternatives(bank):
    state = new_state("p", date(2026, 12, 7), "local", bank.version, None)
    answer(bank, state, "prof.file_types", ["email_msg", "audio"])
    answer(bank, state, "prof.msg_features", ["calendar_items"])
    answer(bank, state, "prof.audio_profile",
           {"has_unsupported_format": True, "compressed_over_limit": True, "max_minutes": 90})
    d = derive(bank, state, None)
    by = {g["id"]: g for g in d["gaps"]}
    assert by["gap.oss.msg_rich_items"]["oss_alternative"]["package"] == "extract-msg"
    assert "GPL-3.0" in by["gap.oss.msg_rich_items"]["oss_alternative"]["license"]
    for k in ("gap.oss.audio_format", "gap.oss.audio_over_limit"):
        assert by[k]["kind"] == "oss" and "BSD-3-Clause" in by[k]["oss_alternative"]["license"]
        assert "never installs a copyleft package" in by[k]["recommendation"]
    assert "unpack-email-attachments" in names(d["stages"]["preparation"])
    assert "transcribe-audio" in names(d["stages"]["bronze"])


def _with(bank, name, extra=(), drop=()):
    spec = load_answers(FIX / name)
    spec["answers"] = [a for a in spec["answers"] if a["id"] not in drop] + list(extra)
    return derive(bank, *replay(bank, spec))


def test_stitch_and_split_together_do_not_crash(bank):
    d = _with(bank, "answers_claims_stitched.yaml", [{"id": "prof.layout", "value": "packet"}])
    assert "combine-document-pages" in names(d["stages"]["bronze"])
    assert opt(d, "silver", "extract_scope") == "segment"
    assert any(o["id"] == "open.stitch_then_split" for o in d["open_items"])


def test_layout_unknown_defaults_to_full_document_with_open_item(bank):
    d = _with(bank, "answers_loan_packets.yaml", [{"id": "prof.layout", "dont_know": True}])
    assert opt(d, "silver", "classify_scope") == "full_document"
    assert any(o["id"] == "open.layout_unknown" for o in d["open_items"])


def test_multi_file_unknown_is_an_open_item(bank):
    d = _with(bank, "answers_claims_stitched.yaml", [{"id": "prof.multi_file_docs", "dont_know": True}],
              drop=("prof.multi_file_docs", "prof.grouping_key"))
    assert any(o["id"] == "open.multi_file_unknown" for o in d["open_items"])
    assert "combine-document-pages" not in names(d["stages"]["bronze"])


def test_reasons_have_no_python_reprs(bank):
    state = new_state("p", date(2026, 12, 7), "local", bank.version, None)
    answer(bank, state, "stage.pii", ["pii", "pci"])
    reason = derive(bank, state, None)["stages"]["silver"]["patterns"][0]["reason"]
    assert "[" not in reason and "'" not in reason and "Payment card data" in reason


from intake_engine import dont_know  # noqa: E402

_DK = object()


@pytest.mark.parametrize("charts", [True, False, _DK, None])
@pytest.mark.parametrize("shape", [["search_index"], ["tables_per_doc_type"], _DK, None])
def test_figure_descriptions_every_combination(bank, charts, shape):
    state = new_state("p", date(2026, 12, 7), "local", bank.version, None)
    answer(bank, state, "prof.file_types", ["pdf"])
    for qid, v in (("prof.charts_matter", charts), ("gold.shape", shape)):
        if v is _DK:
            dont_know(bank, state, qid)
        elif v is not None:
            answer(bank, state, qid, v)
    d = derive(bank, state, None)
    value = opt(d, "bronze", "description_element_types")
    rule = d["stages"]["bronze"]["options"]["description_element_types"]["rule"]
    on = charts is True or shape == ["search_index"]
    unknown = charts is _DK or shape is _DK
    assert value == ("*" if on or unknown else "")
    if unknown:
        assert any(o["id"] == "option.figure_descriptions_unknown" for o in d["open_items"])
        if not on:
            assert rule == "option.figure_descriptions_unknown"
            assert "couldn't confirm whether charts matter" in \
                d["stages"]["bronze"]["options"]["description_element_types"]["reason"]
    else:
        assert not any(o["id"] == "option.figure_descriptions_unknown" for o in d["open_items"])


def _silver_details(bank, name, extra=(), test=None):
    from intake_playback import playback
    spec = load_answers(FIX / name)
    spec["answers"] = list(spec["answers"]) + list(extra)
    state, profile = replay(bank, spec)
    if test is not None:
        profile = {**(profile or {}), "sample_tests": test}
    return next(f["details"] for f in playback(bank, state, profile)["flow"] if f["stage"] == "silver")


def test_playback_classify_scope_in_words(bank):
    per_page = _silver_details(bank, "answers_loan_packets.yaml")
    assert "classify each page" in per_page
    full = _silver_details(bank, "answers_loan_packets.yaml", [{"id": "prof.layout", "dont_know": True}])
    assert "classify the whole document" in full and not any("full_document" in x for x in full)
    first = _silver_details(bank, "answers_loan_packets.yaml", [{"id": "prof.layout", "dont_know": True}],
                            {"classify_first_n": {"n": 3, "agreement": 0.97}})
    assert "classify on the first 3 pages" in first
    assert not any("first_n" in x or "classify pages" in x for x in first)


def _goal_state(bank, goals, file_types):
    st = copy.deepcopy(run_answers(bank, FIX / "answers_claims_stitched.yaml")[0])
    st["answers"]["stage.goal"]["value"] = goals
    st["answers"]["prof.file_types"]["value"] = file_types
    return st


def test_every_goal_routes_or_explains(bank):
    st = _goal_state(bank, ["extract_fields", "summarize", "redact", "transcribe"], ["pdf"])
    d = derive(bank, st, None)
    silver = names(d["stages"]["silver"])
    assert {"ai-summarize", "ai-mask-silver"} <= silver
    assert "not_in_forge.ai-summarize" in gap_ids(d)
    assert any(o["id"] == "open.transcribe_no_audio" for o in d["open_items"])


def test_transcribe_with_audio_has_no_open_item(bank):
    st = _goal_state(bank, ["extract_fields", "transcribe"], ["pdf", "audio"])
    d = derive(bank, st, None)
    assert not any(o["id"] == "open.transcribe_no_audio" for o in d["open_items"])


def test_summaries_shape_alone_routes_summarize(bank):
    st = _goal_state(bank, ["extract_fields"], ["pdf"])
    st["answers"]["gold.shape"]["value"] = ["tables_per_doc_type", "summaries"]
    assert "ai-summarize" in names(derive(bank, st, None)["stages"]["silver"])


@pytest.mark.parametrize("level,patterns,evaluation", [
    ("none", {"ground-truth-bootstrap"}, None),
    ("low_quality", {"ground-truth-bootstrap", "ground-truth-quality-check"}, None),
    ("good", set(), "labeled_set"),
])
def test_ground_truth_paths(bank, level, patterns, evaluation):
    st = _goal_state(bank, ["extract_fields"], ["pdf"])
    st["answers"]["gt.level"]["value"] = level
    d = derive(bank, st, None)
    q = d["stages"].get("quality", {"patterns": [], "options": {}})
    got = names(q) & {"ground-truth-bootstrap", "ground-truth-quality-check"}
    assert got == patterns
    assert q["options"].get("evaluation", {}).get("value") == evaluation
