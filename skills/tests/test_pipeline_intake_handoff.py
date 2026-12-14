import copy
import json
import os
from pathlib import Path

import pytest
from intake_bank import load_bank
from intake_handoff import HandoffError, build_sidecar, pick_skill, privacy_gaps, structured_inputs
from intake_spec import build_spec
from pipeline_intake_helpers import FIX, run_answers

BANK = Path(__file__).resolve().parent.parent / "pipeline-intake" / "bank"
FORGE_CHECKOUT = Path(os.environ.get("FORGE_CHECKOUT", "/Users/q.yu/workspace/active/databricks-skill-forge-release-v0.1.2"))
STRUCTURED = "forge-structured-doc-extraction"
LOAN_LABELS = ["loan_application", "income_verification"]  # schema_loan_partial.csv


@pytest.fixture(scope="module")
def bank():
    return load_bank(BANK)


@pytest.fixture(scope="module")
def release(bank):
    return bank.forge.release("v0.1.3-factory.4")


@pytest.fixture(scope="module")
def loan(bank, tmp_path_factory):
    state, profile = run_answers(bank, FIX / "answers_loan_packets.yaml", tmp_path_factory.mktemp("p"))
    return build_spec(bank, state, profile)


def keys(not_passed):
    return {n["key"] for n in not_passed}


def test_loan_packets_inputs(loan):
    inputs, _ = structured_inputs(loan, LOAN_LABELS)
    precision = {"mode": "precision"}
    assert inputs == {
        "volume_path": "/Volumes/main/lending/loan_files",
        "profile": "fevm-classic-stable",
        "target_schema": "main.lending",
        "name": "loan-packets",
        "prefix": "loan_packets",
        "layout": "packet",
        "review_app": False,
        "split_pages": False,
        "document_types": {
            "loan_application": {"description": "The borrower's application form", "pages": "single", **precision},
            "income_verification": {"description": "Pay stubs, W-2s, and employer letters", "pages": "single", **precision},
            "bank_statement": {"description": "Monthly account statements", "pages": "multi", **precision},
        },
        "classify_instructions": "US residential mortgage origination; DTI means debt-to-income ratio.",
        "fields_needed": "Borrower name, loan amount, employer, annual income, average monthly deposits",
        "provided_schema": "provided_schema.csv",
    }


def test_loan_packets_not_passed_lists_unmapped_answers(loan):
    _, not_passed = structured_inputs(loan, LOAN_LABELS)
    k = keys(not_passed)
    assert {"business.constraints.accuracy_target", "business.constraints.freshness_sla", "governance.approvers",
            "quality.labelers", "requirements.downstream.consumers", "requirements.gold.shape",
            "stages.bronze.options.description_element_types"} <= k
    assert all(n["reason"] for n in not_passed)


def test_loan_packets_sidecar_matches_golden(loan, release):
    side = build_sidecar(loan, "0" * 64, release, LOAN_LABELS, [])
    golden = json.loads((FIX / "handoff_loan_packets.json").read_text())
    assert side == golden
    assert list(side) == ["factory", "skill", "inputs"]
    assert side["factory"]["forge_release"] == "v0.1.3-factory.4" and side["skill"] == STRUCTURED


def test_reader_accepts_sidecar(loan, release, tmp_path):
    script = FORGE_CHECKOUT / "skills" / STRUCTURED / "scripts" / "factory_inputs.py"
    if not script.is_file():
        pytest.skip("forge fork checkout not present")
    import importlib.util
    spec = importlib.util.spec_from_file_location("factory_inputs", script)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    side = build_sidecar(loan, "0" * 64, release, LOAN_LABELS, [])
    (tmp_path / "factory-inputs.json").write_text(json.dumps(side))
    out = mod.read_factory_inputs(tmp_path, script.parent.parent)
    assert out["ignored"] == [] and out["warnings"] == [] and out["inputs"] == side["inputs"]


def test_old_spec_without_multi_page_types(loan):
    spec = copy.deepcopy(loan)
    del spec["requirements"]["silver"]["multi_page_types"]
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    assert all("pages" not in t for t in inputs["document_types"].values())
    assert "document_types.pages" in keys(not_passed)


def test_bad_project_name_not_passed(loan):
    spec = copy.deepcopy(loan)
    spec["project"]["name"] = "Loan_Packets"
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    assert "name" not in inputs and "prefix" not in inputs
    assert {"name", "prefix"} <= keys(not_passed)
    assert inputs["volume_path"]


def test_bad_type_label_stops(loan):
    spec = copy.deepcopy(loan)
    spec["requirements"]["silver"]["doc_types"][0]["label"] = "Loan Application"
    with pytest.raises(HandoffError) as e:
        structured_inputs(spec, None)
    assert "Loan Application" in str(e.value)


def test_schema_label_mismatch_stops(loan):
    with pytest.raises(HandoffError) as e:
        structured_inputs(loan, ["w2", "paystub"])
    assert "w2" in str(e.value) and "paystub" in str(e.value)


@pytest.mark.parametrize("review, want", [("review_app", True), ("queue_table", False), ("no", False), (None, None)])
def test_review_mapping(loan, review, want):
    spec = copy.deepcopy(loan)
    if review is None:
        del spec["requirements"]["downstream"]["review"]
    else:
        spec["requirements"]["downstream"]["review"] = review
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    if want is None:
        assert "review_app" not in inputs and "review_app" in keys(not_passed)
    else:
        assert inputs["review_app"] is want


def test_volume_only_for_uc_volume(loan):
    spec = copy.deepcopy(loan)
    spec["sources"]["location"] = "s3"
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    assert "volume_path" not in inputs and "volume_path" in keys(not_passed)


@pytest.mark.parametrize("multi, key, want", [(True, "folder", True), (False, None, False), (True, "filename_pattern", None)])
def test_split_pages_folder_only(loan, multi, key, want):
    spec = copy.deepcopy(loan)
    spec["profile"]["multi_file_docs"] = multi
    if key:
        spec["profile"]["grouping_key"] = key
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    if want is None:
        assert "split_pages" not in inputs and "split_pages" in keys(not_passed)
    else:
        assert inputs["split_pages"] is want


def test_privacy_gap_for_pii(loan, release):
    assert privacy_gaps(loan, release) == []
    spec = copy.deepcopy(loan)
    spec["requirements"]["silver"]["pii"] = ["pii", "pci"]
    assert privacy_gaps(spec, release) == ["privacy.pii", "privacy.pci"]


def test_pick_skill(loan, release):
    assert pick_skill(loan, release) == STRUCTURED
    spec = copy.deepcopy(loan)
    spec["stages"]["silver"]["patterns"] = [{"name": "ai-summarize"}]
    with pytest.raises(HandoffError) as e:
        pick_skill(spec, release)
    assert "ai-summarize" in str(e.value)


def test_dont_know_multi_page_types_passes_no_pages(loan):
    spec = copy.deepcopy(loan)
    spec["requirements"]["silver"]["multi_page_types"] = "unknown"
    inputs, not_passed = structured_inputs(spec, LOAN_LABELS)
    assert all("pages" not in t for t in inputs["document_types"].values())
    assert any(n["key"] == "document_types.pages" and "know" in n["reason"] for n in not_passed)


@pytest.mark.parametrize("field, key", [("domain_context", "classify_instructions"), ("fields_needed", "fields_needed"),
                                        ("doc_types", "document_types"), ("schema_file", "provided_schema")])
def test_dont_know_answers_are_not_passed(loan, field, key):
    spec = copy.deepcopy(loan)
    spec["requirements"]["silver"][field] = "unknown"
    inputs, not_passed = structured_inputs(spec, None)
    assert key not in inputs
    assert any(n["key"] == key and "know" in n["reason"] for n in not_passed)


def test_dont_know_pii_is_a_clear_privacy_stop(loan, release):
    spec = copy.deepcopy(loan)
    spec["requirements"]["silver"]["pii"] = "unknown"
    assert privacy_gaps(spec, release) == ["privacy.unknown"]


def test_older_release_gets_only_its_inputs(loan, bank):
    side = build_sidecar(loan, "0" * 64, bank.forge.release("v0.1.3-factory.3"), LOAN_LABELS, [])
    assert not {"classify_instructions", "prefix", "fields_needed"} & set(side["inputs"])
    reasons = {n["key"]: n["reason"] for n in side["factory"]["not_passed"]}
    assert reasons["prefix"] == "not an input of forge v0.1.3-factory.3"
