import os
from pathlib import Path

import pytest
import yaml
from intake_bank import load_bank
from intake_catalog import derive
from intake_forge import ForgeError, load_forge
from pipeline_intake_helpers import FIX, run_answers

BANK = Path(__file__).resolve().parent.parent / "pipeline-intake" / "bank"
FORGE_CHECKOUT = Path(os.environ.get("FORGE_CHECKOUT", "/nonexistent"))  # a forge fork checkout; tests skip without it
STRUCTURED = "forge-structured-doc-extraction"


def test_forge_yaml_loads_and_newest_is_default():
    forge = load_forge(BANK / "forge.yaml")
    assert forge.release(None).tag == "v0.1.3-factory.4"
    rel = forge.release("v0.1.3-factory.3")
    assert rel.covering("page-classify-segment-extract") == STRUCTURED
    assert rel.covering("ground-truth-bootstrap") is None


def test_unknown_release_lists_known():
    with pytest.raises(ForgeError) as e:
        load_forge(BANK / "forge.yaml").release("v9")
    assert "v0.1.3-factory.3" in str(e.value) and "v0.1.3-factory.4" in str(e.value)


def test_loan_spec_has_no_gap_for_covered_patterns(tmp_path):
    bank = load_bank(BANK)
    state, profile = run_answers(bank, FIX / "answers_loan_packets.yaml", tmp_path)
    out = derive(bank, state, profile)
    gaps = {g["id"] for g in out["gaps"]}
    assert "not_in_forge.page-classify-segment-extract" not in gaps
    assert "not_in_forge.parse-large-pdfs" not in gaps
    assert "not_in_forge.ground-truth-bootstrap" in gaps
    assert "not_in_forge.analyze-extraction-confidence" in gaps  # forge's profile has no parse confidence
    split = next(p for p in out["stages"]["silver"]["patterns"] if p["name"] == "page-classify-segment-extract")
    assert split["availability"] == "forge_skill" and split["covered_by"] == STRUCTURED


def test_forge_inputs_match_fork_checkout():
    ucs_path = FORGE_CHECKOUT / "skills" / STRUCTURED / "ucs.yaml"
    if not ucs_path.is_file():
        pytest.skip("forge fork checkout not present")
    ucs = yaml.safe_load(ucs_path.read_text())
    want = set(ucs["inputs"]["required"]) | set(ucs["inputs"]["optional"])
    assert load_forge(BANK / "forge.yaml").release(None).skills[STRUCTURED].inputs == want


def test_unknown_pinned_release_falls_back_with_an_open_item(tmp_path):
    bank = load_bank(BANK)
    state, profile = run_answers(bank, FIX / "answers_loan_packets.yaml", tmp_path)
    state["lock"]["forge_release"] = "v0.1.2"
    out = derive(bank, state, profile)
    assert any(o["id"] == "open.forge_release_unknown" and "v0.1.2" in o["text"] for o in out["open_items"])
    assert "not_in_forge.page-classify-segment-extract" not in {g["id"] for g in out["gaps"]}
