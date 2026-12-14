import json
import subprocess
import sys
from pathlib import Path

import pytest
from intake_bank import load_bank
from intake_spec import build_spec, write_spec
from pipeline_intake_helpers import FIX, REPO, load_answers, run_answers

SCRIPT = Path(__file__).resolve().parent.parent / "pipeline-intake" / "scripts" / "intake.py"
BANK_DIR = SCRIPT.parent.parent / "bank"
LOAN = FIX / "answers_loan_packets.yaml"


def cli(tmp, *args, cwd=None):
    p = subprocess.run([sys.executable, str(SCRIPT), "--dir", str(tmp), *map(str, args)],
                       capture_output=True, text=True, cwd=cwd or REPO)
    return p.returncode, json.loads(p.stdout)


def ok(tmp, *args):
    code, out = cli(tmp, *args)
    assert code == 0, out
    return out


def replay_cli(tmp):
    spec = load_answers(LOAN)
    ok(tmp, "init", "--project", "loan-packets", "--storage", "uc_volume",
       "--reference-date", spec["reference_date"])
    ok(tmp, "load-profile", FIX / spec["profile"])
    for a in spec["answers"]:
        if a.get("confirm"):
            ok(tmp, "confirm", a["id"])
        elif a.get("dont_know"):
            ok(tmp, "dont-know", a["id"])
        else:
            extra = []
            if a.get("provenance"):
                extra = ["--provenance", a["provenance"]["kind"], "--ref", a["provenance"].get("ref", "")]
            ok(tmp, "answer", a["id"], json.dumps(a["value"]), *extra)
    for cid, v in spec["resolutions"].items():
        ok(tmp, "resolve", cid, json.dumps(v))
    r = spec["ranking"]
    ok(tmp, "rank", ",".join(r["order"]), r["reason"])


def test_init_creates_layout_and_refuses_twice(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--storage", "local", "--reference-date", "2026-12-07")
    assert (tmp_path / ".intake" / "state.json").exists()
    assert json.loads((tmp_path / ".intake" / "config.json").read_text()) == {"storage": "local"}
    assert ".intake/cache/" in (tmp_path / ".gitignore").read_text()
    code, out = cli(tmp_path, "init", "--project", "p")
    assert code == 2 and "error" in out


def test_cli_replays_loan_fixture_to_ready_spec(tmp_path):
    replay_cli(tmp_path)
    assert ok(tmp_path, "validate") == {"ready": True, "issues": []}
    out = ok(tmp_path, "write-spec")
    path = Path(out["path"])
    assert path.exists() and out["ready"] is True
    bank = load_bank(BANK_DIR)
    state, profile = run_answers(bank, LOAN, project_dir=tmp_path / "inproc")
    state["storage"] = "uc_volume"
    expected = tmp_path / "expected.yaml"
    write_spec(expected, build_spec(bank, state, profile))
    assert path.read_bytes() == expected.read_bytes()


def test_bad_value_exit_code(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    code, out = cli(tmp_path, "answer", "src.location", '"lakehouse"')
    assert code == 2 and "uc_volume" in out["error"]


def test_playback_text_sections(tmp_path):
    replay_cli(tmp_path)
    text = ok(tmp_path, "playback", "--text")["text"]
    for needle in ("Why", "Flow", "page-classify-segment-extract", "Conflicts (2)", "7762"):
        assert needle in text
    assert text.split("Notes")[-1].strip().endswith("(none)")


def test_playback_marks_to_confirm(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    ok(tmp_path, "answer", "biz.success_measure", '"95% accuracy"', "--provenance", "own_understanding")
    assert "to confirm with stakeholder" in ok(tmp_path, "playback", "--text")["text"]


def test_runs_from_other_cwd_and_note(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    code, out = cli(tmp_path, "note", "preference", "use ai_query", cwd="/")
    assert code == 0
    assert ok(tmp_path, "playback")["notes"] == ["preference: use ai_query"]


@pytest.mark.parametrize("args", [["answer", "no.such", "1"], ["load-profile", "/nonexistent.json"]])
def test_user_errors_exit_2(tmp_path, args):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    code, out = cli(tmp_path, *args)
    assert code == 2 and "error" in out


def test_playback_text_is_customer_readable(tmp_path):
    replay_cli(tmp_path)
    text = ok(tmp_path, "playback", "--text")["text"]
    assert "Not in forge yet" in text
    assert "✓ Accept an initial assessment without labels" in text
    assert "plan_for_peak" not in text
    flow = [ln for ln in text.splitlines() if ln.startswith("Flow") or ln.startswith("            →")]
    assert "/Volumes/main/lending/loan_files" in text.split("Flow")[1].splitlines()[0]
    assert "Genie" in text.split("Evidence")[0].rsplit("→", 1)[-1]
    assert flow and max(len(ln) for ln in text.splitlines()) <= 100
    assert "prof.file_size" not in text and "not_in_forge." not in text
    assert "ready ≤ 24 hours after landing; ~3,000 files/day; 400,000-file backlog by 2027-03-01" in text.replace("\n            ", " ")


def test_bad_reference_date_is_usage_error(tmp_path):
    code, out = cli(tmp_path, "init", "--project", "p", "--reference-date", "12/07/2026")
    assert code == 2 and "YYYY-MM-DD" in out["error"]


SKILL_DIR = SCRIPT.parent.parent


def test_skill_md_frontmatter():
    text = (SKILL_DIR / "SKILL.md").read_text()
    head = text.split("---")[1]
    assert text.startswith("---") and "name: pipeline-intake" in head
    assert any(ln.startswith("description:") for ln in head.splitlines())


def test_skill_md_names_real_commands():
    import re
    from intake import _parser
    commands = set(next(a for a in _parser()._actions if a.dest == "cmd").choices)
    text = (SKILL_DIR / "SKILL.md").read_text()
    mentioned = set(re.findall(r"(?:intake\.py|\$INTAKE)(?:\s+--dir\s+\S+)?(?:\s+--storage\s+\S+)?\s+([a-z][a-z-]*)", text))
    assert mentioned and mentioned <= commands, mentioned - commands


def test_scripts_are_not_notebooks():
    for p in (SKILL_DIR / "scripts").glob("*.py"):
        assert not p.read_text().startswith("# Databricks notebook source"), p


def test_intake_script_declares_its_dependencies():
    head = SCRIPT.read_text().split('"""', 1)[0]
    assert "# /// script" in head and '# requires-python = ">=3.10"' in head
    assert '"pyyaml>=6"' in head and '"jsonschema>=4"' in head and head.count("# ///") == 2
    text = (SKILL_DIR / "SKILL.md").read_text()
    assert "nothing to install" not in text and "%pip install pyyaml jsonschema" in text


def _state(tmp):
    return json.loads((tmp / ".intake" / "state.json").read_text())["answers"]


def test_text_answers_are_not_json_decoded(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    ok(tmp_path, "answer", "proj.name", "2025")
    ok(tmp_path, "answer", "biz.problem", "true", "--provenance", "conversation")
    ok(tmp_path, "answer", "biz.success_measure", '"quoted text"', "--provenance", "conversation")
    a = _state(tmp_path)
    assert a["proj.name"]["value"] == "2025"
    assert a["biz.problem"]["value"] == "true"
    assert a["biz.success_measure"]["value"] == "quoted text"


def test_stored_schema_path_resolves_against_project_dir(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    ok(tmp_path, "answer", "stage.goal", '["extract_fields"]')
    ok(tmp_path, "answer", "stage.schema_status", "partial")
    ok(tmp_path, "answer", "stage.schema_file", FIX / "schema_loan_partial.csv")
    ok(tmp_path, "answer", "stage.schema_file", "inputs/provided_schema.csv")  # cwd is the repo root
    assert _state(tmp_path)["stage.schema_file"]["value"] == "inputs/provided_schema.csv"


def test_switching_schema_format_removes_old_copy(tmp_path):
    ok(tmp_path, "init", "--project", "p", "--reference-date", "2026-12-07")
    ok(tmp_path, "answer", "stage.goal", '["extract_fields"]')
    ok(tmp_path, "answer", "stage.schema_status", "partial")
    ok(tmp_path, "answer", "stage.schema_file", FIX / "schema_loan_partial.csv")
    ok(tmp_path, "answer", "stage.schema_file", FIX / "schema_loan.json")
    assert sorted(p.name for p in (tmp_path / "inputs").iterdir()) == ["provided_schema.json"]


def test_playback_hides_answers_that_no_longer_apply(tmp_path):
    from intake_playback import playback, render_playback
    from intake_engine import answer
    bank = load_bank(BANK_DIR)
    state, profile = run_answers(bank, LOAN)
    answer(bank, state, "src.location", "external")
    answer(bank, state, "src.external_system", "sharepoint")
    text = render_playback(playback(bank, state, profile))
    assert "/Volumes/main/lending/loan_files" not in text


@pytest.fixture
def handed(tmp_path):
    replay_cli(tmp_path)
    ok(tmp_path, "write-spec")
    return tmp_path


def test_handoff_writes_sidecar_and_schema(handed):
    out = ok(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    side = json.loads((handed / "factory-inputs.json").read_text())
    assert side["skill"] == "forge-structured-doc-extraction" and side["factory"]["forge_release"] == "v0.1.3-factory.4"
    assert len(side["factory"]["spec_sha256"]) == 64
    assert (handed / "provided_schema.csv").read_text() == (handed / "inputs" / "provided_schema.csv").read_text()
    assert out["skill"] == side["skill"] and set(out["passed"]) == set(side["inputs"])
    assert "business" in out["not_passed"] and out["gaps"] and "open_items" in out


def test_handoff_refuses_stale_spec(handed):
    ok(handed, "revise", "stage.doc_types")
    code, out = cli(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 2 and "write-spec" in out["error"]
    assert not (handed / "factory-inputs.json").exists()


def test_handoff_needs_a_release(handed):
    code, out = cli(handed, "handoff")
    assert code == 2 and "--forge-release" in out["error"]
    code, out = cli(handed, "handoff", "--forge-release", "v9")
    assert code == 2 and "v0.1.3-factory.4" in out["error"]


def test_handoff_privacy_stop_and_accept(handed):
    ok(handed, "revise", "stage.pii")
    ok(handed, "answer", "stage.pii", json.dumps(["pii"]))
    ok(handed, "write-spec")
    code, out = cli(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 2 and "unmasked" in out["error"] and "--accept-gaps" in out["error"]
    assert not (handed / "factory-inputs.json").exists()
    ok(handed, "handoff", "--forge-release", "v0.1.3-factory.4", "--accept-gaps")
    side = json.loads((handed / "factory-inputs.json").read_text())
    assert side["factory"]["accepted_gaps"] == ["privacy.pii"]


def test_handoff_overwrites_only_its_own_file(handed):
    ok(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    first = json.loads((handed / "factory-inputs.json").read_text())["factory"]["spec_sha256"]
    ok(handed, "revise", "stage.domain_context")
    ok(handed, "answer", "stage.domain_context", "Mortgage loan files.")
    ok(handed, "write-spec")
    ok(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    second = json.loads((handed / "factory-inputs.json").read_text())
    assert second["factory"]["spec_sha256"] != first and second["inputs"]["classify_instructions"] == "Mortgage loan files."
    (handed / "factory-inputs.json").write_text(json.dumps({"skill": "forge-structured-doc-extraction", "inputs": {}}))
    code, out = cli(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 2 and "not written by" in out["error"]


def test_handoff_with_open_items_prints_summary(handed):
    ok(handed, "revise", "stage.multi_page_types")
    ok(handed, "dont-know", "stage.multi_page_types")
    ok(handed, "write-spec")
    out = ok(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    assert any("stage.multi_page_types" in o for o in out["open_items"])
    side = json.loads((handed / "factory-inputs.json").read_text())
    assert all("pages" not in t for t in side["inputs"]["document_types"].values())


def test_handoff_refuses_contract_sidecar_without_its_marker(handed):
    (handed / "factory-inputs.json").write_text(json.dumps(
        {"factory": {"spec": "spec.yaml", "spec_version": "0.1.0"}, "skill": "forge-structured-doc-extraction", "inputs": {}}))
    code, out = cli(handed, "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 2 and "not written by" in out["error"]


def _installed(tmp, pin):
    d = tmp / "skilldir"
    d.mkdir(exist_ok=True)
    if pin is not None:
        (d / "factory.json").write_text(json.dumps({"forge_release": pin}))
    return {"INTAKE_SKILL_DIR": str(d)}


def cli_env(tmp, env, *args):
    import os
    p = subprocess.run([sys.executable, str(SCRIPT), "--dir", str(tmp), *map(str, args)], capture_output=True,
                       text=True, cwd=REPO, env={**os.environ, **env})
    return p.returncode, json.loads(p.stdout)


def _lock(tmp):
    return json.loads((tmp / ".intake" / "state.json").read_text())["lock"]["forge_release"]


def test_init_pins_installed_forge(tmp_path):
    code, _ = cli_env(tmp_path / "p", _installed(tmp_path, "v0.1.3-factory.4"), "init", "--project", "p")
    assert code == 0 and _lock(tmp_path / "p") == "v0.1.3-factory.4"


def test_init_flag_wins_over_installed_pin(tmp_path):
    code, _ = cli_env(tmp_path / "p", _installed(tmp_path, "v0.1.3-factory.4"), "init", "--project", "p",
                      "--forge-release", "v0.1.3-factory.3")
    assert code == 0 and _lock(tmp_path / "p") == "v0.1.3-factory.3"


def test_init_unknown_pin_errors(tmp_path):
    code, out = cli_env(tmp_path / "p", _installed(tmp_path, "v9.9.9"), "init", "--project", "p")
    assert code == 2 and "v0.1.3-factory.4" in out["error"]


def test_init_without_factory_json_keeps_null_lock(tmp_path):
    code, _ = cli_env(tmp_path / "p", _installed(tmp_path, None), "init", "--project", "p")
    assert code == 0 and _lock(tmp_path / "p") is None


def test_handoff_warns_when_lock_and_pin_differ(handed):
    code, out = cli_env(handed, _installed(handed, "v0.1.3-factory.3"), "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 0 and any("v0.1.3-factory.3" in w and "v0.1.3-factory.4" in w for w in out["warnings"])
    code, out = cli_env(handed, _installed(handed, "v0.1.3-factory.4"), "handoff", "--forge-release", "v0.1.3-factory.4")
    assert code == 0 and out["warnings"] == []


def test_handoff_pins_an_unpinned_project(handed):
    assert _lock(handed) is None
    ok(handed, "handoff", "--forge-release", "v0.1.3-factory.3")
    assert _lock(handed) == "v0.1.3-factory.3"
    import yaml
    assert yaml.safe_load((handed / "spec.yaml").read_text())["lock"]["forge_release"] == "v0.1.3-factory.3"
    code, out = cli(handed, "handoff")  # pinned now: no flag needed
    assert code == 0 and out["forge_release"] == "v0.1.3-factory.3"
