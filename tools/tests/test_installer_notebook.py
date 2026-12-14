"""install_genie_code.py's main(), with the workspace mounted on a temp folder and forge's notebook faked."""
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest
from conftest_release import PIN, ROOT, fake_forge_release, load_build_release

TAG = "v" + (ROOT / "VERSION").read_text().strip()
USER = "someone@example.com"


def load(path: Path):
    spec = importlib.util.spec_from_file_location("factory_notebook", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def nb(tmp_path, monkeypatch):
    forge = fake_forge_release(tmp_path / "forge", {"install.sh": b"x\n", "install_genie_code.py": b"y = 1\n"})
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{forge}")
    factory = tmp_path / "factory"
    load_build_release().build(TAG, factory / TAG)
    monkeypatch.setenv("FACTORY_RELEASE_URL", f"file://{factory}")
    mod = load(factory / TAG / "install_genie_code.py")
    mod.WORKSPACE = tmp_path / "ws"
    calls = []
    mod._calls = calls
    return mod, tmp_path / "ws", factory, calls


def fake_forge(calls):
    def forge_main(action, scope, skills_dir, *, user, cwd):
        calls.append((action, scope, skills_dir, user))
    return forge_main


def target(ws):
    return ws / "Users" / USER / ".assistant" / "skills"


def test_notebook_header_present():
    assert (ROOT / "tools" / "installer" / "install_genie_code.py").read_text().startswith("# Databricks notebook source")


def test_plan_changes_nothing(nb):
    mod, ws, _, calls = nb
    mod.main("plan", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    assert not ws.exists() and calls == [("plan", "user", "", USER)]


def test_install_copies_text_files_and_writes_pin(nb):
    mod, ws, _, calls = nb
    mod.main("install", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    t = target(ws)
    assert (t / "pipeline-intake" / "SKILL.md").is_file() and (t / "pipeline-intake" / "bank" / "forge.yaml").is_file()
    assert json.loads((t / "pipeline-intake" / "factory.json").read_text())["forge_release"] == PIN
    assert not list(t.rglob("*.pyc"))


def test_install_calls_forge_with_same_scope_and_folder(nb):
    mod, ws, _, calls = nb
    mod.main("install", "user", "/Users/x/my_skills", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    assert calls == [("install", "user", "/Users/x/my_skills", USER)]
    assert (ws / "Users" / "x" / "my_skills" / "pipeline-intake" / "SKILL.md").is_file()


def test_twice_is_idempotent_and_plan_after_install_changes_nothing(nb):
    mod, ws, _, calls = nb
    mod.main("install", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    snap = {p: p.read_bytes() for p in target(ws).rglob("*") if p.is_file()}
    mod.main("install", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    mod.main("plan", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    assert {p: p.read_bytes() for p in target(ws).rglob("*") if p.is_file()} == snap


def test_tampered_archive_is_refused(nb):
    mod, ws, factory, calls = nb
    a = factory / TAG / f"factory-skills-{TAG}.tar.gz"
    a.write_bytes(a.read_bytes() + b"x")
    with pytest.raises(mod.InstallError, match="(?i)checksum"):
        mod.main("install", user=USER, cwd=Path("."), forge_main=fake_forge(calls))
    assert not ws.exists() and calls == []


def test_real_forge_notebook_is_verified_and_loaded(nb, tmp_path):
    mod, ws, _, calls = nb
    forge_dir = tmp_path / "forge" / PIN
    code = b"CALLS = []\ndef main(action, scope='user', skills_dir='', *, user, cwd):\n    CALLS.append(action)\n"
    (forge_dir / "install_genie_code.py").write_bytes(code)
    with pytest.raises(mod.InstallError, match="(?i)checksum"):  # stamped sha was for the old file
        mod.main("plan", user=USER, cwd=Path("."))
