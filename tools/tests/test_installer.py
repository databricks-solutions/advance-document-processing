"""install.sh against file:// mirrors of a factory release and a fake forge release; no network, no workspace."""
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from conftest_release import PIN, ROOT, fake_forge_release, load_build_release

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="install.sh is for macOS and Linux")
BASH = "/bin/bash" if Path("/bin/bash").exists() else shutil.which("bash")
TAG = "v" + (ROOT / "VERSION").read_text().strip()
FAKE_FORGE = b"""#!/usr/bin/env bash
printf '%s\\n' "$*" > "$FAKE_LOG/forge_argv"
printf '%s\\n' "$FORGE_RELEASE_URL" > "$FAKE_LOG/forge_url"
exit "${FAKE_FORGE_EXIT:-0}"
"""
SKILLS = sorted(p.name for p in (ROOT / "skills").iterdir() if (p / "SKILL.md").is_file())


@pytest.fixture
def env(tmp_path, monkeypatch):
    forge = fake_forge_release(tmp_path / "forge", {"install.sh": FAKE_FORGE, "install_genie_code.py": b"x = 1\n"})
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{forge}")
    factory = tmp_path / "factory"
    load_build_release().build(TAG, factory / TAG)
    log = tmp_path / "log"
    log.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    project = tmp_path / "project"
    project.mkdir()
    vars_ = {"PATH": os.environ["PATH"], "HOME": str(home), "FAKE_LOG": str(log),
             "FACTORY_RELEASE_URL": f"file://{factory}", "FORGE_RELEASE_URL": f"file://{forge}"}
    return {"vars": vars_, "installer": factory / TAG / "install.sh", "project": project, "home": home, "log": log,
            "factory": factory, "forge": forge}


def run(env, *args, check=True, extra=None):
    p = subprocess.run([BASH, str(env["installer"]), *args], env={**env["vars"], **(extra or {})}, cwd=env["project"],
                       capture_output=True, text=True, stdin=subprocess.DEVNULL, start_new_session=True)
    if check:
        assert p.returncode == 0, p.stdout + p.stderr
    return p


def test_dry_run_changes_nothing(env):
    p = run(env, "--dry-run")
    assert "Plan" in p.stdout and PIN in p.stdout and "pipeline-intake" in p.stdout
    assert not (env["project"] / ".claude").exists() and not (env["log"] / "forge_argv").exists()


def test_needs_confirmation_without_a_terminal(env):
    p = run(env, check=False)
    assert p.returncode != 0 and "--yes" in (p.stdout + p.stderr)
    assert not (env["project"] / ".claude").exists()


def test_installs_factory_skills_and_pin(env):
    run(env, "--yes", "--skip-forge")
    skills = env["project"] / ".claude" / "skills"
    assert sorted(p.name for p in skills.iterdir()) == SKILLS
    assert not (skills / "tests").exists()
    pin = json.loads((skills / "pipeline-intake" / "factory.json").read_text())
    assert pin == {"factory_repo": "databricks-solutions/advance-document-processing", "factory_version": TAG,
                   "forge_release": PIN, "forge_repo": "qian-yu-db/databricks-skill-forge-release-v0.1.2"}
    assert not (env["log"] / "forge_argv").exists()


def test_global_scope(env):
    run(env, "--yes", "--skip-forge", "--global", "--tools", "claude,codex")
    assert (env["home"] / ".claude" / "skills" / "pipeline-intake" / "SKILL.md").is_file()
    assert (env["home"] / ".agents" / "skills" / "pipeline-intake" / "factory.json").is_file()


def test_runs_forge_installer_with_passed_options(env):
    run(env, "--yes", "--dir", str(env["project"]), "--tools", "claude,codex", "--no-mcp", "--profile", "p1")
    argv = (env["log"] / "forge_argv").read_text().split()
    assert argv[:1] == ["--yes"] and ["--dir", str(env["project"])] == argv[argv.index("--dir"):argv.index("--dir") + 2]
    assert {"--no-mcp", "claude,codex", "p1"} <= set(argv)
    assert (env["log"] / "forge_url").read_text().strip() == env["vars"]["FORGE_RELEASE_URL"]


def test_forge_failure_keeps_factory_skills_and_says_how_to_rerun(env):
    p = run(env, "--yes", "--no-mcp", check=False, extra={"FAKE_FORGE_EXIT": "3"})
    assert p.returncode == 3
    assert (env["project"] / ".claude" / "skills" / "pipeline-intake" / "SKILL.md").is_file()
    out = p.stdout + p.stderr
    assert "forge failed" in out and "Rerun forge with:" in out and PIN in out


def test_rerun_replaces_factory_skills_whole(env):
    run(env, "--yes", "--skip-forge")
    skills = env["project"] / ".claude" / "skills"
    (skills / "pipeline-intake" / "stale.txt").write_text("old")
    (skills / "someone-else").mkdir()
    (skills / "someone-else" / "SKILL.md").write_text("x")
    run(env, "--yes", "--skip-forge")
    assert not (skills / "pipeline-intake" / "stale.txt").exists()
    assert (skills / "someone-else" / "SKILL.md").read_text() == "x"


def test_tampered_archive_is_refused(env):
    archive = env["factory"] / TAG / f"factory-skills-{TAG}.tar.gz"
    archive.write_bytes(archive.read_bytes() + b"x")
    p = run(env, "--yes", "--skip-forge", check=False)
    assert p.returncode != 0 and "checksum" in (p.stdout + p.stderr).lower()
    assert not (env["project"] / ".claude").exists()


def test_tampered_forge_installer_is_refused_before_anything_is_installed(env):
    (env["forge"] / PIN / "install.sh").write_bytes(FAKE_FORGE + b"# changed\n")
    p = run(env, "--yes", check=False)
    assert p.returncode != 0 and "checksum" in (p.stdout + p.stderr).lower()
    assert not (env["log"] / "forge_argv").exists()
    assert not (env["project"] / ".claude").exists()  # verified in Preparing, before the factory skills are copied


def test_a_folder_without_skill_md_sorting_last_is_fine(tmp_path, monkeypatch):
    from conftest_release import repo_copy
    forge = fake_forge_release(tmp_path / "forge", {"install.sh": FAKE_FORGE, "install_genie_code.py": b"x = 1\n"})
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{forge}")
    repo = repo_copy(tmp_path)
    (repo / "skills" / "zz-shared").mkdir()
    (repo / "skills" / "zz-shared" / "notes.md").write_text("shared\n")
    factory = tmp_path / "factory"
    load_build_release().build(TAG, factory / TAG, root=repo)
    project = tmp_path / "project"
    project.mkdir()
    p = subprocess.run([BASH, str(factory / TAG / "install.sh"), "--yes", "--skip-forge"], cwd=project,
                       env={"PATH": os.environ["PATH"], "HOME": str(tmp_path), "FACTORY_RELEASE_URL": f"file://{factory}",
                            "FORGE_RELEASE_URL": f"file://{forge}"},
                       capture_output=True, text=True, stdin=subprocess.DEVNULL, start_new_session=True)
    assert p.returncode == 0, p.stdout + p.stderr
    assert (project / ".claude" / "skills" / "pipeline-intake" / "SKILL.md").is_file()


def _tool_dir(text: str) -> str:
    m = re.search(r"(?ms)^tool_dir\(\) \{\n(.*?)\n\}", text)
    return m.group(1)


def test_tool_dirs_match_the_pinned_forge_release():
    """Against the pinned release's own install.sh, verified with its SHA256SUMS (skipped offline)."""
    import urllib.request
    br = load_build_release()
    tag, repo = br.forge_pin()
    base = f"https://github.com/{repo}/releases/download"
    try:
        sums = br.forge_sums(tag, repo, base)
        with urllib.request.urlopen(f"{base}/{tag}/install.sh", timeout=60) as r:
            text = r.read()
    except (SystemExit, OSError) as e:
        pytest.skip(f"pinned forge release not reachable: {e}")
    assert hashlib.sha256(text).hexdigest() == sums["install.sh"]
    assert _tool_dir((ROOT / "tools" / "installer" / "install.sh").read_text()) == _tool_dir(text.decode())


def test_help_lists_every_option(env):
    p = run(env, "--help")
    for opt in ("--global", "--dir", "--tools", "--profile", "--no-mcp", "--skip-forge", "--dry-run", "--yes", "--version"):
        assert opt in p.stdout


def test_no_personal_paths_in_published_files():
    for p in [*(ROOT / "tools").rglob("*.py"), *(ROOT / "tools").rglob("*.sh"), *(ROOT / "skills" / "tests").rglob("*.py")]:
        assert "/Users/" + "q.yu" not in p.read_text(), p


def test_rerun_hint_quotes_paths_with_spaces(env, tmp_path):
    spaced = tmp_path / "My Project"
    spaced.mkdir()
    p = run(env, "--yes", "--dir", str(spaced), check=False, extra={"FAKE_FORGE_EXIT": "2"})
    line = next(l for l in (p.stdout + p.stderr).splitlines() if l.startswith("Rerun forge with:"))
    assert "My\\ Project" in line or f"'{spaced}'" in line or f'"{spaced}"' in line
