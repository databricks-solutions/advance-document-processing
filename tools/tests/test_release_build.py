import hashlib
import io
import re
import tarfile

import pytest
import yaml
from conftest_release import PIN, ROOT, fake_forge_release, load_build_release, repo_copy

br = load_build_release()
FORGE_FILES = {"install.sh": b"#!/bin/bash\necho forge\n", "install_genie_code.py": b"# Databricks notebook source\n"}
TAG = "v" + (ROOT / "VERSION").read_text().strip()


@pytest.fixture
def forge(tmp_path, monkeypatch):
    mirror = fake_forge_release(tmp_path / "forge", FORGE_FILES)
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{mirror}")
    return mirror


def test_builds_are_identical(tmp_path, forge):
    a, b = br.build(TAG, tmp_path / "a"), br.build(TAG, tmp_path / "b")
    assert a == b


def test_archive_holds_the_skills_and_nothing_else(tmp_path, forge):
    br.build(TAG, tmp_path / "out")
    with tarfile.open(tmp_path / "out" / f"factory-skills-{TAG}.tar.gz") as tar:
        names = tar.getnames()
    assert all(n == "factory-skills" or n.startswith("factory-skills/") for n in names)
    assert "factory-skills/pipeline-intake/bank/forge.yaml" in names
    assert not [n for n in names if n.startswith("factory-skills/tests") or "__pycache__" in n or n.endswith(".pyc")]


def test_installers_are_stamped(tmp_path, forge):
    sums = br.build(TAG, tmp_path / "out")
    archive_sha = sums[f"factory-skills-{TAG}.tar.gz"]
    sh = (tmp_path / "out" / "install.sh").read_text()
    nb = (tmp_path / "out" / "install_genie_code.py").read_text()
    forge_sha = {n: hashlib.sha256(d).hexdigest() for n, d in FORGE_FILES.items()}
    assert f'FACTORY_VERSION="{TAG}"' in sh and f'FACTORY_SHA256="{archive_sha}"' in sh
    assert f'FORGE_VERSION="{PIN}"' in sh and f'FORGE_INSTALLER_SHA256="{forge_sha["install.sh"]}"' in sh
    assert f'FACTORY_VERSION = "{TAG}"' in nb and f'FORGE_INSTALLER_SHA256 = "{forge_sha["install_genie_code.py"]}"' in nb
    listed = dict(reversed(l.split("  ")) for l in (tmp_path / "out" / "SHA256SUMS").read_text().splitlines())
    assert listed[f"factory-skills-{TAG}.tar.gz"] == archive_sha and set(listed) >= {"install.sh", "install_genie_code.py"}


def test_checkout_templates_are_unstamped():
    sh = (ROOT / "tools" / "installer" / "install.sh").read_text()
    nb = (ROOT / "tools" / "installer" / "install_genie_code.py").read_text()
    for line in ('FACTORY_VERSION=""', 'FACTORY_SHA256=""', 'FORGE_VERSION=""', 'FORGE_INSTALLER_SHA256=""'):
        assert re.search(rf"(?m)^{re.escape(line)}", sh)
    for line in ('FACTORY_VERSION = ""', 'FACTORY_SHA256 = ""', 'FORGE_VERSION = ""', 'FORGE_INSTALLER_SHA256 = ""'):
        assert re.search(rf"(?m)^{re.escape(line)}", nb)


@pytest.mark.parametrize("tag", ["0.1.0", "v0.1", "v0.1.0-", "v01.1.0", "v9.9.9"])
def test_rejects_bad_or_mismatched_tags(tag):
    with pytest.raises(SystemExit):
        br.check_tag(tag)


def test_forge_pin_is_a_known_release():
    forge = yaml.safe_load((ROOT / "skills" / "pipeline-intake" / "bank" / "forge.yaml").read_text())
    assert (ROOT / "FORGE_PIN").read_text().strip() in forge["releases"]


def test_build_fails_without_forge_sums(tmp_path, monkeypatch):
    (tmp_path / "empty").mkdir()
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{tmp_path / 'empty'}")
    with pytest.raises(SystemExit) as e:
        br.build(TAG, tmp_path / "out")
    assert PIN in str(e.value)


def test_build_fails_on_notebook_header_in_a_skill_script(tmp_path, forge):
    repo = repo_copy(tmp_path)
    bad = repo / "skills" / "parse-large-pdfs" / "scripts" / "bad.py"
    bad.write_text("# Databricks notebook source\nprint(1)\n")
    with pytest.raises(SystemExit) as e:
        br.build(TAG, tmp_path / "out", root=repo)
    assert "parse-large-pdfs/scripts/bad.py" in str(e.value)


def test_release_notes_name_the_forge_pin(tmp_path, forge):
    br.build(TAG, tmp_path / "out")
    notes = (tmp_path / "out" / "RELEASE_NOTES.md").read_text()
    assert PIN in notes and "pipeline-intake" in notes and "SHA256SUMS" in notes


def test_readme_points_at_the_current_release():
    readme = (ROOT / "README.md").read_text()
    version = (ROOT / "VERSION").read_text().strip()
    repo = "https://github.com/databricks-solutions/advance-document-processing/releases"
    if "-" in version:  # a pre-release: GitHub's releases/latest skips it, so link the exact tag
        assert f"{repo}/download/v{version}/install.sh" in readme and "releases/latest" not in readme
    else:
        assert f"{repo}/latest/download/install.sh" in readme
    assert "SHA256SUMS" in readme and "install_genie_code.py" in readme


def test_untracked_files_are_not_published(tmp_path, forge):
    import subprocess
    repo = repo_copy(tmp_path)
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "skills"], check=True)
    (repo / "skills" / "pipeline-intake" / "scratch.json").write_text("{}")
    br.build(TAG, tmp_path / "out", root=repo)
    with tarfile.open(tmp_path / "out" / f"factory-skills-{TAG}.tar.gz") as tar:
        assert "factory-skills/pipeline-intake/scratch.json" not in tar.getnames()


def test_installer_bytes_match_their_checksums(tmp_path, forge):
    sums = br.build(TAG, tmp_path / "out")
    for name in ("install.sh", "install_genie_code.py"):
        assert hashlib.sha256((tmp_path / "out" / name).read_bytes()).hexdigest() == sums[name]
    assert "\r\n" not in (tmp_path / "out" / "install.sh").read_bytes().decode()


def test_malformed_forge_sums_is_a_clear_error(tmp_path, monkeypatch):
    d = tmp_path / "bad" / PIN
    d.mkdir(parents=True)
    (d / "SHA256SUMS").write_text("garbage\n")
    monkeypatch.setenv("FORGE_RELEASE_URL", f"file://{tmp_path / 'bad'}")
    with pytest.raises(SystemExit) as e:
        br.build(TAG, tmp_path / "out")
    assert "SHA256SUMS" in str(e.value)
