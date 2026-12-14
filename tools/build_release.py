# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml>=6"]
# ///
"""Build a factory release: the skills archive, stamped installers, checksums, and release notes.

    uv run tools/build_release.py v0.1.0-rc.1              # writes dist/
    uv run tools/build_release.py v0.1.0 --out DIR [--repo OWNER/NAME]

Mirrors forge's tools/build_release.py. The tag must be v + VERSION. The archive holds skills/ minus skills/tests/
and caches, built the same way every time (sorted entries, fixed timestamps and owners), so a commit always gives
the same checksum. The installers get the factory tag and checksum, and the pinned forge release (FORGE_PIN) with
the checksums of that release's own installers, read from its SHA256SUMS at build time: a factory installer
verifies everything it downloads. Env FORGE_RELEASE_URL reads forge releases from a mirror.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import os
import re
import subprocess
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
TAG_RE = re.compile(r"^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$")
SKIP = {"__pycache__", ".ruff_cache", ".pytest_cache", ".DS_Store"}
ARCHIVE_ROOT = "factory-skills"
MTIME = 315532800  # 1980-01-01, as forge
REPO = os.environ.get("GITHUB_REPOSITORY") or "databricks-solutions/advance-document-processing"
NOTEBOOK_HEADER = "# Databricks notebook source"
INSTALLERS = {"install.sh": "install.sh", "install_genie_code.py": "install_genie_code.py"}  # ours -> forge's


def _stamps(sh: bool) -> list[tuple[str, str]]:
    eq = "=" if sh else " = "
    return [(rf'(?m)^FACTORY_VERSION{eq}""', f'FACTORY_VERSION{eq}"{{tag}}"'),
            (rf'(?m)^FACTORY_GITHUB{eq}"[^"]*"', f'FACTORY_GITHUB{eq}"{{repo}}"'),
            (rf'(?m)^FACTORY_SHA256{eq}""', f'FACTORY_SHA256{eq}"{{sha}}"'),
            (rf'(?m)^FORGE_VERSION{eq}""', f'FORGE_VERSION{eq}"{{forge_tag}}"'),
            (rf'(?m)^FORGE_GITHUB{eq}"[^"]*"', f'FORGE_GITHUB{eq}"{{forge_repo}}"'),
            (rf'(?m)^FORGE_INSTALLER_SHA256{eq}""', f'FORGE_INSTALLER_SHA256{eq}"{{forge_sha}}"')]


STAMPS = {"install.sh": _stamps(True), "install_genie_code.py": _stamps(False)}


def check_tag(tag: str, root: Path = ROOT) -> None:
    if not TAG_RE.match(tag):
        raise SystemExit(f"{tag!r} isn't a release tag: use semver with a leading v, such as v0.1.0")
    version = (root / "VERSION").read_text().strip()
    if tag != f"v{version}":
        raise SystemExit(f"Tag {tag} doesn't match VERSION ({version}): bump VERSION, or tag v{version}")


def _tracked(skills_dir: Path) -> set[Path] | None:
    """Files git tracks under skills_dir (staged counts), or None outside a git checkout."""
    try:
        out = subprocess.run(["git", "-C", str(skills_dir), "ls-files", "-z", "--", "."], capture_output=True,
                             check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    return {(skills_dir / p).resolve() for p in out.decode().split("\0") if p}


def skill_files(skills_dir: Path) -> list[Path]:
    """Every tracked file (and its folders) under skills/, minus skills/tests/ and caches, in a stable order.
    Outside a git checkout, every file on disk."""
    tracked = _tracked(skills_dir)
    keep = None if tracked is None else tracked | {p for f in tracked for p in f.parents}
    paths = []
    for path in sorted(skills_dir.rglob("*")):
        if keep is not None and path.resolve() not in keep:
            continue
        rel = path.relative_to(skills_dir)
        if rel.parts[0] == "tests" or any(p in SKIP for p in rel.parts) or path.suffix == ".pyc":
            continue
        paths.append(path)
    return paths


def check_scripts(skills_dir: Path) -> None:
    """Genie Code turns a .py file that starts with the notebook header into a notebook; skills must not ship one."""
    bad = [p.relative_to(skills_dir).as_posix() for p in skill_files(skills_dir)
           if p.suffix == ".py" and p.read_text(errors="replace").startswith(NOTEBOOK_HEADER)]
    if bad:
        raise SystemExit(f"These skill scripts start with {NOTEBOOK_HEADER!r}, which turns them into notebooks in "
                         f"Genie Code: {', '.join(bad)}")


def build_archive(skills_dir: Path) -> bytes:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for path in [skills_dir, *skill_files(skills_dir)]:
            rel = path.relative_to(skills_dir)
            info = tarfile.TarInfo(f"{ARCHIVE_ROOT}/{rel.as_posix()}" if rel.parts else ARCHIVE_ROOT)
            info.mtime, info.uid, info.gid, info.uname, info.gname = MTIME, 0, 0, "", ""
            if path.is_dir():
                info.type, info.mode = tarfile.DIRTYPE, 0o755
                tar.addfile(info)
            else:
                data = path.read_bytes()
                info.size, info.mode = len(data), 0o755 if path.stat().st_mode & 0o111 else 0o644
                tar.addfile(info, io.BytesIO(data))
    out = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=out, mtime=0) as gz:
        gz.write(raw.getvalue())
    return out.getvalue()


def forge_pin(root: Path = ROOT) -> tuple[str, str]:
    """(forge tag, forge repo) from FORGE_PIN and bank/forge.yaml."""
    tag = (root / "FORGE_PIN").read_text().strip()
    releases = yaml.safe_load((root / "skills" / "pipeline-intake" / "bank" / "forge.yaml").read_text())["releases"]
    if tag not in releases:
        raise SystemExit(f"FORGE_PIN {tag} isn't a release in bank/forge.yaml ({', '.join(releases)})")
    return tag, releases[tag]["repo"]


def forge_sums(tag: str, repo: str, base_url: str | None = None) -> dict[str, str]:
    base = base_url or os.environ.get("FORGE_RELEASE_URL") or f"https://github.com/{repo}/releases/download"
    url = f"{base}/{tag}/SHA256SUMS"
    try:
        with urllib.request.urlopen(url, timeout=60) as r:
            text = r.read().decode()
    except (urllib.error.URLError, OSError) as e:
        raise SystemExit(f"Couldn't read forge {tag}'s SHA256SUMS at {url}: {e}") from None
    sums = {}
    for line in text.splitlines():
        if line.strip():
            parts = line.split(maxsplit=1)
            if len(parts) != 2:
                raise SystemExit(f"forge {tag}'s SHA256SUMS at {url} isn't a checksum list (line {line[:60]!r})")
            sha, name = parts
            sums[name.strip().lstrip("*")] = sha
    missing = [n for n in INSTALLERS.values() if n not in sums]
    if missing:
        raise SystemExit(f"forge {tag}'s SHA256SUMS has no entry for {', '.join(missing)}")
    return sums


def stamp(text: str, name: str, values: dict[str, str]) -> str:
    for pattern, replacement in STAMPS[name]:
        text, count = re.subn(pattern, replacement.format(**values), text)
        if count != 1:
            raise SystemExit(f"{name}: expected one line matching {pattern!r} to stamp, found {count}")
    return text


def skill_versions(skills_dir: Path) -> list[tuple[str, str]]:
    rows = []
    for skill in sorted(p for p in skills_dir.iterdir() if (p / "SKILL.md").is_file()):
        m = re.search(r'(?m)^\s+version:\s*"?([^"\s]+)"?', (skill / "SKILL.md").read_text())
        rows.append((skill.name, m.group(1) if m else "-"))
    return rows


def release_notes(tag: str, skills_dir: Path, repo: str, forge_tag: str, forge_repo: str) -> str:
    base = f"https://github.com/{repo}/releases/download/{tag}"
    rows = "\n".join(f"| `{n}` | {v} |" for n, v in skill_versions(skills_dir))
    return f"""## Install

macOS and Linux (Claude Code by default; `--tools` for other agents, `--help` for every option):

```bash
bash <(curl -fsSL {base}/install.sh)
```

To check the installer before running it, download it and compare its SHA-256 with `SHA256SUMS` in this release.
It verifies everything it downloads after that.

Genie Code: import {base}/install_genie_code.py into your workspace as a notebook and run it (`plan`, then `install`).

Both install the skills below, then forge [{forge_tag}](https://github.com/{forge_repo}/releases/tag/{forge_tag})
with its own installer, which adds the Databricks base skills (and, locally, the Databricks MCP server).
Only `pipeline-intake`'s `intake.py` runs on your machine (`uv run`); every other skill's scripts run in Databricks.

## Skills

| Skill | Version |
|---|---|
{rows}

Forge: {forge_tag}
"""


def build(tag: str, out: Path, root: Path = ROOT, repo: str = REPO) -> dict[str, str]:
    """Write the release files to out; return {file name: sha256}."""
    check_tag(tag, root)
    skills = root / "skills"
    check_scripts(skills)
    forge_tag, forge_repo = forge_pin(root)
    fsums = forge_sums(forge_tag, forge_repo)
    out.mkdir(parents=True, exist_ok=True)
    archive = build_archive(skills)
    name = f"{ARCHIVE_ROOT}-{tag}.tar.gz"
    (out / name).write_bytes(archive)
    sha = hashlib.sha256(archive).hexdigest()
    sums = {name: sha}
    for ours, theirs in INSTALLERS.items():
        text = stamp((root / "tools" / "installer" / ours).read_text(), ours,
                     {"tag": tag, "repo": repo, "sha": sha, "forge_tag": forge_tag, "forge_repo": forge_repo,
                      "forge_sha": fsums[theirs]})
        data = text.encode("utf-8")
        (out / ours).write_bytes(data)  # bytes, so the file is exactly what SHA256SUMS hashes on any platform
        sums[ours] = hashlib.sha256(data).hexdigest()
    (out / "SHA256SUMS").write_bytes("".join(f"{s}  {n}\n" for n, s in sorted(sums.items())).encode("utf-8"))
    (out / "RELEASE_NOTES.md").write_bytes(release_notes(tag, skills, repo, forge_tag, forge_repo).encode("utf-8"))
    return sums


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("tag")
    p.add_argument("--out", type=Path, default=ROOT / "dist")
    p.add_argument("--repo", default=REPO)
    a = p.parse_args()
    for name, sha in build(a.tag, a.out, repo=a.repo).items():
        print(f"{sha}  {a.out / name}")


if __name__ == "__main__":
    sys.exit(main())
