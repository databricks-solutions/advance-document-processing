# Databricks notebook source
# MAGIC %md
# MAGIC # Install the document-processing factory for Genie Code
# MAGIC
# MAGIC Puts the factory skills (`pipeline-intake` and the component skills) in a Genie Code skills folder, then runs
# MAGIC forge's own Genie Code installer for the forge release this factory release pins, which adds forge and the
# MAGIC Databricks base skills and checks them.
# MAGIC
# MAGIC 1. **Run all.** With **Action** set to `plan` (the default), it downloads and checks everything and changes nothing.
# MAGIC 2. **Set Action to `install`**, and run all again.
# MAGIC 3. **Start a new Genie Code chat**, and ask for the pipeline intake.
# MAGIC
# MAGIC Run it on serverless compute with outbound access to `github.com`.

# COMMAND ----------

FACTORY_VERSION = ""          # release tag; tools/build_release.py stamps it (empty in a checkout)
FACTORY_GITHUB = "databricks-solutions/advance-document-processing"
FACTORY_SHA256 = ""           # SHA-256 of factory-skills-<tag>.tar.gz; stamped with it
FORGE_VERSION = ""            # the forge release this factory release pins (FORGE_PIN)
FORGE_GITHUB = ""
FORGE_INSTALLER_SHA256 = ""   # SHA-256 of that forge release's install_genie_code.py

import hashlib
import importlib.util
import io
import json
import os
import shutil
import tarfile
import tempfile
import urllib.error
import urllib.request
from pathlib import Path, PurePosixPath
from typing import Callable

FACTORY_RELEASE_URL = os.environ.get("FACTORY_RELEASE_URL", f"https://github.com/{FACTORY_GITHUB}/releases/download")
FORGE_RELEASE_URL = os.environ.get("FORGE_RELEASE_URL", f"https://github.com/{FORGE_GITHUB}/releases/download")
WORKSPACE = Path("/Workspace")                  # where workspace folders are mounted on the notebook's compute
USER_SKILLS = "/Users/{user}/.assistant/skills"
WORKSPACE_SKILLS = "/.assistant/skills"
SKIP = {"__pycache__", ".ruff_cache", ".pytest_cache", ".DS_Store"}
WIDGETS = {
    "action": ("plan", ["plan", "install"], "Action"),
    "scope": ("user", ["user", "workspace"], "Install for"),
    "skills_dir": ("", None, "Skills folder (optional)"),
}


class InstallError(Exception):
    pass


def step(title: str) -> None:
    print(f"\n{title}")


def ok(text: str) -> None:
    print(f"  ✓ {text}")


def download(url: str, what: str, sha256: str) -> bytes:
    """https or file:// (mirrors, tests); the bytes must match the stamped checksum."""
    if not url.startswith(("https://", "file://")):
        raise InstallError(f"Refusing to download {what} from {url}: use an https:// URL")
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            data = r.read()
    except (urllib.error.URLError, OSError) as e:
        raise InstallError(f"Couldn't download {what} from {url} ({e}). The compute needs outbound access to "
                           "github.com.") from e
    actual = hashlib.sha256(data).hexdigest()
    if actual != sha256:
        raise InstallError(f"Checksum mismatch for {what}: expected {sha256}, got {actual}. Nothing was installed.")
    return data


def unpack_text(data: bytes, dest: Path) -> list[str]:
    """Unpack the archive's single top-level folder into dest: regular text files only. Returns the skill names."""
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        for m in tar:
            parts = PurePosixPath(m.name).parts
            if m.name.startswith("/") or ".." in parts:
                raise InstallError(f"Refusing an archive entry outside its folder: {m.name}")
            parts = parts[1:]
            if not m.isfile() or any(x in SKIP for x in parts):
                continue
            content = tar.extractfile(m).read()
            try:
                content.decode("utf-8")
            except UnicodeDecodeError:
                continue  # skill folders stay text only, as forge's installer keeps them
            target = dest.joinpath(*parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
    return sorted(p.name for p in dest.iterdir() if (p / "SKILL.md").is_file())


def skills_folder(scope: str, skills_dir: str, user: str) -> str:
    if not skills_dir:
        if scope not in ("user", "workspace"):
            raise InstallError(f"Install for must be user or workspace, not {scope!r}")
        return USER_SKILLS.format(user=user) if scope == "user" else WORKSPACE_SKILLS
    path = skills_dir.strip().rstrip("/")
    if path == "/Workspace" or path.startswith("/Workspace/"):
        path = path[len("/Workspace"):]
    if not path.startswith("/") or not path.strip("/"):
        raise InstallError(f"The skills folder must be a workspace folder such as /Users/{user}/skills, not {skills_dir!r}")
    return path


def load_forge_main(work: Path) -> Callable:
    """Download forge's Genie Code installer for the pin, verify it, and load it as a module."""
    code = download(f"{FORGE_RELEASE_URL}/{FORGE_VERSION}/install_genie_code.py", f"forge {FORGE_VERSION}'s installer",
                    FORGE_INSTALLER_SHA256)
    path = work / "forge_install_genie_code.py"
    path.write_bytes(code)
    spec = importlib.util.spec_from_file_location("forge_install_genie_code", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.main


def main(action: str = "plan", scope: str = "user", skills_dir: str = "", *, user: str, cwd: Path,
         forge_main: Callable | None = None) -> Path:
    """Install the factory skills (or with action "plan" only show what would change), then run forge's installer."""
    if not FACTORY_VERSION:
        raise InstallError("This is a checkout copy; import the install_genie_code.py of a factory release")
    if action not in ("plan", "install"):
        raise InstallError(f"Action must be plan or install, not {action!r}")
    target_path = skills_folder(scope, skills_dir, user)
    target = WORKSPACE / target_path.lstrip("/")
    with tempfile.TemporaryDirectory(prefix="factory-") as tmp:
        work = Path(tmp)
        step("Preparing (nothing is installed until every check passes)")
        data = download(f"{FACTORY_RELEASE_URL}/{FACTORY_VERSION}/factory-skills-{FACTORY_VERSION}.tar.gz",
                        "the factory skills", FACTORY_SHA256)
        names = unpack_text(data, work / "skills")
        if not names:
            raise InstallError("The factory archive has no skills")
        ok(f"Factory {FACTORY_VERSION}: {' '.join(names)}, checksum verified")
        run_forge = forge_main or load_forge_main(work)
        ok(f"Forge {FORGE_VERSION}'s installer, checksum verified")
        step("Plan")
        print(f"  Install into: {target_path}")
        print(f"  Factory:      {len(names)} skills (folders of the same name are replaced whole)")
        print(f"  Forge:        {FORGE_VERSION} from {FORGE_GITHUB}, with forge's installer (next)")
        if action == "install":
            step("Installing the factory skills")
            pin = {"factory_repo": FACTORY_GITHUB, "factory_version": FACTORY_VERSION,
                   "forge_release": FORGE_VERSION, "forge_repo": FORGE_GITHUB}
            try:
                target.mkdir(parents=True, exist_ok=True)
                for name in names:
                    shutil.rmtree(target / name, ignore_errors=True)
                    shutil.copytree(work / "skills" / name, target / name)
                (target / "pipeline-intake" / "factory.json").write_text(json.dumps(pin, indent=2, sort_keys=True) + "\n")
            except PermissionError as e:
                raise InstallError(f"Can't write to {target_path} ({e}).") from e
            ok(f"{len(names)} skills → {target_path}")
        step(f"Forge {FORGE_VERSION}")
        run_forge(action, scope, skills_dir, user=user, cwd=cwd)
    return target


# COMMAND ----------

if "dbutils" in globals():  # a notebook run; the tests import this file and call main() themselves
    for name, (default, choices, label) in WIDGETS.items():
        if choices:
            dbutils.widgets.dropdown(name, default, choices, label)  # noqa: F821 (a notebook global)
        else:
            dbutils.widgets.text(name, default, label)  # noqa: F821
    main(**{name: dbutils.widgets.get(name).strip() for name in WIDGETS},  # noqa: F821
         user=spark.sql("SELECT current_user()").first()[0], cwd=Path.cwd())  # noqa: F821
