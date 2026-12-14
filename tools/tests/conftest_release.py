"""Shared helpers for the factory release tests (imported by the test modules)."""
from __future__ import annotations

import hashlib
import importlib.util
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PIN = (ROOT / "FORGE_PIN").read_text().strip() if (ROOT / "FORGE_PIN").exists() else "v0.1.3-factory.4"


def load_build_release():
    spec = importlib.util.spec_from_file_location("build_release", ROOT / "tools" / "build_release.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fake_forge_release(dest: Path, files: dict[str, bytes], tag: str = PIN) -> Path:
    """A file:// mirror of a forge release: <dest>/<tag>/<file> plus SHA256SUMS. Returns dest."""
    d = dest / tag
    d.mkdir(parents=True, exist_ok=True)
    lines = []
    for name, data in files.items():
        (d / name).write_bytes(data)
        lines.append(f"{hashlib.sha256(data).hexdigest()}  {name}")
    (d / "SHA256SUMS").write_text("\n".join(lines) + "\n")
    return dest


def repo_copy(tmp: Path) -> Path:
    """The files a build reads, copied so a test can change them."""
    dst = tmp / "repo"
    shutil.copytree(ROOT / "skills", dst / "skills", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    shutil.copytree(ROOT / "tools" / "installer", dst / "tools" / "installer")
    for f in ("VERSION", "FORGE_PIN", "README.md"):
        shutil.copy(ROOT / f, dst / f)
    return dst
