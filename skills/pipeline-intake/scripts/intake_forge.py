"""What each forge release covers (bank/forge.yaml): its use-case skills, their inputs, and the catalog patterns they implement."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


class ForgeError(ValueError):
    """A malformed forge.yaml or an unknown release."""


@dataclass(frozen=True)
class ForgeSkill:
    name: str
    inputs: frozenset[str]
    covers: frozenset[str]


@dataclass(frozen=True)
class ForgeRelease:
    tag: str
    repo: str
    skills: dict[str, ForgeSkill]

    def covering(self, pattern: str) -> str | None:
        """The skill that implements a catalog pattern, if any."""
        return next((s.name for s in self.skills.values() if pattern in s.covers), None)


@dataclass(frozen=True)
class ForgeCatalog:
    releases: dict[str, ForgeRelease]  # in file order, oldest first

    def release(self, tag: str | None) -> ForgeRelease:
        """A release by tag; None is the newest listed."""
        if tag is None:
            return list(self.releases.values())[-1]
        if tag not in self.releases:
            raise ForgeError(f"unknown forge release {tag!r}; known: {', '.join(self.releases)}")
        return self.releases[tag]


def load_forge(path: Path) -> ForgeCatalog:
    raw = yaml.safe_load(Path(path).read_text()) or {}
    releases = raw.get("releases")
    if not isinstance(releases, dict) or not releases:
        raise ForgeError("forge.yaml: releases must be a non-empty mapping")
    out = {}
    for tag, rel in releases.items():
        skills = {}
        for name, s in (rel or {}).get("skills", {}).items():
            if not isinstance(s, dict) or not isinstance(s.get("inputs"), list) or not isinstance(s.get("covers"), list):
                raise ForgeError(f"forge.yaml: {tag}: {name}: needs inputs and covers lists")
            skills[name] = ForgeSkill(name, frozenset(s["inputs"]), frozenset(s["covers"]))
        if not skills:
            raise ForgeError(f"forge.yaml: {tag}: no skills")
        out[str(tag)] = ForgeRelease(str(tag), str(rel.get("repo", "")), skills)
    return ForgeCatalog(out)
