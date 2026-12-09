"""Named functions the intake rules can call (e.g. `backlog_fits`).

Each function declares the answer ids it reads. `bind` closes them over a
concrete answers mapping and reference date, giving the zero-arg callables
that `Rule.evaluate` expects. No wall-clock reads: the date is passed in.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from intake_rules import UNKNOWN

# A peak above 2x steady changes batch sizing and rate limits; tune from engagements.
PEAK_FACTOR = 2

_UNIT_MINUTES = {"minutes": 1.0, "hours": 60.0, "days": 1440.0, "weeks": 10080.0}


@dataclass(frozen=True)
class FnSpec:
    name: str
    reads: tuple[str, ...]
    func: Callable[[Mapping[str, Any], date], Any]


REGISTRY: dict[str, FnSpec] = {}


def register(name: str, reads: list[str]):
    def deco(func):
        REGISTRY[name] = FnSpec(name, tuple(reads), func)
        return func
    return deco


def bind(answers: Mapping[str, Any], reference_date: date) -> dict[str, Callable[[], Any]]:
    return {n: (lambda s=s: s.func(answers, reference_date)) for n, s in REGISTRY.items()}


def _known(v: Any) -> bool:
    return v is not None and v is not UNKNOWN


def to_minutes(q: dict | None) -> float | None:
    if not _known(q):
        return None
    factor = _UNIT_MINUTES.get(q.get("unit"))
    if factor is None or q.get("value") is None:
        return None
    return float(q["value"]) * factor


def _required_daily(answers: Mapping[str, Any], ref: date) -> int | None:
    backlog = answers.get("biz.backlog")
    throughput = answers.get("biz.throughput_daily")
    if not _known(backlog) or not _known(throughput):
        return None
    days = (date.fromisoformat(backlog["deadline"]) - ref).days
    if days <= 0:
        return None
    return math.ceil(backlog["files"] / days) + throughput


@register("required_daily", ["biz.backlog", "biz.throughput_daily"])
def required_daily(answers, ref):
    return _required_daily(answers, ref)


@register("backlog_fits", ["biz.backlog", "biz.throughput_daily"])
def backlog_fits(answers, ref):
    backlog = answers.get("biz.backlog")
    throughput = answers.get("biz.throughput_daily")
    if not _known(backlog) or not _known(throughput):
        return True
    if (date.fromisoformat(backlog["deadline"]) - ref).days <= 0:
        return False
    if throughput == 0:
        return True  # a one-time load has no steady inflow to compare the backlog against
    return _required_daily(answers, ref) <= PEAK_FACTOR * throughput


@register("sla_fits_arrival", ["biz.freshness_sla", "src.arrival", "src.batch_interval"])
def sla_fits_arrival(answers, ref):
    sla = answers.get("biz.freshness_sla")
    arrival = answers.get("src.arrival")
    interval = answers.get("src.batch_interval")
    if not _known(sla) or not _known(arrival) or arrival == "continuous":
        return True
    if arrival == "one_time":
        m = to_minutes(sla)
        return m is None or m >= 24 * 60
    if arrival == "batch_schedule":
        s, i = to_minutes(sla), to_minutes(interval)
        return True if s is None or i is None else s >= i
    return True


@register("backlog_deadline_passed", ["biz.backlog"])
def backlog_deadline_passed(answers, ref):
    backlog = answers.get("biz.backlog")
    if not _known(backlog):
        return False
    return date.fromisoformat(backlog["deadline"]) <= ref


@register("reference_date", [])
def reference_date(answers, ref):
    return ref.isoformat()
