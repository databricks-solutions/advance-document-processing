"""Load and validate the intake question, conflict, and catalog banks (YAML)."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from intake_forge import ForgeCatalog, ForgeError, load_forge
from intake_functions import REGISTRY
from intake_rules import Rule, RuleError, compile_rule, template_refs

LAYERS = ("setup", "business", "source", "bronze", "silver", "gold", "downstream", "quality", "governance")
PREFIX = {"setup": "proj", "business": "biz", "source": "src", "bronze": "prof", "silver": "stage",
          "gold": "gold", "downstream": "down", "quality": "gt", "governance": "gov"}
SECTION = {"proj": "project", "biz": "business", "src": "sources", "prof": "profile",
           "stage": "requirements.silver", "gold": "requirements.gold",
           "down": "requirements.downstream", "gt": "quality", "gov": "governance"}
TYPES = {"text", "enum", "multi_enum", "bool", "number", "quantity", "list", "path", "date", "object", "records"}
SOURCES = {"ask", "profile", "derived"}
AVAILABILITY = {"forge_skill", "repo_skill", "repo_example", "not_built"}
STAGES = ("preparation", "bronze", "silver", "gold", "quality")
GAP_KINDS = ("uc", "capability", "oss")
_ADD_KINDS = ("pattern", "option", "gap", "open_item")


class BankError(ValueError):
    """Message always starts '<file>: <id>: '."""


@dataclass(frozen=True)
class Option:
    value: Any
    label: str


@dataclass(frozen=True)
class Question:
    id: str
    layer: str
    ask: str
    why: str
    type: str
    options: tuple[Option, ...] = ()
    units: tuple[str, ...] = ()
    fields: dict[str, str] = field(default_factory=dict)
    nullable: bool = False
    default: Any = None
    required_known: bool = False
    source: str = "ask"
    provenance: bool = False
    spec_field: str = ""
    when: Rule | None = None
    values_from: str | None = None  # "<records question id>.<field>": list items must be that field's values
    allow_empty: bool = False


@dataclass(frozen=True)
class Resolution:
    value: Any
    label: str
    revises: str | None = None
    records: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Conflict:
    id: str
    involves: tuple[str, ...]
    when: Rule
    check: str | None
    message: str
    tradeoff: bool
    resolutions: tuple[Resolution, ...]


@dataclass(frozen=True)
class Pattern:
    name: str
    availability: str


@dataclass(frozen=True)
class CatalogRule:
    id: str
    when: Rule
    adds: Any
    reason: str


@dataclass(frozen=True)
class Bank:
    version: str
    questions: tuple[Question, ...]
    by_id: dict[str, Question]
    conflicts: tuple[Conflict, ...]
    catalog_rules: tuple[CatalogRule, ...]
    patterns: dict[str, Pattern]
    dependents: dict[str, frozenset[str]]
    forge: ForgeCatalog | None = None  # bank/forge.yaml: what each forge release covers


def option_labels(bank: Bank) -> dict[str, dict[Any, str]]:
    """Question id -> option value -> label, for rendering customer-facing text."""
    return {q.id: {o.value: o.label for o in q.options} for q in bank.questions if q.options}


def _load_yaml(path: Path) -> dict:
    try:
        data = yaml.safe_load(path.read_text()) or {}
    except FileNotFoundError as e:
        raise BankError(f"{path.name}: -: file not found") from e
    except yaml.YAMLError as e:
        raise BankError(f"{path.name}: -: invalid YAML: {e}") from e
    if not isinstance(data, dict):
        raise BankError(f"{path.name}: -: top level must be a mapping")
    return data


def _items(file: str, raw: dict, key: str) -> list[dict]:
    """The list of mappings under ``key``; ids in errors fall back to the item index."""
    items = raw.get(key) or []
    if not isinstance(items, list):
        raise BankError(f"{file}: -: {key!r} must be a list")
    for i, item in enumerate(items):
        if not isinstance(item, dict):
            raise BankError(f"{file}: #{i + 1}: each entry under {key!r} must be a mapping")
    return items


def _need(file: str, id_: str, raw: dict, key: str) -> Any:
    if raw.get(key) is None:
        raise BankError(f"{file}: {id_}: missing {key!r}")
    return raw[key]


def _seq(file: str, id_: str, raw: dict, key: str) -> list:
    v = raw.get(key)
    if v is None:
        return []
    if not isinstance(v, list):
        raise BankError(f"{file}: {id_}: {key!r} must be a list")
    return v


def _compile(file: str, id_: str, expr: Any) -> Rule:
    if not isinstance(expr, str):
        raise BankError(f"{file}: {id_}: 'when' must be a string expression, got {expr!r}")
    try:
        return compile_rule(expr)
    except RuleError as e:
        raise BankError(f"{file}: {id_}: {e}") from e


def _check_rule(file: str, id_: str, rule: Rule, known: set[str]) -> None:
    for ref in sorted(rule.refs):
        if ref not in known:
            raise BankError(f"{file}: {id_}: unknown question id {ref!r} in rule")
    for fn in sorted(rule.fns):
        if fn not in REGISTRY:
            raise BankError(f"{file}: {id_}: unknown function {fn!r} in rule")


def _strings(v: Any):
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for x in v.values():
            yield from _strings(x)
    elif isinstance(v, list):
        for x in v:
            yield from _strings(x)


def _check_templates(file: str, id_: str, value: Any, known: set[str]) -> None:
    """Every ``{ref}`` in the strings of ``value`` must name a question, a registered function, or a test."""
    for text in _strings(value):
        for segs in template_refs(text):
            ref = ".".join(segs)
            if segs[0] == "fn":
                if len(segs) != 2 or segs[1] not in REGISTRY:
                    raise BankError(f"{file}: {id_}: unknown function {ref!r} in template")
            elif segs[0] != "test" and ".".join(segs[:2]) not in known:
                raise BankError(f"{file}: {id_}: unknown question id {'.'.join(segs[:2])!r} in template")


def _unique(file: str, ids: list[str], what: str) -> None:
    seen: set[str] = set()
    for i in ids:
        if i in seen:
            raise BankError(f"{file}: {i}: duplicate {what}")
        seen.add(i)


def _check_add(f: str, id_: str, a: Any, patterns: dict) -> None:
    if not isinstance(a, dict):
        raise BankError(f"{f}: {id_}: each 'adds' entry must be a mapping")
    if len(a.keys() & set(_ADD_KINDS)) != 1:
        raise BankError(f"{f}: {id_}: each 'adds' entry needs exactly one of {', '.join(_ADD_KINDS)}")
    if "pattern" in a:
        if a["pattern"] not in patterns:
            raise BankError(f"{f}: {id_}: unknown pattern {a['pattern']!r}")
        if a.get("stage") not in STAGES:
            raise BankError(f"{f}: {id_}: pattern needs a stage, one of {', '.join(STAGES)}; got {a.get('stage')!r}")
    elif "option" in a:
        o = a["option"]
        if not isinstance(o, dict):
            raise BankError(f"{f}: {id_}: option must be a mapping with stage, key, value")
        if o.get("stage") not in STAGES:
            raise BankError(f"{f}: {id_}: option needs a stage, one of {', '.join(STAGES)}; got {o.get('stage')!r}")
        for k in ("key", "value"):
            if k not in o:
                raise BankError(f"{f}: {id_}: option is missing {k!r}")
    elif "gap" in a:
        g = a["gap"]
        if not isinstance(g, dict):
            raise BankError(f"{f}: {id_}: gap must be a mapping")
        if g.get("kind") not in GAP_KINDS:
            raise BankError(f"{f}: {id_}: gap kind must be one of {', '.join(GAP_KINDS)}; got {g.get('kind')!r}")


def _option(f: str, id_: str, o: Any) -> Option:
    if not isinstance(o, dict):
        raise BankError(f"{f}: {id_}: each option must be a mapping")
    return Option(_need(f, id_, o, "value"), o.get("label", str(o["value"])))


def _build_question(raw: dict, index: int) -> Question:
    f, id_ = "questions.yaml", raw.get("id") or f"#{index + 1}"
    _need(f, id_, raw, "id")
    layer = raw.get("layer")
    if layer not in LAYERS:
        raise BankError(f"{f}: {id_}: unknown layer {layer!r}")
    prefix = PREFIX[layer]
    if not str(id_).startswith(prefix + "."):
        raise BankError(f"{f}: {id_}: id must start with {prefix + '.'!r} for layer {layer!r}")
    typ = raw.get("type")
    if typ not in TYPES:
        raise BankError(f"{f}: {id_}: unknown type {typ!r}")
    options = tuple(_option(f, id_, o) for o in _seq(f, id_, raw, "options"))
    units = tuple(_seq(f, id_, raw, "units"))
    fields = raw.get("fields") or {}
    if not isinstance(fields, dict):
        raise BankError(f"{f}: {id_}: 'fields' must be a mapping")
    if typ in ("enum", "multi_enum") and not options:
        raise BankError(f"{f}: {id_}: {typ} needs options")
    if typ == "quantity" and not units:
        raise BankError(f"{f}: {id_}: quantity needs units")
    if typ in ("object", "records") and not fields:
        raise BankError(f"{f}: {id_}: {typ} needs fields")
    values_from = raw.get("values_from")
    if values_from is not None and typ != "list":
        raise BankError(f"{f}: {id_}: values_from is only for list questions")
    source = raw.get("source", "ask")
    if source not in SOURCES:
        raise BankError(f"{f}: {id_}: unknown source {source!r}")
    name = str(id_)[len(prefix) + 1:]
    when = raw.get("when")
    return Question(
        id=id_, layer=layer, ask=raw.get("ask", ""), why=raw.get("why", ""), type=typ,
        options=options, units=units, fields=fields, nullable=bool(raw.get("nullable", False)),
        default=raw.get("default"), required_known=bool(raw.get("required_known", False)),
        source=source, provenance=bool(raw.get("provenance", False)),
        spec_field=raw.get("spec_field") or f"{SECTION[prefix]}.{name}",
        when=_compile(f, id_, when) if when is not None else None,
        values_from=values_from, allow_empty=bool(raw.get("allow_empty", False)))


def _dependents(questions: tuple[Question, ...]) -> dict[str, frozenset[str]]:
    ids = {q.id for q in questions}
    direct: dict[str, set[str]] = {q.id: set() for q in questions}
    for q in questions:
        if q.when is None and not q.values_from:
            continue
        sources = set(q.when.refs) if q.when is not None else set()
        for fn in (q.when.fns if q.when is not None else ()):
            sources |= set(REGISTRY[fn].reads)
        if q.values_from:
            sources.add(q.values_from.rsplit(".", 1)[0])
        for s in sources & ids:
            if s != q.id:
                direct[s].add(q.id)
    out: dict[str, frozenset[str]] = {}
    for qid in direct:
        seen: set[str] = set()
        stack = list(direct[qid])
        while stack:
            n = stack.pop()
            if n not in seen:
                seen.add(n)
                stack.extend(direct[n])
        seen.discard(qid)
        out[qid] = frozenset(seen)
    return out


def _records(f: str, id_: str, r: dict) -> dict:
    rec = r.get("records") or {}
    if not isinstance(rec, dict):
        raise BankError(f"{f}: {id_}: 'records' must be a mapping")
    return dict(rec)


def _load_conflicts(raws: list[dict], known: set[str]) -> tuple[Conflict, ...]:
    f, out = "conflicts.yaml", []
    _unique(f, [r["id"] for r in raws if r.get("id")], "conflict id")
    for i, raw in enumerate(raws):
        id_ = raw.get("id") or f"#{i + 1}"
        _need(f, id_, raw, "id")
        when = _compile(f, id_, _need(f, id_, raw, "when"))
        _check_rule(f, id_, when, known)
        check = raw.get("check")
        if check and check not in REGISTRY:
            raise BankError(f"{f}: {id_}: unknown check function {check!r}")
        involves = tuple(_seq(f, id_, raw, "involves"))
        for qid in involves:
            if qid not in known:
                raise BankError(f"{f}: {id_}: unknown question id {qid!r} in involves")
        res = []
        for r in _seq(f, id_, raw, "resolutions"):
            if not isinstance(r, dict):
                raise BankError(f"{f}: {id_}: each resolution must be a mapping")
            rev = r.get("revises")
            if rev and rev not in known:
                raise BankError(f"{f}: {id_}: unknown question id {rev!r} in revises")
            _check_templates(f, id_, r.get("records"), known)
            res.append(Resolution(_need(f, id_, r, "value"), r.get("label", str(r["value"])), rev, _records(f, id_, r)))
        _check_templates(f, id_, raw.get("message", ""), known)
        out.append(Conflict(id_, involves, when, check, raw.get("message", ""),
                            bool(raw.get("tradeoff", False)), tuple(res)))
    return tuple(out)


def _load_catalog(raw: dict, known: set[str]) -> tuple[tuple[CatalogRule, ...], dict[str, Pattern]]:
    f = "catalog.yaml"
    patterns: dict[str, Pattern] = {}
    raw_patterns, raw_rules = _items(f, raw, "patterns"), _items(f, raw, "rules")
    _unique(f, [p["name"] for p in raw_patterns if p.get("name")], "pattern name")
    _unique(f, [r["id"] for r in raw_rules if r.get("id")], "rule id")
    for i, p in enumerate(raw_patterns):
        pid = p.get("name") or f"#{i + 1}"
        _need(f, pid, p, "name")
        if p.get("availability") not in AVAILABILITY:
            raise BankError(f"{f}: {pid}: unknown availability {p.get('availability')!r}")
        patterns[p["name"]] = Pattern(p["name"], p["availability"])
    rules = []
    for i, r in enumerate(raw_rules):
        id_ = r.get("id") or f"#{i + 1}"
        _need(f, id_, r, "id")
        when = _compile(f, id_, _need(f, id_, r, "when"))
        _check_rule(f, id_, when, known)
        adds = r.get("adds")
        if not adds:
            raise BankError(f"{f}: {id_}: missing 'adds'")
        for a in adds if isinstance(adds, list) else [adds]:
            _check_add(f, id_, a, patterns)
        _check_templates(f, id_, [r.get("reason", ""), adds], known)
        rules.append(CatalogRule(id_, when, adds, r.get("reason", "")))
    return tuple(rules), patterns


def load_bank(bank_dir: Path) -> Bank:
    bank_dir = Path(bank_dir)
    raw = _load_yaml(bank_dir / "questions.yaml")
    questions = [_build_question(r, i) for i, r in enumerate(_items("questions.yaml", raw, "questions"))]
    by_id: dict[str, Question] = {}
    for q in questions:
        if q.id in by_id:
            raise BankError(f"questions.yaml: {q.id}: duplicate id")
        by_id[q.id] = q
    position = {q.id: i for i, q in enumerate(questions)}
    for i, q in enumerate(questions):
        if q.values_from:
            src, _, fld = q.values_from.rpartition(".")
            if src not in by_id or position[src] >= i:
                raise BankError(f"questions.yaml: {q.id}: values_from {q.values_from!r} must name an earlier question")
            if by_id[src].type != "records":
                raise BankError(f"questions.yaml: {q.id}: values_from {src!r} is not a records question")
            if fld not in by_id[src].fields:
                raise BankError(f"questions.yaml: {q.id}: values_from {src!r} has no field {fld!r}")
        if q.when is None:
            continue
        _check_rule("questions.yaml", q.id, q.when, set(by_id))
        for ref in sorted(q.when.refs):
            if position[ref] >= i:
                raise BankError(f"questions.yaml: {q.id}: when references {ref!r}, which is not earlier in the bank")
    known = set(by_id)
    conflicts: tuple[Conflict, ...] = ()
    rules: tuple[CatalogRule, ...] = ()
    patterns: dict[str, Pattern] = {}
    if (bank_dir / "conflicts.yaml").exists():
        conflicts = _load_conflicts(_items("conflicts.yaml", _load_yaml(bank_dir / "conflicts.yaml"), "conflicts"), known)
    if (bank_dir / "catalog.yaml").exists():
        rules, patterns = _load_catalog(_load_yaml(bank_dir / "catalog.yaml"), known)
    forge = None
    if (bank_dir / "forge.yaml").exists():
        try:
            forge = load_forge(bank_dir / "forge.yaml")
        except ForgeError as e:
            raise BankError(f"forge.yaml: {e}") from None
        for rel in forge.releases.values():
            for s in rel.skills.values():
                for p in sorted(s.covers - set(patterns)):
                    raise BankError(f"forge.yaml: {rel.tag}: {s.name}: covers unknown pattern {p!r}")
    qs = tuple(questions)
    return Bank(str(raw.get("version", "")), qs, by_id, conflicts, rules, patterns, _dependents(qs), forge)
