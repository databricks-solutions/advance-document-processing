"""Safe, deterministic rule evaluator for the intake question bank.

Rules are a tiny allowlisted subset of Python expressions, parsed once with ``ast``
and evaluated by recursion over the tree (never ``eval``). See ``compile_rule``.
"""
from __future__ import annotations

import ast
import re
from typing import Any, Callable, Mapping


class _Unknown:
    """Sentinel for a question that has not been answered."""

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "unknown"

    def __bool__(self) -> bool:
        return False


UNKNOWN = _Unknown()


class RuleError(ValueError):
    """A rule uses syntax or names outside the allowlist."""


_LITERALS = {"true": True, "false": False, "none": None, "unknown": UNKNOWN,
             "True": True, "False": False, "None": None}
_CMP_OPS = (ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.In, ast.NotIn)


def _chain(node: ast.AST) -> list[str] | None:
    """Flatten Name/Attribute nodes to dotted segments, or None if not a pure chain."""
    segs: list[str] = []
    while isinstance(node, ast.Attribute):
        segs.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    segs.append(node.id)
    return segs[::-1]


def _resolve(segs: list[str], env: Mapping[str, Any], functions: Mapping[str, Callable[[], Any]]) -> Any:
    head = segs[0]
    if head == "fn":
        return functions[segs[1]]()
    if head == "test":
        cur: Any = env.get("test")
        rest = segs[1:]
    else:
        cur = env.get(".".join(segs[:2]))
        rest = segs[2:]
    for seg in rest:
        if cur is UNKNOWN:
            return UNKNOWN
        cur = cur.get(seg) if isinstance(cur, Mapping) else None
    return cur


def _is_unknown_literal(node: ast.AST) -> bool:
    return isinstance(node, ast.Name) and node.id == "unknown"


def _compare(op: ast.cmpop, left: Any, right: Any) -> bool:
    if isinstance(op, (ast.In, ast.NotIn)):
        if left is UNKNOWN or right is UNKNOWN or right is None:
            return False
        try:
            found = left in right
        except TypeError:
            return False
        return found if isinstance(op, ast.In) else not found
    if left is UNKNOWN or right is UNKNOWN:
        return False
    try:
        if isinstance(op, ast.Eq):
            return left == right
        if isinstance(op, ast.NotEq):
            return left != right
        if isinstance(op, ast.Lt):
            return left < right
        if isinstance(op, ast.LtE):
            return left <= right
        if isinstance(op, ast.Gt):
            return left > right
        return left >= right
    except TypeError:
        return False


class Rule:
    def __init__(self, expr: str, tree: ast.Expression, refs: frozenset[str], fns: frozenset[str]):
        self.expr = expr
        self._tree = tree
        self.refs = refs
        self.fns = fns

    def evaluate(self, env: Mapping[str, Any], functions: Mapping[str, Callable[[], Any]]) -> Any:
        return self._eval(self._tree.body, env, functions)

    def _eval(self, node: ast.AST, env, fns) -> Any:
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, (ast.Name, ast.Attribute)):
            segs = _chain(node)
            if len(segs) == 1:
                return _LITERALS[segs[0]]
            return _resolve(segs, env, fns)
        if isinstance(node, (ast.List, ast.Tuple)):
            return [self._eval(e, env, fns) for e in node.elts]
        if isinstance(node, ast.UnaryOp):
            val = self._eval(node.operand, env, fns)
            if isinstance(node.op, ast.Not):
                return False if val is UNKNOWN else not val
            try:
                return -val
            except TypeError:
                return UNKNOWN
        if isinstance(node, ast.BoolOp):
            if isinstance(node.op, ast.And):
                return all(bool(self._eval(v, env, fns)) for v in node.values)
            return any(bool(self._eval(v, env, fns)) for v in node.values)
        if isinstance(node, ast.Compare):
            left_node = node.left
            left = self._eval(left_node, env, fns)
            for op, right_node in zip(node.ops, node.comparators):
                right = self._eval(right_node, env, fns)
                if isinstance(op, (ast.Eq, ast.NotEq)) and (
                        _is_unknown_literal(left_node) or _is_unknown_literal(right_node)):
                    same = (left is UNKNOWN) and (right is UNKNOWN)
                    # x == unknown is True iff x is UNKNOWN (the literal side is UNKNOWN itself)
                    result = same if isinstance(op, ast.Eq) else not same
                else:
                    result = _compare(op, left, right)
                if not result:
                    return False
                left_node, left = right_node, right
            return True
        raise RuleError(f"unsupported node {type(node).__name__}")  # pragma: no cover


def compile_rule(expr: str) -> Rule:
    try:
        tree = ast.parse(expr.strip(), mode="eval")
    except SyntaxError as e:
        raise RuleError(f"syntax error in rule {expr!r}: {e.msg}") from e
    refs: set[str] = set()
    fns: set[str] = set()

    def visit(node: ast.AST) -> None:
        if isinstance(node, ast.Expression):
            visit(node.body)
        elif isinstance(node, ast.BoolOp):
            for v in node.values:
                visit(v)
        elif isinstance(node, ast.UnaryOp):
            if not isinstance(node.op, (ast.Not, ast.USub)):
                raise RuleError(f"operator {type(node.op).__name__} not allowed in {expr!r}")
            visit(node.operand)
        elif isinstance(node, ast.Compare):
            for op in node.ops:
                if not isinstance(op, _CMP_OPS):
                    raise RuleError(f"operator {type(op).__name__} not allowed in {expr!r}")
            visit(node.left)
            for c in node.comparators:
                visit(c)
        elif isinstance(node, (ast.List, ast.Tuple)):
            for e in node.elts:
                visit(e)
        elif isinstance(node, ast.Constant):
            if node.value is not None and not isinstance(node.value, (str, int, float, bool)):
                raise RuleError(f"constant {node.value!r} not allowed in {expr!r}")
        elif isinstance(node, (ast.Name, ast.Attribute)):
            segs = _chain(node)
            if segs is None:
                raise RuleError(f"attribute on a non-name in {expr!r}")
            if any(s.startswith("_") for s in segs):
                raise RuleError(f"names starting with '_' not allowed in {expr!r}")
            if len(segs) == 1:
                if segs[0] not in _LITERALS:
                    raise RuleError(f"bare name {segs[0]!r} in {expr!r}")
            elif segs[0] == "fn":
                if len(segs) != 2:
                    raise RuleError(f"function reference must be fn.<name> in {expr!r}")
                fns.add(segs[1])
            elif segs[0] == "test":
                if len(segs) < 2:
                    raise RuleError(f"test reference must be test.<name> in {expr!r}")
            else:
                refs.add(".".join(segs[:2]))
        else:
            raise RuleError(f"{type(node).__name__} not allowed in {expr!r}")

    visit(tree)
    return Rule(expr, tree, frozenset(refs), frozenset(fns))


_TEMPLATE = re.compile(r"\{([A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)+)\}")


def render_value(text: str, env: Mapping[str, Any], functions: Mapping[str, Callable[[], Any]],
                 labels: Mapping[str, Mapping[Any, str]] | None = None) -> Any:
    """Render a template; a template that renders to a whole number becomes an int (records, options)."""
    out = render_template(text, env, functions, labels)
    return int(out) if "{" in text and _INT_LITERAL.fullmatch(out) else out


_INT_LITERAL = re.compile(r"-?\d+")


def format_value(v: Any, labels: Mapping[Any, str] | None = None) -> str:
    """A rendered value as a person reads it: no Python reprs, quantities with singular units."""
    if v is UNKNOWN:
        return "unknown"
    if v is None:
        return "none"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, (list, tuple)):
        return ", ".join(format_value(x, labels) for x in v)
    if isinstance(v, Mapping):
        if set(v) == {"value", "unit"}:
            unit = str(v["unit"])
            if v["value"] == 1 and unit.endswith("s"):
                unit = unit[:-1]
            return f"{format_value(v['value'])} {unit}"
        return ", ".join(f"{k}={format_value(x)}" for k, x in v.items())
    if labels:
        try:
            return labels.get(v, str(v))
        except TypeError:
            return str(v)
    return str(v)


def template_refs(text: str) -> list[list[str]]:
    """The dotted ``{a.b.c}`` references in a template, split into segments."""
    return [m.group(1).split(".") for m in _TEMPLATE.finditer(text)]


def render_template(text: str, env: Mapping[str, Any], functions: Mapping[str, Callable[[], Any]],
                    labels: Mapping[str, Mapping[Any, str]] | None = None) -> str:
    """Fill ``{ref}`` placeholders. ``labels`` (question id -> option value -> label) is optional and
    only applies to a whole answer (``{src.external_system}``), never to an attribute step or a function."""
    def sub(m: re.Match) -> str:
        segs = m.group(1).split(".")
        val = _resolve(segs, env, functions)
        own = labels.get(".".join(segs)) if labels and len(segs) == 2 and segs[0] not in ("fn", "test") else None
        return format_value(val, own)

    return _TEMPLATE.sub(sub, text)
