"""Bounded scalar formulas over the latest values of explicit causal dependencies."""

from dataclasses import dataclass
from decimal import Decimal
import re

from .indicators import _window

FIELDS = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}(?:\.[A-Za-z][a-zA-Z0-9_]{0,63})?")
NUMBER = re.compile(r"-?(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,16})?")
ARITY = {
    "abs": 1,
    "neg": 1,
    "sqrt": 1,
    "log": 1,
    "add": 2,
    "sub": 2,
    "mul": 2,
    "div": 2,
    "min": 2,
    "max": 2,
    "gt": 2,
    "ge": 2,
    "lt": 2,
    "le": 2,
    "eq": 2,
    "where": 3,
    "clip": 3,
}


def _binary(op, x, y):
    if op == "add":
        return x + y
    if op == "sub":
        return x - y
    if op == "mul":
        return x * y
    if op == "div":
        if not y:
            raise ValueError("zero divisor in formula; guard explicitly with where")
        return x / y
    if op == "min":
        return min(x, y)
    if op == "max":
        return max(x, y)
    if op == "gt":
        return Decimal(x > y)
    if op == "ge":
        return Decimal(x >= y)
    if op == "lt":
        return Decimal(x < y)
    if op == "le":
        return Decimal(x <= y)
    if op == "eq":
        return Decimal(x == y)
    raise ValueError("unknown binary operation")


def _compute(tree, history):
    if isinstance(tree, str):
        return Decimal(tree) if NUMBER.fullmatch(tree) else _window(history, tree)[-1]
    op = tree[0]
    x = _compute(tree[1], history)
    if op == "where":
        return _compute(tree[2] if x else tree[3], history)
    if op == "abs":
        return abs(x)
    if op == "neg":
        return -x
    if op in ("sqrt", "log"):
        if x < 0 or (op == "log" and x == 0):
            raise ValueError("invalid log or square root argument")
        return x.sqrt() if op == "sqrt" else x.ln()
    y = _compute(tree[2], history)
    if op == "clip":
        top = _compute(tree[3], history)
        if y > top:
            raise ValueError("inverted clipping range")
        return min(max(x, y), top)
    return _binary(op, x, y)


def _copy(tree):
    if isinstance(tree, str):
        return tree
    return [tree[0], *[_copy(t) for t in tree[1:]]]


@dataclass(frozen=True, slots=True, init=False)
class Expression:
    tree: tuple | str
    inputs: tuple[str, ...]
    unit: str
    lookback = 1

    def __init__(self, tree, unit):
        if not isinstance(unit, str) or not re.fullmatch(
            r"[a-z][a-z0-9_-]{0,31}", unit
        ):
            raise ValueError("expected a short unit identifier")
        names = []
        count = 0

        def validate(node, depth):
            nonlocal count
            count += 1
            if count > 256 or depth > 16:
                raise ValueError("formula size or depth exceeded")
            if type(node) in (tuple, list):
                if (
                    not node
                    or type(node[0]) is not str
                    or ARITY.get(node[0]) != len(node) - 1
                ):
                    raise ValueError("unknown formula operation or arity")
                return (node[0], *(validate(child, depth + 1) for child in node[1:]))
            if type(node) is int:
                node = str(node)
            if type(node) is Decimal:
                if not node.is_finite() or abs(node.adjusted()) > 18:
                    raise ValueError("invalid decimal constant")
                node = format(node, "f")
            if not isinstance(node, str):
                raise ValueError("expected a dependency or an exact decimal constant")
            if NUMBER.fullmatch(node):
                return node
            if not FIELDS.fullmatch(node) or node.isdigit():
                raise ValueError("invalid formula dependency")
            if node not in names:
                names.append(node)
            return node

        tree = validate(tree, 1)
        if not 1 <= len(names) <= 64:
            raise ValueError("formula needs 1–64 distinct dependencies")
        object.__setattr__(self, "tree", tree)
        object.__setattr__(self, "inputs", tuple(names))
        object.__setattr__(self, "unit", unit)

    def recipe(self):
        return dict(
            schema="expression.v1",
            tree=_copy(self.tree),
            inputs=list(self.inputs),
            unit=self.unit,
        )

    def __call__(self, history):
        return _compute(self.tree, history)


def formula(tree):
    if isinstance(tree, str):
        return tree
    return tree[0] + "(" + ", ".join(formula(v) for v in tree[1:]) + ")"
