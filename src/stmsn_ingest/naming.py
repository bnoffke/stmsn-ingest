"""Reimplementation of dlt's snake_case naming convention (no dlt dependency).

Parity with dlt.common.normalizers.naming.snake_case.NamingConvention is pinned
by tests/fixtures/naming_parity.json, generated from dlt itself before
stmsn-dlt was retired. Rules:

- Trim surrounding whitespace.
- Replace ``+ - * @ |`` with ``x _ x a l``.
- Every other non-alphanumeric run becomes ``_``.
- Break camel/Pascal case boundaries, then lowercase.
- Prefix ``_`` if the result starts with a digit.
- Trailing ``_`` become ``x``; runs of ``_`` collapse to one.
"""

import re

_TR_REDUCE_ALPHABET = str.maketrans("+-*@|", "x_xal")
_RE_NON_ALPHANUMERIC = re.compile(r"[^a-zA-Z\d_]+")
_RE_UNDERSCORES = re.compile("__+")
_RE_LEADING_DIGITS = re.compile(r"^\d+")
_SNAKE_CASE_BREAK_1 = re.compile("([^_])([A-Z][a-z]+)")
_SNAKE_CASE_BREAK_2 = re.compile("([a-z0-9])([A-Z])")


def normalize_identifier(identifier: str) -> str:
    if identifier is None:
        raise ValueError("`identifier` is None")
    identifier = identifier.strip()
    if not identifier:
        raise ValueError(identifier)

    identifier = identifier.translate(_TR_REDUCE_ALPHABET)
    identifier = _RE_NON_ALPHANUMERIC.sub("_", identifier)

    identifier = _SNAKE_CASE_BREAK_1.sub(r"\1_\2", identifier)
    identifier = _SNAKE_CASE_BREAK_2.sub(r"\1_\2", identifier).lower()

    if _RE_LEADING_DIGITS.match(identifier):
        identifier = "_" + identifier

    stripped = identifier.rstrip("_")
    identifier = stripped + "x" * (len(identifier) - len(stripped))

    return _RE_UNDERSCORES.sub("_", identifier)
