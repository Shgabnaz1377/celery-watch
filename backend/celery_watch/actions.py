"""Helpers for task actions (retry needs the original call reconstructed from events)."""

from __future__ import annotations

import ast
from typing import Any


class UnrecoverableArguments(ValueError):
    """The task's arguments cannot be rebuilt from the repr Celery put in the event."""


def _contains_ellipsis(value: Any) -> bool:
    if value is Ellipsis:
        return True
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_contains_ellipsis(v) for v in value)
    if isinstance(value, dict):
        return any(_contains_ellipsis(k) or _contains_ellipsis(v) for k, v in value.items())
    return False


def recover_call(args_repr: str | None, kwargs_repr: str | None) -> tuple[tuple, dict]:
    """Rebuild ``(args, kwargs)`` from the ``args``/``kwargs`` reprs in task events.

    Celery sends a *repr* of the arguments, truncated past ``argsrepr_maxsize``. Only
    Python literals can be recovered safely (via :func:`ast.literal_eval`); anything else
    (custom objects, datetimes, truncated output) raises :class:`UnrecoverableArguments`.
    """
    try:
        args = ast.literal_eval(args_repr) if args_repr else ()
        kwargs = ast.literal_eval(kwargs_repr) if kwargs_repr else {}
    except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError) as exc:
        raise UnrecoverableArguments(f"arguments are not plain literals: {exc}") from exc
    if isinstance(args, list):
        args = tuple(args)
    if not isinstance(args, tuple):
        raise UnrecoverableArguments("positional arguments are not a sequence")
    if not isinstance(kwargs, dict) or not all(isinstance(k, str) for k in kwargs):
        raise UnrecoverableArguments("keyword arguments are not a str-keyed mapping")
    if _contains_ellipsis(args) or _contains_ellipsis(kwargs):
        raise UnrecoverableArguments("arguments were truncated by Celery (contains '...')")
    return args, kwargs
