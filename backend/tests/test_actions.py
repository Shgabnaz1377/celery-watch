import pytest

from celery_watch.actions import UnrecoverableArguments, recover_call


@pytest.mark.parametrize(
    ("args", "kwargs", "expected"),
    [
        ("(1, 'a')", "{'x': [1, 2]}", ((1, "a"), {"x": [1, 2]})),
        ("[1, 2]", "{}", ((1, 2), {})),
        ("()", None, ((), {})),
        (None, None, ((), {})),
        ("(None, True, 1.5, {'k': (1,)})", "{}", ((None, True, 1.5, {"k": (1,)}), {})),
    ],
)
def test_recovers_literal_arguments(args, kwargs, expected):
    assert recover_call(args, kwargs) == expected


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        ("(datetime.datetime(2024, 1, 1),)", "{}"),  # not a literal
        ("(1, 2, ...)", "{}"),  # Celery truncation marker
        ("('abcdef...", "{}"),  # truncated mid-string
        ("{'a': 1}", "{}"),  # args must be a sequence
        ("()", "[1]"),  # kwargs must be a mapping
        ("()", "{1: 2}"),  # kwargs keys must be strings
        ("()", "{'x': [1, ...]}"),
    ],
)
def test_rejects_unrecoverable_arguments(args, kwargs):
    with pytest.raises(UnrecoverableArguments):
        recover_call(args, kwargs)
