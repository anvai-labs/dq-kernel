# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contracts the test suite holds itself to.

A Spark session is alive through most of the suite, and its threads are in
the process of every test, the pure ones included. py4j's finalizer thread
sleeps on ``time.sleep`` whenever its queue is empty. So a test that
patches a function of the ``time`` module patches it for that thread too.

One did. The link check's tests patched ``time.sleep`` to record the wait
instead of spending it. When the finalizer's sleep ended inside the few
milliseconds the patch was in place, the patch answered at once, the
thread called it again and again, and each call added to the list the
test was about to compare. The comparison failed; and on CI, where pytest
truncates no explanation, the whole run then spent its ten minutes
formatting a list that was still growing (SPEC-009). The check takes what
waits as an argument now, and this file holds the suite to that.
"""

import ast
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent

#: The clock, as a test may spell it: the module's, or another module's.
CLOCK = ("time.sleep", ".time.sleep")

#: How a test rewrites a name: pytest's, the mock library's, Python's own.
PATCHERS = ("setattr", "patch", "patch.object")


def dotted(node):
    """Return ``a.b.c`` for a name or a chain of attributes, else ``None``."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        owner = dotted(node.value)
        return f"{owner}.{node.attr}" if owner else None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def is_patcher(name):
    """Return whether ``name`` is a call that rewrites a name, by its own name."""
    return any(name == each or name.endswith("." + each) for each in PATCHERS)


def patches_in(tree):
    """Yield every name a statement of ``tree`` rewrites, with its line."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = dotted(node.func) or ""
            if not is_patcher(name) or not node.args:
                continue
            given_as_text = isinstance(node.args[0], ast.Constant)
            target = dotted(node.args[0])
            if target is None:
                continue
            if not given_as_text and len(node.args) > 1:
                # An object and the name of its attribute: two arguments.
                attribute = dotted(node.args[1])
                if attribute is not None:
                    target = f"{target}.{attribute}"
            yield node.lineno, target
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                name = dotted(target)
                if name is not None:
                    yield node.lineno, name


def clock_patches_in(source):
    """Return ``(line, name)`` for every place ``source`` rewrites the clock."""
    found = []
    for line, name in patches_in(ast.parse(source)):
        if name == CLOCK[0] or name.endswith(CLOCK[1]):
            found.append((line, name))
    return found


@pytest.mark.parametrize(
    "source",
    [
        'monkeypatch.setattr(check.time, "sleep", waits.append)',
        'monkeypatch.setattr(time, "sleep", waits.append)',
        'monkeypatch.setattr("time.sleep", waits.append)',
        'patch("time.sleep")',
        'mock.patch.object(time, "sleep", waits.append)',
        "time.sleep = waits.append",
        'monkeypatch.setattr("check.time.sleep", waits.append)',
    ],
)
def test_the_clock_is_recognized_however_a_test_patches_it(source):
    ((line, name),) = clock_patches_in(source)
    assert line == 1 and (name == CLOCK[0] or name.endswith(CLOCK[1]))


@pytest.mark.parametrize(
    "source",
    [
        'monkeypatch.setattr(check, "sleep", waits.append)',  # the check's own name
        'monkeypatch.setattr(check, "run", run)',
        'monkeypatch.setattr(check.time, "monotonic", clock)',
        'monkeypatch.setattr("dq.streaming.sink_from_config", lambda **_: sink)',
        'monkeypatch.setattr("dq.streaming.time", clock)',  # a module of its own
        "del time.sleep",
    ],
)
def test_a_name_that_is_not_the_clock_is_left_alone(source):
    assert clock_patches_in(source) == []


@pytest.mark.parametrize("path", sorted(TESTS.rglob("*.py")), ids=lambda p: p.name)
def test_no_test_patches_the_clock(path):
    found = clock_patches_in(path.read_text(encoding="utf-8"))
    assert found == [], f"{path.name} rewrites the clock at line {found[0][0]}"
