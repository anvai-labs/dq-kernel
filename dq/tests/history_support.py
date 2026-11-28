# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Prepared runs and histories for the policy and the history tests (SPEC-020).

A policy is measured against histories made by hand: what it reads is the
port, and what fills the port is ``test_history.py``'s to check.
"""

from dq.engine.checkspec import build_result
from dq.history import EarlierRun, HistoryStore, OutcomeRecord

SECOND = 1_000
MINUTE = 60 * SECOND
HOUR = 60 * MINUTE
DAY = 24 * HOUR
#: The present run's key, which is also its time.
NOW = 100 * DAY
#: Where the portable engine writes the number a ``hasSize`` check measured.
ROWS = "observed.numerator"


def an_outcome(check, success, **details):
    """Return one outcome of a rule, at the ``error`` level."""
    return build_result(check, success, details, criticality="error")


def rows(count, success=True):
    """Return the outcome of a size check that measured ``count`` rows."""
    return an_outcome("rows", success, observed={"numerator": count})


def a_run(key, passed=True, **outcomes) -> EarlierRun:
    """Return one earlier run. An outcome is ``(success, details)``, a plain
    success, or a number of rows."""
    held = {}
    for check, outcome in outcomes.items():
        if isinstance(outcome, tuple):
            success, details = outcome
        elif isinstance(outcome, bool):  # before the numbers: a bool is an int
            success, details = outcome, {}
        else:
            success, details = True, {"observed": {"numerator": outcome}}
        held[check] = OutcomeRecord(check, success, details)
    return EarlierRun(key, passed, "any", held)


class History(HistoryStore):
    """A prepared history: the runs given."""

    def __init__(self, *runs):
        self.runs = tuple(sorted(runs, key=lambda run: run.run_key, reverse=True))

    def earlier_runs(self, *, before, limit):
        return tuple(run for run in self.runs if run.run_key < before)[:limit]
