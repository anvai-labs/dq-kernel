# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""What a policy may know about the runs before it (SPEC-020).

A history is read, never written. It is what earlier runs left in a sink
that keeps a run's record (:meth:`dq.sinks.OutcomeSink.keep`): each run's
outcomes in the kernel's one shape, and the gate's decision. This module
turns those rows into what a policy asks for -- the earlier runs of a
dataset, the previous outcome of a check, a series of numbers a check
carried -- and nothing else: a run never reads itself.

Nothing here needs an extra, and nothing here imports a DataFrame library
or a database.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Iterator, Mapping, Optional, Tuple, Union

from dq.exceptions import ConfigurationError
from dq.sinks import GATE_RECORD, OUTCOMES_RECORD, OutcomeSink

#: How many earlier runs are read at once while looking for one.
PAGE = 64

Number = Union[int, float]


@dataclass(frozen=True)
class OutcomeRecord:
    """What one check answered in an earlier run.

    Attributes:
        check: The check's label.
        success: Whether it passed.
        details: What it reported, as the report of that run held it.
    """

    check: str
    success: bool
    details: Mapping[str, Any]


@dataclass(frozen=True)
class EarlierRun:
    """One earlier run as a policy sees it.

    Attributes:
        run_key: The run's key, which is also when it started, in
            milliseconds.
        passed: Whether its gate opened; ``None`` where the run left no
            decision.
        policy: The gate policy it was judged under.
        outcomes: Its outcomes by label.
    """

    run_key: int
    passed: Optional[bool]
    policy: Optional[str]
    outcomes: Mapping[str, OutcomeRecord]


def number_at(details: Mapping[str, Any], path: str) -> Optional[Number]:
    """Return the number an outcome's ``details`` hold at ``path``.

    Args:
        details: An outcome's ``details``.
        path: Keys joined by dots, each one a step into the document.

    Returns:
        The number there, or ``None`` where the path stops short of one, or
        where what it reaches is not a number. A boolean is not one.
    """
    held: Any = details
    for step in path.split("."):
        if not isinstance(held, Mapping) or step not in held:
            return None
        held = held[step]
    if isinstance(held, bool) or not isinstance(held, (int, float)):
        return None
    return held


def _run_of(run_key: int, rows) -> EarlierRun:
    """Return one earlier run from the rows its record holds."""
    outcomes = {}
    passed = policy = None
    for row in rows:
        if "check" in row:
            label = row["check"]
            outcomes[label] = OutcomeRecord(
                label, bool(row.get("success")), row.get("details", None) or {}
            )
        else:
            passed, policy = row.get("passed", None), row.get("policy", None)
    return EarlierRun(run_key, passed, policy, outcomes)


class HistoryStore(ABC):
    """What a policy may read about the runs before the one it is judging."""

    @abstractmethod
    def earlier_runs(self, *, before: int, limit: int) -> Tuple[EarlierRun, ...]:
        """Return up to ``limit`` runs with a key below ``before``, newest first.

        Args:
            before: The present run's key: a run never reads itself.
            limit: The most runs to return.

        Returns:
            The runs, newest first; empty where there are none.
        """

    def _walk(self, before: int) -> Iterator[EarlierRun]:
        """Yield every earlier run, newest first, a page at a time."""
        while True:
            runs = self.earlier_runs(before=before, limit=PAGE)
            yield from runs
            if len(runs) < PAGE:
                return
            before = runs[-1].run_key

    def latest_passing(self, *, before: int) -> Optional[EarlierRun]:
        """Return the latest earlier run whose gate passed, if there is one.

        Args:
            before: The present run's key.
        """
        for run in self._walk(before):
            if run.passed is True:
                return run
        return None

    def runs_carrying(
        self, check: str, *, before: int, limit: int
    ) -> Tuple[EarlierRun, ...]:
        """Return up to ``limit`` earlier runs that carry ``check``, newest first.

        Args:
            check: The check's label.
            before: The present run's key.
            limit: The most runs to return.
        """
        found = []
        for run in self._walk(before):
            if check in run.outcomes:
                found.append(run)
                if len(found) == limit:
                    break
        return tuple(found)

    def previous_outcome(
        self, check: str, *, before: int
    ) -> Optional[Tuple[EarlierRun, OutcomeRecord]]:
        """Return the latest earlier run that carries ``check``, and what it answered.

        Args:
            check: The check's label.
            before: The present run's key.

        Returns:
            The run and the outcome, or ``None`` where no earlier run
            carried the check.
        """
        carrying = self.runs_carrying(check, before=before, limit=1)
        if not carrying:
            return None
        return carrying[0], carrying[0].outcomes[check]

    def _values(
        self, check: str, metric: str, before: int
    ) -> Iterator[Tuple[EarlierRun, Number]]:
        """Yield ``(run, number)`` while the check carried the number, newest first.

        A run that did not carry the check is passed over. The series ends
        at a run that carried the check and no such number: what follows a
        gap is not a series.
        """
        for run in self._walk(before):
            record = run.outcomes.get(check, None)
            if record is None:
                continue
            value = number_at(record.details, metric)
            if value is None:
                return
            yield run, value

    def values(
        self, check: str, metric: str, *, before: int, limit: int
    ) -> Tuple[Tuple[EarlierRun, Number], ...]:
        """Return the last ``limit`` runs that carried a number for ``check``, newest first.

        Args:
            check: The check's label.
            metric: The path to the number, in the outcome's ``details``.
            before: The present run's key.
            limit: The most to return.

        Returns:
            ``(run, number)`` pairs, newest first; empty where no earlier
            run carried one.
        """
        found = []
        for run, value in self._values(check, metric, before):
            found.append((run, value))
            if len(found) == limit:
                break
        return tuple(found)

    def series(
        self, check: str, metric: str, *, before: int, limit: int
    ) -> Tuple[Number, ...]:
        """Return the last numbers ``check`` carried at ``metric``, newest first.

        See :meth:`values`, which also says which run carried each.
        """
        return tuple(
            value
            for _run, value in self.values(check, metric, before=before, limit=limit)
        )


class SinkHistory(HistoryStore):
    """A history read from a sink that keeps a run's record.

    The durable SQL sink and the in-memory sink both keep one, so both give
    a history: a test runs a few runs into an :class:`dq.sinks.InMemorySink`
    and reads them back the same way a deployment reads PostgreSQL.
    """

    def __init__(self, sink: OutcomeSink):
        if not getattr(sink, "keeps_a_run_record", lambda: False)():
            raise ConfigurationError(
                f"{type(sink).__name__} keeps no run record, so it holds no "
                "history: a policy reads the runs before it"
            )
        self._sink = sink

    def earlier_runs(self, *, before: int, limit: int) -> Tuple[EarlierRun, ...]:
        found = {}
        for kind in (OUTCOMES_RECORD, GATE_RECORD):
            for run_key, row in self._sink.kept(kind, before=before, limit=limit):
                found.setdefault(run_key, []).append(row)
        return tuple(
            _run_of(run_key, found[run_key])
            for run_key in sorted(found, reverse=True)[:limit]
        )


def history_for(sink: Optional[OutcomeSink]) -> Optional[HistoryStore]:
    """Return the history ``sink`` can give, or ``None`` where it keeps no record.

    Args:
        sink: The repository a run persists to, or ``None`` where none is
            configured.
    """
    # Asked, not assumed: a sink written before records existed keeps none.
    keeps = getattr(sink, "keeps_a_run_record", None)
    if sink is None or keeps is None or not keeps():
        return None
    return SinkHistory(sink)


__all__ = [
    "EarlierRun",
    "HistoryStore",
    "Number",
    "OutcomeRecord",
    "SinkHistory",
    "history_for",
    "number_at",
]
