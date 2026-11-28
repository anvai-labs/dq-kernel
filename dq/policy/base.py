# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The policy port, and how a run's policies are judged (SPEC-020).

A policy reads what a run found and what the runs before it left, and
returns outcomes. It changes no rule and no kernel plan: it is a consumer
of evidence (ADR-007). The run core judges the pack's policies after the
rules and before the gate, so what they return is ordinary evidence -- in
the report, in the sink and in the gate like any other check.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar, Mapping, Optional, Sequence, Tuple

from dq.engine.checkspec import build_result
from dq.exceptions import ConfigurationError
from dq.history import HistoryStore, Number, number_at

#: What a policy may be. A failed ``error`` policy blocks under every gate
#: policy but ``never``; a failed ``warn`` policy under ``any``.
LEVELS = ("warn", "error")

#: What is said where a pack names a policy and nothing can give it a history.
NO_HISTORY = (
    "the rule pack names the policies {names}, which read the runs before this "
    "one: configure a repository that keeps a run's record (the durable SQL "
    "sink, `type = postgres`)"
)

#: Why a policy judged nothing. Such an outcome is a pass: it blocks
#: nothing, and says in ``details.skipped`` that it was not judged.
NO_BASELINE = "no baseline"
NOT_ENOUGH_HISTORY = "not enough history"
NO_SPREAD = "no spread"
PREVIOUS_IS_ZERO = "previous value is zero"


@dataclass(frozen=True)
class CurrentRun:
    """The run a policy is judging, as it stands after its rules.

    Attributes:
        run_key: The run's key, which is also its time, in milliseconds.
        outcomes: What the rules returned, in order.
    """

    run_key: int
    outcomes: Tuple[Mapping[str, Any], ...]

    def number_of(self, check: str, metric: str) -> Number:
        """Return the number ``check`` carried at ``metric`` in this run.

        Raises:
            ConfigurationError: The run has no such outcome, or it carries
                no number there. The pack promised one and the evidence
                lacks it: the run is refused, not judged without it.
        """
        found = [outcome for outcome in self.outcomes if outcome.get("check") == check]
        if not found:
            raise ConfigurationError(
                f"a policy reads '{check}', and this run has no outcome with that label"
            )
        value = number_at(found[0].get("details", None) or {}, metric)
        if value is None:
            raise ConfigurationError(
                f"a policy reads '{metric}' of the check '{check}', and its "
                "outcome carries no number there"
            )
        return value


class Policy(ABC):
    """One policy as configured.

    A policy is judged with the present run and the history before it, and
    returns outcomes: zero, one or several, each built with
    :func:`dq.engine.checkspec.build_result` like every other outcome.
    """

    #: Which built-in policy it is, as a rule pack names it.
    kind: ClassVar[str]

    def __init__(self, label: str, level: str = LEVELS[0]):
        self.label = label
        self.level = level

    @abstractmethod
    def evaluate(
        self, run: CurrentRun, history: HistoryStore
    ) -> Sequence[Mapping[str, Any]]:
        """Return what the policy reports about ``run``, given ``history``."""

    def report(
        self, label: Optional[str], success: bool, **measured: Any
    ) -> Mapping[str, Any]:
        """Return one outcome of this policy, carrying its origin and its level.

        Args:
            label: The label it reports under: the policy's own, or one a
                policy that judges several checks gives each.
            success: Whether the policy found the run within its bound.
            **measured: What it judged by, for the outcome's ``details``.
        """
        details = {"origin": {"policy": self.kind}, **measured}
        return build_result(
            self.label if label is None else label,
            success,
            details,
            criticality=self.level,
        )

    def skipped(self, why: str, **measured: Any) -> Mapping[str, Any]:
        """Return the outcome of a policy that could not judge: a pass that says so."""
        return self.report(None, True, skipped=why, **measured)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.label!r}, {self.level!r})"


def is_a_policy_outcome(outcome: Mapping[str, Any]) -> bool:
    """Return whether an outcome is one a policy produced."""
    origin = (outcome.get("details", None) or {}).get("origin", None)
    return isinstance(origin, Mapping) and "policy" in origin


def evaluate_policies(
    policies: Sequence[Policy],
    outcomes: Sequence[Mapping[str, Any]],
    *,
    run_key: int,
    history: Optional[HistoryStore],
) -> Tuple[Mapping[str, Any], ...]:
    """Judge ``policies`` over a run's outcomes, against the history before the run.

    Args:
        policies: The pack's policies, in the order configured.
        outcomes: What the rules returned.
        run_key: The run's key: its time, and the line history is read below.
        history: The runs before it.

    Returns:
        The policies' outcomes, in the order configured.

    Raises:
        ConfigurationError: Where a policy is named and no history can be
            read, or where an outcome's label is one the run already
            reports: evidence is attributed by its label.
    """
    if not policies:
        return ()
    if history is None:
        names = ", ".join(f"'{policy.kind}'" for policy in policies)
        raise ConfigurationError(NO_HISTORY.format(names=names))
    run = CurrentRun(run_key, tuple(outcomes))
    # Evidence is attributed by its label: a policy reports under none the
    # rules report under, and under none a policy before it reported under.
    taken = {outcome.get("check") for outcome in outcomes}
    produced = []
    for policy in policies:
        for outcome in policy.evaluate(run, history):
            if outcome["check"] in taken:
                raise ConfigurationError(
                    f"the policy '{policy.label}' reports '{outcome['check']}', a "
                    "label the run already reports under: give it a `name` of "
                    "its own"
                )
            taken.add(outcome["check"])
            produced.append(outcome)
    return tuple(produced)


__all__ = [
    "LEVELS",
    "NO_BASELINE",
    "NOT_ENOUGH_HISTORY",
    "NO_HISTORY",
    "NO_SPREAD",
    "PREVIOUS_IS_ZERO",
    "CurrentRun",
    "Policy",
    "evaluate_policies",
    "is_a_policy_outcome",
]
