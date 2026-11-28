# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The built-in policies (SPEC-020).

Each judges the present run by the runs before it, and returns outcomes. A
policy that cannot judge says so and passes (:meth:`Policy.skipped`); what
it was promised and cannot read refuses the run
(:meth:`CurrentRun.number_of`). Time is the run key, in milliseconds.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

from dq.history import HistoryStore, Number
from dq.policy.base import (
    NO_BASELINE,
    NOT_ENOUGH_HISTORY,
    NO_SPREAD,
    PREVIOUS_IS_ZERO,
    CurrentRun,
    Policy,
    is_a_policy_outcome,
)
from dq.policy.detectors import Detector

#: The label a policy takes when its entry names none: its own for one that
#: judges the dataset, its own and the check's for one that judges a check.
DATASET_WIDE = ("freshness",)


def label_of(kind: str, entry: Mapping[str, Any], check: Optional[str] = None) -> str:
    """Return the label a policy entry reports under.

    Args:
        kind: The policy.
        entry: Its configuration.
        check: The check it judges, where it judges one.
    """
    named = entry.get("name", None)
    if isinstance(named, str) and named.strip():
        return named.strip()
    if check is None or kind in DATASET_WIDE:
        return kind
    return f"{kind}:{check}"


class Freshness(Policy):
    """Time since the latest earlier run whose gate passed, against a bound."""

    kind = "freshness"

    def __init__(self, label: str, level: str, *, max_age: int):
        super().__init__(label, level)
        self.max_age = max_age

    def evaluate(
        self, run: CurrentRun, history: HistoryStore
    ) -> Sequence[Mapping[str, Any]]:
        last = history.latest_passing(before=run.run_key)
        if last is None:
            return [self.skipped(NO_BASELINE)]
        age = run.run_key - last.run_key
        return [
            self.report(
                None,
                age <= self.max_age,
                age_millis=age,
                max_age_millis=self.max_age,
                previous_run=last.run_key,
            )
        ]


class VolumeChange(Policy):
    """A number the run carried, against the one before it: by a difference or a ratio."""

    kind = "volume_change"

    def __init__(
        self,
        label: str,
        level: str,
        *,
        check: str,
        metric: str,
        max_delta: Optional[Number] = None,
        max_ratio: Optional[Number] = None,
    ):
        super().__init__(label, level)
        self.check = check
        self.metric = metric
        self.max_delta = max_delta
        self.max_ratio = max_ratio

    def evaluate(
        self, run: CurrentRun, history: HistoryStore
    ) -> Sequence[Mapping[str, Any]]:
        value = run.number_of(self.check, self.metric)
        earlier = history.values(self.check, self.metric, before=run.run_key, limit=1)
        if not earlier:
            return [
                self.skipped(
                    NO_BASELINE, check=self.check, metric=self.metric, value=value
                )
            ]
        previous_run, previous = earlier[0]
        delta = value - previous
        said = {
            "check": self.check,
            "metric": self.metric,
            "value": value,
            "previous_value": previous,
            "delta": delta,
            "previous_run": previous_run.run_key,
        }
        if self.max_delta is not None:
            return [
                self.report(
                    None, abs(delta) <= self.max_delta, max_delta=self.max_delta, **said
                )
            ]
        if previous == 0:
            return [self.skipped(PREVIOUS_IS_ZERO, **said)]
        ratio = abs(delta) / abs(previous)
        return [
            self.report(
                None,
                ratio <= self.max_ratio,
                ratio=ratio,
                max_ratio=self.max_ratio,
                **said,
            )
        ]


class NewFailure(Policy):
    """A check that failed in this run and in none of the runs before it that carried it."""

    kind = "new_failure"

    def __init__(self, label: str, level: str, *, runs: int):
        super().__init__(label, level)
        self.runs = runs

    def evaluate(
        self, run: CurrentRun, history: HistoryStore
    ) -> Sequence[Mapping[str, Any]]:
        produced = []
        for outcome in run.outcomes:
            if outcome.get("success") is True or is_a_policy_outcome(outcome):
                continue
            check = outcome.get("check")
            carrying = history.runs_carrying(check, before=run.run_key, limit=self.runs)
            label = f"{self.label}:{check}"
            if not carrying:
                produced.append(
                    self.report(label, True, skipped=NO_BASELINE, check=check)
                )
            elif all(earlier.outcomes[check].success is True for earlier in carrying):
                produced.append(
                    self.report(
                        label,
                        False,
                        check=check,
                        runs=self.runs,
                        earlier_runs=len(carrying),
                        earlier_run_keys=[earlier.run_key for earlier in carrying],
                    )
                )
        return produced


class Outlier(Policy):
    """A number the run carried, against the series before it, by a detector."""

    kind = "outlier"

    def __init__(
        self,
        label: str,
        level: str,
        *,
        check: str,
        metric: str,
        detector: Detector,
        window: int,
    ):
        super().__init__(label, level)
        self.check = check
        self.metric = metric
        self.detector = detector
        self.window = window

    def evaluate(
        self, run: CurrentRun, history: HistoryStore
    ) -> Sequence[Mapping[str, Any]]:
        value = run.number_of(self.check, self.metric)
        earlier = history.values(
            self.check, self.metric, before=run.run_key, limit=self.window
        )
        said = {
            "check": self.check,
            "metric": self.metric,
            "value": value,
            "detector": self.detector.name,
            "points": len(earlier),
        }
        if len(earlier) < self.detector.needs:
            return [self.skipped(NOT_ENOUGH_HISTORY, **said)]
        judgement = self.detector.flag(
            value, [number for _run, number in reversed(earlier)]
        )
        if not judgement.spread:
            return [self.skipped(NO_SPREAD, **said)]
        if judgement.score is not None:
            said["score"] = judgement.score
        threshold = getattr(self.detector, "threshold", None)
        if threshold is not None:
            said["threshold"] = threshold
        return [self.report(None, not judgement.flagged, **said)]


KINDS = {
    policy.kind: policy for policy in (Freshness, VolumeChange, NewFailure, Outlier)
}

__all__ = [
    "KINDS",
    "Freshness",
    "NewFailure",
    "Outlier",
    "VolumeChange",
    "label_of",
]
