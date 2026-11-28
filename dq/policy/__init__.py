# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The history and trend policy pack (SPEC-020).

A policy answers what one run cannot: is this dataset fresh, did a number
change, is a check failing for the first time, does a number stand out. It
reads what a run found and what the runs before it left in a sink's record
(:mod:`dq.history`), and returns outcomes that are ordinary evidence.

    from dq.policy import policies_from_config

    policies = policies_from_config(config)
    outcomes = evaluate_policies(policies, results, run_key=run_key, history=history)

The run core does this for a pack that names policies, after its rules and
before the gate. Nothing here changes a rule or a kernel plan (ADR-007), and
nothing here needs an extra.
"""

from dq.policy.base import (
    LEVELS,
    NO_BASELINE,
    NOT_ENOUGH_HISTORY,
    NO_HISTORY,
    NO_SPREAD,
    PREVIOUS_IS_ZERO,
    CurrentRun,
    Policy,
    evaluate_policies,
    is_a_policy_outcome,
)
from dq.policy.builtin import KINDS, Freshness, NewFailure, Outlier, VolumeChange
from dq.policy.config import (
    CONFIG_KEY,
    duration_millis,
    policies_from_config,
    policy_problems,
    read_policies,
)
from dq.policy.detectors import (
    DETECTORS,
    Detector,
    Judgement,
    RobustZScore,
    RollingRange,
    ZScore,
    detector_named,
)

__all__ = [
    "CONFIG_KEY",
    "CurrentRun",
    "DETECTORS",
    "Detector",
    "Freshness",
    "Judgement",
    "KINDS",
    "LEVELS",
    "NewFailure",
    "NO_BASELINE",
    "NOT_ENOUGH_HISTORY",
    "NO_HISTORY",
    "NO_SPREAD",
    "Outlier",
    "PREVIOUS_IS_ZERO",
    "Policy",
    "RobustZScore",
    "RollingRange",
    "VolumeChange",
    "ZScore",
    "detector_named",
    "duration_millis",
    "evaluate_policies",
    "is_a_policy_outcome",
    "policies_from_config",
    "policy_problems",
    "read_policies",
]
