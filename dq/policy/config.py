# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""`dqframework.policies`, read and judged (SPEC-020).

Every threshold is explicit: an entry that leaves one out, names one twice,
or spells a key the policy does not take is refused, by `dq-validate` and
again before a run. Nothing is inferred from what a check is called.
"""

from __future__ import annotations

import math
import re
from datetime import timedelta
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from dq.exceptions import ConfigurationError
from dq.policy.base import LEVELS, Policy
from dq.policy.builtin import KINDS, label_of
from dq.policy.detectors import DETECTORS, detector_named
from dq.utils.config_utils import config_get, config_tree_to_python

try:  # pyhocon makes a relativedelta only where python-dateutil is installed
    from dateutil.relativedelta import relativedelta
except ImportError:  # pragma: no cover - depends on what else is installed
    relativedelta = None

CONFIG_KEY = "dqframework.policies"

_DURATION = re.compile(r"^\s*(\d+)\s*(ms|s|m|h|d|w)?\s*$")
_UNIT_MILLIS = {
    "ms": 1,
    "s": 1_000,
    "m": 60_000,
    "h": 3_600_000,
    "d": 86_400_000,
    "w": 604_800_000,
}

#: What every entry may take, beside its policy's own settings.
EVERY_ENTRY = frozenset({"policy", "name", "level"})
#: Each policy's settings, and those it must be given.
TAKES = {
    "freshness": frozenset({"max_age"}),
    "volume_change": frozenset({"check", "metric", "max_delta", "max_ratio"}),
    "new_failure": frozenset({"runs"}),
    "outlier": frozenset({"check", "metric", "detector", "threshold", "window"}),
}
MUST = {
    "freshness": frozenset({"max_age"}),
    "volume_change": frozenset({"check", "metric"}),
    "new_failure": frozenset(),
    "outlier": frozenset({"check", "metric"}),
}
#: The window an outlier policy looks back over when none is given.
DEFAULT_WINDOW = 20


def duration_millis(value: Any) -> Optional[int]:
    """Return an age in milliseconds, or ``None`` where ``value`` spells no age.

    An age is ``24h``, ``90m``, ``7d``, ``30s``, ``500ms``, or a number of
    milliseconds. In HOCON an unquoted age never arrives as text: pyhocon
    makes it a duration first -- a ``timedelta`` for what is under a day,
    else a ``dateutil`` ``relativedelta`` where that library is installed,
    which is wherever pyspark is. A month or a year has no one length, and
    is not an age here.
    """
    if isinstance(value, timedelta):
        return _whole_millis(value / timedelta(milliseconds=1))
    if relativedelta is not None and isinstance(value, relativedelta):
        if value.years or value.months:
            return None
        seconds = (
            (value.days * 24 + value.hours) * 60 + value.minutes
        ) * 60 + value.seconds
        return _whole_millis(seconds * 1000 + value.microseconds / 1000)
    if _is_number(value):
        return _whole_millis(value)
    if not isinstance(value, str):
        return None
    found = _DURATION.match(value)
    if not found:
        return None
    return _whole_millis(int(found.group(1)) * _UNIT_MILLIS[found.group(2) or "ms"])


def _whole_millis(millis: float) -> Optional[int]:
    """Return ``millis`` as a count of milliseconds, or ``None`` where it is none."""
    if not math.isfinite(millis) or millis <= 0 or millis != int(millis):
        return None
    return int(millis)


def _is_number(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(value)
    )


def _is_count(value: Any) -> bool:
    return type(value) is int and value >= 1


def _is_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _spelled(options) -> str:
    return ", ".join(repr(option) for option in sorted(options))


def _entry_problems(index: int, entry: Any) -> List[str]:
    """Return what is wrong with one policy entry; empty where it is well formed."""
    where = f"Policy {index}: "
    if not isinstance(entry, Mapping):
        return [where + "must be a mapping with a 'policy' key"]
    kind = entry.get("policy", None)
    if kind not in TAKES:
        return [where + f"'policy' must be one of {_spelled(TAKES)}, not {kind!r}"]
    problems = []
    unknown = set(entry) - EVERY_ENTRY - TAKES[kind]
    if unknown:
        problems.append(
            where
            + f"'{kind}' takes no {_spelled(unknown)}: it takes {_spelled(TAKES[kind])}"
        )
    for key in sorted(MUST[kind] - set(entry)):
        problems.append(where + f"'{kind}' requires '{key}'")
    if "name" in entry and not _is_text(entry["name"]):
        problems.append(where + "'name' must be a non-empty string when given")
    if "level" in entry and entry["level"] not in LEVELS:
        problems.append(
            where + f"'level' must be one of {_spelled(LEVELS)}, not {entry['level']!r}"
        )
    for key in ("check", "metric"):
        if key in entry and not _is_text(entry[key]):
            problems.append(where + f"'{key}' must be a non-empty string")
    if kind == "freshness" and "max_age" in entry:
        if duration_millis(entry["max_age"]) is None:
            problems.append(
                where + f"'max_age' is an age -- 24h, 90m, 7d, 500ms -- or a number of "
                f"milliseconds, not {entry['max_age']!r}"
            )
    if kind == "volume_change":
        bounds = [key for key in ("max_delta", "max_ratio") if key in entry]
        if not bounds:
            problems.append(
                where + "'volume_change' needs a bound: 'max_delta' or 'max_ratio'"
            )
        elif len(bounds) == 2:
            problems.append(
                where
                + "'volume_change' takes one bound, not both 'max_delta' and 'max_ratio'"
            )
        for key in bounds:
            if not _is_number(entry[key]) or entry[key] < 0:
                problems.append(
                    where + f"'{key}' must be a number that is not negative"
                )
    if kind == "new_failure" and "runs" in entry and not _is_count(entry["runs"]):
        problems.append(where + "'runs' must be a count of runs, 1 or more")
    if kind == "outlier":
        if "detector" in entry and entry["detector"] not in DETECTORS:
            problems.append(
                where
                + f"'detector' must be one of {_spelled(DETECTORS)}, not {entry['detector']!r}"
            )
        detector = DETECTORS.get(entry.get("detector", None), DETECTORS["z_score"])
        if "threshold" in entry:
            if detector.default_threshold is None:
                problems.append(
                    where + f"'{detector.name}' takes no 'threshold': a value outside "
                    "the range of the window is flagged"
                )
            elif not _is_number(entry["threshold"]) or entry["threshold"] <= 0:
                problems.append(where + "'threshold' must be a number above zero")
        if "window" in entry and (
            type(entry["window"]) is not int or entry["window"] < detector.needs
        ):
            problems.append(
                where
                + f"'window' must be a count of runs, {detector.needs} or more for "
                f"'{detector.name}'"
            )
    return problems


def read_policies(
    entries: Sequence[Any],
) -> Tuple[Tuple[Policy, ...], Tuple[str, ...]]:
    """Return the policies a pack configures, and what is wrong with the entries.

    Every problem is reported, each naming its entry. An entry with a
    problem yields no policy.

    Args:
        entries: The value of ``dqframework.policies``.

    Returns:
        ``(policies, problems)``.
    """
    if isinstance(entries, Mapping) or not isinstance(entries, (list, tuple)):
        return (), (
            f"{CONFIG_KEY} must be a list of policies, each with a 'policy' key",
        )
    policies: List[Policy] = []
    problems: List[str] = []
    labels: List[Tuple[str, int]] = []
    for index, entry in enumerate(entries):
        found = _entry_problems(index, entry)
        problems.extend(found)
        if found:
            continue
        kind = entry["policy"]
        label = label_of(kind, entry, entry.get("check", None))
        level = entry.get("level", None) or LEVELS[0]
        if kind == "freshness":
            policy = KINDS[kind](
                label, level, max_age=duration_millis(entry["max_age"])
            )
        elif kind == "volume_change":
            policy = KINDS[kind](
                label,
                level,
                check=entry["check"].strip(),
                metric=entry["metric"].strip(),
                max_delta=entry.get("max_delta", None),
                max_ratio=entry.get("max_ratio", None),
            )
        elif kind == "new_failure":
            policy = KINDS[kind](label, level, runs=entry.get("runs", 1))
        else:
            policy = KINDS[kind](
                label,
                level,
                check=entry["check"].strip(),
                metric=entry["metric"].strip(),
                detector=detector_named(
                    entry.get("detector", "z_score"), entry.get("threshold", None)
                ),
                window=entry.get("window", DEFAULT_WINDOW),
            )
        for other, other_index in labels:
            if other == label:
                problems.append(
                    f"Policy {index}: reports under the label '{label}', which policy "
                    f"{other_index} reports under too: give one of them a 'name'"
                )
        labels.append((label, index))
        policies.append(policy)
    return tuple(policies), tuple(problems)


def policy_problems(config: Any) -> List[str]:
    """Return what is wrong with a pack's policies; empty where there is nothing."""
    policies, problems = read_policies(_entries(config))
    return list(problems)


def policies_from_config(config: Any) -> Tuple[Policy, ...]:
    """Return a pack's policies, validated.

    Raises:
        ConfigurationError: The first problem found, as :func:`read_policies`
            reports it.
    """
    policies, problems = read_policies(_entries(config))
    if problems:
        raise ConfigurationError(problems[0])
    return policies


def _entries(config: Any) -> Sequence[Any]:
    """Return a pack's policy entries as plain lists and mappings."""
    return config_tree_to_python(config_get(config, CONFIG_KEY, []) or [])


__all__ = [
    "CONFIG_KEY",
    "TAKES",
    "duration_millis",
    "policies_from_config",
    "policy_problems",
    "read_policies",
]
