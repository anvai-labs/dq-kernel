# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Statistical detectors: does one number stand out of the series before it (SPEC-020).

A detector is shown one number and the numbers the runs before it carried,
and says whether it stands out. It estimates, which is why it is here and
not in the kernel (ADR-007): a detector's answer is a warning to a person,
never a verdict on the data. A series with no spread is not judged: every
value equal says nothing about the next one, and a division by zero would.

Each detector says how many earlier values it needs before it will answer.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from statistics import fmean, median, stdev
from typing import ClassVar, Optional, Sequence

from dq.history import Number

#: The consistency constant that makes the median absolute deviation a
#: standard deviation for a normal series.
MAD_TO_SIGMA = 0.6745


@dataclass(frozen=True)
class Judgement:
    """What a detector says about one number.

    Attributes:
        flagged: Whether it stands out of the series.
        score: How far out, where the detector has a scale; ``None`` where
            it has none or judged nothing.
        spread: Whether the series has any. ``False`` means the number was
            not judged.
    """

    flagged: bool
    score: Optional[float] = None
    spread: bool = True


class Detector(ABC):
    """One way of telling whether a number stands out of a series."""

    #: Its name, as a rule pack writes it.
    name: ClassVar[str]
    #: How many earlier values it needs before it will answer.
    needs: ClassVar[int]
    #: The threshold it takes when none is given; ``None`` where it takes none.
    default_threshold: ClassVar[Optional[float]]

    @abstractmethod
    def flag(self, value: Number, series: Sequence[Number]) -> Judgement:
        """Return whether ``value`` stands out of ``series``, oldest last."""


class ZScore(Detector):
    """The number's distance from the mean, in sample standard deviations."""

    name = "z_score"
    needs = 8
    default_threshold = 3.0

    def __init__(self, threshold: float):
        self.threshold = threshold

    def flag(self, value: Number, series: Sequence[Number]) -> Judgement:
        deviation = stdev(series)
        if deviation == 0:
            return Judgement(False, spread=False)
        score = (value - fmean(series)) / deviation
        return Judgement(abs(score) > self.threshold, score)


class RobustZScore(Detector):
    """The same, from the median, in median absolute deviations.

    The mean and the standard deviation move towards an outlier; the median
    and its absolute deviation stay put, so one stands out the more for it.
    """

    name = "robust_z_score"
    needs = 8
    default_threshold = 3.5

    def __init__(self, threshold: float):
        self.threshold = threshold

    def flag(self, value: Number, series: Sequence[Number]) -> Judgement:
        middle = median(series)
        deviation = median([abs(item - middle) for item in series])
        if deviation == 0:
            return Judgement(False, spread=False)
        score = MAD_TO_SIGMA * (value - middle) / deviation
        return Judgement(abs(score) > self.threshold, score)


class RollingRange(Detector):
    """Whether the number is below the least or above the greatest seen."""

    name = "rolling_range"
    needs = 2
    default_threshold = None

    def flag(self, value: Number, series: Sequence[Number]) -> Judgement:
        return Judgement(value < min(series) or value > max(series))


DETECTORS = {
    detector.name: detector for detector in (ZScore, RobustZScore, RollingRange)
}


def detector_named(name: str, threshold: Optional[Number]) -> Detector:
    """Return the detector a rule pack names, with its threshold.

    Args:
        name: Its name, as :data:`DETECTORS` spells it.
        threshold: Its threshold, or ``None`` for its default.

    Raises:
        KeyError: No detector has that name.
    """
    detector = DETECTORS[name]
    if detector.default_threshold is None:
        return detector()
    return detector(detector.default_threshold if threshold is None else threshold)


__all__ = [
    "DETECTORS",
    "Detector",
    "Judgement",
    "RobustZScore",
    "RollingRange",
    "ZScore",
    "detector_named",
]
