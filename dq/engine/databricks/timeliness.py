# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Whether a scheduled job ran when its schedule asked (SPEC-026).

A pure core. A job's schedule, the instants its runs started and a window
go in; what the schedule asked, what was kept and what was missed come
out. Nothing here speaks to a workspace, and nothing here is imported but
the kernel's evaluator of Quartz expressions: it runs with no extra
installed.

A fire is kept by a run that starts at it, or after it and no later than
a grace after it -- the grace's last second included. With no grace, only
a run at the fire keeps it. The grace is how long a run may be late; Databricks says a run
"might occasionally be delayed up to several minutes". A fire with no
such run is missed. A run keeps one fire, and a fire is kept by one run.

Three schedules are not judged, and are said so:

* a paused one, which expects nothing -- as it stands when the check
  reads it; when it was paused is not told, so a window that reaches
  back before it was paused is not this check's to judge;
* one with a condition (``sql_condition``), which may have a run withheld
  that its expression asked for: a withheld run cannot be told from a
  missed one;
* one with no fire in the window, which says nothing either way.

A fire within the grace of the window's end is not judged yet: the run
that keeps it may be about to start. Where that is the window's only
fire, it is said so.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from dq.schedule import Quartz

#: How long after a fire a run may start and still be the fire's run.
GRACE = timedelta(minutes=15)

#: The most fires one job is judged on in one window. An expression that
#: asks for more than that is not a schedule a timeliness check reads.
MOST_FIRES = 10_000


@dataclass(frozen=True)
class Schedule:
    """A job's schedule, as Databricks describes it."""

    job_id: str
    job_name: str
    expression: str
    zone: str
    paused: bool = False
    conditioned: bool = False

    @property
    def reference(self):
        """Where the schedule lives: the outcome's ``origin.reference``."""
        return f"jobs/{self.job_id}/schedule"


@dataclass(frozen=True)
class Timeliness:
    """What a schedule asked of a job in a window, and what was kept.

    ``missed`` holds the fires nobody ran for, as instants in UTC.
    """

    schedule: Schedule
    since: datetime
    until: datetime
    judged_until: datetime
    expected: int
    kept: int
    missed: tuple

    @property
    def on_time(self):
        return not self.missed


@dataclass(frozen=True)
class NotJudged:
    """A schedule the window says nothing of, and why."""

    schedule: Schedule
    why: str


@dataclass(frozen=True)
class Report:
    """What one asking found: what was judged, and what was not."""

    judged: tuple
    not_judged: tuple

    def outcomes(self, criticality="warn"):
        """Return one outcome, in the contract every outcome keeps, for each judged."""
        return tuple(outcome_of(found, criticality) for found in self.judged)


def judge(schedule, runs, since, until, grace=GRACE):
    """Return what ``schedule`` asked in ``[since, until)`` and what was kept.

    Args:
        schedule: The job's schedule.
        runs: The instants the job's runs started, aware.
        since, until: The window, aware.
        grace: How long after a fire its run may start.

    Returns:
        A ``Timeliness``, or a ``NotJudged`` for a schedule the window
        says nothing of.
    """
    if schedule.paused:
        return NotJudged(schedule, "the schedule is paused")
    if schedule.conditioned:
        return NotJudged(
            schedule, "a condition may withhold a run that the expression asked for"
        )
    judged_until = until - grace
    fires = Quartz(schedule.expression).fires(
        since, judged_until, schedule.zone, most=MOST_FIRES
    )
    if not fires:
        ahead = Quartz(schedule.expression).fires(
            judged_until, until, schedule.zone, most=1
        )
        if ahead:
            return NotJudged(
                schedule,
                "the window's only fire is within the grace of its end, and may be about to be run",
            )
        return NotJudged(schedule, "nothing was scheduled in the window")
    starts = sorted(runs)
    kept, position, missed = 0, 0, []
    for fire in fires:
        while position < len(starts) and starts[position] < fire:
            position += 1
        if position < len(starts) and starts[position] <= fire + grace:
            kept += 1
            position += 1
        else:
            missed.append(fire)
    return Timeliness(
        schedule, since, until, judged_until, len(fires), kept, tuple(missed)
    )


def report(schedules, runs_of, since, until, grace=GRACE):
    """Judge each schedule; return a ``Report``.

    Args:
        schedules: The jobs' schedules.
        runs_of: A function of a schedule, returning the instants its job's
            runs started.
        since, until: The window.
        grace: How long after a fire its run may start.
    """
    found = [
        judge(schedule, runs_of(schedule), since, until, grace)
        for schedule in schedules
    ]
    return Report(
        tuple(item for item in found if type(item) is Timeliness),
        tuple(item for item in found if type(item) is NotJudged),
    )


def outcome_of(found: Timeliness, criticality="warn"):
    """Return the timeliness as one outcome, in the contract every outcome keeps."""
    job, missed = found.schedule, len(found.missed)
    return {
        "check": f"{job.job_name} ({job.job_id}): ran on time",
        "success": not missed,
        "details": {
            "criticality": criticality,
            "status": (
                "on time"
                if not missed
                else f"{missed} of {found.expected} fires ran by nobody"
            ),
            "observed": {
                "expected": found.expected,
                "kept": found.kept,
                "missed": missed,
            },
            "origin": {
                "system": "databricks",
                "reference": job.reference,
                "run": f"{found.since.isoformat()}/{found.until.isoformat()}",
            },
        },
    }
