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
a run at the fire keeps it. The grace is how long a run may be late;
Databricks says a run "might occasionally be delayed up to several
minutes". A fire with no such run is missed. A run keeps one fire, and a
fire is kept by one run.

A fire is judged once its grace has passed: until then the run that keeps
it may be about to start. How far the runs are known is the caller's to
say (``known_until``), and a window is judged as far as that, less the
grace. So a window that ended a grace ago or more is judged whole, and
one that ends now is judged to a grace before its end. The fires not
judged yet are counted, and said in the outcome; where no fire of a
window is judged yet, the job is not judged, and is said so. A window
that follows another begins where that one was judged to, or the fires of
its last grace are never judged: ``Timeliness.judged_until`` says where.

Not judged, and said so:

* a paused schedule, which expects nothing -- as it stands when the check
  reads it; when it was paused is not told, so a window that reaches back
  before it was paused is not this check's to judge;
* one with a condition (``sql_condition``), which may have a run withheld
  that its expression asked for: a withheld run cannot be told from a
  missed one;
* one with no fire in the window, which says nothing either way;
* one whose window holds more fires than ``MOST_FIRES``, where a report
  is built (``report``): the window is the caller's to narrow, and it is
  no reason to judge none of the rest.

What cannot be judged at all is refused, before anything is read: a
window that is not two aware instants in order, and a grace that is
negative. Either would be answered, and wrongly.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from dq.schedule import Quartz, TooManyFires

#: How long after a fire a run may start and still be the fire's run.
GRACE = timedelta(minutes=15)

#: The most fires one job is judged on in one window. A wider window is
#: not a window a timeliness check reads: its runs cost a call to the
#: workspace for every twenty of them.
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

    ``missed`` holds the fires nobody ran for, as instants in UTC. The
    window is judged through ``judged_until``. ``pending`` counts the
    fires not judged yet whose time has come -- a grace's worth at most.
    ``ahead`` says whether the window has fires beyond what is known,
    which no run has had time to start for.
    """

    schedule: Schedule
    since: datetime
    until: datetime
    judged_until: datetime
    expected: int
    kept: int
    missed: tuple
    pending: int
    ahead: bool

    @property
    def on_time(self):
        return not self.missed

    @property
    def complete(self):
        """Whether every fire of the window is judged."""
        return not self.pending and not self.ahead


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


def read_through(since, until, grace=GRACE, now=None):
    """Return the instant through which a window's runs are to be read.

    A window is judged as far as its runs are known, less the grace; so
    they are read through its end and the grace after it, and no further
    than ``now``: no run has started after that. A window that ended a
    grace ago or more is then judged whole.

    Args:
        since, until: The window, aware, in order.
        grace: How long after a fire its run may start.
        now: Where not given, this instant.

    Raises:
        ValueError: For a window that is not two aware instants in order,
            or a grace that is negative.
        TypeError: For a bound of the window that is not a ``datetime``, or
            a grace that is not a ``timedelta``.
    """
    _refuse(since, until, grace)
    now = datetime.now(timezone.utc) if now is None else now
    return min(until + grace, now)


def judge(schedule, runs, since, until, grace=GRACE, known_until=None):
    """Return what ``schedule`` asked in ``[since, until)`` and what was kept.

    Args:
        schedule: The job's schedule.
        runs: The instants the job's runs started, aware: every one that
            started before ``known_until``.
        since, until: The window, aware, in order.
        grace: How long after a fire its run may start.
        known_until: The instant through which ``runs`` are every run the
            job started; ``until`` where not given. A fire is judged once
            its grace has passed by then.

    Returns:
        A ``Timeliness``, or a ``NotJudged`` for a schedule the window
        says nothing of -- or nothing of yet.

    Raises:
        ValueError, TypeError: For what cannot be judged, as
            ``read_through`` says.
        dq.schedule.NotQuartz: For an expression Quartz refuses.
        dq.schedule.TooManyFires: Where the window holds more than
            ``MOST_FIRES`` fires.
    """
    return _judged(schedule, lambda _schedule: runs, since, until, grace, known_until)


def report(schedules, runs_of, since, until, grace=GRACE, known_until=None):
    """Judge each schedule; return a ``Report``.

    A schedule whose window holds more than ``MOST_FIRES`` fires is not
    judged, and is said so beside the others: the window is the caller's
    to narrow, and it is no reason to judge none of the rest.

    Args:
        schedules: The jobs' schedules.
        runs_of: A function of a schedule, returning the instants its
            job's runs started before ``known_until``. It is asked only
            where a fire of the schedule is to be judged.
        since, until: The window, aware, in order.
        grace: How long after a fire its run may start.
        known_until: The instant through which every run is known;
            ``until`` where not given.

    Raises:
        ValueError, TypeError: For what cannot be judged, as
            ``read_through`` says.
        dq.schedule.NotQuartz: For an expression Quartz refuses.
    """
    judged, not_judged = [], []
    for schedule in schedules:
        try:
            found = _judged(schedule, runs_of, since, until, grace, known_until)
        except TooManyFires:
            found = NotJudged(
                schedule,
                f"the window holds more than {MOST_FIRES:,} fires: too wide to judge",
            )
        (judged if type(found) is Timeliness else not_judged).append(found)
    return Report(tuple(judged), tuple(not_judged))


def outcome_of(found: Timeliness, criticality="warn"):
    """Return the timeliness as one outcome, in the contract every outcome keeps."""
    job, missed = found.schedule, len(found.missed)
    status = (
        "on time" if not missed else f"{missed} of {found.expected} fires ran by nobody"
    )
    # A fire of the window is waiting for its grace, or is ahead of now.
    if not found.complete:
        status += " so far"
    return {
        "check": f"{job.job_name} ({job.job_id}): ran on time",
        "success": not missed,
        "details": {
            "criticality": criticality,
            "status": status,
            "observed": {
                "expected": found.expected,
                "kept": found.kept,
                "missed": missed,
                "pending": found.pending,
            },
            "origin": {
                "system": "databricks",
                "reference": job.reference,
                "run": f"{found.since.isoformat()}/{found.until.isoformat()}",
            },
        },
    }


def _refuse(since, until, grace, known_until=None):
    """Refuse a window or a grace that cannot be judged, before a run is read."""
    for name, instant in (
        ("since", since),
        ("until", until),
        ("known_until", known_until),
    ):
        if instant is None:
            continue
        if not isinstance(instant, datetime):
            raise TypeError(
                f"{name} must be a datetime, not {type(instant).__name__}: "
                "a window is two instants, not a count of milliseconds"
            )
        if instant.utcoffset() is None:
            raise ValueError(
                f"{name} must be aware: an instant, not a reading of a clock"
            )
    if until < since:
        raise ValueError(
            "the window ends before it begins: "
            f"since {since.isoformat()}, until {until.isoformat()}"
        )
    if not isinstance(grace, timedelta):
        raise TypeError("the grace is a datetime.timedelta")
    if grace < timedelta(0):
        raise ValueError(
            "the grace is not negative: a run cannot start before its fire"
        )


def _judged(schedule, runs_of, since, until, grace, known_until):
    """Judge one schedule, asking ``runs_of`` for its runs only where a fire is judged."""
    _refuse(since, until, grace, known_until)
    if schedule.paused:
        return NotJudged(schedule, "the schedule is paused")
    if schedule.conditioned:
        return NotJudged(
            schedule, "a condition may withhold a run that the expression asked for"
        )
    known_until = until if known_until is None else known_until
    judged_until = min(until, known_until - grace)
    quartz = Quartz(schedule.expression)
    # Only the fires whose time has come can be waiting: those of the
    # window up to where the runs are known. A fire after that is ahead.
    come = min(until, known_until)
    fires = quartz.fires(since, come, schedule.zone, most=MOST_FIRES)
    judged = [fire for fire in fires if fire < judged_until]
    ahead = False
    if come < until:
        # The evaluator is asked for its next fire, and not for a window of
        # one: ``most`` is a limit that raises, and the short window of a
        # frequent schedule holds more than a single fire.
        from_instant = max(since, come)
        first = quartz.next_after(from_instant - timedelta(seconds=1), schedule.zone)
        ahead = first is not None and from_instant <= first < until
    if not judged:
        if fires or ahead:
            return NotJudged(
                schedule,
                "the window's fires are not judged yet: their grace has not passed, "
                "and the runs may be about to start",
            )
        return NotJudged(schedule, "nothing was scheduled in the window")
    starts = sorted(runs_of(schedule))
    kept, position, missed = 0, 0, []
    for fire in judged:
        while position < len(starts) and starts[position] < fire:
            position += 1
        if position < len(starts) and starts[position] <= fire + grace:
            kept += 1
            position += 1
        else:
            missed.append(fire)
    return Timeliness(
        schedule,
        since,
        until,
        judged_until,
        len(judged),
        kept,
        tuple(missed),
        len(fires) - len(judged),
        ahead,
    )
