# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The arithmetic of a scheduled job's timeliness (SPEC-026).

A pure core: a schedule, the instants its runs started and a window go
in; what was expected, kept and missed comes out. These tests hold it to
each of the spec's contracts, with calendars a reader can check.
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from dq import schedule
from dq.engine.databricks.timeliness import (
    GRACE,
    NotJudged,
    Report,
    Schedule,
    Timeliness,
    judge,
    outcome_of,
    report,
)

UTC = timezone.utc
NEW_YORK = "America/New_York"
HOURLY = Schedule("17", "hourly-quality", "0 0 * * * ?", NEW_YORK)


def fires(expression, zone, since, hours):
    """Return what an expression fires in a zone from ``since``, as instants."""
    return schedule.Quartz(expression).fires(
        since, since + timedelta(hours=hours), zone
    )


def window(zone, *args, hours=24):
    """Return a window of a zone's clock: ``since`` and ``until``, aware."""
    since = datetime(*args, tzinfo=ZoneInfo(zone))
    return since, since + timedelta(hours=hours)


# ------------------------------------------------------------- G4: what is judged


def test_g4_a_job_that_ran_at_every_fire_is_on_time():
    since, until = window(NEW_YORK, 2026, 6, 1)
    ran = fires(HOURLY.expression, NEW_YORK, since, 24)
    found = judge(HOURLY, ran, since, until)
    assert (found.expected, found.kept, found.missed) == (24, 24, ())
    assert found.on_time
    assert found.judged_until == until - GRACE


def test_g4_a_fire_with_no_run_is_missed_and_named():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    every = fires(HOURLY.expression, NEW_YORK, since, 3)
    ran = [fire for position, fire in enumerate(every) if position != 1]
    found = judge(HOURLY, ran, since, until)
    assert (found.expected, found.kept) == (3, 2)
    assert found.missed == (datetime(2026, 6, 1, 5, 0, tzinfo=UTC),)
    assert not found.on_time


def test_g4_a_run_keeps_the_fire_it_follows_not_one_it_leads():
    """A run that starts before its fire has not run for it."""
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    ran = [
        fire - timedelta(minutes=5)
        for fire in fires(HOURLY.expression, NEW_YORK, since, 3)
    ]
    found = judge(HOURLY, ran, since, until)
    assert found.kept == 0 and len(found.missed) == 3


def test_g4_a_run_late_within_the_grace_keeps_its_fire_and_one_beyond_it_does_not():
    """The grace's last minute is within it; a minute more is not."""
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    ran = [
        fire + timedelta(minutes=15)
        for fire in fires(HOURLY.expression, NEW_YORK, since, 3)
    ]
    assert judge(HOURLY, ran, since, until).kept == 3
    ran = [
        fire + timedelta(minutes=16)
        for fire in fires(HOURLY.expression, NEW_YORK, since, 3)
    ]
    assert judge(HOURLY, ran, since, until).kept == 0


def test_g4_with_no_grace_only_a_run_at_the_fire_keeps_it():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    every = fires(HOURLY.expression, NEW_YORK, since, 3)
    assert judge(HOURLY, every, since, until, grace=timedelta(0)).kept == 3
    a_second_late = [fire + timedelta(seconds=1) for fire in every]
    assert judge(HOURLY, a_second_late, since, until, grace=timedelta(0)).kept == 0


def test_g4_the_grace_is_the_caller_s():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=4)
    ran = [
        fire + timedelta(minutes=50)
        for fire in fires(HOURLY.expression, NEW_YORK, since, 4)
    ]
    found = judge(HOURLY, ran, since, until, grace=timedelta(minutes=59))
    assert (found.expected, found.kept) == (4, 4)
    assert found.judged_until == until - timedelta(minutes=59)
    an_hour = judge(HOURLY, ran, since, until, grace=timedelta(hours=1))
    assert (an_hour.expected, an_hour.kept) == (3, 3)


def test_g4_two_runs_keep_one_fire_once():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=2)
    ran = sorted(fires(HOURLY.expression, NEW_YORK, since, 2) * 2)
    found = judge(HOURLY, ran, since, until)
    assert (found.expected, found.kept) == (2, 2)


def test_g4_a_run_keeps_one_fire_however_many_it_is_within_a_grace_of():
    """Every five minutes, with one run ten minutes after the first fire.
    The run keeps that fire. The next two are within the grace of it too,
    and are still missed: nobody ran for them."""
    every_five = Schedule("17", "every-five-minutes", "0 0/5 * * * ?", "UTC")
    since, until = window("UTC", 2026, 6, 1, hours=1)
    ran = [since + timedelta(minutes=10)]
    found = judge(every_five, ran, since, until)
    assert (found.expected, found.kept, len(found.missed)) == (9, 1, 8)


def test_g4_a_paused_schedule_expects_nothing():
    paused = Schedule("17", "hourly-quality", "0 0 * * * ?", NEW_YORK, paused=True)
    since, until = window(NEW_YORK, 2026, 6, 1)
    found = judge(paused, [], since, until)
    assert type(found) is NotJudged and found.why == "the schedule is paused"


def test_g4_a_job_with_a_condition_is_not_judged_for_missed_runs():
    conditioned = Schedule(
        "17", "hourly-quality", "0 0 * * * ?", NEW_YORK, conditioned=True
    )
    since, until = window(NEW_YORK, 2026, 6, 1)
    found = judge(conditioned, [], since, until)
    assert type(found) is NotJudged
    assert found.why == "a condition may withhold a run that the expression asked for"


def test_g4_the_night_a_clock_skips_an_hour():
    """New York, 2026-03-08: 23 fires; a run at each keeps every one."""
    since, until = window(NEW_YORK, 2026, 3, 8)
    ran = fires(HOURLY.expression, NEW_YORK, since, 24)
    assert len(ran) == 23
    found = judge(HOURLY, ran, since, until, grace=timedelta(0))
    assert (found.expected, found.kept, found.missed) == (23, 23, ())


def test_g4_the_night_a_clock_repeats_an_hour():
    """New York, 2026-11-01: 24 fires, the repeated hour among them once. A
    run at each reading of the clock is 25 runs for 24 fires -- and the
    run of the hour's first pass leads its fire, and keeps nothing."""
    since, until = window(NEW_YORK, 2026, 11, 1)
    ran = fires(HOURLY.expression, NEW_YORK, since, 24)
    assert len(ran) == 24
    assert judge(HOURLY, ran, since, until, grace=timedelta(0)).kept == 24
    every_reading = [
        instant for instant in ran if instant.astimezone(ZoneInfo(NEW_YORK)).hour != 1
    ] + [
        datetime(2026, 11, 1, 1, 0, tzinfo=ZoneInfo(NEW_YORK)),
        datetime(2026, 11, 1, 1, 0, tzinfo=UTC) + timedelta(hours=5),
    ]
    found = judge(HOURLY, sorted(every_reading), since, until, grace=timedelta(0))
    assert (found.kept, len(found.missed)) == (24, 0)


def test_g4_a_fire_within_the_grace_of_the_window_s_end_is_not_judged_yet():
    """The window ends at ten past the hour: the fire at the hour may be
    about to be run, and is not judged until the grace has passed."""
    since = datetime(2026, 6, 1, 5, 50, tzinfo=ZoneInfo(NEW_YORK))
    until = since + timedelta(minutes=20)
    ran = []  # nobody ran for the six o'clock fire
    found = judge(HOURLY, ran, since, until)
    assert type(found) is NotJudged
    assert found.why == (
        "the window's only fire is within the grace of its end, and may be about to be run"
    )
    without_grace = judge(HOURLY, ran, since, until, grace=timedelta(0))
    assert without_grace.expected == 1 and len(without_grace.missed) == 1
    later = judge(HOURLY, ran, since, since + timedelta(minutes=26))
    assert later.expected == 1 and len(later.missed) == 1


def test_g4_a_schedule_with_no_fire_in_the_window_says_nothing():
    monthly = Schedule("17", "monthly", "0 0 0 1 * ?", "UTC")
    since, until = window("UTC", 2026, 6, 2)
    found = judge(monthly, [], since, until)
    assert type(found) is NotJudged
    assert found.why == "nothing was scheduled in the window"


def test_g4_a_job_is_judged_in_its_own_zone():
    since, until = window("UTC", 2026, 6, 1)
    ran = fires("0 30 14 * * ?", "Asia/Kolkata", since, 24)
    kolkata = Schedule("17", "at-half-past-two", "0 30 14 * * ?", "Asia/Kolkata")
    assert judge(kolkata, ran, since, until).on_time
    new_york = Schedule("17", "at-half-past-two", "0 30 14 * * ?", NEW_YORK)
    found = judge(new_york, ran, since, until)
    assert found.kept == 0 and len(found.missed) == 1


def test_g4_an_expression_quartz_refuses_is_raised_as_itself():
    broken = Schedule("17", "broken", "0 0 * * *", "UTC")
    since, until = window("UTC", 2026, 6, 1)
    with pytest.raises(schedule.NotQuartz):
        judge(broken, [], since, until)


# --------------------------------------------------- the report and the outcomes


def test_the_report_keeps_what_was_judged_apart_from_what_was_not():
    since, until = window(NEW_YORK, 2026, 6, 2, hours=2)
    paused = Schedule("18", "paused", "0 0 * * * ?", NEW_YORK, paused=True)
    monthly = Schedule("19", "monthly", "0 0 0 1 * ?", NEW_YORK)
    ran = fires(HOURLY.expression, NEW_YORK, since, 2)
    found = report([HOURLY, paused, monthly], lambda _schedule: ran, since, until)
    assert type(found) is Report
    assert [item.schedule.job_name for item in found.judged] == ["hourly-quality"]
    assert [(item.schedule.job_name, item.why) for item in found.not_judged] == [
        ("paused", "the schedule is paused"),
        ("monthly", "nothing was scheduled in the window"),
    ]


def test_g5_an_outcome_is_in_the_one_contract_with_its_origin():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    ran = fires(HOURLY.expression, NEW_YORK, since, 3)[1:]
    found = judge(HOURLY, ran, since, until)
    assert outcome_of(found) == {
        "check": "hourly-quality (17): ran on time",
        "success": False,
        "details": {
            "criticality": "warn",
            "status": "1 of 3 fires ran by nobody",
            "observed": {"expected": 3, "kept": 2, "missed": 1},
            "origin": {
                "system": "databricks",
                "reference": "jobs/17/schedule",
                "run": "2026-06-01T00:00:00-04:00/2026-06-01T03:00:00-04:00",
            },
        },
    }
    assert outcome_of(found, "error")["details"]["criticality"] == "error"


def test_g5_an_outcome_on_time_carries_its_counts():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    ran = fires(HOURLY.expression, NEW_YORK, since, 3)
    outcome = outcome_of(judge(HOURLY, ran, since, until))
    assert outcome["success"] is True
    assert outcome["details"]["status"] == "on time"
    assert outcome["details"]["observed"] == {"expected": 3, "kept": 3, "missed": 0}


def test_the_report_s_outcomes_take_the_criticality_they_are_given():
    since, until = window(NEW_YORK, 2026, 6, 1, hours=2)
    ran = fires(HOURLY.expression, NEW_YORK, since, 2)
    found = report([HOURLY], lambda _schedule: ran, since, until)
    assert [o["details"]["criticality"] for o in found.outcomes()] == ["warn"]
    assert [o["details"]["criticality"] for o in found.outcomes("error")] == ["error"]


def test_the_core_needs_no_package_and_no_spark():
    """Imported in a child process where every extra is forbidden."""
    from dq.tests.import_support import run_with_every_extra_blocked
    from dq.tests.test_spark_free import EXTRAS

    done = run_with_every_extra_blocked(
        "from dq.engine.databricks.timeliness import Schedule, judge, GRACE\n"
        "from datetime import datetime, timedelta, timezone\n"
        "since = datetime(2026, 6, 1, tzinfo=timezone.utc)\n"
        "found = judge(Schedule('1', 'h', '0 0 * * * ?', 'UTC'), [since], since, since + timedelta(hours=2))\n"
        "assert (found.expected, found.kept) == (2, 1), found\n",
        EXTRAS,
    )
    assert done.returncode == 0, done.stderr


def test_a_timeliness_is_a_plain_value():
    since, until = window("UTC", 2026, 6, 1, hours=2)
    found = judge(Schedule("1", "h", "0 0 * * * ?", "UTC"), [since], since, until)
    assert type(found) is Timeliness
    assert found.schedule.reference == "jobs/1/schedule"
