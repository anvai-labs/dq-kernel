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
    MOST_FIRES,
    NotJudged,
    Report,
    Schedule,
    Timeliness,
    judge,
    outcome_of,
    read_through,
    report,
)

UTC = timezone.utc
NEW_YORK = "America/New_York"
HOURLY = Schedule("17", "hourly-quality", "0 0 * * * ?", NEW_YORK)
EVERY_MINUTE = Schedule("18", "every-minute", "0 * * * * ?", "UTC")
NOT_JUDGED_YET = (
    "the window's fires are not judged yet: their grace has not passed, "
    "and the runs may be about to start"
)
NOTHING_SCHEDULED = "nothing was scheduled in the window"
NOON = datetime(2026, 6, 1, 12, tzinfo=UTC)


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
    """A day in New York, asked of a quarter of an hour after it ended:
    twenty-four fires, and a run at each."""
    since, until = window(NEW_YORK, 2026, 6, 1)
    ran = fires(HOURLY.expression, NEW_YORK, since, 24)
    found = judge(HOURLY, ran, since, until, known_until=until + GRACE)
    assert (found.expected, found.kept, found.missed, found.pending) == (24, 24, (), 0)
    assert found.on_time
    assert found.judged_until == until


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


def test_g4_a_fire_whose_grace_has_not_passed_is_not_judged_yet():
    """The window ends at ten past six in New York, and the runs are known
    no further: the fire at six may be about to be run, and is not judged
    until the grace -- a quarter of an hour -- has passed."""
    since = datetime(2026, 6, 1, 5, 50, tzinfo=ZoneInfo(NEW_YORK))
    until = since + timedelta(minutes=20)
    ran = []  # nobody ran for the six o'clock fire
    found = judge(HOURLY, ran, since, until)
    assert type(found) is NotJudged and found.why == NOT_JUDGED_YET
    without_grace = judge(HOURLY, ran, since, until, grace=timedelta(0))
    assert without_grace.expected == 1 and len(without_grace.missed) == 1
    later = judge(HOURLY, ran, since, since + timedelta(minutes=26))
    assert later.expected == 1 and len(later.missed) == 1


def test_g4_a_window_that_ended_a_grace_ago_is_judged_whole():
    """The same window, asked of at half past six, when the runs are known
    through its end and the grace after it: its fire is judged -- and kept
    by a run that started at ten past six, after the window ended."""
    since = datetime(2026, 6, 1, 5, 50, tzinfo=ZoneInfo(NEW_YORK))
    until = since + timedelta(minutes=20)
    asked_at = datetime(2026, 6, 1, 6, 30, tzinfo=ZoneInfo(NEW_YORK))
    late = datetime(2026, 6, 1, 6, 10, tzinfo=ZoneInfo(NEW_YORK))
    found = judge(HOURLY, [late], since, until, known_until=asked_at)
    assert (found.expected, found.kept, found.missed, found.pending) == (1, 1, (), 0)
    assert found.judged_until == until and found.complete
    nobody_ran = judge(HOURLY, [], since, until, known_until=asked_at)
    assert (nobody_ran.expected, len(nobody_ran.missed), nobody_ran.pending) == (
        1,
        1,
        0,
    )


def test_g4_fires_not_judged_yet_are_counted_and_the_verdict_says_so_far():
    """Midnight to ten past three in New York, asked of at ten past three:
    the fires of midnight, one and two are judged, and kept; the fire at
    three may be about to be run. Where nobody ran for one o'clock, that
    is said -- so far."""
    since = datetime(2026, 6, 1, tzinfo=ZoneInfo(NEW_YORK))
    until = since + timedelta(hours=3, minutes=10)
    ran = fires(HOURLY.expression, NEW_YORK, since, 3)
    found = judge(HOURLY, ran, since, until)
    assert (found.expected, found.kept, found.missed, found.pending) == (3, 3, (), 1)
    assert found.judged_until == until - GRACE
    assert outcome_of(found)["details"]["status"] == "on time so far"
    a_miss = judge(HOURLY, ran[1:], since, until)
    assert (
        outcome_of(a_miss)["details"]["status"] == "1 of 3 fires ran by nobody so far"
    )
    # Ten minutes short of three, the same three fires: nothing is left.
    whole = judge(HOURLY, ran, since, since + timedelta(hours=2, minutes=50))
    assert (whole.expected, whole.pending, whole.complete) == (3, 0, True)
    assert outcome_of(whole)["details"]["status"] == "on time"


def test_a_window_reaching_ahead_of_now_is_judged_as_far_as_the_runs_are_known():
    """Ten in the morning to two in the afternoon, asked of at noon: the
    fires of ten and eleven are judged. Noon's fire is at now itself and
    one o'clock's is after it: each is ahead, neither is counted, and the
    verdict says so far."""
    since = datetime(2026, 6, 1, 10, tzinfo=UTC)
    until = since + timedelta(hours=4)
    noon = since + timedelta(hours=2)
    utc_hourly = Schedule("17", "hourly", "0 0 * * * ?", "UTC")
    found = judge(
        utc_hourly,
        [since, since + timedelta(hours=1)],
        since,
        until,
        known_until=noon,
    )
    assert (found.expected, found.kept, found.missed, found.pending) == (2, 2, (), 0)
    assert found.judged_until == noon - GRACE
    assert found.ahead and not found.complete
    assert outcome_of(found)["details"]["status"] == "on time so far"


def test_a_window_reaching_ahead_of_now_is_judged_whole_where_no_fire_is_left():
    """A job that fires at midnight, asked of at noon for the whole day:
    its fire is judged, and no other is ahead of noon in the day. The
    verdict is the day's, and does not say so far."""
    since = datetime(2026, 6, 1, tzinfo=UTC)
    noon = since + timedelta(hours=12)
    at_midnight = Schedule("17", "at-midnight", "0 0 0 * * ?", "UTC")
    found = judge(
        at_midnight, [since], since, since + timedelta(days=1), known_until=noon
    )
    assert (found.expected, found.kept, found.pending, found.ahead) == (1, 1, 0, False)
    assert found.complete and outcome_of(found)["details"]["status"] == "on time"


def test_a_short_window_of_a_frequent_schedule_is_not_judged_yet_and_not_an_error():
    """Ten minutes of a job that fires every minute, asked of as it ends:
    its ten fires are each within the grace, and none is judged yet. (The
    first of this core asked the evaluator for one fire of the window, and
    the evaluator's limit raised on the second.)"""
    since = datetime(2026, 6, 1, tzinfo=UTC)
    until = since + timedelta(minutes=10)
    found = judge(EVERY_MINUTE, [], since, until)
    assert type(found) is NotJudged and found.why == NOT_JUDGED_YET
    ran = [since + timedelta(minutes=minute) for minute in range(10)]
    later = judge(EVERY_MINUTE, ran, since, until, known_until=until + GRACE)
    assert (later.expected, later.kept, later.pending) == (10, 10, 0)


def test_a_fire_before_a_window_shorter_than_the_grace_is_not_the_window_s():
    """Five past the hour to a quarter past, of an hourly job: the hour's
    fire is before the window. Nothing in the window is scheduled -- it is
    not a fire waiting for its grace to pass."""
    since = datetime(2026, 6, 1, 5, 5, tzinfo=ZoneInfo(NEW_YORK))
    found = judge(HOURLY, [], since, since + timedelta(minutes=10))
    assert type(found) is NotJudged and found.why == NOTHING_SCHEDULED


def test_a_window_that_ends_where_it_begins_schedules_nothing():
    """A fire on the instant the window ends is not in it."""
    since, until = window(NEW_YORK, 2026, 6, 1, hours=0)
    found = judge(HOURLY, [], since, until)
    assert type(found) is NotJudged and found.why == NOTHING_SCHEDULED


def test_a_window_ahead_of_now_is_not_judged_yet():
    """Tomorrow's window, asked of today: its fires are ahead, and none is
    judged. A tomorrow without a fire has none to wait for either."""
    since, _until = window(NEW_YORK, 2026, 6, 1)
    this_morning = since + timedelta(hours=12)
    found = judge(
        HOURLY,
        [],
        since + timedelta(days=1),
        since + timedelta(days=1, hours=2),
        known_until=this_morning,
    )
    assert type(found) is NotJudged and found.why == NOT_JUDGED_YET
    monthly = Schedule("19", "monthly", "0 0 0 1 1 ?", "UTC")
    after = judge(
        monthly,
        [],
        datetime(2026, 6, 2, tzinfo=UTC),
        datetime(2026, 6, 3, tzinfo=UTC),
        known_until=this_morning,
    )
    assert type(after) is NotJudged and after.why == NOTHING_SCHEDULED
    # A fire between now and the window is not a fire of the window: a job
    # that fires at five in the afternoon, asked of at noon of a window
    # from six in the evening, has nothing scheduled in it.
    at_five = Schedule("20", "at-five", "0 0 17 * * ?", "UTC")
    evening = datetime(2026, 6, 1, 18, tzinfo=UTC)
    found = judge(
        at_five, [], evening, evening + timedelta(hours=5), known_until=this_morning
    )
    assert type(found) is NotJudged and found.why == NOTHING_SCHEDULED


def test_g4_a_schedule_with_no_fire_in_the_window_says_nothing():
    monthly = Schedule("17", "monthly", "0 0 0 1 * ?", "UTC")
    since, until = window("UTC", 2026, 6, 2)
    found = judge(monthly, [], since, until)
    assert type(found) is NotJudged
    assert found.why == NOTHING_SCHEDULED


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


# ------------------------------------------------------- what is refused, not answered


@pytest.mark.parametrize(
    ("since", "until", "grace", "refused"),
    [
        (datetime(2026, 6, 1), NOON, GRACE, "since must be aware"),
        (NOON - timedelta(hours=1), datetime(2026, 6, 2), GRACE, "until must be aware"),
        (NOON, NOON - timedelta(seconds=1), GRACE, "the window ends before it begins"),
        (NOON, NOON + timedelta(hours=1), -GRACE, "the grace is not negative"),
    ],
)
def test_what_cannot_be_judged_is_refused(since, until, grace, refused):
    """A reading of a clock is not an instant; a window the wrong way round
    holds nothing; a run cannot start before its fire. Each would be
    answered, and wrongly -- by the judgment and by the reading of runs."""
    with pytest.raises(ValueError, match=refused):
        judge(HOURLY, [], since, until, grace)
    with pytest.raises(ValueError, match=refused):
        read_through(since, until, grace)


def test_what_cannot_be_judged_is_refused_of_a_paused_schedule_too():
    paused = Schedule("18", "paused", "0 0 * * * ?", "UTC", paused=True)
    with pytest.raises(ValueError, match="the window ends before it begins"):
        judge(paused, [], NOON, NOON - timedelta(seconds=1))


def test_a_known_until_that_is_a_reading_of_a_clock_is_refused():
    with pytest.raises(ValueError, match="known_until must be aware"):
        judge(HOURLY, [], NOON, NOON + timedelta(hours=1), GRACE, datetime(2026, 6, 2))


def test_what_is_of_no_kind_to_be_judged_is_refused():
    with pytest.raises(TypeError, match="the grace is a datetime.timedelta"):
        judge(HOURLY, [], NOON, NOON + timedelta(hours=1), grace=15)
    with pytest.raises(TypeError, match="until must be a datetime, not int"):
        judge(HOURLY, [], NOON, 1780303200000)
    with pytest.raises(TypeError, match="since must be a datetime, not int"):
        read_through(1780303200000, NOON)


def test_a_window_of_more_fires_than_the_core_judges_is_refused():
    """Every second for three hours is ten thousand eight hundred fires:
    more than the core judges, and it says so by the evaluator's own
    error. Ten thousand are judged."""
    every_second = Schedule("17", "every-second", "* * * * * ?", "UTC")
    since = datetime(2026, 6, 1, tzinfo=UTC)
    with pytest.raises(schedule.TooManyFires, match="more than 10000 fires"):
        judge(every_second, [], since, since + timedelta(hours=3), grace=timedelta(0))
    found = judge(
        every_second,
        [],
        since,
        since + timedelta(seconds=MOST_FIRES),
        grace=timedelta(0),
    )
    assert (found.expected, len(found.missed), found.pending) == (
        MOST_FIRES,
        MOST_FIRES,
        0,
    )


# ---------------------------------------------------------- the reading of runs


def _now():
    return datetime.now(timezone.utc) + timedelta(seconds=1)


def test_runs_are_read_through_the_grace_after_a_window_and_no_further_than_now():
    since = datetime(2026, 6, 1, tzinfo=UTC)
    an_hour = since + timedelta(hours=1)
    three_hours = since + timedelta(hours=3)
    assert read_through(since, an_hour, now=three_hours) == an_hour + GRACE
    assert read_through(since, an_hour, now=an_hour) == an_hour
    assert read_through(since, three_hours, now=an_hour) == an_hour
    # With no clock given, the reading's now is now.
    assert read_through(since, an_hour) == an_hour + GRACE
    far_ahead = since + timedelta(days=400)
    assert since <= read_through(since, far_ahead) <= _now()


# --------------------------------------------------- the report and the outcomes


def test_the_report_keeps_what_was_judged_apart_from_what_was_not():
    since, until = window(NEW_YORK, 2026, 6, 2, hours=2)
    paused = Schedule("18", "paused", "0 0 * * * ?", NEW_YORK, paused=True)
    monthly = Schedule("19", "monthly", "0 0 0 1 * ?", NEW_YORK)
    ran = fires(HOURLY.expression, NEW_YORK, since, 2)
    asked = []

    def runs_of(schedule_found):
        asked.append(schedule_found.job_name)
        return ran

    found = report([HOURLY, paused, monthly], runs_of, since, until)
    assert type(found) is Report
    assert [item.schedule.job_name for item in found.judged] == ["hourly-quality"]
    assert [(item.schedule.job_name, item.why) for item in found.not_judged] == [
        ("paused", "the schedule is paused"),
        ("monthly", NOTHING_SCHEDULED),
    ]
    # The runs of a schedule nothing is judged of are not asked for.
    assert asked == ["hourly-quality"]


def test_a_report_does_not_judge_a_window_too_wide_for_its_schedule_and_judges_the_rest():
    every_second = Schedule("18", "every-second", "* * * * * ?", "UTC")
    since, until = window(NEW_YORK, 2026, 6, 1, hours=3)
    ran = fires(HOURLY.expression, NEW_YORK, since, 3)
    asked = []

    def runs_of(schedule_found):
        asked.append(schedule_found.job_name)
        return ran

    found = report([HOURLY, every_second], runs_of, since, until)
    assert [item.schedule.job_name for item in found.judged] == ["hourly-quality"]
    assert [(item.schedule.job_name, item.why) for item in found.not_judged] == [
        ("every-second", "the window holds more than 10,000 fires: too wide to judge")
    ]
    assert asked == ["hourly-quality"]  # the wide window's runs are never read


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
            "observed": {"expected": 3, "kept": 2, "missed": 1, "pending": 0},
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
    assert outcome["details"]["observed"] == {
        "expected": 3,
        "kept": 3,
        "missed": 0,
        "pending": 0,
    }


def test_g5_an_outcome_counts_the_fires_not_judged_yet():
    since = datetime(2026, 6, 1, tzinfo=UTC)
    until = since + timedelta(hours=2, minutes=5)
    ran = fires(EVERY_MINUTE.expression, "UTC", since, 2)
    outcome = outcome_of(judge(EVERY_MINUTE, ran, since, until))
    assert outcome["details"]["observed"] == {
        "expected": 110,
        "kept": 110,
        "missed": 0,
        "pending": 15,
    }
    assert outcome["details"]["status"] == "on time so far"
    assert outcome["success"] is True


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
