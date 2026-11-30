# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Quartz cron expressions, evaluated in a time zone (SPEC-026).

Databricks schedules a job with a Quartz expression and a time zone, and
Quartz is what runs it. So the evaluator is held to Quartz itself: the
fixture is the answers of Quartz 2.3.2, run from its own jar over the
corpus beside it (``fixtures/quartz``, which says how it was made). Two
things are asked of every case: that the evaluator's instants are Quartz's,
instant for instant, and that the time-zone database of this interpreter
reads the zone as the JDK's did that answered -- for where it does not,
the answer is the database's doing as much as the engine's, and the case
is not this machine's to judge.

Around the fixture, the rules are each written out as a calendar a reader
can check: a night a clock skips, a night it repeats, the last Friday, a
weekday nearest the 31st, and what Quartz does that its tutorial does not
tell. What Quartz refuses is refused.
"""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from dq import schedule
from dq.tests.import_support import run_with_every_extra_blocked
from dq.tests.test_spark_free import EXTRAS

FIXTURE = json.loads(
    (Path(__file__).parent / "fixtures" / "quartz" / "reference.json").read_text(
        encoding="utf-8"
    )
)
NEW_YORK = "America/New_York"
UTC = timezone.utc


def instants(expression, zone, start, **length):
    """Return what ``expression`` fires in ``zone`` from ``start`` -- a naive
    reading of that zone's clock -- for a span, as readings of the clock."""
    since = start.replace(tzinfo=ZoneInfo(zone))
    return [
        instant.astimezone(ZoneInfo(zone)).strftime("%m-%d %H:%M")
        for instant in schedule.Quartz(expression).fires(
            since, since + timedelta(**length), zone
        )
    ]


def changes(zone, since, until):
    """Return the instants at which ``zone`` changes its offset in a span, as
    this interpreter's database reads them, scanned as the fixture's were."""
    known = ZoneInfo(zone)
    # The fixture's span: from a day before the window to a day after it.
    moment, before, found = (
        since - timedelta(days=1),
        (since - timedelta(days=1)).astimezone(known).utcoffset(),
        [],
    )
    while moment < until + timedelta(days=1):
        moment += timedelta(minutes=15)
        offset = moment.astimezone(known).utcoffset()
        if offset != before:
            found.append(int(moment.timestamp()))
            before = offset
    return found


def calendars():
    """Return the fixture's calendars this interpreter's database can judge,
    and those it cannot, with why."""
    judged, not_judged = [], {}
    for expression, zone, since, until, offsets, known in FIXTURE["quartz_fired"]:
        here = changes(
            zone, datetime.fromtimestamp(since, UTC), datetime.fromtimestamp(until, UTC)
        )
        if here == known:
            judged.append((expression, zone, since, until, offsets))
        else:
            not_judged[zone] = (known, here)
    return judged, not_judged


# ------------------------------------------------------- held to Quartz itself


def test_g1_the_evaluator_answers_what_quartz_answers():
    """Every calendar the fixture holds: the same instants, instant for instant."""
    judged, _ = calendars()
    assert len(judged) == FIXTURE["calendars"], "the fixture's calendars, all of them"
    apart = []
    for expression, zone, since, until, offsets in judged:
        try:
            fires = schedule.Quartz(expression).fires(
                datetime.fromtimestamp(since, UTC),
                datetime.fromtimestamp(until, UTC),
                zone,
            )
        except schedule.NotQuartz as refused:
            apart.append(f"{expression!r} in {zone}: refused ({refused})")
            continue
        here = [int(fire.timestamp()) - since for fire in fires]
        if here != offsets:
            first = next(
                (i for i, (a, b) in enumerate(zip(here, offsets)) if a != b),
                min(len(here), len(offsets)),
            )
            apart.append(
                f"{expression!r} in {zone}: {len(here)} instants, Quartz {len(offsets)}; "
                f"first apart at #{first}"
            )
    assert not apart, "\n".join(apart[:10])
    assert sum(len(case[4]) for case in judged) == FIXTURE["instants"]


def test_this_interpreter_s_time_zone_database_reads_the_zones_as_the_fixture_s_jdk_did():
    """Where it does not, the calendars of that zone are not judged above:
    said here, so that it is seen and not passed in silence."""
    _judged, not_judged = calendars()
    if not_judged:
        zone, (known, here) = sorted(not_judged.items())[0]
        pytest.skip(
            f"the time-zone database of this interpreter reads {zone} otherwise than the "
            f"{FIXTURE['jdk']} that answered Quartz: it changes at {known}, this one at {here}"
        )
    assert FIXTURE["calendars"] > 0


def test_g1_what_quartz_refuses_is_refused_with_a_reason():
    assert FIXTURE["refused"] == len(FIXTURE["quartz_refused"])
    accepted = []
    for expression, _quartz_s_reason in FIXTURE["quartz_refused"]:
        try:
            schedule.Quartz(expression)
        except schedule.NotQuartz as refused:
            assert str(refused)
        else:
            accepted.append(expression)
    assert not accepted, accepted


@pytest.mark.parametrize(
    ("expression", "reason"),
    [
        ("0 0 12 * * *", "both a day-of-week AND a day-of-month"),
        ("0 0 12 ? * ?", "only be specified for Day-of-Month -OR-"),
        ("? 0 12 * * ?", "only be specified for Day-of-Month or Day-of-Week"),
        ("0 0 25 12 * * ?", "Hour values must be between 0 and 23"),
        ("0 0 12 32 * ?", "Day of month values must be between 1 and 31"),
        ("0 0 12 * 13 ?", "Month values must be between 1 and 12"),
        ("0 0 12 * * 8", "Day-of-Week values must be between 1 and 7"),
        ("0 0 12 * * 0", "Day-of-Week values must be between 1 and 7"),
        ("0 0 12 ? * 1L,3L", "'L' with other days of the week"),
        ("0 0 12 ? * 2#1,5#3", 'multiple "nth" days'),
        ("0 0 12 L-3,L * ?", "'L' and 'LW' with other days"),
        ("0 0 12", "Unexpected end of expression"),
        ("0 0 12 * * MONX", "both a day-of-week AND a day-of-month"),
        ("0 0 12 ? * DEC", "Invalid Day-of-Week value"),
        ("0 0 12 ? SUN *", "Invalid Month value"),
        ("0 0 12 ? * FRI#0", "A numeric value between 1 and 5"),
        ("0 0 12 ? * FRI#6", "A numeric value between 1 and 5"),
        ("0 0 12 0/90 * ?", "Increment > 31 : 90"),
        ("0 0 12 * * 0/90", "Increment > 7 : 90"),
        ("0 0 12 0/0 * ?", "Day of month values must be between 1 and 31"),
    ],
)
def test_each_way_of_being_refused_says_which(expression, reason):
    with pytest.raises(schedule.NotQuartz) as refused:
        schedule.Quartz(expression)
    assert reason in str(refused.value)


def test_an_expression_that_is_not_text_is_refused():
    with pytest.raises(schedule.NotQuartz):
        schedule.Quartz(None)


def test_a_refused_schedule_is_a_configuration_error_as_the_kernel_means_it():
    """As `HarvestError` is: the schedule is to be fixed, not the data, and
    a command that meets it exits 2. A limit set by the caller is not
    configuration."""
    from dq.exceptions import ConfigurationError, DQFrameworkError

    assert issubclass(schedule.NotQuartz, ConfigurationError)
    assert issubclass(schedule.NoTimeZone, ConfigurationError)
    assert not issubclass(schedule.TooManyFires, DQFrameworkError)


# --------------------------------------------------------- daylight saving time


def test_an_hour_that_is_skipped_is_skipped_whatever_its_minute():
    """New York, 2026-03-08: the clock jumps from 02:00 to 03:00. Quartz
    fires nothing inside the hour that is not there, and an hourly job
    fires 23 times that day."""
    night = datetime(2026, 3, 8)
    assert instants("0 0 2 * * ?", NEW_YORK, night, hours=24) == []
    assert instants("0 15 2 * * ?", NEW_YORK, night, hours=24) == []
    assert instants("0 30 2 * * ?", NEW_YORK, night, hours=24) == []
    assert instants("0 45 2 * * ?", NEW_YORK, night, hours=24) == []
    assert instants("0 30 2,3 * * ?", NEW_YORK, night, hours=24) == ["03-08 03:30"]
    assert instants("0 0 3 * * ?", NEW_YORK, night, hours=24) == ["03-08 03:00"]
    hourly = instants("0 0 * * * ?", NEW_YORK, night, hours=24)
    assert len(hourly) == 23
    assert hourly[:3] == ["03-08 00:00", "03-08 01:00", "03-08 03:00"]


def test_an_hour_that_comes_twice_fires_once_at_the_later_instant():
    """New York, 2026-11-01: the clock falls from 02:00 to 01:00. The
    hourly job fires 24 times, and 01:00 once -- at 06:00 UTC, which is
    01:00 with the later of the hour's two offsets."""
    night = datetime(2026, 11, 1, tzinfo=ZoneInfo(NEW_YORK))
    fires = schedule.Quartz("0 0 * * * ?").fires(
        night, night + timedelta(hours=24), NEW_YORK
    )
    assert len(fires) == 24
    one = [fire for fire in fires if fire.astimezone(ZoneInfo(NEW_YORK)).hour == 1]
    assert one == [datetime(2026, 11, 1, 6, 0, tzinfo=UTC)]


def test_the_instant_of_a_thirty_minute_jump_exists():
    """Lord Howe moves by half an hour, at 02:00: the clock reads 02:00 for
    the one instant of the jump, then 02:30. A job at 02:00 fires."""
    assert instants(
        "0 0 2 * * ?", "Australia/Lord_Howe", datetime(2026, 4, 5), hours=24
    ) == ["04-05 02:00"]


def test_the_answers_are_utc_and_compare_honestly():
    """A reading that exists twice is one instant with either of two
    offsets behind it, and Python answers ``==`` falsely for two datetimes
    that name it in different zones. So the answers are in UTC."""
    night = datetime(2026, 11, 1, tzinfo=ZoneInfo(NEW_YORK))
    (one,) = [
        fire
        for fire in schedule.Quartz("0 30 1 * * ?").fires(
            night, night + timedelta(hours=24), NEW_YORK
        )
        if fire.astimezone(ZoneInfo(NEW_YORK)).hour == 1
    ]
    assert one.tzinfo == UTC
    assert one == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)


# ------------------------------------------------------------- what a day means


def test_l_alone_in_day_of_week_is_every_saturday():
    """Not the last Saturday: that is ``6L``."""
    april = datetime(2026, 4, 1)
    assert instants("0 0 0 ? * L", "UTC", april, days=30) == [
        "04-04 00:00",
        "04-11 00:00",
        "04-18 00:00",
        "04-25 00:00",
    ]
    assert instants("0 0 0 ? * 6L", "UTC", april, days=30) == ["04-24 00:00"]


def test_a_nearest_weekday_fire_on_the_instant_asked_from_is_not_stepped_over():
    """Quartz's walk keeps the milliseconds of the instant it is asked from,
    and asked from just before such a fire -- a window that begins on it --
    steps over it. Whole seconds are kept here: the fire is answered."""
    asked = datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC)
    assert schedule.Quartz("0 0 0 1W * ?").next_after(asked, "UTC") == datetime(
        2026, 1, 1, tzinfo=UTC
    )
    first, *_ = schedule.Quartz("0 0 0 1W * ?").fires(
        datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 3, 1, tzinfo=UTC), "UTC"
    )
    assert first == datetime(2026, 1, 1, tzinfo=UTC)


def test_the_weekday_nearest_a_day_never_leaves_the_month():
    """2026-03-01 is a Sunday: ``1W`` is Monday the 2nd."""
    assert instants("0 0 0 1W * ?", "UTC", datetime(2026, 3, 1), days=31) == [
        "03-02 00:00"
    ]


@pytest.mark.parametrize(
    ("month", "fires"),
    [
        (datetime(2027, 4, 1), ["04-30 00:00"]),  # the next month begins on a Saturday
        (datetime(2026, 4, 1), []),  # it begins on a Friday
        (
            datetime(2026, 5, 1),
            ["05-29 00:00"],
        ),  # the 31st is a Sunday: Friday the 29th
    ],
)
def test_31w_in_a_month_of_thirty_days_fires_only_when_the_next_month_begins_on_a_saturday(
    month, fires
):
    """Quartz reads the day past the month's end as the next month's first
    days, and finds a Saturday there. A scheduler running Quartz does the
    same, so this does too."""
    assert instants("0 0 0 31W * ?", "UTC", month, days=31) == fires


def test_a_fifth_weekday_that_a_month_lacks_fires_nothing():
    assert instants("0 15 10 ? * 4#5", "UTC", datetime(2026, 3, 1), days=31) == []
    assert instants("0 15 10 ? * 4#5", "UTC", datetime(2026, 4, 1), days=30) == [
        "04-29 10:15"
    ]


# --------------------------------------------- what Quartz does and does not tell


def test_a_weekday_mark_belongs_to_the_whole_field_and_its_first_day():
    """``1W,15`` is read; it fires on the weekday nearest the 1st, and never
    on the 15th. ``1-15W`` is read as every day from the 1st to the 15th."""
    year = datetime(2026, 1, 1)
    assert instants("0 0 0 1W,15 * ?", "UTC", year, days=92) == [
        "01-01 00:00",
        "02-02 00:00",
        "03-02 00:00",
        "04-01 00:00",
    ]
    assert instants("0 0 0 1-15W * ?", "UTC", year, days=31) == [
        f"01-{day:02d} 00:00" for day in range(1, 16)
    ]


def test_an_nth_day_mark_belongs_to_the_field_s_first_day():
    """``MON,FRI#3`` fires on the third Monday; the Friday is not looked at."""
    assert instants("0 0 0 ? * MON,FRI#3", "UTC", datetime(2026, 1, 1), days=120) == [
        "01-19 00:00",
        "02-16 00:00",
        "03-16 00:00",
        "04-20 00:00",
    ]
    assert instants("0 0 0 ? * MON,FRI", "UTC", datetime(2026, 1, 1), days=7) == [
        "01-02 00:00",
        "01-05 00:00",
    ]


def test_a_range_that_runs_backwards_goes_round():
    assert instants("0 0 0 5-1 * ?", "UTC", datetime(2026, 2, 1), days=28) == (
        ["02-01 00:00"] + [f"02-{day:02d} 00:00" for day in range(5, 29)]
    )
    assert instants("0 0 0 ? * 7-2", "UTC", datetime(2026, 1, 1), days=7) == [
        "01-03 00:00",
        "01-04 00:00",
        "01-05 00:00",
    ]


def test_an_expression_is_read_without_regard_to_case_and_a_name_by_three_letters():
    assert instants("0 0 0 l * ?", "UTC", datetime(2026, 2, 1), days=28) == [
        "02-28 00:00"
    ]
    assert instants("0 0 0 ? * mon-fri", "UTC", datetime(2026, 3, 2), days=7) == [
        f"03-{day:02d} 00:00" for day in range(2, 7)
    ]
    assert instants(
        "0 0 0 1 SEPTEMBER,DEC ?", "UTC", datetime(2026, 8, 1), days=153
    ) == [
        "09-01 00:00",
        "12-01 00:00",
    ]


def test_a_step_is_checked_where_quartz_checks_it():
    """After a ``*`` or a number a step too large for its field is refused,
    and the step is named before the value. On a range it is not checked at
    all: ``1-31/90`` fires on the 1st, and a step of zero leaves a range
    its first value alone."""
    hour = datetime(2026, 1, 1, tzinfo=UTC)
    for expression, days in (
        ("0 0 0 1-31/90 * ?", [1]),
        ("0 0 0 1-31/0 * ?", [1]),
        ("0 0 0 1-31/15 * ?", [1, 16, 31]),
    ):
        fires = schedule.Quartz(expression).fires(
            hour, hour + timedelta(days=31), "UTC"
        )
        assert [fire.day for fire in fires] == days, expression
    with pytest.raises(schedule.NotQuartz, match="Increment > 24 : 90"):
        schedule.Quartz("0 0 0/90 * * ?")
    with pytest.raises(schedule.NotQuartz, match="Increment > 12 : 90"):
        schedule.Quartz("0 0 0 1 */90 ?")


# ---------------------------------------------------------------- what is asked


def test_a_window_that_ends_before_it_begins_holds_nothing():
    since = datetime(2026, 1, 1, tzinfo=UTC)
    quartz = schedule.Quartz("0 0 12 * * ?")
    assert quartz.fires(since, since, "UTC") == []
    assert quartz.fires(since, since - timedelta(days=1), "UTC") == []


def test_the_first_instant_of_a_window_is_in_and_the_last_is_out():
    noon = datetime(2026, 3, 1, 12, tzinfo=UTC)
    fires = schedule.Quartz("0 0 12 * * ?").fires(noon, noon + timedelta(days=3), "UTC")
    assert fires == [noon, noon + timedelta(days=1), noon + timedelta(days=2)]


def test_an_expression_that_never_fires_is_answered_never():
    quartz = schedule.Quartz("0 0 0 30 2 ?")
    since = datetime(2026, 1, 1, tzinfo=UTC)
    assert quartz.fires(since, since + timedelta(days=365), "UTC") == []
    assert quartz.next_after(since, "UTC") is None


def test_next_after_answers_the_first_instant_after_one():
    noon = datetime(2026, 3, 1, 12, tzinfo=UTC)
    quartz = schedule.Quartz("0 0 12 * * ?")
    assert quartz.next_after(noon, "UTC") == noon + timedelta(days=1)
    assert quartz.next_after(noon - timedelta(microseconds=1), "UTC") == noon
    assert quartz.next_after(
        noon + timedelta(microseconds=1), "UTC"
    ) == noon + timedelta(days=1)


def test_more_fires_than_asked_for_is_refused():
    since = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(schedule.TooManyFires, match="more than 47"):
        schedule.Quartz("0 0 * * * ?").fires(
            since, since + timedelta(days=3), "UTC", most=47
        )
    assert (
        len(
            schedule.Quartz("0 0 * * * ?").fires(
                since, since + timedelta(days=2), "UTC", most=48
            )
        )
        == 48
    )


def test_a_naive_bound_is_refused():
    with pytest.raises(ValueError, match="aware"):
        schedule.Quartz("0 0 12 * * ?").fires(
            datetime(2026, 1, 1), datetime(2026, 1, 2), "UTC"
        )


def test_a_zone_that_is_not_known_is_refused():
    since = datetime(2026, 1, 1, tzinfo=UTC)
    with pytest.raises(schedule.NoTimeZone, match="Mars/Olympus_Mons"):
        schedule.Quartz("0 0 12 * * ?").fires(
            since, since + timedelta(days=1), "Mars/Olympus_Mons"
        )


def test_a_zone_may_be_given_as_itself():
    since = datetime(2026, 1, 1, tzinfo=UTC)
    quartz = schedule.Quartz("0 0 12 * * ?")
    by_name = quartz.fires(since, since + timedelta(days=2), "Asia/Kolkata")
    by_zone = quartz.fires(since, since + timedelta(days=2), ZoneInfo("Asia/Kolkata"))
    assert by_name == by_zone and len(by_name) == 2


def test_an_expression_read_once_answers_many_windows():
    quartz = schedule.Quartz("0 15 10 ? * MON-FRI")
    since = datetime(2026, 3, 2, tzinfo=UTC)
    assert len(quartz.fires(since, since + timedelta(days=7), "UTC")) == 5
    assert (
        len(quartz.fires(since + timedelta(days=30), since + timedelta(days=37), "UTC"))
        == 5
    )


# --------------------------------------------------------- what it needs to run


def test_g2_the_evaluator_needs_no_package():
    """In a child process where every extra is forbidden, it imports and
    answers."""
    done = run_with_every_extra_blocked(
        "from dq import schedule\n"
        "from datetime import datetime, timezone\n"
        "fires = schedule.Quartz('0 0 12 * * ?').fires("
        "datetime(2026, 1, 1, tzinfo=timezone.utc), "
        "datetime(2026, 1, 4, tzinfo=timezone.utc), 'UTC')\n"
        "assert len(fires) == 3, fires\n",
        EXTRAS,
    )
    assert done.returncode == 0, done.stderr
