# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The corpus of Quartz cases: what is asked of the engine and of the evaluator.

    python corpus.py            writes cases.tsv (expression, zone, from, until)

A case is a line ``expression<TAB>zone<TAB>from-epoch-ms<TAB>until-epoch-ms``:
what does the expression fire in that zone, in ``[from, until)``?
``ask_quartz.py`` asks Quartz, and keeps its answers as ``reference.json``,
the fixture of ``dq/tests/test_schedule.py``.

Four kinds of case:

* the tutorial's eleven examples and every form a field may take, each
  over two years, so that every month's ``L``, ``W`` and ``#`` is met --
  with what Quartz refuses, which the evaluator must refuse as well;
* the eighteen hours around each change of offset in 2026 in eleven zones
  -- three before and fifteen after -- for ten schedules, so that even
  one that fires every five minutes is held whole, with the hour a clock
  skips and the hour it repeats inside the window;
* four more schedules over two years in three of those zones;
* ``28W`` to ``31W`` month by month for three years: the months too short
  for the day are where Quartz's own answer is not the tutorial's.

The windows of the changes are found from the time-zone database of the
machine this runs on: the instants of 2026 at which a zone's offset
changes. Where that database places a change elsewhere than the one that
answered -- Morocco's are set by a calendar no rule predicts, and each
database guesses ahead by hand -- the answer stands with the change it
was given, and ``reference.json`` names the zone.
"""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

YEAR = datetime(2026, 1, 1, tzinfo=timezone.utc)
TWO_YEARS = 731

#: The tutorial's own examples.
TUTORIAL = [
    "0 0 12 * * ?",
    "0 0/5 14,18 * * ?",
    "0 0-5 14 * * ?",
    "0 10,44 14 ? 3 WED",
    "0 15 10 ? * MON-FRI",
    "0 15 10 L * ?",
    "0 15 10 L-2 * ?",
    "0 15 10 ? * 6L",
    "0 15 10 ? * 6#3",
    "0 0 12 1/5 * ?",
    "0 11 11 11 11 ?",
]

#: Every form a field may take.
FORMS = [
    "0 15 10 ? * mon-fri",
    "0 15 10 ? * mon-fri 2026",
    "0 15,30,45 8 ? * MON-WED,FRI",
    "0 */20 8-17 ? * *",
    "0 1/20 8 ? * *",
    "0 0,15,30,45 8-10/2 ? * *",
    "0 0 0 ? JAN,MAR,JUL * *",
    "0 0 0 ? 1,3,7-9/2 *",
    "0 0 0 15W * ?",
    "0 0 0 1W * ?",
    "0 0 0 31W * ?",
    "0 0 0 LW * ?",
    "0 0 0 ? * L",
    "0 0 0 ? * 2L",
    "0 0 0 ? * 2#1",
    "0 0 0 ? * 4#5",
    "0 0 0 ? * 7#1",
    "0 0 0 29 2 ? 2028",
    "0 0 0 29 2 ? 2026-2030",
    "0 0 0 ? * 1-7",
    "59 59 23 31 12 ? 2026",
    "0 0 0 1 1 ? 2027",
    "15/15 0 12 1,15 * ?",
    "0-30/10 0 12 1,15 * ?",
    "0 0 0 30 2 ?",
    "0 0 0 31 4 ?",
    # What Quartz does and its tutorial does not tell.
    "0 0 0 1W,15 * ?",  # a weekday mark belongs to the field's first day
    "0 0 0 1W,15W * ?",
    "0 0 0 1-15W * ?",  # a range with the mark is the range
    "0 0 0 15-31W * ?",
    "0 0 0 L-3W * ?",  # the weekday nearest the third-to-last day
    "0 0 0 ? * MON,FRI#3",  # an nth-day mark belongs to the first day
    "0 0 0 ? * 6#3,1",
    "0 0 0 ? * 1L",
    "0 0 0 ? * FRIL",
    "0 0 0 5-1 * ?",  # a range that runs backwards goes round
    "0 0 0 25-5 * ?",
    "0 0 0 31-1 * ?",
    "0 0 0 5-1/2 * ?",
    "0 0 0 * * 7-2",
    "0 0 0 ? * SAT-MON",
    "0 0 20-2 * * ?",
    "0 0 0 * 11-2 ?",
    "0 0 0 ? JAN-MAR *",
    "0 0 0 l * ?",  # case is ignored
    "0 0 0 lw * ?",
    "0 0 0 ? * mon-fri",
    "0 0 0 ? SEPTEMBER,DEC *",  # a name by its first three letters
    "0 0 0 1-31/0 * ?",  # a step of zero on a range: its first value alone
    "0 0 0 1-31/90 * ?",  # a step too large is not checked on a range
    "0 0 0 */105 * ?",  # a step of three digits after a star
    "0 0 0 1,*,15 * ?",
    "0 0 0 /10 * ?",  # a step with no star before it
]

#: What Quartz refuses, with what it says.
REFUSED = [
    "0 0 12 * * *",
    "0 0 12 ? * ?",
    "? 0 12 * * ?",
    "0 0 12 ? JAN ?",
    "0 25 12 * * ?",
    "0 0 12 32 * ?",
    "0 0 12 * 13 ?",
    "0 0 12 * * 8",
    "0 0 12 * * MONX",
    "0 0 12 * * ?",
    "0 60 12 * * ?",
    "0 0 12 0 * ?",
    "0 0 12 * * 1L,3L",
    "0 0 12 * * 2#1,5#3",
    "0 0 12 1,15,L * ?",
    "0 0 12 L-3,L * ?",
    "0 0 12 1W,15 * ?",
    "0 0 12 1-15W * ?",
    "0 0 12 0/0 * ?",
    "0 0 12 5-1 * ?",
    "",
    "0  0 12 * * ?",
    "0 0 12 * * ? 1969",
    "0 0 12 * * ? 2200",
    "0 0 12 ? * MO",
    "0 0 12 ? * DEC",
    "0 0 12 ? SUN *",
    "0 0 12 L-31 * ?",
    "0 0 12 ? * 6#3,1#2",
    "0 0 12 ? * L,3",
    "0 0 12 ? * 1L,3L",
    "0 0 12 * * 2",
    "0 0 12 1W,15 *",
    "0 0 12 1/0 * ?",
    "0 0 12 ? * 1#1",
    "0 0 12 ? * FRI#x",
    "0 0 0 1 1 ? 2026-2025",
]

#: Zones that shift by an hour, by thirty minutes, by forty-five, at
#: midnight, and one that never shifts.
ZONES = [
    "America/New_York",
    "Europe/London",
    "Europe/Berlin",
    "Australia/Lord_Howe",
    "Australia/Sydney",
    "Pacific/Chatham",
    "America/Santiago",
    "Asia/Tehran",
    "Africa/Casablanca",
    "Asia/Kolkata",
    "UTC",
]

#: Ten schedules around a shift: on the hour and at the half, at the hours
#: a shift touches, every five minutes, every fifteen, and at midnight.
AROUND = [
    "0 0 * * * ?",
    "0 30 * * * ?",
    "0 0 0 * * ?",
    "0 30 1 * * ?",
    "0 15 2 * * ?",
    "0 45 2 * * ?",
    "0 0 3 * * ?",
    "0 0/15 * * * ?",
    "0 0/5 2-3 * * ?",
    "0 59 23 * * ?",
]


def shifts(zone):
    """Return the instants of 2026 at which ``zone`` changes its offset."""
    instants = []
    moment = YEAR
    end = datetime(2027, 1, 1, tzinfo=timezone.utc)
    before = moment.astimezone(ZoneInfo(zone)).utcoffset()
    while moment < end:
        moment += timedelta(minutes=15)
        offset = moment.astimezone(ZoneInfo(zone)).utcoffset()
        if offset != before:
            instants.append(moment)
            before = offset
    return instants


def cases():
    """Yield every case: ``(expression, zone, from_ms, until_ms)``."""
    for expression in TUTORIAL + FORMS:
        yield expression, "UTC", _ms(YEAR), _ms(YEAR + timedelta(days=TWO_YEARS))
    for expression in REFUSED:
        yield expression, "UTC", _ms(YEAR), _ms(YEAR + timedelta(days=2))
    for zone in ZONES:
        for shift in shifts(zone):
            for expression in AROUND:
                yield expression, zone, _ms(shift - timedelta(hours=3)), _ms(
                    shift + timedelta(hours=15)
                )
    for expression in (
        "0 30 2 1 * ?",
        "0 0 3 L * ?",
        "0 0 2 ? * SUN",
        "0 0 2 ? * MON-FRI",
    ):
        for zone in ("America/New_York", "Europe/London", "Asia/Kolkata"):
            start = YEAR.astimezone(ZoneInfo(zone))
            yield expression, zone, _ms(start), _ms(start + timedelta(days=TWO_YEARS))
    for number in (28, 29, 30, 31):
        for year in (2026, 2027, 2028):
            for month in range(1, 13):
                first = datetime(year, month, 1, tzinfo=timezone.utc)
                following = datetime(
                    year + (month == 12), month % 12 + 1, 1, tzinfo=timezone.utc
                )
                yield f"0 0 0 {number}W * ?", "UTC", _ms(first), _ms(following)


def _ms(moment):
    return int(moment.timestamp() * 1000)


if __name__ == "__main__":
    import sys

    for expression, zone, since, until in cases():
        print(f"{expression}\t{zone}\t{since}\t{until}", file=sys.stdout)
