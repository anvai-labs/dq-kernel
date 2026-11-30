# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Quartz cron expressions, evaluated in a time zone.

Databricks schedules a job with a Quartz cron expression and a time zone
(``CronSchedule.quartz_cron_expression`` and ``timezone_id``), and Quartz
is what runs it. So this answers as Quartz answers. It is a port of
``org.quartz.CronExpression`` from the Quartz Scheduler 2.3.2
(https://www.quartz-scheduler.org/), which is licensed under the Apache
License, Version 2.0, as this package is. The reading of an expression and
the walk to its next fire keep the engine's structure, so that every
answer is the engine's own -- what its tutorial tells and what it does
not:

* An expression is read without regard to case: ``mon-fri`` is
  ``MON-FRI``, and ``l`` in day-of-month is ``L``.
* A name is read by its first three letters: ``SEPTEMBER`` is September.
* ``W`` is a mark on the whole day-of-month field, which the walk then
  applies to the field's first day: ``1W,15`` fires on the weekday nearest
  the 1st and never on the 15th, and ``1-15W`` on every day from the 1st
  to the 15th. ``L`` may not share its field with another day: refused.
* ``nL`` and ``n#m`` are marks of that kind on the day-of-week field:
  ``MON,FRI#3`` fires on the third Monday.
* A range that runs backwards goes round: ``5-1`` in day-of-month is the
  5th to the 31st and the 1st.
* A day beyond a month's end is read as the next month's first days:
  ``31W`` in a month of thirty days fires on the 30th when the next month
  begins on a Saturday, and otherwise on nothing.

What is refused is what Quartz refuses, since Quartz is what Databricks
runs: a value out of its field's range, ``?`` anywhere but in a day field
or in both, a day-of-month and a day-of-week both given -- ``*`` counts as
given --, ``L`` in a list, and more than one ``#``. ``NotQuartz`` carries the
reason. A step is checked where Quartz checks it: after a ``*`` or a
number, and not on a range -- ``1-31/90`` fires on the 1st, and a step of
zero leaves a range its first value alone.

*Held to Quartz itself.* The answers were compared, instant for instant,
with those of Quartz 2.3.2 run from its own jar over a corpus -- every
form the syntax allows, the tutorial's examples over two years, the months
too short for ``28W`` to ``31W``, and the hours around each
daylight-saving shift of 2026 in eleven zones. The corpus and Quartz's
answers are the fixtures of ``dq/tests/test_schedule.py``, with how they
were made.

*Daylight saving time*, as Quartz answers it, which is as Java's calendar
reads a clock. A reading of the clock that does not exist -- the hour a
clock skips -- is read with the offset from before the jump, which puts it
an hour after where the clock now stands: inside the skipped hour nothing
fires, whatever the minute. A reading that exists twice -- the hour a
clock repeats -- is the later of its two instants, and so fires once. An
hourly job of New York fires 23 times on the one night and 24 on the
other.

The instants ``fires`` returns are in UTC. Not in the zone: a reading that
exists twice is one instant with either of two offsets behind it, and
Python answers ``==`` falsely for two datetimes that name it in different
zones. In UTC an instant has one spelling.

The module is the standard library only: ``datetime``, ``calendar`` and
``zoneinfo``. The time-zone rules are those of the interpreter's own
database, so an answer changes when a government changes a clock and the
database is updated, as it would on the platform.
"""

from __future__ import annotations

import calendar
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dq.exceptions import ConfigurationError

#: The fields of an expression, in order.
SECOND, MINUTE, HOUR, MONTH_DAY, MONTH, WEEK_DAY, YEAR = range(7)
#: A clock's fields, with the month from zero as Java's calendar keeps it.
_YEAR, _MONTH, _DAY, _HOUR, _MINUTE, _SECOND = range(6)

#: What ``*`` and ``?`` leave in a field's set.
_EVERY, _UNSPECIFIED = 99, 98

#: Quartz stops looking this many years ahead of the year it is loaded in.
_HORIZON = datetime.now().year + 100

#: Each field's least and greatest value, and the number by which a range
#: that runs backwards is folded.
_BOUNDS = {
    SECOND: (0, 59, 60),
    MINUTE: (0, 59, 60),
    HOUR: (0, 23, 24),
    MONTH_DAY: (1, 31, 31),
    MONTH: (1, 12, 12),
    WEEK_DAY: (1, 7, 7),
    YEAR: (1970, _HORIZON, 0),
}
#: The greatest step a field takes.
_STEP = {SECOND: 59, MINUTE: 59, HOUR: 23, MONTH_DAY: 31, WEEK_DAY: 7, MONTH: 12}
#: The fields that count from one, where a fold to zero is the field's last.
_FROM_ONE = (MONTH_DAY, MONTH, WEEK_DAY)

_MONTHS = (
    "JAN",
    "FEB",
    "MAR",
    "APR",
    "MAY",
    "JUN",
    "JUL",
    "AUG",
    "SEP",
    "OCT",
    "NOV",
    "DEC",
)
_WEEKDAYS = ("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT")
_SUNDAY, _SATURDAY = 1, 7

_A_SECOND = timedelta(seconds=1)
_LAST = re.compile(r"L-[0-9]*[W]?")
_DIGITS = re.compile(r"[0-9]+")


class NotQuartz(ConfigurationError):
    """An expression Quartz refuses, with Quartz's reason.

    A configuration error, as the kernel means it: the schedule is to be
    fixed, not the data, and a command that meets it exits 2.
    """


class NoTimeZone(ConfigurationError):
    """A time zone the interpreter's database does not know: to be fixed."""


class TooManyFires(ValueError):
    """More fires were asked for than ``most`` allows: the caller's to fix."""


def _digits(text):
    """Return the number ``text`` begins with and how many digits it has."""
    found = _DIGITS.match(text)
    return (int(found.group()), found.end()) if found else (0, 0)


def _tail(values, least):
    """Return the set's values from ``least`` upward, least first."""
    return sorted(value for value in values if value >= least)


def _last_day(month, year):
    return calendar.monthrange(year, month)[1]


def _zone(zone):
    """Return a zone given by name as the ``zoneinfo`` database knows it."""
    if isinstance(zone, str):
        try:
            return ZoneInfo(zone)
        except ZoneInfoNotFoundError:
            raise NoTimeZone(
                f"no time zone named {zone!r} in this interpreter's database"
            ) from None
    return zone


def _aware(*instants):
    for instant in instants:
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError(
                "since and until must be aware: instants, not readings of a clock"
            )


def _instant(reading, zone):
    """Return the instant of a reading of the clock in ``zone``, in UTC, as
    Java's calendar reads it: with the offset from before a jump where the
    reading does not exist, and the later instant where it exists twice.

    In UTC on purpose. A datetime with the zone pinned onto a reading keeps
    the offset it was built with: asked to convert into that same zone it
    changes nothing, and a reading that does not exist reads as itself.
    """
    first = reading.replace(tzinfo=zone, fold=0)
    second = reading.replace(tzinfo=zone, fold=1)
    if first.utcoffset() == second.utcoffset():
        return first.astimezone(timezone.utc)
    back = first.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None)
    return (second if back == reading else first).astimezone(timezone.utc)


class _Clock:
    """The clock of a zone as Java's lenient calendar keeps it.

    A field may be set out of range; it is read back -- every field is --
    from the instant the fields name, so that a 32nd day is the next
    month's 1st or 2nd, and an hour that does not exist reads as the hour
    after the jump.
    """

    def __init__(self, zone, fields=None):
        self.zone = zone
        self.fields = fields

    def read(self, instant):
        """Set the clock to a UTC ``instant``, to the second."""
        said = instant.astimezone(self.zone)
        self.fields = [
            said.year,
            said.month - 1,
            said.day,
            said.hour,
            said.minute,
            said.second,
        ]

    def set(self, field, value):
        self.fields[field] = value

    def get(self, field):
        self._settle()
        return self.fields[field]

    def weekday(self):
        """Return the day of the week, as Quartz numbers it: 1 a Sunday."""
        self._settle()
        return (
            datetime(
                self.fields[_YEAR], self.fields[_MONTH] + 1, self.fields[_DAY]
            ).weekday()
            + 1
        ) % 7 + 1

    def instant(self):
        self._settle()
        year, month, day, hour, minute, second = self.fields
        return _instant(datetime(year, month + 1, day, hour, minute, second), self.zone)

    def _settle(self):
        year, month, day, hour, minute, second = self.fields
        year, month = year + month // 12, month % 12
        reading = datetime(year, month + 1, 1) + timedelta(
            days=day - 1, hours=hour, minutes=minute, seconds=second
        )
        said = _instant(reading, self.zone).astimezone(self.zone)
        self.fields = [
            said.year,
            said.month - 1,
            said.day,
            said.hour,
            said.minute,
            said.second,
        ]


def _start_of_day(clock, day, month, year=None):
    """Set the clock to the first second of a day."""
    clock.set(_SECOND, 0)
    clock.set(_MINUTE, 0)
    clock.set(_HOUR, 0)
    clock.set(_DAY, day)
    clock.set(_MONTH, month - 1)
    if year is not None:
        clock.set(_YEAR, year)


class Quartz:
    """One Quartz cron expression, read and ready to be asked of a zone."""

    def __init__(self, expression):
        """Read ``expression``.

        Raises:
            NotQuartz: For what Quartz refuses, with the reason.
        """
        if not isinstance(expression, str):
            raise NotQuartz("an expression is text")
        self.expression = " ".join(expression.upper().split())
        self._sets = [set() for _ in range(7)]
        self._last_of_month = self._nearest_weekday = self._last_of_week = False
        self._last_offset = 0
        self._nth_of_week = 0
        field = SECOND
        for text in self.expression.split():
            if field > YEAR:
                break
            self._refuse_listed(text, field)
            for item in text.split(","):
                self._read(item, field)
            field += 1
        if field <= WEEK_DAY:
            raise NotQuartz("Unexpected end of expression")
        if field <= YEAR:
            self._place(_EVERY, -1, 0, YEAR)
        # A last day is a mark, not a day: the field's set may rightly be empty.
        for name, values in zip(
            ("second", "minute", "hour", "day-of-month", "month", "day-of-week"),
            self._sets,
        ):
            if not values and not (name == "day-of-month" and self._last_of_month):
                raise NotQuartz(f"the {name} field names no value")
        if all(_UNSPECIFIED not in self._sets[day] for day in (MONTH_DAY, WEEK_DAY)):
            raise NotQuartz(
                "Support for specifying both a day-of-week AND a day-of-month parameter "
                "is not implemented"
            )

    # ------------------------------------------------------------ the reading

    def _refuse_listed(self, text, field):
        """Refuse what Quartz refuses of a whole field before its items are read."""
        listed = len(text) > 1 and "," in text
        if field == MONTH_DAY and "L" in text and listed:
            raise NotQuartz(
                "Support for specifying 'L' and 'LW' with other days of the month is not implemented"
            )
        if field == WEEK_DAY and "L" in text and listed:
            raise NotQuartz(
                "Support for specifying 'L' with other days of the week is not implemented"
            )
        if field == WEEK_DAY and text.count("#") > 1:
            raise NotQuartz(
                'Support for specifying multiple "nth" days is not implemented'
            )

    def _read(self, text, field):
        """Read one comma-separated item of ``field``, as Quartz reads it."""
        if not text:
            return
        first = text[0]
        if (
            "A" <= first <= "Z"
            and text not in ("L", "LW")
            and not _LAST.fullmatch(text)
        ):
            self._named(text, field)
        elif first == "?":
            self._question_mark(text, field)
        elif first in "*/":
            self._every_or_step(text, field)
        elif first == "L":
            self._last(text, field)
        elif first.isdigit():
            value, width = _digits(text)
            self._after_number(text[width:], value, field)
        else:
            raise NotQuartz("Unexpected character: " + first)

    def _question_mark(self, text, field):
        if len(text) > 2 and text[1] != " ":
            raise NotQuartz("Illegal character after '?': " + text[1])
        if field not in (WEEK_DAY, MONTH_DAY):
            raise NotQuartz(
                "'?' can only be specified for Day-of-Month or Day-of-Week."
            )
        if (
            field == WEEK_DAY
            and not self._last_of_month
            and max(self._sets[MONTH_DAY]) == _UNSPECIFIED
        ):
            raise NotQuartz(
                "'?' can only be specified for Day-of-Month -OR- Day-of-Week."
            )
        self._place(_UNSPECIFIED, -1, 0, field)

    def _every_or_step(self, text, field):
        """Read ``*``, ``*/15``, ``/10`` -- a step with or without its star --
        and what Quartz makes of ``*15``: the star."""
        if text == "*":
            self._place(_EVERY, -1, 0, field)
            return
        if text[0] == "/" and (len(text) == 1 or text[1] in " \t"):
            raise NotQuartz("'/' must be followed by an integer.")
        step, digits = 1, None
        if text[0] == "/":
            digits = text[1:]
        elif text[1:2] == "/":
            digits = text[2:]
        if digits is not None:
            if not digits[:1].isdigit():
                raise NotQuartz("Unexpected end of string.")
            step = _digits(digits)[0]
            self._check_step(step, field)
        self._place(_EVERY, -1, step, field)

    def _check_step(self, step, field):
        if field in _STEP and step > _STEP[field]:
            raise NotQuartz(f"Increment > {_BOUNDS[field][2]} : {step}")

    def _last(self, text, field):
        """Read ``L``: the last day, a Saturday, ``L-3``, ``LW``, ``L-3W``."""
        if field == MONTH_DAY:
            self._last_of_month = True
        elif field == WEEK_DAY:
            self._place(_SATURDAY, _SATURDAY, 0, field)
        rest = text[1:]
        if field == MONTH_DAY and rest.startswith("-"):
            self._last_offset, width = _digits(rest[1:])
            if self._last_offset > 30:
                raise NotQuartz("Offset from last day must be <= 30")
            rest = rest[1 + width :]
        if field == MONTH_DAY and rest.startswith("W"):
            self._nearest_weekday = True

    def _named(self, text, field):
        """Read an item that begins with a name."""
        if len(text) < 3:
            raise NotQuartz(f"a name has three letters: {text!r}")
        start = self._name_number(text[:3], field)
        stop, rest = -1, text[3:]
        if field in (MONTH, WEEK_DAY) and rest.startswith("-"):
            if len(rest) < 4:
                raise NotQuartz(f"a name has three letters: {rest[1:]!r}")
            stop = self._name_number(rest[1:4], field)
        elif field == WEEK_DAY and rest.startswith("#"):
            self._nth_of_week = self._nth(rest[1:])
        elif field == WEEK_DAY and rest.startswith("L"):
            self._last_of_week = True
        self._place(start, stop, 1 if stop != -1 else 0, field)

    def _name_number(self, name, field):
        names = {MONTH: _MONTHS, WEEK_DAY: _WEEKDAYS}.get(field)
        if names is None:
            raise NotQuartz(f"Illegal characters for this position: '{name}'")
        if name not in names:
            raise NotQuartz(
                f"Invalid {'Month' if field == MONTH else 'Day-of-Week'} value: '{name}'"
            )
        return names.index(name) + 1

    def _nth(self, text):
        """Return the number after ``#``: from 1 to 5."""
        if not text.isdigit() or not 1 <= int(text) <= 5:
            raise NotQuartz(
                "A numeric value between 1 and 5 must follow the '#' option"
            )
        return int(text)

    def _after_number(self, rest, value, field):
        """Read what follows a number: nothing, ``L``, ``W``, ``#`` or a range."""
        if not rest:
            self._place(value, -1, -1, field)
        elif rest[0] == "L":
            if field != WEEK_DAY:
                raise NotQuartz("'L' option is not valid here")
            if not 1 <= value <= 7:
                raise NotQuartz("Day-of-Week values must be between 1 and 7")
            self._last_of_week = True
            self._sets[field].add(value)
        elif rest[0] == "W":
            if field != MONTH_DAY:
                raise NotQuartz("'W' option is not valid here")
            if value > 31:
                raise NotQuartz(
                    "The 'W' option does not make sense with values larger than 31 "
                    "(max number of days in a month)"
                )
            self._nearest_weekday = True
            self._sets[field].add(value)
        elif rest[0] == "#":
            if field != WEEK_DAY:
                raise NotQuartz("'#' option is not valid here.")
            self._nth_of_week = self._nth(rest[1:])
            self._sets[field].add(value)
        elif rest[0] == "-":
            self._range(rest[1:], value, field)
        elif rest[0] == "/":
            if not rest[1:].isdigit():
                raise NotQuartz("'/' must be followed by an integer.")
            step = _digits(rest[1:])[0]
            self._check_step(step, field)
            self._place(value, -1, step, field)
        else:
            self._place(value, -1, 0, field)

    def _range(self, text, value, field):
        """Read a range's end, and its step where it has one."""
        if not text[:1].isdigit():
            raise NotQuartz("a range's end is a number")
        end, width = _digits(text)
        step = 1
        stepped = text[width:]
        if stepped.startswith("/"):
            if not stepped[1:].isdigit():
                raise NotQuartz("'/' must be followed by an integer.")
            step = _digits(stepped[1:])[0]
        self._place(value, end, step, field)

    def _place(self, value, end, step, field):
        """Put a value, or a range, into its field's set -- folds and all."""
        low, high, around = _BOUNDS[field]
        if (
            field in (SECOND, MINUTE)
            and (value < 0 or value > 59 or end > 59)
            and value != _EVERY
        ):
            raise NotQuartz("Minute and Second values must be between 0 and 59")
        if field == HOUR and (value < 0 or value > 23 or end > 23) and value != _EVERY:
            raise NotQuartz("Hour values must be between 0 and 23")
        if (
            field == MONTH_DAY
            and (value < 1 or value > 31 or end > 31)
            and value not in (_EVERY, _UNSPECIFIED)
        ):
            raise NotQuartz("Day of month values must be between 1 and 31")
        if field == MONTH and (value < 1 or value > 12 or end > 12) and value != _EVERY:
            raise NotQuartz("Month values must be between 1 and 12")
        if (
            field == WEEK_DAY
            and (value == 0 or value > 7 or end > 7)
            and value not in (_EVERY, _UNSPECIFIED)
        ):
            raise NotQuartz("Day-of-Week values must be between 1 and 7")
        target = self._sets[field]
        if step in (0, -1) and value != _EVERY:
            target.add(value)
            return
        if value == _EVERY and step <= 0:
            step = 1
            target.add(_EVERY)
        start = low if value in (-1, _EVERY) else value
        stop = high if end == -1 else end
        if field == YEAR and stop < start:
            raise NotQuartz("Start year must be less than stop year")
        if around and stop < start:
            stop += around
        while start <= stop:
            if around:
                target.add(start % around or (around if field in _FROM_ONE else 0))
            else:
                target.add(start)
            start += step

    # ------------------------------------------------------------- the answers

    def next_after(self, instant, zone):
        """Return the first instant after ``instant`` that the expression
        fires, or ``None`` where it never does again.

        Quartz's own walk keeps the milliseconds of the instant it is
        asked from, and so can step over a nearest-weekday fire that falls
        on that very instant. This one keeps whole seconds and does not.
        """
        zone = _zone(zone)
        _aware(instant)
        return self._walk(instant.replace(microsecond=0) + _A_SECOND, zone)

    def fires(self, since, until, zone, most=None):
        """Return the instants the expression fires in ``[since, until)``,
        each an aware ``datetime`` in UTC.

        Args:
            since, until: Aware ``datetime`` instants, ``since`` before
                ``until``.
            zone: A zone's name, as Databricks gives it (``America/New_York``),
                or a ``tzinfo``.
            most: The largest number of instants to answer for. Where the
                window holds more, ``TooManyFires`` is raised: an expression
                that fires every second over a year is not read to the end.

        Raises:
            NoTimeZone: For a name the database does not know.
            TooManyFires: Where ``most`` is given and the window holds more.
            ValueError: For a bound that is not an aware instant.
        """
        zone = _zone(zone)
        _aware(since, until)
        out = []
        if until <= since:
            return out
        # From the instant before the window, stepping from one fire to the
        # next; a fire before `since` is passed over, one on it kept.
        after = since - _A_SECOND
        while True:
            instant = self._walk(after + _A_SECOND, zone)
            if instant is None or instant >= until:
                return out
            if instant <= after:
                raise RuntimeError(
                    f"{self.expression!r} walked back to {instant.isoformat()}"
                )
            if instant >= since:
                if most is not None and len(out) >= most:
                    raise TooManyFires(
                        f"more than {most} fires between {since.isoformat()} and {until.isoformat()}"
                    )
                out.append(instant)
            after = instant

    def _walk(self, after, zone):
        """Return the first instant after ``after`` that fires: Quartz's walk."""
        clock = _Clock(zone)
        clock.read(after.astimezone(timezone.utc))
        sets = self._sets
        for _ in range(2_000_000):
            if clock.get(_YEAR) > 2999:
                return None
            second, minute = clock.get(_SECOND), clock.get(_MINUTE)
            tail = _tail(sets[SECOND], second)
            if tail:
                second = tail[0]
            else:
                second, minute = min(sets[SECOND]), minute + 1
                clock.set(_MINUTE, minute)
            clock.set(_SECOND, second)
            minute, hour, was = clock.get(_MINUTE), clock.get(_HOUR), -1
            tail = _tail(sets[MINUTE], minute)
            if tail:
                was, minute = minute, tail[0]
            else:
                minute, hour = min(sets[MINUTE]), hour + 1
            if minute != was:
                clock.set(_SECOND, 0)
                clock.set(_MINUTE, minute)
                clock.set(_HOUR, hour)
                continue
            clock.set(_MINUTE, minute)
            hour, day, was = clock.get(_HOUR), clock.get(_DAY), -1
            tail = _tail(sets[HOUR], hour)
            if tail:
                was, hour = hour, tail[0]
            else:
                hour, day = min(sets[HOUR]), day + 1
            if hour != was:
                clock.set(_SECOND, 0)
                clock.set(_MINUTE, 0)
                clock.set(_DAY, day)
                clock.set(_HOUR, hour)
                continue
            clock.set(_HOUR, hour)
            if _UNSPECIFIED not in sets[MONTH_DAY]:
                day, month, again = self._by_month_day(
                    clock, day, after, (second, minute, hour)
                )
            else:
                day, month, again = self._by_week_day(clock, day)
            if again:
                _start_of_day(clock, day, month)
                continue
            clock.set(_DAY, day)
            month, year, was = clock.get(_MONTH) + 1, clock.get(_YEAR), -1
            if year > _HORIZON:
                return None
            tail = _tail(sets[MONTH], month)
            if tail:
                was, month = month, tail[0]
            else:
                month, year = min(sets[MONTH]), year + 1
            if month != was:
                _start_of_day(clock, 1, month, year)
                continue
            clock.set(_MONTH, month - 1)
            year = clock.get(_YEAR)
            tail = _tail(sets[YEAR], year)
            if not tail:
                return None
            if tail[0] != year:
                _start_of_day(clock, 1, 1, tail[0])
                continue
            clock.set(_YEAR, year)
            return clock.instant()
        raise RuntimeError("the walk did not end")

    def _by_month_day(self, clock, day, after, time_of_day):
        """Return ``(day, month, again)`` by the day-of-month field's rule.

        ``again`` asks the walk to begin the returned day at midnight:
        Quartz's way of moving on. ``time_of_day`` is the second, minute
        and hour the walk has chosen, which a nearest-weekday day is read
        at to learn whether it has gone by.
        """
        allowed, zone = self._sets[MONTH_DAY], clock.zone
        year = clock.get(_YEAR)
        today, month = day, clock.get(_MONTH) + 1
        month_today = month
        last = _last_day(month, year)
        if self._last_of_month:
            day = last - self._last_offset
            if not self._nearest_weekday and today > day:
                month += 1
                if month > 12:
                    month, month_today = 1, 3333
                    clock.set(_YEAR, year + 1)
                day = 1
            elif self._nearest_weekday:
                day = _nearest_weekday(zone, year, day, month, last)
                if _reads(zone, year, day, month, time_of_day) < after:
                    day, month = 1, month + 1
        elif self._nearest_weekday:
            day = _nearest_weekday(zone, year, min(allowed), month, last)
            if _reads(zone, year, day, month, time_of_day) < after:
                day, month = min(allowed), month + 1
        else:
            tail = _tail(allowed, today)
            if tail and tail[0] <= last:
                day = tail[0]
            else:
                day, month = min(allowed), month + 1
        return day, month, day != today or month != month_today

    def _by_week_day(self, clock, day):
        """Return ``(day, month, again)`` by the day-of-week field's rule.

        A last-day mark or an nth-day mark belongs to the field's first
        day, as Quartz reads it; the other days of a list are not looked at.
        """
        allowed = self._sets[WEEK_DAY]
        month, today = clock.get(_MONTH) + 1, clock.weekday()
        last = _last_day(month, clock.get(_YEAR))
        if self._last_of_week:
            add = _days_ahead(today, min(allowed))
            if day + add > last:
                return 1, month + 1, True
            while day + add + 7 <= last:
                add += 7
            return day + add, month, add > 0
        if self._nth_of_week:
            add = _days_ahead(today, min(allowed))
            shifted = add > 0
            day += add
            week, remainder = divmod(day, 7)
            add = (self._nth_of_week - week - (remainder > 0)) * 7
            day += add
            if add < 0 or day > last:
                return 1, month + 1, True
            return day, month, add > 0 or shifted
        tail = _tail(allowed, today)
        add = _days_ahead(today, tail[0] if tail else min(allowed))
        if day + add > last:
            return 1, month + 1, True
        return day + add, month, add > 0


def _days_ahead(today, wanted):
    """Return how many days bring Quartz's ``today`` to the ``wanted`` day: forward only."""
    if today < wanted:
        return wanted - today
    return wanted + (7 - today) if today > wanted else 0


def _nearest_weekday(zone, year, day, month, last):
    """Return the weekday Quartz finds nearest ``day`` of ``month``: the day
    before a Saturday, the day after a Sunday -- but never over the month's
    end, and never a Saturday the 1st: that is the Monday after."""
    weekday = _Clock(zone, [year, month - 1, day, 0, 0, 0]).weekday()
    if weekday == _SATURDAY and day == 1:
        return day + 2
    if weekday == _SATURDAY:
        return day - 1
    if weekday == _SUNDAY and day == last:
        return day - 2
    return day + 1 if weekday == _SUNDAY else day


def _reads(zone, year, day, month, time_of_day):
    """Return the instant a day of a month reads at a time of the clock."""
    second, minute, hour = time_of_day
    return _Clock(zone, [year, month - 1, day, hour, minute, second]).instant()
