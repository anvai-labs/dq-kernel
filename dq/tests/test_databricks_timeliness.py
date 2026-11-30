# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""`DatabricksCheck.timeliness`: a job's schedule and its runs, read from a
workspace, judged (SPEC-026). Every workspace interaction is faked. The
arithmetic itself is held in ``test_timeliness.py``; these hold the
reading: that a job is judged on the schedule the workspace describes, in
its zone, on the runs its schedule asked for -- read only where a fire is
to be judged, through the window's end and the grace after it, and no
further than now -- and that what is returned is an outcome in the one
contract, with its origin.
"""

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("databricks.sdk")
from databricks.sdk.service.jobs import PauseStatus, RunResultState, RunType

from dq.engine.databricks.databricks_check import DatabricksCheck
from dq.engine.databricks.timeliness import GRACE, Report

UTC = timezone.utc
OWNER = "owner@example.com"
#: Where the check's clock is held in the tests that ask of "now".
NOW = datetime(2026, 6, 1, 0, 20, tzinfo=UTC)
NOT_JUDGED_YET = (
    "the window's fires are not judged yet: their grace has not passed, "
    "and the runs may be about to start"
)
TOO_WIDE = "the window holds more than 10,000 fires: too wide to judge"


def a_job(
    job_id,
    name="hourly-quality",
    creator=OWNER,
    expression="0 0 * * * ?",
    zone="UTC",
    paused=False,
    condition=None,
    scheduled=True,
):
    """Return a job as the workspace lists it."""
    schedule = (
        None
        if not scheduled
        else SimpleNamespace(
            quartz_cron_expression=expression,
            timezone_id=zone,
            pause_status=PauseStatus.PAUSED if paused else PauseStatus.UNPAUSED,
            sql_condition=condition,
        )
    )
    return SimpleNamespace(
        job_id=job_id,
        creator_user_name=creator,
        settings=SimpleNamespace(name=name, schedule=schedule),
    )


def a_run(run_id, start, duration=42, succeeded=True, kind=RunType.JOB_RUN):
    """Return a run as the workspace lists it, started at an instant."""
    return SimpleNamespace(
        run_id=run_id,
        run_name="hourly-quality",
        start_time=milliseconds(start),
        run_duration=duration,
        execution_duration=duration - 2,
        run_type=kind,
        state=SimpleNamespace(
            result_state=RunResultState.SUCCESS if succeeded else RunResultState.FAILED
        ),
    )


def milliseconds(instant):
    """Return an instant as the workspace is asked in: a count of milliseconds."""
    return int(instant.timestamp() * 1000)


def wired(jobs, runs):
    """Return a workspace whose jobs and runs are ``jobs`` and ``runs`` (by job id).

    ``list_runs`` honours the window and the run type it is asked for, as
    the workspace does, and records every call.
    """
    listing = Mock()
    listing.side_effect = lambda **asked: [
        job for job in jobs if job.settings.name == asked.get("name")
    ]
    listing_runs = Mock()
    listing_runs.side_effect = lambda **asked: [
        run
        for run in runs.get(asked.get("job_id"), ())
        if run.run_type == asked.get("run_type", RunType.JOB_RUN)
        and asked.get("start_time_from", 0)
        <= run.start_time
        <= asked.get("start_time_to", 2**62)
    ]
    return SimpleNamespace(jobs=SimpleNamespace(list=listing, list_runs=listing_runs))


def frozen(monkeypatch, now=NOW):
    """Hold the check's clock at ``now``."""
    monkeypatch.setattr("dq.engine.databricks.databricks_check._now", lambda: now)


SINCE = datetime(2026, 6, 1, tzinfo=UTC)
UNTIL = SINCE + timedelta(hours=3)


# --------------------------------------------------------- what is read of a job


def test_a_job_that_ran_at_every_fire_is_one_outcome_on_time():
    workspace = wired(
        [a_job(17)],
        {17: [a_run(number, SINCE + timedelta(hours=number)) for number in range(3)]},
    )
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE, UNTIL, grace=timedelta(0)
    )
    assert type(report) is Report and report.not_judged == ()
    (outcome,) = report.outcomes()
    assert outcome["check"] == "hourly-quality (17): ran on time"
    assert outcome["success"] is True
    assert outcome["details"]["observed"] == {
        "expected": 3,
        "kept": 3,
        "missed": 0,
        "pending": 0,
    }
    assert outcome["details"]["origin"] == {
        "system": "databricks",
        "reference": "jobs/17/schedule",
        "run": "2026-06-01T00:00:00+00:00/2026-06-01T03:00:00+00:00",
    }


def test_the_runs_are_asked_for_by_the_window_and_only_as_the_schedule_ran_them():
    runs = [
        a_run(1, SINCE),
        a_run(2, SINCE + timedelta(hours=1), kind=RunType.SUBMIT_RUN),
        a_run(3, SINCE + timedelta(hours=4)),
    ]
    workspace = wired([a_job(17)], {17: runs})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE, UNTIL, grace=timedelta(0)
    )
    workspace.jobs.list_runs.assert_called_once_with(
        job_id=17,
        start_time_from=milliseconds(SINCE),
        start_time_to=milliseconds(UNTIL),
        run_type=RunType.JOB_RUN,
    )
    workspace.jobs.list.assert_called_once_with(name="hourly-quality")
    (outcome,) = report.outcomes()
    assert outcome["details"]["observed"] == {
        "expected": 3,
        "kept": 1,
        "missed": 2,
        "pending": 0,
    }


def test_a_run_the_workspace_lists_before_it_has_started_keeps_nothing():
    """A run listed with no start -- queued, not begun -- is passed over:
    it keeps no fire, and nothing is made of it."""
    queued = a_run(2, SINCE + timedelta(hours=1))
    queued.start_time = None
    workspace = wired([a_job(17)], {17: []})
    workspace.jobs.list_runs.side_effect = lambda **_asked: [queued, a_run(1, SINCE)]
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"],
        OWNER,
        SINCE,
        SINCE + timedelta(hours=1),
        grace=timedelta(0),
    )
    (outcome,) = report.outcomes()
    assert outcome["details"]["observed"] == {
        "expected": 1,
        "kept": 1,
        "missed": 0,
        "pending": 0,
    }


def test_the_runs_are_read_through_the_grace_after_a_window_that_has_ended():
    """Two minutes of a job that fires every minute, ended at two past
    midnight. The second fire's run started at eleven minutes past -- after
    the window, within the grace -- and keeps it. The window ended long
    ago: its runs are read through its end and the grace after it, and it
    is judged whole."""
    job = a_job(17, expression="0 * * * * ?")
    late = [a_run(1, SINCE), a_run(2, SINCE + timedelta(minutes=11))]
    workspace = wired([job], {17: late})
    until = SINCE + timedelta(minutes=2)
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE, until
    )
    workspace.jobs.list_runs.assert_called_once_with(
        job_id=17,
        start_time_from=milliseconds(SINCE),
        start_time_to=milliseconds(until + GRACE),
        run_type=RunType.JOB_RUN,
    )
    (outcome,) = report.outcomes()
    assert outcome["details"]["observed"] == {
        "expected": 2,
        "kept": 2,
        "missed": 0,
        "pending": 0,
    }
    assert outcome["details"]["status"] == "on time"


def test_a_window_ending_now_is_judged_to_a_grace_before_its_end_and_the_rest_is_said(
    monkeypatch,
):
    """Midnight to now -- twenty past, by the clock held here -- of a job
    that fires every minute, a run at each. Five fires are judged; the
    other fifteen are within the grace of now, and the outcome says so.
    The runs are read no further than now."""
    frozen(monkeypatch)
    job = a_job(17, expression="0 * * * * ?")
    runs = [a_run(minute, SINCE + timedelta(minutes=minute)) for minute in range(20)]
    workspace = wired([job], {17: runs})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE
    )
    (outcome,) = report.outcomes()
    assert outcome["details"]["observed"] == {
        "expected": 5,
        "kept": 5,
        "missed": 0,
        "pending": 15,
    }
    assert outcome["details"]["status"] == "on time so far"
    assert (
        outcome["details"]["origin"]["run"] == f"{SINCE.isoformat()}/{NOW.isoformat()}"
    )
    asked = workspace.jobs.list_runs.call_args.kwargs
    assert (asked["start_time_from"], asked["start_time_to"]) == (
        milliseconds(SINCE),
        milliseconds(NOW),
    )


def test_a_default_grace_is_fifteen_minutes(monkeypatch):
    """A minute past midnight, every day. Asked at ten past, of half an
    hour before midnight to now: the fire may be about to be run, and is
    not judged until the grace -- a quarter of an hour, where none is
    given -- has passed. Asked at the end of the grace, of the same
    window, it is judged: nobody ran."""
    job = a_job(17, expression="0 1 0 * * ?")
    since = datetime(2026, 6, 1, 23, 30, tzinfo=UTC)
    ten_past = datetime(2026, 6, 2, 0, 10, tzinfo=UTC)
    frozen(monkeypatch, ten_past)
    report = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, since
    )
    assert report.judged == ()
    assert [n.why for n in report.not_judged] == [NOT_JUDGED_YET]
    without = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, since, grace=timedelta(0)
    )
    assert len(without.judged) == 1
    assert GRACE == timedelta(minutes=15)
    frozen(monkeypatch, ten_past + GRACE)
    later = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, since, ten_past
    )
    (found,) = later.judged
    assert (found.expected, len(found.missed), found.pending) == (1, 1, 0)


def test_until_is_now_where_not_given():
    """Asked about from the first of January 2026, of a schedule with one
    fire that New Year's morning and nobody having run: the window runs to
    now, so the fire is long judged -- missed. Were the window to end
    where it begins, nothing would be scheduled in it."""
    job = a_job(17, expression="0 0 0 1 1 ? 2026")
    workspace = wired([job], {17: []})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, datetime(2026, 1, 1, tzinfo=UTC)
    )
    (found,) = report.judged
    assert (found.expected, found.kept, len(found.missed)) == (1, 0, 1)
    # The runs are read no further than now.
    assert workspace.jobs.list_runs.call_args.kwargs["start_time_to"] <= milliseconds(
        datetime.now(timezone.utc)
    )


def test_a_window_ahead_of_now_judges_nothing_and_asks_for_no_runs(monkeypatch):
    frozen(monkeypatch)
    workspace = wired([a_job(17)], {17: []})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"],
        OWNER,
        SINCE + timedelta(hours=1),
        SINCE + timedelta(hours=2),
    )
    assert report.judged == ()
    assert [n.why for n in report.not_judged] == [NOT_JUDGED_YET]
    workspace.jobs.list_runs.assert_not_called()


def test_a_job_s_runs_are_asked_of_the_workspace_only_where_a_fire_is_to_be_judged():
    """A paused job, one with no fire in the window, one with no schedule,
    a name no job answers, and one with a fire: only the last has its runs
    read."""
    paused = a_job(17, paused=True)
    monthly = a_job(18, name="monthly", expression="0 0 0 1 1 ?")
    unscheduled = a_job(19, name="unscheduled", scheduled=False)
    hourly = a_job(20, name="hourly-quality")
    workspace = wired(
        [paused, monthly, unscheduled, hourly],
        {17: [], 18: [], 19: [], 20: [a_run(1, SINCE)]},
    )
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality", "monthly", "unscheduled", "no-such-job"], OWNER, SINCE, UNTIL
    )
    assert [
        call.kwargs["job_id"] for call in workspace.jobs.list_runs.call_args_list
    ] == [20]
    assert [(n.schedule.job_name, n.why) for n in report.not_judged] == [
        ("hourly-quality", "the schedule is paused"),
        ("monthly", "nothing was scheduled in the window"),
        ("unscheduled", "the job has no schedule"),
        ("no-such-job", "no job of that creator has that name"),
    ]


def test_a_window_too_wide_for_its_schedule_is_not_judged_and_the_others_are():
    """Every second for three hours is more fires than the check judges. It
    is said so; its ten thousand eight hundred runs -- more than five
    hundred pages of the workspace -- are never asked for; and the hourly
    job beside it is judged."""
    every_second = a_job(17, name="every-second", expression="* * * * * ?")
    hourly = a_job(18, name="hourly-quality")
    workspace = wired([every_second, hourly], {17: [], 18: []})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["every-second", "hourly-quality"], OWNER, SINCE, UNTIL, grace=timedelta(0)
    )
    assert [item.schedule.job_name for item in report.judged] == ["hourly-quality"]
    assert [(n.schedule.job_name, n.why) for n in report.not_judged] == [
        ("every-second", TOO_WIDE)
    ]
    assert [
        call.kwargs["job_id"] for call in workspace.jobs.list_runs.call_args_list
    ] == [18]


# ------------------------------------------------------- not judged, and said so


@pytest.mark.parametrize(
    ("job", "why"),
    [
        (a_job(17, paused=True), "the schedule is paused"),
        (
            a_job(17, condition=SimpleNamespace(text="SELECT 1")),
            "a condition may withhold a run that the expression asked for",
        ),
        (a_job(17, expression="0 0 0 1 1 ?"), "nothing was scheduled in the window"),
    ],
)
def test_a_schedule_that_cannot_be_judged_is_said_so(job, why):
    report = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, SINCE, UNTIL
    )
    assert report.judged == ()
    assert [(n.schedule.job_name, n.why) for n in report.not_judged] == [
        ("hourly-quality", why)
    ]


def test_a_job_with_no_schedule_is_not_judged():
    report = DatabricksCheck(
        workspace_client=wired([a_job(17, scheduled=False)], {})
    ).timeliness(["hourly-quality"], OWNER, SINCE, UNTIL)
    assert [(n.schedule.job_id, n.why) for n in report.not_judged] == [
        ("17", "the job has no schedule")
    ]


def test_a_name_no_job_of_that_creator_answers_is_not_judged():
    jobs = [a_job(17, name="hourly-quality", creator="someone-else@example.com")]
    report = DatabricksCheck(workspace_client=wired(jobs, {})).timeliness(
        ["hourly-quality"], OWNER, SINCE, UNTIL
    )
    assert [(n.schedule.job_name, n.why) for n in report.not_judged] == [
        ("hourly-quality", "no job of that creator has that name")
    ]


def test_a_schedule_quartz_refuses_is_raised_with_its_reason():
    job = a_job(17, expression="0 0 * * * *")
    from dq.schedule import NotQuartz

    with pytest.raises(NotQuartz, match="both a day-of-week AND a day-of-month"):
        DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
            ["hourly-quality"], OWNER, SINCE, UNTIL
        )


# ------------------------------------------- what is refused, before anything is read


@pytest.mark.parametrize(
    ("since", "until", "grace", "refused"),
    [
        (datetime(2026, 6, 1), UNTIL, GRACE, "since must be aware"),
        (SINCE, datetime(2026, 6, 1, 3), GRACE, "until must be aware"),
        (UNTIL, SINCE, GRACE, "the window ends before it begins"),
        (SINCE, UNTIL, -GRACE, "the grace is not negative"),
    ],
)
def test_what_cannot_be_judged_is_refused_before_the_workspace_is_read(
    since, until, grace, refused
):
    """Each would be answered, and wrongly: a reading of a clock is read in
    the machine's own zone, a window the wrong way round is asked of the
    workspace as it stands, and a negative grace misses every fire after
    the window's end. Nothing is read of the workspace for any of them."""
    workspace = wired([a_job(17)], {17: []})
    with pytest.raises(ValueError, match=refused):
        DatabricksCheck(workspace_client=workspace).timeliness(
            ["hourly-quality"], OWNER, since, until, grace=grace
        )
    workspace.jobs.list.assert_not_called()
    workspace.jobs.list_runs.assert_not_called()


def test_a_count_of_milliseconds_is_not_a_window_and_is_refused_as_such():
    """The deprecated method takes ``last_run`` in milliseconds. This does
    not, and says so rather than reading a number as an instant."""
    workspace = wired([a_job(17)], {17: []})
    with pytest.raises(TypeError, match="until must be a datetime, not int"):
        DatabricksCheck(workspace_client=workspace).timeliness(
            ["hourly-quality"], OWNER, SINCE, milliseconds(UNTIL)
        )
    workspace.jobs.list.assert_not_called()


# ----------------------------------------------- outcomes in the one contract (G5)


def test_g5_the_outcomes_pass_the_outcome_gate_carry_their_origin_and_reach_a_report_and_a_sink():
    import hashlib

    from dq.outcomes import CheckOutcome, normalize_outcomes
    from dq.report import build_report
    from dq.sinks import OUTCOMES_RECORD, InMemorySink

    jobs = [a_job(17), a_job(18, name="the-other")]
    workspace = wired(
        jobs,
        {
            17: [a_run(number, SINCE + timedelta(hours=number)) for number in range(3)],
            18: [],
        },
    )
    outcomes = (
        DatabricksCheck(workspace_client=workspace)
        .timeliness(
            ["hourly-quality", "the-other"], OWNER, SINCE, UNTIL, grace=timedelta(0)
        )
        .outcomes(criticality="error")
    )
    checked = normalize_outcomes(outcomes)
    assert all(type(outcome) is CheckOutcome for outcome in checked)
    legacy = checked[0].to_legacy()
    assert legacy["details"]["origin"]["system"] == "databricks"
    assert legacy["details"]["criticality"] == "error"

    source = b"a job's schedule"
    report = build_report(
        results=outcomes,
        config_reference="jobs",
        config_sha256=hashlib.sha256(source).hexdigest(),
        dataset_id="hourly-quality",
        dataset_sha256="b" * 64,
        application_id="timeliness",
        spark_version=None,
    )
    assert report["rule_set"]["reference"] == "jobs"
    assert report["summary"]["failed"] == 1 and report["summary"]["passed"] == 1

    sink = InMemorySink()
    run_key = 1_780_300_000_000
    sink.keep(
        OUTCOMES_RECORD, [dict(outcome, dqts=run_key) for outcome in outcomes], run_key
    )
    kept = sink.kept(OUTCOMES_RECORD, before=run_key + 1, limit=1)
    assert len(kept) == 2
    assert {row["check"] for _key, row in kept} == {
        "hourly-quality (17): ran on time",
        "the-other (18): ran on time",
    }


def test_a_report_with_nothing_judged_has_no_outcomes_and_nothing_to_normalize():
    workspace = wired([a_job(17, paused=True)], {17: []})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE, UNTIL
    )
    assert report.outcomes() == ()
    assert [n.why for n in report.not_judged] == ["the schedule is paused"]


# ------------------------------------------- the method that writes the table (G6)


class _FakeFunctions:
    """Stand in for PySpark's functions: the fake Spark has no JVM."""

    @staticmethod
    def lit(value):
        return value

    @staticmethod
    def from_unixtime(value):
        return value

    @staticmethod
    def year(value):
        return value


class _FakeWriter:
    """Stand in for PySpark's writer: it keeps what it is asked, as the
    fake workspace keeps what it is asked of."""

    def __init__(self):
        self.asked = []

    def mode(self, value):
        self.asked.append(("mode", value))
        return self

    def format(self, value):
        self.asked.append(("format", value))
        return self

    def option(self, key, value):
        self.asked.append(("option", key, value))
        return self

    def insertInto(self, table):
        self.asked.append(("insertInto", table))

    def saveAsTable(self, table):
        self.asked.append(("saveAsTable", table))


class _FakeFrame:
    def __init__(self):
        self.writer = _FakeWriter()
        self.columns = []

    @property
    def write(self):
        return self.writer

    def withColumn(self, name, value):
        self.columns.append((name, value))
        return self

    def coalesce(self, _partitions):
        return self


class _FakeSpark:
    def __init__(self, table_exists=False):
        self.rows = None
        self.frame = _FakeFrame()
        self.table_exists = table_exists
        # Only the metrics table is ever there; no other name answers so.
        self.catalog = SimpleNamespace(
            tableExists=lambda table: self.table_exists
            and table == "sales_dq.dq_metrics"
        )

    def createDataFrame(self, rows, _columns):
        self.rows = rows
        return self.frame


NOT_GIVEN = object()


def writing(monkeypatch, workspace, spark, until=UNTIL, names=("hourly-quality",)):
    """Call the deprecated method on a fake Spark, its functions stood in
    for. ``NOT_GIVEN`` leaves the end of the window to the method's now."""
    monkeypatch.setattr(
        "dq.engine.databricks.databricks_check._spark_functions", lambda: _FakeFunctions
    )
    asked = {} if until is NOT_GIVEN else {"until": until}
    with pytest.warns(DeprecationWarning, match="use DatabricksCheck.timeliness"):
        DatabricksCheck(workspace_client=workspace).check_scheduled_jobs_timeliness(
            spark, "sales", list(names), OWNER, milliseconds(SINCE), **asked
        )


def test_g6_the_deprecated_method_writes_its_three_names_of_rows_and_warns(monkeypatch):
    runs = [
        a_run(23, SINCE, duration=42),
        a_run(24, SINCE + timedelta(hours=1), duration=10, succeeded=False),
    ]
    workspace = wired([a_job(17)], {17: runs})
    spark = _FakeSpark()
    writing(monkeypatch, workspace, spark)
    assert {row[0] for row in spark.rows} == {"hourly-quality"}
    names = [row[2] for row in spark.rows]
    assert set(names) == {
        "Timeliness.IngestionTime",
        "Timeliness.Invocations",
        "Timeliness.MissedInvocations",
    }
    assert spark.rows[-1] == [
        "hourly-quality",
        "Job id: 17, expected to run 3 but actual run was 2",
        "Timeliness.MissedInvocations",
        1,
    ]
    assert [row[3] for row in spark.rows if row[2] == "Timeliness.Invocations"] == [
        1,
        0,
    ]
    assert [row[3] for row in spark.rows if row[2] == "Timeliness.IngestionTime"] == [
        42,
        10,
    ]
    assert spark.frame.writer.asked[-1] == ("saveAsTable", "sales_dq.dq_metrics")


@pytest.mark.parametrize("table_exists", [True, False])
def test_g6_the_rows_are_added_to_a_table_that_is_there_and_make_one_that_is_not(
    monkeypatch, table_exists
):
    """The table's readers. A table that is there is added to -- never
    replaced -- as a Delta table that may have grown a column; one that is
    not is made. Each row carries when it was written, and its dataset."""
    workspace = wired([a_job(17)], {17: [a_run(23, SINCE)]})
    spark = _FakeSpark(table_exists=table_exists)
    writing(monkeypatch, workspace, spark, until=SINCE + timedelta(hours=1))
    grown = [("option", "mergeSchema", "true")] if table_exists else []
    assert spark.frame.writer.asked == [
        ("mode", "append" if table_exists else "overwrite"),
        ("format", "delta"),
        *grown,
        ("insertInto" if table_exists else "saveAsTable", "sales_dq.dq_metrics"),
    ]
    columns = dict(spark.frame.columns)
    assert list(columns) == ["dqts", "dataset", "year"]
    assert columns["dataset"] == "sales"
    around_now = milliseconds(datetime.now(timezone.utc))
    assert around_now - 60_000 <= columns["dqts"] <= around_now + 1_000


def test_g6_a_run_after_the_window_that_kept_its_last_fire_is_written_where_it_started(
    monkeypatch,
):
    """Two minutes of a job that fires every minute. The second fire's run
    started at eleven minutes past midnight -- after the window -- and
    keeps the fire: there is no row of misses. The run's own two rows are
    not this window's: the window it started in writes them, once."""
    job = a_job(17, expression="0 * * * * ?")
    runs = [a_run(1, SINCE), a_run(2, SINCE + timedelta(minutes=11))]
    spark = _FakeSpark()
    writing(
        monkeypatch, wired([job], {17: runs}), spark, until=SINCE + timedelta(minutes=2)
    )
    assert [row[1] for row in spark.rows] == ["Job id: 17, run id : 1"] * 2
    assert {row[2] for row in spark.rows} == {
        "Timeliness.IngestionTime",
        "Timeliness.Invocations",
    }


def test_g6_fires_not_judged_yet_are_logged_by_the_deprecated_method(
    monkeypatch, caplog
):
    """Asked with no end to its window, at twenty past by the clock held
    here, of a job that fires every minute from midnight: the window runs
    to now. Nobody ran until sixteen minutes past midnight -- past the
    grace of the fire at midnight, which is judged and missed; each run
    then keeps the fire before it. The fifteen fires from five past are
    within the grace of now: they are said in the log, with where judgment
    ended, and are not missed."""
    frozen(monkeypatch)
    job = a_job(17, expression="0 * * * * ?")
    runs = [
        a_run(minute, SINCE + timedelta(minutes=minute)) for minute in range(16, 20)
    ]
    workspace = wired([job], {17: runs})
    spark = _FakeSpark()
    with caplog.at_level(logging.INFO, logger="dq.engine.databricks.databricks_check"):
        writing(monkeypatch, workspace, spark, until=NOT_GIVEN)
    assert (
        "Not judging 15 fires of Databricks job hourly-quality after "
        "2026-06-01T00:05:00+00:00: their grace has not passed" in caplog.text
    )
    assert workspace.jobs.list_runs.call_args.kwargs["start_time_to"] == milliseconds(
        NOW
    )
    assert [row for row in spark.rows if row[2] == "Timeliness.MissedInvocations"] == [
        [
            "hourly-quality",
            "Job id: 17, expected to run 5 but actual run was 4",
            "Timeliness.MissedInvocations",
            1,
        ]
    ]


def test_g6_the_deprecated_method_refuses_a_window_that_ends_before_it_begins():
    """``last_run`` after ``until``. The deprecation is still said, and the
    workspace is not read."""
    workspace = wired([a_job(17)], {17: []})
    with pytest.warns(DeprecationWarning):
        with pytest.raises(ValueError, match="the window ends before it begins"):
            DatabricksCheck(workspace_client=workspace).check_scheduled_jobs_timeliness(
                _FakeSpark(),
                "sales",
                ["hourly-quality"],
                OWNER,
                milliseconds(UNTIL),
                SINCE,
            )
    workspace.jobs.list.assert_not_called()


def test_g6_the_module_and_timeliness_load_where_pyspark_is_not():
    """In a child interpreter in which so much as looking PySpark up
    raises: the module imports, ``timeliness`` answers, and only the
    function the deprecated method leans on meets PySpark."""
    from dq.tests.import_support import run_with_every_extra_blocked
    from dq.tests.test_spark_free import EXTRAS

    done = run_with_every_extra_blocked(
        """
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from databricks.sdk.service.jobs import PauseStatus, RunResultState
from dq.engine.databricks import databricks_check

since = datetime(2026, 6, 1, tzinfo=timezone.utc)
run = SimpleNamespace(run_id=1, start_time=int(since.timestamp() * 1000), run_duration=9,
                      state=SimpleNamespace(result_state=RunResultState.SUCCESS))
job = SimpleNamespace(job_id=17, creator_user_name='owner@example.com', settings=SimpleNamespace(
    name='hourly', schedule=SimpleNamespace(quartz_cron_expression='0 0 * * * ?', timezone_id='UTC',
                                            pause_status=PauseStatus.UNPAUSED, sql_condition=None)))
workspace = SimpleNamespace(jobs=SimpleNamespace(
    list=lambda **asked: [job], list_runs=lambda **asked: [run]))
report = databricks_check.DatabricksCheck(workspace_client=workspace).timeliness(
    ['hourly'], 'owner@example.com', since, since + timedelta(hours=1),
    grace=timedelta(seconds=1))
(outcome,) = report.outcomes()
assert outcome['success'] is True, outcome
try:
    databricks_check._spark_functions()
except AssertionError:
    pass
else:
    raise AssertionError('PySpark was importable: the proof shows nothing')
""",
        {name for name in EXTRAS if name != "databricks"},
    )
    assert done.returncode == 0, done.stderr


def test_g6_a_job_not_judged_is_logged_by_the_deprecated_method(caplog):
    with caplog.at_level(
        logging.WARNING, logger="dq.engine.databricks.databricks_check"
    ):
        DatabricksCheck(
            workspace_client=wired([a_job(17, paused=True)], {17: []})
        ).check_scheduled_jobs_timeliness(
            _FakeSpark(),
            "sales",
            ["hourly-quality"],
            OWNER,
            milliseconds(SINCE),
            UNTIL,
        )
    assert (
        "Not judging the runs of Databricks job hourly-quality: the schedule is paused"
        in caplog.text
    )


# ------------------------------------------------- the dependency's departure (G3)


def test_g3_the_lock_holds_neither_the_engine_nor_its_2019_database_and_the_extra_stays():
    import importlib.metadata as metadata
    import tomllib
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((root / "poetry.lock").read_text(encoding="utf-8"))
    locked = {package["name"] for package in lock["package"]}
    assert not {"cron-schedule-triggers", "pytz"} & locked
    assert "cron-schedule-triggers" not in pyproject["tool"]["poetry"]["dependencies"]
    assert pyproject["tool"]["poetry"]["extras"]["cron"] == []
    assert (
        "cron-schedule-triggers"
        not in pyproject["tool"]["poetry"]["extras"]["databricks"]
    )
    offered = metadata.metadata("dq-kernel").get_all("Provides-Extra")
    assert offered is not None and "cron" in offered
