# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""`DatabricksCheck.timeliness`: a job's schedule and its runs, read from a
workspace, judged (SPEC-026). Every workspace interaction is faked. The
arithmetic itself is held in ``test_timeliness.py``; these hold the
reading: that a job is judged on the schedule the workspace describes, in
its zone, on the runs its schedule asked for, and that what is returned
is an outcome in the one contract, with its origin.
"""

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
        start_time=int(start.timestamp() * 1000),
        run_duration=duration,
        execution_duration=duration - 2,
        run_type=kind,
        state=SimpleNamespace(
            result_state=RunResultState.SUCCESS if succeeded else RunResultState.FAILED
        ),
    )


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
    assert outcome["details"]["observed"] == {"expected": 3, "kept": 3, "missed": 0}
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
        start_time_from=int(SINCE.timestamp() * 1000),
        start_time_to=int(UNTIL.timestamp() * 1000),
        run_type=RunType.JOB_RUN,
    )
    workspace.jobs.list.assert_called_once_with(name="hourly-quality")
    (outcome,) = report.outcomes()
    assert outcome["details"]["observed"] == {"expected": 3, "kept": 1, "missed": 2}


def test_a_job_is_judged_on_the_schedule_the_workspace_describes_in_its_zone():
    """Half past two in Kolkata is nine in the morning in UTC; in New York
    it is six in the evening."""
    job = a_job(
        17, name="at-half-past-two", expression="0 30 14 * * ?", zone="Asia/Kolkata"
    )
    ran = [a_run(1, datetime(2026, 6, 1, 9, 0, 0, tzinfo=UTC))]
    report = DatabricksCheck(workspace_client=wired([job], {17: ran})).timeliness(
        ["at-half-past-two"],
        OWNER,
        SINCE,
        SINCE + timedelta(hours=12),
        grace=timedelta(0),
    )
    (outcome,) = report.outcomes()
    assert outcome["success"] is True


def test_two_jobs_of_one_name_are_both_judged_and_told_apart_by_their_ids():
    jobs = [a_job(17), a_job(18)]
    workspace = wired(jobs, {17: [a_run(1, SINCE)], 18: []})
    report = DatabricksCheck(workspace_client=workspace).timeliness(
        ["hourly-quality"], OWNER, SINCE, SINCE + timedelta(hours=1), grace=timedelta(0)
    )
    assert [o["check"] for o in report.outcomes()] == [
        "hourly-quality (17): ran on time",
        "hourly-quality (18): ran on time",
    ]
    assert [o["success"] for o in report.outcomes()] == [True, False]


def test_a_default_grace_is_fifteen_minutes():
    """A minute past midnight, every day. The window ends at ten past: the
    fire may be about to be run, and is not judged until the grace -- a
    quarter of an hour, where none is given -- has passed."""
    job = a_job(17, expression="0 1 0 * * ?")
    since = datetime(2026, 6, 1, 23, 30, tzinfo=UTC)
    until = datetime(2026, 6, 2, 0, 10, tzinfo=UTC)
    report = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, since, until
    )
    assert report.judged == ()
    assert [n.why for n in report.not_judged] == [
        "the window's only fire is within the grace of its end, and may be about to be run"
    ]
    without = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, since, until, grace=timedelta(0)
    )
    assert len(without.judged) == 1
    assert GRACE == timedelta(minutes=15)


def test_until_is_now_where_not_given():
    """Asked about from the first of January 2026, of a schedule with one
    fire that New Year's morning and nobody having run: the window runs to
    now, so the fire is long judged -- missed. Were the window to end
    where it begins, nothing would be scheduled in it."""
    job = a_job(17, expression="0 0 0 1 1 ? 2026")
    report = DatabricksCheck(workspace_client=wired([job], {17: []})).timeliness(
        ["hourly-quality"], OWNER, datetime(2026, 1, 1, tzinfo=UTC)
    )
    (found,) = report.judged
    assert (found.expected, found.kept, len(found.missed)) == (1, 0, 1)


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
    def __init__(self):
        self.saved_table = None

    def mode(self, _value):
        return self

    def format(self, _value):
        return self

    def option(self, _key, _value):
        return self

    def saveAsTable(self, table):
        self.saved_table = table


class _FakeFrame:
    def __init__(self):
        self.writer = _FakeWriter()

    @property
    def write(self):
        return self.writer

    def withColumn(self, _name, _value):
        return self

    def coalesce(self, _partitions):
        return self


class _FakeSpark:
    def __init__(self):
        self.rows = None
        self.frame = _FakeFrame()
        self.catalog = SimpleNamespace(tableExists=lambda _table: False)

    def createDataFrame(self, rows, _columns):
        self.rows = rows
        return self.frame


def test_g6_the_deprecated_method_writes_its_three_names_of_rows_and_warns(monkeypatch):
    monkeypatch.setattr(
        "dq.engine.databricks.databricks_check._spark_functions", lambda: _FakeFunctions
    )
    runs = [
        a_run(23, SINCE, duration=42),
        a_run(24, SINCE + timedelta(hours=1), duration=10, succeeded=False),
    ]
    workspace = wired([a_job(17)], {17: runs})
    spark = _FakeSpark()
    with pytest.warns(DeprecationWarning, match="use DatabricksCheck.timeliness"):
        DatabricksCheck(workspace_client=workspace).check_scheduled_jobs_timeliness(
            spark,
            "sales",
            ["hourly-quality"],
            OWNER,
            int(SINCE.timestamp() * 1000),
            UNTIL,
        )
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
    assert spark.frame.writer.saved_table == "sales_dq.dq_metrics"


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
    import logging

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
            int(SINCE.timestamp() * 1000),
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
