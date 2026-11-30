# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

import logging
import time
import warnings
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import PauseStatus, RunResultState, RunType

from dq.engine.databricks.timeliness import GRACE, NotJudged, Report, Schedule
from dq.engine.databricks.timeliness import read_through
from dq.engine.databricks.timeliness import report as judge_schedules
from dq.engine.databricks.workspace_auth import (
    validate_token,
    validate_workspace_url,
)

logger = logging.getLogger(__name__)


class DatabricksCheck:
    """Judges whether a Databricks job's scheduled runs happened.

    Connects to a Databricks workspace to read a job's schedule and its
    runs, and says of each schedule whether the job ran when it asked
    (``timeliness``).
    """

    def __init__(
        self,
        databricks_token=None,
        databricks_url=None,
        workspace_client=None,
    ):
        """Create a job monitor using Databricks unified authentication.

        ``databricks_token`` remains available for backwards compatibility, but
        production automation should omit it and let ``WorkspaceClient`` use
        OAuth, workload identity federation, or another unified-auth provider.
        A client can be injected for tests without supplying credentials.
        """
        if workspace_client is not None:
            if databricks_token is not None or databricks_url is not None:
                raise ValueError(
                    "workspace_client cannot be combined with explicit credentials"
                )
            self._workspace_client = workspace_client
            return

        options = {}
        if databricks_url is not None:
            options["host"] = self._validate_workspace_url(databricks_url)
        if databricks_token is not None:
            options["token"] = self._validate_token(databricks_token)
        self._workspace_client = WorkspaceClient(**options)

    _validate_workspace_url = staticmethod(validate_workspace_url)
    _validate_token = staticmethod(validate_token)

    def timeliness(self, jobs, created_by, since, until=None, *, grace=GRACE) -> Report:
        """Return whether each scheduled job ran when its schedule asked.

        Nothing is written. ``report.outcomes()`` gives one outcome per job
        judged, in the contract every outcome keeps, with its origin -- for
        the report, the sinks and the gate. ``report.not_judged`` names each
        job the window says nothing of, and why: a paused schedule, a
        schedule with a condition, a job with no schedule or no fire in the
        window, a window too wide for its schedule, or a name no job of
        ``created_by`` answers.

        The job is judged in its schedule's own time zone, on the Quartz
        expression Databricks runs. Needs no Spark.

        A fire is judged once its grace has passed. The runs are read
        through the window's end and the grace after it, and no further
        than now: a window that ended a grace ago or more is judged whole,
        and one that ends now is judged to a grace before its end. The
        outcome counts the fires left (``observed.pending``) and its status
        says ``so far``. Begin the next window where this one was judged
        to -- the report says, for each job (``judged_until``) -- or those
        fires are never judged.

        Args:
            jobs: The jobs' names.
            created_by: The user whose jobs are read (``creator_user_name``).
            since: Where the window begins, aware. Databricks times a run
                from its start.
            until: Where the window ends, aware; now, where not given.
            grace: How long after a fire a run may start and still be its
                run. Not negative.

        Raises:
            ValueError: For a window that is not two aware instants in
                order, or a grace that is negative -- before anything is
                read of the workspace.
            TypeError: For a bound of the window that is not a ``datetime``,
                or a grace that is not a ``timedelta``.
            dq.schedule.NotQuartz: For a schedule's expression Quartz would
                refuse, with Quartz's reason.
            dq.schedule.NoTimeZone: For a schedule's time zone this
                interpreter's database does not know.
        """
        now = _now()
        until = now if until is None else until
        known_until = read_through(since, until, grace, now)
        return self._judged(jobs, created_by, since, until, grace, known_until)[0]

    def _judged(self, jobs, created_by, since, until, grace, known_until=None):
        """Return the report, and each judged job's runs by job id.

        A job's runs are asked of the workspace only where one of its
        fires is to be judged.
        """
        schedules, runs, said, ids = [], {}, [], {}
        for name in jobs:
            found = [
                job
                for job in self._workspace_client.jobs.list(name=name)
                if job.creator_user_name == created_by
            ]
            if not found:
                said.append(
                    (
                        Schedule("", name, "", "UTC"),
                        "no job of that creator has that name",
                    )
                )
            for job in found:
                schedule = self._schedule_of(job, name)
                if schedule is None:
                    said.append(
                        (
                            Schedule(str(job.job_id), name, "", "UTC"),
                            "the job has no schedule",
                        )
                    )
                    continue
                schedules.append(schedule)
                ids[schedule.job_id] = job.job_id  # as the workspace gives it

        def started(schedule):
            """Read the job's runs, and return the instants they started at."""
            runs[schedule.job_id] = self._runs_of(
                ids[schedule.job_id], since, known_until
            )
            return [instant for instant, _run in runs[schedule.job_id]]

        found = judge_schedules(schedules, started, since, until, grace, known_until)
        return (
            Report(
                found.judged,
                found.not_judged + tuple(NotJudged(s, why) for s, why in said),
            ),
            runs,
        )

    def _schedule_of(self, job, name):
        """Return a job's schedule as the core reads it, or ``None``."""
        schedule = getattr(getattr(job, "settings", None), "schedule", None)
        if schedule is None:
            return None
        return Schedule(
            job_id=str(job.job_id),
            job_name=name,
            expression=schedule.quartz_cron_expression,
            zone=schedule.timezone_id,
            paused=schedule.pause_status == PauseStatus.PAUSED,
            conditioned=schedule.sql_condition is not None,
        )

    def _runs_of(self, job_id, since, known_until):
        """Return the job's runs started before ``known_until``, each with
        the instant it started: ``[(instant, run), ...]``.

        Only runs the schedule asked for are read (``JOB_RUN``): a run
        started by hand, or a run of one task, is not a scheduled run.
        """
        return [
            (_instant(run.start_time), run)
            for run in self._workspace_client.jobs.list_runs(
                job_id=job_id,
                start_time_from=_milliseconds(since),
                start_time_to=_milliseconds(known_until),
                run_type=RunType.JOB_RUN,
            )
            if run.start_time is not None
        ]

    def check_scheduled_jobs_timeliness(
        self, spark, domain, jobs_to_monitor, job_created_by, last_run, until=None
    ):
        """Deprecated: write whether scheduled Databricks jobs ran on time.

        Deprecated since the arithmetic moved to Quartz (SPEC-026): use
        ``timeliness``, which returns outcomes for the report, the sinks
        and the gate. This still writes the three names of rows its
        readers know -- ``Timeliness.IngestionTime``,
        ``Timeliness.Invocations``, ``Timeliness.MissedInvocations`` -- on
        the new arithmetic: each job judged in its own time zone, and a
        paused schedule or one with a condition not judged.

        The rows are a pair for each run the schedule made in the window,
        and one for a job that missed fires. A fire is judged once its
        grace has passed (``GRACE``, fifteen minutes): a window that ended
        a grace ago or more is judged whole, and one that ends now -- the
        usual -- is judged to a grace before its end. Those fires are
        logged here, not judged. Begin each window a grace before the last
        one ended, or they are never judged.

        Args:
            spark: Active SparkSession.
            domain: Domain label used for metric table naming.
            jobs_to_monitor: List of job names to check.
            job_created_by: Username filter for job ownership.
            last_run: Epoch timestamp (milliseconds) marking the lookback start.
            until: Where the window ends, aware; now, where not given.

        Raises:
            ValueError: For a window that ends before it begins -- before
                anything is read of the workspace.

        Returns:
            None. Results are written to a Delta table.
        """
        warnings.warn(
            "check_scheduled_jobs_timeliness is deprecated: use DatabricksCheck.timeliness, "
            "which returns outcomes with their origin for the report, the sinks and the gate",
            DeprecationWarning,
            stacklevel=2,
        )
        F = _spark_functions()
        now = _now()
        until = now if until is None else until
        since = _instant(last_run)
        known_until = read_through(since, until, GRACE, now)
        report, runs = self._judged(
            jobs_to_monitor, job_created_by, since, until, GRACE, known_until
        )

        rows = []
        for found in report.judged:
            name, job_id = found.schedule.job_name, found.schedule.job_id
            # A run that started after the window, and kept its last fire,
            # is written by the window it started in.
            for started, run in runs[job_id]:
                if not since <= started < until:
                    continue
                result_state = getattr(
                    getattr(run, "state", None), "result_state", None
                )
                rows.append(
                    [
                        name,
                        f"Job id: {job_id}, run id : {run.run_id}",
                        "Timeliness.IngestionTime",
                        run.run_duration,
                    ]
                )
                rows.append(
                    [
                        name,
                        f"Job id: {job_id}, run id : {run.run_id}",
                        "Timeliness.Invocations",
                        1 if RunResultState.SUCCESS == result_state else 0,
                    ]
                )
            if found.missed:
                rows.append(
                    [
                        name,
                        f"Job id: {job_id}, expected to run {found.expected} "
                        f"but actual run was {found.kept}",
                        "Timeliness.MissedInvocations",
                        len(found.missed),
                    ]
                )
            if found.pending:
                logger.info(
                    "Not judging %d fires of Databricks job %s after %s: their grace "
                    "has not passed",
                    found.pending,
                    name,
                    found.judged_until.isoformat(),
                )
        for not_judged in report.not_judged:
            logger.warning(
                "Not judging the runs of Databricks job %s: %s",
                not_judged.schedule.job_name,
                not_judged.why,
            )

        if rows:
            _write(spark, domain, rows, F)


def _now():
    """Return this instant, aware. The module reads the clock here, and
    nowhere else, so that a test can hold it."""
    return datetime.now(timezone.utc)


def _spark_functions():
    """Return PySpark's functions. Only the method that writes the table
    needs them: ``timeliness`` runs where PySpark is not installed."""
    from pyspark.sql import functions

    return functions


def _write(spark, domain, rows, F):
    """Write the rows of a timeliness check to the domain's metrics table.

    A table that is there is added to, never replaced; one that is not is
    made.
    """
    table = f"{domain}_dq.dq_metrics"
    frame = spark.createDataFrame(rows, ["entity", "instance", "name", "value"])
    now = time.time()
    year = F.year(F.from_unixtime(F.lit(now)))
    frame = (
        frame.withColumn("dqts", F.lit(now * 1000))
        .withColumn("dataset", F.lit(domain))
        .withColumn("year", F.lit(year))
    )
    if spark.catalog.tableExists(table):
        frame.coalesce(1).write.mode("append").format("delta").option(
            "mergeSchema", "true"
        ).insertInto(table)
    else:
        frame.coalesce(1).write.mode("overwrite").format("delta").saveAsTable(table)


def _milliseconds(instant: datetime) -> int:
    return int(instant.timestamp() * 1000)


def _instant(milliseconds: int) -> datetime:
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc)
