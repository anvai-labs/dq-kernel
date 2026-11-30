# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

import logging
import time
import warnings
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import PauseStatus, RunResultState, RunType

from dq.engine.databricks.timeliness import GRACE, NotJudged, Report, Schedule
from dq.engine.databricks.timeliness import report as judge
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
        window, or a name no job of ``created_by`` answers.

        The job is judged in its schedule's own time zone, on the Quartz
        expression Databricks runs. Needs no Spark.

        Args:
            jobs: The jobs' names.
            created_by: The user whose jobs are read (``creator_user_name``).
            since: Where the window begins, aware. Databricks times a run
                from its start.
            until: Where the window ends, aware; now, where not given.
            grace: How long after a fire a run may start and still be its
                run. A fire within the grace of ``until`` is not judged
                yet.

        Raises:
            dq.schedule.NotQuartz: For a schedule's expression Quartz would
                refuse, with Quartz's reason.
            dq.schedule.TooManyFires: For a schedule that fires more than
                ten thousand times in the window.
        """
        until = datetime.now(timezone.utc) if until is None else until
        report, _runs = self._judged(jobs, created_by, since, until, grace)
        return report

    def _judged(self, jobs, created_by, since, until, grace):
        """Return the report, and each judged job's runs, by job id."""
        schedules, runs, said = [], {}, []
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
                runs[schedule.job_id] = self._runs_of(job, since, until)
                schedules.append(schedule)
        found = judge(
            schedules,
            lambda schedule: runs[schedule.job_id]["starts"],
            since,
            until,
            grace,
        )
        return (
            Report(
                found.judged,
                found.not_judged + tuple(NotJudged(s, why) for s, why in said),
            ),
            {job_id: value["runs"] for job_id, value in runs.items()},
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

    def _runs_of(self, job, since, until):
        """Return the job's runs in a window: ``{"runs": [...], "starts": [...]}``.

        Only runs the schedule asked for are read (``JOB_RUN``): a run
        started by hand, or a run of one task, is not a scheduled run.
        """
        found = list(
            self._workspace_client.jobs.list_runs(
                job_id=job.job_id,
                start_time_from=_milliseconds(since),
                start_time_to=_milliseconds(until),
                run_type=RunType.JOB_RUN,
            )
        )
        return {
            "runs": found,
            "starts": [
                datetime.fromtimestamp(run.start_time / 1000, timezone.utc)
                for run in found
                if run.start_time is not None
            ],
        }

    def check_scheduled_jobs_timeliness(
        self, spark, domain, jobs_to_monitor, job_created_by, last_run, until=None
    ):
        """Deprecated: write whether scheduled Databricks jobs ran on time.

        Deprecated since the arithmetic moved to Quartz (SPEC-026): use
        ``timeliness``, which returns outcomes for the report, the sinks
        and the gate. This still writes the three names of rows its
        readers know -- ``Timeliness.IngestionTime``,
        ``Timeliness.Invocations``, ``Timeliness.MissedInvocations`` -- on
        the new arithmetic: each job judged in its own time zone, a paused
        schedule or one with a condition not judged, and a fire within
        the grace of the window's end not judged yet.

        Args:
            spark: Active SparkSession.
            domain: Domain label used for metric table naming.
            jobs_to_monitor: List of job names to check.
            job_created_by: Username filter for job ownership.
            last_run: Epoch timestamp (milliseconds) marking the lookback start.
            until: Where the window ends, aware; now, where not given.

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
        until = datetime.now(timezone.utc) if until is None else until
        report, runs = self._judged(
            jobs_to_monitor, job_created_by, _instant(last_run), until, GRACE
        )

        rows = []
        for found in report.judged:
            name, job_id = found.schedule.job_name, found.schedule.job_id
            for run in runs[job_id]:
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
        for not_judged in report.not_judged:
            logger.warning(
                "Not judging the runs of Databricks job %s: %s",
                not_judged.schedule.job_name,
                not_judged.why,
            )

        if rows:
            _write(spark, domain, rows, F)


def _spark_functions():
    """Return PySpark's functions. Only the method that writes the table
    needs them: ``timeliness`` runs where PySpark is not installed."""
    from pyspark.sql import functions

    return functions


def _write(spark, domain, rows, F):
    """Write the rows of a timeliness check to the domain's metrics table."""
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
