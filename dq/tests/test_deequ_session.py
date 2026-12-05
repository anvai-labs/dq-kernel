# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""What a Deequ rule with an assertion leaves in a session.

pydeequ starts PySpark's callback server itself, for every check that takes
a Python function: on a thread that is not a daemon, and without telling the
JVM. Measured on Spark 3.5.9, that left a job that did not end, and a JVM
that could not call Python back on a thread of its own -- a stream's
``foreachBatch`` callback. The kernel starts the server PySpark's way before
it hands pydeequ a function (``dq.spark_callbacks``).

The job is run in a process of its own, as a real one is: its session is
fresh, so nothing an earlier test did can stand in for the repair.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from dq.tests.conftest import skip_unless_deequ_rides

skip_unless_deequ_rides()
from py4j.java_gateway import JavaObject
from pyhocon import ConfigFactory

from dq.dq_framework import DQFramework
from dq.engine.deequ import deequ_check, deequ_constraints_builder
from dq.engine.deequ.deequ_constraints_builder import DeequConstraintsBuilder
from dq.engine.schemavalidation import schemavalidation_engine
from dq.engine.schemavalidation.schemavalidation_engine import SchemavalidationEngine
from dq.spark_callbacks import ensure_the_jvm_can_call_python
from dq.tests.schemavalidation_support import people_df, schema_validation_config

pytestmark = pytest.mark.spark

ROOT = Path(__file__).resolve().parents[2]

#: Seconds a job may take that starts a JVM, runs one Deequ rule and a
#: stream -- and, without the repair, never ends.
BOUND = 150

#: A job as a real one is written: a rule with an assertion, then a stream
#: with a callback of its own. It says what it measured, one JSON object a
#: line, and whether it then ends is its exit status.
A_JOB = """
import json
import os
import shutil
import tempfile
import threading
from pathlib import Path

import pydeequ
from py4j.java_gateway import JavaObject
from pyhocon import ConfigFactory
from pyspark.sql import SparkSession

from dq.dq_framework import DQFramework

spark = (
    SparkSession.builder.master("local[2]").appName("a-job")
    .config("spark.jars", "lib/deequ-2.0.21-spark-3.5.jar,lib/dqdl-1.0.0.jar")
    .config("spark.jars.excludes", pydeequ.f2j_maven_coord)
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
gateway = spark.sparkContext._gateway
jvm = JavaObject("GATEWAY_SERVER", gateway._gateway_client)

frame = spark.createDataFrame([(1, "a"), (None, "b")], "id int, name string")
PACK = (
    "dqframework { dqrules = [{ name = orders, engine = deequ, checks = ["
    ' { constraint = hasSize, constraint_name = rows_present,'
    ' assertion = "lambda size: size >= 999" } ] }] }'
)
outcomes = DQFramework(spark, ConfigFactory.parse_string(PACK), default_dataframe=frame).run()
server = gateway.__dict__.get("_callback_server")
print(json.dumps({
    "failed": sorted(outcome["check"] for outcome in outcomes if not outcome["success"]),
    "listening": None if server is None else server.get_listening_port(),
    "daemon": None if server is None else server.thread.daemon,
    "told": jvm.getCallbackClient().getPort(),
}), flush=True)

where = Path(tempfile.mkdtemp(prefix="dq-a-job-")).resolve()
written, watched = where / "written", where / "watched"
watched.mkdir()
spark.createDataFrame([(1, "a"), (2, "b")], "id int, name string").coalesce(1).write.parquet(
    str(written)
)
reached = threading.Semaphore(0)


def note(batch_df, batch_id):
    reached.release()


query = (
    spark.readStream.format("parquet").schema("id int, name string").load(str(watched))
    .writeStream.trigger(processingTime="300 milliseconds").foreachBatch(note)
    .queryName("a-job")
    .start()
)
held = where / "holding"
shutil.copy(next(written.glob("*.parquet")), held)
os.rename(held, watched / "one.parquet")
print(json.dumps({"reached": reached.acquire(timeout=20)}), flush=True)
query.stop()
shutil.rmtree(where, ignore_errors=True)
spark.stop()
"""


def said(job):
    """Return the JSON objects a job said, one a line."""
    return [
        json.loads(line) for line in job.stdout.splitlines() if line.startswith("{")
    ]


def test_a_job_that_ran_a_deequ_rule_with_an_assertion_ends_and_its_jvm_can_call_back():
    environment = dict(os.environ, PYSPARK_PYTHON=sys.executable)
    try:
        job = subprocess.run(
            [sys.executable, "-c", A_JOB],
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=BOUND,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        output = error.stdout or ""
        if isinstance(output, bytes):
            output = output.decode("utf-8", "replace")
        pytest.fail(f"the job did not end within {BOUND} s. It said: {output[-600:]!r}")
    assert (
        job.returncode == 0
    ), f"the job ended with {job.returncode}: {job.stderr[-1500:]}"
    session, stream = said(job)
    # The rule ran, through its assertion: the check it failed is the one
    # configured to fail (the frame has two rows).
    assert session["failed"] == ["rows_present"]
    # PySpark's server, whoever would have started it: a daemon, and told.
    assert session["daemon"] is True
    assert session["told"] == session["listening"]
    # The JVM called Python back on a thread of its own: the stream's batch
    # reached a callback that is not the kernel's.
    assert stream == {"reached": True}


@pytest.fixture
def whole_before_pydeequ_is_handed_a_function(monkeypatch):
    """Count the repair where the kernel calls it, and what pydeequ is handed.

    ``made`` gets, for every Python function pydeequ is handed, how many
    times the repair had run by then. The stand-in counts, and does the
    work: the session is left as the engine leaves it.
    """
    from pydeequ.scala_utils import ScalaFunction1

    made, whole = [], []
    handed = ScalaFunction1.__init__

    def recording(self, gateway, function):
        made.append(len(whole))
        handed(self, gateway, function)

    monkeypatch.setattr(ScalaFunction1, "__init__", recording)
    for module in (deequ_check, deequ_constraints_builder, schemavalidation_engine):
        monkeypatch.setattr(
            module,
            "ensure_the_jvm_can_call_python",
            lambda: (whole.append(1), ensure_the_jvm_can_call_python()),
        )
    return made, whole


def test_the_deequ_engine_makes_the_session_whole_before_pydeequ_is_handed_a_function(
    spark, whole_before_pydeequ_is_handed_a_function
):
    frame = spark.createDataFrame([(1, "a"), (None, "b")], "id int, name string")
    pack = ConfigFactory.parse_string(
        "dqframework { dqrules = [{ name = orders, engine = deequ, checks = ["
        " { constraint = hasCompleteness, constraint_name = names_complete, column = name,"
        ' assertion = "lambda value: value >= 0.5" } ] }] }'
    )
    DQFramework(spark, pack, default_dataframe=frame).run()

    made, _whole = whole_before_pydeequ_is_handed_a_function
    assert made, "the rule handed pydeequ no function: nothing was measured"
    assert min(made) >= 1  # every function, after the session was made whole


def test_the_schema_validation_engine_makes_the_session_whole_first(
    spark, whole_before_pydeequ_is_handed_a_function
):
    """A unique constraint is asserted with a Python function."""
    config = schema_validation_config(name="people", unique_constraints=[["name"]])
    frame = people_df(spark)
    frame.createOrReplaceTempView("temp_data_table")
    SchemavalidationEngine(config).apply(frame, repository=None)

    made, _whole = whole_before_pydeequ_is_handed_a_function
    assert made, "the constraints handed pydeequ no function: nothing was measured"
    assert min(made) >= 1


def test_the_constraints_builder_makes_the_session_whole_first(
    spark, whole_before_pydeequ_is_handed_a_function
):
    frame = spark.createDataFrame([(1, "a"), (2, None)], "id int, name string")
    suggestions = {
        "constraint_suggestions": [
            {
                "code_for_constraint": '.hasCompleteness("name", lambda value: value >= 0.5)',
                "column_name": "name",
                "description": "'name' is at least half complete",
                "rule_description": "complete, so kept complete",
            }
        ]
    }
    DeequConstraintsBuilder().run_dqrules_for_dataset(spark, frame, suggestions)

    made, _whole = whole_before_pydeequ_is_handed_a_function
    assert made, "the suggestion handed pydeequ no function: nothing was measured"
    assert min(made) >= 1


def test_a_session_the_jvm_is_no_longer_told_of_is_told_again(spark):
    gateway = spark.sparkContext._gateway
    jvm = JavaObject("GATEWAY_SERVER", gateway._gateway_client)
    ensure_the_jvm_can_call_python()  # a server listens now, whoever started it
    server = gateway.__dict__["_callback_server"]
    # What pydeequ's start leaves: a server listening, and the JVM at its default.
    jvm.resetCallbackClient(jvm.getCallbackClient().getAddress(), 25334)
    try:
        assert jvm.getCallbackClient().getPort() == 25334
        ensure_the_jvm_can_call_python()
        told = jvm.getCallbackClient().getPort()
        assert told == server.get_listening_port() == gateway._python_proxy_port
    finally:
        ensure_the_jvm_can_call_python()
