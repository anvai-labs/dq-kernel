# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The streaming runner on a real stream (SPEC-022: G1–G6, G8).

A stream is a parquet source over a directory that starts empty; each
batch is one file renamed into it once the batch before it is done, which
Spark reads as its own micro-batch (measured: ids 0, 1, 2). Every wait is
bounded, and each test stops its own query: a stream's ending is not
waited for.
"""

import gc
import json
import logging
import os
import shutil
import threading
import time
import weakref
from pathlib import Path

import pytest
from py4j.java_gateway import JavaObject
from pyhocon import ConfigFactory

pytestmark = pytest.mark.spark

ROOT = Path(__file__).resolve().parents[2]

from pyspark.errors import StreamingQueryException  # noqa: E402

from dq.exceptions import ValidationError  # noqa: E402

from dq.dq_framework import DQFramework  # noqa: E402
from dq.engine.dq_engine import DQEngine  # noqa: E402
from dq.engine.engine_loader import EngineLoader  # noqa: E402
from dq.notifier import InMemoryNotifier  # noqa: E402
from dq.observability import InMemoryObserver  # noqa: E402
from dq.spark_callbacks import ensure_the_jvm_can_call_python  # noqa: E402
from dq.sqlalchemy_sink import SqlAlchemyOutcomeSink  # noqa: E402
from dq.streaming import per_batch  # noqa: E402
from dq.tests.sink_support import provision  # noqa: E402
from dq.tests.sink_support import rows as stored  # noqa: E402
from dq.tests.sink_support import sqlite_engine  # noqa: E402
from dq.sinks import GATE_RECORD, OUTCOMES_RECORD  # noqa: E402
from dq.tests.test_streaming import (  # noqa: E402
    RecordingSink,
    identities_of,
    keys_of,
    recorded,
    said_by_the_stream,
)

SCHEMA = "id int, name string"
DIGEST = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
STREAM = "orders-landing"

#: One portable rule, answered by two checks: names are complete (an error)
#: and there is at least one row (a warning).
PACK = f"""
dqframework {{
  gate {{ fail_on = "error" }}
  dqrules = [{{
    name = batches, engine = portable, dataframes = ["default"], dataset = orders,
    snapshot_sha256 = "{DIGEST}", adapter = "spark",
    plan = [
      {{ constraint = isComplete, constraint_name = names_complete, column = name, level = Error }}
      {{ constraint = hasSize, constraint_name = rows_present,
         assertion = "lambda size: size >= 1", level = Warning }}
    ]
  }}]
}}
"""


#: The same rule for a rate source's frame, whose columns are a timestamp
#: and a ``value``.
RATE_PACK = f"""
dqframework {{
  gate {{ fail_on = "error" }}
  dqrules = [{{
    name = rate, engine = portable, dataframes = ["default"], dataset = rate,
    snapshot_sha256 = "{DIGEST}", adapter = "spark",
    plan = [
      {{ constraint = isComplete, constraint_name = values_complete, column = value, level = Error }}
    ]
  }}]
}}
"""


def a_batch(spark, where: Path, first: int, *, whole: bool):
    """Return the one parquet file of a batch: four rows, one name null
    unless ``whole``."""
    names = [f"n{first + row}" for row in range(4)]
    if not whole:
        names[1] = None
    written = where / f"written-{first}"
    frame = spark.createDataFrame(
        [(first * 10 + row, name) for row, name in enumerate(names)], SCHEMA
    )
    frame.coalesce(1).write.mode("overwrite").parquet(str(written))
    return next(written.glob("*.parquet"))


class AStream:
    """A parquet stream over a directory that starts empty, fed one file at a
    time: the next file is renamed in once the batch before it is done."""

    def __init__(self, spark, where: Path, batches, callback):
        self.spark, self.batches, self.callback = spark, list(batches), callback
        self.watched = where / "watched"
        self.watched.mkdir()
        self.seen = []
        self.frames = []
        self.errors = []
        self.done = threading.Semaphore(0)

    def drop(self, leaf: Path):
        """Put one file where the stream reads, whole at once."""
        held = self.watched.parent / f"holding-{leaf.name}"
        shutil.copy(leaf, held)
        os.rename(held, self.watched / leaf.name)

    def _on_batch(self, batch_df, batch_id):
        try:
            self.callback(batch_df, batch_id)
        except Exception as error:  # noqa: BLE001 - the stream's to report
            self.errors.append(error)
            raise
        finally:
            self.seen.append(batch_id)
            self.frames.append(weakref.ref(batch_df))
            number = len(self.seen)
            if number < len(self.batches) and not self.errors:
                self.drop(self.batches[number])
            else:
                self.done.release()

    def run(self):
        query = (
            self.spark.readStream.format("parquet")
            .schema(SCHEMA)
            .load(str(self.watched))
            .writeStream.trigger(processingTime="300 milliseconds")
            .foreachBatch(self._on_batch)
            .queryName(f"orders-{self.watched.parent.name}")
            .start()
        )
        self.drop(self.batches[0])
        try:
            # Bounded by the stream's own life too: a query that has ended
            # by itself is not waited a minute for.
            deadline = time.monotonic() + 120
            while not self.done.acquire(timeout=0.5):
                assert time.monotonic() < deadline, f"batches seen: {self.seen}"
                if not query.isActive:
                    break
            failed = None
            try:
                query.awaitTermination(timeout=10)
            except StreamingQueryException as error:
                failed = error
            return failed
        finally:
            query.stop()
            try:
                query.awaitTermination()
            except StreamingQueryException:
                pass


def batches_of(spark, where: Path, count=3, *, whole_from=None):
    """Return ``count`` batch files; each has a null name unless its number
    is at least ``whole_from``."""
    return [
        a_batch(
            spark, where, number, whole=whole_from is not None and number >= whole_from
        )
        for number in range(count)
    ]


def identities(engine):
    """Return ``[(run_key, batch_id)]`` of the runs a durable sink recorded."""
    found = []
    for row in stored(engine, "SELECT run_key, identity FROM dq.runs ORDER BY run_key"):
        identity = row["identity"]
        found.append(
            (
                row["run_key"],
                (json.loads(identity) if isinstance(identity, str) else identity)[
                    "streaming"
                ]["batch_id"],
            )
        )
    return found


def a_callback(sink, observer, pack=PACK, **differences):
    """Return ``(callback, loader)`` on ``pack``, counting the engines built."""
    built = []

    def counting(rule, run_key):
        built.append(EngineLoader().load_engine(rule.engine, rule.definition, run_key))
        return built[-1]

    given = dict(
        job_id="application_1",
        stream=STREAM,
        sink=sink,
        observer=observer,
        notifier=InMemoryNotifier(),
        load_engine=counting,
    )
    given.update(differences)
    return per_batch(ConfigFactory.parse_string(pack), **given), built


# ---------------------------------------------------------------------- G1


def test_each_batch_is_one_run_with_its_own_key_and_its_batch_number(
    spark, tmp_path, caplog
):
    """Three batches, each with a null name, so every gate fails: under the
    log policy the stream goes on, and each batch is one run -- built once,
    evidenced once, and let go."""
    engine = sqlite_engine(tmp_path)
    provision(engine, SqlAlchemyOutcomeSink(engine, dataset="orders").ddl_statements())
    observer = InMemoryObserver()
    callback, built = a_callback(
        SqlAlchemyOutcomeSink(engine, dataset="orders"), observer
    )
    stream = AStream(spark, tmp_path, batches_of(spark, tmp_path), callback)

    with caplog.at_level(logging.ERROR, logger="dq.streaming"):
        failed = stream.run()

    assert failed is None and stream.errors == []
    assert stream.seen == [0, 1, 2]
    # G1: one run per batch, keys of its own, each naming its batch.
    runs = identities(engine)
    assert [batch_id for _key, batch_id in runs] == [0, 1, 2]
    keys = [key for key, _batch_id in runs]
    assert keys == sorted(set(keys))
    said = said_by_the_stream(caplog)
    assert [message.split(", batch ")[1].split(",")[0] for message in said] == [
        "0",
        "1",
        "2",
    ]
    # The warning-level check passes (four rows); the error-level one fails.
    assert all(
        message.endswith(
            "the gate failed under error; blocking: names_complete; advisory: none"
        )
        for message in said
    )
    assert all(f"run {key}:" in message for key, message in zip(keys, said))
    types = stored(
        engine,
        "SELECT artifact_type, COUNT(*) AS n FROM dq.artifacts GROUP BY artifact_type",
    )
    assert {row["artifact_type"]: row["n"] for row in types} == {
        "gate": 3,
        "outcomes": 6,  # the record: one row an outcome, two outcomes a batch
        "metrics": 6,  # the engine's own artifacts, a row an outcome too
        "verifications": 6,
    }
    assert observer.notifications.count("run_started") == 3
    # G3: one engine, built when the callback was made, served every batch.
    assert len(built) == 1 and built[0]._dqts == keys[-1]
    # G4: nothing of a batch is alive once its callback has returned.
    gc.collect()
    assert [reference() is None for reference in stream.frames] == [True, True, True]


def test_the_same_pack_answers_the_same_through_the_framework_and_the_callback(
    spark, tmp_path
):
    """G6: the callback is the batch path, not a second one."""
    batch = spark.read.parquet(str(a_batch(spark, tmp_path, 0, whole=False).parent))
    through_the_framework = DQFramework(
        spark,
        ConfigFactory.parse_string(PACK),
        default_dataframe=batch,
        notifier=InMemoryNotifier(),
    ).run()
    sink = RecordingSink()
    callback, _built = a_callback(sink, InMemoryObserver())
    callback(batch, 0)
    (key,) = keys_of(sink)
    through_the_callback = recorded(sink, OUTCOMES_RECORD, key)

    def answered(outcomes):
        return sorted(
            (
                outcome["check"],
                outcome["success"],
                json.dumps(outcome["details"], sort_keys=True),
            )
            for outcome in outcomes
        )

    assert answered(through_the_framework) == answered(through_the_callback)
    assert [
        (check, success) for check, success, _details in answered(through_the_framework)
    ] == [
        ("names_complete", False),
        ("rows_present", True),
    ]


# ---------------------------------------------------------------------- G2


def test_under_the_raise_policy_the_stream_stops_after_the_failing_batch_s_evidence(
    spark, tmp_path
):
    sink = RecordingSink()
    callback, _built = a_callback(sink, InMemoryObserver(), on_failure="raise")
    stream = AStream(spark, tmp_path, batches_of(spark, tmp_path), callback)
    failed = stream.run()

    assert isinstance(failed, StreamingQueryException)
    assert stream.seen == [0]  # the batch that failed; no other ran
    (stopped,) = stream.errors
    assert isinstance(stopped, ValidationError)
    assert "batch 0" in str(stopped)
    # G2: the batch's evidence was persisted before the stream was stopped.
    (key,) = keys_of(sink)
    assert [row["success"] for row in recorded(sink, OUTCOMES_RECORD, key)] == [
        False,
        True,
    ]
    (gate,) = recorded(sink, GATE_RECORD, key)
    assert (gate["passed"], gate["blocking"]) == (False, ["names_complete"])
    assert len(sink.scopes) == 1


def test_a_batch_that_could_not_be_judged_stops_the_stream(spark, tmp_path):
    class Broken(DQEngine):
        def _execute(self, dataframe, prepared):
            raise RuntimeError("the vendor lost its context")

    sink = RecordingSink()
    callback, _built = a_callback(
        sink,
        InMemoryObserver(),
        load_engine=lambda rule, key: Broken(rule.definition, key),
    )
    stream = AStream(spark, tmp_path, batches_of(spark, tmp_path, 1), callback)
    failed = stream.run()
    assert isinstance(failed, StreamingQueryException)
    assert "RuntimeError: the vendor lost its context" in str(failed)
    assert sink._kept == {}  # it left no evidence


# ---------------------------------------------------------------------- G5


def test_a_batch_with_no_rows_is_not_judged(spark):
    sink = RecordingSink()
    callback, _built = a_callback(sink, InMemoryObserver())
    empty = spark.createDataFrame([], SCHEMA)
    callback(empty, 7)
    assert (sink.scopes, sink._kept) == ([], {})
    callback(spark.createDataFrame([(1, "ann")], SCHEMA), 8)
    assert [identity["streaming"]["batch_id"] for _key, identity in sink.scopes] == [8]


def test_the_rate_source_s_first_empty_batch_leaves_no_run(spark):
    """A rate source's first batch carries no rows (measured). Judging it
    would record a pass about no data. How many of its first batches are
    empty is the source's and the machine's: what is held is that no empty
    batch is judged, and that a batch with rows is."""
    sink = RecordingSink()
    callback, _built = a_callback(sink, InMemoryObserver(), pack=RATE_PACK)
    judged = threading.Semaphore(0)

    def noting(batch_df, batch_id):
        callback(batch_df, batch_id)
        if sink.scopes:
            judged.release()

    query = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", 50)
        .load()
        .writeStream.trigger(processingTime="500 milliseconds")
        .foreachBatch(noting)
        .queryName("rate-empty-first-batch")
        .start()
    )
    try:
        assert judged.acquire(timeout=90), "no batch with rows was judged"
    finally:
        query.stop()
        query.awaitTermination()
    judged_ids = [identity["streaming"]["batch_id"] for _key, identity in sink.scopes]
    assert judged_ids and 0 not in judged_ids
    for key in keys_of(sink):
        assert recorded(sink, OUTCOMES_RECORD, key)


# ---------------------------------------------------------------------- G8


def test_a_stream_is_reached_after_another_library_started_the_callback_server(
    spark, tmp_path
):
    """What pydeequ leaves in a session: a server listening, and the JVM
    still pointed at its default, where nothing listens. PySpark finds a
    server running and starts none, so a stream's callback is refused. The
    callback is made only once the JVM is told."""
    gateway = spark.sparkContext._gateway
    jvm = JavaObject("GATEWAY_SERVER", gateway._gateway_client)
    ensure_the_jvm_can_call_python()  # a server listens now, whoever started it
    listening = gateway.__dict__["_callback_server"].get_listening_port()
    jvm.resetCallbackClient(jvm.getCallbackClient().getAddress(), 25334)
    refused_at, reached_at = tmp_path / "refused", tmp_path / "reached"
    refused_at.mkdir()
    reached_at.mkdir()
    try:
        # Refused as it stands: the JVM calls back where nothing listens.
        plain = AStream(
            spark,
            refused_at,
            batches_of(spark, refused_at, 1),
            lambda batch_df, batch_id: None,
        )
        refused = plain.run()
        assert isinstance(refused, StreamingQueryException)
        assert "Error while obtaining a new communication channel" in str(refused)

        sink = RecordingSink()
        callback, _built = a_callback(sink, InMemoryObserver())
        # Told when the callback was made, before the query could start.
        assert jvm.getCallbackClient().getPort() == listening
        stream = AStream(spark, reached_at, batches_of(spark, reached_at), callback)
        failed = stream.run()
        assert failed is None and stream.errors == []
        assert stream.seen == [0, 1, 2]
        assert [identity["batch_id"] for identity in identities_of(sink)] == [0, 1, 2]
    finally:
        ensure_the_jvm_can_call_python()


# ------------------------------------------------------- the guide's own snippet


def test_the_overview_s_snippet_runs_as_written(spark, tmp_path, monkeypatch):
    """The Python the overview shows for a stream is the Python that runs:
    read out of the page, with only its two paths and the session given --
    and its trigger, which is a job's, made a test's."""
    import re
    from unittest.mock import patch

    overview = (ROOT / "docs" / "index.adoc").read_text(encoding="utf-8")
    section = overview.split("== Validating a stream", 1)[1]
    block = re.search(r"\[source,python\]\n----\n(.*?)\n----", section, flags=re.S)
    assert block, "the overview has no Python block under 'Validating a stream'"
    landing, checkpoint = tmp_path / "landing", tmp_path / "checkpoint"
    landing.mkdir()
    sink = RecordingSink()
    monkeypatch.setenv("DQ_POSTGRES_DSN", "postgresql://nowhere/none")
    given = dict(spark=spark, landing=str(landing), checkpoint=str(checkpoint))
    shown = block.group(1)
    assert 'trigger(processingTime="1 minute")' in shown
    shown = shown.replace(
        'processingTime="1 minute"', 'processingTime="300 milliseconds"'
    )
    with patch("dq.streaming.sink_from_config", return_value=sink):
        exec(compile(shown, "docs/index.adoc", "exec"), given)  # noqa: S102
        query = given["query"]
        written = tmp_path / "written"
        rows = [(1, "ann@example.com"), (2, None), (3, "cy@example.com")]
        spark.createDataFrame(rows, "order_id long, email string").coalesce(
            1
        ).write.parquet(str(written))
        leaf = next(written.glob("*.parquet"))
        for name in ("a.parquet", "b.parquet"):
            held = tmp_path / f"holding-{name}"
            shutil.copy(leaf, held)
            os.rename(held, landing / name)
            deadline = time.monotonic() + 60
            while (
                len(sink.scopes) < len(list(landing.iterdir()))
                and time.monotonic() < deadline
            ):
                time.sleep(0.2)
        query.stop()
        query.awaitTermination()

    # Two batches under the example's own pack: its rule, its gate policy.
    assert [identity["streaming"] for _key, identity in sink.scopes] == [
        {"stream": "orders-landing", "batch_id": 0},
        {"stream": "orders-landing", "batch_id": 1},
    ]
    (key,) = keys_of(sink)[:1]
    (gate,) = recorded(sink, GATE_RECORD, key)
    assert (gate["passed"], gate["advisory"]) == (True, ["emails_present"])
    found = {
        row["check"]: row["success"] for row in recorded(sink, OUTCOMES_RECORD, key)
    }
    assert found == {"order_id_complete": True, "emails_present": False}
