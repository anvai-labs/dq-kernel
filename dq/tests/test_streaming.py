# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The streaming runner's contract, with no frame library (SPEC-022: G1–G5, G7, G8).

A batch is a list of rows behind a stand-in for a frame, and an engine is
one that says whether every row is whole. What is measured here is the
callback's: that it judges and evidences as the batch path does, builds
once, keeps nothing, and stops a stream when it should. That it does so on
a real stream is ``test_streaming_spark.py``'s.
"""

import gc
import logging
import weakref
from types import SimpleNamespace

import pytest
from pyhocon import ConfigFactory

from dq.engine.checkspec import build_result
from dq.engine.dq_engine import DQEngine
from dq.exceptions import ConfigurationError, ValidationError
from dq.notifier import InMemoryNotifier
from dq.observability import InMemoryObserver
from dq.sinks import GATE_RECORD, OUTCOMES_RECORD, InMemorySink
from dq.streaming import ON_FAILURE, has_rows, per_batch

#: Two rules, each answered by one check that passes when every row is whole.
PACK = """
dqframework {
  gate { fail_on = "error" }
  dqrules = [
    { name = ids, engine = fake, checks = [] }
    { name = more, engine = fake, checks = [] }
  ]
}
"""


def a_pack(policy="error", **lines):
    """Return ``PACK`` under the gate ``policy``, with one more line for each
    of ``lines`` (a key and its value as HOCON spells them)."""
    said = PACK.replace('fail_on = "error"', f'fail_on = "{policy}"')
    for key, value in lines.items():
        said = said.replace("  dqrules = [", f"  {key} = {value}\n  dqrules = [")
    return ConfigFactory.parse_string(said)


class Frame:
    """A stand-in for a frame: its rows, and an RDD that says if it is empty."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.rdd = self

    def isEmpty(self):
        return not self.rows


class Table:
    """A stand-in for a frame with a length and no RDD."""

    def __init__(self, rows):
        self.rows = list(rows)

    def __len__(self):
        return len(self.rows)


class Marker:
    """What an engine leaves in an outcome, to ask later whether it is alive."""

    def __str__(self):
        return "marked"


class Engine(DQEngine):
    """Says whether every row is whole, and remembers what it was asked."""

    def __init__(self, config, dqts=None):
        super().__init__(config, dqts)
        self.keys = [dqts]
        self.seen = []
        #: A sentinel inside each outcome's details, weakly held: whether an
        #: outcome is alive once the callback has returned.
        self.answered = []

    def for_run(self, dqts):
        self.keys.append(dqts)
        return super().for_run(dqts)

    def level(self):
        return "error"

    def _execute(self, dataframe, prepared):
        self.seen.append(list(dataframe.rows))
        whole = all(row is not None for row in dataframe.rows)
        marker = Marker()
        self.answered.append(weakref.ref(marker))
        return [
            build_result(
                f"{self._config['name']}_whole",
                whole,
                {"marker": str(marker)},
                criticality=self.level(),
            )
        ]

    def _persist_outcomes(self, repository, metrics, dataframe):
        pass  # rows behind a stand-in cannot be framed for a Spark sink


BUILT = []


def counting(rule, run_key):
    """A loader that counts, and stands in for the registry's."""
    BUILT.append(Engine(rule.definition, run_key))
    return BUILT[-1]


class RecordingSink(InMemorySink):
    """An in-memory sink that also remembers each run's key and identity."""

    def __init__(self):
        super().__init__()
        self.scopes = []

    def run_scope(self, run_key, identity=None):
        self.scopes.append((run_key, dict(identity or {})))
        return super().run_scope(run_key, identity)


def a_callback(loader=counting, pack=None, **differences):
    """Return ``(callback, sink, observer)`` for ``pack`` (the two rules by
    default), built fresh."""
    BUILT.clear()
    pack = a_pack() if pack is None else pack
    sink, observer = RecordingSink(), InMemoryObserver()
    given = dict(
        job_id="application_1",
        stream="orders-landing",
        sink=sink,
        observer=observer,
        notifier=InMemoryNotifier(),
        load_engine=loader,
    )
    given.update(differences)
    callback = per_batch(pack, **given)
    return callback, sink, observer


def runs_of(sink, kind=OUTCOMES_RECORD):
    """Return ``{run_key: [rows]}`` of what a sink kept under ``kind``."""
    kept = {}
    for key, row in sink.kept(kind, before=10**13, limit=100):
        kept.setdefault(key, []).append(row)
    return kept


def said_by_the_stream(caplog):
    """Return what the logger ``dq.streaming`` said, and nothing else captured.

    Making the callback asks the JVM two things, which py4j reports at
    DEBUG; where an earlier test ran a command with ``--verbose`` the root
    logger is left at DEBUG, and those records are captured as well.
    """
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "dq.streaming"
    ]


def keys_of(sink):
    return [key for key, _identity in sink.scopes]


def recorded(sink, kind, key):
    """Return the rows of the run record ``sink`` kept under ``kind`` for ``key``."""
    return [row for run, row in sink.kept(kind, before=key + 1, limit=1) if run == key]


def identities_of(sink):
    return [identity["streaming"] for _key, identity in sink.scopes]


# ---------------------------------------------------------------------- G7


@pytest.fixture
def jvm_told(monkeypatch):
    """Stand in for the repair a callback makes when it is made, and count.

    The JVM calls a stream's callback back on a thread of its own; that the
    repair holds on a session is ``test_deequ_session.py``'s and
    ``test_spark_callbacks.py``'s.
    """
    asked = []
    monkeypatch.setattr(
        "dq.streaming.ensure_the_jvm_can_call_python", lambda: asked.append(1)
    )
    return asked


@pytest.mark.parametrize(
    ("pack", "given", "refused"),
    [
        (a_pack(), {"stream": "  "}, "needs the stream's name"),
        (a_pack(), {"job_id": None}, "needs a job id"),
        (a_pack(), {"on_failure": "shout"}, r"must be one of \('log', 'raise'\)"),
        (ConfigFactory.parse_string("dqframework {}"), {}, "No dqrules"),
        (
            a_pack(policy="sometimes"),
            {},
            r"fail_on must be one of \('any', 'error', 'never'\), got 'sometimes'",
        ),
        (
            a_pack(policies="[{ policy = freshness, max_age = 1h }]"),
            {"sink": None},  # nothing keeps a history: the pack has no repository
            "configure a repository that keeps",
        ),
    ],
    ids=[
        "a-blank-stream-name",
        "no-job-id",
        "an-unknown-failure-policy",
        "a-pack-with-no-rules",
        "a-gate-policy-that-is-not-one",
        "a-policy-named-where-nothing-keeps-a-history",
    ],
)
def test_what_the_callback_needs_of_the_pack_is_judged_when_the_callback_is_made(
    pack, given, refused, jvm_told
):
    """Refused when the callback is made -- before the query starts, and
    before an engine is built -- not at the first batch."""
    BUILT.clear()
    with pytest.raises(ConfigurationError, match=refused):
        a_callback(pack=pack, **given)
    assert BUILT == []
    assert jvm_told == []  # nothing is done for a callback that is refused


def test_an_engine_that_cannot_be_loaded_is_refused_when_the_callback_is_made(
    jvm_told,
):
    def broken(rule, run_key):
        raise ConfigurationError(f"no engine called {rule.engine!r}")

    with pytest.raises(ConfigurationError, match="no engine called 'fake'"):
        a_callback(loader=broken)
    assert jvm_told == []


def test_a_notifier_that_cannot_be_built_is_refused_when_the_callback_is_made(
    jvm_told,
):
    with pytest.raises(ConfigurationError, match="sentry"):
        a_callback(pack=a_pack(notifiers='[{ type = "sentry" }]'), notifier=None)
    assert jvm_told == []


def test_a_batch_s_result_must_go_somewhere():
    """A batch run returns its outcomes to its caller. A stream has none:
    unless they are kept, or someone is told of them, a batch would be
    judged and forgotten."""
    told = dict(job_id="j", stream="s", load_engine=counting)
    with pytest.raises(ConfigurationError, match="a stream has no caller to return"):
        per_batch(a_pack(), **told)
    assert callable(per_batch(a_pack(), sink=RecordingSink(), **told))
    assert callable(per_batch(a_pack(), observer=InMemoryObserver(), **told))
    assert callable(per_batch(a_pack(), notifier=InMemoryNotifier(), **told))
    configured = a_pack(notifiers='[{ type = "memory" }]')
    assert callable(per_batch(configured, **told))
    told_observer = a_pack(observers='[{ type = "memory" }]')
    assert callable(per_batch(told_observer, **told))


# ---------------------------------------------------------------------- G8


def test_the_jvm_is_told_where_python_listens_when_the_callback_is_made(jvm_told):
    """The JVM calls a stream's callback back on a thread of its own, through
    the session's callback server at the port it was told. Whoever started
    that server -- pydeequ starts one for every assertion, and never tells
    the JVM -- the JVM is told before the query can start: once, when the
    callback is made."""
    callback, _sink, _observer = a_callback()
    assert callable(callback) and jvm_told == [1]
    callback(Frame([1]), 0)
    callback(Frame([None]), 1)
    assert jvm_told == [1]  # not again for a batch


# ---------------------------------------------------------------------- G1


def test_each_batch_that_carries_rows_is_one_run_under_its_own_key():
    callback, sink, observer = a_callback()
    for batch_id, rows in enumerate(([1, None], [], [None], [1, 2])):
        callback(Frame(rows), batch_id)

    # Batch 1 carried nothing and was not judged; the others are three runs.
    keys = keys_of(sink)
    assert len(keys) == 3 and keys == sorted(set(keys))
    assert identities_of(sink) == [
        {"stream": "orders-landing", "batch_id": 0},
        {"stream": "orders-landing", "batch_id": 2},
        {"stream": "orders-landing", "batch_id": 3},
    ]
    kept = runs_of(sink)
    assert sorted(kept) == keys
    assert {key: [row["check"] for row in rows] for key, rows in kept.items()} == {
        key: ["ids_whole", "more_whole"] for key in keys
    }
    assert {row["jobid"] for rows in kept.values() for row in rows} == {"application_1"}
    assert {row["ts"] for key, rows in kept.items() for row in rows} == set(keys)
    assert [runs_of(sink, GATE_RECORD)[key][0]["passed"] for key in keys] == [
        False,
        False,
        True,
    ]
    # The observer was told of each run, as of a batch run's.
    assert observer.notifications.count("run_started") == 3
    assert observer.events[0][1].dataset == "orders-landing"


def test_the_run_keys_are_strictly_increasing_even_in_one_millisecond(monkeypatch):
    """Two batches cannot have one key: the second takes the millisecond
    after the first's."""
    monkeypatch.setattr(
        "dq.streaming.time", SimpleNamespace(time_ns=lambda: 5_000_000_000_000)
    )
    callback, sink, _observer = a_callback()
    for batch_id in range(4):
        callback(Frame([1]), batch_id)
    assert keys_of(sink) == [5_000_000, 5_000_001, 5_000_002, 5_000_003]
    assert [identity["batch_id"] for identity in identities_of(sink)] == [0, 1, 2, 3]


def test_the_evidence_belongs_to_the_pack_s_dataset_or_else_to_the_stream():
    _callback, _sink, observer = a_callback()
    _callback(Frame([1]), 0)
    assert observer.events[0][1].dataset == "orders-landing"

    callback, _sink, observer = a_callback(pack=a_pack(dataset='"orders_2026"'))
    callback(Frame([1]), 0)
    assert observer.events[0][1].dataset == "orders_2026"


# ---------------------------------------------------------------------- G2


def test_under_the_log_policy_a_failed_batch_is_said_and_the_stream_goes_on(caplog):
    callback, sink, _observer = a_callback()
    with caplog.at_level(logging.ERROR, logger="dq.streaming"):
        callback(Frame([None]), 0)  # fails
        callback(Frame([1]), 1)  # passes
    (said,) = said_by_the_stream(caplog)
    assert said == (
        "stream 'orders-landing', batch 0, run {}: the gate failed under error; "
        "blocking: ids_whole, more_whole; advisory: none".format(keys_of(sink)[0])
    )
    assert len(runs_of(sink)) == 2


def test_under_the_raise_policy_the_stream_stops_after_the_batch_s_evidence():
    callback, sink, _observer = a_callback(on_failure="raise")
    callback(Frame([1]), 0)
    with pytest.raises(ValidationError) as stopped:
        callback(Frame([None]), 1)
    key = keys_of(sink)[1]
    assert str(stopped.value) == (
        f"stream 'orders-landing', batch 1, run {key}: the gate failed under error; "
        "blocking: ids_whole, more_whole; advisory: none"
    )
    # Said once the run had committed: the evidence is there, under its key.
    assert [row["success"] for row in runs_of(sink)[key]] == [False, False]
    assert runs_of(sink, GATE_RECORD)[key][0]["passed"] is False


def test_what_blocks_and_what_is_only_advisory_are_both_named():
    """The gate's own words. The second rule's check is a warning: under
    "error" it fails and is reported without stopping anything; under "any"
    a failed warning blocks like any other failure (ADR-013)."""

    class SecondWarns(Engine):
        def level(self):
            return "warn" if self._config["name"] == "more" else "error"

    def warn_on_second(rule, run_key):
        BUILT.append(SecondWarns(rule.definition, run_key))
        return BUILT[-1]

    callback, _sink, _observer = a_callback(loader=warn_on_second, on_failure="raise")
    with pytest.raises(ValidationError) as stopped:
        callback(Frame([None]), 0)
    assert str(stopped.value).endswith(
        "the gate failed under error; blocking: ids_whole; advisory: more_whole"
    )

    callback, _sink, _observer = a_callback(
        loader=warn_on_second, pack=a_pack(policy="any"), on_failure="raise"
    )
    with pytest.raises(ValidationError) as stopped:
        callback(Frame([None]), 0)
    assert str(stopped.value).endswith(
        "the gate failed under any; blocking: ids_whole, more_whole; advisory: none"
    )


# ---------------------------------------------------------------------- G3


def test_an_engine_is_built_once_and_serves_every_batch():
    callback, sink, _observer = a_callback()
    assert len(BUILT) == 2  # one per rule, when the callback was made
    callback(Frame([1]), 0)
    callback(Frame([None]), 1)
    callback(Frame([1]), 2)
    assert len(BUILT) == 2
    keys = keys_of(sink)
    for engine in BUILT:
        # Restamped with each batch's key before it ran, and saw every batch.
        assert engine.keys == [engine.keys[0], *keys]
        assert engine._dqts == keys[-1]
        assert engine.seen == [[1], [None], [1]]


def test_an_engine_written_without_for_run_is_used_all_the_same():
    class Old:
        """An engine written before ``for_run`` existed."""

        def __init__(self):
            self.runs = 0

        def apply(self, dataframe, repository=None):
            self.runs += 1
            return [build_result("whole", True, {})]

    old = Old()
    callback, sink, _observer = a_callback(loader=lambda rule, run_key: old)
    callback(Table([1]), 0)
    assert (old.runs, len(keys_of(sink))) == (2, 1)  # both rules, the one engine


# ---------------------------------------------------------------------- G4


def test_nothing_of_a_batch_stays_alive_once_its_callback_has_returned():
    callback, sink, _observer = a_callback()
    frames = []
    for batch_id, rows in enumerate(([1, None], [1], [None])):
        frame = Frame(rows)
        frames.append(weakref.ref(frame))
        callback(frame, batch_id)
        del frame
    gc.collect()
    # The frames, and the outcomes the engines answered, are gone.
    assert [reference() is None for reference in frames] == [True, True, True]
    markers = [reference() for engine in BUILT for reference in engine.answered]
    assert markers == [None] * 6
    # What was kept is the sink's own copy, under the batches' keys.
    assert sorted(runs_of(sink)) == keys_of(sink)


# ---------------------------------------------------------------------- G5


def test_a_batch_with_no_rows_is_not_judged():
    callback, sink, observer = a_callback()
    callback(Frame([]), 0)
    callback(Table([]), 1)
    assert (sink.scopes, observer.notifications, BUILT[0].seen) == ([], (), [])
    # Asked to judge it, the callback does.
    callback, sink, _observer = a_callback(skip_empty=False)
    callback(Frame([]), 0)
    assert identities_of(sink) == [{"stream": "orders-landing", "batch_id": 0}]


@pytest.mark.parametrize("policy", ON_FAILURE)
def test_a_batch_that_could_not_be_judged_stops_the_stream_whatever_the_policy(policy):
    class Broken(Engine):
        def _execute(self, dataframe, prepared):
            raise RuntimeError("the vendor lost its context")

    callback, sink, observer = a_callback(
        loader=lambda rule, key: Broken(rule.definition, key), on_failure=policy
    )
    with pytest.raises(RuntimeError, match="the vendor lost its context"):
        callback(Frame([None]), 0)
    assert sink._kept == {}  # it left no evidence
    # The run was still announced, with its error, by the run core.
    (finished,) = [event for kind, event in observer.events if kind == "run_finished"]
    assert "RuntimeError: the vendor lost its context" in finished.error


# ------------------------------------------------------------- reading a frame


@pytest.mark.parametrize(
    ("frame", "rows"),
    [
        (Frame([1]), True),
        (Frame([]), False),
        (Table([1, None]), True),
        (Table([]), False),
    ],
)
def test_whether_a_frame_holds_a_row_is_read_without_a_library(frame, rows):
    assert has_rows(frame) is rows


def test_the_policy_words_are_the_two_a_stream_knows():
    assert ON_FAILURE == ("log", "raise")
