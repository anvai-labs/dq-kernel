# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""A run's record, and the history read from it (SPEC-020: G2, G5, G6, G7).

Measured before anything was built: the durable sink kept one row per run
and only the artifacts engines that persist write, each in its own shape,
so nothing could say what a run had decided. A run now keeps its record --
its outcomes in the kernel's one shape, and the gate's decision -- where
the sink keeps one, and the run after it reads it.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from pyhocon import ConfigFactory

from dq.config import RuleRef, parse_rule_pack
from dq.dq_framework import DQFramework
from dq.exceptions import ConfigurationError, RepositoryError
from dq.history import SinkHistory, history_for
from dq.notifier import InMemoryNotifier
from dq.observability import InMemoryObserver
from dq.policy import NO_BASELINE, policies_from_config
from dq.report import build_report
from dq.run import run_rules
from dq.runner import runnable
from dq.sinks import GATE_RECORD, OUTCOMES_RECORD, InMemorySink, RepositorySink
from dq.sqlalchemy_sink import SqlAlchemyOutcomeSink
from dq.utils.config_utils import load_config
from dq.tests.sink_support import provision
from dq.tests.sink_support import rows as stored
from dq.tests.sink_support import sqlite_engine
from dq.tests.history_support import MINUTE, NOW, ROWS, History, a_run, rows
from dq.tests.test_framework_contract import framework_with_rules
from dq.tests.test_spark_free import EXTRAS

ROOT = Path(__file__).resolve().parents[2]
HOUR = 3_600_000

#: The loader is stood in for where a run is driven here: what is installed
#: on this machine is not what these tests measure.
pytestmark = pytest.mark.usefixtures("the_loader_is_stood_in_for")

PACK = """
dqframework {
  gate { fail_on = "error" }
  dqrules = [{ engine = fake, checks = [1] }]
  policies = [
    { policy = freshness, max_age = 24h }
    { policy = volume_change, check = rows, metric = "observed.numerator", max_ratio = 0.5 }
    { policy = new_failure }
  ]
}
"""
POLICIES = policies_from_config(ConfigFactory.parse_string(PACK))


def an_engine(count, success=True, error=None):
    """Return an engine that answers one check about the rows it was shown."""

    class Engine:
        def apply(self, frame, repository=None):
            if error is not None:
                raise error
            return [rows(count, success)]

    return Engine()


def run(sink, key, count, success=True, policies=POLICIES, error=None):
    """Run one rule and the pack's policies into ``sink``, at the time ``key``."""
    return run_rules(
        (RuleRef(0, "fake", ("orders",), None, {}),),
        load_engine=lambda rule, run_key: an_engine(count, success, error),
        dataset=lambda name: name,
        run_key=key,
        job_id="job",
        dataset_name="orders",
        policy="error",
        observer=InMemoryObserver(),
        notifier_factory=lambda: InMemoryNotifier(),
        sink=sink,
        policies=policies,
        history=history_for(sink),
    )


def by_label(outcomes):
    return {outcome["check"]: outcome for outcome in outcomes}


def spelled(policies):
    """Return what says whether two reads of one pack configured the same policies."""
    return [(type(policy).__name__, policy.label, policy.level) for policy in policies]


def at(key):
    """Freeze the framework's clock, so that a run's key is ``key``."""
    from types import SimpleNamespace

    return patch(
        "dq.dq_framework.time", SimpleNamespace(time_ns=lambda: key * 1_000_000)
    )


# ------------------------------------------------------------------- G6, G2


def test_a_run_keeps_its_outcomes_and_its_gate_decision_where_the_sink_keeps_a_record():
    sink = InMemorySink()
    result = run(sink, 5, 100)

    kept = sink.kept(OUTCOMES_RECORD, before=6, limit=10)
    assert [key for key, _row in kept] == [5, 5, 5]  # the rule, and two policies
    assert [row for _key, row in kept] == result.outcomes
    assert [(key, row) for key, row in sink.kept(GATE_RECORD, before=6, limit=10)] == [
        (5, result.decision.to_dict())
    ]
    assert result.decision.to_dict() == {
        "policy": "error",
        "passed": True,
        "blocking": [],
        "advisory": [],
    }


def test_a_run_that_raised_leaves_no_record():
    sink = InMemorySink()
    with pytest.raises(RuntimeError, match="the second rule died"):
        run_rules(
            (
                RuleRef(0, "fake", ("orders",), None, {}),
                RuleRef(1, "fake", ("orders",), None, {}),
            ),
            load_engine=lambda rule, run_key: (
                an_engine(100)
                if rule.index == 0
                else an_engine(0, error=RuntimeError("the second rule died"))
            ),
            dataset=lambda name: name,
            run_key=7,
            job_id="job",
            dataset_name="orders",
            policy="error",
            observer=InMemoryObserver(),
            notifier_factory=lambda: InMemoryNotifier(),
            sink=sink,
            policies=POLICIES,
            history=history_for(sink),
        )
    assert sink.kept(OUTCOMES_RECORD, before=8, limit=10) == []
    assert sink.kept(GATE_RECORD, before=8, limit=10) == []


def test_a_record_is_kept_once_under_a_run_key():
    sink = InMemorySink()
    run(sink, 5, 100)
    with pytest.raises(RepositoryError, match="duplicate run record"):
        sink.keep(OUTCOMES_RECORD, [rows(1)], 5)
    assert len(sink.kept(OUTCOMES_RECORD, before=6, limit=10)) == 3


def test_a_sink_that_keeps_engine_artifacts_only_keeps_no_record():
    files = RepositorySink({"dataset": "orders", "file": {"paths": ["/nowhere"]}})
    assert files.keeps_a_run_record() is False
    with pytest.raises(RepositoryError, match="RepositorySink keeps no run record"):
        files.keep(OUTCOMES_RECORD, [rows(1)], 1)
    assert files.kept(OUTCOMES_RECORD, before=2, limit=1) == []
    assert history_for(files) is None
    assert history_for(None) is None
    with pytest.raises(ConfigurationError, match="RepositorySink keeps no run record"):
        SinkHistory(files)


# ------------------------------------------------------- the durable SQL sink


@pytest.fixture
def engine(tmp_path):
    engine = sqlite_engine(tmp_path)
    provision(engine, SqlAlchemyOutcomeSink(engine, dataset="orders").ddl_statements())
    yield engine
    engine.dispose()


def a_durable_sink(engine, **differences):
    return SqlAlchemyOutcomeSink(
        engine, dataset="orders", namespace="team_a", **differences
    )


def test_the_durable_sink_keeps_a_record_inside_the_run_and_commits_it_with_the_run(
    engine,
):
    sink = a_durable_sink(engine)
    result = run(sink, 5, 100, success=False)

    kept = [row for _key, row in sink.kept(OUTCOMES_RECORD, before=6, limit=10)]
    assert kept == result.outcomes
    assert by_label(kept)["volume_change:rows"]["details"]["skipped"] == NO_BASELINE
    assert [(key, row) for key, row in sink.kept(GATE_RECORD, before=6, limit=10)] == [
        (5, {"policy": "error", "passed": False, "blocking": ["rows"], "advisory": []})
    ]
    # In the evidence tables, for a consumer with SQL alone.
    types = [
        row["artifact_type"]
        for row in stored(
            engine, "SELECT artifact_type FROM dq.artifacts ORDER BY artifact_type, seq"
        )
    ]
    assert types == ["gate", "outcomes", "outcomes", "outcomes", "outcomes"]
    (gate,) = [
        (
            json.loads(row["payload"])
            if isinstance(row["payload"], str)
            else row["payload"]
        )
        for row in stored(
            engine, "SELECT payload FROM dq.artifacts WHERE artifact_type = 'gate'"
        )
    ]
    assert gate["passed"] is False and gate["blocking"] == ["rows"]


def test_the_durable_sink_rolls_a_run_s_record_back_with_the_run(engine):
    sink = a_durable_sink(engine)
    with pytest.raises(RuntimeError, match="the engine died"):
        run(sink, 5, 100, error=RuntimeError("the engine died"))
    assert stored(engine, "SELECT * FROM dq.runs") == []
    assert stored(engine, "SELECT * FROM dq.artifacts") == []
    assert sink.kept(OUTCOMES_RECORD, before=6, limit=10) == []


def test_a_record_is_kept_inside_a_run_scope_only(engine):
    sink = a_durable_sink(engine)
    with pytest.raises(RepositoryError, match="inside its run scope"):
        sink.keep(OUTCOMES_RECORD, [rows(1)], 5)


def test_history_reads_only_the_sink_s_own_namespace_and_dataset(engine):
    for namespace, dataset, count in (
        ("team_a", "orders", 100),
        ("team_b", "orders", 200),
        ("team_a", "others", 300),
    ):
        run(
            SqlAlchemyOutcomeSink(engine, dataset=dataset, namespace=namespace),
            5,
            count,
        )
    sink = a_durable_sink(engine)
    (outcome,) = [
        row
        for _key, row in sink.kept(OUTCOMES_RECORD, before=6, limit=10)
        if row["check"] == "rows"
    ]
    assert outcome["details"]["observed"]["numerator"] == 100
    with pytest.raises(RepositoryError, match="positive integer"):
        sink.kept(OUTCOMES_RECORD, before=6, limit=0)


def test_a_history_that_cannot_be_read_is_said_so(engine):
    """A dropped table is the database's failure, named as the sink's own."""
    sink = a_durable_sink(engine)
    run(sink, 5, 100)
    with engine.begin() as connection:
        connection.exec_driver_sql("DROP TABLE dq.artifacts")
    with pytest.raises(RepositoryError, match="reading the runs before 6 failed"):
        sink.kept(OUTCOMES_RECORD, before=6, limit=10)


# ------------------------------------------------------------ the history port


def test_the_history_is_the_earlier_runs_newest_first_and_never_the_present_one():
    sink = InMemorySink()
    for key in (10, 30, 20):
        run(sink, key, 100)
    history = history_for(sink)
    assert isinstance(history, SinkHistory)
    assert [
        earlier.run_key for earlier in history.earlier_runs(before=31, limit=10)
    ] == [30, 20, 10]
    assert [
        earlier.run_key for earlier in history.earlier_runs(before=31, limit=2)
    ] == [30, 20]
    # The present run is never in its own history, whatever it kept.
    assert [
        earlier.run_key for earlier in history.earlier_runs(before=20, limit=10)
    ] == [10]
    assert [
        earlier.run_key for earlier in history.earlier_runs(before=10, limit=10)
    ] == []
    present, _older = history.earlier_runs(before=21, limit=10)
    assert (present.passed, present.policy) == (True, "error")
    assert set(present.outcomes) == {"rows", "freshness", "volume_change:rows"}
    record = present.outcomes["rows"]
    assert (record.success, record.details) == (
        True,
        {"observed": {"numerator": 100}, "criticality": "error"},
    )


def test_the_port_answers_what_a_policy_asks():
    sink = InMemorySink()
    for key, count, success in ((10, 100, True), (20, 150, True), (30, 150, False)):
        run(sink, key, count, success)
    history = history_for(sink)

    assert history.latest_passing(before=31).run_key == 20
    assert history.latest_passing(before=21).run_key == 20
    assert history.latest_passing(before=10) is None

    latest = history.previous_outcome("rows", before=31)
    assert (latest[0].run_key, latest[1].success) == (30, False)
    earlier = history.previous_outcome("rows", before=21)
    assert (earlier[0].run_key, earlier[1].success) == (20, True)
    assert history.previous_outcome("no_such_check", before=31) is None

    carrying = history.runs_carrying("rows", before=21, limit=5)
    assert [earlier.run_key for earlier in carrying] == [20, 10]
    assert [
        earlier.run_key for earlier in history.runs_carrying("rows", before=21, limit=1)
    ] == [20]

    values = history.values("rows", ROWS, before=31, limit=5)
    assert [(earlier.run_key, value) for earlier, value in values] == [
        (30, 150),
        (20, 150),
        (10, 100),
    ]
    assert history.series("rows", ROWS, before=31, limit=1) == (150,)
    assert history.values("rows", "observed.denominator", before=31, limit=5) == ()


def test_a_run_that_did_not_carry_the_check_is_passed_over():
    """The series is the numbers the check carried; a run without the check
    in between does not end it."""
    history = History(
        a_run(NOW - 3 * MINUTE, rows=100),
        a_run(NOW - 2 * MINUTE, other=True),  # the check was not configured then
        a_run(NOW - MINUTE, rows=150),
    )
    assert [
        value for _run, value in history.values("rows", ROWS, before=NOW, limit=5)
    ] == [
        150,
        100,
    ]
    assert history.previous_outcome("rows", before=NOW)[0].run_key == NOW - MINUTE


def test_history_is_read_a_page_at_a_time_until_it_ends():
    """More earlier runs than one page: the walk reaches the oldest, and
    stops there."""
    sink = InMemorySink()
    for key in range(1, 150):
        sink.keep(GATE_RECORD, [{"passed": key == 1}], key)
        sink.keep(OUTCOMES_RECORD, [rows(key, success=key == 1)], key)
    history = history_for(sink)
    assert history.latest_passing(before=150).run_key == 1
    assert history.previous_outcome("rows", before=150)[0].run_key == 149
    assert len(history.series("rows", ROWS, before=150, limit=1_000)) == 149


# ----------------------------------------------------------------------- G2


def test_what_a_run_decides_is_read_by_the_run_after_it():
    """The first run has no history: its policies skip. The second reads the
    first's record -- its outcomes and its gate's decision -- and judges."""
    sink = InMemorySink()

    first = run(sink, 1_000, 100)
    first_by = by_label(first.outcomes)
    assert first.decision.passed is True
    assert first_by["freshness"]["details"]["skipped"] == NO_BASELINE
    assert first_by["volume_change:rows"]["details"]["skipped"] == NO_BASELINE
    assert "new_failure:rows" not in first_by  # the rule passed

    second = run(sink, 2_000_000, 160, success=False)
    second_by = by_label(second.outcomes)
    assert second.decision.passed is False
    assert second_by["freshness"]["details"]["age_millis"] == 1_999_000
    assert second_by["freshness"]["details"]["previous_run"] == 1_000
    volume = second_by["volume_change:rows"]
    assert (volume["success"], volume["details"]["ratio"]) == (False, 0.6)
    assert volume["details"]["previous_run"] == 1_000
    new = second_by["new_failure:rows"]
    assert (new["success"], new["details"]["earlier_run_keys"]) == (False, [1_000])

    third = run(sink, 3_000_000, 160, success=False)
    third_by = by_label(third.outcomes)
    assert "new_failure:rows" not in third_by  # a repeated failure
    # The gate failed at two: freshness counts from one.
    assert third_by["freshness"]["details"]["previous_run"] == 1_000


def test_a_policy_outcome_is_ordinary_evidence_with_an_origin_and_a_level():
    sink = InMemorySink()
    run(sink, 1_000, 100)
    result = run(sink, 2_000_000, 160, success=False)
    volume = by_label(result.outcomes)["volume_change:rows"]
    assert volume["details"]["origin"] == {"policy": "volume_change"}
    assert volume["details"]["criticality"] == "warn"
    assert (volume["ts"], volume["jobid"]) == (2_000_000, "job")

    # In the report of the same run.
    report = build_report(
        results=result.outcomes,
        config_reference="pack.conf",
        config_sha256="b" * 64,
        dataset_id="orders",
        dataset_sha256="a" * 64,
        application_id="job",
        spark_version="3.5.9",
    )
    reported = by_label(report["checks"])
    assert reported["volume_change:rows"] == volume
    assert reported["freshness"]["details"]["origin"] == {"policy": "freshness"}
    assert report["summary"]["warned"] == 2  # the two policies; the rule is an error

    # And in the sink of the same run, with what the gate decided.
    kept = [row for key, row in sink.kept(OUTCOMES_RECORD, before=2_000_001, limit=1)]
    assert by_label(kept)["volume_change:rows"] == volume
    ((key, gate),) = sink.kept(GATE_RECORD, before=2_000_001, limit=1)
    assert (key, gate) == (2_000_000, result.decision.to_dict())


def test_the_durable_sink_gives_the_history_a_policy_reads(engine):
    sink = a_durable_sink(engine)
    assert history_for(sink) is not None
    first = run(sink, 1_000, 100)
    assert by_label(first.outcomes)["freshness"]["details"]["skipped"] == NO_BASELINE

    second = run(sink, 2_000_000, 160, success=False)
    second_by = by_label(second.outcomes)
    assert second_by["freshness"]["details"]["previous_run"] == 1_000
    assert second_by["volume_change:rows"]["success"] is False
    assert second_by["new_failure:rows"]["success"] is False


def test_a_failed_warn_policy_gates_like_any_failed_warn_check():
    """At `warn`, under the default gate policy, a failed policy blocks;
    under `error` it is reported and blocks nothing."""
    pack = ConfigFactory.parse_string(
        "dqframework { policies = [{ policy = freshness, max_age = 1h }] }"
    )
    (policy,) = policies_from_config(pack)
    sink = InMemorySink()
    run(sink, 1_000, 100, policies=(policy,))
    stale = run(sink, 1_000 + 2 * HOUR, 100, policies=(policy,))
    assert by_label(stale.outcomes)["freshness"]["success"] is False
    assert stale.decision.to_dict() == {
        "policy": "error",
        "passed": True,
        "blocking": [],
        "advisory": ["freshness"],
    }
    blocking = run_rules(
        (RuleRef(0, "fake", ("orders",), None, {}),),
        load_engine=lambda rule, run_key: an_engine(100),
        dataset=lambda name: name,
        run_key=1_000 + 4 * HOUR,  # two hours after the latest run that passed
        job_id="job",
        dataset_name="orders",
        policy="any",
        observer=InMemoryObserver(),
        notifier_factory=lambda: InMemoryNotifier(),
        sink=sink,
        policies=(policy,),
        history=history_for(sink),
    )
    assert blocking.decision.to_dict()["blocking"] == ["freshness"]


# --------------------------------------------------- refused before any work


A_POLICY = {"dqframework.policies": [{"policy": "freshness", "max_age": "1h"}]}


def test_a_pack_that_names_a_policy_is_refused_where_no_history_can_be_read():
    pack = parse_rule_pack(ConfigFactory.parse_string(PACK))
    assert spelled(pack.policies) == spelled(POLICIES)
    with pytest.raises(ConfigurationError, match="configure a repository that keeps"):
        pack.judged_by(None)
    files = RepositorySink({"dataset": "orders", "file": {"paths": ["/nowhere"]}})
    with pytest.raises(
        ConfigurationError, match="'freshness', 'volume_change', 'new_failure'"
    ):
        pack.judged_by(files)
    policies, history = pack.judged_by(InMemorySink())
    assert spelled(policies) == spelled(POLICIES) and isinstance(history, SinkHistory)

    bare = parse_rule_pack(
        ConfigFactory.parse_string("dqframework { dqrules = [{ engine = fake }] }")
    )
    assert bare.judged_by(None) == ((), None)


def test_the_framework_refuses_before_an_engine_is_loaded():
    framework = framework_with_rules(
        [{"engine": "fake", "checks": [1]}],
        InMemoryNotifier(),
        **{
            "dqframework.policies": [{"policy": "freshness"}],
            "dqframework.gate": {"fail_on": "error"},
        },
    )
    with (
        patch("dq.dq_framework.EngineLoader") as loader,
        patch("dq.dq_framework.sink_from_config", return_value=None),
    ):
        with pytest.raises(ConfigurationError, match="Policy 0: 'freshness' requires"):
            framework.run()
        # Configured, and still nowhere to read a history from.
        framework._config["dqframework.policies"] = [
            {"policy": "freshness", "max_age": "1h"}
        ]
        with pytest.raises(
            ConfigurationError, match="configure a repository that keeps"
        ):
            framework.run()
    loader.return_value.load_engine.assert_not_called()


def test_the_framework_judges_a_pack_s_policies_against_its_repository():
    framework = framework_with_rules(
        [{"engine": "fake", "checks": [1]}],
        InMemoryNotifier(),
        **{
            "dqframework.policies": [{"policy": "freshness", "max_age": "1h"}],
            "dqframework.gate": {"fail_on": "error"},
        },
    )
    sink = InMemorySink()
    loader = patch("dq.dq_framework.EngineLoader")
    with (
        loader as patched,
        patch("dq.dq_framework.sink_from_config", return_value=sink),
    ):
        patched.return_value.load_engine.return_value.apply.return_value = [rows(100)]
        with at(1_000):
            first = framework.run()
        # Another run, another key: a record is kept once under a run's key.
        with at(1_000 + 30 * 60 * 1_000):
            second = framework.run()
    assert by_label(first)["freshness"]["details"]["skipped"] == NO_BASELINE
    assert by_label(second)["freshness"]["success"] is True  # the run before passed
    assert [key for key, _row in sink.kept(GATE_RECORD, before=2**62, limit=10)] == [
        1_000 + 30 * 60 * 1_000,
        1_000,
    ]


def test_a_run_over_files_is_refused_before_a_dataset_is_read():
    """It keeps no record, so it has no history to give a policy."""
    pack = parse_rule_pack(ConfigFactory.parse_string(PACK))
    with pytest.raises(ConfigurationError, match="dqframework.policies names a policy"):
        runnable(pack, {"orders": "x"})
    bad = parse_rule_pack(
        ConfigFactory.parse_string(
            "dqframework {\n"
            "  dqrules = [{ engine = fake, checks = [1] }]\n"
            "  policies = [{ policy = nope }]\n"
            "}"
        )
    )
    with pytest.raises(ConfigurationError) as refused:
        runnable(bad, {"orders": "x"})
    said = str(refused.value)
    assert "Policy 0: 'policy' must be one of" in said
    assert "dqframework.policies names a policy" in said


# ---------------------------------------------------------------------- G5


def test_the_policy_pack_and_the_history_import_with_every_extra_blocked():
    """From the package's own dependencies alone, with every extra's
    packages forbidden even to be looked up."""
    code = f"""
import sys

BLOCKED = {sorted(EXTRAS)!r}


class Block:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in BLOCKED:
            raise AssertionError(fullname + " was imported")

sys.meta_path.insert(0, Block())
import dq.history
import dq.policy

assert callable(dq.policy.evaluate_policies)
assert issubclass(dq.history.HistoryStore, __import__("abc").ABC)
print("ok")
"""
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("COV_CORE_", "COVERAGE_", "PYTHONPATH"))
    }
    environment["PYTHONPATH"] = str(ROOT)
    done = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=120,
        env=environment,
        cwd=str(ROOT),
    )
    assert done.returncode == 0, done.stderr + done.stdout
    assert done.stdout.strip() == "ok"


# ------------------------------------------------------ a real engine, on Spark

#: The checked-in example, run rather than only validated.
EXAMPLE = ROOT / "examples" / "history_policies.conf"


@pytest.mark.spark
def test_the_example_s_policies_judge_a_real_engine_s_runs(spark, engine):
    """The example rule pack, on Spark, into the durable SQL sink: what the
    second run judges is what the first kept, and the numbers are the ones
    the portable engine measured."""
    sink = a_durable_sink(engine)

    def a_framework(frame):
        return DQFramework(
            spark,
            load_config(str(EXAMPLE)),
            default_dataframe=frame,
            notifier=InMemoryNotifier(),
        )

    four_rows = a_framework(
        spark.createDataFrame(
            [("a", 1), ("b", 2), ("c", 3), ("d", 4)], "name string, order_id int"
        )
    )
    with (
        patch("dq.dq_framework.sink_from_config", return_value=sink),
        at(1_000),
    ):
        first = four_rows.run()  # the facade returns the run's outcomes
    first_by = by_label(first)
    assert first_by["orders_present"]["details"]["observed"]["numerator"] == 4
    for label in (
        "freshness",
        "volume_change:orders_present",
        "outlier:orders_present",
    ):
        assert (
            first_by[label]["success"] is True
            and "skipped" in first_by[label]["details"]
        )
    assert not [label for label in first_by if label.startswith("new_failure")]

    one_null_id = a_framework(
        spark.createDataFrame([("a", None)], "name string, order_id int")
    )
    with (
        patch("dq.dq_framework.sink_from_config", return_value=sink),
        at(1_000 + 60 * 1_000),  # another run, another key
    ):
        second = one_null_id.run()
    second_by = by_label(second)
    volume = second_by["volume_change:orders_present"]
    assert (volume["success"], volume["details"]["value"]) == (False, 1)
    assert (volume["details"]["previous_value"], volume["details"]["ratio"]) == (
        4,
        0.75,
    )
    new = second_by["new_failure:order_id_complete"]
    assert (new["success"], new["details"]["earlier_run_keys"]) == (False, [1_000])
    assert second_by["freshness"]["details"]["age_millis"] == 60_000
    assert second_by["outlier:orders_present"]["details"]["points"] == 1
    assert one_null_id.last_gate_decision.to_dict()["advisory"] == [
        "volume_change:orders_present",
        "new_failure:order_id_complete",
    ]

    kept = sink.kept(OUTCOMES_RECORD, before=2**62, limit=10)
    assert sorted(key for key, _row in kept) == [1_000] * 5 + [61_000] * 6
