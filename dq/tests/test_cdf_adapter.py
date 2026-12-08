# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contracts for the Delta Change Data Feed adapter (ADR-011 role B).

Metric computation runs against plain Spark fixtures (kernel parity
with dq.spark_adapter over identical frames); the CDF reader itself is
pinned with a fake SparkSession, so no Delta table or delta-spark
classpath is required.
"""

from decimal import Decimal
from types import SimpleNamespace

import pytest

from dq.cdf_adapter import (
    ADAPTER_NAME,
    ADAPTER_VERSION,
    CAPABILITIES,
    GROUP_CAPABILITIES,
    RANGES_CAPABILITIES,
    execute_cdf_plan,
    read_changes,
)
from dq.exceptions import ConfigurationError
from dq.plan import (
    ColumnRef,
    Comparison,
    DatasetRef,
    ExecutionPlan,
    MetricKind,
    Predicate,
    RuleKind,
    RuleSpec,
    SEMANTIC_GROUPS_VERSION,
    SEMANTIC_RANGES_VERSION,
    SEMANTICS_VERSION,
)
from dq.spark_adapter import execute_plan
from dq.tests.test_package_contract import _run_with_blocked_imports
from dq.tests.helpers import legacy_by_rule
from dq.tests.plan_support import groups_plan, ranges_plan

DATASET = DatasetRef("orders", "c" * 64)


def counts_plan():
    return ExecutionPlan(
        (
            RuleSpec(
                "row_floor",
                DATASET,
                RuleKind.SIZE,
                Predicate(Comparison.GE, Decimal(1)),
            ),
            RuleSpec(
                "id_complete",
                DATASET,
                RuleKind.COMPLETENESS,
                Predicate(Comparison.GE, Decimal("0.5")),
                ColumnRef("id"),
            ),
        )
    )


@pytest.fixture
def mixed_changes(spark):
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("region", StringType(), True),
            StructField("amount", DoubleType(), True),
        ]
    )
    return spark.createDataFrame(
        [
            ("o1", "east", 10.0),
            ("o2", "west", None),
            (None, "east", -1.5),
            ("o3", "west", float("nan")),
        ],
        schema,
    )


# ---------------------------------------------------------- capabilities


def test_capabilities_mirror_the_spark_adapter_under_a_cdf_name():
    assert ADAPTER_NAME == "spark-cdf" and ADAPTER_VERSION == "1"
    assert CAPABILITIES.semantic_version == SEMANTICS_VERSION
    assert CAPABILITIES.metrics == frozenset(
        {MetricKind.ROW_COUNT, MetricKind.PRESENT_COUNT}
    )
    assert GROUP_CAPABILITIES.semantic_version == SEMANTIC_GROUPS_VERSION
    assert GROUP_CAPABILITIES.metrics == frozenset(
        {
            MetricKind.GROUP_COUNT,
            MetricKind.GROUP_MIN_DISTINCT,
            MetricKind.GROUP_MAX_DISTINCT,
        }
    )
    assert RANGES_CAPABILITIES.semantic_version == SEMANTIC_RANGES_VERSION
    assert RANGES_CAPABILITIES.metrics == frozenset(
        {MetricKind.COLUMN_COUNT, MetricKind.COLUMN_MIN, MetricKind.COLUMN_MAX}
    )


# -------------------------------------------------------- kernel parity


def test_cdf_counts_match_full_snapshot_execution(spark, mixed_changes):
    cdf = execute_cdf_plan(counts_plan(), mixed_changes)
    full = execute_plan(counts_plan(), {"orders": mixed_changes})
    by_rule_cdf = legacy_by_rule(cdf)
    by_rule_full = legacy_by_rule(full)
    assert set(by_rule_cdf) == set(by_rule_full)
    for rule_id, outcome in by_rule_cdf.items():
        assert outcome["success"] == by_rule_full[rule_id]["success"]
        assert (
            outcome["details"]["observed"]
            == by_rule_full[rule_id]["details"]["observed"]
        )
        assert outcome["details"]["adapter"]["name"] == "spark-cdf"
        assert by_rule_full[rule_id]["details"]["adapter"]["name"] == "spark"


def test_cdf_groups_and_ranges_match_full_snapshot(spark, mixed_changes):
    from dq.tests.plan_support import GROUPS_ROWS
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    schema = StructType(
        [
            StructField("region", StringType(), True),
            StructField("id", StringType(), True),
            StructField("amount", DoubleType(), True),
        ]
    )
    changes = spark.createDataFrame(GROUPS_ROWS, schema)

    groups = groups_plan("cdf_grp_min", DATASET)
    cdf_g = legacy_by_rule(execute_cdf_plan(groups, changes))
    full_g = legacy_by_rule(execute_plan(groups, {"orders": changes}))
    assert cdf_g["cdf_grp_min"]["success"] == full_g["cdf_grp_min"]["success"]
    assert (
        cdf_g["cdf_grp_min"]["details"]["observed"]
        == full_g["cdf_grp_min"]["details"]["observed"]
    )

    ranges = ranges_plan("cdf_rng_min", DATASET)
    cdf_r = legacy_by_rule(execute_cdf_plan(ranges, mixed_changes))
    full_r = legacy_by_rule(execute_plan(ranges, {"orders": mixed_changes}))
    assert cdf_r["cdf_rng_min"]["success"] == full_r["cdf_rng_min"]["success"]
    assert (
        cdf_r["cdf_rng_min"]["details"]["observed"]
        == full_r["cdf_rng_min"]["details"]["observed"]
    )


def test_empty_change_batch_pins_delta_scoped_semantics(spark):
    from pyspark.sql.types import StringType, StructField, StructType

    empty = spark.createDataFrame(
        [], StructType([StructField("id", StringType(), True)])
    )
    plan = ExecutionPlan(
        (
            RuleSpec(
                "id_complete",
                DATASET,
                RuleKind.COMPLETENESS,
                Predicate(Comparison.GE, Decimal("0.5")),
                ColumnRef("id"),
            ),
        )
    )
    (outcome,) = execute_cdf_plan(plan, empty)
    legacy = outcome.to_legacy()
    # kernel contract: completeness fails on empty input
    assert legacy["success"] is False
    assert legacy["details"]["reason"] == "empty_dataset"

    empty_grouped = spark.createDataFrame(
        [],
        StructType(
            [StructField("region", StringType()), StructField("id", StringType())]
        ),
    )
    grouped = groups_plan("g", DATASET)
    (vacuous,) = execute_cdf_plan(grouped, empty_grouped)
    assert vacuous.to_legacy()["success"] is True
    assert vacuous.to_legacy()["details"]["reason"] == "no_groups"


def test_cdf_plan_must_target_one_dataset(spark, mixed_changes):
    other = DatasetRef("other", "d" * 64)
    plan = ExecutionPlan(
        (
            RuleSpec("a", DATASET, RuleKind.SIZE, Predicate(Comparison.GE, Decimal(1))),
            RuleSpec("b", other, RuleKind.SIZE, Predicate(Comparison.GE, Decimal(1))),
        )
    )
    with pytest.raises(ConfigurationError, match="exactly one dataset"):
        execute_cdf_plan(plan, mixed_changes)


def test_frame_type_guard_fails_closed(spark, mixed_changes):
    with pytest.raises(ConfigurationError, match="must be a Spark DataFrame"):
        execute_cdf_plan(counts_plan(), ["not", "a", "frame"])


def test_scan_time_delta_errors_translate_to_remediation(
    spark, mixed_changes, monkeypatch
):
    # A Delta error surfacing at action time (inside metric execution)
    # must arrive as the documented ConfigurationError, not a raw
    # Spark exception. The error is put where the adapter's action is: on
    # `agg`, of the class the frames of this session really have. A subclass
    # of `pyspark.sql.DataFrame` carrying it was the stand-in before, and on
    # Spark 4 that class is a facade which discards a subclass when it is
    # made -- so nothing was raised, and the translation was never reached
    # (SPEC-027, G3).
    def refusing(self, *arguments, **options):
        from pyspark.sql.utils import AnalysisException

        raise AnalysisException(
            "DELTA_CHANGE_DATA_NOT_RECORDED: change data was not recorded "
            "for version 5"
        )

    monkeypatch.setattr(type(spark.range(1)), "agg", refusing)
    with pytest.raises(ConfigurationError, match="delta.enableChangeDataFeed"):
        execute_cdf_plan(counts_plan(), mixed_changes)


# ------------------------------------------------------------- reader


class _FakeChanges:
    # stands in for the _change_type Column the adapter resolves on the frame
    _change_type = SimpleNamespace(isin=lambda types: ("isin", types))

    def __getitem__(self, key):
        return getattr(self, key)

    def filter(self, condition):
        self.filter_condition = str(condition)
        return self

    def drop(self, *columns):
        self.dropped = columns
        return self


def test_read_changes_pins_the_cdf_window_and_table():
    from types import SimpleNamespace

    changes = _FakeChanges()
    captured = {}

    class Reader:
        def option(self, key, value):
            captured.setdefault("options", []).append((key, value))
            return self

        def table(self, ref):
            captured["table"] = ref
            return changes

    spark = SimpleNamespace(read=Reader())
    result = read_changes(spark, "main.dq.orders", 5, 9)
    assert result is changes
    assert captured["options"] == [
        ("readChangeFeed", "true"),
        ("startingVersion", "5"),
        ("endingVersion", "9"),
    ]
    assert captured["table"] == "main.dq.orders"
    assert (
        "insert" in changes.filter_condition
        and "update_postimage" in changes.filter_condition
    )
    assert changes.dropped == ("_change_type", "_commit_version", "_commit_timestamp")


def test_read_changes_omits_ending_version_when_unset():
    from types import SimpleNamespace

    changes = _FakeChanges()
    captured = {}

    class Reader:
        def option(self, key, value):
            captured.setdefault("options", []).append((key, value))
            return self

        def table(self, ref):
            return changes

    read_changes(SimpleNamespace(read=Reader()), "t", 3)
    assert [k for k, _ in captured["options"]] == ["readChangeFeed", "startingVersion"]


#: What each Delta says of a change feed it cannot give, asked by the
#: table's name through the kernel's reader. Measured 2026-12-05 on Spark
#: 3.5.9 with Delta 3.3.3 and on Spark 4.2.0 with Delta 4.4.1 (SPEC-027, G3).
#: For a feed missing the words are the same on both -- as an
#: ``AnalysisException``; for a starting version after the table's last they
#: differ -- as an ``IllegalArgumentException``.
DELTA_MISSING = (
    "[DELTA_MISSING_CHANGE_DATA] Error getting change data for range [1 , 1] "
    "as change data was not recorded for version [1]. If you've enabled "
    "change data feed on this table, use `DESCRIBE HISTORY` to see when it "
    "was first enabled. Otherwise, to start recording change data, use "
    "`ALTER TABLE table_name SET TBLPROPERTIES "
    "(delta.enableChangeDataFeed=true)`."
)
DELTA_S_WORDS = {
    "3.3.3": {
        "missing": DELTA_MISSING,
        "after": "Provided Start version(9) for reading change data is invalid. "
        "Start version cannot be greater than the latest version of the "
        "table(2).",
    },
    "4.4.1": {
        "missing": DELTA_MISSING,
        "after": "[DELTA_CDC_START_VERSION_AFTER_LATEST] Start version 9 for "
        "change data feed exceeds the latest table version 2.",
    },
}


class DeltaSaid(Exception):
    """What Delta said, as the reader of a session gives it."""


def a_session_whose_reader_says(words):
    """Return a session whose reader raises ``words`` when asked for a table."""
    from types import SimpleNamespace

    class Reader:
        def option(self, key, value):
            return self

        def table(self, ref):
            raise DeltaSaid(words)

    return SimpleNamespace(read=Reader())


@pytest.mark.parametrize("delta", sorted(DELTA_S_WORDS))
def test_a_feed_delta_cannot_give_is_the_kernel_s_refusal_on_either_delta(delta):
    """The same words on Delta 3.3.3 and on 4.4.1 for a feed never enabled or
    recorded late; the kernel's refusal, with its remediation, in place of
    them."""
    with pytest.raises(
        ConfigurationError, match="delta.enableChangeDataFeed"
    ) as refused:
        read_changes(
            a_session_whose_reader_says(DELTA_S_WORDS[delta]["missing"]), "t", 1
        )
    assert "DELTA_MISSING_CHANGE_DATA" not in str(refused.value)


@pytest.mark.parametrize("delta", sorted(DELTA_S_WORDS))
def test_a_starting_version_after_the_table_s_last_is_refused_in_the_kernel_s_words(
    delta,
):
    """Delta 3.3.3 says it with no class the adapter knew, and the error
    reached the user raw; Delta 4.4.1 says it naming the feed, and the user
    was told to enable what is enabled. Read first, and said in the kernel's
    words on either."""
    with pytest.raises(
        ConfigurationError, match="after the table's latest version"
    ) as refused:
        read_changes(a_session_whose_reader_says(DELTA_S_WORDS[delta]["after"]), "t", 9)
    assert "enableChangeDataFeed" not in str(refused.value)


def test_the_feed_is_asked_for_by_the_table_s_name_and_never_by_a_path():
    """Asked by a path, Delta 3.3.3 and 4.4.1 alike hand back the table's
    snapshot and say nothing: for a feed never enabled, for a version
    recorded before the feed, for a window past the table's last (measured,
    SPEC-027, G3). So the reader asks by the table's name, where Delta
    speaks, and the kernel refuses in its own words."""
    from types import SimpleNamespace

    changes = _FakeChanges()
    asked = []

    class Reader:
        def option(self, key, value):
            return self

        def load(self, *arguments, **options):
            asked.append(("load", arguments))
            return changes

        def table(self, ref):
            asked.append(("table", ref))
            return changes

    read_changes(SimpleNamespace(read=Reader()), "delta.`/data/orders`", 1)
    assert asked == [("table", "delta.`/data/orders`")]


def test_read_changes_rejects_bad_versions_and_blank_table():
    from types import SimpleNamespace

    spark = SimpleNamespace(read=None)
    with pytest.raises(ConfigurationError, match="non-negative integer"):
        read_changes(spark, "t", -1)
    with pytest.raises(ConfigurationError, match="non-negative integer"):
        read_changes(spark, "t", True)
    with pytest.raises(ConfigurationError, match=">= starting_version"):
        read_changes(spark, "t", 5, 4)
    with pytest.raises(ConfigurationError, match="blank"):
        read_changes(spark, "  ", 0)


def test_read_changes_translates_missing_feed_into_enablement_hint():
    from types import SimpleNamespace

    from pyspark.sql.utils import AnalysisException

    def make_exc(message):
        try:
            raise AnalysisException(message)
        except AnalysisException as exc:
            return exc

    analysis_error = make_exc(
        "Table is missing change data feed support; enable delta.enableChangeDataFeed"
    )

    class Reader:
        def option(self, key, value):
            return self

        def table(self, ref):
            raise analysis_error

    with pytest.raises(ConfigurationError, match="delta.enableChangeDataFeed"):
        read_changes(SimpleNamespace(read=Reader()), "t", 0)


def test_read_changes_filter_runs_against_a_real_dataframe(spark):
    # A struct fake let the isin-tuple crash ship once; this test runs
    # the real filter/drop pipeline on a real session DataFrame, with
    # only spark.read stubbed to hand back a change-feed-like frame.
    from types import SimpleNamespace

    from pyspark.sql.types import (
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("_change_type", StringType(), True),
            StructField("_commit_version", LongType(), True),
            StructField("_commit_timestamp", TimestampType(), True),
        ]
    )
    import datetime as dt

    frame = spark.createDataFrame(
        [
            ("a", "insert", 5, dt.datetime(2026, 10, 23)),
            ("b", "delete", 5, dt.datetime(2026, 10, 23)),
            ("c", "update_preimage", 6, dt.datetime(2026, 10, 23)),
            ("d", "update_postimage", 6, dt.datetime(2026, 10, 23)),
        ],
        schema,
    )

    class Reader:
        def option(self, key, value):
            return self

        def table(self, ref):
            return frame

    # SparkSession.read is a read-only property; pass a shimming session
    shim = SimpleNamespace(read=Reader())
    changes = read_changes(shim, "main.dq.orders", 5, 6)
    rows = sorted(row["id"] for row in changes.collect())
    assert rows == ["a", "d"]
    assert set(changes.schema.fieldNames()) == {"id"}


# ------------------------------------------------------ import hygiene


def test_cdf_adapter_imports_without_pyspark():
    result = _run_with_blocked_imports(
        "pyspark", "pydeequ", statement="import dq.cdf_adapter; print('ok')"
    )
    assert result.returncode == 0, result.stderr
    assert "ok" in result.stdout


pytestmark = pytest.mark.spark
