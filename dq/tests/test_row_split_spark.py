# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The DQX split, measured where DQX has no release too (SPEC-021: G1, G5).

DQX 0.17.x has no release for Python 3.13, so on that lane the engine's own
split would have no test. Its shape is the part worth holding on every
lane: a row with nothing against it holds null where DQX keeps what it
failed, and with Spark's ANSI mode on a plain predicate loses every such
row. Here the frame DQX hands back is made by hand, with columns of DQX's
names, and the engine is asked to sort it. ``test_row_outcomes_spark.py``
runs the real engine where it has a release.
"""

from types import SimpleNamespace

import pytest
from pyhocon import ConfigFactory
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.engine.dq_engine import RowSplit
from dq.engine.dqx.dqx_engine import DqxEngine
from dq.exceptions import ConfigurationError

pytestmark = pytest.mark.spark

#: What DQX keeps per failure: a struct with, among others, a name.
A_FAILURE = T.ArrayType(
    T.StructType(
        [
            T.StructField("name", T.StringType()),
            T.StructField("function", T.StringType()),
            T.StructField("message", T.StringType()),
        ]
    )
)
CLEAN, FAILED, WARNED = 1, 2, 3


def failed(*names) -> list:
    """Return what DQX appends to a row that failed ``names``."""
    return [{"name": name, "function": "f", "message": "m"} for name in names]


#: ``id``, ``_errors``, ``_warnings``: a clean row holds null in both.
TAGGED = [
    (CLEAN, None, None),
    (FAILED, failed("is_not_null_id"), None),
    (WARNED, None, failed("emails_match")),
    (FAILED, failed("is_not_null_id"), failed("emails_match")),
]


def the_tagged_frame(spark, rows=TAGGED):
    return spark.createDataFrame(
        rows,
        T.StructType(
            [
                T.StructField("id", T.IntegerType()),
                T.StructField("_errors", A_FAILURE),
                T.StructField("_warnings", A_FAILURE),
            ]
        ),
    )


#: DQX as far as the split reads it: the two names of its result columns.
NAMES = SimpleNamespace(
    DefaultColumnNames=SimpleNamespace(
        ERRORS=SimpleNamespace(value="_errors"),
        WARNINGS=SimpleNamespace(value="_warnings"),
    )
)


def a_rule(**rest):
    return ConfigFactory.from_dict({"name": "orders", "engine": "dqx", **rest})


def an_engine(spark, block: str):
    """Return the DQX engine on a rule asking for ``block``, on a frame DQX
    already checked."""
    engine = DqxEngine(a_rule(checks=[1], **{"rows": _block(block)}), 1)
    engine._dqx = NAMES
    engine._tagged = the_tagged_frame(spark)
    return engine


def test_the_engine_keeps_the_frame_dqx_checked_for_the_split(spark):
    """So that the checks run once: the split takes the frame from there."""
    checked = the_tagged_frame(spark, [(CLEAN, None, None)])
    engine = DqxEngine(a_rule(checks=[]), 1)
    engine._dqx = NAMES
    engine._checks = []
    engine._dqx_engine = SimpleNamespace(
        apply_checks_by_metadata=lambda frame, checks: checked
    )
    assert engine._execute(checked, None) == []
    assert engine._tagged is checked


def _block(said: str) -> dict:
    """Return the ``rows`` block a HOCON snippet spells."""
    return ConfigFactory.parse_string("rows = { " + said + " }")["rows"]


def sorted_ids(frame):
    return sorted(row["id"] for row in frame.collect())


def test_the_split_partitions_the_frame_and_the_valid_rows_are_the_input_s(spark):
    engine = an_engine(spark, 'valid = { path = "/nowhere/valid" }')
    # The frame the rule was given: its columns are what the valid rows hold.
    given = engine._tagged.select("id")
    split = engine._row_outcomes(given, None)
    assert isinstance(split, RowSplit)
    assert (split.input_rows, split.valid_rows, split.quarantined_rows) == (4, 2, 2)
    assert split.valid.columns == ["id"]  # nothing of what they failed
    assert sorted_ids(split.valid) == [CLEAN, WARNED]
    assert sorted_ids(split.quarantined) == [FAILED, FAILED]
    assert split.tagged is engine._tagged
    assert split.output("quarantine") is split.quarantined
    assert split.output("valid") is split.valid


def test_with_any_a_row_that_failed_only_a_warning_is_quarantined(spark):
    engine = an_engine(
        spark, 'quarantine_on = "any", valid = { path = "/nowhere/valid" }'
    )
    split = engine._row_outcomes(engine._tagged.select("id"), None)
    assert (split.valid_rows, split.quarantined_rows) == (1, 3)
    assert sorted_ids(split.valid) == [CLEAN]


def test_the_split_holds_under_ansi_mode(spark):
    """The control first: with ANSI mode on, a plain ``size(x) > 0`` loses
    every clean row, because such a row holds null and ``size(null)`` is
    null. The split reads the null as nothing failed."""
    engine = an_engine(spark, 'valid = { path = "/nowhere/valid" }')
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        plain = (F.size(F.col("_errors")) > 0) | (F.size(F.col("_warnings")) > 0)
        assert engine._tagged.where(~plain).count() == 0
        split = engine._row_outcomes(engine._tagged.select("id"), None)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "false")
    assert (split.input_rows, split.valid_rows, split.quarantined_rows) == (4, 2, 2)
    assert sorted_ids(split.valid) == [CLEAN, WARNED]


def test_a_clean_row_marked_with_an_empty_array_is_read_the_same(spark):
    """Which of the two a row with nothing against it holds is DQX's to
    choose: null today, by measurement. Both mean nothing failed."""
    empty = [(row[0], row[1] or [], row[2] or []) for row in TAGGED]
    engine = an_engine(spark, 'valid = { path = "/nowhere/valid" }')
    engine._tagged = the_tagged_frame(spark, empty)
    split = engine._row_outcomes(engine._tagged.select("id"), None)
    assert (split.valid_rows, split.quarantined_rows) == (2, 2)


@pytest.mark.parametrize("name", ["quarantine", "tagged"])
def test_what_a_row_failed_cannot_be_written_as_csv(spark, name):
    engine = an_engine(
        spark, f'{name} = {{ path = "/nowhere/{name}", format = "csv" }}'
    )
    with pytest.raises(
        ConfigurationError, match=f"'{name}' rows cannot be written as csv"
    ):
        engine._rows_asked_for()
    # The valid rows are flat: csv holds them, and the block is read.
    engine = an_engine(spark, 'valid = { path = "/nowhere/valid", format = "csv" }')
    asked = engine._rows_asked_for()
    assert [output for output, _destination in asked.outputs] == ["valid"]
