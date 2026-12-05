# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Row outcomes on a real engine: DQX, on Spark (SPEC-021: G1, G2, G3, G5).

DQX appends what each row failed to the frame it checked. A rule with a
``rows`` block has that frame sorted into valid and quarantined rows and
written where it says. Measured here: the two partition the frame, each
tagged row names the checks it failed, the evidence carries counts and
locations and no row, and the partition holds under Spark's ANSI mode, where
a row with nothing against it does not compare as empty.
"""

from pathlib import Path

import pytest
from pyhocon import ConfigFactory

pytestmark = pytest.mark.spark

pytest.importorskip(
    "databricks.labs.dqx", reason="the dqx engine needs the dqx extra (Python <3.13)"
)

from pyspark.sql import functions as F  # noqa: E402

from dq.dq_framework import DQFramework  # noqa: E402
from dq.data_sinks import SparkDataFrameSink  # noqa: E402
from dq.engine.dqx.dqx_engine import DqxEngine  # noqa: E402
from dq.engine.engine_loader import EngineLoader  # noqa: E402
from dq.exceptions import ConfigurationError  # noqa: E402
from dq.notifier import InMemoryNotifier  # noqa: E402
from dq.sinks import InMemorySink  # noqa: E402
from dq.utils.config_utils import config_tree_to_python, load_config  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]

#: Seven rows: two fail an error-level check each, two fail one together,
#: one fails a warning only, and two are clean.
CLEAN, NULL_ID, WARN_ONLY = "ann@example.com", "bo@example.com", "not-an-address"
ROWS = [
    (1, CLEAN),
    (None, NULL_ID),  # fails is_not_null(id)
    (3, WARN_ONLY),  # fails the warning only
    (None, "cy@example.com"),  # fails is_not_null(id)
    (5, "di@example.com"),
    (7, "ada@example.com"),  # fails ids_unique, with eli
    (7, "eli@example.com"),  # fails ids_unique, with ada
]
VALID = [CLEAN, WARN_ONLY, "di@example.com"]
QUARANTINED_ON_ERROR = [NULL_ID, "cy@example.com", "ada@example.com", "eli@example.com"]

CHECKS = """
      checks = [
        { check = { function = "is_not_null", arguments = { column = "id" } } }
        { name = "emails_match", criticality = "warn"
          check = { function = "regex_match", arguments = { column = "email", regex = ".+@.+" } } }
        { name = "ids_unique"
          check = { function = "is_unique", arguments = { columns = ["id"] } } }
      ]
"""


def a_pack(rows: str = "") -> str:
    """Return a rule pack whose one DQX rule asks for ``rows``."""
    return (
        "dqframework { gate { fail_on = never } dqrules = [{ name = orders, "
        'engine = "dqx", dataframes = ["default"],\n' + CHECKS + rows + "}] }"
    )


def a_rule(pack: str):
    """Return the one rule of a pack ``a_pack`` wrote."""
    return ConfigFactory.parse_string(pack)["dqframework"]["dqrules"][0]


def the_frame(spark):
    return spark.createDataFrame(ROWS, "id int, email string")


def a_framework(spark, pack: str) -> DQFramework:
    return DQFramework(
        spark,
        ConfigFactory.parse_string(pack),
        default_dataframe=the_frame(spark),
        notifier=InMemoryNotifier(),
    )


def by_label(outcomes):
    return {outcome["check"]: outcome for outcome in outcomes}


def emails(frame):
    return sorted(row["email"] for row in frame.collect())


def test_dqx_rows_are_sorted_written_and_reported(spark, tmp_path):
    """The default: a row that failed an error-level check is quarantined;
    one that failed only a warning is valid, and tagged."""
    paths = {name: tmp_path / name for name in ("quarantine", "tagged", "valid")}
    framework = a_framework(
        spark,
        a_pack(
            'rows = { quarantine = { path = "%s" }, tagged = { path = "%s" }, '
            'valid = { path = "%s" } }'
            % (paths["quarantine"], paths["tagged"], paths["valid"])
        ),
    )
    outcomes = by_label(framework.run())
    evidence = outcomes["orders:rows"]
    assert evidence["success"] is True
    assert evidence["details"] == {
        "criticality": "error",
        "rows": {"input": 7, "valid": 3, "quarantined": 4, "quarantine_on": "error"},
        "written": {name: str(path) for name, path in paths.items()},
    }
    quarantined, tagged, valid = (
        spark.read.parquet(str(paths[name])) for name in paths
    )
    # G1: the two partition the frame.
    assert (quarantined.count(), valid.count(), tagged.count()) == (4, 3, 7)
    # Each output holds what the contract says it holds.
    assert set(valid.columns) == {"id", "email"}
    assert (
        set(tagged.columns)
        == set(quarantined.columns)
        == {
            "id",
            "email",
            "_errors",
            "_warnings",
        }
    )
    # G1: each tagged row names the checks it failed, and a clean row none.
    failed = {
        row["email"]: (
            [problem["name"] for problem in row["_errors"] or []],
            [problem["name"] for problem in row["_warnings"] or []],
        )
        for row in tagged.collect()
    }
    assert failed == {
        CLEAN: ([], []),
        NULL_ID: (["is_not_null_id"], []),
        WARN_ONLY: ([], ["emails_match"]),
        "cy@example.com": (["is_not_null_id"], []),
        "di@example.com": ([], []),
        "ada@example.com": (["ids_unique"], []),
        "eli@example.com": (["ids_unique"], []),
    }
    # G4: the evidence holds no row: nothing from the frame is in an outcome.
    for address in {row[1] for row in ROWS}:
        assert address not in str(outcomes.values())


def test_with_any_a_warning_quarantines_a_row_too(spark, tmp_path):
    paths = {name: tmp_path / name for name in ("quarantine", "valid")}
    framework = a_framework(
        spark,
        a_pack(
            'rows = { quarantine_on = "any", quarantine = { path = "%s" }, '
            'valid = { path = "%s" } }' % (paths["quarantine"], paths["valid"])
        ),
    )
    evidence = by_label(framework.run())["orders:rows"]["details"]["rows"]
    assert evidence == {
        "input": 7,
        "valid": 2,
        "quarantined": 5,
        "quarantine_on": "any",
    }
    valid = spark.read.parquet(str(paths["valid"]))
    assert emails(valid) == [CLEAN, "di@example.com"]
    quarantined = spark.read.parquet(str(paths["quarantine"]))
    assert set(emails(quarantined)) == set(QUARANTINED_ON_ERROR) | {WARN_ONLY}


def test_the_partition_holds_under_ansi_mode(spark, tmp_path):
    """With ANSI mode on, ``size(null)`` is null: a row with nothing against
    it has null where DQX keeps what it failed. A plain ``size(x) > 0``
    drops every such row from the valid side -- the control shows it on the
    frame the engine checked -- and the split does not (G5)."""
    valid = tmp_path / "valid"
    engine = DqxEngine(a_rule(a_pack('rows = { valid = { path = "%s" } }' % valid)), 1)
    spark.conf.set("spark.sql.ansi.enabled", "true")
    try:
        outcomes = engine.apply(the_frame(spark), data_sink=SparkDataFrameSink())
        naive = (F.size(F.col("_errors")) > 0) | (F.size(F.col("_warnings")) > 0)
        assert engine._tagged.where(~naive).count() == 0  # every clean row lost
        assert engine._tagged.where(naive).count() == 5  # the warned row too
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "false")
    evidence = by_label(outcomes)["orders:rows"]["details"]["rows"]
    assert (evidence["input"], evidence["valid"], evidence["quarantined"]) == (7, 3, 4)
    assert emails(spark.read.parquet(str(valid))) == sorted(VALID)


def test_a_table_a_format_a_partition_and_the_writer_s_options(spark, tmp_path):
    """A managed table goes under the session's warehouse, not under the
    test's own directory: its name is this test's alone."""
    quarantine = tmp_path / "quarantine"
    table = f"dq_rows_valid_{tmp_path.name}"
    try:
        framework = a_framework(
            spark,
            a_pack(
                "rows = { "
                'quarantine = { path = "%s", format = "json", partition_by = ["id"] }, '
                'valid = { table = "%s", mode = "overwrite" } }' % (quarantine, table)
            ),
        )
        written = by_label(framework.run())["orders:rows"]["details"]["written"]
        assert written == {"quarantine": str(quarantine), "valid": table}
        assert emails(spark.read.json(str(quarantine))) == sorted(QUARANTINED_ON_ERROR)
        valid = spark.table(table)
        assert (emails(valid), set(valid.columns)) == (sorted(VALID), {"id", "email"})
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_what_a_row_failed_cannot_be_written_as_csv_and_is_refused_before_the_checks_run(
    spark, tmp_path
):
    """DQX's failure columns are nested, and csv holds flat columns only:
    Spark would refuse the write. The valid rows are flat, and csv holds them."""
    valid, quarantine = tmp_path / "valid" / "part", tmp_path / "quarantine"
    flat = DqxEngine(
        a_rule(a_pack('rows = { valid = { path = "%s", format = "csv" } }' % valid)), 1
    )
    flat.apply(the_frame(spark), data_sink=SparkDataFrameSink())
    assert {row[1] for row in spark.read.csv(str(valid)).collect()} == set(VALID)

    nested = DqxEngine(
        a_rule(
            a_pack(
                'rows = { quarantine = { path = "%s", format = "csv" } }' % quarantine
            )
        ),
        1,
    )
    with pytest.raises(
        ConfigurationError, match="'quarantine' rows cannot be written as csv"
    ):
        nested.apply(the_frame(spark), data_sink=SparkDataFrameSink())
    assert nested._tagged is None  # the checks never ran
    assert not quarantine.exists()


def test_a_destination_in_mode_error_refuses_to_write_over_what_is_there(
    spark, tmp_path
):
    valid = tmp_path / "valid"
    the_frame(spark).limit(1).write.mode("overwrite").parquet(str(valid))
    framework = a_framework(
        spark, a_pack('rows = { valid = { path = "%s", mode = "error" } }' % valid)
    )
    with pytest.raises(Exception, match="already exists"):  # the writer's own words
        framework.run()
    assert spark.read.parquet(str(valid)).count() == 1  # what was there still is


def test_nothing_is_written_when_no_output_is_configured(spark, tmp_path):
    outcomes = by_label(a_framework(spark, a_pack()).run())
    assert not [label for label in outcomes if label.endswith(":rows")]
    assert list(tmp_path.iterdir()) == []


def test_the_evidence_of_a_split_reaches_the_evidence_sink_with_the_run(
    spark, tmp_path
):
    valid = tmp_path / "valid"
    engine = DqxEngine(a_rule(a_pack('rows = { valid = { path = "%s" } }' % valid)), 77)
    sink = InMemorySink()
    engine.apply(the_frame(spark), repository=sink, data_sink=SparkDataFrameSink())
    assert set(sink.writes()) == {("metrics", 77), ("verifications", 77)}
    (evidence,) = [
        row for row in sink.rows("verifications", 77) if row["check"] == "orders:rows"
    ]
    assert evidence["success"] is True


@pytest.mark.usefixtures("deequ")
def test_the_loader_refuses_a_rule_that_asks_rows_of_an_engine_that_cannot_tag_them(
    spark,
):
    rows = {"valid": {"path": "/nowhere/valid"}}
    with pytest.raises(ConfigurationError, match="Engine 'deequ' does not tag rows"):
        EngineLoader().load_engine(
            "deequ",
            {
                "name": "r",
                "engine": "deequ",
                "checks": [{"constraint": "isComplete", "column": "id"}],
                "rows": rows,
            },
            1,
        )
    dqx = EngineLoader().load_engine(
        "dqx",
        {
            "name": "r",
            "checks": [
                {"check": {"function": "is_not_null", "arguments": {"column": "id"}}}
            ],
            "rows": rows,
        },
        1,
    )
    assert type(dqx) is DqxEngine


def test_the_checked_in_example_s_rule_runs(spark, tmp_path):
    """Its destinations are a lake's; the rule itself -- its checks and its
    block -- is the one in the file."""
    quarantine, valid = tmp_path / "quarantine", tmp_path / "valid"
    rule = config_tree_to_python(
        load_config(str(ROOT / "examples" / "dqx_row_outcomes.conf"))["dqframework"][
            "dqrules"
        ][0]
    )
    assert set(rule["rows"]) == {"quarantine_on", "quarantine", "tagged", "valid"}
    rule["rows"] = {
        "quarantine_on": rule["rows"]["quarantine_on"],
        "quarantine": {"path": str(quarantine)},
        "valid": {"path": str(valid)},
    }
    frame = spark.createDataFrame(
        [
            (1, "ann@example.com"),  # clean
            (None, "bo@example.com"),  # fails is_not_null(order_id)
            (2, "cy@example.com"),  # fails order_ids_unique, with dee
            (2, "dee@example.com"),  # fails order_ids_unique, with cy
        ],
        "order_id int, email string",
    )
    engine = EngineLoader().load_engine("dqx", ConfigFactory.from_dict(rule), 1)
    evidence = by_label(engine.apply(frame, data_sink=SparkDataFrameSink()))[
        "orders:rows"
    ]
    assert evidence["details"]["rows"] == {
        "input": 4,
        "valid": 1,
        "quarantined": 3,
        "quarantine_on": "error",
    }
    assert emails(spark.read.parquet(str(valid))) == ["ann@example.com"]
    assert emails(spark.read.parquet(str(quarantine))) == [
        "bo@example.com",
        "cy@example.com",
        "dee@example.com",
    ]
