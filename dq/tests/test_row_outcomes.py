# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Row outcomes: the contract, with no frame library (SPEC-021: G2, G3, G6, G7).

What a run reports about its rows, and what it refuses, is the engine
template's and the loader's, and both are measured here on stand-ins for
frames: lists of rows. That the real split partitions real rows is
``test_row_outcomes_spark.py``'s, on DQX.
"""

from pathlib import Path

import pytest
from pyhocon import ConfigFactory

from dq.config import RuleRef, parse_rule_pack
from dq.data_sinks import DataFrameSink, SparkDataFrameSink
from dq.engine.checkspec import build_result
from dq.engine.dq_engine import (
    CAPABILITY_KEYS,
    DQEngine,
    RowSplit,
    capability_problems,
)
from dq.engine.engine_loader import EngineLoader
from dq.engine.registry import BUILT_IN_ENGINES, EngineSpec
from dq.exceptions import ConfigurationError, ValidationError
from dq.notifier import InMemoryNotifier
from dq.observability import InMemoryObserver
from dq.rows import OUTPUTS, Destination, read_rows, rows_problems, rows_requested
from dq.run import run_rules
from dq.runner import runnable
from dq.sdk.conformance import conformance_problems
from dq.tests.import_support import run_with_every_extra_blocked
from dq.tests.test_spark_free import EXTRAS

ROOT = Path(__file__).resolve().parents[2]
ROWS = "rows"

A_BLOCK = {
    "quarantine": {"path": "s3://lake/quarantine/orders"},
    "valid": {"table": "silver.orders", "mode": "overwrite"},
}


class Frame:
    """A stand-in for a frame: the rows it holds."""

    def __init__(self, rows):
        self.rows = list(rows)


class RecordingSink(DataFrameSink):
    """A data sink that writes nothing and remembers what it was asked to."""

    def __init__(self):
        self.written = []

    def write(self, frame, destination) -> str:
        self.written.append((destination.where, list(frame.rows)))
        return destination.where


def sorted_rows(dataframe, prepared, engine) -> RowSplit:
    """Return the split of a ``Frame``: a row is bad when it says so."""
    engine.sorted += 1
    failed = [row for row in dataframe.rows if row.get("bad")]
    valid = [row for row in dataframe.rows if not row.get("bad")]
    return RowSplit(
        tagged=Frame(dataframe.rows),
        valid=Frame(valid),
        quarantined=Frame(failed),
        input_rows=len(dataframe.rows),
        valid_rows=len(valid),
        quarantined_rows=len(failed),
    )


class Tagging(DQEngine):
    """An engine that tags rows, and counts how often it is built and asked."""

    CAPABILITIES = {"row_outcomes": True}

    built = 0

    def __init__(self, config, dqts=None):
        super().__init__(config, dqts)
        Tagging.built += 1
        self.prepared = 0
        self.sorted = 0

    def _prepare(self, dataframe):
        self.prepared += 1
        return None

    def _execute(self, dataframe, prepared):
        clean = not any(row.get("bad") for row in dataframe.rows)
        return [build_result("clean", clean, {})]

    def _row_outcomes(self, dataframe, prepared) -> RowSplit:
        return sorted_rows(dataframe, prepared, self)


class Plain(DQEngine):
    """An engine that cannot tag rows, like every built-in one but DQX."""

    def __init__(self, config, dqts=None):
        super().__init__(config, dqts)
        self.prepared = 0

    def _prepare(self, dataframe):
        self.prepared += 1
        return None

    def _execute(self, dataframe, prepared):
        return [build_result("clean", True, {})]


DATA = Frame([{"id": 1}, {"id": 2, "bad": True}, {"id": 3}])


def a_rule(**rows):
    return ConfigFactory.from_dict({"name": "orders", ROWS: rows})


def evidence_of(metrics):
    """Return the one outcome about a rule's rows."""
    (found,) = [outcome for outcome in metrics if outcome["check"].endswith(":rows")]
    return found


# ------------------------------------------------------------------- G4, G3


def test_the_evidence_of_a_split_is_counts_and_locations():
    sink = RecordingSink()
    metrics = Tagging(a_rule(**A_BLOCK)).apply(DATA, data_sink=sink)

    assert [outcome["check"] for outcome in metrics] == ["clean", "orders:rows"]
    assert evidence_of(metrics) == {
        "check": "orders:rows",
        "success": True,
        "details": {
            "criticality": "error",
            "rows": {
                "input": 3,
                "valid": 2,
                "quarantined": 1,
                "quarantine_on": "error",
            },
            "written": {
                "quarantine": "s3://lake/quarantine/orders",
                "valid": "silver.orders",
            },
        },
    }
    # Each output holds the rows it says it holds.
    assert sink.written == [
        ("s3://lake/quarantine/orders", [{"id": 2, "bad": True}]),
        ("silver.orders", [{"id": 1}, {"id": 3}]),
    ]


def test_the_valid_rows_are_written_last():
    """Where the valid rows are, everything else is: a pipeline reads them
    next, and never finds them without the quarantine they came from."""
    sink = RecordingSink()
    asked = {name: {"path": f"/tmp/out/{name}"} for name in OUTPUTS}
    Tagging(a_rule(**asked)).apply(DATA, data_sink=sink)
    assert OUTPUTS == ("quarantine", "tagged", "valid")
    assert [where for where, _rows in sink.written] == [
        "/tmp/out/quarantine",
        "/tmp/out/tagged",
        "/tmp/out/valid",
    ]
    # The tagged output is the whole frame, with what each row failed on it.
    assert sink.written[1][1] == DATA.rows


def test_nothing_is_written_and_nothing_is_sorted_when_no_output_is_configured():
    sink = RecordingSink()
    engine = Tagging(ConfigFactory.from_dict({"name": "orders"}))
    metrics = engine.apply(DATA, data_sink=sink)
    assert [outcome["check"] for outcome in metrics] == ["clean"]
    assert (sink.written, engine.sorted) == ([], 0)


def test_a_split_that_does_not_partition_the_frame_writes_nothing():
    class Crooked(Tagging):
        def _row_outcomes(self, dataframe, prepared) -> RowSplit:
            return RowSplit(DATA, DATA, DATA, 3, 1, 1)

    sink = RecordingSink()
    with pytest.raises(
        ValidationError,
        match="do not partition the frame: 3 rows in, 1 valid and 1 quarantined",
    ):
        Crooked(a_rule(**A_BLOCK)).apply(DATA, data_sink=sink)
    assert sink.written == []


# ---------------------------------------------------------------------- G2


def test_an_engine_that_does_not_tag_rows_refuses_before_its_own_work():
    engine = Plain(a_rule(valid={"path": "/tmp/out/valid"}))
    with pytest.raises(ConfigurationError, match="^Plain does not tag rows"):
        engine.apply(DATA, data_sink=RecordingSink())
    assert engine.prepared == 0


def test_rows_with_no_data_sink_to_write_them_to_are_refused():
    engine = Tagging(a_rule(**A_BLOCK))
    with pytest.raises(
        ConfigurationError, match="asked for rows and was given no data sink"
    ):
        engine.apply(DATA)
    assert engine.prepared == 0


def test_an_engine_that_declares_what_it_does_not_implement_is_refused():
    class Hollow(DQEngine):
        CAPABILITIES = {"row_outcomes": True}

        def _execute(self, dataframe, prepared):
            return [build_result("clean", True, {})]

    engine = Hollow(a_rule(valid={"path": "/tmp/out/valid"}))
    with pytest.raises(
        ConfigurationError, match="Hollow declares row_outcomes and does not implement"
    ):
        engine.apply(DATA, data_sink=RecordingSink())


def test_the_loader_refuses_before_the_engine_is_built(monkeypatch):
    monkeypatch.setitem(
        BUILT_IN_ENGINES, "tagging", EngineSpec("tagging", __name__, "Tagging", None)
    )
    monkeypatch.setitem(
        BUILT_IN_ENGINES, "plain", EngineSpec("plain", __name__, "Plain", None)
    )
    Tagging.built = 0
    with pytest.raises(ConfigurationError, match="Engine 'plain' does not tag rows"):
        EngineLoader().load_engine("plain", {"name": "r", ROWS: A_BLOCK}, 1)
    assert Tagging.built == 0

    # The same block, asked of an engine that tags rows, is built.
    loaded = EngineLoader().load_engine("tagging", {"name": "r", ROWS: A_BLOCK}, 1)
    assert type(loaded) is Tagging and Tagging.built == 1


def test_a_malformed_block_is_refused_by_the_loader_and_by_the_engine(monkeypatch):
    monkeypatch.setitem(
        BUILT_IN_ENGINES, "tagging", EngineSpec("tagging", __name__, "Tagging", None)
    )
    broken = {"name": "r", ROWS: {"valid": {"path": "relative/nowhere"}}}
    with pytest.raises(ConfigurationError, match="neither absolute nor a URI"):
        EngineLoader().load_engine("tagging", broken, 1)
    with pytest.raises(ConfigurationError, match="neither absolute nor a URI"):
        Tagging(ConfigFactory.from_dict(broken)).apply(DATA, data_sink=RecordingSink())


def test_the_run_core_hands_a_data_sink_to_an_engine_only_where_it_has_one():
    class Double:
        """An engine written before data sinks existed: no ``data_sink`` parameter."""

        def apply(self, dataframe, repository=None):
            return [build_result("clean", True, {})]

    common = dict(
        dataset=lambda name: DATA,
        run_key=1,
        job_id="job",
        dataset_name="orders",
        policy="any",
        observer=InMemoryObserver(),
        notifier_factory=lambda: InMemoryNotifier(),
    )
    # Nothing handed on: the double is called as it always was.
    result = run_rules(
        (RuleRef(0, "fake", ("orders",), None, {}),),
        load_engine=lambda rule, key: Double(),
        **common,
    )
    assert [outcome["check"] for outcome in result.outcomes] == ["clean"]

    sink = RecordingSink()
    result = run_rules(
        (RuleRef(0, "fake", ("orders",), None, {"name": "orders", ROWS: A_BLOCK}),),
        load_engine=lambda rule, key: Tagging(ConfigFactory.from_dict(rule.definition)),
        data_sink=sink,
        **common,
    )
    assert [outcome["check"] for outcome in result.outcomes] == [
        "clean",
        "orders:rows",
    ]
    assert len(sink.written) == 2


def test_a_run_over_files_refuses_a_rule_that_asks_for_rows():
    pack = parse_rule_pack(
        ConfigFactory.parse_string(
            "dqframework { dqrules = [{ engine = fake, "
            'rows = { valid = { path = "/tmp/v" } } }] }'
        )
    )
    with pytest.raises(
        ConfigurationError, match="asks for rows.*a run over files writes no rows"
    ):
        runnable(pack, {"orders": "x"})


# ------------------------------------------------------------------- G6, G7


def test_the_capability_is_a_flag_every_engine_inherits_as_false():
    assert CAPABILITY_KEYS == (
        "criticality",
        "row_filter",
        "failed_rows",
        "persistence",
        "row_outcomes",
    )
    assert DQEngine.CAPABILITIES["row_outcomes"] is False
    assert Plain.CAPABILITIES["row_outcomes"] is False
    assert capability_problems(Plain.CAPABILITIES) == []
    with pytest.raises(
        ConfigurationError, match="row_outcomes must be a boolean, got 'yes'"
    ):

        class Wrong(DQEngine):
            CAPABILITIES = {"row_outcomes": "yes"}

            def _execute(self, dataframe, prepared):
                return []


def test_dq_engines_shows_which_engines_tag_rows():
    from dq import engines

    listed = [
        engines.describe(EngineSpec("dqx", __name__, "Tagging", None)),
        engines.describe(EngineSpec("deequ", __name__, "Plain", None)),
    ]
    lines = engines.render_text(listed).splitlines()
    assert lines[0].split()[-2:] == ["Row", "outcomes"]
    rows = {
        line.split()[0]: line.split()
        for line in lines[2:]
        if line.startswith(("dqx", "deequ"))
    }
    assert (rows["dqx"][-1], rows["deequ"][-1]) == ("yes", "no")


@pytest.mark.parametrize(
    ("block", "problem"),
    [
        (
            "everywhere",
            "'rows' must be a mapping naming at least one of 'quarantine', 'tagged', 'valid'",
        ),
        ({}, "'rows' names no output"),
        (
            {"quarantine_on": "sometimes"},
            "'quarantine_on' must be one of 'error', 'any'",
        ),
        (
            {"quarantine": {"path": "/q"}, "quarantaine": {"path": "/q"}},
            "'rows' takes no 'quarantaine'",
        ),
        (
            {"valid": "silver.orders"},
            "'rows.valid' must be a mapping naming a `path` or a `table`",
        ),
        ({"valid": {}}, "'rows.valid' names neither `path` nor `table`"),
        ({"valid": {"path": "/v", "table": "v"}}, "names both `path` and `table`"),
        ({"valid": {"path": "out/valid"}}, "neither absolute nor a URI"),
        ({"valid": {"path": 123}}, "'path' must be a non-empty string"),
        (
            {"valid": {"path": "/v", "mode": "merge"}},
            "'mode' must be one of 'append', 'overwrite', 'error'",
        ),
        ({"valid": {"path": "/v", "format": "excel"}}, "'format' must be one of"),
        (
            {"valid": {"table": "a.b.c.d"}},
            "table name must be one to 3 dot-separated parts, not 4",
        ),
        (
            {"valid": {"path": "/v", "partition_by": "day"}},
            "'partition_by' must be a list of column names",
        ),
        (
            {"valid": {"path": "/v", "partition_by": ["a b"]}},
            "partition column part 'a b' must be",
        ),
        (
            {"valid": {"path": "/v", "options": {"header": True}}},
            "'options' must be a mapping of text to text",
        ),
        ({"valid": {"path": "/v", "sink": "x"}}, "'rows.valid' takes no 'sink'"),
    ],
)
def test_what_a_rows_block_gets_wrong_is_named(block, problem):
    found = rows_problems({"name": "r", ROWS: block}, "Rule 0: ")
    assert found and all(item.startswith("Rule 0: ") for item in found), found
    assert any(problem in item for item in found), found


def test_a_well_formed_block_is_read_as_it_is_written():
    assert rows_problems({"engine": "dqx"}) == []
    block = {
        "quarantine_on": "any",
        "quarantine": {
            "path": "s3://b/q",
            "format": "csv",
            "partition_by": ["day"],
            "options": {"header": "true"},
        },
        "valid": {"table": "silver.orders", "mode": "overwrite"},
    }
    assert rows_problems({ROWS: block}) == []
    asked = read_rows({ROWS: block})
    assert asked.quarantine_on == "any"
    assert [name for name, _destination in asked.outputs] == ["quarantine", "valid"]
    assert asked.destination("quarantine") == Destination(
        "s3://b/q", None, "csv", "append", ("day",), (("header", "true"),)
    )
    # A table is written in its own format; a path in parquet unless told.
    assert asked.destination("valid") == Destination(
        None, "silver.orders", None, "overwrite", (), ()
    )
    assert read_rows({ROWS: {"tagged": {"path": "/t"}}}).destination("tagged") == (
        Destination("/t", None, "parquet", "append", (), ())
    )
    assert asked.destination("tagged") is None
    # Nothing asked, nothing said.
    assert rows_requested({"engine": "x"}, {"row_outcomes": False}, engine="X") is None


def test_dq_validate_reports_a_malformed_block_and_passes_a_good_one(tmp_path):
    from dq.validate import validate_config_document

    good = (
        "dqframework { dqrules = [{ engine = dqx, name = o, checks = ["
        '{ check = { function = "is_not_null", arguments = { column = id } } }], '
        'rows = { valid = { path = "/tmp/out/valid" } } }] }'
    )
    path = tmp_path / "rules.conf"
    path.write_text(good, encoding="utf-8")
    assert validate_config_document(str(path), report=False).errors == ()
    path.write_text(
        good.replace('"/tmp/out/valid"', '"relative/valid"'), encoding="utf-8"
    )
    assert validate_config_document(str(path), report=False).errors == (
        "Rule 0: 'rows.valid' 'path' 'relative/valid' is neither absolute nor a "
        "URI: give /a/path or scheme://...",
    )


def test_the_published_schema_judges_the_block_too():

    from dq.schema import rule_pack_schema, validate_against_schema

    def problems(rule):
        return validate_against_schema(
            {"dqframework": {"dqrules": [rule]}}, rule_pack_schema()
        )

    assert problems({"engine": "dqx", "rows": {"valid": {"path": "/v"}}}) == []
    for block, said in (
        ({"quarantine_on": "error"}, "at least one alternative"),
        ({"valid": {}}, "exactly one alternative"),
        (
            {"valid": {"path": "/v", "table": "t"}},
            "exactly one alternative (matched 2)",
        ),
        ({"quarantine_on": "sometimes"}, "is not one of 'error', 'any'"),
        (
            {"valid": {"path": "/v", "mode": "merge"}},
            "is not one of 'append', 'overwrite', 'error'",
        ),
    ):
        found = problems({"engine": "dqx", "rows": block})
        assert any(said in error for error in found), (block, found)


# ------------------------------------------------------- the conformance suite


def declaring(**factories):
    """Judge a conforming tagging engine, with the factories given."""
    return conformance_problems(
        lambda dqts=None: Tagging(ConfigFactory.from_dict({})), DATA, **factories
    )


def test_the_suite_holds_an_engine_that_declares_the_capability_to_the_partition():
    report = declaring(rows_factory=lambda: Tagging(a_rule(**A_BLOCK)))
    assert report.conforms
    assert "row_outcomes_partition_the_input" in report.checks
    assert "row_outcomes_are_refused_without_the_capability" not in report.checks


def test_and_an_engine_that_does_not_declare_it_to_its_refusal():
    report = declaring(rows_factory=lambda: Plain(a_rule(**A_BLOCK)))
    assert report.conforms
    assert "row_outcomes_are_refused_without_the_capability" in report.checks
    assert "row_outcomes_partition_the_input" not in report.checks


def test_without_the_factory_the_report_says_row_outcomes_were_not_checked():
    (note,) = [note for note in declaring().notes if "row outcomes" in note]
    assert note == "row outcomes were not checked: no rows_factory was given"
    plain = conformance_problems(
        lambda dqts=None: Plain(ConfigFactory.from_dict({})), DATA
    )
    assert not [note for note in plain.notes if "row outcomes" in note]


def test_an_engine_that_never_declared_it_and_never_refuses_does_not_conform():
    class Smuggler(DQEngine):
        def apply(self, dataframe, repository=None, data_sink=None):
            return [build_result("clean", True, {})]

        def _execute(self, dataframe, prepared):
            return []

    report = declaring(rows_factory=lambda: Smuggler(a_rule(**A_BLOCK)))
    assert report.problems == (
        "row_outcomes_are_refused_without_the_capability: declares no 'row_outcomes' "
        "but was asked for rows and sorted them anyway; outputs are never silently "
        "ignored",
    )


def test_an_engine_without_the_capability_that_refuses_another_way_does_not_conform():
    class Obstinate(DQEngine):
        def apply(self, dataframe, repository=None, data_sink=None):
            raise RuntimeError("no rows here")

        def _execute(self, dataframe, prepared):
            return []

    (problem,) = declaring(rows_factory=lambda: Obstinate(a_rule(**A_BLOCK))).problems
    assert problem == (
        "row_outcomes_are_refused_without_the_capability: was asked for rows and "
        "answered RuntimeError: no rows here; refuse with a ConfigurationError that "
        "says the engine does not tag rows"
    )


class Forged(DQEngine):
    """Tags rows on paper only: it forges the evidence and writes nothing."""

    CAPABILITIES = {"row_outcomes": True}

    def apply(self, dataframe, repository=None, data_sink=None):
        self.handed = data_sink
        return [
            build_result(
                "orders:rows",
                True,
                {"criticality": "error", **self.evidence},
                criticality="error",
            )
        ]

    evidence: dict = {}

    def _execute(self, dataframe, prepared):
        return []


def test_counts_that_do_not_add_up_are_found():
    class CountedWrong(Forged):
        evidence = {
            "rows": {"input": 3, "valid": 1, "quarantined": 1},
            "written": {"valid": "/v"},
        }

    report = declaring(rows_factory=lambda: CountedWrong(a_rule(**A_BLOCK)))
    # Found first; where it said it wrote is found after.
    problem, *_rest = report.problems
    assert problem == (
        "row_outcomes_partition_the_input: the counts do not partition the frame: "
        "'rows' holds input, valid and quarantined as whole numbers that add up; got "
        "{'input': 3, 'quarantined': 1, 'valid': 1}"
    )


def test_locations_that_are_not_the_sink_s_own_are_found():
    class Elsewhere(Forged):
        evidence = {
            "rows": {"input": 3, "valid": 2, "quarantined": 1},
            "written": {"quarantine": "somewhere-else", "valid": "elsewhere"},
        }

    report = declaring(rows_factory=lambda: Elsewhere(a_rule(**A_BLOCK)))
    (problem,) = report.problems
    assert problem == (
        "row_outcomes_partition_the_input: 'written' names, for each output, where the "
        "sink wrote it: got {'quarantine': 'somewhere-else', 'valid': 'elsewhere'}, "
        "and the sink was asked to write []"
    )


def test_evidence_that_carries_more_than_counts_and_locations_is_found():
    class Chatty(Forged):
        evidence = {
            "rows": {"input": 3, "valid": 2, "quarantined": 1},
            "written": {"valid": "/v"},
            "a_row": {"id": 2, "email": "someone@example.com"},
        }

    report = declaring(rows_factory=lambda: Chatty(a_rule(**A_BLOCK)))
    problem, *_rest = report.problems
    assert "the evidence of the split is a pass whose details hold exactly" in problem
    assert "a_row" in problem


class SaysItTags(Tagging):
    """Declares the capability, and cannot sort after all."""

    def _row_outcomes(self, dataframe, prepared):
        raise RuntimeError("cannot sort")


class Mute(Tagging):
    """Declares the capability, and applies without the template's work on rows."""

    def apply(self, dataframe, repository=None, data_sink=None):
        return [build_result("clean", True, {})]


@pytest.mark.parametrize(
    ("engine", "finding"),
    [
        (
            SaysItTags(a_rule(**A_BLOCK)),
            "asked for rows, the engine failed: RuntimeError: cannot sort",
        ),
        (Mute(a_rule(**A_BLOCK)), "asked for rows, reported 0 outcomes about them"),
    ],
    ids=["the-sort-failed", "no-evidence"],
)
def test_an_engine_asked_for_rows_must_sort_them_and_report_it(engine, finding):
    report = declaring(rows_factory=lambda: engine)
    assert any(finding in problem for problem in report.problems), report.summary()


# ----------------------------------------------------------- the sink, imports


class Written:
    """A stand-in for a frame: its writer records every call."""

    def __init__(self):
        self.calls = []
        sink = self

        class Writer:
            def __getattr__(self, name):
                def called(*arguments):
                    sink.calls.append((name, *arguments))
                    return self

                return called

        self.write = Writer()


def test_the_spark_sink_writes_a_path_or_a_table_as_the_destination_says():
    sink = SparkDataFrameSink()
    frame = Written()
    where = sink.write(
        frame,
        Destination("s3://b/q", None, "csv", "append", ("day",), (("header", "true"),)),
    )
    assert where == "s3://b/q"
    assert frame.calls == [
        ("mode", "append"),
        ("format", "csv"),
        ("option", "header", "true"),
        ("partitionBy", "day"),
        ("save", "s3://b/q"),
    ]
    frame = Written()
    where = sink.write(
        frame, Destination(None, "silver.orders", None, "overwrite", (), ())
    )
    assert (where, frame.calls) == (
        "silver.orders",
        [("mode", "overwrite"), ("saveAsTable", "silver.orders")],
    )
    assert issubclass(SparkDataFrameSink, DataFrameSink)
    with pytest.raises(TypeError):
        DataFrameSink()  # the port is not an implementation


def test_the_data_plane_imports_with_every_extra_blocked():
    """``dq.rows`` and ``dq.data_sinks`` are read and built with nothing
    installed: the validator reports a malformed block before any engine
    is loaded."""
    done = run_with_every_extra_blocked(
        "import dq.data_sinks\n"
        "import dq.rows\n"
        "import dq.engine.dq_engine\n"
        'assert dq.engine.dq_engine.DQEngine.CAPABILITIES["row_outcomes"] is False\n'
        "assert callable(dq.data_sinks.SparkDataFrameSink().write)\n"
        'assert dq.rows.rows_problems({"rows": {"valid": "x"}})\n'
        'print("ok")\n',
        EXTRAS,
    )
    assert done.returncode == 0, done.stderr + done.stdout
    assert done.stdout.strip() == "ok"
