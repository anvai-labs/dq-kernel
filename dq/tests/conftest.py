# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

import importlib.util
import logging
import os
import sys
from importlib.metadata import PackageNotFoundError, version

import pytest
from pyhocon import ConfigFactory

os.environ["SPARK_VERSION"] = "3.5"

#: Deequ's JAR and DQDL's, put on the session's class path where Deequ rides.
DEEQU_JARS = "lib/deequ-2.0.21-spark-3.5.jar,lib/dqdl-1.0.0.jar"

#: The Spark Deequ's JAR is built for, release by release; the engines
#: built on Deequ run on.
DEEQU_S_SPARK = "3.5"

#: Why a test that needs Deequ is skipped -- one reason, wherever it is
#: asked for: by the ``deequ`` fixture, by a module that skips itself, by
#: a test that needs the package alone.
DEEQU_ABSENT = (
    "Deequ is not in the session: pydeequ is not installed, "
    "or PySpark is not 3.5, which Deequ's JAR is built for"
)


def deequ_rides_along() -> bool:
    """Return whether the suite's session is to carry Deequ.

    It is asked of what is installed, and never of what a test would like:
    ``pydeequ`` is importable, and PySpark is the release Deequ's JAR is
    built for. The question is put without importing either -- a top-level
    name is found without importing it; and a finder that refuses the
    name, as a test's may, is an answer that it is not importable.
    """
    try:
        pyspark = version("pyspark")
    except PackageNotFoundError:
        return False
    if pyspark.split(".")[:2] != DEEQU_S_SPARK.split("."):
        return False
    if sys.modules.get("pydeequ", False) is None:
        return False  # imported before and refused: that refusal stands
    try:
        return importlib.util.find_spec("pydeequ") is not None
    except (ImportError, ValueError):
        # A finder that refuses the name; and a module stood in without a
        # spec, which ``find_spec`` will not look past.
        return False


def skip_unless_deequ_rides() -> None:
    """Skip the module that calls this where Deequ does not ride in the session.

    For a test module that cannot be imported without ``pydeequ`` -- one
    that imports Deequ, or a kernel module built on it, at its top -- and
    for no other: put right after the imports that precede the first of
    those, for nothing after it runs. A test that only runs an engine
    built on Deequ asks for the ``deequ`` fixture instead. Either way the
    reason is ``DEEQU_ABSENT``. Held by ``dq/tests/test_deequ_fixture.py``.
    """
    if not deequ_rides_along():
        pytest.skip(DEEQU_ABSENT, allow_module_level=True)


def pytest_collection_modifyitems(config, items):
    """Mark every test without an explicit marker as a unit test.

    Spark-marked modules declare ``pytestmark = pytest.mark.spark`` and are
    the only tests that require a JVM; ``pytest -m "not spark"`` therefore
    runs the portable and pure suites without launching one.
    """
    for item in items:
        if "spark" not in item.keywords:
            item.add_marker(pytest.mark.unit)


@pytest.fixture(autouse=True)
def the_root_logger_is_left_as_it_was():
    """What a command sets with ``--verbose`` stays in the test that ran it.

    ``dq-kernel``, ``dq-run``, ``dq-validate`` and ``dq-profile`` set the root
    logger to DEBUG when asked for verbosity, as a command may. A test that
    runs one in this process left it there for every test after: py4j then
    reported each command to the JVM at DEBUG through the Spark tests that
    followed, and two tests of SPEC-022, counting what the log had said,
    counted py4j's records among their own. Measured over the whole suite on
    2026-11-28, that level was the one thing a test left changed -- the root
    logger's handlers, the warnings filters, the environment and ``sys.path``
    each came back as they were. Held by ``dq/tests/test_test_isolation.py``.
    """
    root = logging.getLogger()
    level = root.level
    yield
    root.setLevel(level)


def log_capture_is_left_to_pytest(config) -> None:
    """Give pytest's log capture its own format back, and leave PySpark's
    loggers to propagate: run before each phase of a test.

    On Spark 4, when PySpark converts an error of the JVM's that has a
    query context, it logs the error through a logger of its own class,
    and makes that logger not propagate
    (``pyspark/errors/exceptions/base.py``). pytest attaches its log
    capture to every logger that does not propagate, that no record be
    lost (``_pytest/logging.py``, ``catching_logs``). And PySpark's logger
    class, on any handler added to it, sets its own JSON formatter
    (``pyspark/logger/logger.py``, ``addHandler``). So the handler pytest
    shares for the whole session came to format every record as JSON, and
    each test after read ``caplog.text`` as JSON: measured on Spark 4.2.0
    with pytest 9.2.0, where three tests of the business-rules engine
    failing made a test of the Spark-free runner fail for the spelling of
    a phrase (SPEC-027, G3). A single failing Spark test would do it to
    every test after that reads a log.

    PySpark's own logging is not touched: it makes its logger not to
    propagate at the moment it logs, and keeps its own handler. Spark 3.5
    has no such logger, and nothing is done here. Held by
    ``dq/tests/test_test_isolation.py``.
    """
    capture = config.pluginmanager.get_plugin("logging-plugin")
    if capture is not None:
        for handler in (capture.caplog_handler, capture.report_handler):
            if handler.formatter is not capture.formatter:
                handler.setFormatter(capture.formatter)
    for logger in logging.getLogger().manager.loggerDict.values():
        if (
            isinstance(logger, logging.Logger)
            and not logger.propagate
            and type(logger).__module__.startswith("pyspark")
        ):
            logger.propagate = True


@pytest.hookimpl(wrapper=True)
def pytest_runtest_setup(item):
    log_capture_is_left_to_pytest(item.config)
    return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item):
    log_capture_is_left_to_pytest(item.config)
    return (yield)


@pytest.hookimpl(wrapper=True)
def pytest_runtest_teardown(item, nextitem):
    log_capture_is_left_to_pytest(item.config)
    return (yield)


@pytest.fixture
def the_loader_is_stood_in_for(monkeypatch):
    """For a test module that stands in for the engine loader: nothing is judged.

    Before the first rule runs, the run core asks whether each engine the
    pack names can run on this machine. That is the machine's real state --
    a lane with DQX installed differs from one without -- so a test that
    fakes the loader, and names engines whose libraries it never imports,
    must not depend on it::

        pytestmark = pytest.mark.usefixtures("the_loader_is_stood_in_for")

    The judgement itself is held by ``dq/tests/test_engine_requirements.py``.
    """
    monkeypatch.setattr("dq.run.engines_that_cannot_run", lambda names: [])


@pytest.fixture(scope="session")
def spark():
    """The suite's one Spark session, built from whatever PySpark is installed.

    A process has one JVM, and its class path is settled when the JVM
    starts: so there is one session, and whether Deequ rides in it is
    settled here, once, from what is installed (``deequ_rides_along``).
    A test that runs an engine built on Deequ asks for the ``deequ``
    fixture by name, and is skipped where Deequ is not in the session --
    it never takes Deequ's presence from the environment. So the suite
    reads on Spark 3.5 without ``pydeequ``, and on a Spark Deequ has no
    JAR for (SPEC-027).
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.master("local").appName("test-dqframework")
    if deequ_rides_along():
        import pydeequ

        builder = builder.config("spark.jars", DEEQU_JARS).config(
            "spark.jars.excludes", pydeequ.f2j_maven_coord
        )
        print(pydeequ.deequ_maven_coord, pydeequ.f2j_maven_coord)
    spark = builder.getOrCreate()
    yield spark
    gateway = spark.sparkContext._gateway
    spark.stop()
    if gateway is not None:
        gateway.shutdown()


@pytest.fixture
def deequ(spark):
    """The session with Deequ in it, for a test that runs an engine built on
    Deequ; skipped, with the one reason, where the session carries none."""
    if not deequ_rides_along():
        pytest.skip(DEEQU_ABSENT)
    return spark


@pytest.fixture
def sample_dataframe(spark):
    data = [
        ("Alice", 34, "alice@example.com"),
        ("Bob", 45, "bob@example.com"),
        ("Catherine", None, "cathy@example.com"),
    ]
    columns = ["name", "age", "email"]
    return spark.createDataFrame(data, columns)


@pytest.fixture
def multi_column_dataframe(spark):
    data = [
        (
            "2024-10-23",
            "b1",
            "r1",
            "s1",
            "c3",
            "t1",
            0.25,
            0.40319,
            0.50663,
            0.20348,
            0.49419,
            0.21469,
            0.77583,
            0.13068,
            0.51413,
            0.73420,
            0.53060,
        ),
        (
            "2024-10-24",
            "b1",
            "r1",
            "s1",
            "c1",
            "t1",
            0.25,
            0.06611,
            0.47947,
            0.51981,
            0.49819,
            0.45441,
            0.59403,
            0.73713,
            0.30807,
            0.06705,
            0.70729,
        ),
        (
            "2024-10-25",
            "b1",
            "r1",
            "s1",
            "c2",
            "t1",
            0.4,
            0.55653,
            0.22908,
            0.72953,
            0.44179,
            0.36171,
            0.52886,
            0.40993,
            0.58167,
            0.70007,
            0.15098,
        ),
    ]
    columns = [
        "record_date",
        "batch_id",
        "region_id",
        "sector_id",
        "class_id",
        "tier_id",
        "measure_01",
        "measure_02",
        "measure_03",
        "measure_04",
        "measure_05",
        "measure_06",
        "measure_07",
        "measure_08",
        "measure_09",
        "measure_10",
        "measure_11",
    ]

    return spark.createDataFrame(data, columns)


@pytest.fixture
def businessrules_config_wide_col_negative_values():
    config_str = """
    sync {
        name = "NonNegativeCheckforWidetables"
        engine = "businessrules"
        checks = [
        {
            constraint_name = "Negative_values"
            constraint = "WideTablesNegativeValuesCheck"
            ignore_columns = ["record_date", "u", "source"]
            level = "Warning"
        }
        ]
    }
    """
    return ConfigFactory.parse_string(config_str).get("sync", {})


@pytest.fixture
def numeric_dataframe_with_negatives(spark):
    data = [
        (20240105, 58229.9219, 28396.1404, 60950.7453, 18751.7745, 92411.2502),
        (20240106, 12923.4537, -12054.2225, -91415.808, 72485.9162, 34810.6636),
    ]

    columns = ["date", "col_a", "col_b", "col_c", "col_d", "col_e"]
    return spark.createDataFrame(data, columns)


@pytest.fixture
def numeric_dataframe(spark):
    data = [
        (20240105, 58229.9219, 28396.1404, 60950.7453, 18751.7745, 92411.2502),
        (20240106, 12923.4537, 12054.2225, 91415.808, 72485.9162, 34810.6636),
    ]

    columns = ["date", "col_a", "col_b", "col_c", "col_d", "col_e"]
    return spark.createDataFrame(data, columns)
