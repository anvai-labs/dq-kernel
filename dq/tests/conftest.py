# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

import logging
import os
import sys

import pytest
from pyhocon import ConfigFactory

os.environ["SPARK_VERSION"] = "3.5"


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
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    import pydeequ
    from pyspark.sql import SparkSession

    jars = "lib/deequ-2.0.21-spark-3.5.jar,lib/dqdl-1.0.0.jar"
    spark = (
        SparkSession.builder.master("local")
        .appName("test-dqframework")
        .config("spark.jars", jars)
        .config("spark.jars.excludes", pydeequ.f2j_maven_coord)
        .getOrCreate()
    )
    print(pydeequ.deequ_maven_coord, pydeequ.f2j_maven_coord)
    yield spark
    gateway = spark.sparkContext._gateway
    spark.stop()
    if gateway is not None:
        gateway.shutdown()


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
