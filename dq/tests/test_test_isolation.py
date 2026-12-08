# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contracts the test suite holds itself to.

A Spark session is alive through most of the suite, and its threads are in
the process of every test, the pure ones included. py4j's finalizer thread
sleeps on ``time.sleep`` whenever its queue is empty. So a test that
patches a function of the ``time`` module patches it for that thread too.

One did. The link check's tests patched ``time.sleep`` to record the wait
instead of spending it. When the finalizer's sleep ended inside the few
milliseconds the patch was in place, the patch answered at once, the
thread called it again and again, and each call added to the list the
test was about to compare. The comparison failed; and on CI, where pytest
truncates no explanation, the whole run then spent its ten minutes
formatting a list that was still growing (SPEC-009). The check takes what
waits as an argument now, and this file holds the suite to that.

The root logger is the process's as well. A command run with
``--verbose`` sets it to DEBUG, and one test that ran a command that way
left it there for every test after: py4j's reports of each command to the
JVM were then captured with everything else. The repository's conftest
hands each test the logger as the last one left it; the second contract
here runs two tests in a process of their own to see that it does.

A test that turns the root logger up itself hears the same threads. One
turned it to INFO to ask that a command logged nothing, and counted nine
of py4j's reports as its own (run 46686515620): the JVM telling Python it
had garbage-collected objects the Deequ tests had handed over, in the
milliseconds the test was looking. The third contract here: a test that
turns up the root logger may ask whether a line is there, and may not
count the records, take one of them, or ask that there are none.
"""

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent
CONFTEST = TESTS / "conftest.py"

#: The clock, as a test may spell it: the module's, or another module's.
CLOCK = ("time.sleep", ".time.sleep")

#: How a test rewrites a name: pytest's, the mock library's, Python's own.
PATCHERS = ("setattr", "patch", "patch.object")


def dotted(node):
    """Return ``a.b.c`` for a name or a chain of attributes, else ``None``."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        owner = dotted(node.value)
        return f"{owner}.{node.attr}" if owner else None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def is_patcher(name):
    """Return whether ``name`` is a call that rewrites a name, by its own name."""
    return any(name == each or name.endswith("." + each) for each in PATCHERS)


def patches_in(tree):
    """Yield every name a statement of ``tree`` rewrites, with its line."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = dotted(node.func) or ""
            if not is_patcher(name) or not node.args:
                continue
            given_as_text = isinstance(node.args[0], ast.Constant)
            target = dotted(node.args[0])
            if target is None:
                continue
            if not given_as_text and len(node.args) > 1:
                # An object and the name of its attribute: two arguments.
                attribute = dotted(node.args[1])
                if attribute is not None:
                    target = f"{target}.{attribute}"
            yield node.lineno, target
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                name = dotted(target)
                if name is not None:
                    yield node.lineno, name


def clock_patches_in(source):
    """Return ``(line, name)`` for every place ``source`` rewrites the clock."""
    found = []
    for line, name in patches_in(ast.parse(source)):
        if name == CLOCK[0] or name.endswith(CLOCK[1]):
            found.append((line, name))
    return found


@pytest.mark.parametrize(
    "source",
    [
        'monkeypatch.setattr(check.time, "sleep", waits.append)',
        'monkeypatch.setattr(time, "sleep", waits.append)',
        'monkeypatch.setattr("time.sleep", waits.append)',
        'patch("time.sleep")',
        'mock.patch.object(time, "sleep", waits.append)',
        "time.sleep = waits.append",
        'monkeypatch.setattr("check.time.sleep", waits.append)',
    ],
)
def test_the_clock_is_recognized_however_a_test_patches_it(source):
    ((line, name),) = clock_patches_in(source)
    assert line == 1 and (name == CLOCK[0] or name.endswith(CLOCK[1]))


@pytest.mark.parametrize(
    "source",
    [
        'monkeypatch.setattr(check, "sleep", waits.append)',  # the check's own name
        'monkeypatch.setattr(check, "run", run)',
        'monkeypatch.setattr(check.time, "monotonic", clock)',
        'monkeypatch.setattr("dq.streaming.sink_from_config", lambda **_: sink)',
        'monkeypatch.setattr("dq.streaming.time", clock)',  # a module of its own
        "del time.sleep",
    ],
)
def test_a_name_that_is_not_the_clock_is_left_alone(source):
    assert clock_patches_in(source) == []


@pytest.mark.parametrize("path", sorted(TESTS.rglob("*.py")), ids=lambda p: p.name)
def test_no_test_patches_the_clock(path):
    found = clock_patches_in(path.read_text(encoding="utf-8"))
    assert found == [], f"{path.name} rewrites the clock at line {found[0][0]}"


# ---------------------------------------------------------- the root logger

#: Two tests, run in a process of their own: the first sets the root logger
#: to DEBUG, as a command's ``--verbose`` does; the one after it looks.
A_COMMAND_RUN_WITH_VERBOSE = """
import logging

BEFORE = logging.getLogger().level


def test_a_command_asked_for_verbosity():
    logging.getLogger().setLevel(logging.DEBUG)


def test_the_test_after_it_finds_the_logger_as_it_was():
    assert logging.getLogger().level == BEFORE
"""


def run_in_a_process_of_their_own(where, conftest):
    """Run pytest over ``where``, whose ``conftest.py`` says ``conftest``."""
    (where / "conftest.py").write_text(conftest, encoding="utf-8")
    (where / "test_verbose.py").write_text(A_COMMAND_RUN_WITH_VERBOSE, encoding="utf-8")
    environment = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    environment.pop("PYTEST_ADDOPTS", None)  # only what is given here applies
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            str(where),
            "--rootdir",
            str(where),
            "--config-file",
            os.devnull,
            "-p",
            "no:cacheprovider",
            "-q",
            "--tb=short",
        ],
        cwd=where,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )


def test_what_a_command_sets_with_verbose_stays_in_that_test(tmp_path):
    """The repository's conftest hands each test the root logger as it found it."""
    result = run_in_a_process_of_their_own(
        tmp_path, CONFTEST.read_text(encoding="utf-8")
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_without_that_guard_the_test_after_a_verbose_one_pays_for_it(tmp_path):
    """The control: with no conftest to restore it, the level stays DEBUG."""
    result = run_in_a_process_of_their_own(tmp_path, "")
    output = result.stdout + result.stderr
    assert result.returncode == 1, output
    assert "1 failed, 1 passed" in output
    assert "assert logging.getLogger().level == BEFORE" in output


# ------------------------------------- PySpark's logger and pytest's capture

#: Two tests, run in a process of their own. The first makes a logger as
#: PySpark 4 does when it converts an error of the JVM's: of a class whose
#: ``addHandler`` sets its own JSON formatter on the handler, and made not
#: to propagate. Where PySpark 4 is installed its own is used; where it is
#: not, a stand-in of its kind, in a module of its name. pytest attaches
#: its capture to every logger that does not propagate -- and the one after
#: reads the log. (SPEC-027, G3: on Spark 4 a failing Spark test made every
#: test after it read ``caplog.text`` as JSON.)
A_SPARK_ERROR_S_LOGGER = """
import json
import logging

try:
    from pyspark.logger.logger import PySparkLogger
except ImportError:
    import sys
    import types

    class JSON(logging.Formatter):
        # Written as the real one writes it: with the quotes escaped, so that
        # a phrase looked for in its plain spelling is no longer there.
        def format(self, record):
            return json.dumps({"msg": record.getMessage()})

    class PySparkLogger(logging.Logger):
        @staticmethod
        def getLogger(name):
            logging.setLoggerClass(PySparkLogger)
            try:
                return logging.getLogger(name)
            finally:
                logging.setLoggerClass(logging.Logger)

        def addHandler(self, handler):
            handler.setFormatter(JSON())
            super().addHandler(handler)

    PySparkLogger.__module__ = "pyspark.logger.logger"
    module = types.ModuleType("pyspark.logger.logger")
    module.PySparkLogger = PySparkLogger
    sys.modules["pyspark.logger.logger"] = module

logger = PySparkLogger.getLogger("DataFrameQueryContextLogger")
logger.propagate = False
logger.error("an error of the JVM's, with its query context")


def test_a_spark_error_is_logged_through_a_logger_of_pyspark_s_own():
    pass


def test_the_test_after_it_reads_the_log_in_pytest_s_own_format(caplog):
    with caplog.at_level(logging.ERROR):
        logging.getLogger("dq.runner").error('does not name adapter = "arrow"')
    assert 'does not name adapter = "arrow"' in caplog.text
"""


def run_two_tests_in_a_process_of_their_own(where, conftest, tests, name):
    """Run pytest over ``where``, whose ``conftest.py`` says ``conftest`` and
    whose ``name`` says ``tests``."""
    (where / "conftest.py").write_text(conftest, encoding="utf-8")
    (where / name).write_text(tests, encoding="utf-8")
    environment = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    environment.pop("PYTEST_ADDOPTS", None)  # only what is given here applies
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            str(where),
            "--rootdir",
            str(where),
            "--config-file",
            os.devnull,
            "-p",
            "no:cacheprovider",
            "-q",
            "--tb=short",
        ],
        cwd=where,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )


def test_the_log_pytest_captures_keeps_pytest_s_format_after_a_spark_error(tmp_path):
    """The repository's conftest stands between PySpark's logger and pytest's
    capture at each phase of a test: the capture carries pytest's formatter,
    and a logger PySpark made not to propagate is left to propagate, so
    pytest attaches to none of them."""
    result = run_two_tests_in_a_process_of_their_own(
        tmp_path,
        CONFTEST.read_text(encoding="utf-8"),
        A_SPARK_ERROR_S_LOGGER,
        "test_pyspark_s_logger.py",
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_without_that_guard_the_test_after_a_spark_error_reads_json(tmp_path):
    """The control: with no conftest to stand between them, the test after
    reads its log as JSON, and the phrase it looks for is there only with
    its quotes escaped."""
    result = run_two_tests_in_a_process_of_their_own(
        tmp_path, "", A_SPARK_ERROR_S_LOGGER, "test_pyspark_s_logger.py"
    )
    output = result.stdout + result.stderr
    assert result.returncode == 1, output
    assert "1 failed, 1 passed" in output
    # PySpark's own formatter names the record's fields; the stand-in only
    # the message. What they do alike is escape the quotes.
    assert 'does not name adapter = \\"arrow\\"' in output, output


# ------------------------------------------- a claim that nothing was logged

#: The levels to which turning the root logger up hears every thread's
#: reports -- py4j's of the JVM's commands among them.
HEARD_EVERYWHERE = {"DEBUG": 10, "INFO": 20}

#: What a test reads when it speaks of the whole log.
THE_WHOLE_LOG = ("caplog.records", "caplog.text")


def hears_the_whole_process(function):
    """Return whether a test turns up the root logger: the level caplog is
    set to is INFO or DEBUG, and no logger is named."""
    for node in ast.walk(function):
        if not isinstance(node, ast.Call):
            continue
        if (dotted(node.func) or "") not in ("caplog.set_level", "caplog.at_level"):
            continue
        if any(keyword.arg == "logger" for keyword in node.keywords):
            continue
        level = node.args[0] if node.args else None
        spelled = (dotted(level) or "").split(".")[-1]
        if spelled in HEARD_EVERYWHERE or (
            isinstance(level, ast.Constant) and level.value in HEARD_EVERYWHERE.values()
        ):
            return True
    return False


def speaks_for_the_whole_log(function):
    """Return the lines where a test counts the records, takes one of them,
    compares them, or asks that there are none."""
    lines = []
    for node in ast.walk(function):
        counted = (
            isinstance(node, ast.Call)
            and dotted(node.func) == "len"
            and bool(node.args)
            and dotted(node.args[0]) in THE_WHOLE_LOG
        )
        # Whether a line is there is asked with ``in``; that may stand.
        compared = (
            isinstance(node, ast.Compare)
            and not all(
                isinstance(operation, (ast.In, ast.NotIn)) for operation in node.ops
            )
            and (
                dotted(node.left) in THE_WHOLE_LOG
                or any(dotted(side) in THE_WHOLE_LOG for side in node.comparators)
            )
        )
        asked_empty = (
            isinstance(node, ast.UnaryOp)
            and isinstance(node.op, ast.Not)
            and dotted(node.operand) in THE_WHOLE_LOG
        )
        taken = isinstance(node, ast.Subscript) and dotted(node.value) in THE_WHOLE_LOG
        if counted or compared or asked_empty or taken:
            lines.append(node.lineno)
    return sorted(lines)


def whole_log_claims_in(source):
    """Return ``(test, line)`` wherever a test of ``source`` turns up the root
    logger and then counts the records, takes one of them, or asks that
    there are none."""
    found = []
    for function in ast.walk(ast.parse(source)):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if not function.name.startswith("test") or not hears_the_whole_process(
            function
        ):
            continue
        found.extend(
            (function.name, line) for line in speaks_for_the_whole_log(function)
        )
    return found


@pytest.mark.parametrize(
    "source",
    [
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    assert len(caplog.records) == before\n",
        'def test_x(caplog):\n    caplog.set_level("INFO")\n    assert not caplog.records\n',
        "def test_x(caplog):\n    with caplog.at_level(logging.DEBUG):\n        assert caplog.text == ''\n",
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    assert caplog.records[-1].levelname == 'ERROR'\n",
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    said = caplog.records[before:]\n",
        "def test_x(caplog):\n    caplog.set_level(20)\n    assert caplog.records == []\n",
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    assert [] == caplog.records\n",
    ],
)
def test_a_test_that_turns_up_the_root_logger_and_counts_is_recognized(source):
    ((name, _line),) = whole_log_claims_in(source)
    assert name == "test_x"


@pytest.mark.parametrize(
    "source",
    [
        # One logger turned up: what it says is the test's to count.
        'def test_x(caplog):\n    caplog.set_level(logging.INFO, logger="dq")\n    assert len(caplog.records) == before\n',
        "def test_x(caplog):\n    with caplog.at_level(logging.INFO, logger=LOGGER):\n        before = len(caplog.records)\n",
        # Whether a line is there: another thread's records do not answer it.
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    assert 'wrote 2' in caplog.text\n",
        "def test_x(caplog):\n    caplog.set_level(logging.INFO)\n    assert 'is valid' not in caplog.text\n",
        # Not the root logger that is turned up.
        "def test_x(caplog):\n    logger.setLevel(logging.INFO)\n    assert not caplog.records\n",
        "def test_x(caplog):\n    caplog.set_level(logging.INFO, logger='dq.validate')\n    assert caplog.records == []\n",
        # Not a test.
        "def helper(caplog):\n    caplog.set_level(logging.INFO)\n    return len(caplog.records)\n",
    ],
)
def test_a_test_that_hears_one_logger_or_asks_whether_a_line_is_there_is_left_alone(
    source,
):
    assert whole_log_claims_in(source) == []


#: The test as it stood in run 46686515620: the root logger up, and every
#: record in the process counted as the validator's.
THE_TEST_AS_IT_STOOD = '''def test_a_caller_can_ask_for_the_verdict_without_the_report(tmp_path, caplog):
    """dq-suggest reports the verdict on the draft it wrote in its own words:
    the validator's line about a file would read as if the user had asked."""
    caplog.set_level(logging.INFO)
    whole = (
        'dqframework { dqrules = [{ engine = "businessrules",'
        ' checks = [{ constraint = "NoNegativeValues" }] }] }\\n'
    )
    broken = 'dqframework { dqrules = [{ engine = "deequ", checks = [] }] }\\n'
    before = len(caplog.records)

    assert validate_config_document(write_config(tmp_path, broken), report=False).errors
    assert validate_config_document(write_config(tmp_path, whole), report=False).valid
    assert len(caplog.records) == before  # nothing logged, either way

    validate_config_document(write_config(tmp_path, broken))
    assert len(caplog.records) == before + 1 and caplog.records[-1].levelname == "ERROR"
    validate_config_document(write_config(tmp_path, whole))
    assert (
        caplog.records[-1].levelname == "INFO"
        and "valid" in caplog.records[-1].getMessage()
    )
'''


def whole_log_claims_in_test_files(directory):
    """Return ``(file, test, line)`` for every test file under ``directory``."""
    found = []
    for path in sorted(Path(directory).rglob("*.py")):
        for name, line in whole_log_claims_in(path.read_text(encoding="utf-8")):
            found.append((path.name, name, line))
    return found


@pytest.mark.parametrize("path", sorted(TESTS.rglob("*.py")), ids=lambda p: p.name)
def test_no_test_counts_the_whole_process_s_log(path):
    """Run 46686515620: nine of the JVM's own notices, counted as a command's."""
    found = whole_log_claims_in(path.read_text(encoding="utf-8"))
    assert found == [], (
        f"{path.name}: {found[0][0]} at line {found[0][1]} turns up the root logger "
        "and then counts every record in the process"
    )


def test_the_scan_names_the_test_that_failed_in_run_46686515620(tmp_path):
    """The control: on the test as it stood, the scan over a directory finds
    each of its six claims; over nothing, it finds nothing."""
    assert whole_log_claims_in_test_files(tmp_path) == []
    (tmp_path / "test_once.py").write_text(THE_TEST_AS_IT_STOOD, encoding="utf-8")
    name = "test_a_caller_can_ask_for_the_verdict_without_the_report"
    assert whole_log_claims_in_test_files(tmp_path) == [
        ("test_once.py", name, line) for line in (10, 14, 17, 17, 20, 21)
    ]
