# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-License: Apache-2.0

"""The session ``spark`` fixture and the ``deequ`` one (SPEC-027, G1 and G2).

The suite's session is one, built from whatever PySpark is installed, and
whether Deequ rides in it is settled once, from what is installed. A test
that needs Deequ asks for it in one of two ways -- the ``deequ`` fixture, or,
for a module that cannot be imported without ``pydeequ``, the skip that
``conftest.skip_unless_deequ_rides`` puts at its top -- and is skipped with
one reason where Deequ is not in the session.

What is held here:

* the session as it stands carries Deequ's JAR and DQDL's exactly where
  Deequ rides (G2), and the ``deequ`` fixture is that session;
* in a child process where ``pydeequ`` cannot be found, the session comes
  up without Deequ, the fixture skips with the one reason, and a module
  that cannot be imported without ``pydeequ`` skips itself with the same
  (G1);
* the question is asked of what is installed, and imports nothing;
* no test module imports Deequ, or a kernel module built on it, at its top
  without the skip first; no module carries the skip without need; and no
  test skips for Deequ in words of its own;
* a test that refers to Deequ, or to a kernel module built on it, asks for
  the ``deequ`` fixture -- and the lane without pydeequ is what shows a
  test that reaches Deequ some other way.
"""

import ast
import builtins
import importlib.metadata
import re
import subprocess
import sys
from pathlib import Path

import pytest
from py4j.protocol import Py4JJavaError

from dq.tests import conftest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
KERNEL = REPOSITORY_ROOT / "dq"
TESTS = KERNEL / "tests"

#: One class in each JAR the session carries where Deequ rides.
DEEQU_S_CLASS = "com.amazon.deequ.VerificationResult"
DQDL_S_CLASS = "software.amazon.glue.dqdl.DataQualityDefinitionLanguageParser"

#: The module-level skip, as a test module spells it; and the one reason.
THE_SKIP = "skip_unless_deequ_rides"
THE_REASON = "DEEQU_ABSENT"

#: A child process where ``pydeequ`` cannot be found: a finder that refuses
#: the name stands before the rest.
WITHOUT_DEEQU = """\
import sys


class Refusing:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] == "pydeequ":
            raise ModuleNotFoundError("no pydeequ in this process")


sys.meta_path.insert(0, Refusing())
"""

#: Seconds a child may take to start a JVM and read its session.
BOUND = 300

HERE = "dq/tests/test_deequ_fixture.py"


# ---------------------------------------------------------------- the session


def carried(spark, name) -> bool:
    """Return whether the JVM of ``spark`` can load the class ``name``.

    Asked of the loader a thread of that JVM is given: the one-argument
    ``forName`` reads through py4j's own, which holds none of a session's
    JARs -- measured: it refused a class the session was running with.
    """
    jvm = spark._jvm
    try:
        jvm.java.lang.Class.forName(
            name, False, jvm.java.lang.Thread.currentThread().getContextClassLoader()
        )
    except Py4JJavaError:
        return False
    return True


@pytest.mark.spark
def test_the_session_carries_deequ_exactly_where_it_rides(spark):
    """Deequ's JAR and DQDL's are on the session's class path exactly where
    Deequ rides: ``pydeequ`` importable, and PySpark the release the JAR is
    built for -- and nowhere else. A process has one JVM, so this is read
    once, here, for the whole run."""
    jars = spark.sparkContext._conf.get("spark.jars", "").split(",")
    if conftest.deequ_rides_along():
        assert set(jars) == set(conftest.DEEQU_JARS.split(",")), jars
        assert carried(spark, DEEQU_S_CLASS), "Deequ's JAR"
        assert carried(spark, DQDL_S_CLASS), "DQDL's JAR"
    else:
        assert not any("deequ" in jar or "dqdl" in jar for jar in jars), jars
        assert not carried(spark, DEEQU_S_CLASS)
        assert not carried(spark, DQDL_S_CLASS)


@pytest.mark.spark
def test_the_deequ_fixture_is_the_session_with_deequ_in_it(deequ, spark):
    """The fixture hands the suite's own session -- not a second one, for a
    process has one JVM; and it has skipped this test, with the one reason,
    where Deequ is not in the session."""
    assert deequ is spark
    assert conftest.deequ_rides_along()


def test_without_pydeequ_the_session_needs_none_and_each_skip_says_why():
    """In a process where ``pydeequ`` cannot be found: the session is built
    without Deequ -- the test that reads the session passes there -- the
    fixture skips with the one reason, and a module that cannot be imported
    without ``pydeequ`` skips itself with the same. Nothing errors."""
    reading = f"{HERE}::test_the_session_carries_deequ_exactly_where_it_rides"
    asking = f"{HERE}::test_the_deequ_fixture_is_the_session_with_deequ_in_it"
    job = subprocess.run(
        [
            sys.executable,
            "-c",
            WITHOUT_DEEQU
            + "import pytest\n"
            + "import sys\n"
            + "sys.exit(pytest.main([\n"
            + "    '-p', 'no:cacheprovider', '-q', '-rs', '--no-header',\n"
            + "    '-o', 'addopts=',\n"
            + f"    {reading!r}, {asking!r}, 'dq/tests/test_deequ.py',\n"
            + "]))\n",
        ],
        cwd=REPOSITORY_ROOT,
        capture_output=True,
        text=True,
        timeout=BOUND,
        check=False,
    )
    said = job.stdout[-4000:] + job.stderr[-4000:]
    assert job.returncode == 0, said
    # However many warnings that Spark prints, one test passed and two
    # were skipped.
    assert re.search(r"1 passed, 2 skipped(, \d+ warnings?)? in ", said), said
    # Two skips, and the one reason on each: the module's, said where the
    # helper raises it, and the fixture's, said at the test it skipped.
    skips = [line for line in said.splitlines() if line.startswith("SKIPPED")]
    reason = re.escape(conftest.DEEQU_ABSENT)
    the_module = r"SKIPPED \[1\] dq/tests/conftest\.py:\d+: " + reason
    the_fixture = rf"SKIPPED \[1\] {re.escape(HERE)}:\d+: " + reason
    for line, expected in zip(skips, (the_module, the_fixture)):
        assert re.fullmatch(expected, line), (line, said)
    assert len(skips) == 2, said


# ------------------------------------------------------- the question itself


def stand_in_for_what_is_installed(monkeypatch, pyspark, found):
    """Stand in for the metadata's PySpark version and for what looking
    ``pydeequ`` up answers: a spec, ``None``, or an exception to raise."""

    def version(name):
        if name == "pyspark" and pyspark is not None:
            return pyspark
        raise importlib.metadata.PackageNotFoundError(name)

    def find_spec(name, **_):
        assert name == "pydeequ", name
        if isinstance(found, Exception):
            raise found
        return found

    monkeypatch.setattr(conftest, "version", version)
    monkeypatch.setattr(conftest.importlib.util, "find_spec", find_spec)


@pytest.mark.parametrize(
    "pyspark, found, rides",
    [
        ("3.5.9", object(), True),
        ("3.5.10", object(), True),
        ("3.5.9", None, False),
        ("4.2.0", object(), False),
        ("3.50.0", object(), False),
        ("3.6.0", None, False),
        (None, object(), False),
        ("3.5.9", ModuleNotFoundError("pydeequ"), False),
    ],
)
def test_deequ_rides_along_is_asked_of_what_is_installed(
    monkeypatch, pyspark, found, rides
):
    """``pydeequ`` is found, and PySpark is the release Deequ's JAR is built
    for -- release by release, so 3.50 is not 3.5. Neither installed, a
    refusal in place of a spec, and PySpark of another release: no."""
    stand_in_for_what_is_installed(monkeypatch, pyspark, found)
    assert conftest.deequ_rides_along() is rides


def test_the_question_imports_neither_library(monkeypatch):
    """Asked without importing: an import of either name fails the process,
    and the question is still answered. PySpark's release is asked first,
    from the metadata; ``pydeequ`` is not looked up where that release is
    not the one Deequ's JAR is built for."""
    looked, importing_before = [], builtins.__import__

    def importing(name, *args, **keywords):
        if name.split(".")[0] in ("pydeequ", "pyspark"):
            raise AssertionError(f"{name} was imported")
        return importing_before(name, *args, **keywords)

    monkeypatch.setattr(builtins, "__import__", importing)
    monkeypatch.setattr(
        conftest.importlib.util,
        "find_spec",
        lambda name: looked.append(name) or "a spec",
    )
    monkeypatch.setattr(conftest, "version", lambda name: "3.5.9")
    assert conftest.deequ_rides_along() is True
    assert looked == ["pydeequ"]
    monkeypatch.setattr(conftest, "version", lambda name: "4.2.0")
    assert conftest.deequ_rides_along() is False
    assert looked == ["pydeequ"], "pydeequ was not looked up again"


# ------------------------------------------------- what the test files import


def module_name(path) -> str:
    """Return a Python file's module name, as ``from x.y import z`` spells it."""
    parts = list(path.relative_to(REPOSITORY_ROOT).with_suffix("").parts)
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def walk(tree):
    """Yield every node of ``tree`` with whether it is at a module's top:
    not inside a function or a class."""
    for node, top in _walk(tree, True):
        yield node, top


def _walk(node, top):
    for child in ast.iter_child_nodes(node):
        yield child, top
        yield from _walk(
            child,
            top
            and not isinstance(
                child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
            ),
        )


def imported_by(node) -> set:
    """Return what an import statement imports, by module name: what a
    ``from`` names, and what it takes from that when that is a module."""
    if isinstance(node, ast.Import):
        return {alias.name for alias in node.names}
    if isinstance(node, ast.ImportFrom) and node.module and not node.level:
        return {node.module} | {f"{node.module}.{alias.name}" for alias in node.names}
    return set()


def of_deequ(module, built) -> bool:
    """Return whether ``module`` is Deequ's, or one built on it: read of its
    names, from the whole up to the first, so that a name taken from a
    module of the kernel is that module's."""
    parts = module.split(".")
    names = {".".join(parts[:size]) for size in range(1, len(parts) + 1)}
    return "pydeequ" in names or bool(names & built)


def built_on_deequ() -> set:
    """Return the modules that cannot be imported without ``pydeequ``: those
    that import it at their top, and those that import one of those at theirs,
    and so on -- the kernel's, and the suite's support modules, which a test
    module imports at its top. Read from the source; a test module is not one
    of them, for the scan below is of test modules."""
    sources = {}
    for path in sorted(KERNEL.rglob("*.py")):
        if "notebooks" in path.parts or path.name.startswith("test_"):
            continue
        if TESTS in path.parents and path.name == "conftest.py":
            continue
        sources[module_name(path)] = ast.parse(path.read_text(encoding="utf-8"))
    built = set()
    while True:
        more = {
            name
            for name, tree in sources.items()
            if name not in built
            and any(
                of_deequ(module, built)
                for node, top in walk(tree)
                if top
                for module in imported_by(node)
            )
        }
        if not more:
            return built
        built |= more


BUILT = built_on_deequ()


def the_modules() -> dict:
    """Return every test module's tree, by its path as pytest spells it -- the
    files pytest collects, and no support module."""
    return {
        path.relative_to(REPOSITORY_ROOT).as_posix(): ast.parse(
            path.read_text(encoding="utf-8")
        )
        for path in sorted(TESTS.rglob("test_*.py"))
    }


def calls(tree, name):
    """Yield every call to ``name`` in ``tree``, with whether it is at the top."""
    for node, top in walk(tree):
        if isinstance(node, ast.Call) and ast.unparse(node.func) == name:
            yield node, top


def names_in(node) -> set:
    """Return every name ``node`` reads."""
    return {child.id for child in ast.walk(node) if isinstance(child, ast.Name)}


def arguments_of(node) -> set:
    """Return the strings a call's positional arguments spell."""
    return {
        argument.value
        for argument in node.args
        if isinstance(argument, ast.Constant) and isinstance(argument.value, str)
    }


def skips_itself_for_pydeequ(function) -> bool:
    """Return whether a test says itself that it needs ``pydeequ`` -- the
    package alone, not a session -- naming the one reason."""
    return any(
        "pydeequ" in arguments_of(call)
        and any(
            keyword.arg == "reason"
            and isinstance(keyword.value, ast.Name)
            and keyword.value.id == THE_REASON
            for keyword in call.keywords
        )
        for call, _top in calls(function, "pytest.importorskip")
    )


def test_no_test_file_skips_for_deequ_in_words_of_its_own():
    """One reason, wherever a test is skipped for Deequ's absence: the
    ``deequ`` fixture's, a module's own skip, or -- for a test that needs the
    package alone -- ``importorskip`` naming ``DEEQU_ABSENT``. A reason
    spelled out again is a second reason, and drifts."""
    offenders = []
    for path, tree in the_modules().items():
        for name in ("pytest.skip", "pytest.importorskip"):
            for call, _top in calls(tree, name):
                reasons = [
                    keyword.value
                    for keyword in call.keywords
                    if keyword.arg == "reason"
                ]
                if name == "pytest.importorskip" and "pydeequ" in arguments_of(call):
                    if not any(
                        isinstance(reason, ast.Name) and reason.id == THE_REASON
                        for reason in reasons
                    ):
                        offenders.append(
                            f"{path}:{call.lineno}: pydeequ without {THE_REASON}"
                        )
                for reason in reasons:
                    if (
                        isinstance(reason, ast.Constant)
                        and isinstance(reason.value, str)
                        and "deequ" in reason.value.lower()
                    ):
                        offenders.append(f"{path}:{call.lineno}: {reason.value!r}")
    assert offenders == []


def test_a_module_that_cannot_be_imported_without_deequ_skips_itself_first():
    """A test module that imports Deequ, or a kernel module built on it, at
    its top skips itself before the first of those: without ``pydeequ`` it
    cannot be imported, and the whole suite stops collecting. And no module
    carries that skip without such an import: the first cut of this put it
    into 41 modules where 16 needed it."""
    unskipped, for_nothing, skipped = [], [], 0
    for path, tree in the_modules().items():
        top_imports = [
            (node.lineno, module)
            for node, top in walk(tree)
            if top and isinstance(node, (ast.Import, ast.ImportFrom))
            for module in imported_by(node)
        ]
        first = min(
            (line for line, module in top_imports if of_deequ(module, BUILT)),
            default=None,
        )
        skip_at = [node.lineno for node, top in calls(tree, THE_SKIP) if top]
        skipped += len(skip_at)
        if first is not None and not (skip_at and skip_at[0] < first):
            unskipped.append(f"{path}:{first}")
        if skip_at and not any(
            of_deequ(module, BUILT) for _line, module in top_imports
        ):
            for_nothing.append(f"{path}:{skip_at[0]}")
    assert skipped == 16, "the modules that skip themselves, as they are counted"
    assert unskipped == [], "imports Deequ at the top with no skip before it"
    assert for_nothing == [], "skips for Deequ with nothing of it imported"


def asks_for_deequ(function, tree) -> bool:
    """Return whether a test asks for the ``deequ`` fixture: as an argument,
    or by a ``usefixtures`` of its own, of its class, or of its module."""
    arguments = function.args.args + function.args.kwonlyargs
    if any(argument.arg == "deequ" for argument in arguments):
        return True

    def marked(node) -> bool:
        return any(
            "deequ" in arguments_of(call)
            for call, _top in calls(node, "pytest.mark.usefixtures")
        )

    own_class = [
        node
        for node, _top in walk(tree)
        if isinstance(node, ast.ClassDef) and function in node.body
    ]
    if marked(function) or any(marked(node) for node in own_class):
        return True
    return any(
        "deequ" in arguments_of(call)
        for node, top in walk(tree)
        if top
        and isinstance(node, ast.Assign)
        and any(ast.unparse(target) == "pytestmark" for target in node.targets)
        for call, _top in calls(node.value, "pytest.mark.usefixtures")
    )


def test_a_test_that_reaches_deequ_asks_for_the_deequ_fixture():
    """In a module that does not skip itself: a test that refers to Deequ, or
    to a kernel module built on it -- itself, or through a helper or a
    fixture of its module that does -- asks for the ``deequ`` fixture. It
    never takes Deequ's presence from the environment."""
    offenders = []
    for path, tree in the_modules().items():
        if any(top for _node, top in calls(tree, THE_SKIP)):
            continue
        # Deequ, and the kernel's modules built on it: a support module of the
        # suite that needs it is no sign that the test does.
        kernel_s = {module for module in BUILT if not module.startswith("dq.tests.")}
        deequ_s_names = {
            alias.asname or alias.name.split(".")[0]
            for node, _top in walk(tree)
            if isinstance(node, (ast.Import, ast.ImportFrom))
            for alias in node.names
            if any(of_deequ(module, kernel_s) for module in imported_by(node))
        }
        functions = {
            node.name: node
            for node, _top in walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        for function in functions.values():
            if not function.name.startswith("test_") or skips_itself_for_pydeequ(
                function
            ):
                continue
            reached = names_in(function) | {
                argument.arg for argument in function.args.args
            }
            frontier = set(reached)
            while frontier:
                seen, frontier = frontier, set()
                for name in seen & functions.keys():
                    new = names_in(functions[name]) - reached
                    reached |= new
                    frontier |= new
            if reached & deequ_s_names and not asks_for_deequ(function, tree):
                offenders.append(f"{path}:{function.lineno}: {function.name}")
    assert offenders == [], "reaches Deequ and does not ask for the deequ fixture"
