# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The monthly lock refresh: its script and its workflow.

`.github/workflows/lock-refresh.yml` resolves the lock again once a month
and puts what moved to the repository as one pull request. These tests hold
both to what they are for. The script's account of what moved; each
command's answer to a lock that moved, did not, or could not be resolved,
run in a real repository against a real remote with Poetry and ``gh`` stood
in for; and the question a scheduled run asks first, of a month whose
refresh has run and of one whose has not. And the workflow's jobs: the one
that asks may read, and nothing else; the one that resolves runs other
people's code and holds a token that can read; the one that can write runs
nothing of anyone else's.
"""

import importlib.util
import json
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPOSITORY_ROOT / "scripts" / "refresh_lock.py"
WORKFLOW = REPOSITORY_ROOT / ".github" / "workflows" / "lock-refresh.yml"


def load():
    spec = importlib.util.spec_from_file_location("refresh_lock", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


refresh = load()

#: Two lock files, as Poetry writes them: one package has moved.
BEFORE = """\
[[package]]
name = "boto3"
version = "1.44.12"

[[package]]
name = "filelock"
version = "4.3.1"
"""
AFTER = BEFORE.replace("1.44.12", "1.44.13")
RUN = "https://example.invalid/anvai/x/actions/runs/1"


def a_checkout(tmp_path, monkeypatch, lock=BEFORE):
    """Return a checkout of a committed lock, whose origin is a bare repository."""
    origin = tmp_path / "origin.git"
    root = tmp_path / "checkout"
    subprocess.run(["git", "init", "--bare", "-q", str(origin)], check=True)

    def git(*argv):
        return subprocess.run(
            ["git", "-C", str(root), *argv], check=True, capture_output=True, text=True
        )

    root.mkdir()
    git("init", "-q", "-b", "main")
    git("config", "user.name", "Tests")
    git("config", "user.email", "tests@example.invalid")
    (root / "pyproject.toml").write_text('[tool.poetry]\nname = "small"\n')
    (root / "poetry.lock").write_text(lock)
    git("add", ".")
    git("commit", "-q", "-m", "the lock as committed")
    git("remote", "add", "origin", str(origin))
    git("push", "-q", "-u", "origin", "main")
    monkeypatch.chdir(root)
    return root, origin


def wired(
    monkeypatch,
    lock=AFTER,
    fails=0,
    check=0,
    open_prs=0,
    push_refused=False,
    runs=None,
):
    """Stand in for Poetry and ``gh``; let git through to the real repository.

    ``lock`` is what resolving writes; ``fails`` is how many resolutions
    fail before one succeeds; ``check`` is the exit of the check of what was
    resolved; ``open_prs`` is how many pull requests the branch has open;
    ``push_refused`` makes the push fail, as a remote that refuses it would;
    ``runs`` is what ``gh run list`` answers: the runs, as JSON when it is a
    list (no run, by default), or the answer itself when it is not -- a
    refusal, or text that is no list of runs. As with the real one, the
    output is there to read only when the command asked to capture it.
    Every call is recorded in ``state.calls``, every wait in
    ``state.sleeps``: the script takes what waits as an argument, and the
    clock is not patched (``test_test_isolation.py``).
    """
    state = SimpleNamespace(
        calls=[],
        sleeps=[],
        pulls=[],
        fails=fails,
        open_prs=open_prs,
        push_refused=push_refused,
        runs=runs,
    )

    def run(argv, capture=False):
        argv = list(argv)
        state.calls.append(argv)
        if argv[0] == "poetry":
            if argv[1:] == ["lock", "--regenerate"]:
                if state.fails:
                    state.fails -= 1
                    return SimpleNamespace(
                        returncode=1, stdout="", stderr="PyPI did not answer"
                    )
                (Path("poetry.lock")).write_text(lock)
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if argv[1:] == ["check", "--lock"]:
                return SimpleNamespace(returncode=check, stdout="", stderr="")
        if argv[0] == "gh":
            if argv[1:3] == ["pr", "list"]:
                return SimpleNamespace(
                    returncode=0, stdout=str(state.open_prs), stderr=""
                )
            if argv[1:3] == ["run", "list"]:
                answered = [] if state.runs is None else state.runs
                if isinstance(answered, list):
                    answered = SimpleNamespace(
                        returncode=0,
                        stdout=json.dumps(answered) if capture else None,
                        stderr="",
                    )
                return answered
            if argv[1:3] in (["pr", "create"], ["pr", "edit"]):
                state.pulls.append(argv)
                state.open_prs = 1
                return SimpleNamespace(returncode=0, stdout=RUN, stderr="")
        if argv[:2] == ["git", "push"] and state.push_refused:
            return SimpleNamespace(returncode=128, stdout="", stderr="remote: refused")
        return subprocess.run(argv, check=False, text=True, capture_output=capture)

    state.run = run
    return state


def resolve(state, attempts=3, wait=20):
    return refresh.resolve(
        runner=state.run, sleep=state.sleeps.append, attempts=attempts, wait=wait
    )


def propose(state, branch=refresh.BRANCH, resolved=None):
    return refresh.propose(
        runner=state.run, run_url=RUN, branch=branch, resolved=resolved
    )


def of_kind(state, *start):
    """Return the calls made whose first words are ``start``."""
    return [call for call in state.calls if call[: len(start)] == list(start)]


def at(origin, ref):
    """Return a file as a remote's ``ref`` holds it."""
    return subprocess.run(
        ["git", "-C", str(origin), "show", f"{ref}:{'poetry.lock'}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


# --------------------------------------------------------- what moved


def test_what_differs_between_two_locks():
    before = BEFORE + '\n[[package]]\nname = "gone"\nversion = "1.0"\n'
    after = AFTER.replace('version = "4.3.1"', 'version = "4.3.2"') + (
        '\n[[package]]\nname = "new"\nversion = "0.1.0"\n'
        '\n[[package]]\nname = "new"\nversion = "0.2.0"\n'
    )
    assert refresh.moved(before, after) == {
        "moved": [
            ("boto3", {"1.44.12"}, {"1.44.13"}),
            ("filelock", {"4.3.1"}, {"4.3.2"}),
        ],
        "added": [("new", {"0.1.0", "0.2.0"})],
        "removed": [("gone", {"1.0"})],
        "requirements": [],
    }
    assert not any(refresh.moved(BEFORE, BEFORE).values())


def test_one_line_a_table_and_a_title():
    found = refresh.moved(
        BEFORE + '\n[[package]]\nname = "gone"\nversion = "1.0"\n',
        AFTER + '\n[[package]]\nname = "new"\nversion = "0.1.0"\n',
    )
    assert refresh.summary(found) == (
        "1 package moved, 1 package added, 1 package removed."
    )
    assert refresh.summary(refresh.moved(BEFORE, AFTER)) == (
        "1 package moved, 0 packages added, 0 packages removed."
    )
    assert refresh.table(found).splitlines() == [
        "| package | before | after |",
        "| --- | --- | --- |",
        "| boto3 | 1.44.12 | 1.44.13 |",
        "| new | — | 0.1.0 |",
        "| gone | 1.0 | — |",
    ]
    assert refresh.title(found) == (
        "chore(deps): the lock, resolved again -- 1 package moved, "
        "1 package added, 1 package removed"
    )
    assert refresh.title(refresh.moved(BEFORE, AFTER)) == (
        "chore(deps): the lock, resolved again -- 1 package moved"
    )


# ------------------------------------------- what a moved package requires of its own

#: Two locks for packages that take their own requirements with them:
#: boto3 raises the floor of what it requires and gains a requirement;
#: narwhals's `dask` extra brings one more package.
TAKING_BEFORE = """\
[[package]]
name = "boto3"
version = "1.44.12"
[package.dependencies]
botocore = ">=1.44.12,<1.45.0"
jmespath = ">=0.7.1,<2.0.0"

[[package]]
name = "narwhals"
version = "2.29.0"
[package.extras]
dask = ["dask[dataframe] (>=2024.8)"]
"""
TAKING_AFTER = """\
[[package]]
name = "boto3"
version = "1.44.13"
[package.dependencies]
botocore = {version = ">=1.44.13,<1.45.0", markers = "python_version >= '3.8'"}
s3transfer = ">=0.13"

[[package]]
name = "narwhals"
version = "2.30.0"
[package.extras]
dask = ["dask[dataframe] (>=2024.8)", "narwhals-dask (>=0.1.0)"]
"""

#: How that reads, line by line: what was required before, and after.
TAKEN = [
    (
        "boto3",
        (
            "botocore: >=1.44.12,<1.45.0 → >=1.44.13,<1.45.0 ; python_version >= '3.8'",
            "jmespath: >=0.7.1,<2.0.0 → —",
            "s3transfer: — → >=0.13",
        ),
    ),
    (
        "narwhals",
        (
            "extra dask: dask[dataframe] (>=2024.8) → dask[dataframe] (>=2024.8), "
            "narwhals-dask (>=0.1.0)",
        ),
    ),
]

#: The same two packages, each locked a second time at a higher version
#: whose own requirements did not change.
TWICE_BEFORE = TAKING_BEFORE + (
    '\n[[package]]\nname = "boto3"\nversion = "1.45.0"\n'
    '[package.dependencies]\nbotocore = ">=1.45.0,<1.46.0"\n'
    '\n[[package]]\nname = "narwhals"\nversion = "3.0.0"\n'
)
TWICE_AFTER = TAKING_AFTER + (
    '\n[[package]]\nname = "boto3"\nversion = "1.45.1"\n'
    '[package.dependencies]\nbotocore = ">=1.45.0,<1.46.0"\n'
    '\n[[package]]\nname = "narwhals"\nversion = "3.0.1"\n'
)


def test_a_moved_package_s_own_requirements_are_named_line_by_line():
    """December 2026's refresh moved ten packages, and with four of them
    six lines of what they require: the table of versions alone could
    not say so, and the description said nothing else was changed."""
    found = refresh.moved(TAKING_BEFORE, TAKING_AFTER)
    assert found["requirements"] == TAKEN
    assert found["moved"] == [
        ("boto3", {"1.44.12"}, {"1.44.13"}),
        ("narwhals", {"2.29.0"}, {"2.30.0"}),
    ]


def test_a_requirement_is_spelled_with_all_its_table_says():
    """A version; a table's version with its extras, its being optional and
    its markers; the list an extra brings; and what is not there."""
    table = {
        "version": ">=2",
        "extras": ["a", "b"],
        "optional": True,
        "markers": "python_version >= '3.12'",
    }
    assert (
        refresh.spelled_requirement(table)
        == ">=2 [a, b], optional ; python_version >= '3.12'"
    )
    assert refresh.spelled_requirement("==1.45.2") == "==1.45.2"
    assert refresh.spelled_requirement(["dask[dataframe] (>=2024.8)"]) == (
        "dask[dataframe] (>=2024.8)"
    )
    assert refresh.spelled_requirement(None) == "—"


def test_a_package_whose_requirements_stood_is_not_named():
    found = refresh.moved(BEFORE, AFTER)
    assert found["requirements"] == []
    assert refresh.summary(found) == (
        "1 package moved, 0 packages added, 0 packages removed."
    )
    assert "requirements" not in refresh.table(found)


def test_an_added_package_s_requirements_are_not_named():
    """Only what moved is spoken of: a package the lock did not hold has
    no before to be compared with."""
    after = TAKING_AFTER + (
        '\n[[package]]\nname = "new"\nversion = "0.1.0"\n'
        '[package.dependencies]\nx = ">=1"\n'
    )
    found = refresh.moved(TAKING_BEFORE, after)
    assert [name for name, _ in found["requirements"]] == ["boto3", "narwhals"]
    assert found["added"] == [("new", {"0.1.0"})]


def test_the_highest_version_s_requirements_are_the_ones_compared():
    """A package locked twice: its lower version changed what it requires,
    its highest did not -- and the table speaks of the highest, which is
    what an installation taking that version gets. The same two packages,
    locked once each, are both named above."""
    found = refresh.moved(TWICE_BEFORE, TWICE_AFTER)
    assert found["requirements"] == []
    assert found["moved"] == [
        ("boto3", {"1.44.12", "1.45.0"}, {"1.44.13", "1.45.1"}),
        ("narwhals", {"2.29.0", "3.0.0"}, {"2.30.0", "3.0.1"}),
    ]


def test_the_summary_and_the_table_say_it():
    found = refresh.moved(TAKING_BEFORE, TAKING_AFTER)
    assert refresh.summary(found) == (
        "2 packages moved, 0 packages added, 0 packages removed. "
        "2 of them with their own requirements changed."
    )
    assert refresh.table(found).splitlines()[-5:] == [
        "",
        "| package | its own requirements, before → after |",
        "| --- | --- |",
        "| boto3 | botocore: >=1.44.12,<1.45.0 → >=1.44.13,<1.45.0 ; "
        "python_version >= '3.8'; jmespath: >=0.7.1,<2.0.0 → —; s3transfer: — → >=0.13 |",
        "| narwhals | extra dask: dask[dataframe] (>=2024.8) → dask[dataframe] "
        "(>=2024.8), narwhals-dask (>=0.1.0) |",
    ]


def test_the_description_says_it_and_no_longer_says_nothing_else_changed():
    said = refresh.body(refresh.moved(TAKING_BEFORE, TAKING_AFTER), RUN, "main", "abc")
    assert "No other file is changed." in said
    assert "Nothing else is changed here" not in said
    assert (
        "A package's own requirements move with it: the second table says "
        "how, for 2 of those that moved."
    ) in said
    quiet = refresh.body(refresh.moved(BEFORE, AFTER), RUN, "main", "abc")
    assert "own requirements" not in quiet
    assert "No other file is changed." in quiet


def test_a_resolved_lock_s_table_carries_its_requirements(
    tmp_path, monkeypatch, capsys
):
    a_checkout(tmp_path, monkeypatch, lock=TAKING_BEFORE)
    state = wired(monkeypatch, lock=TAKING_AFTER)

    assert resolve(state) == refresh.RESOLVED

    said = capsys.readouterr().out
    assert "2 of them with their own requirements changed." in said
    assert "| narwhals | extra dask: dask[dataframe] (>=2024.8)" in said


# ----------------------------- as the real locks write it: December's four, and a list of tables

REFRESHED = REPOSITORY_ROOT / "dq" / "tests" / "fixtures" / "refresh"


def read(where):
    return (REFRESHED / where).read_text()


def test_december_s_refresh_reads_as_its_pull_request_said():
    """The four packages whose own requirements the refresh of December
    2026 moved, as the lock wrote them before and after it, kept under
    ``fixtures/refresh``: the six lines the pull request's table listed."""
    found = refresh.moved(
        read("december/before/poetry.lock"), read("december/after/poetry.lock")
    )
    assert [name for name, _, _ in found["moved"]] == [
        "boto3",
        "narwhals",
        "opentelemetry-sdk",
        "opentelemetry-semantic-conventions",
    ]
    assert found["requirements"] == [
        ("boto3", ("botocore: >=1.44.13,<1.45.0 → >=1.44.17,<1.45.0",)),
        (
            "narwhals",
            (
                "extra dask: dask[dataframe] (>=2024.8) → dask[dataframe] "
                "(>=2024.8), narwhals-dask (>=0.1.0)",
            ),
        ),
        (
            "opentelemetry-sdk",
            (
                "opentelemetry-api: 1.45.2 → 1.45.3",
                "opentelemetry-semantic-conventions: 0.66b2 → 0.66b3",
                "extra file-configuration: opentelemetry-configuration "
                "(==0.66b2) → opentelemetry-configuration (==0.66b3)",
            ),
        ),
        ("opentelemetry-semantic-conventions", ("opentelemetry-api: 1.45.2 → 1.45.3",)),
    ]
    assert refresh.summary(found) == (
        "4 packages moved, 0 packages added, 0 packages removed. "
        "4 of them with their own requirements changed."
    )


#: great-expectations as the lock writes it: what it requires of numpy, and
#: of pandas, each a list of two tables, one for each Python. Moved: the
#: same block at the next version.
GREAT_EXPECTATIONS = read("great-expectations/poetry.lock")
MOVED = GREAT_EXPECTATIONS.replace('version = "1.25.0"', 'version = "1.26.0"')
NUMPY_S_TABLE = '{version = ">=1.26.0", markers = "python_version == \\"3.12\\""}'
PANDAS_S = '{version = ">=2.2.3", markers = "python_version >= \\"3.13\\""}'


def test_a_requirement_written_as_a_list_of_tables_is_spelled_and_compared():
    """The lock writes two requirements as a list of tables, both of
    great-expectations's. Moved with such a list unchanged, the package is
    not named; with one table of it changed, the line spells each table.
    The first reading of this account joined the list as if it were one of
    strings and raised: the resolving job would have gone red, and no
    refresh would have opened that month."""
    assert GREAT_EXPECTATIONS.count(NUMPY_S_TABLE) == 1, "as the lock spells it"
    assert refresh.moved(GREAT_EXPECTATIONS, MOVED)["requirements"] == []
    raised = MOVED.replace(NUMPY_S_TABLE, NUMPY_S_TABLE.replace(">=1.26.0", ">=1.27.0"))
    assert raised != MOVED, "the floor was raised"
    found = refresh.moved(GREAT_EXPECTATIONS, raised)
    assert found["moved"] == [("great-expectations", {"1.25.0"}, {"1.26.0"})]
    assert found["requirements"] == [
        (
            "great-expectations",
            (
                'numpy: (>=1.26.0 ; python_version == "3.12"), (>=2.1.0 ; '
                'python_version >= "3.13") → (>=1.27.0 ; python_version == "3.12"), '
                '(>=2.1.0 ; python_version >= "3.13")',
            ),
        )
    ]


def test_a_list_is_read_in_no_order():
    """What an extra brings, the extras a table asks, a requirement's
    tables: a list has no order to change, and a change of order is no
    change."""
    # A requirement's tables: pandas's two, in the other order.
    first = '{version = ">=1.3.0", markers = "python_version >= \\"3.10\\""}'
    whole = first + ",\n    " + PANDAS_S
    assert whole in MOVED, "as the lock writes them"
    tables_swapped = MOVED.replace(whole, PANDAS_S + ",\n    " + first)
    assert tables_swapped != MOVED, "the tables were swapped"
    assert refresh.moved(GREAT_EXPECTATIONS, tables_swapped)["requirements"] == []

    # What an extra brings.
    an_extra = '[[package]]\nname = "narwhals"\nversion = "VERSION"\n[package.extras]\n'
    extras_reversed = refresh.moved(
        an_extra.replace("VERSION", "2.29.0") + 'dask = ["b (>=2)", "a (>=1)"]\n',
        an_extra.replace("VERSION", "2.30.0") + 'dask = ["a (>=1)", "b (>=2)"]\n',
    )
    assert extras_reversed["moved"] == [("narwhals", {"2.29.0"}, {"2.30.0"})]
    assert extras_reversed["requirements"] == []

    # The extras a table asks.
    def asked(extras, version):
        return (
            (
                '[[package]]\nname = "p"\nversion = "VERSION"\n[package.dependencies]\n'
                'x = {version = ">=2", extras = [EXTRAS], optional = true, '
                "markers = \"python_version >= '3.8'\"}\n"
            )
            .replace("VERSION", version)
            .replace("EXTRAS", extras)
        )

    found = refresh.moved(asked('"b", "a"', "1.0"), asked('"a", "b"', "1.1"))
    assert found["moved"] == [("p", {"1.0"}, {"1.1"})]
    assert found["requirements"] == []


def test_a_name_is_read_as_the_indexes_spell_it():
    """``SQLAlchemy`` and ``sqlalchemy`` name one requirement. Respelled
    alone, it draws no line; where its range moved too, the line is
    spelled as the lock spells it after."""
    spelled = 'SQLAlchemy = ">=2.0"\n'
    lock = BEFORE.replace(
        'name = "boto3"\nversion = "1.44.12"\n',
        'name = "boto3"\nversion = "1.44.12"\n[package.dependencies]\n' + spelled,
    )
    respelled = AFTER.replace(
        'name = "boto3"\nversion = "1.44.13"\n',
        'name = "boto3"\nversion = "1.44.13"\n[package.dependencies]\nsqlalchemy = ">=2.0"\n',
    )
    assert refresh.moved(lock, respelled)["requirements"] == []
    moved_too = respelled.replace('sqlalchemy = ">=2.0"', 'sqlalchemy = ">=2.1"')
    assert refresh.moved(lock, moved_too)["requirements"] == [
        ("boto3", ("sqlalchemy: >=2.0 → >=2.1",))
    ]
    gone = AFTER
    assert refresh.moved(lock, gone)["requirements"] == [
        ("boto3", ("SQLAlchemy: >=2.0 → —",))
    ]


def test_a_version_and_a_marker_are_compared_as_they_are_spelled():
    """A line is what the lock spells, not what it means. A range written
    ``>=2.0`` and then ``>=2.0.0``, and a marker's clauses in another
    order, each draw a line, truthful as spelled -- a decision, held here,
    and said in the spec."""
    was = (
        '[[package]]\nname = "boto3"\nversion = "1.44.12"\n[package.dependencies]\n'
        'x = {version = "V1", markers = "M1"}\n'
    )
    is_now = was.replace("1.44.12", "1.44.13")
    the_markers = (
        "python_version >= '3.12' and sys_platform == 'linux'",
        "sys_platform == 'linux' and python_version >= '3.12'",
    )
    version_respelled = refresh.moved(
        was.replace("V1", ">=2.0").replace("M1", the_markers[0]),
        is_now.replace("V1", ">=2.0.0").replace("M1", the_markers[0]),
    )
    marker_respelled = refresh.moved(
        was.replace("V1", ">=2.0").replace("M1", the_markers[0]),
        is_now.replace("V1", ">=2.0").replace("M1", the_markers[1]),
    )
    for found, line in (
        (
            version_respelled,
            f"x: >=2.0 ; {the_markers[0]} → >=2.0.0 ; {the_markers[0]}",
        ),
        (marker_respelled, f"x: >=2.0 ; {the_markers[0]} → >=2.0 ; {the_markers[1]}"),
    ):
        assert found["requirements"] == [("boto3", (line,))]


def test_what_a_table_says_is_compared():
    """A table's version, its extras, its being optional and its markers:
    each alone changed is a line."""
    was = (
        '[[package]]\nname = "boto3"\nversion = "1.44.12"\n[package.dependencies]\n'
        'x = {version = ">=1", extras = ["a"], optional = OPT, '
        "markers = \"python_version >= '3.12'\"}\n"
    )
    is_now = was.replace("1.44.12", "1.44.13")
    assert refresh.moved(was.replace("OPT", "false"), is_now.replace("OPT", "true"))[
        "requirements"
    ] == [
        (
            "boto3",
            (
                "x: >=1 [a] ; python_version >= '3.12' → "
                ">=1 [a], optional ; python_version >= '3.12'",
            ),
        )
    ]
    with_two = is_now.replace('extras = ["a"]', 'extras = ["a", "b"]')
    assert refresh.moved(was.replace("OPT", "true"), with_two.replace("OPT", "true"))[
        "requirements"
    ] == [
        (
            "boto3",
            (
                "x: >=1 [a], optional ; python_version >= '3.12' → "
                ">=1 [a, b], optional ; python_version >= '3.12'",
            ),
        )
    ]


def test_the_pythons_a_moved_package_asks_for_are_in_the_account():
    """A package that moves may ask for other Pythons: said in the same
    table of the account, first of its lines, for it is the lane's own."""
    asks = BEFORE.replace(
        'name = "boto3"\nversion = "1.44.12"\n',
        'name = "boto3"\nversion = "1.44.12"\npython-versions = ">=3.9,<3.14"\n',
    )
    narrowed = AFTER.replace(
        'name = "boto3"\nversion = "1.44.13"\n',
        'name = "boto3"\nversion = "1.44.13"\npython-versions = ">=3.10,<3.14"\n',
    )
    assert refresh.moved(asks, narrowed)["requirements"] == [
        ("boto3", ("python-versions: >=3.9,<3.14 → >=3.10,<3.14",))
    ]
    stood = AFTER.replace(
        'name = "boto3"\nversion = "1.44.13"\n',
        'name = "boto3"\nversion = "1.44.13"\npython-versions = ">=3.9,<3.14"\n',
    )
    assert refresh.moved(asks, stood)["requirements"] == []

    def asking(pythons, version, requires):
        return (
            f'[[package]]\nname = "boto3"\nversion = "{version}"\n'
            f'python-versions = "{pythons}"\n[package.dependencies]\nx = "{requires}"\n'
            '[[package]]\nname = "filelock"\nversion = "4.3.1"\n'
        )

    assert refresh.moved(
        asking(">=3.9,<3.14", "1.44.12", ">=1"),
        asking(">=3.10,<3.14", "1.44.13", ">=2"),
    )["requirements"] == [
        ("boto3", ("python-versions: >=3.9,<3.14 → >=3.10,<3.14", "x: >=1 → >=2"))
    ]


def test_a_package_whose_versions_stood_is_neither_moved_nor_asked():
    """Its block changed -- what it requires, under the same version --
    and its versions did not: the table speaks of what moved, and this
    package did not."""
    stood = BEFORE.replace(
        'name = "boto3"\nversion = "1.44.12"\n',
        'name = "boto3"\nversion = "1.44.12"\n[package.dependencies]\nx = ">=1"\n',
    )
    changed = stood.replace('x = ">=1"', 'x = ">=2"')
    found = refresh.moved(stood, changed)
    assert found["moved"] == [] and found["requirements"] == []
    assert (
        refresh.summary(found)
        == "0 packages moved, 0 packages added, 0 packages removed."
    )


def test_the_highest_version_is_the_standard_s_highest():
    """Where the packaging library is installed, a version is ordered as
    the standard reads it: 2.10.0 over 2.9.0, a release over its
    pre-release, an epoch over a greater number, a local version over the
    plain one."""
    if refresh.Version is None:
        pytest.skip("the packaging library, which orders a version by the standard")
    assert refresh.order("2.10.0") > refresh.order("2.9.0")
    assert refresh.newest({"2.2.0": "release", "2.2.0b1": "pre-release"}) == "release"
    assert refresh.newest({"1!2.0.58": "epoch", "2.1.9": "greater number"}) == "epoch"
    assert refresh.newest({"2.1.9+local": "local", "2.1.9": "plain"}) == "local"
    assert refresh.spelled({"2.10.0", "2.9.0"}) == "2.9.0, 2.10.0"


def test_without_the_library_a_version_is_ordered_by_the_numbers_in_it(monkeypatch):
    """The job that proposes runs the runner's own Python and installs
    nothing. There the numbers in a version's text order it: 2.10.0 is
    over 2.9.0, but a pre-release reads as over the release of its
    number, and an epoch is not read. Said, for it is a fall the account
    has where it falls."""
    monkeypatch.setattr(refresh, "Version", None)
    assert refresh.order("2.10.0") > refresh.order("2.9.0")
    assert (
        refresh.newest({"2.2.0": "release", "2.2.0b1": "pre-release"}) == "pre-release"
    )
    assert (
        refresh.newest({"1!2.0.58": "epoch", "2.1.9": "greater number"})
        == "greater number"
    )
    assert refresh.spelled({"2.10.0", "2.9.0"}) == "2.9.0, 2.10.0"


# ------------------------------------------- what else a lock may hold, and how it is read


def a_package(version, table):
    """Return a lock of one package at ``version`` requiring ``x`` by ``table``."""
    return (
        f'[[package]]\nname = "p"\nversion = "{version}"\n'
        'python-versions = ">=3.12"\n[package.dependencies]\n'
        f"x = {table}\n"
    )


def test_the_rest_of_a_table_is_compared_and_said():
    """A dependency's table is read by its version, its extras, its being
    optional and its markers -- and by whatever else it holds: another key
    changed drew no line, a silent miss. It is said now, as it stands."""
    was = a_package("1.0", '{version = ">=1", url = "https://h/a"}')
    now = a_package("1.1", '{version = ">=1", url = "https://h/b"}')
    assert refresh.moved(was, now)["requirements"] == [
        ("p", ("x: >=1 url = https://h/a → >=1 url = https://h/b",))
    ]
    stood = a_package("1.1", '{version = ">=1", url = "https://h/a"}')
    assert refresh.moved(was, stood)["requirements"] == []


def test_an_empty_marker_is_no_marker():
    """A table whose marker is written empty and one that has none are one
    meaning. They drew a line that said nothing: ``x: >=1 → >=1``."""
    assert (
        refresh.moved(
            a_package("1.0", '{version = ">=1", markers = ""}'),
            a_package("1.1", '{version = ">=1"}'),
        )["requirements"]
        == []
    )


def test_an_empty_value_is_no_value_in_every_field():
    """An empty list of extras, and an empty string, list or table in the
    rest of a dependency's table, are no value: none draws a line against a
    missing one, where each drew one that said nothing. A value against
    none still does -- and zero and false are values."""
    for empty in (
        '{version = ">=1", extras = []}',
        '{version = ">=1", note = ""}',
        '{version = ">=1", more = {}}',
        '{version = ">=1", more = []}',
    ):
        assert (
            refresh.moved(
                a_package("1.0", empty), a_package("1.1", '{version = ">=1"}')
            )["requirements"]
            == []
        ), empty
    for was, now, line in (
        (
            '{version = ">=1", extras = []}',
            '{version = ">=1", extras = ["a"]}',
            "x: >=1 → >=1 [a]",
        ),
        (
            '{version = ">=1", count = 0}',
            '{version = ">=1", count = 1}',
            "x: >=1 count = 0 → >=1 count = 1",
        ),
        (
            '{version = ">=1", flag = false}',
            '{version = ">=1", flag = true}',
            "x: >=1 flag = False → >=1 flag = True",
        ),
        (
            '{version = ">=1", count = 0}',
            '{version = ">=1"}',
            "x: >=1 count = 0 → >=1",
        ),
        (
            '{version = ">=1"}',
            '{version = ">=1", flag = false}',
            "x: >=1 → >=1 flag = False",
        ),
    ):
        assert refresh.moved(a_package("1.0", was), a_package("1.1", now))[
            "requirements"
        ] == [("p", (line,))], was


def test_an_empty_value_is_no_value_wherever_it_stands():
    """The class was closed in a dependency's table and nowhere else: a
    requirement's own value spelled empty against the requirement gone, an
    empty version against none, and an extra's list written empty against
    the extra gone, each still drew a line that said nothing. The rule is
    asked first of every reading now -- and an empty marker or list of
    extras leaves no mark on a line."""
    gone = '[[package]]\nname = "p"\nversion = "1.1"\npython-versions = ">=3.12"\n'
    for empty in ('""', "[]"):
        assert refresh.moved(a_package("1.0", empty), gone)["requirements"] == [], empty
    assert (
        refresh.moved(
            a_package("1.0", '{version = "", markers = "python_version >= \'3.12\'"}'),
            a_package("1.1", "{markers = \"python_version >= '3.12'\"}"),
        )["requirements"]
        == []
    )
    with_an_extra = (
        '[[package]]\nname = "p"\nversion = "VERSION"\npython-versions = ">=3.12"\n'
        "[package.extras]\nx = []\n"
    )
    assert (
        refresh.moved(with_an_extra.replace("VERSION", "1.0"), gone)["requirements"]
        == []
    )
    assert refresh.spelled_requirement({"version": ">=1", "markers": ""}) == ">=1"
    assert refresh.spelled_requirement({"version": ">=1", "extras": []}) == ">=1"


def test_an_extras_that_is_no_list_of_strings_is_spelled_as_it_stands():
    """A table's ``extras`` that is not a list of strings raised -- since the
    account was first written, and no test had a shape like it: in the
    resolving job it would go red, and no refresh would open. It is spelled
    as it stands, each member with its own spelling; a list holding only
    empties is no value, as any other list of empties is."""
    was = a_package("1.0", '{version = ">=1"}')
    for shape, said in (
        ("[1]", "[1]"),
        ("1", "extras = 1"),
        ('"ab"', "extras = 'ab'"),
    ):
        now = a_package("1.1", f'{{version = ">=1", extras = {shape}}}')
        assert refresh.moved(was, now)["requirements"] == [
            ("p", (f"x: >=1 → >=1 {said}",))
        ], shape
    of_empties = a_package("1.1", '{version = ">=1", extras = [[]]}')
    assert refresh.moved(was, of_empties)["requirements"] == []
    assert refresh.spelled_requirement({"version": ">=1", "extras": [[]]}) == ">=1 [[]]"


def test_what_holds_no_value_is_no_value_all_the_way_down():
    """The rule was asked of a table by its being exactly empty, not by
    whether any of its fields held a value: a table all of whose fields
    were empty, a list holding only empty tables, and the block's own
    Pythons written empty each still drew a line that said nothing. Asked
    all the way down, none does; and ``optional = false`` against a missing
    ``optional`` was always one meaning, and is pinned here."""
    gone = '[[package]]\nname = "p"\nversion = "1.1"\npython-versions = ">=3.12"\n'

    def block(version, table, pythons=">=3.12"):
        pythons = "" if pythons is None else f'python-versions = "{pythons}"\n'
        return (
            f'[[package]]\nname = "p"\nversion = "{version}"\n{pythons}'
            f"[package.dependencies]\nx = {table}\n"
        )

    for said_nothing in ('{version = ""}', "{}", "[{}]", "[{}, {}]"):
        for was, now in ((said_nothing, None), (None, said_nothing)):
            before = block("1.0", said_nothing) if was else gone
            after = block("1.1", said_nothing) if now else gone
            assert refresh.moved(before, after)["requirements"] == [], (was, now)
    assert (
        refresh.moved(
            block("1.0", '{version = "", extras = [], markers = ""}'),
            block("1.1", "{}"),
        )["requirements"]
        == []
    )
    assert refresh.moved(block("1.0", "[{}]"), block("1.1", "[]"))["requirements"] == []
    # The block's own Pythons, written empty, are none.
    assert (
        refresh.moved(
            block("1.0", '"x"', pythons=None), block("1.1", '"x"', pythons="")
        )["requirements"]
        == []
    )
    assert refresh.moved(
        block("1.0", '"x"', pythons=None), block("1.1", '"x"', pythons=">=3.9")
    )["requirements"] == [("p", ("python-versions: — → >=3.9",))]
    # Zero and false are values, a table's and a block's.
    assert refresh.moved(block("1.0", "{version = 0}"), gone)["requirements"] == [
        ("p", ("x: 0 → —",))
    ]
    assert (
        refresh.moved(
            block("1.0", '{version = ">=1", optional = false}'),
            block("1.1", '{version = ">=1"}'),
        )["requirements"]
        == []
    )


def test_an_empty_member_beside_a_real_one_is_no_member():
    """A table's emptiness is asked field by field -- an empty field equals
    a missing one -- and a list's was asked all or nothing: an empty member
    beside a real one stayed in the list's meaning, and drew a line that
    said nothing. Dropped now, as an empty field is from a table's; a real
    change beside it still draws, spelled as the lock spells it."""
    for was, now in (
        ('[">=1", ""]', '[">=1"]'),
        ('[">=1"]', '[">=1", ""]'),
        ('[{}, {version = ">=1"}]', '[{version = ">=1"}]'),
        ('{version = ">=1", extras = ["a", ""]}', '{version = ">=1", extras = ["a"]}'),
    ):
        assert (
            refresh.moved(a_package("1.0", was), a_package("1.1", now))["requirements"]
            == []
        ), (was, now)
    assert refresh.moved(a_package("1.0", '[">=1", ""]'), a_package("1.1", '[">=2"]'))[
        "requirements"
    ] == [("p", ("x: >=1,  → >=2",))]


def test_a_version_the_standard_cannot_read_is_ordered_below_the_rest():
    """Where the packaging library is installed, a version it cannot read
    falls back on the numbers in its text, and is ordered below every
    version it can: it had been ordered above them all, and `newest` took
    `1.0-custom` over `2.0`. It raises nowhere."""
    if refresh.Version is None:
        pytest.skip("the packaging library, which reads a version by the standard")
    assert refresh.order("1.0-custom") < refresh.order("0.1")
    assert refresh.newest({"1.0-custom": "custom", "2.0": "two"}) == "two"
    assert refresh.spelled({"1.0-custom", "2.0"}) == "1.0-custom, 2.0"
    twice = '[[package]]\nname = "p"\nversion = "1.0-custom"\n\n[[package]]\nname = "p"\nversion = "2.0"\n'
    assert refresh.moved(twice, twice + '[[package]]\nname = "p"\nversion = "3.0"\n')[
        "moved"
    ] == [("p", {"1.0-custom", "2.0"}, {"1.0-custom", "2.0", "3.0"})]


def test_a_package_s_version_written_twice_is_read_once_the_latter():
    """A lock holds each of a package's versions once. Written twice -- as
    Poetry does not write it -- the latter is the one read, and a test
    says so."""
    twice = (
        '[[package]]\nname = "p"\nversion = "1.0"\n[package.dependencies]\nx = ">=1"\n'
        '\n[[package]]\nname = "p"\nversion = "1.0"\n[package.dependencies]\nx = ">=2"\n'
    )
    assert refresh.blocks(twice)["p"]["1.0"]["dependencies"] == {"x": ">=2"}


# ------------------------------------------------------------- the command `lock`


def test_a_lock_that_moved_is_resolved_and_left_for_the_other_job(
    tmp_path, monkeypatch, capsys
):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)
    assert resolve(state) == refresh.RESOLVED
    assert (tmp_path / "checkout" / "poetry.lock").read_text() == AFTER
    assert [call for call in state.calls if call[0] == "poetry"] == [
        ["poetry", "lock", "--regenerate"],
        ["poetry", "check", "--lock"],
    ]
    assert "| boto3 | 1.44.12 | 1.44.13 |" in capsys.readouterr().out
    assert state.sleeps == []


def test_a_lock_that_did_not_move_says_so_and_checks_nothing(
    tmp_path, monkeypatch, capsys
):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, lock=BEFORE)
    assert resolve(state) == refresh.NOTHING
    assert "nothing moved" in capsys.readouterr().out
    assert of_kind(state, "poetry", "check") == []


def test_poetry_that_fails_is_tried_again_after_a_wait(tmp_path, monkeypatch, capsys):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=2)
    assert resolve(state, attempts=3, wait=7) == refresh.RESOLVED
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [7, 7]
    assert capsys.readouterr().out.count("again in 7 s") == 2


def test_three_tries_twenty_seconds_apart_are_the_default(tmp_path, monkeypatch):
    """What the workflow's step asks for, by asking for nothing."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=2)
    assert (
        refresh.main(["lock"], runner=state.run, sleep=state.sleeps.append)
        == refresh.RESOLVED
    )
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [20, 20]


def test_poetry_that_keeps_failing_is_given_up(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=9)
    assert resolve(state, attempts=3, wait=7) == refresh.FAILED
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [7, 7]
    assert of_kind(state, "poetry", "check") == []


def test_a_resolved_lock_that_does_not_match_the_file_is_refused(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, check=1)
    assert resolve(state) == refresh.FAILED


def test_a_refresh_starts_from_the_lock_that_is_committed(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)
    assert resolve(state) == refresh.FAILED
    assert of_kind(state, "poetry") == [], "Poetry was run on a lock nobody committed"


# ---------------------------------------------------------- the command `propose`


def test_a_lock_that_moved_is_committed_pushed_and_put_as_a_pull_request(
    tmp_path, monkeypatch, capsys
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    committed = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    branch = f"refs/heads/{refresh.BRANCH}"
    assert at(origin, branch) == AFTER, "the remote holds the lock that moved"
    assert (
        subprocess.run(
            ["git", "-C", str(origin), "rev-parse", f"{branch}^"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        == committed
    ), "on top of what was checked out"
    who = subprocess.run(
        ["git", "-C", str(origin), "log", "-1", "--format=%an <%ae>|%s|%b", branch],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split("|")
    assert (
        who[0]
        == "github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>"
    )
    assert who[1] == "chore(deps): the lock, resolved again -- 1 package moved"
    assert who[-1].strip().splitlines()[-1] == (
        "Co-Authored-By: Claude Code <noreply@anthropic.com>"
    )
    assert len(state.pulls) == 1
    created = state.pulls[0]
    assert created[:3] == ["gh", "pr", "create"]
    assert created[created.index("--base") + 1] == "main"
    assert created[created.index("--head") + 1] == refresh.BRANCH
    assert created[created.index("--title") + 1] == who[1]
    description = Path(created[created.index("--body-file") + 1]).read_text()
    assert "| boto3 | 1.44.12 | 1.44.13 |" in description
    assert f"[the run]({RUN})" in description and f"(`{committed}`)" in description
    assert "*Approve workflows to run*" in description
    assert "opened a pull request on chore/lock-refresh" in capsys.readouterr().out


def test_only_the_lock_is_committed(tmp_path, monkeypatch):
    """Whatever else lies in the checkout, the pull request carries the lock
    and nothing else."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    (root / "notes.txt").write_text("left in the job's checkout\n")
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    tree = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "ls-tree",
            "--name-only",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    assert tree == ["poetry.lock", "pyproject.toml"]
    changed = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "diff",
            "--name-only",
            f"refs/heads/main",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    assert changed == ["poetry.lock"]


def test_a_resolved_lock_from_another_path_is_put_where_the_commit_reads_it(
    tmp_path, monkeypatch
):
    """The artifact is fetched into a directory of its own; what is
    committed is the file in it."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "resolved").mkdir()
    (root / "resolved" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state, resolved="resolved/poetry.lock") == refresh.RESOLVED

    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    assert (root / "poetry.lock").read_text() == AFTER


def test_a_resolved_lock_that_is_not_there_refuses_before_anything_is_done(
    tmp_path, monkeypatch
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert propose(state, resolved="nowhere/poetry.lock") == refresh.FAILED

    assert state.calls == [], "nothing was asked of git or gh"
    assert at(origin, "refs/heads/main") == BEFORE
    assert (root / "poetry.lock").read_text() == BEFORE


def test_a_pull_request_already_open_is_brought_up_to_date_not_duplicated(
    tmp_path, monkeypatch, capsys
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, open_prs=1)

    assert propose(state) == refresh.RESOLVED

    assert [call[:3] for call in state.pulls] == [["gh", "pr", "edit"]]
    assert state.pulls[0][3] == refresh.BRANCH
    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    assert "updated the open pull request" in capsys.readouterr().out


def test_last_month_s_branch_is_replaced(tmp_path, monkeypatch):
    root, origin = a_checkout(tmp_path, monkeypatch)
    old = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    (root / "poetry.lock").write_text(
        BEFORE + '\n[[package]]\nname = "old"\nversion = "9"\n'
    )
    subprocess.run(
        ["git", "-C", str(root), "checkout", "-q", "-b", refresh.BRANCH], check=True
    )
    subprocess.run(["git", "-C", str(root), "commit", "-qam", "last month"], check=True)
    subprocess.run(
        ["git", "-C", str(root), "push", "-q", "origin", refresh.BRANCH], check=True
    )
    subprocess.run(["git", "-C", str(root), "checkout", "-q", "main"], check=True)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, open_prs=1)

    assert propose(state) == refresh.RESOLVED

    assert of_kind(state, "git", "push") == [
        ["git", "push", "--force", "origin", refresh.BRANCH]
    ]
    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    parents = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "log",
            "-1",
            "--format=%P",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert parents == old, "on what was checked out, not on last month's commit"


def test_a_lock_that_did_not_move_proposes_nothing(tmp_path, monkeypatch, capsys):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert propose(state) == refresh.NOTHING

    assert [call for call in state.calls if call[0] == "gh"] == []
    assert of_kind(state, "git", "checkout", "-B") == []
    assert "nothing to propose" in capsys.readouterr().out


def test_a_push_that_is_refused_stops_before_any_pull_request_is_opened(
    tmp_path, monkeypatch, capsys
):
    """Nothing is asked of ``gh`` once the remote has refused the branch: a
    pull request cannot point at what is not there."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, push_refused=True)

    assert propose(state) == refresh.FAILED

    assert [call for call in state.calls if call[0] == "gh"] == []
    assert (
        subprocess.run(
            ["git", "-C", str(origin), "rev-parse", "refs/heads/chore/lock-refresh"],
            capture_output=True,
            text=True,
        ).returncode
        != 0
    ), "the remote holds no such branch"


def test_propose_runs_nothing_but_git_and_gh(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    assert {call[0] for call in state.calls} <= {"git", "gh"}


# ------------------------------------------------------------- the command `owed`

#: The second chance of December 2026, at its time.
THE_SECOND_CHANCE = datetime(2026, 12, 3, 6, 47, tzinfo=timezone.utc)

#: What `gh run list` answers for a month whose refresh has run.
THE_MONTH_S_RUN = [
    {
        "databaseId": 46700000001,
        "event": "schedule",
        "createdAt": "2026-12-01T06:47:31Z",
    }
]

#: The one question the command puts, as it puts it.
ASKED = [
    "gh",
    "run",
    "list",
    "--workflow",
    "lock-refresh.yml",
    "--branch",
    "main",
    "--status",
    "success",
    "--created",
    ">=2026-12-01",
    "--limit",
    "1",
    "--json",
    "databaseId,event,createdAt",
]


def owed(state, now=THE_SECOND_CHANCE, branch="main"):
    return refresh.owed(runner=state.run, now=now, branch=branch)


def asked(state):
    """Return what was put to ``gh run list``."""
    return of_kind(state, "gh", "run", "list")


def test_a_month_in_which_no_run_has_succeeded_still_owes_its_refresh(
    tmp_path, monkeypatch, capsys
):
    """December 2026: the scheduled run of the first never came, so on the
    third there is nothing to hold the second chance back."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert owed(state) == refresh.RESOLVED

    assert asked(state) == [ASKED], "one question, of successes of the month"
    said = capsys.readouterr()
    assert (
        "No run of lock-refresh.yml has succeeded on main since 2026-12-01: "
        "this month's refresh is still owed."
    ) == said.out.strip()
    assert said.err == ""
    assert {call[0] for call in state.calls} == {"gh"}, "it asks, and does nothing else"


def test_a_month_in_which_a_run_has_succeeded_is_not_owed_again(
    tmp_path, monkeypatch, capsys
):
    """Whether that run opened a pull request, brought one up to date, or
    found that nothing moved, the month has had its refresh: a second run
    would open a second pull request, or turn over one waiting."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, runs=THE_MONTH_S_RUN)

    assert owed(state) == refresh.NOTHING

    assert asked(state) == [ASKED], "the same question: the answer is what differs"
    said = capsys.readouterr()
    assert (
        "A run of lock-refresh.yml has succeeded on main since 2026-12-01: "
        "run 46700000001, a schedule created at 2026-12-01T06:47:31Z. "
        "This month's refresh is not owed again."
    ) == said.out.strip()
    assert said.err == ""


@pytest.mark.parametrize(
    ("now", "since"),
    [
        (datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc), "2026-12-01"),
        (datetime(2026, 12, 3, 6, 47, 0, tzinfo=timezone.utc), "2026-12-01"),
        (datetime(2026, 12, 31, 23, 59, 59, tzinfo=timezone.utc), "2026-12-01"),
        (datetime(2026, 11, 30, 23, 59, 59, tzinfo=timezone.utc), "2026-11-01"),
        (datetime(2027, 1, 1, 0, 0, 0, tzinfo=timezone.utc), "2027-01-01"),
        (datetime(2028, 2, 29, 12, 0, 0, tzinfo=timezone.utc), "2028-02-01"),
    ],
)
def test_the_month_is_counted_from_its_first_day(tmp_path, monkeypatch, now, since):
    """The first second of a month is in it and the last second before is
    not; the first of a year and a leap day's month are months like any."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert owed(state, now=now) == refresh.RESOLVED

    question = asked(state)[0]
    assert question[question.index("--created") + 1] == f">={since}"


def test_the_clock_it_reads_by_default_is_utc(tmp_path, monkeypatch):
    """The month is the scheduler's, which goes by UTC, and not whatever
    the machine's zone says. The clock is not patched
    (``test_test_isolation.py``): the question is read against the clock
    on either side of it."""
    assert refresh.now_by_utc().tzinfo == timezone.utc
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)
    before = datetime.now(timezone.utc)

    assert owed(state, now=None) == refresh.RESOLVED

    after = datetime.now(timezone.utc)
    question = asked(state)[0]
    assert question[question.index("--created") + 1] in {
        f">={moment.replace(day=1):%Y-%m-%d}" for moment in (before, after)
    }


def test_it_asks_of_the_branch_the_run_is_on(tmp_path, monkeypatch):
    """A scheduled run is on the default branch, whatever it is called: the
    workflow hands its name over."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert owed(state, branch="trunk") == refresh.RESOLVED

    question = asked(state)[0]
    assert question[question.index("--branch") + 1] == "trunk"
    assert question[question.index("--workflow") + 1] == "lock-refresh.yml"


def test_an_api_that_refuses_cannot_tell_and_fails_the_run(
    tmp_path, monkeypatch, capsys
):
    """A refusal is not a month in which nothing ran. It is said, and the
    command fails: the run is red, where a quiet month is not seen."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(
        monkeypatch,
        runs=SimpleNamespace(returncode=1, stdout="", stderr="HTTP 502: Bad Gateway"),
    )

    assert owed(state) == refresh.FAILED

    said = capsys.readouterr()
    assert said.out == "", "nothing is said of what could not be told"
    assert (
        "cannot tell whether a run of lock-refresh.yml has succeeded on main "
        "since 2026-12-01: gh run list failed (exit 1) HTTP 502: Bad Gateway"
    ) == said.err.strip()


@pytest.mark.parametrize(
    "answered",
    [
        '{"total_count": 0}',
        "null",
        "",
        "[] and more",
        '["46700000001"]',
    ],
)
def test_an_answer_that_is_no_list_of_runs_cannot_be_told(
    tmp_path, monkeypatch, capsys, answered
):
    """The API answered, and what it answered cannot be read as runs: a
    count, nothing, text cut short, or a list of what are not runs."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(
        monkeypatch, runs=SimpleNamespace(returncode=0, stdout=answered, stderr="")
    )

    assert owed(state) == refresh.FAILED

    said = capsys.readouterr()
    assert said.out == ""
    assert (
        "cannot tell whether a run of lock-refresh.yml has succeeded on main "
        "since 2026-12-01: gh run list answered what is not a list of runs"
    ) == said.err.strip()


def test_the_answer_is_asked_for_where_it_can_be_read(tmp_path, monkeypatch):
    """A command whose output is not captured prints it and holds nothing.
    The question is put for its answer to be read, not shown -- one mutant
    survived every other test by never taking hold of it."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)
    captured = []
    standing = state.run

    def recording(argv, capture=False):
        if argv[:3] == ["gh", "run", "list"]:
            captured.append(capture)
        return standing(argv, capture=capture)

    assert refresh.owed(runner=recording, now=THE_SECOND_CHANCE) == refresh.RESOLVED

    assert captured == [True]


def test_it_asks_for_the_workflow_it_serves():
    assert refresh.WORKFLOW == WORKFLOW.name


# ---------------------------------------------------------------- the command


def test_the_command_line_as_the_workflow_writes_it(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=1)
    assert (
        refresh.main(
            ["lock", "--attempts", "2", "--wait", "5"],
            runner=state.run,
            sleep=state.sleeps.append,
        )
        == refresh.RESOLVED
    )
    assert state.sleeps == [5]
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    assert (
        refresh.main(["propose", "--run", RUN, "--branch", "by-hand"], runner=state.run)
        == refresh.RESOLVED
    )
    assert state.pulls[0][state.pulls[0].index("--head") + 1] == "by-hand"


def test_no_command_is_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        refresh.main([])
    assert stopped.value.code == 2
    assert "usage: refresh_lock.py" in capsys.readouterr().err


def test_no_lock_here_is_a_usage_error(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert refresh.main(["lock"]) == refresh.USAGE
    assert "no poetry.lock here" in capsys.readouterr().err


def test_the_command_line_as_the_workflow_writes_it_to_ask(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert refresh.main(["owed"], runner=state.run) == refresh.RESOLVED

    assert asked(state) == [ASKED]
    assert (
        refresh.main(["owed", "--branch", "trunk"], runner=state.run)
        == refresh.RESOLVED
    )
    question = asked(state)[1]
    assert question[question.index("--branch") + 1] == "trunk"


# ---------------------------------------------------------------- the workflow


#: The Poetry command, wherever it is written: not `poetry.lock`, a file's name.
POETRY = re.compile(r"\bpoetry\b(?!\.lock)")


def the_workflow():
    """Return the workflow as YAML reads it."""
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def test_it_runs_on_its_own_twice_a_month_and_by_hand():
    """On the first of the month, and again on the third: GitHub delays a
    scheduled run under load, and can drop one. The first of December 2026
    never came."""
    # YAML 1.1 reads the bare key `on` as the boolean True.
    workflow = the_workflow()
    on = workflow.get(True, workflow.get("on"))
    assert on["schedule"] == [{"cron": "47 6 1 * *"}, {"cron": "47 6 3 * *"}]
    assert "workflow_dispatch" in on
    assert list(on) == ["schedule", "workflow_dispatch"], "on nothing else"


def test_one_refresh_at_a_time():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert workflow["concurrency"] == {
        "group": "lock-refresh",
        "cancel-in-progress": False,
    }


def test_the_job_that_resolves_cannot_write_and_the_one_that_writes_cannot_resolve():
    """Resolving runs other people's code, and resolves the newest releases:
    it holds a token that can read. The job that can write runs nothing of
    anyone else's."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert workflow["permissions"] == {}, "nothing by default"
    jobs = workflow["jobs"]
    assert jobs["resolve"]["permissions"] == {"contents": "read"}
    assert jobs["propose"]["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
    }
    assert jobs["propose"]["needs"] == "resolve"

    def words(job, key):
        return "\n".join(step.get(key, "") for step in jobs[job]["steps"])

    proposing = words("propose", "uses") + words("propose", "run")
    for word in ("pip install", "setup-python", "check_core_install"):
        assert word not in proposing, word
    # The Poetry command, not the file it writes: `poetry.lock` is a name here.
    assert not POETRY.search(proposing), "the job that can write runs Poetry"
    resolving = words("resolve", "run")
    for word in ("git push", "gh ", "GH_TOKEN"):
        assert word not in resolving, word
    assert POETRY.search(resolving), "the job that resolves runs Poetry"
    assert any(
        "setup-python" in step.get("uses", "") for step in jobs["resolve"]["steps"]
    )
    assert "scripts/refresh_lock.py lock" in words("resolve", "run")
    assert "scripts/refresh_lock.py propose" in words("propose", "run")


def test_the_lock_travels_between_the_jobs_as_an_artifact():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    kept = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if "upload-artifact" in step.get("uses", "")
    )
    fetched = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "download-artifact" in step.get("uses", "")
    )
    assert kept["if"] == "steps.lock.outputs.moved == 'yes'"
    assert kept["with"]["name"] == fetched["with"]["name"] == "lock"
    assert kept["with"]["path"] == "poetry.lock"
    assert kept["with"]["retention-days"] == 1
    assert workflow["jobs"]["propose"]["if"] == "needs.resolve.outputs.moved == 'yes'"


def test_the_lock_is_fetched_into_a_directory_the_checkout_does_not_have():
    """`actions/download-artifact` cannot write onto a file the checkout
    already holds: the workflow's first run failed on that, twice. The lock
    is fetched into a directory of its own, and the script is told the file
    there -- the same directory, named once by the download and once by
    the command that reads it."""
    workflow = the_workflow()
    fetched = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "download-artifact" in step.get("uses", "")
    )
    where = fetched["with"]["path"]
    assert where.endswith("/") and where != "./", "a directory, not a file"
    assert where.rstrip("/") not in ("", "."), "one of its own"
    committed = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "refresh_lock.py propose" in step.get("run", "")
    )
    said = committed["run"].split("--lock", 1)[1].split()[0]
    assert said == f"{where}poetry.lock", (where, said)


def test_the_write_token_is_kept_only_where_it_is_used():
    """The checkout of the job that pushes keeps its credentials: the push
    uses them. The job that resolves leaves none behind."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    checkouts = {
        job: next(
            step
            for step in steps["steps"]
            if "actions/checkout" in step.get("uses", "")
        )
        for job, steps in workflow["jobs"].items()
    }
    assert checkouts["resolve"]["with"] == {"persist-credentials": False}
    assert checkouts["owed"]["with"] == {
        "persist-credentials": False
    }, "the job that asks leaves none behind either"
    assert "persist-credentials" not in checkouts["propose"].get("with", {})
    token = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if step.get("env", {}).get("GH_TOKEN")
    )
    assert token["env"]["GH_TOKEN"] == "${{ github.token }}"
    assert "github.token" not in yaml.safe_dump(workflow["jobs"]["resolve"])


def test_the_job_that_asks_may_read_and_nothing_else():
    """The question is put with the run's own token, which asks to read the
    repository's contents, for the script, and actions, for the runs. It
    writes nothing, and runs nothing of anyone else's."""
    workflow = the_workflow()
    job = workflow["jobs"]["owed"]
    assert job["permissions"] == {"contents": "read", "actions": "read"}
    assert job["outputs"] == {"owed": "${{ steps.ask.outputs.owed }}"}
    asking = next(step for step in job["steps"] if step.get("env", {}).get("GH_TOKEN"))
    assert asking["env"]["GH_TOKEN"] == "${{ github.token }}"
    assert (
        asking["env"]["STARTED"] == "${{ github.event_name }}"
    ), "the step is told how the run was started by the run, not by the workflow"
    words = "\n".join(
        step.get("uses", "") + step.get("run", "") for step in job["steps"]
    )
    assert "scripts/refresh_lock.py owed" in words
    assert not POETRY.search(words), "the job that asks runs Poetry"
    for word in ("git push", "pr create", "pr edit", "pip install"):
        assert word not in words, word


def test_nothing_is_resolved_before_the_month_is_known_to_be_owed():
    workflow = the_workflow()
    jobs = workflow["jobs"]
    assert jobs["resolve"]["needs"] == "owed"
    assert jobs["resolve"]["if"] == "needs.owed.outputs.owed == 'yes'"
    assert jobs["propose"]["needs"] == "resolve"


def test_every_job_ends_and_none_waits_for_the_month():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    for job in ("owed", "resolve", "propose"):
        assert workflow["jobs"][job]["timeout-minutes"], job
    assert workflow["jobs"]["owed"]["timeout-minutes"] <= 5
    assert workflow["jobs"]["resolve"]["timeout-minutes"] <= 30


#: The question as the asking step puts it.
THE_QUESTION = 'python3 scripts/refresh_lock.py owed --branch "$GITHUB_REF_NAME"'


def asking(tmp_path, monkeypatch, started, stood_in):
    """Run the asking step's own script as the workflow holds it, on the
    branch ``main``, with the question stood in for by ``stood_in``; return
    how it ended and what it wrote to the step's output and its summary."""
    step = next(
        step
        for step in the_workflow()["jobs"]["owed"]["steps"]
        if step.get("id") == "ask"
    )
    stood = step["run"].replace(THE_QUESTION, stood_in)
    assert stood != step["run"], "the step no longer puts the question that way"
    kept, said = tmp_path / "output", tmp_path / "summary"
    monkeypatch.setenv("STARTED", started)
    monkeypatch.setenv("GITHUB_REF_NAME", "main")
    monkeypatch.setenv("GITHUB_OUTPUT", str(kept))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(said))

    def wrote(path):
        # A file the step had nothing to write is not written at all.
        return path.read_text() if path.exists() else ""

    done = subprocess.run(["bash", "-e", "-c", stood], capture_output=True, text=True)
    return done, wrote(kept), wrote(said)


@pytest.mark.parametrize(
    ("code", "ends", "output", "summary"),
    [
        (0, 0, "owed=yes\n", ""),
        (3, 0, "", "This month's refresh has run already: nothing to do.\n"),
        (1, 1, "", ""),
        (2, 2, "", ""),
    ],
)
def test_the_asking_step_answers_each_exit_code_of_the_script(
    tmp_path, monkeypatch, code, ends, output, summary
):
    """A scheduled run, with the script stood in for by one exit code at a
    time: the month is still owed; it is not; and the two ways the answer
    cannot be read, which end the step -- and the run -- red."""
    done, kept, said = asking(tmp_path, monkeypatch, "schedule", f"(exit {code})")
    assert done.returncode == ends, done.stderr
    assert kept == output
    assert said == summary


def test_a_run_started_by_hand_is_owed_without_being_asked(tmp_path, monkeypatch):
    """Whoever starts a run by hand means it: the script is not run, and
    nothing is written but the answer."""
    done, kept, said = asking(
        tmp_path,
        monkeypatch,
        "workflow_dispatch",
        'echo "asked" >> "$GITHUB_OUTPUT"; exit 99',
    )
    assert done.returncode == 0, done.stderr
    assert kept == "owed=yes\n", "the script was asked"
    assert said == ""


def test_the_exit_codes_the_asking_step_reads_are_the_script_s():
    """The step maps 0 to "owed" and 3 to "the month's refresh has run
    already". These are the script's, read from the script."""
    step = next(
        step
        for step in the_workflow()["jobs"]["owed"]["steps"]
        if step.get("id") == "ask"
    )
    script = step["run"]
    assert refresh.RESOLVED == 0 and '0) echo "owed=yes"' in script
    assert refresh.NOTHING == 3
    assert "3) echo \"This month's refresh has run already" in script


@pytest.mark.parametrize(
    ("code", "ends", "output", "summary"),
    [
        (0, 0, "moved=yes\n", ""),
        (3, 0, "", "The lock is current: nothing to put to the repository.\n"),
        (1, 1, "", ""),
        (2, 2, "", ""),
    ],
)
def test_the_resolving_step_answers_each_exit_code_of_the_script(
    tmp_path, monkeypatch, code, ends, output, summary
):
    """The step's own script, run as the workflow holds it, with the script
    stood in for by one exit code at a time: the lock moved, it did not,
    and the two ways resolving fails."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    step = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if step.get("id") == "lock"
    )
    # From a subshell: `exit` there would end the step's own shell.
    stood = step["run"].replace("python scripts/refresh_lock.py lock", f"(exit {code})")
    assert stood != step["run"], "the step no longer runs the script's `lock`"
    kept, said = tmp_path / "output", tmp_path / "summary"
    monkeypatch.setenv("GITHUB_OUTPUT", str(kept))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(said))
    done = subprocess.run(["bash", "-e", "-c", stood], capture_output=True, text=True)
    assert done.returncode == ends, done.stderr

    # A file the step had nothing to write is not written at all.
    def said_by(path):
        return path.read_text() if path.exists() else ""

    assert said_by(kept) == output
    assert said_by(said) == summary


def test_the_exit_codes_the_step_reads_are_the_script_s():
    """The workflow's step maps 0 to "moved" and 3 to "nothing moved". These
    are the script's, read from the script."""
    workflow = the_workflow()
    script = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if step.get("id") == "lock"
    )["run"]
    assert refresh.RESOLVED == 0 and '0) echo "moved=yes"' in script
    assert refresh.NOTHING == 3 and '3) echo "The lock is current' in script
