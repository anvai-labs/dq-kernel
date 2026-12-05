# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The gate that holds a change to ``poetry.lock`` to the branch's.

A lane is green on whatever lock it is handed, and ``poetry check --lock``
compares pyproject's hash alone. On 2026-12-02 three pull requests each
dropped the lock's ``sqlalchemy 2.1.9`` -- the release Python 3.13 is
given -- widened the survivor's markers, and every lane was green
(SPEC-009). So the public lane's lint job reads the lock against the
branch's, Python by Python: no version may be lost, nor a package gone
while something requires it, that the change did not ask for.

These tests hold the reading to what it is for: on locks written for each
rule; on an excerpt of the repository's own lock and of what Dependabot
made of it, kept under ``fixtures/dependabot`` as the two were written; on
the repository's lock as it stands; and on the step as the workflow holds
it, run in a real repository.
"""

import importlib.util
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPOSITORY_ROOT / "scripts" / "check_lock.py"
LANE = REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml"
DEPENDABOT = REPOSITORY_ROOT / "dq" / "tests" / "fixtures" / "dependabot"

#: How pyproject.toml constrains the packages of the locks written below.
PYPROJECT = """\
[tool.poetry.dependencies]
python = ">=3.12,<3.14"
a = ">=1"
b = ">=1"
sqlalchemy = { version = ">=2.0,<2.2", optional = true }

[tool.poetry.extras]
sqlalchemy = ["sqlalchemy"]
"""

SQLALCHEMY = 'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n'

#: The branch's lock, unmarked: ``a`` requires sqlalchemy, which requires
#: greenlet, and sqlalchemy is locked twice -- for every Python.
THE_BASE = (
    ("a", "1.0", {"sqlalchemy": ">=2.0"}),
    ("b", "1.0"),
    ("greenlet", "3.5.6"),
    ("sqlalchemy", "2.0.58", {"greenlet": ">=1"}),
    ("sqlalchemy", "2.1.9", {"greenlet": ">=1"}),
)

#: The same, marked as this repository's lock marks it: 2.0.58 for Python
#: 3.12, where DQX pins below 2.1, and 2.1.9 for 3.13.
FOR_312 = 'python_version == "3.12" and (extra == "dqx" or extra == "sqlalchemy")'
FOR_313 = 'python_version == "3.13" and extra == "sqlalchemy"'
AS_WRITTEN = (
    ("a", "1.0", {"sqlalchemy": ">=2.0"}),
    ("b", "1.0"),
    ("greenlet", "3.5.6"),
    (
        "sqlalchemy",
        "2.0.58",
        {"greenlet": ">=1"},
        None,
        {"main": FOR_312, "dev": 'python_version == "3.12"'},
    ),
    (
        "sqlalchemy",
        "2.1.9",
        {"greenlet": ">=1"},
        None,
        {"main": FOR_313, "dev": 'python_version == "3.13"'},
    ),
)

#: What Dependabot made of it: the 2.1.9 block deleted, and the
#: survivor's markers widened to serve 3.13 too -- as its lock #101
#: spells them, with no ``dev`` key.
WIDENED = f"{FOR_313} or {FOR_312}"
DEPENDABOT_S = AS_WRITTEN[:3] + (
    (
        "sqlalchemy",
        "2.0.58",
        {"greenlet": ">=1"},
        None,
        {"main": WIDENED},
        None,
        ["main", "dev"],
    ),
)

#: What the gate says of it: of the whole change, and of the block deleted
#: alone -- which leaves Python 3.13 with nothing, the survivor being still
#: marked for 3.12.
THE_FINDING = ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58 left")
BARE_DELETION = ("sqlalchemy", "2.1.9 is gone for Python 3.13, and nothing left")


def load():
    spec = importlib.util.spec_from_file_location("check_lock", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check = load()


def said(text) -> str:
    """Return a string as TOML writes it -- a basic string, whatever it holds.

    A marker is made of quotes; a basic string keeps them as they are.
    """
    return json.dumps(str(text))


def table_of(entry) -> str:
    """Return a requirement's table as TOML writes an inline table."""
    return (
        said(entry)
        if isinstance(entry, str)
        else "{"
        + ", ".join(
            f"{said(k)} = {said(v) if not isinstance(v, bool) else str(v).lower()}"
            for k, v in entry.items()
        )
        + "}"
    )


def a_lock(*packages):
    """Return a lock holding ``packages``:
    ``(name, version, dependencies, extras, markers, python-versions, groups)``.
    """
    blocks = []
    for name, version, *rest in packages:
        dependencies, extras, markers, pythons, listed = (rest + [None] * 5)[:5]
        block = f"[[package]]\nname = {said(name)}\nversion = {said(version)}\n"
        if pythons:
            block += f"python-versions = {said(pythons)}\n"
        if markers is not None:
            held = (
                said(markers)
                if isinstance(markers, str)
                else "{"
                + ", ".join(
                    f"{group} = {said(marker)}" for group, marker in markers.items()
                )
                + "}"
            )
            block += f"markers = {held}\n"
        # The groups a block lists, as a lock of version 2.1 does: given; else
        # those its markers name; else, for a block unmarked, Poetry's `main`.
        # A block marked once, in a lock of version 2.0, lists none.
        held = (
            listed
            if listed is not None
            else (
                list(markers)
                if isinstance(markers, dict)
                else None if isinstance(markers, str) else ["main"]
            )
        )
        if held is not None:
            block += "groups = [" + ", ".join(said(group) for group in held) + "]\n"
        if dependencies:
            block += "[package.dependencies]\n"
            for key, value in dependencies.items():
                if isinstance(value, list):
                    # A requirement stated as a list of tables, each for its own Python.
                    entry = "[" + ", ".join(table_of(one) for one in value) + "]"
                    block += f"{said(key)} = {entry}\n"
                    continue
                if isinstance(value, str):
                    entry = said(value)
                else:
                    table = ", ".join(
                        f"{said(k)} = {said(v) if not isinstance(v, bool) else str(v).lower()}"
                        for k, v in value.items()
                    )
                    entry = "{" + table + "}"
                block += f"{said(key)} = {entry}\n"
        if extras:
            block += "[package.extras]\n"
            for key, values in extras.items():
                block += f"{said(key)} = [{', '.join(said(v) for v in values)}]\n"
        blocks.append(block)
    return "\n".join(blocks) + (
        '\n[metadata]\nlock-version = "2.1"\npython-versions = ">=3.12,<3.14"\n'
    )


def a_side(tmp_path, name, packages, pyproject=PYPROJECT):
    """Write the two files as a directory holds them; return the directory."""
    directory = tmp_path / name
    directory.mkdir()
    (directory / "pyproject.toml").write_text(pyproject)
    (directory / "poetry.lock").write_text(a_lock(*packages))
    return directory


#: One directory of its own for every side a test writes.
SIDES = iter(range(1000))


def lowered(
    tmp_path, base=THE_BASE, head=(), pyproject=PYPROJECT, head_pyproject=PYPROJECT
):
    """Return what ``head`` lowers against ``base``, each with its pyproject."""
    return check.lowered(
        check.read(a_side(tmp_path, f"base{next(SIDES)}", base, pyproject)),
        check.read(
            a_side(tmp_path, f"head{next(SIDES)}", head or THE_BASE, head_pyproject)
        ),
    )


def without(packages, name, version):
    """Return ``packages`` without the one ``(name, version)``."""
    return tuple(
        package for package in packages if (package[0], package[1]) != (name, version)
    )


def a_bump(packages, name, version, requires=None):
    """Return ``packages`` with ``name`` at a new version, requiring ``requires``."""
    old = next(package for package in packages if package[0] == name)
    new = (name, version, requires if requires is not None else old[2])
    return without(packages, name, old[1]) + (new,)


# ------------------------------------------------------------- the reading


def test_a_change_that_lowers_nothing_lowers_nothing(tmp_path):
    assert lowered(tmp_path) == []


def test_a_version_gone_with_an_older_one_left_is_a_downgrade(tmp_path):
    assert lowered(tmp_path, head=THE_BASE[:4]) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_raise_is_not_a_downgrade(tmp_path):
    raised = without(THE_BASE, "sqlalchemy", "2.0.58")
    raised = without(raised, "a", "1.0") + (
        ("a", "1.1", {"sqlalchemy": ">=2.0"}),
        ("sqlalchemy", "2.0.59", {"greenlet": ">=1"}),
    )
    assert lowered(tmp_path, head=raised) == []


def test_one_version_above_both_in_place_of_two_is_not_a_downgrade(tmp_path):
    head = without(THE_BASE, "sqlalchemy", "2.0.58")
    head = without(head, "sqlalchemy", "2.1.9") + (
        ("sqlalchemy", "2.2.0", {"greenlet": ">=1"}),
    )
    assert lowered(tmp_path, head=head) == []


def test_a_package_added_is_not_a_downgrade(tmp_path):
    assert lowered(tmp_path, head=THE_BASE + (("new", "0.1.0"),)) == []


def test_a_package_nobody_requires_may_go(tmp_path):
    """A package pyproject does not name, which nothing in the lock
    requires: it may leave."""
    base = THE_BASE + (("orphan", "1.0"),)
    assert lowered(tmp_path, base=base, head=THE_BASE) == []


def test_a_package_pyproject_still_names_may_not_leave_the_lock(tmp_path):
    """pyproject.toml names it still, and the lock holds it no more: the
    lock would not install. Named in the branch and in the change alike,
    the change did not ask."""
    assert lowered(tmp_path, head=without(THE_BASE, "b", "1.0")) == [
        ("b", "gone, while still named by pyproject.toml")
    ]


def test_a_package_pyproject_asked_about_may_go_while_still_required(tmp_path):
    """Its own entry changed, and it is gone from the lock though a package
    still requires it: asked for. The lanes refuse such a lock themselves,
    for it does not install."""
    asking = PYPROJECT.replace(SQLALCHEMY, 'sqlalchemy = "<2.1"\n')
    head = THE_BASE[:2]
    assert lowered(tmp_path, head=head, head_pyproject=asking) == []


def test_findings_of_both_kinds_come_in_order(tmp_path):
    """A loss and a package gone while required: said together, by name."""
    base = (
        ("a", "1.0", {"zzz": ">=1"}),
        ("a", "2.0", {"zzz": ">=1"}),
        ("zzz", "1.0"),
    )
    assert lowered(tmp_path, base=base, head=(base[0],)) == [
        ("a", "2.0 is gone, and 1.0 left"),
        ("zzz", "gone, while still required by a"),
    ]


def test_a_package_still_required_may_not_go(tmp_path):
    assert lowered(tmp_path, head=without(THE_BASE, "greenlet", "3.5.6")) == [
        ("greenlet", "gone, while still required by sqlalchemy")
    ]


def test_versions_are_read_as_versions(tmp_path):
    """2.10.0 is above 2.9.9, which text alone would not know."""
    base, head = (("a", "1.0"), ("sqlalchemy", "2.9.9")), (
        ("a", "1.0"),
        ("sqlalchemy", "2.10.0"),
    )
    assert lowered(tmp_path, base=base, head=head) == []


def test_versions_that_read_as_no_version_are_compared_as_written(tmp_path):
    base = (("x", "3.5.9-custom"),)
    head = (("x", "3.5.9-other"),)
    assert lowered(tmp_path, base=base, head=head) == [
        ("x", "3.5.9-custom is gone, and 3.5.9-other left")
    ]
    assert lowered(tmp_path, base=base, head=base) == []


def test_each_version_lost_is_said_once_and_in_order(tmp_path):
    base = THE_BASE + (("sqlalchemy", "2.2.0", {"greenlet": ">=1"}),)
    head = without(THE_BASE[:4], "greenlet", "3.5.6")
    assert lowered(tmp_path, base=base, head=head) == [
        ("greenlet", "gone, while still required by sqlalchemy"),
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left"),
        ("sqlalchemy", "2.2.0 is gone, and 2.0.58 left"),
    ]


# ------------------------------------------------------ what each Python is given


def test_what_each_python_is_locked_at_is_what_is_compared(tmp_path):
    """In this repository's lock sqlalchemy is 2.0.58 for Python 3.12 and
    2.1.9 for 3.13: one name, two blocks, each marked for its Python."""
    base = check.read(a_side(tmp_path, "one", AS_WRITTEN))
    its = check.blocks(base[1])["sqlalchemy"]
    assert check.locked(its, "3.12", "main") == {"2.0.58"}
    assert check.locked(its, "3.13", "main") == {"2.1.9"}
    assert check.pythons(*base) == ["3.12", "3.13"]
    assert lowered(tmp_path, base=AS_WRITTEN, head=AS_WRITTEN) == []


def test_dependabot_s_deletion_is_refused_for_the_python_that_lost(tmp_path):
    assert lowered(tmp_path, base=AS_WRITTEN, head=AS_WRITTEN[:4]) == [BARE_DELETION]


def test_dependabot_s_whole_change_is_refused(tmp_path):
    """The block deleted and the survivor's markers widened: every lane
    would be green on this lock, for 3.13 is handed 2.0.58."""
    assert lowered(tmp_path, base=AS_WRITTEN, head=DEPENDABOT_S) == [THE_FINDING]


def test_a_version_shadowed_by_its_markers_is_refused(tmp_path):
    """No version deleted: the 2.1.9 block kept, and marked for a Python
    nothing runs. The set of versions stands; what 3.13 is given falls."""
    head = AS_WRITTEN[:4] + (
        (
            "sqlalchemy",
            "2.1.9",
            {"greenlet": ">=1"},
            None,
            {"main": FOR_313.replace("3.13", "3.14")},
        ),
    )
    assert lowered(tmp_path, base=AS_WRITTEN, head=head) == [
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and nothing left")
    ], "the surviving block is still marked for 3.12: 3.13 is left with nothing"


def test_a_version_shadowed_by_its_python_versions_is_refused(tmp_path):
    head = AS_WRITTEN[:4] + (
        (
            "sqlalchemy",
            "2.1.9",
            {"greenlet": ">=1"},
            None,
            {"main": FOR_313, "dev": 'python_version == "3.13"'},
            ">=3.14",
        ),
    )
    assert lowered(tmp_path, base=AS_WRITTEN, head=head) == [
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and nothing left")
    ]


def test_widening_a_marker_loses_nothing(tmp_path):
    """Both blocks kept, and 2.0.58 now marked for 3.13 too: no Python is
    given less than it was, and the reading says nothing."""
    head = AS_WRITTEN[:3] + DEPENDABOT_S[3:] + (AS_WRITTEN[4],)
    assert lowered(tmp_path, base=AS_WRITTEN, head=head) == []


def test_each_group_is_read_on_its_own(tmp_path):
    """A block marked for the development group alone: what the main group
    is given is not what development is."""
    base = (
        ("x", "1.0", None, None, {"main": 'python_version == "3.12"'}),
        ("x", "2.0", None, None, {"dev": 'python_version == "3.13"'}),
    )
    assert lowered(tmp_path, base=base, head=(base[0],)) == [
        ("x", "2.0 is gone for Python 3.13 in the dev group, and nothing left")
    ]


def test_two_blocks_of_one_version_are_read_where_each_holds(tmp_path):
    """One version, a block for each Python; the 3.13 block deleted. The
    set of versions stands, and what is said is what 3.13 is left."""
    base = (
        ("x", "2.0", None, None, {"main": 'python_version == "3.12"'}),
        ("x", "2.0", None, None, {"main": 'python_version == "3.13"'}),
    )
    assert lowered(tmp_path, base=base, head=(base[0],)) == [
        ("x", "2.0 is gone for Python 3.13, and nothing left")
    ]


# ---------------------------------------------------------------- being asked


def test_pyproject_may_ask_for_a_lower_version(tmp_path):
    """A pin lowered on purpose: the package's own entry says so."""
    asking = PYPROJECT.replace(SQLALCHEMY, 'sqlalchemy = "<2.1"\n')
    assert lowered(tmp_path, head=THE_BASE[:4], head_pyproject=asking) == []


def test_an_entry_removed_asks_for_nothing(tmp_path):
    """That pyproject.toml no longer names a package is not a request to
    lower it: while a package in the lock still requires it, its loss is
    refused -- the lock would not install."""
    dropped = PYPROJECT.replace(SQLALCHEMY, "")
    gone = without(THE_BASE[:2], "greenlet", "3.5.6")
    head = without(gone, "sqlalchemy", "2.0.58")
    assert lowered(tmp_path, head=head, head_pyproject=dropped) == [
        ("sqlalchemy", "gone, while still required by a")
    ]


def test_a_package_pyproject_drops_may_go_when_nothing_requires_it(tmp_path):
    """Dropped from pyproject.toml, and the package that required it
    updated to require it no more."""
    dropped = PYPROJECT.replace(SQLALCHEMY, "")
    gone = without(THE_BASE[:2], "greenlet", "3.5.6")
    head = without(gone, "sqlalchemy", "2.0.58")
    head = without(head, "a", "1.0") + (("a", "2.0"),)
    assert lowered(tmp_path, head=head, head_pyproject=dropped) == []


def test_an_entry_added_asks(tmp_path):
    """A dependency added on purpose, pinned below what the branch held."""
    adding = PYPROJECT + '\n[tool.poetry.group.dev.dependencies]\nb = "<1"\n'
    head = without(THE_BASE, "b", "1.0") + (("b", "0.9.0"),)
    assert lowered(tmp_path, head=head, head_pyproject=adding) == []


def test_a_python_the_range_no_longer_names_is_compared_no_more(tmp_path):
    """Python 3.13 dropped from the project: what only 3.13 was given goes
    with it. Nothing is asked for; the Python is simply not read."""
    narrowed = PYPROJECT.replace('python = ">=3.12,<3.14"', 'python = ">=3.12,<3.13"')
    directory = a_side(tmp_path, "narrowed", AS_WRITTEN[:4], narrowed)
    (directory / "poetry.lock").write_text(
        a_lock(*AS_WRITTEN[:4]).replace(
            'python-versions = ">=3.12,<3.14"', 'python-versions = ">=3.12,<3.13"'
        )
    )
    base = check.read(a_side(tmp_path, "as-written", AS_WRITTEN))
    assert check.pythons(*check.read(directory)) == ["3.12"]
    assert check.lowered(base, check.read(directory)) == []
    # The same lock on a range that still names 3.13: refused, as before.
    still = a_side(tmp_path, "still", AS_WRITTEN[:4])
    assert check.lowered(base, check.read(still)) == [BARE_DELETION]


def test_the_python_range_is_read_from_the_standard_tables_where_the_lock_names_none(
    tmp_path,
):
    other = tmp_path / "other"
    other.mkdir()
    (other / "pyproject.toml").write_text(
        '[project]\nrequires-python = ">=3.13,<3.14"\n'
    )
    (other / "poetry.lock").write_text(
        a_lock(*THE_BASE).replace('\npython-versions = ">=3.12,<3.14"', "")
    )
    assert check.pythons(*check.read(other)) == ["3.13"]


def test_a_pin_lowered_in_a_group_is_asked_for_too(tmp_path):
    grouped = PYPROJECT + '\n[tool.poetry.group.dev.dependencies]\nb = ">=1"\n'
    asking = PYPROJECT + '\n[tool.poetry.group.dev.dependencies]\nb = "<1"\n'
    head = without(THE_BASE, "b", "1.0") + (("b", "0.9.0"),)
    assert lowered(tmp_path, head=head, pyproject=grouped, head_pyproject=asking) == []
    assert lowered(tmp_path, head=head, pyproject=grouped) == [
        ("b", "1.0 is gone, and 0.9.0 left")
    ]


def test_a_pin_lowered_in_an_extra_is_asked_for_too(tmp_path):
    old = '[project]\ndependencies = ["a>=1"]\n[project.optional-dependencies]\nsql = ["sqlalchemy>=2.0,<2.2"]\n'
    new = '[project]\ndependencies = ["a>=1"]\n[project.optional-dependencies]\nsql = ["sqlalchemy>=2.0,<2.1"]\n'
    assert lowered(tmp_path, head=THE_BASE[:4], pyproject=old, head_pyproject=new) == []
    assert lowered(tmp_path, head=THE_BASE[:4], pyproject=old, head_pyproject=old) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_poetry_s_standard_tables_are_read(tmp_path):
    assert check.constraints({"project": {"dependencies": ["b>=1", "a>=1"]}}) == {
        ("project", "a"): ["a>=1"],
        ("project", "b"): ["b>=1"],
    }
    poetry = {
        "tool": {
            "poetry": {
                "dependencies": {"python": ">=3.12", "a": ">=1"},
                "group": {"dev": {"dependencies": {"diff-cover": "11"}}},
            }
        }
    }
    assert check.constraints(poetry) == {
        ("main", "a"): ">=1",
        ("main", "python"): ">=3.12",
        ("group:dev", "diff-cover"): "11",
    }


def test_a_name_is_read_whatever_its_case_and_dashes(tmp_path):
    """By the indexes' own rule: case is nothing, and a run of ``-``, ``_``
    and ``.`` is one ``-`` -- so ``Green_Let`` names ``green-let``, while
    ``sql_alchemy`` is a package apart from ``sqlalchemy``."""
    base = (("a", "1.0", {"Green_Let": ">=1"}), ("green-let", "3.5.6"))
    head = (("a", "1.0", {"GREEN-LET": ">=1"}),)
    assert lowered(tmp_path, base=base, head=head) == [
        ("green-let", "gone, while still required by a")
    ]
    assert (
        check.canonical("SQLAlchemy") == check.canonical("sqlalchemy") == "sqlalchemy"
    )
    assert check.canonical("sql_alchemy") == "sql-alchemy" != "sqlalchemy"


def test_a_constraint_respelled_is_no_change(tmp_path):
    """``green-let`` in one pyproject and ``"Green.Let"`` in the other
    constrain the same package alike, so the change asks for nothing.
    (A name with a dot in it is quoted in TOML: bare, ``Green.Let``
    would be a table ``Green`` with a key ``Let``, and no package at
    all.)"""
    old = PYPROJECT.replace('b = ">=1"\n', 'b = ">=1"\ngreen-let = ">=1"\n')
    new = PYPROJECT.replace('b = ">=1"\n', 'b = ">=1"\n"Green.Let" = ">=1"\n')
    base = (("a", "1.0"), ("green-let", "3.5.6"))
    head = (("a", "1.0"), ("green-let", "3.5.5"))
    assert lowered(
        tmp_path, base=base, head=head, pyproject=old, head_pyproject=new
    ) == [("green-let", "3.5.6 is gone, and 3.5.5 left")]
    changed = PYPROJECT.replace('b = ">=1"\n', 'b = ">=1"\n"Green.Let" = ">=3.5.5"\n')
    assert (
        lowered(tmp_path, base=base, head=head, pyproject=old, head_pyproject=changed)
        == []
    )


def test_requirements_spelled_in_another_order_are_no_change(tmp_path):
    first = "sqlalchemy>=2,<2.2; python_version < '3.13'"
    second = "sqlalchemy>=2,<2.3; python_version >= '3.13'"
    old = f'[project]\ndependencies = ["{first}", "{second}"]\n'
    new = f'[project]\ndependencies = ["{second}", "{first}"]\n'
    assert lowered(tmp_path, head=THE_BASE[:4], pyproject=old, head_pyproject=new) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


# ------------------------------------------------------- what a requirer answers


def test_a_requirer_updated_to_exclude_the_version_answers_for_it(tmp_path):
    """A package was updated, and now requires below what was lost: the
    loss is the update's doing, and the update was asked for."""
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": ">=2.0,<2.1"}),
    )
    assert lowered(tmp_path, head=head) == []


def test_a_requirer_updated_and_still_admitting_the_version_answers_for_nothing(
    tmp_path,
):
    head = a_bump(THE_BASE[:4], "a", "2.0")
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_requirer_that_gained_no_version_answers_for_nothing(tmp_path):
    """Its requirement tightened while its own version stood: a lock
    Poetry writes does not do that, and it excuses nothing."""
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "1.0", {"sqlalchemy": ">=2.0,<2.1"}),
    )
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_requirer_bumped_beside_the_collapse_answers_for_nothing(tmp_path):
    """The way through the first reading: any package requiring sqlalchemy
    moving excused its loss. Here a hard requirer is bumped beside
    Dependabot's whole change, and the change is refused all the same."""
    base = AS_WRITTEN + (("hard", "1.0", {"sqlalchemy": ">=2.0"}),)
    head = a_bump(DEPENDABOT_S, "a", "1.1")
    assert lowered(tmp_path, base=AS_WRITTEN, head=head) == [THE_FINDING]
    head = a_bump(
        DEPENDABOT_S + (("hard", "1.0", {"sqlalchemy": ">=2.0"}),), "hard", "1.1"
    )
    assert lowered(tmp_path, base=base, head=head) == [THE_FINDING]


def test_a_dependency_an_extra_gates_is_no_requirement(tmp_path):
    """``optional = true`` is a dependency an extra lets in: not a hard one."""
    gated = {"orphan": {"version": ">=1.0", "optional": True}}
    assert (
        lowered(
            tmp_path,
            base=(("a", "1.0", gated), ("orphan", "1.0")),
            head=(("a", "1.0", gated),),
        )
        == []
    )


def test_a_requirer_answers_only_on_the_python_its_requirement_holds_for(tmp_path):
    """A package updated to require below 2.1 on Python 3.12 alone: that
    accounts for 3.12, and for nothing on 3.13."""
    head = without(THE_BASE[:4], "a", "1.0") + (
        (
            "a",
            "2.0",
            {
                "sqlalchemy": {
                    "version": ">=2.0,<2.1",
                    "markers": 'python_version == "3.12"',
                }
            },
        ),
    )
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58 left")
    ]


def test_poetry_s_shorthand_is_read_as_a_range(tmp_path):
    admits = check.admits
    assert admits(("^2.0", None), "2.1.9") and admits(("~2.0.9", None), "2.0.58")
    assert not admits(("~2.0.9", None), "2.1.9") and not admits(("^2.0", None), "3.0")
    assert admits(("^0.2.3", None), "0.2.9") and not admits(("^0.2.3", None), "0.3.0")
    assert not admits((">=2.0,<2.1; python_version >= '3.8'", None), "2.1.9")
    assert admits(("*", None), "2.1.9")


def test_what_cannot_be_read_excuses_no_loss(tmp_path):
    """A requirement that reads as no range admits everything -- and so
    forces nothing: the loss is refused."""
    assert check.admits(("whatever", None), "2.1.9")
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": "whatever"}),
    )
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_package_does_not_answer_for_itself(tmp_path):
    """The repository's sqlalchemy names itself in an extra, and a package
    may even list itself among its dependencies: neither is a requirement."""
    itself = (
        "sqlalchemy",
        "2.0.58",
        {"greenlet": ">=1", "sqlalchemy": ">=2"},
        {"mypy": ["sqlalchemy[mypy] (>=2)"]},
    )
    assert check.requirements(
        check.blocks(check.read(a_side(tmp_path, "one", (itself,)))[1])
    ) == {"greenlet": {"sqlalchemy": {(">=1", (), None)}}}


def test_a_requirer_only_on_one_side_is_read(tmp_path):
    """One package requires greenlet on the branch and another after the
    change: both are read, and neither is lost sight of."""
    base = (("r1", "1.0", {"greenlet": ">=1"}), ("greenlet", "3.5.6"))
    head = (("r2", "1.0", {"greenlet": ">=1"}),)
    assert lowered(tmp_path, base=base, head=head) == [
        ("greenlet", "gone, while still required by r2")
    ]


# ------------------------------------------------------------ the real thing


def as_dependabot_left_it(tmp_path, bumped=None):
    """Return a directory holding the fixture's Dependabot side, with
    ``bumped`` -- ``(name, before, after)`` -- raised in it."""
    directory = tmp_path / "dependabot"
    shutil.copytree(DEPENDABOT / "after", directory)
    if bumped:
        text = (directory / "poetry.lock").read_text()
        old = f'name = "{bumped[0]}"\nversion = "{bumped[1]}"'
        assert text.count(old) == 1, old
        (directory / "poetry.lock").write_text(
            text.replace(old, f'name = "{bumped[0]}"\nversion = "{bumped[2]}"')
        )
    return directory


def test_dependabot_s_own_change_of_this_lock_is_refused(tmp_path):
    """Not a lock written for the test: the repository's, as Dependabot
    rewrote it for #101 -- the block deleted and the survivor's markers
    widened, read from its lock. Every lane was green on it."""
    found = check.lowered(
        check.read(DEPENDABOT / "before"), check.read(DEPENDABOT / "after")
    )
    assert found == [THE_FINDING]
    assert (
        check.lowered(
            check.read(DEPENDABOT / "before"), check.read(DEPENDABOT / "before")
        )
        == []
    )


@pytest.mark.parametrize(
    "bumped",
    [
        ("pandas", "3.1.2", "3.1.3"),
        ("polars", "2.2.0", "2.2.1"),
        ("great-expectations", "1.25.0", "1.25.1"),
        ("duckdb-engine", "0.17.0", "0.17.1"),
        ("databricks-labs-dqx", "0.17.2", "0.17.3"),
        ("packageurl-python", "0.17.6", "0.17.7"),
    ],
)
def test_dependabot_s_change_with_a_requirer_bumped_beside_it_is_refused(
    tmp_path, bumped
):
    """Each of the six packages that reach sqlalchemy in this lock, bumped
    in the same change: the first reading excused the loss for any of
    them; this one does not."""
    found = check.lowered(
        check.read(DEPENDABOT / "before"),
        check.read(as_dependabot_left_it(tmp_path, bumped)),
    )
    assert found == [THE_FINDING], bumped[0]


def test_the_lock_as_it_stands_lowers_nothing_and_guards_what_it_holds_twice(tmp_path):
    """Read against itself, the repository's lock lowers nothing -- and
    each package it holds in two versions is one the gate refuses to see
    collapsed, for the Python that has the higher one."""
    base = check.read(REPOSITORY_ROOT)
    assert check.lowered(base, base) == []
    its = check.blocks(base[1])
    doubled = [name for name, blocks in its.items() if len(blocks) > 1]
    if not doubled:
        dqx = [
            entry
            for (_, name), entry in check.constraints(base[0]).items()
            if name == "databricks-labs-dqx"
        ]
        assert not any(
            "<2.1" in str(entry) for entry in dqx
        ), "the lock holds sqlalchemy once while pyproject still pins DQX below 2.1"
        pytest.skip(
            "the lock holds no package in two versions, and nothing asks for one"
        )
    assert (
        "sqlalchemy" in doubled
    ), "pyproject pins DQX below 2.1: sqlalchemy is locked twice"
    for name in doubled:
        highest = max(its[name], key=lambda block: check.Version(block["version"]))
        head = (
            base[0],
            dict(
                base[1],
                package=[block for block in base[1]["package"] if block is not highest],
            ),
        )
        found = [package for package, _ in check.lowered(base, head)]
        assert found == [name], name


# ------------------------------------------- the change chooses nothing of its reading


def test_the_pythons_are_pyproject_s_and_not_the_change_s_own_statement(
    tmp_path, capsys
):
    """The way through the second reading: the change's own lock says it is
    for fewer Pythons -- a line the content hash does not cover, so
    `poetry check --lock` passes it, and an install on 3.13 is handed the
    lower version. It is no lock Poetry wrote from pyproject."""
    head = a_side(tmp_path, "head", DEPENDABOT_S)
    text = (head / "poetry.lock").read_text()
    old = 'python-versions = ">=3.12,<3.14"\n'
    assert text.count(old) == 1, "the statement under [metadata]"
    (head / "poetry.lock").write_text(
        text.replace(old, 'python-versions = ">=3.12,<3.13"\n')
    )
    base = a_side(tmp_path, "base", AS_WRITTEN)

    assert check.main(["--base", str(base), "--head", str(head)]) == check.USAGE

    assert (
        "poetry.lock says it is for >=3.12,<3.13, and pyproject.toml asks for >=3.12,<3.14"
        in (capsys.readouterr().err)
    )


def test_where_pyproject_names_no_range_the_lock_s_statement_is_read(tmp_path):
    """A project on the standard tables that says no Python range of its
    own: the lock's statement is all there is, and it is read."""
    project = '[project]\ndependencies = ["a>=1"]\n'
    directory = a_side(tmp_path, "one", THE_BASE, project)
    assert check.pythons(*check.read(directory)) == ["3.12", "3.13"]
    (directory / "poetry.lock").write_text(
        a_lock(*THE_BASE).replace(
            'python-versions = ">=3.12,<3.14"', 'python-versions = ">=3.13,<3.14"'
        )
    )
    assert check.pythons(*check.read(directory)) == ["3.13"]


def test_a_minor_is_named_by_a_range_when_any_patch_of_it_is(tmp_path):
    """`>=3.12.1,<3.14` names 3.12, though 3.12.0 is not in it; and a block
    that admits 3.13 from its second patch on is held for 3.13."""
    ranged = PYPROJECT.replace('python = ">=3.12,<3.14"', 'python = ">=3.12.1,<3.14"')
    directory = a_side(tmp_path, "one", THE_BASE, ranged)
    assert check.pythons(*check.read(directory)) == ["3.12", "3.13"]
    for_312 = ("sqlalchemy", "2.0.58", None, None, {"main": FOR_312})
    for_313 = ("sqlalchemy", "2.1.9", None, None, {"main": FOR_313})
    a = ("a", "1.0", {"sqlalchemy": ">=2.0"})
    assert lowered(
        tmp_path,
        base=(a, for_312, for_313),
        head=(a, for_313),
        pyproject=ranged,
        head_pyproject=ranged,
    ) == [("sqlalchemy", "2.0.58 is gone for Python 3.12, and nothing left")]
    late = ">=3.13.2"
    high = ("sqlalchemy", "2.1.9", None, None, {"main": FOR_313}, late)
    low = ("sqlalchemy", "2.0.58", None, None, {"main": FOR_313}, late)
    assert lowered(tmp_path, base=(a, high), head=(a, low)) == [
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58 left")
    ]


@pytest.mark.parametrize(
    "marker",
    [
        'sys_platform == "win32"',
        'platform_machine == "aarch64"',
        'platform_system == "Windows" and platform_machine == "arm64"',
        'python_full_version >= "3.13.2"',
    ],
)
def test_a_marker_naming_a_machine_is_read_for_more_than_this_one(tmp_path, marker):
    """Whatever machine runs the gate, a lowering for another is seen."""
    base = (("a", "1.0", {"x": ">=1"}), ("x", "2.0", None, None, {"main": marker}))
    head = (("a", "1.0", {"x": ">=1"}), ("x", "1.0", None, None, {"main": marker}))
    found = lowered(tmp_path, base=base, head=head)
    assert [package for package, _ in found] == ["x"], found


def test_poetry_s_shorthand_is_read_as_poetry_reads_it():
    admits = check.admits
    assert admits(("^0", None), "0.5") and not admits(("^0", None), "1.0")
    assert admits(("^0.0", None), "0.0.5") and not admits(("^0.0", None), "0.1")
    assert admits(("~1", None), "1.5") and not admits(("~1", None), "2.0")


def test_a_requirement_stated_as_a_list_of_tables_is_read_as_each(tmp_path):
    """This lock states two requirements that way. Each table is read, and
    the loss is a requirer's doing where every table that holds excludes
    the version; where one that holds still admits it, it is no one's."""
    for_312 = {"version": ">=2.0,<2.1", "markers": 'python_version == "3.12"'}
    for_313 = {"version": ">=2.0,<2.1", "markers": 'python_version == "3.13"'}
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": [for_312, for_313]}),
    )
    assert lowered(tmp_path, head=head) == []
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": [for_312, for_313, {"version": ">=2.0"}]}),
    )
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ], "one table that holds still admits the version"


def test_a_requirement_stated_in_a_block_marked_for_a_python_holds_only_there(tmp_path):
    """A requirer locked once per Python states its requirement in each
    block: what its 3.12 block requires holds on 3.12 alone."""
    for_312 = (
        "a",
        "2.0",
        {"sqlalchemy": ">=2.0,<2.1"},
        None,
        {"main": 'python_version == "3.12"'},
    )
    for_313 = ("a", "2.1", {"sqlalchemy": ">=2.0"}, None, {"main": FOR_313})
    assert lowered(
        tmp_path, head=without(THE_BASE[:4], "a", "1.0") + (for_312, for_313)
    ) == [("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58 left")]
    narrowed = for_313[:2] + ({"sqlalchemy": ">=2.0,<2.1"},) + for_313[3:]
    assert (
        lowered(tmp_path, head=without(THE_BASE[:4], "a", "1.0") + (for_312, narrowed))
        == []
    )


def test_a_dependency_moved_between_pyproject_s_tables_asks(tmp_path):
    """The same pin, in the development group now: the main group loses
    the package, and pyproject says so."""
    moved = PYPROJECT.replace('b = ">=1"\n', "") + (
        '\n[tool.poetry.group.dev.dependencies]\nb = ">=1"\n'
    )
    to_dev = (
        ("a", "1.0", {"sqlalchemy": ">=2.0"}),
        ("b", "1.0", None, None, {"dev": 'python_version >= "3.6"'}, None, ["dev"]),
    ) + THE_BASE[2:]
    assert lowered(tmp_path, head=to_dev, head_pyproject=moved) == []
    assert lowered(tmp_path, head=to_dev) == [
        ("b", "1.0 is gone in the main group, and nothing left")
    ]


def test_a_version_may_go_from_a_python_where_what_required_it_was_withdrawn(tmp_path):
    """The only requirer of a package pyproject does not name was updated,
    and requires it on 3.12 alone now: 3.13 may lose it."""
    base = (("r", "1.0", {"p": ">=1"}), ("p", "1.0"))
    head = (
        ("r", "2.0", {"p": {"version": ">=1", "markers": 'python_version == "3.12"'}}),
        ("p", "1.0", None, None, {"main": 'python_version == "3.12"'}),
    )
    assert lowered(tmp_path, base=base, head=head) == []
    named = PYPROJECT.replace('b = ">=1"\n', 'b = ">=1"\np = ">=1"\n')
    assert lowered(
        tmp_path, base=base, head=head, pyproject=named, head_pyproject=named
    ) == [
        ("p", "1.0 is gone for Python 3.13, and nothing left")
    ], "where pyproject names the package, pyproject requires it"


def test_a_version_is_not_excused_by_an_extra_bringing_the_package(tmp_path):
    """A package that reaches a Python only through an extra is installed
    with that extra, as every lane does: its loss is not excused."""
    by_an_extra = (("a", "1.0", None, {"sql": ["sqlalchemy (>=2)"]}),) + THE_BASE[2:]
    assert lowered(tmp_path, base=by_an_extra, head=by_an_extra[:3]) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_requirer_updated_to_drop_its_requirement_forces_nothing(tmp_path):
    """Where pyproject names the package, pyproject requires it: a
    requirer's letting go does not account for a version's loss."""
    head = without(THE_BASE[:4], "a", "1.0") + (("a", "2.0"),)
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_the_command_says_which_requirer_accounts_for_a_loss(tmp_path, capsys):
    """The gate takes the lock's word for what a requirer requires: it
    says whose word, and what the word was."""
    base = a_side(tmp_path, "base", THE_BASE)
    head = a_side(
        tmp_path,
        "head",
        without(THE_BASE[:4], "a", "1.0")
        + (("a", "2.0", {"sqlalchemy": ">=2.0,<2.1"}),),
    )

    assert check.main(["--base", str(base), "--head", str(head)]) == check.CLEAN

    assert capsys.readouterr().out.splitlines() == [
        "The lock lowers no package the change did not ask for (4 packages read).",
        "A requirer's own change accounts for:",
        "  sqlalchemy 2.1.9 on Python 3.12: not admitted by a, which requires >=2.0,<2.1",
        "  sqlalchemy 2.1.9 on Python 3.13: not admitted by a, which requires >=2.0,<2.1",
    ]


@pytest.mark.parametrize(
    ("markers", "why"),
    [
        ("markers = {main = 1}\n", "no text"),
        ("markers = [1]\n", "no text and no table"),
    ],
)
def test_markers_that_cannot_be_read_cannot_hold(tmp_path, markers, why):
    """A block's markers no text, and markers no text and no table: each
    is refused as unreadable, and read as neither holding nor holding
    for nothing."""
    directory = a_side(tmp_path, "one", THE_BASE)
    text = (directory / "poetry.lock").read_text()
    at = text.index("\n", text.index("groups =", text.index('name = "sqlalchemy"'))) + 1
    (directory / "poetry.lock").write_text(text[:at] + markers + text[at:])
    with pytest.raises(check.Unreadable, match=why):
        check.lowered(check.read(directory), check.read(directory))


def test_a_block_that_lists_no_group_is_main_s_and_dev_s(tmp_path):
    """A block of a lock that lists no groups -- one of version 2.0 -- is
    held for both. When the change's block names the main group alone,
    the dev group's loss is seen."""
    base = a_side(
        tmp_path, "base", (("a", "1.0", {"p": ">=1"}), ("p", "1.0"), THE_BASE[2])
    )
    text = (base / "poetry.lock").read_text()
    at = text.index('name = "p"')
    line = text.index("groups", at)
    (base / "poetry.lock").write_text(
        text[:line] + text[line:].replace('groups = ["main"]\n', "", 1)
    )
    assert check.held_for(check.blocks(check.read(base)[1])["p"][0]) == {"*"}
    head = a_side(
        tmp_path, "head", (("a", "1.0", {"p": ">=1"}), ("p", "1.0"), THE_BASE[2])
    )
    assert check.lowered(check.read(base), check.read(head)) == [
        ("p", "1.0 is gone in the dev group, and nothing left")
    ]


def test_a_requirement_that_did_not_change_accounts_for_nothing_whatever_it_says(
    tmp_path,
):
    """Only a changed requirement accounts for a loss: one that stands as
    it was, though it would not admit the lost version, is no one's doing."""
    strict = (("a", "1.0", {"sqlalchemy": ">=2.0,<2.1"}),) + THE_BASE[1:]
    head = without(strict, "a", "1.0") + (("a", "2.0", {"sqlalchemy": ">=2.0,<2.1"}),)
    head = without(head, "sqlalchemy", "2.1.9")
    assert lowered(tmp_path, base=strict, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


# ------------------------------------------------------ what the third review left


def test_the_standard_s_compatible_release_is_read_by_the_standard(tmp_path):
    """`~=` is PEP 440's, not Poetry's `~`: it goes through as it is. By the
    standard `~=2.1` is `>=2.1, ==2.*` -- which admits 2.2 -- and `~=2.1.0`
    is `>=2.1.0, ==2.1.*`, which does not."""
    admits = check.admits
    assert check.pep440("~=2.1.0") == "~=2.1.0"
    assert admits(("~=2.1", None), "2.2") and admits(("~=2.1", None), "2.1.9")
    assert admits(("~=2.1.0", None), "2.1.10") and not admits(("~=2.1.0", None), "2.2")
    # So a requirer spelling it accounts for a loss it forces, and for no other.
    head = without(THE_BASE[:4], "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": "~=2.0.58"}),
    )
    assert lowered(tmp_path, head=head) == []
    head = without(THE_BASE[:4], "a", "1.0") + (("a", "2.0", {"sqlalchemy": "~=2.0"}),)
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ], "~=2.0 admits 2.1.9: nothing forces the loss"


def test_a_requirement_holds_for_a_python_whatever_group_its_block_is_held_for(
    tmp_path,
):
    """Poetry resolves a package's blocks once, for every group the package
    is held for: a cap stated in a package held for the dev group alone
    bounds what the main group reads. So the requirer accounts for the
    main group's loss too -- the lock could not have been written otherwise."""
    duck_1 = ("duck", "1.0", {"sqlalchemy": ">=1.0"}, None, None, None, ["dev"])
    duck_2 = ("duck", "2.0", {"sqlalchemy": ">=1.0,<2.1"}, None, None, None, ["dev"])
    high = ("sqlalchemy", "2.1.9", None, None, None, None, ["main", "dev"])
    low = ("sqlalchemy", "2.0.58", None, None, None, None, ["main", "dev"])
    base = (duck_1, THE_BASE[2], high)
    head = (duck_2, THE_BASE[2], low)
    accounted = []
    found = check.lowered(
        check.read(a_side(tmp_path, "base", base)),
        check.read(a_side(tmp_path, "head", head)),
        accounted,
    )
    assert found == [], "the same requirer cannot account for dev and refuse for main"
    assert sorted(accounted) == [
        "sqlalchemy 2.1.9 on Python 3.12: not admitted by duck, which requires >=1.0,<2.1",
        "sqlalchemy 2.1.9 on Python 3.13: not admitted by duck, which requires >=1.0,<2.1",
    ]


def test_a_block_marked_for_one_group_on_one_python_and_for_another_on_another(
    tmp_path,
):
    """A requirer's block marked for the main group on 3.13 and for dev on
    3.12, requiring below what was locked: its requirement holds for each
    Python, on every group the package is held for."""
    marks = {"main": 'python_version == "3.13"', "dev": 'python_version == "3.12"'}
    r2 = ("r", "2.0", {"x": "<2"}, None, marks)
    r1 = ("r", "1.0", {"x": ">=2"}, None, marks)
    x2 = ("x", "2.0", None, None, None, None, ["main", "dev"])
    x1 = ("x", "1.0", None, None, None, None, ["main", "dev"])
    base = (r1,) + THE_BASE[1:2] + (x2,)
    head = (r2,) + THE_BASE[1:2] + (x1,)
    accounted = []
    assert (
        check.lowered(
            check.read(a_side(tmp_path, "base", base)),
            check.read(a_side(tmp_path, "head", head)),
            accounted,
        )
        == []
    )
    assert sorted(accounted) == [
        "x 2.0 on Python 3.12: not admitted by r, which requires <2",
        "x 2.0 on Python 3.13: not admitted by r, which requires <2",
    ]


def test_a_package_only_another_package_s_extra_names_may_leave_the_lock(tmp_path):
    """The lanes install the project's extras, and pyproject names their
    members. A package's own extras are metadata that installs nothing --
    nine packages sqlalchemy's own extras name are not in the lock. So a
    package that nothing hard requires may leave though such an extra
    names it; and such an extra excuses no loss and answers for none."""
    by_an_extra = (("a", "1.0", None, {"sql": ["orphan (>=2)"]}), ("orphan", "1.0"))
    assert lowered(tmp_path, base=by_an_extra, head=by_an_extra[:1]) == []
    head = a_bump(
        DEPENDABOT_S + (("pandas", "1.0", None, {"sql": ["sqlalchemy (>=2)"]}),),
        "pandas",
        "1.1",
    )
    assert lowered(tmp_path, base=AS_WRITTEN + head[-1:], head=head) == [THE_FINDING]


def test_a_package_pyproject_names_under_a_dead_marker_may_leave_the_lock(tmp_path):
    """The entry stands; only the range narrows. One marked for a Python
    the range no longer names is dead, and the package leaves as Poetry
    writes it; one marked for a Python still named is alive, and the
    package may not leave."""
    wide = 'python = ">=3.12,<3.14"'
    narrow = 'python = ">=3.13,<3.14"'

    def marked(python):
        return PYPROJECT.replace(
            'b = ">=1"\n',
            f'b = {{version = ">=1", markers = \'python_version == "{python}"\'}}\n',
        )

    def head_lock(pyproject):
        directory = a_side(
            tmp_path, f"head-{pyproject}", without(THE_BASE, "b", "1.0"), pyproject
        )
        (directory / "poetry.lock").write_text(
            a_lock(*without(THE_BASE, "b", "1.0")).replace(wide, narrow)
        )
        return directory

    dead = marked("3.12").replace(wide, narrow)
    assert (
        check.lowered(
            check.read(a_side(tmp_path, "base-dead", THE_BASE, marked("3.12"))),
            check.read(head_lock(dead)),
        )
        == []
    ), "marked for 3.12 alone, in a range that names 3.13 alone"
    alive = marked("3.13").replace(wide, narrow)
    assert check.lowered(
        check.read(a_side(tmp_path, "base-alive", THE_BASE, marked("3.13"))),
        check.read(head_lock(alive)),
    ) == [("b", "gone, while still named by pyproject.toml")]


#: The branch's lock with ``c``, which the standard's tables alone name.
WITH_C = THE_BASE + (("c", "1.0"),)


def named_by(line) -> str:
    """Return pyproject with ``c`` named in the standard's tables by ``line``."""
    return PYPROJECT + "[project]\ndependencies = [" + said(line) + "]\n"


def test_a_line_of_the_standard_whose_url_holds_a_semicolon_is_no_marker(tmp_path):
    """The standard reads ``c @ https://host/c;q=1`` as a package taken from
    a URL, and says nothing of the Python. Read at its first semicolon it
    was the marker ``q=1``: the gate could not read a lock that had not
    changed, and could not say a package leaving that pyproject names."""
    pyproject = named_by("c @ https://host/c;q=1")
    assert (
        lowered(
            tmp_path,
            base=WITH_C,
            head=WITH_C,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )
        == []
    )
    assert lowered(
        tmp_path,
        base=WITH_C,
        head=THE_BASE,
        pyproject=pyproject,
        head_pyproject=pyproject,
    ) == [("c", "gone, while still named by pyproject.toml")]


def test_the_marker_after_such_a_url_is_found_after_it(tmp_path):
    """A marker may follow such a URL, and where it starts is the
    standard's to say: one naming 3.13 alone keeps the package in the lock
    while 3.13 is named, and one naming no Python of the range lets it
    leave."""
    alive = named_by('c @ https://host/c;q=1 ; python_version >= "3.13"')
    assert lowered(
        tmp_path,
        base=WITH_C,
        head=THE_BASE,
        pyproject=alive,
        head_pyproject=alive,
    ) == [("c", "gone, while still named by pyproject.toml")]
    dead = named_by('c @ https://host/c;q=1 ; python_version < "3.12"')
    assert (
        lowered(
            tmp_path,
            base=WITH_C,
            head=THE_BASE,
            pyproject=dead,
            head_pyproject=dead,
        )
        == []
    )


def test_a_line_of_the_standard_that_the_standard_cannot_read_is_unreadable(tmp_path):
    """``c>=1;q=1`` is no requirement the standard knows. What cannot be
    read excuses nothing: said so, and not read as a line with no marker."""
    pyproject = named_by("c>=1;q=1")
    with pytest.raises(check.Unreadable, match="the standard cannot read: 'c>=1;q=1'"):
        lowered(
            tmp_path,
            base=WITH_C,
            head=WITH_C,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )


#: The branch's lock with ``w``, which Poetry's own tables alone name.
WITH_W = THE_BASE + (("w", "2.0"),)


def poetry_naming_w(tables) -> str:
    """Return pyproject with ``w`` named, in Poetry's own table, by a list
    of its tables -- a requirement spelled several ways, each for its
    Python."""
    return PYPROJECT.replace(
        'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n',
        'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n'
        "w = [\n"
        + "".join(
            f'    {{version = ">=1", markers = {said(marker)}}},\n' for marker in tables
        )
        + "]\n",
    )


def test_a_list_of_poetry_s_own_tables_is_read_as_its_tables(tmp_path):
    """Poetry's own tables spell a requirement several ways, each for its
    Python, as a list of tables. Each is read as a table of Poetry's --
    the sixth review found them handed to the standard's reader as lines,
    which made a lock that had not changed exit 2. One naming a Python of
    the range keeps the package in the lock; one naming none lets it
    leave."""
    pyproject = poetry_naming_w(
        ['python_version == "3.14"', 'python_version == "3.12"']
    )
    assert (
        lowered(
            tmp_path,
            base=WITH_W,
            head=WITH_W,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )
        == []
    )
    assert lowered(
        tmp_path,
        base=WITH_W,
        head=THE_BASE,
        pyproject=pyproject,
        head_pyproject=pyproject,
    ) == [("w", "gone, while still named by pyproject.toml")]
    for_none = poetry_naming_w(['python_version == "3.14"'])
    assert (
        lowered(
            tmp_path,
            base=WITH_W,
            head=THE_BASE,
            pyproject=for_none,
            head_pyproject=for_none,
        )
        == []
    )


def test_a_line_of_the_standard_s_under_an_extra_s_table_is_read_by_the_reader(
    tmp_path,
):
    """The standard's tables are `project` and each of its extras. Under an
    extra's, a line is read by the standard's reader as it is under
    `project`: a URL that holds a semicolon is no marker -- the eighth
    review found this edge read rightly and held by no test."""
    pyproject = PYPROJECT + (
        "[project.optional-dependencies]\nsql = ["
        + said("c @ https://host/c;q=1")
        + "]\n"
    )
    assert (
        lowered(
            tmp_path,
            base=WITH_C,
            head=WITH_C,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )
        == []
    )
    assert (
        lowered(
            tmp_path,
            base=WITH_W,
            head=THE_BASE,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )
        == []
    )


def test_a_poetry_group_named_like_a_table_of_the_standard_s_is_poetry_s(tmp_path):
    """A Poetry group is `group:<its name>`, whatever the name: one called
    `project`, and one called `extra:x`, hold Poetry's ranges, and are read
    as Poetry's -- not as the standard's lines, which a bare range is not."""
    pyproject = PYPROJECT + (
        "\n[tool.poetry.group.project.dependencies]\n"
        'w = [">=1", ">=2"]\n'
        '\n[tool.poetry.group."extra:x".dependencies]\n'
        'v = [">=1"]\n'
    )
    both = WITH_W + (("v", "1.0"),)
    assert (
        lowered(
            tmp_path,
            base=both,
            head=both,
            pyproject=pyproject,
            head_pyproject=pyproject,
        )
        == []
    )
    assert lowered(
        tmp_path,
        base=both,
        head=THE_BASE,
        pyproject=pyproject,
        head_pyproject=pyproject,
    ) == [
        ("v", "gone, while still named by pyproject.toml"),
        ("w", "gone, while still named by pyproject.toml"),
    ]


def test_every_line_of_a_list_is_read_before_any_is_judged():
    """A line that cannot be read is said so, wherever it stands in the
    list: before a line that lives, after one, and after one that is
    dead. And a line that lives names the package, whatever a dead one
    beside it says."""
    live = 'c>=1 ; python_version >= "3.12"'
    dead = 'c>=1 ; python_version < "3.12"'
    pythons = ["3.12", "3.13"]
    for entry in ([live, "c>=1;"], ["c>=1;", live], [dead, "c>=1;"]):
        with pytest.raises(check.Unreadable, match="the standard cannot read: 'c>=1;'"):
            check.lives(entry, pythons, standard=True)
    assert check.lives([dead, live], pythons, standard=True)
    assert check.lives([live, dead], pythons, standard=True)
    assert not check.lives(
        [dead, 'c>=1 ; python_version == "3.14"'], pythons, standard=True
    )


def test_a_list_of_poetry_s_own_ranges_is_read_as_ranges(tmp_path):
    """Poetry's reader takes a requirement spelled several ways as a list
    of bare ranges too, though its documentation does not describe it: two
    constraints, with no marker. Read by the table each list comes from,
    they are ranges of Poetry's; read as lines of the standard's, the gate
    could not read a lock that had not changed. A range of Poetry's names
    every Python of the range."""
    bare = PYPROJECT.replace(
        'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n',
        'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n'
        'w = [">=1", ">=2"]\n',
    )
    assert bare != PYPROJECT, "the edit happened"
    assert (
        lowered(
            tmp_path,
            base=WITH_W,
            head=WITH_W,
            pyproject=bare,
            head_pyproject=bare,
        )
        == []
    )
    assert lowered(
        tmp_path,
        base=WITH_W,
        head=THE_BASE,
        pyproject=bare,
        head_pyproject=bare,
    ) == [("w", "gone, while still named by pyproject.toml")]


def test_a_withdrawal_in_one_group_is_no_withdrawal_while_another_requirer_stands(
    tmp_path,
):
    """The main group's requirer drops the package and the dev group's
    stands: on each Python something still requires it, and the main
    group's loss is refused."""
    main_only = ("main-only", "1.0", {"p": ">=1"}, None, None, None, ["main"])
    dev_only = ("dev-only", "1.0", {"p": ">=1"}, None, None, None, ["dev"])
    base = (main_only, dev_only, ("p", "1.0", None, None, None, None, ["main", "dev"]))
    head = (
        ("main-only", "2.0", None, None, None, None, ["main"]),
        dev_only,
        ("p", "1.0", None, None, None, None, ["dev"]),
    )
    assert lowered(tmp_path, base=base, head=head) == [
        ("p", "1.0 is gone in the main group, and nothing left")
    ]


def test_the_withdrawal_names_only_the_requirer_that_withdrew(tmp_path):
    """On 3.13 one requirer withdrew the package; another, locked for 3.12
    alone, never required it there and is not named."""
    base = (
        ("r1", "1.0", {"p": ">=1"}, None, None, None, ["main"]),
        ("r12", "1.0", {"p": ">=1"}, None, {"main": 'python_version == "3.12"'}),
        ("p", "1.0", None, None, None, None, ["main"]),
    )
    head = (
        ("r12", "1.0", {"p": ">=1"}, None, {"main": 'python_version == "3.12"'}),
        ("p", "1.0", None, None, {"main": 'python_version == "3.12"'}, None, ["main"]),
    )
    head = (("r1", "2.0"),) + head
    accounted = []
    assert (
        check.lowered(
            check.read(a_side(tmp_path, "base", base)),
            check.read(a_side(tmp_path, "head", head)),
            accounted,
        )
        == []
    )
    assert accounted == [
        "p 1.0 on Python 3.13: nothing requires it there; what did -- r1 -- "
        "requires it there no more"
    ]


def test_a_requirement_spelled_as_text_with_a_dead_marker_is_dead():
    """A Poetry table, a list of them, a text with its marker after `;`:
    each is read for whether it names the package for a Python."""
    assert check.lives("p>=1", ["3.13"])
    assert check.lives("p>=1; python_version == '3.13'", ["3.13"])
    assert not check.lives("p>=1; python_version == '3.12'", ["3.13"])
    assert not check.lives(["p>=1; python_version == '3.12'"], ["3.13"], True)
    assert check.lives(["p>=1; python_version == '3.12'"], ["3.12", "3.13"], True)
    assert not check.lives(
        {"version": ">=1", "markers": 'python_version == "3.12"'}, ["3.13"]
    )


def test_where_a_version_is_lost_is_said_as_it_is():
    """The message of a loss: nothing for everywhere; the Pythons, or the
    groups, that share one; and where Python and group are paired
    differently -- a shape Poetry does not write, but one the reading is
    given -- each pair."""
    x = {"name": "x", "version": "1.0", "groups": ["main", "dev"]}
    pythons = ["3.12", "3.13"]
    everywhere = {(p, g) for p in pythons for g in ("main", "dev")}
    assert check.where_lost(everywhere, pythons, [x]) == ""
    assert (
        check.where_lost({("3.13", "main"), ("3.13", "dev")}, pythons, [x])
        == " for Python 3.13"
    )
    assert (
        check.where_lost({("3.12", "dev"), ("3.13", "dev")}, pythons, [x])
        == " in the dev group"
    )
    assert (
        check.where_lost({("3.12", "dev")}, pythons, [x])
        == " for Python 3.12 in the dev group"
    )
    assert (
        check.where_lost({("3.12", "main"), ("3.13", "dev")}, pythons, [x])
        == " for Python 3.12 in the main group and for Python 3.13 in the dev group"
    )


def test_a_version_nothing_requires_there_is_accounted_like_a_forced_one(tmp_path):
    """The withdrawn-requirement excuse was silent where the other names
    its requirer. It says now whose requirement stopped holding."""
    base = (("r", "1.0", {"p": ">=1"}), ("p", "1.0"))
    head = (
        ("r", "2.0", {"p": {"version": ">=1", "markers": 'python_version == "3.12"'}}),
        ("p", "1.0", None, None, {"main": 'python_version == "3.12"'}),
    )
    directory = a_side(tmp_path, "head", head)
    accounted = []
    assert (
        check.lowered(
            check.read(a_side(tmp_path, "base", base)), check.read(directory), accounted
        )
        == []
    )
    assert accounted == [
        "p 1.0 on Python 3.13: nothing requires it there; what did -- r -- "
        "requires it there no more"
    ]


def test_a_requirement_that_still_holds_there_is_no_withdrawal(tmp_path):
    """Read straight: what required a package there and still does is not
    withdrawn, whoever else let go."""
    an_entry = (">=1", (("*", None),), None)
    old = {"p": {"r1": {an_entry}, "r2": {an_entry}}}
    new = {"p": {"r2": {an_entry}}}
    assert check.withdrawn_there(old, new, "p", "3.12") == {"r1"}
    assert check.withdrawn_there(new, new, "p", "3.12") == set()


def test_what_another_package_still_requires_there_is_not_withdrawn(tmp_path):
    """Two requirers, one letting go and one standing: nothing was
    withdrawn where the standing one still requires the package."""
    base = (("r1", "1.0", {"p": ">=1"}), ("r2", "1.0", {"p": ">=1"}), ("p", "1.0"))
    head = (
        ("r1", "2.0"),
        ("r2", "1.0", {"p": ">=1"}),
        ("p", "1.0", None, None, {"main": 'python_version == "3.12"'}),
    )
    assert lowered(tmp_path, base=base, head=head) == [
        ("p", "1.0 is gone for Python 3.13, and nothing left")
    ]


@pytest.mark.parametrize(
    "marker",
    [
        'platform_python_implementation == "PyPy"',
        'implementation_name == "pypy"',
    ],
)
def test_a_marker_naming_an_implementation_is_read_for_more_than_cpython(
    tmp_path, marker
):
    base = (("a", "1.0", {"x": ">=1"}), ("x", "2.0", None, None, {"main": marker}))
    head = (("a", "1.0", {"x": ">=1"}), ("x", "1.0", None, None, {"main": marker}))
    assert [package for package, _ in lowered(tmp_path, base=base, head=head)] == ["x"]


def test_a_pre_release_version_is_judged_by_the_range_as_the_range_says(tmp_path):
    """A locked pre-release is asked of a requirer's range as any version
    is: `>=2.0` admits `2.1.9rc1`, and a requirer spelling it forces
    nothing; `>=2.2` does not, and forces the loss."""
    assert check.admits((">=2.0", None), "2.1.9rc1") and not check.admits(
        (">=2.2", None), "2.1.9rc1"
    )
    head = without(THE_BASE[:4], "a", "1.0") + (("a", "2.0", {"sqlalchemy": ">=2.2"}),)
    assert lowered(tmp_path, head=head) == []


# ---------------------------------------------------------------- the command


def test_the_command_says_what_was_lowered_and_fails(tmp_path, capsys):
    base = a_side(tmp_path, "base", AS_WRITTEN)
    head = a_side(tmp_path, "head", DEPENDABOT_S)

    assert check.main(["--base", str(base), "--head", str(head)]) == check.LOWERED

    assert capsys.readouterr().out.splitlines() == [
        "poetry.lock lowers what the change did not ask for:",
        "  sqlalchemy -- 2.1.9 is gone for Python 3.13, and 2.0.58 left",
        "Nothing in pyproject.toml asks for it, and no package that requires it changed what it requires of it.",
    ]


def test_the_command_is_quiet_when_nothing_was_lowered(tmp_path, capsys):
    base = a_side(tmp_path, "base", THE_BASE)
    head = a_side(tmp_path, "head", THE_BASE + (("new", "0.1.0"),))

    assert check.main(["--base", str(base), "--head", str(head)]) == check.CLEAN

    said = capsys.readouterr()
    assert said.out.strip() == (
        "The lock lowers no package the change did not ask for (6 packages read)."
    ), "the count is the change's, of its blocks: the branch's lock holds five"
    assert said.err == ""


def test_a_file_that_is_not_there_cannot_be_read(tmp_path, capsys):
    """The file that is missing is named, whichever of the two it is."""
    base = a_side(tmp_path, "base", THE_BASE)
    head = tmp_path / "head"
    head.mkdir()

    assert check.main(["--base", str(base), "--head", str(head)]) == check.USAGE

    said = capsys.readouterr()
    assert said.out == ""
    assert "cannot read the lock on both sides" in said.err
    assert "pyproject.toml" in said.err

    shutil.copy(base / "pyproject.toml", head / "pyproject.toml")
    assert check.main(["--base", str(base), "--head", str(head)]) == check.USAGE

    said = capsys.readouterr()
    assert said.out == ""
    assert (
        "cannot read the lock on both sides" in said.err and "poetry.lock" in said.err
    )


def test_a_file_that_is_not_toml_cannot_be_read(tmp_path):
    base = a_side(tmp_path, "base", THE_BASE)
    (tmp_path / "base" / "poetry.lock").write_text("[[[not toml")
    with pytest.raises(check.Unreadable):
        check.read(base)


def test_a_lock_with_no_packages_is_a_lock(tmp_path, capsys):
    empty = tmp_path / "empty"
    empty.mkdir()
    (empty / "pyproject.toml").write_text(PYPROJECT)
    (empty / "poetry.lock").write_text("")

    assert check.main(["--base", str(empty), "--head", str(empty)]) == check.CLEAN

    assert "(0 packages read)" in capsys.readouterr().out


def test_a_lock_whose_packages_are_no_list_cannot_be_read(tmp_path, capsys):
    broken = tmp_path / "broken"
    broken.mkdir()
    (broken / "pyproject.toml").write_text(PYPROJECT)
    (broken / "poetry.lock").write_text('package = "none"\n')

    assert check.main(["--base", str(broken), "--head", str(broken)]) == check.USAGE

    assert "holds no list of packages" in capsys.readouterr().err


def test_without_the_packaging_package_nothing_can_be_read(
    tmp_path, capsys, monkeypatch
):
    base = a_side(tmp_path, "base", THE_BASE)
    monkeypatch.setattr(check, "Version", None)

    assert check.main(["--base", str(base), "--head", str(base)]) == check.USAGE

    assert "the packaging package is not installed" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("block", "why"),
    [
        (("x", "1.0", None, None, "python_version =="), "the marker"),
        (("x", "1.0", None, None, None, ">=three"), "the range"),
    ],
)
def test_what_does_not_read_cannot_be_read(tmp_path, block, why):
    side = a_side(tmp_path, "one", (block,))
    with pytest.raises(check.Unreadable, match=why):
        check.read(side) and check.lowered(check.read(side), check.read(side))


def test_a_python_range_naming_no_python_cannot_be_read(tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    (other / "pyproject.toml").write_text(PYPROJECT.replace("3.12,<3.14", "4.0,<4.1"))
    (other / "poetry.lock").write_text(
        a_lock(*THE_BASE).replace("3.12,<3.14", "4.0,<4.1")
    )
    with pytest.raises(check.Unreadable, match="names no Python"):
        check.pythons(*check.read(other))


# --------------------------------------------------------------- the workflow


def the_step():
    """Return the gate's step of the public lane's lint job."""
    job = yaml.safe_load(LANE.read_text(encoding="utf-8"))["jobs"]["lint"]
    return job, next(
        step
        for step in job["steps"]
        if step.get("name") == "No quiet downgrade in the lock"
    )


def test_the_public_lane_s_lint_holds_the_lock_to_the_branch_s():
    job, step = the_step()
    names = [step.get("name") for step in job["steps"]]
    assert (
        step["if"] == "github.event_name == 'pull_request'"
    ), "a push has no branch to be held to"
    assert step["env"] == {
        "BASE": "${{ github.base_ref }}"
    }, "the branch's name goes to the script as a variable, not into its text"
    for line in (
        'git show "origin/$BASE:pyproject.toml" > base/pyproject.toml',
        'git show "origin/$BASE:poetry.lock" > base/poetry.lock',
        "poetry run python scripts/check_lock.py --base base --head .",
    ):
        assert line in step["run"], line
    assert "${{" not in step["run"], "nothing of the event is spliced into the script"
    assert names.index("No quiet downgrade in the lock") == (
        names.index("Install dependencies") + 1
    ), "it runs in the environment the job installed, and before anything else reads it"
    checkout = next(
        step for step in job["steps"] if "actions/checkout" in step.get("uses", "")
    )
    assert (
        checkout["with"]["fetch-depth"] == 0
    ), "the branch's files come from what the checkout fetched"
    assert (
        checkout["with"]["persist-credentials"] is False
    ), "and nothing is fetched after it"


def a_repository(tmp_path, pr_files=DEPENDABOT / "after"):
    """Return a checkout whose origin is a bare repository: ``main`` holds
    the fixture's branch-side files and the script, and ``pr`` the files
    of ``pr_files`` -- Dependabot's side, unless given others."""
    origin, root = tmp_path / "origin.git", tmp_path / "checkout"
    subprocess.run(["git", "init", "--bare", "-q", str(origin)], check=True)
    root.mkdir()

    def git(*argv):
        return subprocess.run(
            ["git", "-C", str(root), *argv], check=True, capture_output=True, text=True
        )

    git("init", "-q", "-b", "main")
    git("config", "user.name", "Tests")
    git("config", "user.email", "tests@example.invalid")
    shutil.copytree(DEPENDABOT / "before", root, dirs_exist_ok=True)
    (root / "scripts").mkdir()
    shutil.copy(SCRIPT, root / "scripts" / "check_lock.py")
    git("add", ".")
    git("commit", "-q", "-m", "the branch")
    git("remote", "add", "origin", str(origin))
    git("push", "-q", "-u", "origin", "main")
    git("checkout", "-q", "-b", "pr")
    for kept in ("pyproject.toml", "poetry.lock"):
        shutil.copy(pr_files / kept, root / kept)
    git("commit", "-qam", "the change")
    return root, git


def the_step_as_the_runner_holds_it():
    """The step's own script, on the base branch ``main``, with this Python."""
    _, step = the_step()
    stood = "export BASE=main\n" + step["run"].replace(
        "poetry run python", sys.executable
    )
    assert stood != step["run"]
    return stood


def test_the_step_refuses_dependabot_s_change_in_a_real_repository(
    tmp_path, monkeypatch
):
    root, _ = a_repository(tmp_path)
    monkeypatch.chdir(root)

    done = subprocess.run(
        ["bash", "-e", "-c", the_step_as_the_runner_holds_it()],
        capture_output=True,
        text=True,
    )

    assert done.returncode == 1, done.stderr
    assert (
        "  sqlalchemy -- 2.1.9 is gone for Python 3.13, and 2.0.58 left" in done.stdout
    )
    assert (root / "base" / "poetry.lock").read_text() == (
        DEPENDABOT / "before" / "poetry.lock"
    ).read_text(), "the branch's lock, as the origin holds it"


def test_the_step_passes_a_change_that_lowers_nothing(tmp_path, monkeypatch):
    raised = tmp_path / "raised"
    shutil.copytree(DEPENDABOT / "before", raised)
    text = (raised / "poetry.lock").read_text()
    old = 'name = "pandas"\nversion = "3.1.2"'
    assert text.count(old) == 1
    (raised / "poetry.lock").write_text(
        text.replace(old, 'name = "pandas"\nversion = "3.1.3"')
    )
    root, _ = a_repository(tmp_path, pr_files=raised)
    monkeypatch.chdir(root)

    done = subprocess.run(
        ["bash", "-e", "-c", the_step_as_the_runner_holds_it()],
        capture_output=True,
        text=True,
    )

    assert done.returncode == 0, done.stderr + done.stdout
    assert "lowers no package the change did not ask for" in done.stdout
