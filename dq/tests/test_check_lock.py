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

#: What the gate says of it, on either form.
THE_FINDING = ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58 left")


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
            # A block marked per group lists those groups, as a lock of version 2.1 does.
            held = (
                listed
                if listed is not None
                else list(markers) if isinstance(markers, dict) else None
            )
            if held is not None:
                block += "groups = [" + ", ".join(said(group) for group in held) + "]\n"
        if dependencies:
            block += "[package.dependencies]\n"
            for key, value in dependencies.items():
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
    assert lowered(tmp_path, head=without(THE_BASE, "b", "1.0")) == []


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
        ("aaa", "1.0", {"zzz": ">=1"}),
        ("aaa", "2.0", {"zzz": ">=1"}),
        ("zzz", "1.0"),
    )
    assert lowered(tmp_path, base=base, head=(base[0],)) == [
        ("aaa", "2.0 is gone, and 1.0 left"),
        ("zzz", "gone, while still required by aaa"),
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
    assert lowered(tmp_path, base=AS_WRITTEN) == []


def test_dependabot_s_deletion_is_refused_for_the_python_that_lost(tmp_path):
    assert lowered(tmp_path, base=AS_WRITTEN, head=AS_WRITTEN[:4]) == [THE_FINDING]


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
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58, 2.1.9 left")
    ]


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
        ("sqlalchemy", "2.1.9 is gone for Python 3.13, and 2.0.58, 2.1.9 left")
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
        ("x", "2.0 is gone for Python 3.13, and 1.0 left")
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
    assert check.lowered(base, check.read(still)) == [THE_FINDING]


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
        "a": ["a>=1"],
        "b": ["b>=1"],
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


def test_an_extra_never_requires(tmp_path):
    """An extra nobody enables installs nothing: it does not keep a package
    in the lock, and it does not answer for the package's loss."""
    by_an_extra = (("a", "1.0", None, {"sql": ["sqlalchemy (>=2)"]}),)
    assert lowered(tmp_path, base=by_an_extra + THE_BASE[2:], head=by_an_extra) == []
    head = a_bump(
        DEPENDABOT_S + (("pandas", "1.0", None, {"sql": ["sqlalchemy (>=2)"]}),),
        "pandas",
        "1.1",
    )
    assert lowered(tmp_path, base=AS_WRITTEN + head[-1:], head=head) == [THE_FINDING]


def test_a_dependency_an_extra_gates_is_no_requirement(tmp_path):
    """``optional = true`` is a dependency an extra lets in: not a hard one."""
    gated = {"sqlalchemy": {"version": ">=2.0", "optional": True}}
    assert (
        lowered(
            tmp_path,
            base=(("a", "1.0", gated),) + THE_BASE[2:],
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
    ) == {"greenlet": {"sqlalchemy": {(">=1", None)}}}


def test_a_requirer_only_on_one_side_is_read(tmp_path):
    """One package requires greenlet on the branch and another after the
    change: both are read, and neither is lost sight of."""
    base = (("a", "1.0", {"greenlet": ">=1"}), ("greenlet", "3.5.6"))
    head = (("c", "1.0", {"greenlet": ">=1"}),)
    assert lowered(tmp_path, base=base, head=head) == [
        ("greenlet", "gone, while still required by c")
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
        pytest.skip("the lock holds no package in two versions")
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
