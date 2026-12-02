# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The gate that holds a change to ``poetry.lock`` to the branch's.

A lane is green on whatever lock it is handed, and ``poetry check --lock``
compares pyproject's hash alone. On 2026-12-02 three pull requests each
dropped the lock's ``sqlalchemy 2.1.9`` -- the release Python 3.13 is
given -- and every lane was green (SPEC-009). So the public lane's lint
job reads the lock against the branch's: no package may be lowered that
the change did not ask for. These tests hold the reading to what it is
for, on locks written for each rule, on the repository's own lock, and on
the step as the workflow holds it, run in a real repository.
"""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPOSITORY_ROOT / "scripts" / "check_lock.py"
LANE = REPOSITORY_ROOT / ".github" / "workflows" / "ci.yml"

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

#: The branch's lock: ``a`` requires sqlalchemy, which requires greenlet,
#: and sqlalchemy is locked twice, each for its own Python.
THE_BASE = (
    ("a", "1.0", {"sqlalchemy": ">=2.0"}),
    ("b", "1.0"),
    ("greenlet", "3.5.6"),
    ("sqlalchemy", "2.0.58", {"greenlet": ">=1"}),
    ("sqlalchemy", "2.1.9", {"greenlet": ">=1"}),
)

#: What Dependabot made of it: the newer sqlalchemy deleted.
COLLAPSED = THE_BASE[:4]


def load():
    spec = importlib.util.spec_from_file_location("check_lock", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check = load()


def a_lock(*packages):
    """Return a lock holding ``packages``: ``(name, version, dependencies, extras)``."""
    blocks = []
    for name, version, *rest in packages:
        dependencies, extras = (rest + [{}, {}])[:2]
        block = f'[[package]]\nname = "{name}"\nversion = "{version}"\n'
        if dependencies:
            block += "[package.dependencies]\n"
            block += "".join(
                f'{key} = "{value}"\n' for key, value in dependencies.items()
            )
        if extras:
            block += "[package.extras]\n"
            block += "".join(
                f'{key} = [{", ".join(chr(34) + value + chr(34) for value in values)}]\n'
                for key, values in extras.items()
            )
        blocks.append(block)
    return "\n".join(blocks) + '\n[metadata]\nlock-version = "2.1"\n'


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


# ------------------------------------------------------------- the reading


def test_a_change_that_lowers_nothing_lowers_nothing(tmp_path):
    assert lowered(tmp_path) == []


def test_a_version_gone_with_an_older_one_left_is_a_downgrade(tmp_path):
    """What Dependabot did to this repository: the lock's sqlalchemy for
    Python 3.13 deleted, and the one for 3.12 left to serve both."""
    assert lowered(tmp_path, head=COLLAPSED) == [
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


def test_a_package_still_required_may_not_go(tmp_path):
    assert lowered(tmp_path, head=without(THE_BASE, "greenlet", "3.5.6")) == [
        ("greenlet", "gone, while sqlalchemy still requires it")
    ]


def test_pyproject_may_ask_for_a_lower_version(tmp_path):
    """A pin lowered on purpose: the package's own entry says so."""
    asking = PYPROJECT.replace('{ version = ">=2.0,<2.2", optional = true }', '"<2.1"')
    assert lowered(tmp_path, head=COLLAPSED, head_pyproject=asking) == []


def test_pyproject_may_drop_a_package_and_what_came_with_it(tmp_path):
    without_it = PYPROJECT.replace(
        'sqlalchemy = { version = ">=2.0,<2.2", optional = true }\n', ""
    )
    head = tuple(
        package for package in COLLAPSED if package[0] not in ("sqlalchemy", "greenlet")
    )
    assert lowered(tmp_path, head=head, head_pyproject=without_it) == []


def test_a_requirer_that_changed_version_answers_for_it(tmp_path):
    """A package was updated, and what it requires went down with it: the
    update's doing, and the update was asked for."""
    head = without(COLLAPSED, "a", "1.0") + (
        ("a", "2.0", {"sqlalchemy": ">=2.0,<2.1"}),
    )
    assert lowered(tmp_path, head=head) == []


def test_a_requirer_that_gained_no_version_excuses_nothing(tmp_path):
    """A requirement tightened while its package gained no version: that
    is not an update, and answers for nothing."""
    head = without(COLLAPSED, "a", "1.0") + (
        ("a", "1.0", {"sqlalchemy": ">=2.0,<2.1"}),
    )
    assert lowered(tmp_path, head=head) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_a_requirer_that_only_lost_a_version_answers_for_nothing(tmp_path):
    """What a collapsed package requires went with it -- here greenlet,
    which only sqlalchemy required. The collapse is no update of
    sqlalchemy's, and excuses nothing."""
    head = without(COLLAPSED, "greenlet", "3.5.6")
    assert lowered(tmp_path, head=head) == [
        ("greenlet", "gone, while sqlalchemy still requires it"),
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left"),
    ]


def test_versions_are_read_as_versions(tmp_path):
    """2.10.0 is above 2.9.9, which text alone would not know."""
    base, head = (("a", "1.0"), ("sqlalchemy", "2.9.9")), (
        ("a", "1.0"),
        ("sqlalchemy", "2.10.0"),
    )
    assert lowered(tmp_path, base=base, head=head) == []


def test_versions_that_read_as_no_version_are_compared_as_written(tmp_path):
    """What does not read as a version cannot be ordered: the same text is
    the same version, and any other text is another one."""
    base = (("x", "3.5.9-custom"),)
    head = (("x", "3.5.9-other"),)
    assert lowered(tmp_path, base=base, head=head) == [
        ("x", "3.5.9-custom is gone, and 3.5.9-other left")
    ]
    assert lowered(tmp_path, base=base, head=base) == []


def test_each_package_lowered_is_said_once_with_all_it_lost(tmp_path):
    base = THE_BASE + (("sqlalchemy", "2.2.0", {"greenlet": ">=1"}),)
    head = without(COLLAPSED, "greenlet", "3.5.6")
    assert lowered(tmp_path, base=base, head=head) == [
        ("greenlet", "gone, while sqlalchemy still requires it"),
        ("sqlalchemy", "2.1.9, 2.2.0 are gone, and 2.0.58 left"),
    ]


def test_the_repository_s_own_lock_as_dependabot_left_it(tmp_path):
    """Not a lock written for the test: the repository's, with all but the
    lowest version of a package it holds twice deleted -- the change
    Dependabot makes. Skipped the day the lock holds no package in two
    versions."""
    base = check.read(REPOSITORY_ROOT)
    doubled = [
        name for name, found in check.versions(base[1]).items() if len(found) > 1
    ]
    if not doubled:
        pytest.skip("the lock holds no package in two versions")
    name = doubled[0]
    kept = (REPOSITORY_ROOT / "poetry.lock").read_text(encoding="utf-8")
    head = tmp_path / "head"
    head.mkdir()
    shutil.copy(REPOSITORY_ROOT / "pyproject.toml", head / "pyproject.toml")
    (head / "poetry.lock").write_text(
        without_all_but_the_lowest(kept, name), encoding="utf-8"
    )

    found = check.lowered(base, check.read(head))

    ordered = sorted(check.versions(base[1])[name], key=check.Version)
    lost, left = ordered[1:], ordered[:1]
    assert found == [
        (
            name,
            f"{check.spelled(lost)} {check.is_are(lost)} gone, and {check.spelled(left)} left",
        )
    ]


def without_all_but_the_lowest(text, name):
    """Return the lock's text without every block of ``name`` but the lowest."""
    header, *blocks = text.split("[[package]]\n")
    of_the_name = [block for block in blocks if block.startswith(f'name = "{name}"\n')]
    version_of = {block: block.splitlines()[1].split('"')[1] for block in of_the_name}
    lowest = min(version_of, key=lambda block: check.Version(version_of[block]))
    kept = [header] + [
        block for block in blocks if block not in version_of or block is lowest
    ]
    return "[[package]]\n".join(kept)


def test_poetry_s_standard_tables_are_read(tmp_path):
    """A project on the standard tables names its packages inside
    requirement strings; a pin lowered there is asked for too."""
    old = '[project]\ndependencies = ["sqlalchemy>=2.0,<2.2", "a>=1"]\n'
    new = '[project]\ndependencies = ["sqlalchemy>=2.0,<2.1", "a>=1"]\n'
    assert lowered(tmp_path, head=COLLAPSED, pyproject=old, head_pyproject=new) == []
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
        ("green-let", "gone, while a still requires it")
    ]
    assert (
        check.canonical("SQLAlchemy") == check.canonical("sqlalchemy") == "sqlalchemy"
    )
    assert check.canonical("sql_alchemy") == "sql-alchemy" != "sqlalchemy"


def test_a_package_does_not_answer_for_its_own_downgrade(tmp_path):
    """The repository's sqlalchemy names itself in an extra -- ``mypy =
    ["sqlalchemy[mypy] (>=2)"]`` -- and so, by version alone, changed
    whenever it was lowered. That is no requirement on it."""
    naming_itself = (
        "sqlalchemy",
        "2.1.9",
        {"greenlet": ">=1"},
        {"mypy": ["sqlalchemy[mypy] (>=2)"]},
    )
    base = THE_BASE[:4] + (naming_itself,)
    assert lowered(tmp_path, base=base, head=COLLAPSED) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]
    assert check.requiring(
        check.read(a_side(tmp_path, "one", (naming_itself,)))[1]
    ) == {"greenlet": {"sqlalchemy"}}


def test_each_locked_version_is_kept(tmp_path):
    assert check.versions(check.read(a_side(tmp_path, "one", THE_BASE))[1]) == {
        "a": {"1.0"},
        "b": {"1.0"},
        "greenlet": {"3.5.6"},
        "sqlalchemy": {"2.0.58", "2.1.9"},
    }


def test_a_pin_lowered_in_a_group_is_asked_for_too(tmp_path):
    """A development group's pin is pyproject's word like any other's."""
    grouped = PYPROJECT + '\n[tool.poetry.group.dev.dependencies]\nb = ">=1"\n'
    asking = PYPROJECT + '\n[tool.poetry.group.dev.dependencies]\nb = "<1"\n'
    head = without(THE_BASE, "b", "1.0") + (("b", "0.9.0"),)
    assert lowered(tmp_path, head=head, pyproject=grouped, head_pyproject=asking) == []
    assert lowered(tmp_path, head=head, pyproject=grouped) == [
        ("b", "1.0 is gone, and 0.9.0 left")
    ]


def test_requirements_spelled_in_another_order_are_no_change(tmp_path):
    """One package constrained twice in the standard tables, for two
    Pythons: the same two requirements in another order ask for nothing."""
    first = "sqlalchemy>=2,<2.2; python_version < '3.13'"
    second = "sqlalchemy>=2,<2.3; python_version >= '3.13'"
    old = f'[project]\ndependencies = ["{first}", "{second}"]\n'
    new = f'[project]\ndependencies = ["{second}", "{first}"]\n'
    assert lowered(tmp_path, head=COLLAPSED, pyproject=old, head_pyproject=new) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


def test_an_extra_is_a_requirement(tmp_path):
    base = (("a", "1.0", {}, {"dask": ["dask (>=1)"]}), ("dask", "1.0"))
    assert lowered(tmp_path, base=base, head=(base[0],)) == [
        ("dask", "gone, while a still requires it")
    ]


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


def test_a_pin_lowered_in_an_extra_is_asked_for_too(tmp_path):
    """The standard tables' optional dependencies are pyproject's word
    like any other's."""
    old = (
        '[project]\ndependencies = ["a>=1"]\n[project.optional-dependencies]\n'
        'sql = ["sqlalchemy>=2.0,<2.2"]\n'
    )
    new = (
        '[project]\ndependencies = ["a>=1"]\n[project.optional-dependencies]\n'
        'sql = ["sqlalchemy>=2.0,<2.1"]\n'
    )
    assert lowered(tmp_path, head=COLLAPSED, pyproject=old, head_pyproject=new) == []
    assert lowered(tmp_path, head=COLLAPSED, pyproject=old, head_pyproject=old) == [
        ("sqlalchemy", "2.1.9 is gone, and 2.0.58 left")
    ]


# ---------------------------------------------------------------- the command


def test_the_command_says_what_was_lowered_and_fails(tmp_path, capsys):
    base = a_side(tmp_path, "base", THE_BASE)
    head = a_side(tmp_path, "head", COLLAPSED)

    assert check.main(["--base", str(base), "--head", str(head)]) == check.LOWERED

    assert capsys.readouterr().out.splitlines() == [
        "poetry.lock lowers what the change did not ask for:",
        "  sqlalchemy -- 2.1.9 is gone, and 2.0.58 left",
        "Nothing in pyproject.toml asks for it, and no package that requires it changed.",
    ]


def test_the_command_is_quiet_when_nothing_was_lowered(tmp_path, capsys):
    base = a_side(tmp_path, "base", THE_BASE)
    head = a_side(tmp_path, "head", THE_BASE + (("new", "0.1.0"),))

    assert check.main(["--base", str(base), "--head", str(head)]) == check.CLEAN

    said = capsys.readouterr()
    assert said.out.strip() == (
        "The lock lowers no package the change did not ask for (5 packages read)."
    ), "the count is the change's: the branch's lock holds four"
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
    for line in (
        'git show "origin/${{ github.base_ref }}:pyproject.toml" > base/pyproject.toml',
        'git show "origin/${{ github.base_ref }}:poetry.lock" > base/poetry.lock',
        "poetry run python scripts/check_lock.py --base base --head .",
    ):
        assert line in step["run"], line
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


def a_repository(tmp_path):
    """Return a checkout whose origin is a bare repository: ``main`` holds
    the branch's files, and ``pr`` the collapsed lock."""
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
    (root / "pyproject.toml").write_text(PYPROJECT)
    (root / "poetry.lock").write_text(a_lock(*THE_BASE))
    (root / "scripts").mkdir()
    shutil.copy(SCRIPT, root / "scripts" / "check_lock.py")
    git("add", ".")
    git("commit", "-q", "-m", "the branch")
    git("remote", "add", "origin", str(origin))
    git("push", "-q", "-u", "origin", "main")
    git("checkout", "-q", "-b", "pr")
    (root / "poetry.lock").write_text(a_lock(*COLLAPSED))
    git("commit", "-qam", "the collapse")
    return root, git


def the_step_as_the_runner_holds_it():
    """The step's own script, on the base branch ``main``, with this Python."""
    _, step = the_step()
    stood = (
        step["run"]
        .replace("${{ github.base_ref }}", "main")
        .replace("poetry run python", sys.executable)
    )
    assert stood != step["run"]
    return stood


def test_the_step_refuses_the_collapse_in_a_real_repository(tmp_path, monkeypatch):
    root, _ = a_repository(tmp_path)
    monkeypatch.chdir(root)

    done = subprocess.run(
        ["bash", "-e", "-c", the_step_as_the_runner_holds_it()],
        capture_output=True,
        text=True,
    )

    assert done.returncode == 1, done.stderr
    assert "  sqlalchemy -- 2.1.9 is gone, and 2.0.58 left" in done.stdout
    assert (root / "base" / "poetry.lock").read_text() == a_lock(
        *THE_BASE
    ), "the branch's lock, as the origin holds it"


def test_the_step_passes_a_change_that_lowers_nothing(tmp_path, monkeypatch):
    root, git = a_repository(tmp_path)
    (root / "poetry.lock").write_text(
        a_lock(
            *(without(THE_BASE, "a", "1.0") + (("a", "1.1", {"sqlalchemy": ">=2.0"}),))
        )
    )
    git("commit", "-qam", "a raise")
    monkeypatch.chdir(root)

    done = subprocess.run(
        ["bash", "-e", "-c", the_step_as_the_runner_holds_it()],
        capture_output=True,
        text=True,
    )

    assert done.returncode == 0, done.stderr + done.stdout
    assert "lowers no package the change did not ask for" in done.stdout
