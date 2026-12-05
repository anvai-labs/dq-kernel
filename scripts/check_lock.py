#!/usr/bin/env python3
# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Say whether a change to poetry.lock lowers a package nobody asked to lower.

Usage:
    python scripts/check_lock.py --base DIR --head DIR

``DIR`` is a directory holding ``pyproject.toml`` and ``poetry.lock`` as
they stand on the two sides of a change: the branch it is made on
(``--base``), and the change itself (``--head``). Both are read, and
nothing is resolved or asked of any index.

The reading is of what each Python is locked at. For each Python the
change supports, minor by minor, and each group of the lock, a package
is locked at the versions whose block is marked for that Python and
that group -- by its markers and by its own ``python-versions``. A
version may not be lost there, gone with nothing at or above it left;
and a package may not be gone from the lock while something still
requires it. Either is the change's doing only if the change asked:

* by the package's own entry in pyproject.toml changing -- an entry
  removed asks for nothing;
* or, for one version, by a package that requires it -- one that was
  itself updated -- having changed what it requires of it to something
  that version does not satisfy, on that Python.

The change chooses nothing of its own reading. The Pythons compared are
those pyproject.toml names -- which the step before holds the lock's
hash to -- and a lock that says it is for fewer Pythons than pyproject
asks for is refused. A Python the range no longer names is compared no
more: what only it was given goes with it.

An extra never requires: an extra nobody enables installs nothing. A
package never answers for itself. And what cannot be read -- a
requirement, a marker, a version -- excuses nothing: the loss is
refused. What the lock says a requirer requires is taken as said: when
that accounts for a loss, the gate names the requirer and its
requirement, for the monthly resolve is what shows one that lies.

Why this is read rather than trusted to a green lane. A lock can hold
one package in several versions, each for its own Python, and a tool
that rewrites the lock can keep only the first of them -- and widen the
survivor's markers, so that every lane is still green. On 2026-12-02
three pull requests did that to ``sqlalchemy``. Two independent reviews
of this gate's first two readings found each letting the same change
through: by a requirer bumped beside it, by a version shadowed by its
own markers, by a Python dropped from the change's own statement of
what it is for (SPEC-009).

The exit code is 0 when nothing was lowered, 1 when something was, and
2 when a file cannot be read.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from functools import lru_cache
from pathlib import Path

try:
    from packaging.markers import Marker, default_environment
    from packaging.requirements import InvalidRequirement, Requirement
    from packaging.specifiers import InvalidSpecifier, SpecifierSet
    from packaging.version import InvalidVersion, Version
except ImportError:  # it is beside pytest and black; a test stands in for its absence
    Version = None

#: The exit codes: nothing lowered; something was; a file could not be read.
CLEAN, LOWERED, USAGE = 0, 1, 2

#: The two files, wherever they stand.
PYPROJECT, LOCK = "pyproject.toml", "poetry.lock"

#: The name at the start of a requirement, however it is spelled after.
NAMED = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")

#: An extra as a marker names it.
AN_EXTRA = re.compile(r"""\bextra\s*==\s*['"]([^'"]+)['"]""")

#: A marker naming a machine, which is read as more than the one running this.
A_MACHINE = re.compile(r"sys_platform|platform_|os_name|implementation_")

#: An implementation as a marker names it, which is read as more than CPython.
AN_IMPLEMENTATION = re.compile(r"platform_python_implementation|implementation_")

#: The Pythons a lock may name, minor by minor: the project's range picks some.
PYTHONS = [f"3.{minor}" for minor in range(6, 16)]

#: The patches a minor is tried at: its first, and one no release has reached.
PATCHES = ("0", "999")

#: The machines a marker is read on, as ``platform.machine`` names them,
#: on each of the three systems.
MACHINES = ("x86_64", "aarch64", "arm64", "AMD64")
SYSTEMS = (
    {"sys_platform": "linux", "platform_system": "Linux", "os_name": "posix"},
    {"sys_platform": "darwin", "platform_system": "Darwin", "os_name": "posix"},
    {"sys_platform": "win32", "platform_system": "Windows", "os_name": "nt"},
)

#: The implementations a marker is read on, as a marker names them.
IMPLEMENTATIONS = (("CPython", "cpython"), ("PyPy", "pypy"))

#: Poetry's shorthand for a range: ``^1.2.3``, ``^0.2``, ``~1``, ``~1.2``.
CARET = re.compile(r"\^(\d+)(?:\.(\d+))?(?:\.(\d+))?$")
TILDE = re.compile(r"~(\d+)(?:\.(\d+))?(?:\.(\d+))?$")


class Unreadable(Exception):
    """A file is not there or does not read; or what it holds cannot be read."""


def canonical(name: str) -> str:
    """Return a package's name as the indexes spell it: case and ``_`` aside."""
    return re.sub(r"[-_.]+", "-", str(name)).lower()


def read(directory) -> tuple:
    """Return ``(pyproject, lock)`` as tomllib reads them in ``directory``."""
    if Version is None:
        raise Unreadable(
            "the packaging package is not installed, and nothing in a lock can be compared"
        )
    try:
        with open(Path(directory) / PYPROJECT, "rb") as kept:
            pyproject = tomllib.load(kept)
        with open(Path(directory) / LOCK, "rb") as kept:
            lock = tomllib.load(kept)
    except (OSError, tomllib.TOMLDecodeError) as refused:
        raise Unreadable(f"{directory}: {refused}") from refused
    if not isinstance(lock.get("package", []), list):
        raise Unreadable(f"{directory}: poetry.lock holds no list of packages")
    return pyproject, lock


def blocks(lock: dict) -> dict:
    """Return each locked package's blocks, by name."""
    found: dict = {}
    for package in lock.get("package") or []:
        if (
            not isinstance(package, dict)
            or "name" not in package
            or "version" not in package
        ):
            raise Unreadable(
                f"a block of poetry.lock names no package and version: {package!r}"
            )
        found.setdefault(canonical(package["name"]), []).append(package)
    return found


@lru_cache(maxsize=None)
def the(spec: str) -> SpecifierSet:
    """Return a range as the packaging standard reads it; what does not read cannot.

    ``*`` is every version, as a lock spells it.
    """
    text = str(spec).strip()
    try:
        return SpecifierSet("" if text in ("", "*") else text)
    except (InvalidSpecifier, TypeError) as refused:
        raise Unreadable(f"the range {text!r}: {refused}") from refused


def names(spec: str, python: str) -> bool:
    """Return whether a range names a Python: when any patch of it is in the range.

    A minor is tried at its first patch and at a high one. So a block
    capped below the patch the runner itself runs is read as held there
    -- compared, never passed over.
    """
    return any(
        the(spec).contains(Version(f"{python}.{patch}"), prereleases=True)
        for patch in PATCHES
    )


def at_least(newer: str, older: str) -> bool:
    """Return whether ``newer`` is ``older`` or above it; equal text when neither reads as a version."""
    try:
        return Version(newer) >= Version(older)
    except InvalidVersion:
        return newer == older


def holds(marker, python: str) -> bool:
    """Return whether a marker holds for a Python, with some extra enabled or with none."""
    if marker is None or marker == "":
        return True
    if not isinstance(marker, str):
        raise Unreadable(f"the marker {marker!r} is no text")
    return _holds(marker, python)


@lru_cache(maxsize=None)
def _holds(marker: str, python: str) -> bool:
    """Return whether a marker's text holds for a Python.

    A marker naming a machine is read on Linux, macOS and Windows, on
    four spellings of the machine, for CPython and for PyPy, and not as
    the one running this alone reads it. Its own release and version it
    lends to the reading: no lane installs a block gated on another's.
    """
    try:
        read = Marker(marker)
        systems = SYSTEMS if A_MACHINE.search(marker) else ({},)
        machines = MACHINES if A_MACHINE.search(marker) else (None,)
        engines = IMPLEMENTATIONS if AN_IMPLEMENTATION.search(marker) else (None,)
        patches = PATCHES if "python_full_version" in marker else PATCHES[:1]
        extras = ["", *sorted(set(AN_EXTRA.findall(marker)))]
        for patch in patches:
            for system in systems:
                for machine in machines:
                    for engine in engines:
                        environ = {
                            **default_environment(),
                            **system,
                            "python_version": python,
                            "python_full_version": f"{python}.{patch}",
                        }
                        if machine:
                            environ["platform_machine"] = machine
                        if engine:
                            environ["platform_python_implementation"] = engine[0]
                            environ["implementation_name"] = engine[1]
                        if any(
                            read.evaluate({**environ, "extra": extra})
                            for extra in extras
                        ):
                            return True
        return False
    except ValueError as refused:
        raise Unreadable(f"the marker {marker!r}: {refused}") from refused


def terms(block: dict) -> dict:
    """Return a block's markers by group.

    A lock of version 2.1 marks a block per group; one of version 2.0
    marks it once, for every group -- kept here under ``*``.
    """
    markers = block.get("markers")
    if markers is None:
        return {}
    if not isinstance(markers, (str, dict)):
        raise Unreadable(f"a block's markers are no text and no table: {markers!r}")
    return {"*": markers} if isinstance(markers, str) else dict(markers)


def held_for(block: dict) -> set:
    """Return the groups a block belongs to.

    A lock of version 2.1 lists them in the block. One of version 2.0
    does not: a block marked once belongs to every group, and so does a
    block not marked at all -- kept here as ``*``.
    """
    listed = block.get("groups")
    if listed is not None:
        return set(listed)
    return set(terms(block)) - {"*"} or {"*"}


def groups(*sides) -> list:
    """Return the groups a package's blocks are held for, on either side.

    A block held for every group -- one of a lock that lists none -- is
    held for ``main`` and for ``dev``: so both are compared when the
    change's block names fewer.
    """
    named: set = set()
    for side in sides:
        for block in side:
            held = held_for(block)
            named |= {"main", "dev"} if "*" in held else held
    return sorted(named) or ["main"]


def locked(its: list, python: str, group: str) -> set:
    """Return the versions a package's blocks lock it at for a Python and a group.

    A block locks the package for a group only if the block says it
    belongs there; within it, a group named in the block's markers is
    marked as it says, and one not named is marked for everywhere.
    """
    found = set()
    for block in its:
        held = held_for(block)
        if group not in held and "*" not in held:
            continue
        if not names(block.get("python-versions") or "*", python):
            continue
        markers = terms(block)
        if holds(markers.get(group, markers.get("*")), python):
            found.add(block["version"])
    return found


def python_of(pyproject: dict):
    """Return the Python range pyproject.toml names, where it names one."""
    poetry = (
        pyproject.get("tool", {})
        .get("poetry", {})
        .get("dependencies", {})
        .get("python")
    )
    if isinstance(poetry, dict):
        poetry = poetry.get("version")
    return poetry or pyproject.get("project", {}).get("requires-python")


def pythons(pyproject: dict, lock: dict) -> list:
    """Return the Pythons the change supports, minor by minor.

    The range is pyproject.toml's where it names one: the change cannot
    shrink it without saying so there, where the lock's hash is held to.
    The lock's own statement is read where pyproject names none -- and
    where pyproject names a range, the lock's may not name fewer Pythons:
    a lock for other Pythons than pyproject asks for is no lock Poetry
    wrote from it.
    """
    asked = python_of(pyproject)
    declared = (lock.get("metadata") or {}).get("python-versions")
    the_range = asked or declared
    if not the_range:
        raise Unreadable(
            "neither poetry.lock nor pyproject.toml says which Pythons the lock is for"
        )
    found = [python for python in PYTHONS if names(the_range, python)]
    if not found:
        raise Unreadable(
            f"the Python range {the_range!r} names no Python from {PYTHONS[0]} to {PYTHONS[-1]}"
        )
    if (
        asked
        and declared
        and not set(found) <= {python for python in PYTHONS if names(declared, python)}
    ):
        raise Unreadable(
            f"poetry.lock says it is for {declared}, and pyproject.toml asks for {asked}"
        )
    return found


def constraints(pyproject: dict) -> dict:
    """Return how pyproject.toml constrains each package it names, table by table.

    ``{(table, package): entry}``. An entry moved between tables is a
    change; Poetry's tables key it by the package's name, and the
    standard tables spell a requirement, whose name comes first.
    """
    poetry = pyproject.get("tool", {}).get("poetry", {})
    tables = [("main", poetry.get("dependencies", {}))]
    tables += [
        (f"group:{name}", group.get("dependencies", {}))
        for name, group in poetry.get("group", {}).items()
    ]
    found: dict = {}
    for table, entries in tables:
        if not isinstance(entries, dict):
            raise Unreadable(
                f"a table of dependencies in pyproject.toml does not read: {entries!r}"
            )
        for name, entry in entries.items():
            found[(table, canonical(name))] = entry
    project = pyproject.get("project", {})
    spelled = [
        ("project", requirement) for requirement in project.get("dependencies", [])
    ]
    for extra, requirements in project.get("optional-dependencies", {}).items():
        spelled += [(f"extra:{extra}", requirement) for requirement in requirements]
    for table, requirement in spelled:
        name = NAMED.match(str(requirement).strip())
        if name:
            key = (table, canonical(name.group(0)))
            found.setdefault(key, []).append(str(requirement).strip())
    return {
        key: sorted(entry, key=str) if isinstance(entry, list) else entry
        for key, entry in found.items()
    }


def of_the_standard(table: str) -> bool:
    """Return whether ``table`` is one of the standard's: ``project``, or
    one of its extras. The rest are Poetry's own."""
    return table == "project" or table.startswith("extra:")


def asked_by_pyproject(before: dict, after: dict, name: str) -> bool:
    """Return whether pyproject.toml asks for a package: in some table its
    entry differs, and is not gone there."""
    return any(
        key[1] == name and entry != before.get(key) for key, entry in after.items()
    )


def entries_of(block: dict) -> dict:
    """Return what a block requires, by package.

    ``{package: {(range, the block's markers, the entry's marker), ...}}``.
    A requirement stated as a list of tables is read as each of them.
    Only a hard one is kept: not ``optional``, which an extra lets in.
    """
    scope = tuple(sorted(terms(block).items()))
    asked: dict = {}
    for name, entry in (block.get("dependencies") or {}).items():
        for one in entry if isinstance(entry, list) else [entry]:
            if isinstance(one, dict) and one.get("optional"):
                continue
            asked.setdefault(canonical(name), set()).add(
                (
                    str(one.get("version", "*")) if isinstance(one, dict) else str(one),
                    scope,
                    one.get("markers") if isinstance(one, dict) else None,
                )
            )
    return asked


def requirements(blocks_of: dict) -> dict:
    """Return, for each locked package, what the others require of it.

    ``{package: {requirer: {(range, block's markers, entry's marker), ...}}}``.
    An extra never requires -- an extra of the project's names a package
    pyproject names, and a package's own extra is metadata that installs
    nothing -- and a package never requires itself.
    """
    found: dict = {}
    for requirer, its in blocks_of.items():
        for block in its:
            for name, entries in entries_of(block).items():
                if name != requirer:
                    found.setdefault(name, {}).setdefault(requirer, set()).update(
                        entries
                    )
    return found


def holds_entry(entry: tuple, python: str) -> bool:
    """Return whether a requirement holds for a Python: by its own marker,
    and by the markers of the block that states it, on any group the block
    is held for.

    Not by the block's groups: Poetry resolves a package's blocks once,
    for every group the package is held for, so a requirement stated in a
    block held for the dev group alone bounds what the main group reads.
    """
    _, scope, marker = entry
    if not holds(marker, python):
        return False
    said = [held for _, held in scope if held]
    return not said or any(holds(held, python) for held in said)


def needed_there(requirements_of: dict, name: str, python: str) -> bool:
    """Return whether anything requires a package on a Python."""
    return any(
        holds_entry(entry, python)
        for entries in requirements_of.get(name, {}).values()
        for entry in entries
    )


def withdrawn_there(before: dict, after: dict, name: str, python: str) -> set:
    """Return the packages that required ``name`` on a Python in the base
    lock, and do not in the change's."""
    return {
        requirer
        for requirer, entries in before.get(name, {}).items()
        if any(holds_entry(entry, python) for entry in entries)
        and not any(
            holds_entry(entry, python)
            for entry in after.get(name, {}).get(requirer, set())
        )
    }


def as_table(line: str) -> dict:
    """Return a line of the standard's tables as a table: its marker, or none.

    ``[project]`` spells a requirement as the packaging standard does, and
    the standard's own reader says where its marker starts. The line's
    first semicolon is not it: a URL may hold one -- ``p @ https://host/p;q=1``
    is a requirement with no marker, and read at its first semicolon it
    had the marker ``q=1``, which raised. A line the reader cannot read is
    ``Unreadable``; and it is the stricter of the two readers: Poetry
    reads ``p >= 1.0.*``, and the standard's refuses it under packaging
    26.4. Loud, and spelled ``>=1.0`` it is the same line.
    """
    try:
        marker = Requirement(str(line)).marker
    except InvalidRequirement as refused:
        raise Unreadable(
            f"pyproject.toml spells a requirement the standard cannot read: "
            f"{str(line)!r}: {refused}"
        ) from refused
    return {"markers": str(marker)} if marker else {}


def lives(entry, pythons: list, standard: bool = False) -> bool:
    """Return whether an entry of pyproject.toml -- of the standard's
    tables, where ``standard`` is set -- names a package for any of
    ``pythons``: one whose marker holds for none of them is dead.

    An entry is Poetry's table; a text of Poetry's own, whose marker
    follows its first semicolon -- a range of Poetry's holds none, and a
    URL there is a table's; or a list. What Poetry accepts in a list is
    its table's to say (``of_the_standard``): Poetry's own tables spell a
    requirement
    several ways, each for its Python, as a list of tables -- or of
    ranges, a shape its documentation does not describe and its reader
    takes -- and the standard's tables spell lines, each read by the
    standard's reader (``as_table``). Every one of a list is read before
    any is judged: one that cannot be read is said, whatever the others
    say.
    """
    if isinstance(entry, list):
        tables = [
            as_table(one) if standard and not isinstance(one, dict) else one
            for one in entry
        ]
        return any(lives(table, pythons) for table in tables)
    if isinstance(entry, dict):
        marker = entry.get("markers")
    else:
        text = str(entry)
        marker = text.split(";", 1)[1].strip() if ";" in text else None
    return not marker or any(holds(marker, python) for python in pythons)


def pep440(spec: str) -> str:
    """Return a range as Poetry spells it as the packaging standard does:
    ``^`` and ``~`` are Poetry's own shorthand, read as Poetry reads them,
    and ``~=`` is the standard's own, and goes through as it is."""
    clauses = []
    for clause in str(spec).split(";")[0].split(","):
        clause = clause.strip()
        if clause in ("", "*"):
            continue
        if clause[0] == "^" or (clause[0] == "~" and clause[1:2].isdigit()):
            numbers = (CARET if clause[0] == "^" else TILDE).match(clause)
            if not numbers:
                raise ValueError(f"no range in {clause!r}")
            given = [int(number) if number else None for number in numbers.groups()]
            x, y, z = (number if number is not None else 0 for number in given)
            if clause[0] == "^":
                if given[1] is None or (given[2] is None and x):
                    above = f"{x + 1}.0.0"
                elif given[2] is None:
                    above = f"0.{y + 1}.0"
                else:
                    above = (
                        f"{x + 1}.0.0" if x else f"0.{y + 1}.0" if y else f"0.0.{z + 1}"
                    )
            else:
                above = f"{x + 1}.0.0" if given[1] is None else f"{x}.{y + 1}.0"
            clauses += [f">={x}.{y}.{z}", f"<{above}"]
        else:
            clauses.append(clause)
    return ",".join(clauses)


def admits(entry: tuple, version: str) -> bool:
    """Return whether a requirement admits a version.

    What cannot be read admits: an unreadable requirement excuses no
    loss, and a loss is refused unless something excuses it.
    """
    try:
        return SpecifierSet(pep440(entry[0])).contains(
            Version(version), prereleases=True
        )
    except (InvalidSpecifier, InvalidVersion, ValueError, TypeError):
        return True


def forced_by(
    before: dict,
    after: dict,
    updated: set,
    name: str,
    version: str,
    python: str,
):
    """Return the package that requires ``name`` and accounts for a version's
    loss on a Python, with what it now requires; ``None`` when
    none does.

    Only a requirer that was itself updated -- one of ``updated``, whose
    versions differ between the locks -- answers: a package's
    requirements move only with its version in a lock Poetry writes. It
    answers when it changed what it requires of the package, and on that
    Python nothing it requires of it admits the version.
    """
    for requirer, entries in sorted(after.get(name, {}).items()):
        if requirer not in updated:
            continue
        if entries == before.get(name, {}).get(requirer, set()):
            continue
        applicable = [entry for entry in entries if holds_entry(entry, python)]
        if applicable and not any(admits(entry, version) for entry in applicable):
            return requirer, sorted({entry[0] for entry in applicable})
    return None


def spelled(names_) -> str:
    return ", ".join(sorted(names_))


def where_lost(pairs: set, the_pythons: list, *sides) -> str:
    """Return where a version is lost, as a message says it: nothing for
    everywhere; the Pythons, or the groups, that share one loss; and where
    Python and group are paired differently, each pair."""
    everywhere = {(python, group) for python in the_pythons for group in groups(*sides)}
    if pairs == everywhere:
        return ""
    by_python: dict = {}
    for python, group in pairs:
        by_python.setdefault(python, set()).add(group)
    the_groups = set(groups(*sides))
    if all(held == next(iter(by_python.values())) for held in by_python.values()):
        held = next(iter(by_python.values()))
        for_python = (
            ""
            if set(by_python) == set(the_pythons)
            else f" for Python {spelled(by_python)}"
        )
        in_group = "" if held == the_groups else f" in the {spelled(held)} group"
        return for_python + in_group
    return " for " + " and for ".join(
        f"Python {python}{'' if held == the_groups else f' in the {spelled(held)} group'}"
        for python, held in sorted(by_python.items())
    )


def lowered(before: tuple, after: tuple, accounted: list | None = None) -> list:
    """Return what ``after`` lowers against ``before``, unasked: ``(package, what)``, sorted.

    ``before`` and ``after`` are ``(pyproject, lock)`` pairs. A version
    is lost for a Python when the base lock held it there and the head
    lock holds nothing at or above it there; a package is gone when the
    head lock holds none of it. Each is said unless the change asked.
    What a requirer's own change accounts for is appended to
    ``accounted``, where one is given.
    """
    old_pyproject, old_lock = before
    new_pyproject, new_lock = after
    old_blocks, new_blocks = blocks(old_lock), blocks(new_lock)
    old_constraints = constraints(old_pyproject)
    new_constraints = constraints(new_pyproject)
    old_requirements = requirements(old_blocks)
    new_requirements = requirements(new_blocks)
    updated = {
        package
        for package in old_blocks.keys() | new_blocks.keys()
        if {block["version"] for block in old_blocks.get(package, [])}
        != {block["version"] for block in new_blocks.get(package, [])}
    }
    the_pythons = pythons(new_pyproject, new_lock)
    found, lost = [], {}
    said_by: set = set()
    for name in sorted(old_blocks):
        # The change's pyproject bounds the reading: a Python the range no
        # longer names is compared no more, and what only it was given
        # goes with it.
        asked = asked_by_pyproject(old_constraints, new_constraints, name)
        named = any(
            key[1] == name and lives(entry, the_pythons, of_the_standard(key[0]))
            for key, entry in new_constraints.items()
        )
        if name not in new_blocks:
            # Gone from the lock: said while anything still requires it --
            # a package in the lock, or pyproject.toml for a Python of the
            # range. A package's own extras are no requirement: the lanes
            # install the project's extras, and pyproject names those.
            still = []
            if new_requirements.get(name):
                still.append(f"still required by {spelled(new_requirements[name])}")
            if named:
                still.append("still named by pyproject.toml")
            if not asked and still:
                found.append((name, f"gone, while {', '.join(still)}"))
            continue
        for python in the_pythons:
            # A version may go from a Python where the change withdrew what
            # required it there -- something did, and nothing does --
            # where pyproject does not name the package. What nothing ever
            # required there is no such case.
            withdrew = withdrawn_there(old_requirements, new_requirements, name, python)
            unneeded = (
                not named
                and bool(withdrew)
                and not needed_there(new_requirements, name, python)
            )
            for group in groups(old_blocks[name], new_blocks[name]):
                is_now = locked(new_blocks[name], python, group)
                for older in locked(old_blocks[name], python, group):
                    if any(at_least(newer, older) for newer in is_now):
                        continue
                    if asked:
                        continue
                    if unneeded:
                        if (
                            accounted is not None
                            and (name, older, python, "withdrawn") not in said_by
                        ):
                            said_by.add((name, older, python, "withdrawn"))
                            accounted.append(
                                f"{name} {older} on Python {python}: nothing requires it "
                                f"there; what did -- {spelled(withdrew)} -- requires it "
                                "there no more"
                            )
                        continue
                    by = forced_by(
                        old_requirements,
                        new_requirements,
                        updated,
                        name,
                        older,
                        python,
                    )
                    if by is not None:
                        if (
                            accounted is not None
                            and (name, older, python, "forced") not in said_by
                        ):
                            said_by.add((name, older, python, "forced"))
                            accounted.append(
                                f"{name} {older} on Python {python}: not admitted by "
                                f"{by[0]}, which requires {', '.join(by[1])}"
                            )
                        continue
                    lost.setdefault((name, older), []).append((python, group))
    for (name, older), where in sorted(lost.items()):
        where_said = where_lost(
            set(where), the_pythons, old_blocks[name], new_blocks[name]
        )
        left = sorted(
            {
                version
                for python, group in where
                for version in locked(new_blocks[name], python, group)
            }
        )
        found.append(
            (
                name,
                f"{older} is gone{where_said}, and {spelled(left) or 'nothing'} left",
            )
        )
    return sorted(found)


def said(found: list) -> str:
    """Return the findings as the command says them."""
    lines = ["poetry.lock lowers what the change did not ask for:"]
    lines += [f"  {package} -- {what}" for package, what in found]
    lines.append(
        "Nothing in pyproject.toml asks for it, and no package that requires it "
        "changed what it requires of it."
    )
    return "\n".join(lines)


def main(argv=None) -> int:
    """Do what ``argv`` asks; return the command's exit code."""
    parser = argparse.ArgumentParser(
        prog="check_lock.py",
        description="Say whether a change to poetry.lock lowers a package nobody asked to lower.",
    )
    parser.add_argument(
        "--base", required=True, help="where the branch's two files are"
    )
    parser.add_argument(
        "--head", required=True, help="where the change's two files are"
    )
    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    try:
        head = read(args.head)
        accounted: list = []
        found = lowered(read(args.base), head, accounted)
        read_blocks = sum(len(its) for its in blocks(head[1]).values())
    except Unreadable as refused:
        print(
            f"problem: cannot read the lock on both sides: {refused}", file=sys.stderr
        )
        return USAGE
    if found:
        print(said(found))
        answer = LOWERED
    else:
        print(
            f"The lock lowers no package the change did not ask for "
            f"({read_blocks} packages read)."
        )
        answer = CLEAN
    if accounted:
        print("A requirer's own change accounts for:")
        for note in accounted:
            print(f"  {note}")
    return answer


if __name__ == "__main__":
    raise SystemExit(main())
