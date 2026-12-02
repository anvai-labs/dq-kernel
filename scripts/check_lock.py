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

A Python the change's range no longer names is compared no more: what
only it was given goes with it.

An extra never requires: an extra nobody enables installs nothing. A
package never answers for itself. And what cannot be read -- a
requirement, a marker, a version -- excuses nothing: the loss is
refused.

Why this is read rather than trusted to a green lane. A lock can hold
one package in several versions, each for its own Python, and a tool
that rewrites the lock can keep only the first of them -- and widen the
survivor's markers, so that every lane is still green. On 2026-12-02
three pull requests did that to ``sqlalchemy``. A first reading of this
gate compared sets of versions; an independent review found that it let
the same change through whenever a package requiring sqlalchemy was
bumped beside it, and let a version be shadowed by its own markers
(SPEC-009).

The exit code is 0 when nothing was lowered, 1 when something was, and
2 when a file cannot be read.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

try:
    from packaging.markers import Marker, default_environment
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

#: The Pythons a lock may name, minor by minor: the project's range picks some.
PYTHONS = [f"3.{minor}" for minor in range(6, 16)]

#: Poetry's shorthand for a range: ``^1.2.3`` and ``~1.2.3``.
CARET = re.compile(r"\^(\d+)(?:\.(\d+))?(?:\.(\d+))?$")
TILDE = re.compile(r"~(\d+)(?:\.(\d+))?(?:\.(\d+))?$")


class Unreadable(Exception):
    """A file is not there or does not read; or what it holds cannot be read."""


def canonical(name: str) -> str:
    """Return a package's name as the indexes spell it: case and ``_`` aside."""
    return re.sub(r"[-_.]+", "-", name).lower()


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


def the(spec: str) -> SpecifierSet:
    """Return a range as the packaging standard reads it; what does not read cannot.

    ``*`` is every version, as a lock spells it.
    """
    try:
        return SpecifierSet("" if str(spec).strip() in ("", "*") else spec)
    except (InvalidSpecifier, TypeError) as refused:
        raise Unreadable(f"the range {spec!r}: {refused}") from refused


def at_least(newer: str, older: str) -> bool:
    """Return whether ``newer`` is ``older`` or above it; equal text when neither reads as a version."""
    try:
        return Version(newer) >= Version(older)
    except InvalidVersion:
        return newer == older


def holds(marker, python: str) -> bool:
    """Return whether a marker holds for a Python, with some extra enabled or with none.

    The other variables of a marker are read as those of the machine
    that runs this: a narrowing for a platform this is not is not seen.
    """
    if not marker:
        return True
    environ = {
        **default_environment(),
        "python_version": python,
        "python_full_version": f"{python}.0",
    }
    try:
        read = Marker(marker)
        extras = ["", *sorted(set(AN_EXTRA.findall(marker)))]
        return any(read.evaluate({**environ, "extra": extra}) for extra in extras)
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
    return {"*": markers} if isinstance(markers, str) else dict(markers)


def groups(*sides) -> list:
    """Return the groups a package's blocks are held for; ``main`` when none is named."""
    named = sorted(
        {group for side in sides for block in side for group in held_for(block)} - {"*"}
    )
    return named or ["main"]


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


def locked(its: list, python: str, group: str) -> set:
    """Return the versions a package's blocks lock it at for a Python and a group.

    A block locks the package for a group only if the block says it
    belongs there; within it, a group named in the block's markers is
    marked as it says, and one not named is marked for everywhere.
    """
    found = set()
    for block in its:
        if group not in held_for(block) and "*" not in held_for(block):
            continue
        if not the(block.get("python-versions") or "*").contains(
            Version(f"{python}.0")
        ):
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
    """Return the Pythons the lock is written for, minor by minor."""
    spelled = (lock.get("metadata") or {}).get("python-versions") or python_of(
        pyproject
    )
    if not spelled:
        raise Unreadable(
            "neither poetry.lock nor pyproject.toml says which Pythons the lock is for"
        )
    found = [
        python for python in PYTHONS if the(spelled).contains(Version(f"{python}.0"))
    ]
    if not found:
        raise Unreadable(
            f"the Python range {spelled!r} names no Python from {PYTHONS[0]} to {PYTHONS[-1]}"
        )
    return found


def constraints(pyproject: dict) -> dict:
    """Return how pyproject.toml constrains each package it names, by name.

    Poetry's tables key an entry by the package's name. The standard
    tables spell a requirement, whose name comes first; a package named
    twice is kept twice, sorted, so that order alone does not change it.
    """
    poetry = pyproject.get("tool", {}).get("poetry", {})
    tables = [poetry.get("dependencies", {})]
    tables += [
        group.get("dependencies", {}) for group in poetry.get("group", {}).values()
    ]
    found: dict = {}
    for table in tables:
        if not isinstance(table, dict):
            raise Unreadable(
                f"a table of dependencies in pyproject.toml does not read: {table!r}"
            )
        for name, entry in table.items():
            found[canonical(name)] = entry
    project = pyproject.get("project", {})
    spelled = list(project.get("dependencies", []))
    for extra in project.get("optional-dependencies", {}).values():
        spelled += extra
    for requirement in spelled:
        name = NAMED.match(str(requirement).strip())
        if name:
            found.setdefault(canonical(name.group(0)), []).append(
                str(requirement).strip()
            )
    return {
        name: sorted(entry, key=str) if isinstance(entry, list) else entry
        for name, entry in found.items()
    }


def asked_by_pyproject(before: dict, after: dict, name: str) -> bool:
    """Return whether pyproject.toml asks for a package: its entry differs, and is not gone."""
    return after.get(name) is not None and before.get(name) != after.get(name)


def spelled_entry(entry) -> tuple:
    """Return a requirement as ``(range, marker)``: a version as Poetry spells it, and where it holds."""
    if isinstance(entry, dict):
        return (str(entry.get("version", "*")), entry.get("markers"))
    return (str(entry), None)


def requirements(blocks_of: dict) -> dict:
    """Return, for each locked package, what the others require of it.

    ``{package: {requirer: {(range, marker), ...}}}``. Only a hard
    requirement requires: an extra never does -- an extra nobody enables
    installs nothing -- nor does a dependency an extra gates
    (``optional``); and a package never requires itself.
    """
    found: dict = {}
    for requirer, its in blocks_of.items():
        asked: dict = {}
        for block in its:
            for name, entry in (block.get("dependencies") or {}).items():
                if isinstance(entry, dict) and entry.get("optional"):
                    continue
                asked.setdefault(canonical(name), set()).add(spelled_entry(entry))
        for name, entries in asked.items():
            if name != requirer:
                found.setdefault(name, {}).setdefault(requirer, set()).update(entries)
    return found


def pep440(spec: str) -> str:
    """Return a range as Poetry spells it as the packaging standard does: ``^`` and ``~`` are its own shorthand."""
    clauses = []
    for clause in spec.split(";")[0].split(","):
        clause = clause.strip()
        if clause in ("", "*"):
            continue
        shorthand = (
            CARET
            if clause.startswith("^")
            else TILDE if clause.startswith("~") else None
        )
        if shorthand:
            numbers = shorthand.match(clause)
            if not numbers:
                raise ValueError(f"no range in {clause!r}")
            x, y, z = (int(number or 0) for number in numbers.groups())
            if shorthand is CARET:
                above = f"{x + 1}.0.0" if x else f"0.{y + 1}.0" if y else f"0.0.{z + 1}"
            else:
                y = y or 0
                above = f"{x}.{y + 1}.0"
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


def forced(
    before: dict, after: dict, updated: set, name: str, version: str, python: str
) -> bool:
    """Return whether a package that requires ``name`` changed what it
    requires of it, on that Python, to something ``version`` is not.

    Only a requirer that was itself updated -- one of ``updated``, whose
    versions differ between the locks -- answers: a package's
    requirements move only with its version in a lock Poetry writes.
    """
    for requirer, entries in after.get(name, {}).items():
        if requirer not in updated:
            continue
        if not entries or entries == before.get(name, {}).get(requirer, set()):
            continue
        applicable = [entry for entry in entries if holds(entry[1], python)]
        if applicable and not any(admits(entry, version) for entry in applicable):
            return True
    return False


def spelled(names) -> str:
    return ", ".join(sorted(names))


def lowered(before: tuple, after: tuple) -> list:
    """Return what ``after`` lowers against ``before``, unasked: ``(package, what)``, sorted.

    ``before`` and ``after`` are ``(pyproject, lock)`` pairs. A version
    is lost for a Python when the base lock held it there and the head
    lock holds nothing at or above it there; a package is gone when the
    head lock holds none of it. Each is said unless the change asked.
    """
    old_pyproject, old_lock = before
    new_pyproject, new_lock = after
    old_blocks, new_blocks = blocks(old_lock), blocks(new_lock)
    old_constraints, new_constraints = constraints(old_pyproject), constraints(
        new_pyproject
    )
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
    for name in sorted(old_blocks):
        # The change's Pythons bound the reading: a Python the range no
        # longer names is compared no more, and what only it was given
        # goes with it.
        asked = asked_by_pyproject(old_constraints, new_constraints, name)
        if name not in new_blocks:
            if not asked and new_requirements.get(name):
                found.append(
                    (
                        name,
                        f"gone, while still required by {spelled(new_requirements[name])}",
                    )
                )
            continue
        for python in the_pythons:
            for group in groups(old_blocks[name], new_blocks[name]):
                is_now = locked(new_blocks[name], python, group)
                for older in locked(old_blocks[name], python, group):
                    if any(at_least(newer, older) for newer in is_now):
                        continue
                    if asked or forced(
                        old_requirements,
                        new_requirements,
                        updated,
                        name,
                        older,
                        python,
                    ):
                        continue
                    lost.setdefault((name, older), []).append(python)
    left = {
        name: sorted({block["version"] for block in its})
        for name, its in new_blocks.items()
    }
    for (name, older), where in sorted(lost.items()):
        pythons_lost = sorted(set(where))
        for_python = (
            ""
            if pythons_lost == the_pythons
            else f" for Python {spelled(pythons_lost)}"
        )
        found.append(
            (name, f"{older} is gone{for_python}, and {spelled(left[name])} left")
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
        found = lowered(read(args.base), head)
        read_blocks = sum(len(its) for its in blocks(head[1]).values())
    except Unreadable as refused:
        print(
            f"problem: cannot read the lock on both sides: {refused}", file=sys.stderr
        )
        return USAGE
    if found:
        print(said(found))
        return LOWERED
    print(
        f"The lock lowers no package the change did not ask for ({read_blocks} packages read)."
    )
    return CLEAN


if __name__ == "__main__":
    raise SystemExit(main())
