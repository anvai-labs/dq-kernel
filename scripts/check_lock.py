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

A package's locked versions may not go down, and none of them may go
missing, unless the change asked for it. It asks in one of three ways:
the package's own entry in pyproject.toml changed; nothing requires the
package any more; or a package that requires it was updated -- gained a
version it did not have, where one that only lost a version was lowered
itself and answers for nothing.
Anything else is a quiet downgrade: it is said, and the command fails.

Why this is read rather than trusted to a green lane. A lock can hold
one package in several versions, each for its own Python, and a tool
that rewrites the lock can keep only the first of them. On 2026-12-02
three pull requests each dropped the lock's ``sqlalchemy 2.1.9`` -- the
release Python 3.13 is given -- and every lane was green, for the lanes
test whatever lock they are handed, and ``poetry check --lock`` compares
pyproject's hash alone (SPEC-009).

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
    from packaging.version import InvalidVersion, Version
except ImportError:  # pragma: no cover - it is beside pytest and black
    Version = None

#: The exit codes: nothing lowered; something was; a file could not be read.
CLEAN, LOWERED, USAGE = 0, 1, 2

#: The two files, wherever they stand.
PYPROJECT, LOCK = "pyproject.toml", "poetry.lock"

#: The name at the start of a requirement, however it is spelled after.
NAMED = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class Unreadable(Exception):
    """A file is not there, or does not read as TOML."""


def canonical(name: str) -> str:
    """Return a package's name as the indexes spell it: case and ``_`` aside."""
    return re.sub(r"[-_.]+", "-", name).lower()


def read(directory) -> tuple:
    """Return ``(pyproject, lock)`` as tomllib reads them in ``directory``."""
    if Version is None:
        raise Unreadable(
            "the packaging package is not installed, and versions cannot be compared"
        )
    try:
        with open(Path(directory) / PYPROJECT, "rb") as kept:
            pyproject = tomllib.load(kept)
        with open(Path(directory) / LOCK, "rb") as kept:
            lock = tomllib.load(kept)
    except (OSError, tomllib.TOMLDecodeError) as refused:
        raise Unreadable(f"{directory}: {refused}") from refused
    return pyproject, lock


def versions(lock: dict) -> dict:
    """Return each locked package's versions, by name."""
    found: dict = {}
    for package in lock["package"]:
        found.setdefault(canonical(package["name"]), set()).add(package["version"])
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
        for name, entry in table.items():
            found[canonical(name)] = entry
    project = pyproject.get("project", {})
    spelled = list(project.get("dependencies", []))
    for extra in project.get("optional-dependencies", {}).values():
        spelled += extra
    for requirement in spelled:
        name = NAMED.match(requirement.strip())
        if name:
            found.setdefault(canonical(name.group(0)), []).append(requirement.strip())
    return {
        name: sorted(entry) if isinstance(entry, list) else entry
        for name, entry in found.items()
    }


def requiring(lock: dict) -> dict:
    """Return, for each locked package, the packages that require it.

    A package's extra may name the package itself -- ``sqlalchemy[mypy]``
    is a requirement on sqlalchemy -- and that is no requirement: a
    package does not answer for its own downgrade.
    """
    found: dict = {}
    for package in lock["package"]:
        asked = list((package.get("dependencies") or {}))
        for extra in (package.get("extras") or {}).values():
            asked += extra
        for requirement in asked:
            name = NAMED.match(requirement.strip())
            if name and canonical(name.group(0)) != canonical(package["name"]):
                found.setdefault(canonical(name.group(0)), set()).add(package["name"])
    return found


def at_least(newer: str, older: str) -> bool:
    """Return whether ``newer`` is ``older`` or above it; equal text when neither reads as a version."""
    try:
        return Version(newer) >= Version(older)
    except InvalidVersion:
        return newer == older


def spelled(versions) -> str:
    return ", ".join(sorted(versions))


def lowered(before: tuple, after: tuple) -> list:
    """Return what ``after`` lowers against ``before``, unasked: ``(package, what)``, sorted.

    ``before`` and ``after`` are ``(pyproject, lock)`` pairs. A package is
    read as lowered when a version the base lock held is gone from the
    head lock with nothing at or above it left -- or the package is gone
    entirely -- and none of the three ways of asking for it holds.
    """
    old_pyproject, old_lock = before
    new_pyproject, new_lock = after
    old_versions, new_versions = versions(old_lock), versions(new_lock)
    old_constraints, new_constraints = constraints(old_pyproject), constraints(
        new_pyproject
    )
    old_requirers, new_requirers = requiring(old_lock), requiring(new_lock)
    found = []
    for name in sorted(old_versions):
        requirers = old_requirers.get(name, set()) | new_requirers.get(name, set())
        # A requirer answers for it when it was updated -- gained a version it
        # did not have. One that only lost a version was lowered itself, and
        # answers for nothing.
        asked = old_constraints.get(name) != new_constraints.get(name) or any(
            new_versions.get(canonical(requirer), set())
            - old_versions.get(canonical(requirer), set())
            for requirer in requirers
        )
        if name not in new_versions:
            if not asked and new_requirers.get(name):
                found.append(
                    (
                        name,
                        f"gone, while {spelled(new_requirers[name])} still requires it",
                    )
                )
            continue
        lost = [
            older
            for older in sorted(old_versions[name])
            if not any(at_least(newer, older) for newer in new_versions[name])
        ]
        if lost and not asked:
            found.append(
                (
                    name,
                    f"{spelled(lost)} {is_are(lost)} gone, and {spelled(new_versions[name])} left",
                )
            )
    return found


def is_are(versions) -> str:
    return "is" if len(versions) == 1 else "are"


def said(found: list) -> str:
    """Return the findings as the command says them."""
    lines = ["poetry.lock lowers what the change did not ask for:"]
    lines += [f"  {package} -- {what}" for package, what in found]
    lines.append(
        "Nothing in pyproject.toml asks for it, and no package that requires it changed."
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
        found = lowered(read(args.base), read(args.head))
    except Unreadable as refused:
        print(
            f"problem: cannot read the lock on both sides: {refused}", file=sys.stderr
        )
        return USAGE
    if found:
        print(said(found))
        return LOWERED
    print(
        f"The lock lowers no package the change did not ask for ({len(versions(read(args.head)[1]))} packages read)."
    )
    return CLEAN


if __name__ == "__main__":
    raise SystemExit(main())
