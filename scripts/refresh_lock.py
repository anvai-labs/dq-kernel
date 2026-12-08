#!/usr/bin/env python3
# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Resolve the lock again, and put what moved to the repository.

Usage:
    python scripts/refresh_lock.py owed   [--branch NAME]
    python scripts/refresh_lock.py lock    [--attempts N] [--wait SECONDS]
    python scripts/refresh_lock.py propose --run URL [--branch NAME] [--lock PATH]

``owed`` asks whether this month's refresh is still owed, and a scheduled
run asks before it resolves anything. A month owes one refresh, and has
had it when a run of the workflow has succeeded on the branch since the
first of the month by UTC: that run opened a pull request, brought the
one open up to date, or found that nothing moved. The workflow is
scheduled twice -- on the first of the month, and on the third, for
GitHub delays a scheduled run under load and can drop one -- so without
the question the second run would open a second pull request, or turn
over one waiting for its approval. Its exit code is 0 when the month is
still owed, 3 when it is not, and 1 when that could not be told. A run
started by hand does not ask.

``lock`` runs ``poetry lock --regenerate`` where pyproject.toml stands, up
to ``--attempts`` times ``--wait`` seconds apart, and holds the result to
``poetry check --lock``. It rewrites poetry.lock and nothing else. Its exit
code is 0 when the lock moved, 3 when it did not, 1 when Poetry could not
resolve it, and 2 for a command that cannot be read.

``propose`` commits the lock that moved, where it differs from the one
committed, to one branch -- the same each month, so there is never more
than one refresh open -- pushes it, and opens the pull request, or brings
the one already open up to date. It runs git and gh, and nothing else. The
lock it proposes is ``poetry.lock`` as it lies, or the file ``--lock``
names: the other job's artifact is fetched into a directory of its own,
for ``actions/download-artifact`` cannot write onto a file the checkout
already holds (SPEC-009), and that file is put at ``poetry.lock`` first.

Two commands for two jobs, because resolving a lock runs other people's
code: Poetry builds the metadata of a package that has no wheel, and so
runs whatever that package's build file says -- and this resolves the
newest releases, whatever they are. That job holds a token that can read
the repository. The job that can write runs ``propose``, which starts
nothing of anyone else's.

The pull request is opened with the workflow's own token, which holds no
secret. GitHub starts no workflow for what that token does, with one
exception that this uses: a pull request it opens gets its runs in an
approval-required state, which someone with write access starts. So
nothing merges without the lanes' word, and no credential lives longer
than the job that made it.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
import time
import tomllib
from datetime import datetime, timezone
from pathlib import Path

try:
    from packaging.version import InvalidVersion, Version
except (
    ImportError
):  # the job that proposes runs the runner's own Python, and installs nothing
    Version = None

LOCK = Path("poetry.lock")

#: What a dependency's table is read by, and said with. Any other key of
#: it is compared too, and said as it stands.
READ = ("version", "extras", "optional", "markers")

#: The exit codes, as the workflow's steps read them: there is something to
#: do; there is not; it could not be done, or told; the command cannot be read.
RESOLVED, NOTHING, FAILED, USAGE = 0, 3, 1, 2

#: How often to try, and how long to wait between tries.
ATTEMPTS = 3
WAIT = 20

#: The one branch a refresh is put on, and who commits it.
BRANCH = "chore/lock-refresh"
AUTHOR = (
    "github-actions[bot]",
    "41898282+github-actions[bot]@users.noreply.github.com",
)

#: The workflow this script serves, as ``gh run list`` is asked for it.
WORKFLOW = "lock-refresh.yml"


def run(argv, capture=False):
    """Run ``argv``; return what it did. Its output is shown unless captured."""
    return subprocess.run(
        argv,
        check=False,
        text=True,
        capture_output=capture,
    )


def blocks(text: str) -> dict:
    """Return each locked package's blocks, by name: ``{version: block}``.

    A lock holds each of a package's versions once. Written twice, as
    Poetry does not write it, the latter is the one read.
    """
    locked = {}
    for package in tomllib.loads(text)["package"]:
        locked.setdefault(package["name"], {})[package["version"]] = package
    return locked


def versions(text: str) -> dict:
    """Return each locked package's versions, by name."""
    return {name: set(found) for name, found in blocks(text).items()}


def order(version: str) -> tuple:
    """Return what to order a version by.

    By the packaging standard where its library is installed -- beside
    Poetry, in the job that resolves -- and else by the numbers in the
    version's text: there ``2.10.0`` is over ``2.9.0``, but a pre-release
    is over the release of its number, and an epoch is not read. A
    version the standard cannot read is ordered below every one it can,
    by the numbers in its text: it raises nowhere.
    """
    if Version is not None:
        try:
            return (1, Version(version))
        except InvalidVersion:
            pass
    return (0, [int(n) for n in re.findall(r"\d+", version)])


def newest(found: dict) -> dict:
    """Return a package's block of its highest version."""
    return found[max(found, key=order)]


def spelled_requirement(requirement) -> str:
    """Return a requirement as the lock spells it, on one line.

    A version; a table's version, with what else the table says; or a
    list -- the requirements an extra brings, or a requirement's tables,
    each for its own Python, each in parentheses, for a table carries
    semicolons of its own. What is not there is ``—``.
    """
    if requirement is None:
        return "—"
    if isinstance(requirement, dict):
        said = str(requirement.get("version", ""))
        extras = requirement.get("extras")
        if not extras:
            pass
        elif isinstance(extras, list):
            # Said with each one's own spelling: a list of what is no string
            # raised here, and would have lost the month's refresh.
            said += " [" + ", ".join(str(one) for one in extras) + "]"
        else:
            said += f" extras = {extras!r}"  # a shape Poetry does not write
        if requirement.get("optional"):
            said += ", optional"
        if requirement.get("markers"):
            said += f" ; {requirement['markers']}"
        for key in sorted(set(requirement) - set(READ)):
            said += f" {key} = {requirement[key]}"
        return said
    if isinstance(requirement, list):
        return ", ".join(
            f"({spelled_requirement(one)})" if isinstance(one, dict) else str(one)
            for one in requirement
        )
    return str(requirement)


def canonical(name: str) -> str:
    """Return a name as the indexes spell it: its case, and runs of ``-``,
    ``_`` and ``.``, aside."""
    return re.sub(r"[-_.]+", "-", name).lower()


#: What a table of a requirement means when it says nothing: no version, no
#: extras, not optional, no marker, nothing else.
NOTHING_SAID = (None, None, False, None, {})


#: What a table means that says nothing: no version, no extras, not
#: optional, no marker, nothing else. A table of that meaning, a list none
#: of whose members means anything, and a value that is nothing or empty are
#: each no value, as a requirement gone is.
SAYS_NOTHING = (None, None, False, None, {})


def meaning(requirement):
    """Return what a requirement means, to tell a change from a respelling:
    ``None`` for what holds no value.

    A name is read as the indexes spell it, and a list -- what an extra
    brings, a table's extras, a requirement's tables -- in no order. A
    version and a marker are read as they are spelled, so each respelling
    of one draws a line, truthful as spelled: two spellings of a marker
    cannot be told one condition without a reading of markers that this
    account does not make. The rest of a table is compared as it stands.

    What holds no value is no value, wherever it stands, and the question
    is asked all the way down: of a table by whether any of its fields
    holds one, of a list by whether any of its members does, of anything
    else by its not being nothing or empty. So an empty marker, an empty
    list of extras, an empty value in the rest of a table, a requirement's
    own empty value, a table all of whose fields are empty and a list of
    empty tables are each no value, and none is another meaning to a
    missing one. A value against none still is; zero and false are values.
    """
    if isinstance(requirement, dict):
        said = (
            meaning(requirement.get("version")),
            meaning(requirement.get("extras")),
            bool(requirement.get("optional")),
            meaning(requirement.get("markers")),
            {
                key: value
                for key, value in requirement.items()
                if key not in READ and a_value(value)
            },
        )
        return None if said == SAYS_NOTHING else said
    if isinstance(requirement, list):
        members = sorted((meaning(one) for one in requirement), key=repr)
        return tuple(members) if any(a_value(one) for one in members) else None
    return None if requirement is None or requirement == "" else requirement


def a_value(value) -> bool:
    """Return whether a value holds one: whether it means anything. Asked of
    the rest of a table, so that a key holding a table or a list of empties
    is read as holding nothing."""
    return meaning(value) is not None


def requirement_changes(before: dict, after: dict) -> tuple:
    """Return how a package's own requirements differ, its highest version
    to its highest: a line for each one added, changed or gone -- which
    Pythons that version asks for, what it depends on, and what its extras
    bring. So the Pythons a lower version asks for are not said; and a
    block that spells one requirement two ways, as Poetry does not write
    it, is read by its first spelling."""
    was, is_now = newest(before), newest(after)
    pythons = (
        (
            (
                "python-versions: "
                f"{spelled_requirement(was.get('python-versions'))} → "
                f"{spelled_requirement(is_now.get('python-versions'))}"
            ),
        )
        if meaning(was.get("python-versions")) != meaning(is_now.get("python-versions"))
        else ()
    )
    changes = []
    for kind in ("dependencies", "extras"):
        old, new = was.get(kind) or {}, is_now.get(kind) or {}
        the = "extra " if kind == "extras" else ""
        # Each is spelled as the lock spells it after, where it still does.
        spelled_as = {canonical(key): key for key in [*old, *new]}
        for name in sorted(spelled_as):
            was_key = next((key for key in old if canonical(key) == name), None)
            is_key = next((key for key in new if canonical(key) == name), None)
            if meaning(old.get(was_key)) != meaning(new.get(is_key)):
                changes.append(
                    f"{the}{spelled_as[name]}: "
                    f"{spelled_requirement(old.get(was_key))} → "
                    f"{spelled_requirement(new.get(is_key))}"
                )
    return pythons + tuple(changes)


def moved(before: str, after: str) -> dict:
    """Return what differs between two lock files.

    ``moved`` is ``(name, versions before, versions after)`` for a package
    both hold in other versions; ``added`` and ``removed`` are
    ``(name, versions)`` for a package only one of them holds; and
    ``requirements`` is ``(name, what changed)`` for a package that moved
    and took its own requirements with it -- which Pythons it asks for,
    what it depends on, or what one of its extras brings -- one line for
    each, for a table of versions alone cannot say it. A package whose
    versions stood is neither moved nor asked, whatever else its block
    says.
    """
    old, new = blocks(before), blocks(after)
    between = sorted(
        (name, set(old[name]), set(new[name]))
        for name in old.keys() & new.keys()
        if old[name].keys() != new[name].keys()
    )
    return {
        "moved": between,
        "added": sorted((name, set(new[name])) for name in new.keys() - old.keys()),
        "removed": sorted((name, set(old[name])) for name in old.keys() - new.keys()),
        "requirements": sorted(
            (name, changes)
            for name, _, _ in between
            if (changes := requirement_changes(old[name], new[name]))
        ),
    }


def counted(number: int, thing: str) -> str:
    """Return a number with its noun: ``1 package moved``, ``3 added``."""
    plural = "" if number == 1 else "es" if thing.endswith("s") else "s"
    return f"{number} {thing}{plural}"


def spelled(versions: set) -> str:
    """Return a package's versions, the lowest first."""
    return ", ".join(sorted(versions, key=order))


def summary(found: dict) -> str:
    """Return what moved in a line: how many, of each kind, and of those
    that moved how many took their own requirements with them."""
    words = ", ".join(
        f"{counted(len(found[kind]), 'package')} {kind}"
        for kind in ("moved", "added", "removed")
    )
    line = words[0].upper() + words[1:] + "."
    requirements = found.get("requirements") or []
    if requirements:
        line += f" {len(requirements)} of them with their own requirements changed."
    return line


def headline(found: dict) -> str:
    """Return what moved in few words: what did move, and nothing of what did not."""
    return ", ".join(
        f"{counted(len(found[kind]), 'package')} {kind}"
        for kind in ("moved", "added", "removed")
        if found[kind]
    )


def table(found: dict) -> str:
    """Return what moved as a table a pull request can show, and under it,
    where there is any, how the moved packages' own requirements moved."""
    lines = ["| package | before | after |", "| --- | --- | --- |"]
    for name, old, new in found["moved"]:
        lines.append(f"| {name} | {spelled(old)} | {spelled(new)} |")
    for name, new in found["added"]:
        lines.append(f"| {name} | — | {spelled(new)} |")
    for name, old in found["removed"]:
        lines.append(f"| {name} | {spelled(old)} | — |")
    if found.get("requirements"):
        lines += [
            "",
            "| package | its own requirements, before → after |",
            "| --- | --- |",
        ]
        lines += [
            f"| {name} | {'; '.join(changes)} |"
            for name, changes in found["requirements"]
        ]
    return "\n".join(lines)


def of_requirements(found: dict) -> str:
    """Return the sentence the description adds when a moved package took
    its own requirements with it; nothing when none did."""
    requirements = found.get("requirements") or []
    if not requirements:
        return ""
    return (
        "\n\nA package's own requirements move with it: the second table says "
        f"how, for {len(requirements)} of those that moved."
    )


def title(found: dict) -> str:
    """Return the pull request's title."""
    return f"chore(deps): the lock, resolved again -- {headline(found)}"


def body(found: dict, run_url: str, base: str, sha: str) -> str:
    """Return the pull request's description."""
    return f"""\
{summary(found)}

Opened by the *Lock refresh* workflow ([the run]({run_url})) with its own token. Poetry resolved `poetry.lock` again from `pyproject.toml` as it stands on `{base}` (`{sha}`). No other file is changed.

{table(found)}{of_requirements(found)}

**Its CI waits for an approval.** GitHub starts no workflow for what a workflow's own token does, with one exception: a pull request it opens gets its runs in an approval-required state, and someone with write access starts them with *Approve workflows to run*, in the merge box. Until then the checks read *waiting*. When `build` is green, merge it as any other.

If this is still open when the next month's run comes, that run updates it.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
"""


def now_by_utc() -> datetime:
    """Return the time by UTC: the month is the scheduler's, not the machine's."""
    return datetime.now(timezone.utc)


def owed(runner=run, now=None, branch: str = "main", workflow: str = WORKFLOW) -> int:
    """Ask whether this month's refresh is still owed; return an exit code.

    A month owes one refresh, and has had it when a run of ``workflow`` has
    succeeded on ``branch`` since the first of the month by UTC: that run
    opened a pull request, brought the one open up to date, or found that
    nothing moved. It is still owed when none has -- the scheduled run was
    dropped, or failed -- and the run asking is then the month's. What
    cannot be told is not guessed: an API that refuses, or answers
    something that is not a list of runs, fails the command.
    """
    since = (now or now_by_utc()).replace(day=1).strftime("%Y-%m-%d")
    asked = runner(
        [
            "gh",
            "run",
            "list",
            "--workflow",
            workflow,
            "--branch",
            branch,
            "--status",
            "success",
            "--created",
            f">={since}",
            "--limit",
            "1",
            "--json",
            "databaseId,event,createdAt",
        ],
        capture=True,
    )
    cannot = (
        f"cannot tell whether a run of {workflow} has succeeded on {branch} "
        f"since {since}"
    )
    if asked.returncode != 0:
        print(
            f"{cannot}: gh run list failed (exit {asked.returncode}) "
            f"{asked.stderr.strip()}",
            file=sys.stderr,
        )
        return FAILED
    try:
        runs = json.loads(asked.stdout)
    except ValueError:
        runs = None
    if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
        print(
            f"{cannot}: gh run list answered what is not a list of runs",
            file=sys.stderr,
        )
        return FAILED
    if runs:
        first = runs[0]
        print(
            f"A run of {workflow} has succeeded on {branch} since {since}: "
            f"run {first.get('databaseId')}, a {first.get('event')} created at "
            f"{first.get('createdAt')}. This month's refresh is not owed again."
        )
        return NOTHING
    print(
        f"No run of {workflow} has succeeded on {branch} since {since}: "
        "this month's refresh is still owed."
    )
    return RESOLVED


def resolve(runner=run, sleep=time.sleep, attempts=ATTEMPTS, wait=WAIT) -> int:
    """Resolve the lock again where pyproject.toml stands; return an exit code.

    A refresh starts from the lock that is committed: one already changed
    in the checkout is refused, for what moved would then not be poetry's
    doing alone.
    """
    if runner(["git", "diff", "--quiet", "HEAD", "--", str(LOCK)]).returncode != 0:
        print(
            f"{LOCK} is already changed here; a refresh starts from what is committed",
            file=sys.stderr,
        )
        return FAILED
    before = LOCK.read_bytes()
    for attempt in range(1, attempts + 1):
        done = runner(["poetry", "lock", "--regenerate"])
        if done.returncode == 0:
            break
        if attempt < attempts:
            print(
                f"Poetry could not resolve the lock (exit {done.returncode}); again in {wait} s"
            )
            sleep(wait)
    else:
        print("Poetry could not resolve the lock", file=sys.stderr)
        return FAILED
    if LOCK.read_bytes() == before:
        print("The lock is current: nothing moved.")
        return NOTHING
    if runner(["poetry", "check", "--lock"]).returncode != 0:
        print("the resolved lock does not match pyproject.toml", file=sys.stderr)
        return FAILED
    found = moved(before.decode("utf-8"), LOCK.read_text(encoding="utf-8"))
    print(summary(found))
    print(table(found))
    return RESOLVED


def propose(runner=run, run_url: str = "", branch: str = BRANCH, resolved=None) -> int:
    """Commit the lock that moved, push it, and open the pull request.

    ``resolved`` is where the lock the other job resolved lies, where that
    is not ``poetry.lock`` itself: it is put there first. A file that is
    not there is refused, and nothing else is done.
    """
    if resolved is not None:
        try:
            LOCK.write_bytes(Path(resolved).read_bytes())
        except OSError as refused:
            print(f"the resolved lock is not at {resolved}: {refused}", file=sys.stderr)
            return FAILED
    committed = runner(["git", "show", f"HEAD:{LOCK}"], capture=True)
    if committed.returncode != 0:
        print(f"cannot read the committed {LOCK}: {committed.stderr}", file=sys.stderr)
        return FAILED
    found = moved(committed.stdout, LOCK.read_text(encoding="utf-8"))
    if not any(found.values()):
        print("The lock did not move: nothing to propose.")
        return NOTHING

    def said(argv, capture=False):
        done = runner(argv, capture=capture)
        if done.returncode != 0:
            print(
                f"{' '.join(argv[:3])} failed (exit {done.returncode})", file=sys.stderr
            )
            return None
        return done

    head = said(["git", "rev-parse", "HEAD"], capture=True)
    base = said(["git", "rev-parse", "--abbrev-ref", "HEAD"], capture=True)
    if head is None or base is None:
        return FAILED
    sha, on = head.stdout.strip(), base.stdout.strip()
    with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False) as kept:
        kept.write(body(found, run_url, on, sha))
        description = kept.name
    steps = (
        ["git", "checkout", "-B", branch],
        ["git", "add", str(LOCK)],
        [
            "git",
            "-c",
            f"user.name={AUTHOR[0]}",
            "-c",
            f"user.email={AUTHOR[1]}",
            "commit",
            "--no-verify",
            "-m",
            f"{title(found)}\n\nResolved again from {on} at {sha} by the Lock refresh workflow.\n"
            "\nCo-Authored-By: Claude Code <noreply@anthropic.com>\n",
        ],
        ["git", "push", "--force", "origin", branch],
        [
            "gh",
            "pr",
            "list",
            "--head",
            branch,
            "--state",
            "open",
            "--json",
            "number",
            "--jq",
            "length",
        ],
    )
    for argv in steps:
        done = said(argv, capture=argv[0] == "gh")
        if done is None:
            return FAILED
        if argv[0] == "gh":
            open_already = done.stdout.strip() != "0"
    opening = (
        [
            "gh",
            "pr",
            "edit",
            branch,
            "--title",
            title(found),
            "--body-file",
            description,
        ]
        if open_already
        else [
            "gh",
            "pr",
            "create",
            "--base",
            on,
            "--head",
            branch,
            "--title",
            title(found),
            "--body-file",
            description,
        ]
    )
    if said(opening) is None:
        return FAILED
    print(
        (
            "updated the open pull request on "
            if open_already
            else "opened a pull request on "
        )
        + branch
    )
    print(summary(found))
    return RESOLVED


def main(argv=None, runner=run, sleep=time.sleep) -> int:
    """Do what ``argv`` asks; return the command's exit code."""
    argv = sys.argv[1:] if argv is None else argv
    parser = argparse.ArgumentParser(
        prog="refresh_lock.py",
        description="Resolve the lock again, and put what moved to the repository.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    asking = commands.add_parser(
        "owed", help="ask whether this month's refresh is still owed"
    )
    asking.add_argument("--branch", default="main", help="the branch the run is on")
    locking = commands.add_parser("lock", help="resolve the lock again")
    locking.add_argument("--attempts", type=int, default=ATTEMPTS)
    locking.add_argument("--wait", type=int, default=WAIT)
    proposing = commands.add_parser(
        "propose", help="commit it and open the pull request"
    )
    proposing.add_argument("--run", default="", help="the URL of the workflow run")
    proposing.add_argument("--branch", default=BRANCH)
    proposing.add_argument(
        "--lock", default=None, help="where the resolved lock is, if not poetry.lock"
    )
    args = parser.parse_args(argv)
    if not LOCK.is_file():
        print(
            f"problem: no {LOCK} here; run from the root of a checkout", file=sys.stderr
        )
        return USAGE
    if args.command == "owed":
        return owed(runner, branch=args.branch)
    if args.command == "lock":
        return resolve(runner, sleep, args.attempts, args.wait)
    return propose(runner, args.run, args.branch, args.lock)


if __name__ == "__main__":
    raise SystemExit(main())
