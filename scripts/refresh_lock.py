#!/usr/bin/env python3
# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Resolve the lock again, and put what moved to the repository.

Usage:
    python scripts/refresh_lock.py lock    [--attempts N] [--wait SECONDS]
    python scripts/refresh_lock.py propose --run URL [--branch NAME] [--lock PATH]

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
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

LOCK = Path("poetry.lock")

#: The exit codes: the lock moved; it did not; Poetry could not resolve it.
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


def run(argv, capture=False):
    """Run ``argv``; return what it did. Its output is shown unless captured."""
    return subprocess.run(
        argv,
        check=False,
        text=True,
        capture_output=capture,
    )


def versions(text: str) -> dict:
    """Return each locked package's versions, by name."""
    locked = {}
    for package in tomllib.loads(text)["package"]:
        locked.setdefault(package["name"], set()).add(package["version"])
    return locked


def moved(before: str, after: str) -> dict:
    """Return what differs between two lock files.

    ``moved`` is ``(name, versions before, versions after)`` for a package
    both hold in other versions; ``added`` and ``removed`` are
    ``(name, versions)`` for a package only one of them holds.
    """
    old, new = versions(before), versions(after)
    return {
        "moved": sorted(
            (name, old[name], new[name])
            for name in old.keys() & new.keys()
            if old[name] != new[name]
        ),
        "added": sorted((name, new[name]) for name in new.keys() - old.keys()),
        "removed": sorted((name, old[name]) for name in old.keys() - new.keys()),
    }


def counted(number: int, thing: str) -> str:
    """Return a number with its noun: ``1 package moved``, ``3 added``."""
    plural = "" if number == 1 else "es" if thing.endswith("s") else "s"
    return f"{number} {thing}{plural}"


def spelled(versions: set) -> str:
    return ", ".join(sorted(versions))


def summary(found: dict) -> str:
    """Return one line of what moved: how many, of each kind."""
    words = ", ".join(
        f"{counted(len(found[kind]), 'package')} {kind}"
        for kind in ("moved", "added", "removed")
    )
    return words[0].upper() + words[1:] + "."


def headline(found: dict) -> str:
    """Return what moved in few words: what did move, and nothing of what did not."""
    return ", ".join(
        f"{counted(len(found[kind]), 'package')} {kind}"
        for kind in ("moved", "added", "removed")
        if found[kind]
    )


def table(found: dict) -> str:
    """Return what moved as a table a pull request can show."""
    lines = ["| package | before | after |", "| --- | --- | --- |"]
    for name, old, new in found["moved"]:
        lines.append(f"| {name} | {spelled(old)} | {spelled(new)} |")
    for name, new in found["added"]:
        lines.append(f"| {name} | — | {spelled(new)} |")
    for name, old in found["removed"]:
        lines.append(f"| {name} | {spelled(old)} | — |")
    return "\n".join(lines)


def title(found: dict) -> str:
    """Return the pull request's title."""
    return f"chore(deps): the lock, resolved again -- {headline(found)}"


def body(found: dict, run_url: str, base: str, sha: str) -> str:
    """Return the pull request's description."""
    return f"""\
{summary(found)}

Opened by the *Lock refresh* workflow ([the run]({run_url})) with its own token. Poetry resolved `poetry.lock` again from `pyproject.toml` as it stands on `{base}` (`{sha}`). Nothing else is changed here.

{table(found)}

**Its CI waits for an approval.** GitHub starts no workflow for what a workflow's own token does, with one exception: a pull request it opens gets its runs in an approval-required state, and someone with write access starts them with *Approve workflows to run*, in the merge box. Until then the checks read *waiting*. When `build` is green, merge it as any other.

If this is still open when the next month's run comes, that run updates it.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
"""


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
    if args.command == "lock":
        return resolve(runner, sleep, args.attempts, args.wait)
    return propose(runner, args.run, args.branch, args.lock)


if __name__ == "__main__":
    raise SystemExit(main())
