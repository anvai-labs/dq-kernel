#!/usr/bin/env python3
# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Prove that a release's files are what this workflow built, signed and
attested, and say how a user checks the same.

Usage, from the root of a checkout:

    python scripts/check_release.py check --dist dist --evidence release
        --repository OWNER/REPO --identity URL --source-digest SHA
        [--expect-tag TAG] [--negative-test]
    python scripts/check_release.py check --dist DIR --evidence DIR
        --repository OWNER/REPO --identity URL --from-bundle [--negative-test]
    python scripts/check_release.py pypi --dist dist --repository OWNER/REPO
        [--negative-test]
    python scripts/check_release.py notes --dist dist --evidence release
        --repository OWNER/REPO --identity URL --tag TAG --source-digest SHA

``check`` is the verify step of ``release.yml``. A release is a wheel, an
sdist and an SBOM. Each must carry a signature beside it,
``<file>.sigstore.json``, made by this workflow's own identity:
``sigstore verify identity`` answers that, and refuses a file whose bytes
are not the ones signed. Each must also have a provenance attestation made
by the same identity, which ``gh attestation verify`` answers from GitHub's
attestation service, pinned to the source commit, or from the bundle
attached to the release. On a tag, the identity must name the tag and the
tag must be ``v<version>`` of the files: a tag that names another version
releases nothing.

With ``--negative-test`` the checks are asked to prove themselves. For each
file a copy with one byte appended goes through the same command with the
file swapped, its real signature beside it under the copy's name, and only
after the file itself has passed. Each check must refuse the copy with the
exit status of a failed verification. A missing file is not that:
``sigstore`` exits 2 for it, as for any misused command line, so a test
that asked only for a non-zero status would pass on a changed copy whose
signature was missing, which proves nothing.

``pypi`` runs once PyPI has the files. ``pypi-attestations verify pypi``
checks that the file built here is the one PyPI holds an attestation for,
and that what ``pip`` would install carries one; and PyPI's own record must
name this repository's release workflow as the publisher. PyPI may answer a
moment after the upload, so each question is tried again.

``notes`` writes a release's notes: what it carries, and the commands that
verify it. They are built by the functions that run them in ``check`` and
``pypi``, so the notes cannot say one thing and the run another.

Nothing is refused on a tool's word alone. The identity a file must be
signed with is worked out from the run and given to every check; it is
never read back from a certificate or from a tool's output. A tool that
exits with anything but success fails its check, and a tool that cannot be
run fails it too.

Why CI needs this: nothing checked the release of 0.2.0 before it was
published, or what PyPI served after. The tools that built it were
installed unpinned, its SBOM described the runner, and nothing was signed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.parse
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

#: The OIDC issuer of GitHub Actions: the only one that may have issued the
#: token a signature's certificate was made from.
ISSUER = "https://token.actions.githubusercontent.com"
#: Where PyPI serves the attestations it holds for one file.
PYPI_INTEGRITY = "https://pypi.org/integrity"
#: The workflow that makes a release, as its identity names it and as PyPI
#: names its publisher, and the environment the publishing job runs in.
WORKFLOW = "release.yml"
ENVIRONMENT = "pypi"

SIGNATURE = ".sigstore.json"
PROVENANCE = ".provenance.sigstore.json"
SBOM = ".cdx.json"
#: The Poetry group the release's SBOM is of. By default cyclonedx-py takes
#: the development group too, and lists its tools as required components of
#: the release.
MAIN = "main"

#: The exit status of each tool when it verified a file and found it wrong.
FAILED = 1
#: How often a question to PyPI is asked, and how long the wait between.
ATTEMPTS = 6
WAIT = 10.0
#: No verification is given longer than this, in seconds.
TIMEOUT = 600
#: How much of what a tool said is repeated when it refused a file.
SAID = 400
#: The width of the terminal the tools are told they have. sigstore lays
#: out what it says for one, and with none it wraps at 80 columns: quoted
#: in a log, a reason came out cut in the middle of a word.
COLUMNS = "240"

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
REQUIREMENTS = REPOSITORY_ROOT / "requirements" / "release.in"
LOCK = REPOSITORY_ROOT / "poetry.lock"
CHANGELOG = REPOSITORY_ROOT / "CHANGELOG.md"

_WHEEL = re.compile(r"^(?P<project>[^-]+)-(?P<version>[^-]+)-[^-]+-[^-]+-[^-]+\.whl$")
_SDIST = re.compile(r"^(?P<project>.+)-(?P<version>[^-]+)\.tar\.gz$")
_IDENTITY = re.compile(
    r"^https://github\.com/(?P<repository>[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)"
    r"/\.github/workflows/(?P<workflow>[A-Za-z0-9_.-]+)@(?P<ref>\S+)$"
)


class Refused(Exception):
    """A release that is not what it should be, and why."""

    def __init__(self, problems: Sequence[str]):
        super().__init__("; ".join(problems))
        self.problems = list(problems)


@dataclass(frozen=True)
class Tools:
    """The commands the checks are made with."""

    sigstore: Sequence[str] = ("sigstore",)
    gh: Sequence[str] = ("gh",)
    pypi_attestations: Sequence[str] = ("pypi-attestations",)


@dataclass(frozen=True)
class File:
    """One artifact of a release: the wheel, the sdist, or the SBOM."""

    path: Path
    kind: str

    @property
    def name(self) -> str:
        return self.path.name

    @property
    def signature(self) -> Path:
        """Where ``sigstore sign`` writes, and ``sigstore verify`` reads."""
        return self.path.with_name(self.name + SIGNATURE)


@dataclass(frozen=True)
class Release:
    """The files of one release."""

    project: str
    version: str
    wheel: File
    sdist: File
    sbom: File
    provenance: Path

    @property
    def distributions(self) -> tuple[File, File]:
        """What is published to PyPI."""
        return (self.wheel, self.sdist)

    @property
    def files(self) -> tuple[File, File, File]:
        """What is signed and attested."""
        return (self.wheel, self.sdist, self.sbom)


# ------------------------------------------------------------------- the files


def normalize(name: str) -> str:
    """The name PyPI knows a project by: ``dq_kernel`` and ``dq-kernel`` are one."""
    return re.sub(r"[-_.]+", "-", name).lower()


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _one(directory: Path, suffix: str) -> Path:
    """Return the one file of ``directory`` ending in ``suffix``, or refuse."""
    if not directory.is_dir():
        raise Refused([f"{directory} is not a directory"])
    found = [
        path
        for path in directory.iterdir()
        if path.is_file() and path.name.endswith(suffix)
    ]
    if len(found) != 1:
        raise Refused(
            [
                f"{directory} holds {len(found)} files ending in {suffix}, "
                "where a release has one"
            ]
        )
    return found[0]


def find_distributions(dist: Path) -> tuple[str, str, File, File]:
    """Return the project, the version, the wheel and the sdist in ``dist``."""
    wheel, sdist = _one(dist, ".whl"), _one(dist, ".tar.gz")
    wheel_name, sdist_name = _WHEEL.match(wheel.name), _SDIST.match(sdist.name)
    problems = []
    if not wheel_name:
        problems.append(f"{wheel.name} is not a wheel's name")
    if not sdist_name:
        problems.append(f"{sdist.name} is not an sdist's name")
    if problems:
        raise Refused(problems)
    project, other = normalize(wheel_name["project"]), normalize(sdist_name["project"])
    if other != project:
        problems.append(f"the wheel is of {project} and the sdist of {other}")
    if wheel_name["version"] != sdist_name["version"]:
        problems.append(
            f"the wheel is of version {wheel_name['version']} "
            f"and the sdist of {sdist_name['version']}"
        )
    if problems:
        raise Refused(problems)
    return project, wheel_name["version"], File(wheel, "wheel"), File(sdist, "sdist")


def find_release(dist: Path, evidence: Path) -> Release:
    """Return the release in ``dist`` and ``evidence``, or refuse it."""
    project, version, wheel, sdist = find_distributions(dist)
    sbom = _one(evidence, SBOM)
    expected = f"{project}-{version}{SBOM}"
    if sbom.name != expected:
        raise Refused([f"the SBOM is {sbom.name}, where this release's is {expected}"])
    return Release(
        project,
        version,
        wheel,
        sdist,
        File(sbom, "sbom"),
        evidence / f"{project}-{version}{PROVENANCE}",
    )


def sbom_problems(
    path: Path, project: str, version: str, lock: Path | None = None
) -> tuple[list[str], dict]:
    """Judge the SBOM against the lock, and return what it holds.

    The SBOM is of this release and of no other: it names the project and
    the version of the files beside it. It is of the ``main`` group of the
    lock, exactly: no package the lock keeps out of that group is in it, and
    no package of it is left out. The lock is the one of the commit, which
    is the one the SBOM was written from.
    """
    lock = LOCK if lock is None else lock
    unreadable = [f"{path.name} cannot be read as JSON"]
    try:
        sbom = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return unreadable, {}
    if not isinstance(sbom, dict) or sbom.get("bomFormat") != "CycloneDX":
        return [f"{path.name} is not a CycloneDX document"], {}
    root = (sbom.get("metadata") or {}).get("component") or {}
    problems = []
    if normalize(str(root.get("name", ""))) != project:
        problems.append(f"{path.name} describes {root.get('name')!r}, not {project}")
    if root.get("version") != version:
        problems.append(
            f"{path.name} is of version {root.get('version')!r}, not {version}"
        )
    components = sbom.get("components")
    if not isinstance(components, list) or not components:
        return problems + [f"{path.name} lists no component"], {}
    main, _ = lock_groups(lock)
    listed = {normalize(str(component.get("name"))) for component in components}
    outside, missing = sorted(listed - main), sorted(main - listed)
    if outside:
        problems.append(
            f"{path.name} lists what the lock keeps out of its {MAIN} group: "
            + ", ".join(outside[:6])
        )
    if missing:
        problems.append(
            f"{path.name} leaves out what the lock puts in its {MAIN} group: "
            + ", ".join(missing[:6])
        )
    held = {
        "spec": str(sbom.get("specVersion")),
        "components": len(components),
        "optional": sum(
            1 for component in components if component.get("scope") == "optional"
        ),
    }
    held["required"] = held["components"] - held["optional"]
    return problems, held


def lock_groups(lock: Path) -> tuple[set[str], set[str]]:
    """The packages of the lock's ``main`` group, and those of its other groups.

    cyclonedx-py names a component's Poetry group on the direct dependencies
    alone: of the 73 components it writes for this project, 20 carry
    ``cdx:poetry:group`` and 53 carry no property. So which packages are the
    main group's is read from the lock, which says it of every package.
    """
    try:
        packages = tomllib.loads(lock.read_text(encoding="utf-8"))["package"]
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise Refused([f"{lock} cannot be read as a Poetry lock: {error}"]) from error
    groups: tuple[set[str], set[str]] = (set(), set())
    for package in packages:
        groups["main" not in package.get("groups", [])].add(normalize(package["name"]))
    return groups


def changelog_problems(version: str, path: Path | None = None) -> list[str]:
    """Judge whether the changelog tells what ``version`` changed.

    A release notes what it changed: the version must have a dated heading
    of its own in CHANGELOG.md. This is asked before anything is published,
    where it can still stop a release, and not only where the notes are
    written, which is after PyPI has the files.
    """
    path = CHANGELOG if path is None else path
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        return [f"{path.name} cannot be read: {error}"]
    heading = rf"(?m)^## \[{re.escape(version)}\] - \d{{4}}-\d{{2}}-\d{{2}} *$"
    if not re.search(heading, text):
        return [
            f"{path.name} has no dated section for {version}: a release needs "
            f"a heading `## [{version}] - YYYY-MM-DD`"
        ]
    return []


def whole_release_problems(release: Release) -> list[str]:
    """What a release lacks before any tool is asked anything.

    The notes describe the files as signed, and the check reads each
    signature from beside its file, so neither may run without them.
    """
    problems = [
        f"no signature beside {file.name}: {file.signature} is missing"
        for file in release.files
        if not file.signature.is_file()
    ]
    if not release.provenance.is_file():
        problems.append(
            f"no provenance bundle beside the release: {release.provenance} is missing"
        )
    return problems


# ---------------------------------------------------------------- the commands


def signature_command(file: Path, identity: str, issuer: str = ISSUER) -> list[str]:
    """Verify that ``file`` is signed by ``identity``, with the bundle beside it."""
    return [
        "sigstore",
        "verify",
        "identity",
        "--cert-identity",
        identity,
        "--cert-oidc-issuer",
        issuer,
        str(file),
    ]


def provenance_command(
    file: Path,
    repository: str,
    identity: str,
    issuer: str = ISSUER,
    *,
    bundle: Path | None = None,
    source_digest: str | None = None,
) -> list[str]:
    """Verify that ``file`` was built by ``identity`` from ``repository``.

    Answered by GitHub's attestation service and pinned to the source
    commit with ``source_digest``, or by the bundle attached to the
    release, which is all a user who downloaded the assets has.
    """
    command = [
        "gh",
        "attestation",
        "verify",
        str(file),
        "--repo",
        repository,
        "--cert-identity",
        identity,
        "--cert-oidc-issuer",
        issuer,
    ]
    if bundle is not None:
        command += ["--bundle", str(bundle)]
    if source_digest is not None:
        command += ["--source-digest", source_digest]
    return command


def pypi_command(file: str, repository: str) -> list[str]:
    """Verify the attestation PyPI holds for ``file``.

    ``file`` is a path, for the file built here, or ``pypi:<name>`` for the
    one PyPI serves.
    """
    return [
        "pypi-attestations",
        "verify",
        "pypi",
        "--repository",
        f"https://github.com/{repository}",
        file,
    ]


def identity_problems(
    identity: str, repository: str, expect_tag: str, version: str
) -> list[str]:
    """Judge the identity every file must be signed with."""
    match = _IDENTITY.match(identity)
    if not match:
        return [
            "the identity is not a GitHub workflow's, "
            "https://github.com/<owner>/<repo>/.github/workflows/<file>@<ref>: "
            + identity
        ]
    problems = []
    if match["repository"].lower() != repository.lower():
        problems.append(
            f"the identity is {match['repository']}'s, where this release is {repository}'s"
        )
    if match["workflow"] != WORKFLOW:
        problems.append(
            f"the identity is of {match['workflow']}, where a release is made by {WORKFLOW}"
        )
    if expect_tag:
        if match["ref"] != f"refs/tags/{expect_tag}":
            problems.append(
                f"the identity is of {match['ref']}, where this release is made "
                f"by the tag {expect_tag}"
            )
        if expect_tag != f"v{version}":
            problems.append(
                f"the tag is {expect_tag} and the files are of version {version}: "
                "a tag must be v, and the version it releases"
            )
    return problems


def said(output: str) -> str:
    """What a tool said, on one line, without what only points elsewhere."""
    kept = [
        " ".join(line.split())
        for line in output.splitlines()
        if line.strip() and not line.startswith("For detailed error information")
    ]
    return " | ".join(kept)[:SAID]


@dataclass(frozen=True)
class Check:
    """One question asked of a file, with the command that asks it."""

    kind: str
    command: list[str]

    def ask(self, tools: Tools) -> tuple[int, str]:
        """Ask it. The command is printed first, so the log holds what was run."""
        print(f"$ {shlex.join(self.command)}")
        try:
            done = subprocess.run(
                [*getattr(tools, self.command[0].replace("-", "_")), *self.command[1:]],
                capture_output=True,
                text=True,
                timeout=TIMEOUT,
                check=False,
                env={**os.environ, "COLUMNS": COLUMNS},
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            # A tool that cannot be run has an exit status of its own, so
            # that it is never mistaken for a pass.
            return -256, f"{self.command[0]} could not be run: {error}"
        return done.returncode, said(done.stdout + done.stderr)


def checks_for(file: File, args: argparse.Namespace, provenance: Path) -> list[Check]:
    """The two checks made of one file: its signature, and its provenance."""
    return [
        Check("signature", signature_command(file.path, args.identity, args.issuer)),
        Check(
            "provenance",
            provenance_command(
                file.path,
                args.repository,
                args.identity,
                args.issuer,
                bundle=provenance if args.from_bundle else None,
                source_digest=None if args.from_bundle else args.source_digest,
            ),
        ),
    ]


def refused(problems: Sequence[str]) -> int:
    for problem in problems:
        print(f"REFUSED: {problem}")
    return 1


def _how(code: int) -> str:
    return "could not be run" if code < 0 else f"exit {code}"


def _passed(check: Check, what: str, tools: Tools) -> bool:
    code, output = check.ask(tools)
    if code == 0:
        print(f"{what} -- OK")
        return True
    print(f"{what} -- REFUSED ({_how(code)}): {output}")
    return False


def _verdict(code: int) -> tuple[bool, str]:
    """Judge how a check answered a changed copy.

    Only the exit status of a failed verification proves something about the
    copy's bytes: that its bytes are all that is wrong with it is what the
    copy was made for.
    """
    if code == FAILED:
        return True, "refused, exit 1"
    if code == 0:
        return False, "a changed copy PASSED"
    return False, f"refused, but not as a failed verification ({_how(code)})"


def _changed(file: File, scratch: Path) -> File:
    """A copy of ``file`` with one byte appended, its real signature beside it."""
    changed = File(scratch / file.name, file.kind)
    changed.path.write_bytes(file.path.read_bytes() + b"\n")
    changed.signature.write_bytes(file.signature.read_bytes())
    return changed


def negative_test(release: Release, args: argparse.Namespace, tools: Tools) -> bool:
    """Give each check a changed copy of each file; require a failed verification.

    The copy has one byte appended and the file's real signature beside it
    under the copy's name, so its bytes are the only thing wrong with it.
    """
    held = True
    print(
        "negative test: each file with one byte appended, its real signature "
        "beside it, through the same checks"
    )
    with tempfile.TemporaryDirectory() as scratch_name:
        scratch = Path(scratch_name)
        provenance = scratch / release.provenance.name
        provenance.write_bytes(release.provenance.read_bytes())
        for file in release.files:
            for check in checks_for(_changed(file, scratch), args, provenance):
                code, output = check.ask(tools)
                kept, verdict = _verdict(code)
                held = held and kept
                print(
                    f"negative test, {check.kind}: {file.name} -- {verdict}: {output}"
                )
    return held


def check(args: argparse.Namespace, tools: Tools = Tools()) -> int:
    """The verify step: every file signed and attested by this workflow."""
    try:
        release = find_release(args.dist, args.evidence)
        problems = identity_problems(
            args.identity, args.repository, args.expect_tag, release.version
        )
        problems += whole_release_problems(release)
        problems += changelog_problems(release.version)
        sbom_problems_, sbom = sbom_problems(
            release.sbom.path, release.project, release.version
        )
        problems += sbom_problems_
    except Refused as error:
        return refused(error.problems)
    if problems:
        return refused(problems)

    print(
        f"release: {release.project} {release.version} -- "
        + ", ".join(file.name for file in release.files)
    )
    print(f"identity: {args.identity} (issuer {args.issuer})")
    answered = release.provenance.name if args.from_bundle else args.source_digest
    print(f"provenance: answered from {answered}")
    print(f"sbom: CycloneDX {sbom['spec']}, {sbom['components']} components")
    for file in release.files:
        for check_ in checks_for(file, args, release.provenance):
            if not _passed(check_, f"{check_.kind}: {file.name}", tools):
                return 1
    if args.negative_test and not negative_test(release, args, tools):
        return 1
    tail = ", and a changed copy of each is refused" if args.negative_test else ""
    print(f"every file is signed and attested by this workflow{tail}")
    return 0


# ----------------------------------------------------------------------- PyPI


def integrity_url(project: str, version: str, name: str) -> str:
    return f"{PYPI_INTEGRITY}/{project}/{version}/{urllib.parse.quote(name)}/provenance"


def publisher_problems(
    record: object,
    name: str,
    repository: str,
    workflow: str,
    environment: str,
) -> list[str]:
    """Judge whom PyPI names as the publisher of a file."""
    bundles = record.get("attestation_bundles") if isinstance(record, dict) else None
    if not bundles:
        return [f"PyPI holds no attestation for {name}"]
    expected = {
        "kind": "GitHub",
        "repository": repository,
        "workflow": workflow,
        "environment": environment,
    }
    problems = []
    for bundle in bundles:
        publisher = bundle.get("publisher") or {}
        if any(publisher.get(key) != value for key, value in expected.items()):
            problems.append(
                f"PyPI names the publisher of {name} other than {workflow} of "
                f"{repository} in {environment}: {publisher}"
            )
    return problems


def _tried(
    what: str,
    ask: Callable[[], tuple[int, str]],
    attempts: int,
    wait: float,
    sleep: Callable[[float], None],
) -> bool:
    """Ask up to ``attempts`` times, waiting between, and say what was heard."""
    for attempt in range(1, attempts + 1):
        code, output = ask()
        if code == 0:
            print(f"{what} -- OK")
            return True
        print(
            f"{what} -- refused on attempt {attempt} of {attempts} ({_how(code)}): {output}"
        )
        if attempt < attempts:
            sleep(wait)
    return False


def pypi(
    args: argparse.Namespace,
    tools: Tools = Tools(),
    sleep: Callable[[float], None] = time.sleep,
    fetch: Callable[..., object] = urllib.request.urlopen,
) -> int:
    """What PyPI holds once it has the release, attested by this workflow."""
    try:
        project, version, wheel, sdist = find_distributions(args.dist)
    except Refused as error:
        return refused(error.problems)
    print(f"pypi: {project} {version} -- {wheel.name}, {sdist.name}")
    tried = (args.attempts, args.wait, sleep)

    for file in (wheel, sdist):
        check = Check("pypi", pypi_command(str(file.path), args.repository))
        if not _tried(
            f"pypi: {file.name} as built here",
            lambda check=check: check.ask(tools),
            *tried,
        ):
            return 1

    def publisher_of(file: File) -> tuple[int, str]:
        url = integrity_url(project, version, file.name)
        try:
            with fetch(url, timeout=60) as response:
                record = json.load(response)
        except (OSError, ValueError) as error:
            return -256, f"PyPI could not be asked: {error}"
        problems = publisher_problems(
            record, file.name, args.repository, args.workflow, args.environment
        )
        return (1, "; ".join(problems)) if problems else (0, "")

    for file in (wheel, sdist):
        if not _tried(
            f"pypi: the publisher of {file.name}",
            lambda file=file: publisher_of(file),
            *tried,
        ):
            return 1

    for file, command in zip(
        (wheel, sdist), pypi_commands_for((wheel, sdist), args.repository)
    ):
        if not _tried(
            f"pypi: what pip would install, {file.name}",
            lambda command=command: Check("pypi", command).ask(tools),
            *tried,
        ):
            return 1

    if args.negative_test:
        print(
            "negative test: each file with one byte appended, through the same command"
        )
        with tempfile.TemporaryDirectory() as scratch_name:
            for file in (wheel, sdist):
                changed = Path(scratch_name) / file.name
                changed.write_bytes(file.path.read_bytes() + b"\n")
                code, output = Check(
                    "pypi", pypi_command(str(changed), args.repository)
                ).ask(tools)
                kept, verdict = _verdict(code)
                print(f"negative test, pypi: {file.name} -- {verdict}: {output}")
                if not kept:
                    return 1
    tail = ", and a changed copy of each is refused" if args.negative_test else ""
    print(f"PyPI holds this release, attested by this workflow{tail}")
    return 0


# ------------------------------------------------------------------ the notes


def pins(path: Path | None = None) -> dict[str, str]:
    """What ``requirements/release.in`` pins, by package."""
    path = REQUIREMENTS if path is None else path
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise Refused([f"{path} cannot be read: {error}"]) from error
    return dict(
        re.findall(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==(\S+)$", text, re.MULTILINE)
    )


def pypi_commands_for(
    distributions: Sequence[File], repository: str
) -> list[list[str]]:
    """The commands that check what PyPI serves, in the order of the notes."""
    return [pypi_command(f"pypi:{file.name}", repository) for file in distributions]


def asset_commands_for(
    release: Release, repository: str, identity: str, issuer: str = ISSUER
) -> list[list[str]]:
    """The commands a user runs on a release's assets, in the order of the notes.

    The files are named as they lie once the assets are downloaded into one
    directory, with each signature beside its file.
    """
    commands = []
    for file in release.files:
        commands.append(signature_command(Path(file.name), identity, issuer))
        commands.append(
            provenance_command(
                Path(file.name),
                repository,
                identity,
                issuer,
                bundle=Path(release.provenance.name),
            )
        )
    return commands


def notes(args: argparse.Namespace) -> int:
    """Write a release's notes: what it carries, and how it is verified."""
    try:
        release = find_release(args.dist, args.evidence)
        problems = identity_problems(
            args.identity, args.repository, args.tag, release.version
        )
        problems += whole_release_problems(release)
        problems += changelog_problems(release.version)
        sbom_problems_, sbom = sbom_problems(
            release.sbom.path, release.project, release.version
        )
        problems += sbom_problems_
        pinned = pins()
        problems += [
            f"{REQUIREMENTS.name} does not pin {tool}"
            for tool in ("build", "poetry-core")
            if tool not in pinned
        ]
    except Refused as error:
        return refused(error.problems)
    if problems:
        return refused(problems)

    pypi_commands = pypi_commands_for(release.distributions, args.repository)
    asset_commands = asset_commands_for(
        release, args.repository, args.identity, args.issuer
    )

    run = f" ([the run]({args.run_url}))" if args.run_url else ""
    print(
        f"Built, signed and published by `.github/workflows/{WORKFLOW}`{run} "
        f"from commit `{args.source_digest}`, at tag `{args.tag}`."
    )
    print()
    print(
        f"What changed is in the changelog's `{release.version}` section: "
        f"https://github.com/{args.repository}/blob/{args.tag}/CHANGELOG.md."
    )
    print()
    print("| File | SHA-256 |")
    print("| --- | --- |")
    for file in release.files:
        print(f"| `{file.name}` | `{sha256(file.path)}` |")
    print()
    print("## Verifying this release")
    print()
    print("### From PyPI")
    print()
    print("`pip` does not check attestations. These check what it would install:")
    print()
    print("    pip install pypi-attestations")
    for command in pypi_commands:
        print(f"    {shlex.join(command)}")
    print()
    print("### From this release's assets")
    print()
    print(
        "With `sigstore` installed and the GitHub CLI, `gh`, signed in "
        "(`gh auth login`), download every asset into one directory -- each "
        "`*.sigstore.json` then lies beside the file it signs -- and, "
        "standing in it, run:"
    )
    print()
    print("    pip install sigstore")
    for command in asset_commands:
        print(f"    {shlex.join(command)}")
    print()
    print(
        "Each `sigstore` line proves that the file's bytes were signed by that "
        "identity. Each `gh` line proves that the file was built by it, from this "
        "repository. To have GitHub's attestation service answer instead of the "
        "attached bundle, and to require this commit, replace "
        f"`--bundle {release.provenance.name}` with "
        f"`--source-digest {args.source_digest}`."
    )
    print()
    print("### Rebuilding")
    print()
    print(
        "The build is reproducible. From the tag, with the backend it was built "
        "with, the wheel and the sdist above come out with the digests in the table:"
    )
    print()
    print(f"    git checkout {args.tag}")
    print(
        f"    pip install build=={pinned['build']} poetry-core=={pinned['poetry-core']}"
    )
    print("    python -m build --no-isolation")
    print()
    print("### The SBOM")
    print()
    print(
        f"`{release.sbom.name}` lists what the release depends on as locked: "
        f"{sbom['components']} components, {sbom['required']} of them required and "
        f"{sbom['optional']} that an extra brings in (CycloneDX {sbom['spec']}). "
        "Not in it: the JVM libraries Deequ 2.0.21-spark-3.5 and DQDL 1.0.0, which "
        "a Spark session takes from its own `spark.jars`."
    )
    return 0


# ----------------------------------------------------------------------- main


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(
        prog="check_release.py",
        description=(
            "Prove that a release's files are what this workflow built, signed "
            "and attested."
        ),
    )
    commands = root.add_subparsers(dest="command", required=True)

    def asking_for_the_identity(command: argparse.ArgumentParser) -> None:
        command.add_argument("--repository", required=True, help="owner/name")
        command.add_argument(
            "--identity",
            required=True,
            help="https://github.com/<owner>/<repo>/.github/workflows/<file>@<ref>",
        )
        command.add_argument(
            "--issuer",
            default=ISSUER,
            help="the OIDC issuer (default: GitHub Actions')",
        )

    verify = commands.add_parser("check", help="every file signed and attested")
    verify.add_argument(
        "--dist", type=Path, required=True, help="the wheel and the sdist"
    )
    verify.add_argument(
        "--evidence",
        type=Path,
        required=True,
        help="the SBOM and the provenance bundle",
    )
    asking_for_the_identity(verify)
    verify.add_argument("--source-digest", help="the commit the files were built from")
    verify.add_argument(
        "--expect-tag",
        default="",
        help="the identity must name this tag, and the tag must be v<version>",
    )
    verify.add_argument(
        "--from-bundle",
        action="store_true",
        help="answer provenance from the attached bundle, not from GitHub",
    )
    verify.add_argument(
        "--negative-test",
        action="store_true",
        help="require that a changed copy of each file is refused",
    )

    index = commands.add_parser(
        "pypi", help="what PyPI holds, attested by this workflow"
    )
    index.add_argument("--dist", type=Path, required=True)
    index.add_argument("--repository", required=True, help="owner/name")
    index.add_argument(
        "--workflow",
        default=WORKFLOW,
        help="the workflow PyPI must name (default: release.yml)",
    )
    index.add_argument(
        "--environment",
        default=ENVIRONMENT,
        help="the environment it must name (default: pypi)",
    )
    index.add_argument("--attempts", type=int, default=ATTEMPTS)
    index.add_argument("--wait", type=float, default=WAIT)
    index.add_argument("--negative-test", action="store_true")

    written = commands.add_parser("notes", help="write a release's notes")
    written.add_argument("--dist", type=Path, required=True)
    written.add_argument("--evidence", type=Path, required=True)
    asking_for_the_identity(written)
    written.add_argument("--tag", required=True)
    written.add_argument("--source-digest", required=True)
    written.add_argument("--run-url", default="")
    return root


def main(
    argv: Sequence[str] | None = None,
    *,
    tools: Tools = Tools(),
    sleep: Callable[[float], None] = time.sleep,
    fetch: Callable[..., object] = urllib.request.urlopen,
) -> int:
    args = parser().parse_args(argv)
    if args.command == "check" and not args.from_bundle and not args.source_digest:
        parser().error("check needs --source-digest, or --from-bundle")
    if args.command == "notes":
        return notes(args)
    if args.command == "pypi":
        return pypi(args, tools, sleep, fetch)
    return check(args, tools)


if __name__ == "__main__":
    sys.exit(main())
