# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The release check: what it proves, and what it refuses.

The three tools are stood in for by one small program that answers as each
was measured to (SPEC-003, "What was measured"): ``sigstore`` exits 2 when
a file has no signature beside it and 1 when the file is not the one
signed, ``gh`` finds an attestation by a file's digest, and
``pypi-attestations`` reads a distribution's name from its file name. Where
a stand-in can be told to answer otherwise, the test using it says so. The
real tools are run by the release itself, on every run of the pipeline.
"""

import hashlib
import importlib.util
import io
import json
import os
import re
import shlex
import sys
import tomllib
import urllib.error
import urllib.parse
from pathlib import Path

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPOSITORY_ROOT / "scripts" / "check_release.py"
DOCUMENTED = REPOSITORY_ROOT / "docs" / "index.adoc"


def load():
    """Load the script as a module, registered as importlib asks: it has dataclasses."""
    spec = importlib.util.spec_from_file_location("check_release", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


check = load()

REPOSITORY = "anvai-labs/dq-kernel"
TAG = "v0.4.0"
IDENTITY = (
    f"https://github.com/{REPOSITORY}/.github/workflows/release.yml@refs/tags/{TAG}"
)
ANOTHER_RUN = IDENTITY.replace("refs/tags/v0.4.0", "refs/heads/main")
ISSUER = "https://token.actions.githubusercontent.com"
SOURCE = "6c82dce3567ee6fb54193f11b5961875d7e2d187"
PUBLISHER = {
    "kind": "GitHub",
    "repository": REPOSITORY,
    "workflow": "release.yml",
    "environment": "pypi",
}

#: One program that answers as each tool was measured to. Where its records
#: are, and how it is to misbehave, it is told through the environment.
STAND_IN = """
import hashlib, json, os, sys

tool, *argv = sys.argv[1:]


def option(name):
    return argv[argv.index(name) + 1] if name in argv else None


def digest(path):
    with open(path, "rb") as handle:
        return hashlib.sha256(handle.read()).hexdigest()


def answer(code, text):
    print(text, file=sys.stderr)
    sys.exit(code)


accepts_changed = bool(os.environ.get("FAKE_ACCEPT_CHANGED"))

with open(os.environ["FAKE_LOG"], "a") as log:
    asked = argv[2] if tool == "gh" else argv[-1]
    bundle = (option("--bundle") or asked + ".sigstore.json") if tool == "sigstore" else None
    log.write(json.dumps([tool, asked, digest(bundle) if bundle else None,
                          os.environ.get("COLUMNS")]) + "\\n")

if tool == "sigstore":
    # verify identity [--bundle B] --cert-identity ID --cert-oidc-issuer ISS FILE
    file = argv[-1]
    bundle = option("--bundle") or file + ".sigstore.json"
    try:
        with open(bundle) as handle:
            signed = json.load(handle)
    except OSError:
        answer(2, "sigstore: error: Missing verification materials for "
                 + file + ": " + file + ".sigstore.json")
    if signed["identity"] != option("--cert-identity"):
        answer(1, "ERROR    Certificate's SANs do not match")
    if signed["issuer"] != option("--cert-oidc-issuer"):
        answer(1, "ERROR    Certificate's OIDCIssuer does not match")
    if digest(file) != signed["sha256"] and not accepts_changed:
        answer(int(os.environ.get("FAKE_DIGEST_EXIT", "1")),
               "ERROR    Bundle message digest mismatch")
    print("OK: " + file)
elif tool == "gh":
    # attestation verify FILE --repo R [--bundle B] --cert-identity ID
    #                   --cert-oidc-issuer ISS [--source-digest SHA]
    file = argv[2]
    with open(option("--bundle") or os.environ["FAKE_ATTESTATIONS"]) as handle:
        text = handle.read()
    entries = ([json.loads(line) for line in text.splitlines() if line.strip()]
               if option("--bundle") else json.loads(text))
    for entry in entries:
        if entry["sha256"] != digest(file):
            continue
        if (entry["identity"] != option("--cert-identity")
                or entry["issuer"] != option("--cert-oidc-issuer")):
            answer(1, 'Error: verifying with issuer "sigstore.dev"')
        wanted = option("--source-digest")
        if wanted is not None and wanted != entry["source"]:
            answer(1, "Error: expected SourceRepositoryDigest to be " + wanted
                   + ", got " + entry["source"])
        sys.exit(0)
    answer(1, "Error: HTTP 404: Not Found")
else:
    # verify pypi --repository URL FILE
    file = argv[-1]
    served = file.startswith("pypi:")
    name = file[len("pypi:"):] if served else os.path.basename(file)
    if served and os.environ.get("FAKE_REFUSE_SERVED"):
        answer(1, 'Provenance for file "' + name + '" was not found')
    with open(os.environ["FAKE_CALLS"], "a") as calls:
        calls.write(name + "\\n")
    with open(os.environ["FAKE_CALLS"]) as calls:
        asked_before = sum(1 for _ in calls)
    if asked_before <= int(os.environ.get("FAKE_PYPI_QUIET", "0")):
        answer(1, 'Provenance for file "' + name + '" was not found')
    with open(os.environ["FAKE_PYPI"]) as handle:
        held = json.load(handle)
    if name not in held:
        answer(1, 'Provenance for file "' + name + '" was not found')
    if not served and digest(file) != held[name]["sha256"] and not accepts_changed:
        answer(1, "Verification failed for " + name
               + ": Verification failed: subject does not match distribution digest")
    if held[name]["repository"] != option("--repository"):
        answer(1, 'Verification failed: provenance was signed by repository "someone/else",'
                 ' expected "' + option("--repository").removeprefix("https://github.com/") + '"')
    print("OK: " + name)
"""


@pytest.fixture(scope="session")
def stand_in(tmp_path_factory):
    path = tmp_path_factory.mktemp("stood-in-for") / "the_tools.py"
    path.write_text(STAND_IN, encoding="utf-8")
    return path


@pytest.fixture
def tools(stand_in):
    """The check, with each tool stood in for by the program above."""
    return check.Tools(
        sigstore=[sys.executable, str(stand_in), "sigstore"],
        gh=[sys.executable, str(stand_in), "gh"],
        pypi_attestations=[sys.executable, str(stand_in), "pypi-attestations"],
    )


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def cyclonedx(*components, version="0.4.0", project="dq-kernel"):
    """An SBOM as cyclonedx-py writes one, with the given components.

    A component is a name, or a name and what else the tool writes of it.
    cyclonedx-py names a component's Poetry group on the direct dependencies
    alone, so no component here says which group it is in: the lock does.
    """
    pairs = [
        component if isinstance(component, tuple) else (component, {})
        for component in components
    ]
    return {
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "metadata": {
            "component": {"name": project, "version": version, "type": "library"}
        },
        "components": [
            {"type": "library", "name": name, "version": "1.0", **rest}
            for name, rest in pairs
        ],
    }


def unasked(url, timeout=None):
    raise AssertionError(f"PyPI was asked for {url}")


class Release:
    """A release laid out as the workflow lays one out.

    ``dist`` holds the wheel and the sdist, ``release`` the SBOM and the
    provenance bundle, and each signature lies beside its file; made
    ``flat``, all of it lies in one directory, as it does once a user has
    downloaded the assets. The stand-ins answer from ``attestations``
    (GitHub's service, and the bundle attached to the release) and from
    ``pypi`` (what PyPI holds), which the methods below keep as the release
    is tampered with.
    """

    def __init__(self, root, monkeypatch, *, flat=False, version="0.4.0"):
        self.root = root
        self.version = version
        self.attestations, self.pypi = [], {}
        self.publisher, self.failing = PUBLISHER, 0
        self.dist = Path("assets") if flat else root / "dist"
        self.evidence = self.dist if flat else root / "release"
        for name in ("LOG", "CALLS", "ATTESTATIONS", "PYPI"):
            monkeypatch.setenv(f"FAKE_{name}", str(root / f"{name.lower()}.json"))
        # A flat release is named as a user's downloaded assets are, relative
        # to where the user stands: so the tests stand in ``root``.
        monkeypatch.chdir(root)
        self.dist.mkdir(parents=True, exist_ok=True)
        self.evidence.mkdir(parents=True, exist_ok=True)
        names = [
            (self.dist / f"dq_kernel-{version}-py3-none-any.whl", "wheel"),
            (self.dist / f"dq_kernel-{version}.tar.gz", "sdist"),
            (self.evidence / f"dq-kernel-{version}.cdx.json", "sbom"),
        ]
        self.wheel, self.sdist, self.sbom = (
            check.File(path, kind) for path, kind in names
        )
        self.files = [self.wheel, self.sdist, self.sbom]
        self.provenance = self.evidence / f"dq-kernel-{version}{check.PROVENANCE}"
        # The lock of the commit: which packages are the main group's.
        self.lock = root / "poetry.lock"
        self.write_lock()
        monkeypatch.setattr(check, "LOCK", self.lock)
        # The changelog of the commit, which notes the release.
        self.changelog = root / "CHANGELOG.md"
        self.changelog.write_text(
            f"## [Unreleased]\n\n## [{version}] - 2026-11-29\n\n### Added\n\n- everything\n",
            encoding="utf-8",
        )
        monkeypatch.setattr(check, "CHANGELOG", self.changelog)
        for file in self.files:
            file.path.write_bytes(
                b"the " + file.kind.encode() + b" of " + version.encode()
            )
        self.write_sbom(
            cyclonedx("pyhocon", ("pyspark", {"scope": "optional"}), version=version)
        )
        for file in self.files:
            self.sign(file)
            self.attest(file)
            self.publish(file)

    def write_lock(self, *groups):
        """Write the lock: ``("main", ["pyhocon", "pyspark"]), ("dev", ["pytest"])``."""
        groups = groups or (("main", ["pyhocon", "pyspark"]), ("dev", ["pytest"]))
        self.lock.write_text(
            "".join(
                f'[[package]]\nname = "{name}"\ngroups = {json.dumps([group])}\n\n'
                for group, names in groups
                for name in names
            ),
            encoding="utf-8",
        )

    def write_sbom(self, document):
        """Write ``document`` as the SBOM, signed and attested as it now is."""
        text = document if isinstance(document, str) else json.dumps(document)
        self.sbom.path.write_text(text, encoding="utf-8")
        self.sign(self.sbom)
        self.attest(self.sbom)

    def sign(self, file, *, identity=IDENTITY, issuer=ISSUER):
        """Sign ``file`` as it is now: sigstore, writing the bundle beside it."""
        file.signature.write_text(
            json.dumps(
                {"identity": identity, "issuer": issuer, "sha256": sha256(file.path)}
            ),
            encoding="utf-8",
        )

    def attest(self, file, source=SOURCE):
        """Attest ``file`` as it is now: GitHub's service, and the attached bundle."""
        kept = [entry for entry in self.attestations if entry["name"] != file.name]
        self.attestations = kept + [
            {
                "name": file.name,
                "sha256": sha256(file.path),
                "identity": IDENTITY,
                "issuer": ISSUER,
                "source": source,
            }
        ]
        Path(os.environ["FAKE_ATTESTATIONS"]).write_text(
            json.dumps(self.attestations), encoding="utf-8"
        )
        self.provenance.write_text(
            "".join(json.dumps(entry) + "\n" for entry in self.attestations),
            encoding="utf-8",
        )

    def publish(self, file, repository=f"https://github.com/{REPOSITORY}"):
        """Have PyPI hold ``file`` as it is now, attested by ``repository``."""
        self.pypi[file.name] = {"sha256": sha256(file.path), "repository": repository}
        Path(os.environ["FAKE_PYPI"]).write_text(
            json.dumps(self.pypi), encoding="utf-8"
        )

    def change(self, file):
        """One byte appended: the file is no longer the one that was signed."""
        file.path.write_bytes(file.path.read_bytes() + b"\n")

    def asked(self):
        """What the stand-ins were asked, in order: the tool, the file, its bundle's digest."""
        log = Path(os.environ["FAKE_LOG"])
        if not log.exists():
            return []
        return [json.loads(line) for line in log.read_text().splitlines()]

    def fetch(self, url, timeout=None):
        """Answer as PyPI's integrity API does, once it is ready to."""
        if self.failing:
            self.failing -= 1
            raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
        bundles = [{"publisher": self.publisher}] if self.publisher else []
        return io.BytesIO(json.dumps({"attestation_bundles": bundles}).encode())


@pytest.fixture
def release(tmp_path, monkeypatch):
    return Release(tmp_path, monkeypatch)


class Run:
    """What one run of the check exited with, and what it said."""

    def __init__(self, code, out):
        self.code, self.out = code, out

    def said(self, *words):
        """The lines that hold every one of ``words``."""
        return [
            line
            for line in self.out.splitlines()
            if all(word in line for word in words)
        ]

    def commands(self):
        """The commands it ran, as it printed them."""
        return [shlex.split(line[2:]) for line in self.said("$ ")]


def run(argv, tools, capsys, *, release=None, waits=None, fetch=None):
    """Run the check once with the tools stood in for."""
    asked = fetch or (release.fetch if release else unasked)
    code = check.main(
        argv,
        tools=tools,
        sleep=(waits if waits is not None else []).append,
        fetch=asked,
    )
    return Run(code, capsys.readouterr().out)


def check_argv(release, *words, flat=False):
    """Ask for the check on ``release``, made by its tag, as the workflow does."""
    return [
        "check",
        "--dist",
        str(release.dist),
        "--evidence",
        str(release.evidence),
        "--repository",
        REPOSITORY,
        "--identity",
        IDENTITY,
        "--source-digest",
        SOURCE,
        "--expect-tag",
        TAG,
        *words,
    ]


# ------------------------------------------------------------- what passes


def test_a_release_signed_and_attested_by_this_workflow_passes(release, tools, capsys):
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 0, result.out
    for file in release.files:
        assert result.said(f"signature: {file.name}", "OK")
        assert result.said(f"provenance: {file.name}", "OK")
    assert result.said("every file is signed and attested by this workflow")
    assert not result.said("REFUSED")


def test_each_command_is_printed_as_it_was_run(release, tools, capsys):
    """The run's log is the evidence: it holds exactly what was asked of each tool."""
    result = run(check_argv(release), tools, capsys, release=release)
    commands = [tuple(command) for command in result.commands()]
    for file in release.files:
        assert tuple(check.signature_command(file.path, IDENTITY)) in commands
        assert (
            tuple(
                check.provenance_command(
                    file.path, REPOSITORY, IDENTITY, source_digest=SOURCE
                )
            )
            in commands
        )
    assert len(commands) == 2 * len(release.files)


def test_provenance_can_be_answered_from_the_bundle_attached_to_the_release(
    release, tools, capsys
):
    """A user who downloaded the assets has no attestation service to ask
    and no commit to pin: the bundle attached is all there is."""
    Path(os.environ["FAKE_ATTESTATIONS"]).write_text("[]", encoding="utf-8")
    assert run(check_argv(release), tools, capsys, release=release).code == 1
    result = run(check_argv(release, "--from-bundle"), tools, capsys, release=release)
    assert result.code == 0, result.out
    for command in result.commands():
        if command[0] == "gh":
            assert command[command.index("--bundle") + 1] == str(release.provenance)
            assert "--source-digest" not in command


# ------------------------------------------- what is refused before any tool


@pytest.mark.parametrize(
    "damage, said",
    [
        ("version", "the wheel is of version 0.4.0 and the sdist of 0.4.1"),
        ("project", "the wheel is of dq-kernel and the sdist of another-kernel"),
        ("second wheel", "holds 2 files ending in .whl, where a release has one"),
        ("sbom", "the SBOM is dq-kernel-0.3.0.cdx.json, where this release's is"),
        ("provenance", "no provenance bundle beside the release"),
        ("signature", "no signature beside dq_kernel-0.4.0-py3-none-any.whl"),
    ],
)
def test_a_release_that_is_not_whole_is_refused_before_any_tool_runs(
    release, tools, capsys, damage, said
):
    if damage == "version":
        release.sdist.path.rename(release.dist / "dq_kernel-0.4.1.tar.gz")
    elif damage == "project":
        release.sdist.path.rename(release.dist / "another_kernel-0.4.0.tar.gz")
    elif damage == "second wheel":
        release.wheel.path.with_name("dq_kernel-0.4.1-py3-none-any.whl").write_bytes(
            b"another"
        )
    elif damage == "sbom":
        release.sbom.path.rename(release.evidence / "dq-kernel-0.3.0.cdx.json")
    elif damage == "provenance":
        release.provenance.unlink()
    else:
        release.wheel.signature.unlink()
    result = run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert (
        release.asked() == []
    ), "nothing is asked of a tool until the release is whole"
    assert not result.said("negative test")


@pytest.mark.parametrize(
    "tag, identity, said",
    [
        ("v0.4.1", IDENTITY, "the tag is v0.4.1 and the files are of version 0.4.0"),
        (
            "v0.4.0",
            IDENTITY.replace("v0.4.0", "v0.3.0"),
            "the identity is of refs/tags/v0.3.0",
        ),
        (
            "v0.4.0",
            ANOTHER_RUN,
            "where this release is made by the tag v0.4.0",
        ),
        (
            "v0.4.0",
            IDENTITY.replace("release.yml", "ci.yml"),
            "where a release is made by release.yml",
        ),
        (
            "v0.4.0",
            IDENTITY.replace(REPOSITORY, "someone/else"),
            "where this release is anvai-labs/dq-kernel's",
        ),
        (
            "v0.4.0",
            "https://gitlab.com/anvai-labs/dq-kernel",
            "the identity is not a GitHub workflow's",
        ),
    ],
)
def test_an_identity_that_is_not_this_release_s_is_refused(
    release, tools, capsys, tag, identity, said
):
    argv = check_argv(release)
    argv[argv.index("--expect-tag") + 1] = tag
    argv[argv.index("--identity") + 1] = identity
    result = run(argv, tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert release.asked() == []


@pytest.mark.parametrize(
    "document, said",
    [
        (
            cyclonedx("pyhocon", "pyspark", "pytest"),
            "lists what the lock keeps out of its main group: pytest",
        ),
        (
            cyclonedx("pyhocon"),
            "leaves out what the lock puts in its main group: pyspark",
        ),
        (cyclonedx(version="0.3.0"), "is of version '0.3.0', not 0.4.0"),
        (
            cyclonedx(project="another-kernel"),
            "describes 'another-kernel', not dq-kernel",
        ),
        (cyclonedx(), "lists no component"),
        ({"spdxVersion": "SPDX-2.3"}, "is not a CycloneDX document"),
        ("{", "cannot be read as JSON"),
    ],
)
def test_an_sbom_that_is_not_of_this_release_is_refused(
    release, tools, capsys, document, said
):
    """An SBOM of every group lists the development tools as required
    components of the release; the lock, not the SBOM, says which packages
    are the main group's."""
    release.write_sbom(document)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert release.asked() == []


def test_the_sbom_may_spell_a_package_as_the_lock_does_not(release, tools, capsys):
    release.write_sbom(cyclonedx("PyHocon", "PYSPARK"))
    assert run(check_argv(release), tools, capsys, release=release).code == 0


def test_a_package_of_both_groups_is_of_the_main_group(release, tools, capsys):
    """pytest depends on packaging, and so does the release: it is the
    lock's, not the development tools', to give."""
    release.write_lock(
        ("main", ["pyhocon", "pyspark", "packaging"]), ("dev", ["pytest", "packaging"])
    )
    release.write_sbom(cyclonedx("pyhocon", "pyspark", "packaging"))
    assert run(check_argv(release), tools, capsys, release=release).code == 0


def test_the_sbom_cannot_be_judged_without_the_lock(release, tools, capsys):
    release.lock.write_text("not a lock", encoding="utf-8")
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", "cannot be read as a Poetry lock")
    assert release.asked() == []


@pytest.mark.parametrize(
    "written, said",
    [
        ("## [Unreleased]\n", "CHANGELOG.md has no dated section for 0.4.0"),
        (
            "## [Unreleased]\n\n## [0.3.0] - 2026-11-24\n",
            "CHANGELOG.md has no dated section for 0.4.0",
        ),
        (
            "## [Unreleased]\n\n## [0.4.0]\n\n- not dated\n",
            "has no dated section for 0.4.0",
        ),
        ("## [Unreleased]\n\n## [0.4.0] - soon\n", "has no dated section for 0.4.0"),
        ("", "has no dated section for 0.4.0"),
    ],
)
def test_a_release_the_changelog_does_not_note_is_refused(
    release, tools, capsys, written, said
):
    """A release says what it changed. This is asked before anything is
    published, where it can still stop one: not only where the notes are
    written, which is after PyPI has the files."""
    release.changelog.write_text(written, encoding="utf-8")
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert release.asked() == []


def test_the_changelog_cannot_be_judged_when_it_cannot_be_read(
    release, tools, capsys, monkeypatch
):
    monkeypatch.setattr(check, "CHANGELOG", release.root / "nowhere.md")
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", "nowhere.md cannot be read")


def test_the_changelog_of_the_checkout_names_its_own_version():
    """Were `version` in pyproject.toml moved and the changelog not, a
    release would go out with nothing saying what it changed. The pipeline
    reads both from the one checkout."""
    pyproject = tomllib.loads(
        (REPOSITORY_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )
    version = pyproject["tool"]["poetry"]["version"]
    assert check.changelog_problems(version) == []


def test_a_directory_that_holds_no_release_is_refused(tmp_path, tools, capsys):
    argv = [
        "check",
        "--dist",
        str(tmp_path / "nowhere"),
        "--evidence",
        str(tmp_path),
        "--repository",
        REPOSITORY,
        "--identity",
        IDENTITY,
        "--source-digest",
        SOURCE,
    ]
    result = run(argv, tools, capsys)
    assert result.code == 1
    assert result.said("REFUSED", "nowhere is not a directory")


@pytest.mark.parametrize(
    "misnamed, said",
    [
        ("wheel.whl", "wheel.whl is not a wheel's name"),
        ("sdist.tar.gz", "sdist.tar.gz is not an sdist's name"),
    ],
)
def test_a_distribution_whose_name_tells_nothing_is_refused(
    release, tools, capsys, misnamed, said
):
    """The project and the version of a release are read from its files'
    names: a name that does not parse says neither."""
    renamed = release.dist / misnamed
    (release.wheel if misnamed.endswith(".whl") else release.sdist).path.rename(renamed)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert release.asked() == []


# ------------------------------------------------------- what the tools refuse


def test_a_changed_file_is_refused_by_the_signature_check(release, tools, capsys):
    release.change(release.wheel)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said(
        "signature: dq_kernel-0.4.0-py3-none-any.whl", "REFUSED (exit 1)"
    )
    assert result.said("Bundle message digest mismatch")
    assert not result.said(
        "provenance: dq_kernel-0.4.0-py3-none-any.whl", "--"
    ), "the first refusal stops the check"


def test_a_changed_file_is_refused_by_the_provenance_check(release, tools, capsys):
    """Signed again, so that its signature is good: it is still not the file that was built."""
    release.change(release.sdist)
    release.sign(release.sdist)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("signature: dq_kernel-0.4.0.tar.gz", "OK")
    assert result.said("provenance: dq_kernel-0.4.0.tar.gz", "REFUSED (exit 1)")
    assert result.said("HTTP 404")


def test_a_signature_made_by_another_run_of_this_workflow_is_refused(
    release, tools, capsys
):
    """A branch's run signs as ``release.yml@refs/heads/main``: the same workflow, another identity."""
    for file in release.files:
        release.sign(file, identity=ANOTHER_RUN)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("signature:", "REFUSED (exit 1)")
    assert result.said("SANs do not match")


def test_a_signature_of_an_issuer_other_than_github_s_is_refused(
    release, tools, capsys
):
    for file in release.files:
        release.sign(file, issuer="https://example.com/token")
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("signature:", "REFUSED (exit 1)")
    assert result.said("OIDCIssuer does not match")


def test_provenance_of_another_commit_is_refused(release, tools, capsys):
    """Built, signed and attested by this workflow, but from another commit."""
    release.attest(release.sbom, source="0" * 40)
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("provenance: dq-kernel-0.4.0.cdx.json", "REFUSED (exit 1)")
    assert result.said("expected SourceRepositoryDigest to be " + SOURCE)


def test_a_tool_that_cannot_be_run_is_a_refusal(release, capsys):
    nowhere = check.Tools(
        sigstore=["/nowhere/sigstore"],
        gh=["/nowhere/gh"],
        pypi_attestations=["/nowhere/pypi-attestations"],
    )
    result = run(check_argv(release), nowhere, capsys, release=release)
    assert result.code == 1
    assert result.said(
        "signature:", "REFUSED (could not be run): sigstore could not be run"
    )


def test_the_tools_are_told_a_wide_terminal(release, tools, capsys):
    """sigstore lays out what it says for a terminal, and with none wraps at
    80 columns: quoted in the log of the pipeline's first run, a reason came
    out cut in the middle of a word."""
    run(check_argv(release), tools, capsys, release=release)
    asked = release.asked()
    assert asked and {entry[3] for entry in asked} == {check.COLUMNS}


# ------------------------------------------------------------ the negative test


def test_a_changed_copy_is_refused_as_a_failed_verification(release, tools, capsys):
    result = run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    assert result.code == 0, result.out
    for file in release.files:
        assert result.said("negative test, signature:", file.name, "refused, exit 1")
        assert result.said("negative test, provenance:", file.name, "refused, exit 1")
    assert result.said("a changed copy of each is refused")


def test_the_changed_copy_carries_the_real_signature_beside_it(release, tools, capsys):
    """Without a signature beside it, sigstore refuses a file for that and
    not for its bytes: exit 2, which proves nothing about the bytes."""
    run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    asked = [entry for entry in release.asked() if entry[0] == "sigstore"]
    assert len(asked) == 2 * len(release.files)
    for file in release.files:
        of_this = [entry for entry in asked if Path(entry[1]).name == file.name]
        real = [entry for entry in of_this if Path(entry[1]).parent == file.path.parent]
        copy = [entry for entry in of_this if entry not in real]
        assert len(real) == 1 and len(copy) == 1, of_this
        assert copy[0][2] == real[0][2] == sha256(file.signature)


def test_the_negative_test_fails_when_a_changed_copy_passes(
    release, tools, capsys, monkeypatch
):
    """A verifier that accepts whatever it is handed proves nothing."""
    monkeypatch.setenv("FAKE_ACCEPT_CHANGED", "1")
    result = run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("negative test, signature:", "a changed copy PASSED")
    assert not result.said("a changed copy of each is refused")


def test_the_negative_test_fails_when_a_changed_copy_is_refused_as_a_usage_error(
    release, tools, capsys, monkeypatch
):
    """sigstore's exit 2 is its answer to a misused command line, a missing bundle included."""
    monkeypatch.setenv("FAKE_DIGEST_EXIT", "2")
    result = run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    assert result.code == 1
    assert result.said(
        "negative test, signature:",
        "refused, but not as a failed verification (exit 2)",
    )
    assert not result.said("a changed copy of each is refused")


def test_the_negative_test_runs_only_after_the_release_has_passed(
    release, tools, capsys
):
    release.change(release.sdist)
    result = run(check_argv(release, "--negative-test"), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("signature: dq_kernel-0.4.0.tar.gz", "REFUSED")
    assert not result.said("negative test"), "a copy is made only of a file that passed"
    assert all(
        Path(entry[1]).parent in (release.dist, release.evidence)
        for entry in release.asked()
    )


def test_no_copy_is_made_unless_the_negative_test_is_asked_for(release, tools, capsys):
    result = run(check_argv(release), tools, capsys, release=release)
    assert result.code == 0, result.out
    assert not result.said("negative test")
    assert len(release.asked()) == 2 * len(release.files)


def test_the_check_needs_the_source_commit_or_the_bundle(release, tools):
    argv = check_argv(release)
    del argv[argv.index("--source-digest") : argv.index("--source-digest") + 2]
    with pytest.raises(SystemExit) as stopped:
        check.main(argv, tools=tools, sleep=lambda seconds: None, fetch=unasked)
    assert stopped.value.code == 2


# -------------------------------------------------------------------- PyPI


def pypi_argv(*words):
    return [
        "pypi",
        "--dist",
        "dist",
        "--repository",
        REPOSITORY,
        "--attempts",
        "3",
        *words,
    ]


def test_what_pypi_holds_is_checked_three_ways(release, tools, capsys):
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 0, result.out
    for file in (release.wheel, release.sdist):
        assert result.said(f"pypi: {file.name} as built here", "OK")
        assert result.said(f"pypi: the publisher of {file.name}", "OK")
        assert result.said(f"pypi: what pip would install, {file.name}", "OK")
    commands = [tuple(command) for command in result.commands()]
    for file in (release.wheel, release.sdist):
        assert tuple(check.pypi_command(f"dist/{file.name}", REPOSITORY)) in commands
        assert tuple(check.pypi_command(f"pypi:{file.name}", REPOSITORY)) in commands
    assert result.said("PyPI holds this release, attested by this workflow")


@pytest.mark.parametrize(
    "publisher, said",
    [
        (
            {**PUBLISHER, "workflow": "ci.yml"},
            "other than release.yml of anvai-labs/dq-kernel in pypi: ",
        ),
        (
            {**PUBLISHER, "environment": "testpypi"},
            "other than release.yml of anvai-labs/dq-kernel in pypi: ",
        ),
        (
            {**PUBLISHER, "repository": "someone/else"},
            "other than release.yml of anvai-labs/dq-kernel in pypi: ",
        ),
        (None, "PyPI holds no attestation for dq_kernel-0.4.0-py3-none-any.whl"),
    ],
)
def test_pypi_naming_another_publisher_is_refused(
    release, tools, capsys, publisher, said
):
    release.publisher = publisher
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("pypi: the publisher of", "refused on attempt 3 of 3")
    assert result.said(said), result.out
    assert not result.said(
        "what pip would install"
    ), "nothing else is asked of a file PyPI misattributes"


def test_pypi_naming_another_publisher_says_whom_it_names(release, tools, capsys):
    release.publisher = {**PUBLISHER, "workflow": "ci.yml"}
    result = run(pypi_argv(), tools, capsys, release=release)
    said = result.said("refused on attempt 3 of 3")
    assert len(said) == 1 and "'workflow': 'ci.yml'" in said[0], result.out


@pytest.mark.parametrize(
    "quiet, failing, waits",
    [
        (2, 0, 2),
        (0, 2, 2),
    ],
)
def test_pypi_is_asked_again_until_it_answers(
    release, tools, capsys, monkeypatch, quiet, failing, waits
):
    """PyPI may answer a moment after the upload: by its record, or by its file."""
    monkeypatch.setenv("FAKE_PYPI_QUIET", str(quiet))
    release.failing = failing
    slept = []
    result = run(pypi_argv(), tools, capsys, release=release, waits=slept)
    assert result.code == 0, result.out
    asked = (
        f"pypi: {release.wheel.name} as built here"
        if quiet
        else (f"pypi: the publisher of {release.wheel.name}")
    )
    assert result.said(asked, "refused on attempt 1 of 3")
    assert result.said(asked, "refused on attempt 2 of 3")
    assert result.said(asked, "OK")
    assert slept == [check.WAIT] * waits


def test_pypi_holding_another_repository_s_attestation_is_refused(
    release, tools, capsys
):
    release.publish(release.sdist, repository="https://github.com/someone/else")
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 1
    assert result.said(
        "dq_kernel-0.4.0.tar.gz as built here", "refused on attempt 3 of 3"
    )
    assert result.said('provenance was signed by repository "someone/else"')


def test_a_file_pypi_does_not_hold_the_like_of_is_refused(release, tools, capsys):
    release.change(release.wheel)
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("subject does not match distribution digest")


def test_a_release_pypi_never_received_is_refused(release, tools, capsys):
    Path(os.environ["FAKE_PYPI"]).write_text("{}", encoding="utf-8")
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 1
    assert result.said(
        'Provenance for file "dq_kernel-0.4.0-py3-none-any.whl" was not found'
    )


def test_pypi_is_asked_nothing_when_there_is_nothing_to_check(tmp_path, tools, capsys):
    (tmp_path / "dist").mkdir()
    argv = [
        "pypi",
        "--dist",
        str(tmp_path / "dist"),
        "--repository",
        REPOSITORY,
        "--attempts",
        "1",
    ]
    result = run(argv, tools, capsys)
    assert result.code == 1
    assert result.said(
        "REFUSED", "holds 0 files ending in .whl, where a release has one"
    )


def test_a_release_pypi_holds_but_does_not_serve_is_refused(
    release, tools, capsys, monkeypatch
):
    """Attested as built here, and still not what `pip` would get."""
    monkeypatch.setenv("FAKE_REFUSE_SERVED", "1")
    result = run(pypi_argv(), tools, capsys, release=release)
    assert result.code == 1
    asked = "pypi: what pip would install, dq_kernel-0.4.0-py3-none-any.whl"
    assert result.said(asked, "refused on attempt 3 of 3"), result.out
    assert not result.said("PyPI holds this release")


def test_an_answer_from_pypi_that_is_not_a_record_is_refused(release, tools, capsys):
    """An error page, while PyPI is busy: tried again, then refused."""

    def not_a_record(url, timeout=None):
        return io.BytesIO(b"<html>maintenance</html>")

    result = run(pypi_argv(), tools, capsys, release=release, fetch=not_a_record)
    assert result.code == 1
    asked = "pypi: the publisher of dq_kernel-0.4.0-py3-none-any.whl"
    assert result.said(asked, "refused on attempt 3 of 3")
    assert result.said("PyPI could not be asked")


def test_the_pypi_negative_test_requires_a_failed_verification(
    release, tools, capsys, monkeypatch
):
    result = run(pypi_argv("--negative-test"), tools, capsys, release=release)
    assert result.code == 0, result.out
    for file in (release.wheel, release.sdist):
        assert result.said(f"negative test, pypi: {file.name}", "refused, exit 1")
    monkeypatch.setenv("FAKE_ACCEPT_CHANGED", "1")
    result = run(pypi_argv("--negative-test"), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("negative test, pypi:", "a changed copy PASSED")


# -------------------------------------------------------------------- notes


def notes_argv(release, *options):
    return [
        "notes",
        "--dist",
        str(release.dist),
        "--evidence",
        str(release.evidence),
        "--repository",
        REPOSITORY,
        "--identity",
        IDENTITY,
        "--tag",
        TAG,
        "--source-digest",
        SOURCE,
        *options,
    ]


def commands_in(text):
    """The command lines of a document, each as a list of words."""
    tools_ = ("sigstore", "gh", "pypi-attestations")
    return [
        shlex.split(line)
        for line in text.splitlines()
        if line.startswith("    ") and line.strip().split()[0] in tools_
    ]


def test_the_notes_carry_the_commands_the_check_made_on_the_same_files(
    tmp_path, monkeypatch, tools, capsys
):
    """A release's assets lie in one directory once they are downloaded. The
    check is run on them as they lie there; the notes must say what it ran."""
    release = Release(tmp_path, monkeypatch, flat=True)
    checked = run(
        [
            "check",
            "--dist",
            "assets",
            "--evidence",
            "assets",
            "--repository",
            REPOSITORY,
            "--identity",
            IDENTITY,
            "--from-bundle",
        ],
        tools,
        capsys,
        release=release,
    )
    assert checked.code == 0, checked.out
    written = run(notes_argv(release), tools, capsys, release=release)
    assert written.code == 0, written.out
    on_assets = [
        [word.removeprefix("assets/") for word in command]
        for command in checked.commands()
    ]
    in_notes = [
        command
        for command in commands_in(written.out)
        if command[0] != "pypi-attestations"
    ]
    assert in_notes == on_assets


def test_the_notes_refuse_a_tag_that_is_not_the_release_s(release, tools, capsys):
    argv = notes_argv(release)
    argv[argv.index("--tag") + 1] = "v0.4.1"
    result = run(argv, tools, capsys, release=release)
    assert result.code == 1
    assert result.said(
        "REFUSED", "the tag is v0.4.1 and the files are of version 0.4.0"
    )


def test_the_notes_carry_each_file_s_digest_and_the_pinned_build_tools(
    release, tools, capsys
):
    run_url = "https://github.com/anvai-labs/dq-kernel/actions/runs/1"
    result = run(
        notes_argv(release, f"--run-url={run_url}"), tools, capsys, release=release
    )
    assert result.code == 0, result.out
    for file in release.files:
        assert result.said(f"| `{file.name}` | `{sha256(file.path)}` |")
    pinned = check.pins()
    assert result.said(
        f"pip install build=={pinned['build']} poetry-core=={pinned['poetry-core']}"
    )
    assert result.said(f"git checkout {TAG}")
    assert result.said("python -m build --no-isolation")
    assert result.said(f"from commit `{SOURCE}`, at tag `{TAG}`")
    assert result.said(
        "the GitHub CLI, `gh`, signed in (`gh auth login`)", "standing in it"
    )
    assert result.said(f"[the run]({run_url})")
    assert result.said(
        "What changed is in the changelog's `0.4.0` section: "
        f"https://github.com/{REPOSITORY}/blob/{TAG}/CHANGELOG.md"
    )
    assert result.said(
        f"`--bundle {release.provenance.name}` with `--source-digest {SOURCE}`"
    )


def test_the_notes_say_what_the_sbom_holds(release, tools, capsys):
    result = run(notes_argv(release), tools, capsys, release=release)
    assert result.code == 0, result.out
    assert result.said(
        "2 components, 1 of them required and 1 that an extra brings in (CycloneDX 1.6)"
    )
    assert result.said("Deequ 2.0.21-spark-3.5 and DQDL 1.0.0")


@pytest.mark.parametrize(
    "lacking, said",
    [
        ("signature", "no signature beside dq_kernel-0.4.0-py3-none-any.whl"),
        ("provenance", "no provenance bundle beside the release"),
    ],
)
def test_the_notes_refuse_a_release_that_is_not_whole(
    release, tools, capsys, lacking, said
):
    """The notes call the files signed: they are not written for a release
    whose signatures, or provenance, are not there."""
    lacking = release.wheel.signature if lacking == "signature" else release.provenance
    lacking.unlink()
    result = run(notes_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", said), result.out
    assert not result.said("Verifying this release")


# ------------------------------------------------------ what the docs promise


def documented_commands():
    """The command lines of the documentation's "Verifying a release", in order."""
    text = DOCUMENTED.read_text(encoding="utf-8")
    section = text.split("=== Verifying a release", 1)[1].split(
        "=== Making a release", 1
    )[0]
    blocks = re.findall(r"\[source,console\]\n----\n(.*?)\n----", section, re.DOTALL)
    return [shlex.split(line) for block in blocks for line in block.splitlines()]


def test_the_documented_commands_are_what_the_release_they_name_ran(
    tmp_path, monkeypatch, tools, capsys
):
    """A reader follows the documentation, and the documentation says what
    the workflow ran on the release it names. Were a flag dropped from one
    and not the other, this is where they would part."""
    text = DOCUMENTED.read_text(encoding="utf-8")
    version = re.search(r"for the release (\d+\.\d+\.\d+)", text)[1]
    release = Release(tmp_path, monkeypatch, flat=True, version=version)
    argv = notes_argv(release)
    argv[argv.index("--tag") + 1] = f"v{version}"
    argv[argv.index("--identity") + 1] = IDENTITY.replace(
        f"refs/tags/{TAG}", f"refs/tags/v{version}"
    )
    written = run(argv, tools, capsys, release=release)
    assert written.code == 0, written.out
    assert documented_commands(), "the documentation gives no command"
    assert documented_commands() == commands_in(written.out)


def test_the_documented_commands_name_this_workflow_at_a_tag():
    """So that a file signed by anybody else fails, whoever uploaded it."""
    commands = documented_commands()
    for command in commands:
        if "--cert-identity" in command:
            assert re.fullmatch(IDENTITY, command[command.index("--cert-identity") + 1])
            assert command[command.index("--cert-oidc-issuer") + 1] == ISSUER
        else:
            assert (
                command[command.index("--repository") + 1]
                == f"https://github.com/{REPOSITORY}"
            )


LINK_CHECK = REPOSITORY_ROOT / "lychee.toml"
#: Addresses of the documentation that are links, and must stay checked:
#: among them the pages of the workflow files themselves, which differ from
#: the identity only by what follows the file's name.
ARE_LINKS = (
    "https://github.com/anvai-labs/dq-kernel",
    "https://github.com/anvai-labs/dq-kernel/pull/88",
    "https://github.com/anvai-labs/dq-kernel/attestations/73638937",
    "https://github.com/anvai-labs/dq-kernel/blob/main/README.md",
    "https://github.com/anvai-labs/dq-kernel/.github/workflows/ci.yml",
    "https://github.com/anvai-labs/dq-kernel/.github/workflows/release.yml",
    "https://github.com/anvai-labs/dq-kernel/actions/workflows/release.yml",
    "https://github.com/anvai-labs/dq-kernel/actions/runs/46238150703",
    "https://github.com/anvai-labs/dq-kernel/commit/d69177c2a514c772218b200ff7c5329ef8f2bfca",
    "https://github.com/sigstore/sigstore-python",
    "https://docs.pypi.org/attestations/consuming-attestations/",
)


def link_check_excludes():
    """What the link check is told not to check, as `lychee` reads it."""
    return [
        re.compile(pattern)
        for pattern in tomllib.loads(LINK_CHECK.read_text(encoding="utf-8"))["exclude"]
    ]


def test_the_link_check_is_told_that_a_signing_identity_is_not_a_link():
    """The documentation's verification commands name an identity and an
    issuer. They are not links, and each answers 404; `lychee` reads an
    AsciiDoc file as plain text, so a command block does not hide them, and
    the check went red on them. What the commands name must match a pattern
    in `lychee.toml`, and what is a link must not."""
    patterns = link_check_excludes()
    named = [
        command[command.index(flag) + 1]
        for command in documented_commands()
        for flag in ("--cert-identity", "--cert-oidc-issuer")
        if flag in command
    ]
    assert named
    for value in named:
        assert any(pattern.search(value) for pattern in patterns), value
    for link in ARE_LINKS:
        assert not any(pattern.search(link) for pattern in patterns), link


#: A requirement of the standard's tables, taken from a URL that holds a
#: semicolon. The lock gate's note names it to say what the gate made of
#: it; the link check read it as plain text and went red on it (SPEC-009).
AN_EXAMPLE = "https://host/p;q=1"
THE_GATE_S_NOTE = (
    REPOSITORY_ROOT / "docs" / "specs" / "SPEC-009-trustworthy-ci-gates.adoc"
)


def test_the_link_check_is_told_that_an_example_is_not_a_link():
    """`host` is no host. The note's example must match a pattern in
    `lychee.toml` -- and must still be in the note, or the pattern stands
    for nothing. What is a link is not let through by it."""
    assert f"`c @ {AN_EXAMPLE}`" in THE_GATE_S_NOTE.read_text(encoding="utf-8")
    patterns = link_check_excludes()
    assert any(pattern.search(AN_EXAMPLE) for pattern in patterns)
    for link in ARE_LINKS:
        assert not any(pattern.search(link) for pattern in patterns), link


@pytest.mark.parametrize("lane", ["ci.yml", "owner-private-ci.yml"])
def test_both_lanes_run_the_link_check_where_it_reads_its_configuration(lane):
    """`lychee.toml` is found because the checker is run from the root of
    the checkout, with no other configuration named."""
    workflow = yaml.safe_load(
        (REPOSITORY_ROOT / ".github" / "workflows" / lane).read_text(encoding="utf-8")
    )
    check = next(
        step["run"]
        for job in workflow["jobs"].values()
        for step in job["steps"]
        if "check_links.py --attempts" in step.get("run", "")
    )
    assert "--root-dir ." in check and "--config" not in check
    assert "cwd" not in (REPOSITORY_ROOT / "scripts" / "check_links.py").read_text(
        encoding="utf-8"
    )


def test_the_notes_refuse_when_the_pins_cannot_be_read(
    release, tools, capsys, monkeypatch
):
    """They tell a reader how to rebuild with the pinned backend."""
    monkeypatch.setattr(check, "REQUIREMENTS", release.root / "nowhere.in")
    result = run(notes_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", "cannot be read")
    assert not result.said("Rebuilding")


def test_the_notes_refuse_a_release_the_changelog_does_not_note(release, tools, capsys):
    release.changelog.write_text("## [Unreleased]\n", encoding="utf-8")
    result = run(notes_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", "has no dated section for 0.4.0")
    assert not result.said("What changed")


def test_the_notes_refuse_without_the_lock(release, tools, capsys):
    """The SBOM is judged against it before a word is written of it."""
    release.lock.write_text("not a lock", encoding="utf-8")
    result = run(notes_argv(release), tools, capsys, release=release)
    assert result.code == 1
    assert result.said("REFUSED", "cannot be read as a Poetry lock")
