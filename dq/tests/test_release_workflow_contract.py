# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contract tests for the release workflow and for the tools it is given.

Each pins a decision of SPEC-003, so that an edit to `release.yml` cannot
quietly undo it: the tools are pinned by hash and installed before any is
run; nothing is published before the build has been checked, or by a run
that is not a tag; the identity is taken from the run and not read back
from anything; the provenance and the signatures cover the wheel, the sdist
and the SBOM.
"""

import re
import shlex
import subprocess
import sys
import tomllib
from pathlib import Path

import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = yaml.safe_load(
    (REPOSITORY_ROOT / ".github" / "workflows" / "release.yml").read_text(
        encoding="utf-8"
    )
)
JOBS = WORKFLOW["jobs"]
REQUIREMENTS_IN = REPOSITORY_ROOT / "requirements" / "release.in"
REQUIREMENTS_TXT = REPOSITORY_ROOT / "requirements" / "release.txt"

#: How the pinned tools are installed.
INSTALLED = "--require-hashes"
#: Commands that need the pinned tools.
NEEDS_TOOLS = (
    "scripts/check_release.py",
    "sigstore ",
    "cyclonedx-py ",
    "python -m build",
)
#: The tools a release is made with.
TOOLS = {"build", "poetry-core", "cyclonedx-py", "sigstore", "pypi-attestations"}


def steps_of(job):
    return list(enumerate(JOBS[job]["steps"]))


def runs_of(job):
    return [step.get("run", "") for step in JOBS[job]["steps"]]


def index_of(job, text):
    """The number of the first step of ``job`` whose script holds ``text``."""
    return next(i for i, run in enumerate(runs_of(job)) if text in run)


def step_using(job, action):
    """The first step of ``job`` that uses ``action``, and its number."""
    return next(
        (i, step) for i, step in steps_of(job) if action in step.get("uses", "")
    )


def triggers():
    """The `on:` mapping (YAML 1.1 parses the bare key `on` as True)."""
    return WORKFLOW.get(True, WORKFLOW.get("on"))


# ------------------------------------------------------------ the pinned tools


def held(text):
    """`{name: [version, hashes]}` for every requirement of a compiled file.

    A requirement is a line pinning a name, and the indented lines after it.
    """
    found, name = {}, None
    for line in text.splitlines():
        head = re.match(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==(\S+)", line)
        if head:
            name = head.group(1)
            found[name] = [head.group(2), 0]
        elif name is not None and line.startswith("    "):
            found[name][1] += line.count("--hash=sha256:")
        elif line.strip():
            name = None
    return found


def test_the_tools_are_pinned_exactly_and_by_hash():
    """The tools that build, describe, sign and verify a release do not
    change from one release to the next without a change that is reviewed."""
    asked = held(REQUIREMENTS_IN.read_text(encoding="utf-8"))
    found = held(REQUIREMENTS_TXT.read_text(encoding="utf-8"))
    assert TOOLS <= set(asked), "release.in must name every tool of a release"
    for name, (version, _) in asked.items():
        assert (
            found.get(name, [None])[0] == version
        ), f"requirements/release.txt does not pin {name}=={version} as release.in asks"
    unhashed = [name for name, (_, hashes) in found.items() if not hashes]
    assert unhashed == [], f"pinned but not hashed: {unhashed}"


def test_the_compiled_file_says_what_it_was_compiled_from_and_how():
    """Dependabot treats a `.txt` as a compiled lockfile, which it keeps
    consistent with its source, when the file's header names
    `--output-file=<the file>`; and a person regenerating it needs the rest."""
    header = REQUIREMENTS_TXT.read_text(encoding="utf-8").splitlines()[:3]
    assert any("--output-file=requirements/release.txt" in line for line in header)
    assert "uv pip compile" in header[1] and "--generate-hashes" in header[1]
    asked = REQUIREMENTS_IN.read_text(encoding="utf-8")
    assert "uv pip compile --universal --python-version 3.12 --generate-hashes" in asked
    assert "poetry.lock" in asked, "it must say why none of this is in poetry.lock"


# ----------------------------------------------------- what each job must do


def test_every_step_that_runs_a_tool_installs_the_pinned_file_first():
    for job in JOBS:
        runs = runs_of(job)
        installing = [
            i for i, run in enumerate(runs) if INSTALLED in run and "pip install" in run
        ]
        for i, run in enumerate(runs):
            if "check_release.py notes" in run:
                continue  # it reads the release and writes: it runs no tool
            if any(needed in run for needed in NEEDS_TOOLS):
                assert (
                    installing and installing[0] < i
                ), f"{job}: a tool is run before requirements/release.txt is installed"


def test_the_tools_are_installed_on_every_event_for_every_author():
    """A pull request that bumps a tool cannot sign, as a fork's cannot. This
    job is where such a pull request shows whether the file still installs."""
    assert "if" not in JOBS["tools"]
    assert INSTALLED in runs_of("tools")[index_of("tools", "pip install")]


def test_build_runs_only_where_an_identity_is_issued():
    condition = JOBS["build"]["if"]
    assert "github.event_name != 'pull_request'" in condition
    assert (
        "github.event.pull_request.head.repo.full_name == github.repository"
        in condition
    )
    assert "github.event.pull_request.user.login != 'dependabot[bot]'" in condition


def test_only_a_tag_publishes():
    for job in ("publish-pypi", "verify-pypi", "github-release", "verify-release"):
        assert JOBS[job]["if"] == "startsWith(github.ref, 'refs/tags/')", job
    assert JOBS["publish-pypi"]["environment"] == "pypi"


def test_nothing_leaves_the_build_before_it_is_checked():
    checked = index_of("build", "check_release.py check")
    assert "--negative-test" in runs_of("build")[checked]
    assert checked < step_using("build", "upload-artifact")[0]


def test_nothing_is_published_before_what_is_held_has_been_checked():
    """And the GitHub release waits for PyPI to have been checked: a tag
    with a GitHub release and no package on PyPI is half a release."""
    publish = index_of("publish-pypi", "check_release.py check")
    assert publish < step_using("publish-pypi", "gh-action-pypi-publish")[0]
    assert set(JOBS["publish-pypi"]["needs"]) == {"tools", "build"}
    assert JOBS["verify-pypi"]["needs"] == "publish-pypi"
    assert "verify-pypi" in JOBS["github-release"]["needs"]
    assert JOBS["verify-release"]["needs"] == "github-release"


def test_the_publishing_action_is_given_the_wheel_and_the_sdist_alone():
    """It hands every file of its directory to twine, which takes
    distributions and nothing else. The signatures stay beside their files,
    where the check and a user's command read them."""
    _, action = step_using("publish-pypi", "gh-action-pypi-publish")
    directory = action["with"]["packages-dir"].rstrip("/")
    assert directory not in ("dist", "release"), "a directory of its own"
    made = runs_of("publish-pypi")[index_of("publish-pypi", f"mkdir {directory}")]
    assert f"cp dist/*.whl dist/*.tar.gz {directory}/" in made


def test_the_identity_is_taken_from_the_run():
    """Never read back from a certificate or from a tool: that would let a
    file decide for itself who had to have signed it."""
    environment = WORKFLOW["env"]
    assert (
        environment["RELEASE_IDENTITY"]
        == "https://github.com/${{ github.workflow_ref }}"
    )
    assert environment["RELEASE_SHA"] == "${{ github.sha }}"
    for job in JOBS:
        for run in runs_of(job):
            assert "RELEASE_IDENTITY" not in run.replace('"$RELEASE_IDENTITY"', ""), job


def test_every_command_that_asks_github_is_given_a_token():
    """`gh` answers nothing to a runner until it is authenticated, and the
    runner does not authenticate it by itself."""
    asked = ("check_release.py check", "gh release download")
    for job in JOBS:
        for step in JOBS[job]["steps"]:
            if any(text in step.get("run", "") for text in asked):
                token = step.get("env", {}).get("GH_TOKEN")
                assert token == "${{ github.token }}", f"{job}: {step.get('name')}"


def test_every_check_is_told_which_tag_it_releases():
    expected = "${{ github.ref_type == 'tag' && github.ref_name || '' }}"
    assert WORKFLOW["env"]["RELEASE_EXPECT_TAG"] == expected
    for job in ("build", "publish-pypi", "verify-release"):
        checked = runs_of(job)[index_of(job, "check_release.py check")]
        assert '--expect-tag "$RELEASE_EXPECT_TAG"' in checked, job


def test_the_build_attests_signs_and_then_checks_in_that_order():
    order = [
        index_of("build", text)
        for text in (
            "python -m build --no-isolation",
            "cyclonedx-py poetry",
            'cp "$BUNDLE"',
            "sigstore sign",
            "check_release.py check",
        )
    ]
    assert order == sorted(order) and len(set(order)) == len(order), order


def test_provenance_and_signatures_cover_the_wheel_the_sdist_and_the_sbom():
    _, attest = step_using("build", "actions/attest@")
    subjects = [line for line in attest["with"]["subject-path"].splitlines() if line]
    assert subjects == ["dist/*.whl", "dist/*.tar.gz", "release/*.cdx.json"]
    signing = runs_of("build")[index_of("build", "sigstore sign")]
    assert "sigstore sign dist/*.whl dist/*.tar.gz release/*.cdx.json" in signing


def test_every_build_runs_unisolated_so_the_backend_is_the_pinned_one():
    """Isolated, `build` installs whichever `poetry-core` PyPI has that day;
    the wheel CI tests is built by Poetry 2.5.2's, which it pins."""
    builds = [
        line
        for run in runs_of("build")
        for line in run.splitlines()
        if "python -m build" in line
    ]
    assert len(builds) == 2 and all("--no-isolation" in line for line in builds)


def test_the_wheel_built_from_the_tree_must_equal_the_one_from_the_sdist():
    """The one published is built from the sdist; the one CI tests from the
    tree. Equal bytes is what makes them the same file."""
    compared = runs_of("build")[index_of("build", "cmp dist/*.whl")]
    assert "--outdir from-tree" in compared
    assert "cmp dist/*.whl from-tree/*.whl" in compared


def test_the_sbom_holds_the_main_group_with_every_extra():
    """By default the tool lists the development group as well, its tools
    as required components of the release."""
    sbom = runs_of("build")[index_of("build", "cyclonedx-py poetry")]
    assert "--only main --all-extras" in sbom
    assert "--output-reproducible" in sbom
    assert 'SOURCE_DATE_EPOCH="$(git log -1 --format=%ct)"' in sbom


def test_the_release_carries_every_file_and_its_notes():
    _, action = step_using("github-release", "action-gh-release")
    assert action["with"]["files"].split() == ["dist/*", "release/*"]
    assert action["with"]["body_path"] == "release-notes.md"
    notes = runs_of("github-release")[
        index_of("github-release", "check_release.py notes")
    ]
    assert "> release-notes.md" in notes and '--run-url "$RELEASE_RUN"' in notes


def test_the_release_s_assets_are_downloaded_and_checked_again():
    runs = runs_of("verify-release")
    download = runs[index_of("verify-release", "gh release download")]
    assert "--dir assets" in download and '"$RELEASE_TAG"' in download
    checked = runs[index_of("verify-release", "check_release.py check")]
    assert "--dist assets --evidence assets" in checked and "--from-bundle" in checked


# ------------------------------------------------------------ when it runs


def test_the_pipeline_runs_before_there_is_a_release():
    """A release must not be the first run since something under the
    pipeline changed: a tool, an action, the runner's `gh`, Sigstore."""
    on = triggers()
    assert on["push"]["tags"] == ["v*"]
    assert on["push"]["branches"] == ["main"]
    assert on["pull_request"]["paths"] == on["push"]["paths"]
    assert {
        "pyproject.toml",
        "poetry.lock",
        "requirements/release.txt",
        "scripts/check_release.py",
    } <= set(on["push"]["paths"])
    assert len(on["schedule"]) == 1
    assert re.fullmatch(r"\d+ \d+ \* \* \d", on["schedule"][0]["cron"]), "once a week"


def test_the_docs_name_the_jobs_in_the_order_they_run():
    """A reader of "Making a release" follows a run by its job names."""
    text = (REPOSITORY_ROOT / "docs" / "index.adoc").read_text(encoding="utf-8")
    named = re.search(
        r"Its jobs are, in order: (.*?)\. The release exists", text, re.DOTALL
    )
    assert named, "the documentation must say in which order the jobs run"
    order = re.findall(r"`([a-z-]+)`", named[1])
    assert order == [
        "tools",
        "build",
        "publish-pypi",
        "verify-pypi",
        "github-release",
        "verify-release",
    ]
    for later, earlier in zip(order[1:], order):
        assert earlier in JOBS[later]["needs"], f"{later} does not follow {earlier}"
    assert (
        JOBS["verify-release"].get("needs") == "github-release"
    ), "the last job is the release's"


def test_no_job_holds_a_permission_it_does_not_need():
    """The workflow's own are the least that signing needs. Only ``build``
    signs; every other job narrows them to its own."""
    assert WORKFLOW["permissions"] == {
        "contents": "read",
        "id-token": "write",
        "attestations": "write",
    }
    assert set(JOBS) - {"build"} == {job for job in JOBS if "permissions" in JOBS[job]}
    assert JOBS["tools"]["permissions"] == {"contents": "read"}
    assert JOBS["publish-pypi"]["permissions"] == {
        "contents": "read",
        "id-token": "write",
        "attestations": "read",
    }
    assert JOBS["github-release"]["permissions"] == {"contents": "write"}
    assert JOBS["verify-pypi"]["permissions"] == {"contents": "read"}
    assert JOBS["verify-release"]["permissions"] == {
        "contents": "read",
        "attestations": "read",
    }
    for job in ("tools", "verify-pypi", "github-release", "verify-release"):
        assert "id-token" not in JOBS[job]["permissions"], f"{job} may mint no token"


# ------------------------------------------------- what it reads from the file


def test_the_version_the_pipeline_names_its_files_by_is_the_file_s():
    """Two steps read the version out of pyproject.toml to name a file by
    it, and no test ran either line: a key that moved would have been a
    failed tag, not a red test. Each line is run here as the pipeline runs
    it, on the file as it is, and must print the version the file declares
    -- read here from whichever table declares it, for the table is not
    what is under test."""
    readers = [
        (job, number, line)
        for job in JOBS
        for number, step in steps_of(job)
        for line in step.get("run", "").splitlines()
        if "pyproject.toml" in line and "tomllib" in line
    ]
    assert [job for job, _number, _line in readers] == ["build", "build"]
    file = tomllib.loads(
        (REPOSITORY_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )
    declared = (file.get("project") or file["tool"]["poetry"])["version"]
    for _job, number, line in readers:
        assignment, _, command = line.strip().partition("=$(python -c ")
        assert assignment == "version" and command.endswith(")"), line
        done = subprocess.run(
            [sys.executable, "-c", shlex.split(command[:-1])[-1]],
            cwd=REPOSITORY_ROOT,
            capture_output=True,
            text=True,
        )
        assert (done.returncode, done.stdout.strip(), done.stderr) == (
            0,
            declared,
            "",
        ), f"step {number}: {line}"
