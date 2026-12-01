# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Contract tests for the CI workflow files.

The CI defects these pin were all real: a merge gate that ignored a red
lane, a trigger filter that left stacked pull requests untested, and
unpinned actions. Workflow YAML is code, so it gets contracts too.
"""

import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY_ROOT / ".github" / "workflows"
_SHA_PIN = re.compile(r"^[^@]+@[0-9a-f]{40}$")


def _load(name):
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


def _triggers(workflow):
    """Return the `on:` mapping (YAML 1.1 parses the bare key `on` as True)."""
    return workflow.get(True, workflow.get("on"))


@pytest.mark.parametrize("name", sorted(p.name for p in WORKFLOWS.glob("*.yml")))
def test_every_action_is_pinned_to_a_commit_sha(name):
    unpinned = []

    def walk(node):
        if isinstance(node, dict):
            uses = node.get("uses")
            if isinstance(uses, str) and not _SHA_PIN.match(uses):
                unpinned.append(uses)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(_load(name))
    assert unpinned == [], f"{name} has actions not pinned to a 40-hex SHA: {unpinned}"


def test_pull_requests_are_tested_whatever_their_base_branch():
    """Stacked pull requests (base = a feature branch) get the same gates."""
    triggers = _triggers(_load("ci.yml"))
    assert "pull_request" in triggers, "ci.yml must run on pull_request events"
    # An unfiltered trigger parses to null; anything else is a branch filter.
    branches = (triggers["pull_request"] or {}).get("branches")
    assert branches is None, (
        f"ci.yml filters pull_request to {branches}; pull requests to any "
        "base branch must be tested"
    )


def test_merge_gate_lists_every_other_lane():
    jobs = _load("ci.yml")["jobs"]
    gate = jobs["build"]
    assert set(gate["needs"]) == set(jobs) - {"build"}, (
        "the build gate must depend on every other job, or a new lane can "
        "go red without blocking the merge"
    )


def _gate_script():
    steps = _load("ci.yml")["jobs"]["build"]["steps"]
    verify = next(step for step in steps if step.get("name") == "Verify required jobs")
    assert "toJSON(needs)" in verify["env"].get(
        "NEEDS", ""
    ), "the gate must read the whole needs map, not named single-job results"
    return verify["run"]


def _lanes(**results):
    """Build a `needs` map the way toJSON(needs) renders it."""
    return {name: {"result": result, "outputs": {}} for name, result in results.items()}


def _run_gate(tmp_path, lanes, event="pull_request"):
    """Execute the real gate script from ci.yml against a sample needs map."""
    script = tmp_path / "gate.sh"
    script.write_text(_gate_script(), encoding="utf-8")
    return subprocess.run(
        ["bash", str(script)],
        env={
            "PATH": os.environ["PATH"],
            "EVENT_NAME": event,
            "NEEDS": json.dumps(lanes),
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def test_gate_passes_when_every_lane_succeeds(tmp_path):
    result = _run_gate(
        tmp_path,
        _lanes(lint="success", test="success", **{"dependency-review": "success"}),
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "lint: success" in result.stdout


def test_gate_fails_when_any_lane_fails(tmp_path):
    result = _run_gate(
        tmp_path,
        _lanes(lint="success", test="failure", **{"dependency-review": "success"}),
    )
    assert result.returncode == 1
    assert "test: failure" in result.stdout


@pytest.mark.parametrize("result", ["failure", "cancelled", "timed_out"])
def test_gate_fails_on_every_non_success_result(tmp_path, result):
    lanes = _lanes(lint=result, test="success", **{"dependency-review": "success"})
    assert _run_gate(tmp_path, lanes).returncode == 1


def test_gate_passes_when_a_lane_is_legitimately_skipped(tmp_path):
    lanes = _lanes(
        lint="success",
        test="success",
        **{"dependency-review": "success", "docs-only": "skipped"},
    )
    assert _run_gate(tmp_path, lanes).returncode == 0


def test_gate_requires_the_dependency_review_on_pull_requests(tmp_path):
    result = _run_gate(
        tmp_path,
        _lanes(lint="success", test="success", **{"dependency-review": "skipped"}),
    )
    assert result.returncode == 1
    assert "dependency-review" in result.stdout


def test_gate_accepts_a_skipped_dependency_review_on_push(tmp_path):
    lanes = _lanes(lint="success", test="success", **{"dependency-review": "skipped"})
    assert _run_gate(tmp_path, lanes, event="push").returncode == 0


def test_merge_gate_runs_even_when_a_lane_fails():
    gate = _load("ci.yml")["jobs"]["build"]
    assert "always()" in (
        gate.get("if") or ""
    ), "without always() the gate is skipped when a lane fails and reports nothing"


def test_main_test_lane_installs_the_extras_whose_tests_need_them():
    install = next(
        step
        for step in _load("ci.yml")["jobs"]["test"]["steps"]
        if step.get("name") == "Install dependencies"
    )["run"]
    installed = set(re.findall(r"-E\s+([a-z]+)", install))
    # Engines with live test modules that importorskip their vendor package
    # only run in CI if the extra that provides it is installed here.
    assert {
        "spark",
        "deequ",
        "aws",
        "databricks",
        "greatexpectations",
        "dqx",
    } <= installed
    assert install.count("poetry install") == 1


def test_lint_lane_checks_the_lock_matches_pyproject():
    names = [step.get("name") for step in _load("ci.yml")["jobs"]["lint"]["steps"]]
    assert any(
        "lock" in (name or "").lower()
        and "poetry check --lock"
        in next(
            s.get("run", "")
            for s in _load("ci.yml")["jobs"]["lint"]["steps"]
            if s.get("name") == name
        )
        for name in names
    ), "lint must run `poetry check --lock` so pyproject/lock drift cannot merge"


def test_lint_lane_validates_workflow_syntax():
    runs = [step.get("run", "") for step in _load("ci.yml")["jobs"]["lint"]["steps"]]
    actionlint = next((run for run in runs if "actionlint" in run), "")
    assert "actionlint" in actionlint
    assert re.search(
        r"[0-9a-f]{64}\s+actionlint\.tar\.gz", actionlint
    ), "the actionlint download must be verified against a pinned sha256"


@pytest.mark.parametrize("schema", ["rule-pack.schema.json", "profile.schema.json"])
def test_build_job_verifies_the_published_schema_is_in_the_wheel(schema):
    """Each published schema is an artifact: the rule pack's (SPEC-010) and
    the profile's (SPEC-019)."""
    runs = [step.get("run", "") for step in _load("ci.yml")["jobs"]["build"]["steps"]]
    check = next((run for run in runs if schema in run), "")
    assert check, f"the build job must verify dq/schemas/{schema} is in the wheel"
    assert "assert" in check and "dist" in check
    assert f'"dq/schemas/{schema}"' in check  # the path asserted, not mentioned


def test_build_jobs_prove_the_wheel_needs_no_extra():
    """The development group carries three extras' packages (datafusion brings
    pyarrow, duckdb-engine brings SQLAlchemy, the OpenTelemetry SDK brings the
    OpenTelemetry API), and every lane has Spark, so no lane that installs it
    can show the package manages without them. Both lanes build the wheel, so
    both prove it."""
    for workflow, job in (("ci.yml", "build"), ("owner-private-ci.yml", "owner-build")):
        runs = [step.get("run", "") for step in _load(workflow)["jobs"][job]["steps"]]
        check = next((run for run in runs if "check_core_install.py" in run), "")
        assert check, f"{workflow}: {job} must run scripts/check_core_install.py"
        assert "python -m venv" in check, "the proof needs an empty environment"
        assert (
            "*.whl" in check and check.count("pip install") == 1
        ), "of the wheel alone"
        built = next(i for i, run in enumerate(runs) if "poetry build" in run)
        assert runs.index(check) > built, "the wheel must exist first"


#: Where each lane's link check begins, once the checker is downloaded.
DOWNLOAD = 'archive="${RUNNER_TEMP}/lychee-x86_64-unknown-linux-musl.tar.gz"'

LANES = ("ci.yml", "owner-private-ci.yml")


def link_checks():
    """Return each lane's link-check step, by workflow."""
    found = {}
    for workflow in LANES:
        steps = _load(workflow)["jobs"]["dependency-review"]["steps"]
        found[workflow] = next(
            (step for step in steps if "check_links.py" in step.get("run", "")), {}
        )
    return found


def test_both_lanes_check_the_links_again_while_only_the_remote_s_failures_remain():
    """The check went red three times in one day on a link no pull request
    had touched. lychee does not retry a status code, and GitHub's file pages
    answer 503 to everybody for half an hour at a time, while the same file
    at its raw address answers steadily."""
    for workflow, step in link_checks().items():
        check = step.get("run", "")
        assert (
            check
        ), f"{workflow}: the dependency review must run scripts/check_links.py"
        assert "check_links.py --attempts" in check, "the check is tried more than once"
        assert (
            "sha256sum --check --strict" in check
        ), "the checker is verified against a pin"
        pin = step.get("env", {}).get("LYCHEE_ARCHIVE_SHA256", "")
        assert re.fullmatch(r"[0-9a-f]{64}", pin), f"{workflow}: the pin is a checksum"
        assert (
            "--remap" in check and "raw.githubusercontent.com" in check
        ), "a GitHub file page is asked for as the file itself"


def test_both_lanes_make_the_same_link_check():
    """The owner lane runs instead of the public one on the owner's own pull
    requests; it must not check less, or differently -- and both must pin the
    checker to one checksum, so neither lane trusts another download."""
    checks = link_checks()
    pins = {
        step.get("env", {}).get("LYCHEE_ARCHIVE_SHA256") for step in checks.values()
    }
    assert len(pins) == 1 and None not in pins, pins
    public, owner = (
        step["run"][step["run"].index(DOWNLOAD) :] for step in checks.values()
    )
    assert DOWNLOAD in public and DOWNLOAD in owner
    assert public == owner


# ------------------------------------------------- the JARs the test lanes need

#: Maven Central, and a mirror another operator keeps of it: the same path
#: answers the same bytes at both.
HOSTS = (
    "https://repo1.maven.org/maven2",
    "https://maven-central.storage-download.googleapis.com/maven2",
)
#: ``(where the step puts it, its path on either host, its sha256)`` per JAR.
JARS = (
    (
        "lib/deequ-2.0.21-spark-3.5.jar",
        "com/amazon/deequ/deequ/2.0.21-spark-3.5/deequ-2.0.21-spark-3.5.jar",
        "4daa0043809838082b52d2c015cf3d1346b5e10ba7ce9c3928315b313d76d24c",
    ),
    (
        "lib/dqdl-1.0.0.jar",
        "software/amazon/glue/dqdl/1.0.0/dqdl-1.0.0.jar",
        "8382887bd34e23a426e3824520e69ba59e9666f567a4f7bad2a6b40348cdaa6e",
    ),
)
#: Where the download step's script begins.
JAR_DOWNLOAD = "mkdir -p lib\n"
#: The wait the step allows itself for retries, as the test runs it: the
#: workflow's own cap is two minutes, which is not waited for in a test.
CAP_IN_A_TEST = 3


def jar_downloads():
    """Return each lane's JAR-download step, by workflow."""
    found = {}
    for workflow in LANES:
        steps = [
            step for job in _load(workflow)["jobs"].values() for step in job["steps"]
        ]
        found[workflow] = next(
            (step for step in steps if step.get("name") == "Download Deequ JAR"), {}
        )
    return found


def test_both_lanes_take_the_same_jar_download():
    """The step went red on Maven Central three times in three days, and green
    on a rerun with nothing changed each time: twice on a server error that
    wget tried once (the SPEC-019 Verified run, a Dependabot run), and once --
    run 46258138506 -- on a 429 that outlasted two minutes of retries, to one
    lane, while the other lane was being served. And once on 2026-12-01 --
    run 46682999647 -- on a 404 that was false: Maven Central answered it for
    a JAR the other lane was being given in the same minute. A run that fails
    on a remote and passes on a rerun says nothing about the commit. And
    nothing held a host to the JAR it answered."""
    scripts = []
    for workflow, step in jar_downloads().items():
        script = step.get("run", "")
        assert JAR_DOWNLOAD in script, f"{workflow}: no step downloads the JARs"
        assert "wget" not in script, f"{workflow}: wget tries once"
        assert "--fail" in script, f"{workflow}: an error page saved as a JAR"
        assert (
            "--retry-all-errors" not in script
        ), f'{workflow}: a 404 is not "not now": it is not retried at the host that gives it'
        assert re.search(r"--retry [1-9]", script), f"{workflow}: nothing is retried"
        assert re.search(
            r"--retry-max-time [1-9]", script
        ), f"{workflow}: the retries are not capped in time"
        for host in HOSTS:
            assert script.count(host) == 1, f"{workflow}: {host} is not a host"
        assert script.index(HOSTS[0]) < script.index(
            HOSTS[1]
        ), f"{workflow}: Maven Central is not asked first"
        for _placed, path, digest in JARS:
            assert path in script, f"{workflow}: {path} is not downloaded"
            assert (
                script.count(digest) == 1
            ), f"{workflow}: {path} is not held to a digest"
        assert (
            "sha256sum --check --strict" in script
        ), f"{workflow}: what was fetched is not checked"
        scripts.append(script[script.index(JAR_DOWNLOAD) :])
    # The owner lane runs instead of the public one on the owner's own pull
    # requests: it must download no differently.
    assert scripts[0] == scripts[1]


def runner_tools(where):
    """Return an environment for a lane's step as the runner has its tools.

    The runner's ``sha256sum`` is GNU coreutils'. A Mac's is BSD's, and takes
    none of ``--check --strict --status``; where the machine's does not say it
    is GNU's, ``shasum -a 256`` is stood in for it, first on the path -- and a
    test below holds the stand-in to answering as the runner's does.
    """
    asked = subprocess.run(["sha256sum", "--version"], capture_output=True, text=True)
    environment = dict(os.environ)
    if asked.returncode != 0 or "GNU coreutils" not in asked.stdout:
        tools = where / "runner-tools"
        tools.mkdir(exist_ok=True)
        stood_in = tools / "sha256sum"
        stood_in.write_text('#!/bin/sh\nexec shasum -a 256 "$@"\n', encoding="utf-8")
        stood_in.chmod(0o755)
        environment["PATH"] = f"{tools}{os.pathsep}{environment['PATH']}"
    return environment


def digest_tool():
    """Return whether a ``sha256sum`` that checks can be run here: GNU's, or
    ``shasum`` to stand in for it."""
    gnu = subprocess.run(["sha256sum", "--version"], capture_output=True, text=True)
    return (
        gnu.returncode == 0
        and "GNU coreutils" in gnu.stdout
        or bool(shutil.which("shasum"))
    )


needs_digest_tool = pytest.mark.skipif(
    not digest_tool(), reason="the step checks a digest with sha256sum"
)


def test_the_digest_tool_a_step_is_run_with_answers_as_the_runners_does(tmp_path):
    """Run on a Mac, the step is given a stand-in for GNU's ``sha256sum``. That
    it says yes to a file's own digest and no to another's and to a missing
    file is what lets the step's tests mean there what they mean in CI."""
    held = tmp_path / "held.jar"
    held.write_bytes(b"the JAR")

    def check(digest, path):
        return subprocess.run(
            ["sha256sum", "--check", "--strict", "--status"],
            input=f"{digest}  {path}\n",
            capture_output=True,
            text=True,
            env=runner_tools(tmp_path),
        )

    own = hashlib.sha256(b"the JAR").hexdigest()
    assert check(own, held).returncode == 0
    assert check("0" * 64, held).returncode == 1
    assert check(own, tmp_path / "absent.jar").returncode == 1


class _Remote(BaseHTTPRequestHandler):
    """A remote as a host of the JARs is on a bad day. ``/flaky`` answers an
    error twice for each JAR asked for, then the JAR; ``/limited`` answers 429
    for good, as Maven Central did run 46258138506; ``/down`` answers an error
    for good; ``/forbidden`` a 403 for good; ``/cut`` begins the JAR and drops
    the connection, then refuses; ``/missing`` is a 404; ``/ok`` the JAR;
    ``/other`` a file that is not the JAR. Every hit is counted."""

    hits: dict = {}

    def do_GET(self):
        _Remote.hits[self.path] = _Remote.hits.get(self.path, 0) + 1
        seen = _Remote.hits[self.path]
        how, _, path = self.path.lstrip("/").partition("/")
        if how == "cut" and seen == 1:
            # The JAR begun -- with more promised than is sent -- then the
            # connection gone: curl's exit 18, which it reports as a 200.
            self.send_response(200)
            self.send_header("Content-Length", "5000")
            self.end_headers()
            self.wfile.write(b"JAR:" + path.encode()[:4])
            self.wfile.flush()
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return
        if how == "missing":
            status, body = 404, b"no such file"
        elif how == "forbidden":
            status, body = 403, b"not you"
        elif how == "cut":
            status, body = 429, b"later"
        elif how == "down" or (how == "flaky" and seen <= 2):
            status, body = 503, b"later"
        elif how == "limited":
            status, body = 429, b"later"
        else:
            status = 200
            body = (b"NOT:" if how == "other" else b"JAR:") + path.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *arguments):
        pass


@pytest.fixture
def remote():
    """Return where a remote with a bad day is listening, and its hits."""
    _Remote.hits = {}
    server = HTTPServer(("127.0.0.1", 0), _Remote)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", _Remote.hits
    finally:
        server.shutdown()
        server.server_close()


def step_script(workflow):
    """Return a lane's download step as the workflow holds it."""
    step = jar_downloads()[workflow]["run"]
    return step[step.index(JAR_DOWNLOAD) :]


def download_from(workflow, origin, answers, where):
    """Run a lane's download step as written, in ``where``, with each host
    replaced by the local remote at ``origin`` behaving as ``answers`` names
    (the first host's way, then the second's): return its exit code, what it
    said, and the names of what it left in ``lib/``. Only the addresses, the
    digests -- of what this remote answers -- and the cap are changed."""
    script = step_script(workflow)
    for host, answer in zip(HOSTS, answers):
        script = script.replace(host, f"{origin}/{answer}")
    for _placed, path, digest in JARS:
        script = script.replace(digest, hashlib.sha256(answered(path)).hexdigest())
    # The workflow waits two minutes at most for retries; a test does not.
    script = re.sub(
        r"--retry-max-time \d+", f"--retry-max-time {CAP_IN_A_TEST}", script
    )
    # The shell a workflow's step runs in.
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
        cwd=where,
        capture_output=True,
        text=True,
        timeout=240,
        env=runner_tools(where),
    )
    held = where / "lib"
    left = sorted(path.name for path in held.iterdir()) if held.is_dir() else []
    return done.returncode, done.stderr, left


def answered(path):
    """Return what the local remote answers for a JAR at ``path`` on a host."""
    return b"JAR:" + path.encode()


def what_is_held(where):
    """Return what was left in ``lib/`` for each JAR, in their order."""
    return [(where / placed).read_bytes() for placed, _path, _digest in JARS]


THE_JARS = sorted(Path(placed).name for placed, _path, _digest in JARS)


def run_step(workflow, origin, hits, answers, where):
    """Run a lane's download step in a directory no step has run in, with the
    remote counted from no hit: return its exit code, what it said, what it
    left in ``lib/``, and how long it took."""
    hits.clear()
    where.mkdir()
    started = time.monotonic()
    code, said, left = download_from(workflow, origin, answers, where)
    return code, said, left, time.monotonic() - started


def retries_allowed(workflow):
    """Return how many times a lane's step retries after its first try."""
    return int(re.search(r"--retry (\d+)", step_script(workflow)).group(1))


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
def test_a_bad_minute_at_a_host_is_retried_there_and_only_there(remote, tmp_path):
    """The step's own options, run: the words above it are held to what they
    say. Twice a run went red on a server error that wget tried once."""
    origin, hits = remote
    where = tmp_path / "bad-minute"
    code, said, left, _ = run_step("ci.yml", origin, hits, ("flaky", "ok"), where)
    assert code == 0, said
    assert left == THE_JARS
    assert what_is_held(where) == [answered(path) for _p, path, _d in JARS]
    assert sorted(hits.values()) == [3, 3], hits  # twice an error, then the JAR
    assert all(path.startswith("/flaky/") for path in hits), hits  # the other never
    assert said.count("returned error: 503") == 4, said


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
def test_a_404_from_the_first_host_is_not_final_and_the_other_is_asked(
    remote, tmp_path
):
    """Run 46682999647: Maven Central answered 404 for a JAR that the other
    lane of the run was being given in the same minute, and the step stopped
    there. A 404 from one host is not final. One request to the host that
    gives it -- a 404 is not "not now" -- and the other host is asked, and
    gives the JAR."""
    origin, hits = remote
    where = tmp_path / "false-404"
    code, said, left, _ = run_step("ci.yml", origin, hits, ("missing", "ok"), where)
    assert code == 0, said
    assert left == THE_JARS
    assert what_is_held(where) == [answered(path) for _p, path, _d in JARS]
    for _placed, path, _digest in JARS:
        assert hits.get(f"/missing/{path}") == 1, hits  # once there: not retried
        assert hits.get(f"/ok/{path}") == 1, hits
    assert len(hits) == 2 * len(JARS), hits
    # Said as what it was, each time: the other lane can read why it was asked.
    assert said.count("returned error: 404") == len(JARS), said


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
def test_a_404_from_every_host_is_final_and_is_said_at_once(remote, tmp_path):
    """A 404 from every host is final: the JAR is not there. Not
    ``--retry-all-errors`` -- a 404 is not "not now" -- so one request to
    each, and the second JAR is not asked for; nothing saved."""
    origin, hits = remote
    where = tmp_path / "wrong-address"
    code, said, left, _ = run_step(
        "ci.yml", origin, hits, ("missing", "missing"), where
    )
    assert code == 1 and "returned error: 404" in said, said
    assert hits == {f"/missing/{JARS[0][1]}": 2}, hits  # each host once, then stopped
    assert left == []
    # Said as what it is: no digest was asked of a file that was never fetched.
    assert "No such file" not in said, said


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
def test_two_hosts_down_for_good_leave_nothing(remote, tmp_path):
    """Tried again at each -- and stopped by the cap, before the count allowed
    -- and nothing saved."""
    origin, hits = remote
    where = tmp_path / "both-down"
    code, said, left, elapsed = run_step(
        "ci.yml", origin, hits, ("down", "down"), where
    )
    allowed = retries_allowed("ci.yml")
    assert code == 1 and "returned error: 503" in said, said
    assert 4 <= sum(hits.values()) <= 2 * allowed, hits  # again at each, to the cap
    assert elapsed < 2 * (2**allowed), elapsed  # not the backoff of them all
    assert left == []


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
@pytest.mark.parametrize(
    "answer, least_asks", [("limited", 2), ("down", 2), ("forbidden", 1)]
)
def test_a_host_that_keeps_saying_not_now_is_not_asked_again(
    remote, tmp_path, answer, least_asks
):
    """Run 46258138506: Maven Central answered one lane 429 eight times across
    two minutes -- for longer than the retries last -- and served the other
    lane in the same minute. A host's "not now" -- a 429 or an error of its
    own, which curl retries to the cap, or a 403, which a limit kept too long
    can become and which curl asks once -- ends in the other host being
    asked, once, and the JARs being what it answered. And it is reported as
    what it is: the digest is asked only of what a host said 200 to."""
    origin, hits = remote
    code, said, left = download_from("ci.yml", origin, (answer, "ok"), tmp_path)
    assert code == 0, said
    assert left == THE_JARS
    assert what_is_held(tmp_path) == [answered(path) for _p, path, _d in JARS]
    asked_of_the_other = [count for path, count in hits.items() if "/ok/" in path]
    assert asked_of_the_other == [1] * len(JARS), hits
    asked_of_the_first = [
        count for path, count in hits.items() if f"/{answer}/" in path
    ]
    assert len(asked_of_the_first) == len(JARS), hits
    # Asked as many times as curl retries such an answer, and no more.
    allowed = retries_allowed("ci.yml")
    assert all(least_asks <= count <= allowed for count in asked_of_the_first), hits
    assert "No such file" not in said, said


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
@pytest.mark.parametrize(
    "answers, code_expected",
    [(("other", "ok"), 0), (("other", "other"), 1), (("limited", "other"), 1)],
)
def test_bytes_that_are_not_the_pinned_ones_are_not_taken(
    remote, tmp_path, answers, code_expected
):
    """Nothing had held a host to the JAR it answered: a lane tested against
    whatever bytes came back. The pinned bytes are what tells whether a host
    has given the JAR: a host that answers others has not, and the other host
    is asked -- its answer held to the same digest. Where no host gives them,
    the step says so and nothing is left."""
    origin, hits = remote
    code, said, left, _ = run_step("ci.yml", origin, hits, answers, tmp_path / "other")
    assert code == code_expected, (code, said)
    if code_expected == 0:
        assert left == THE_JARS
        assert what_is_held(tmp_path / "other") == [
            answered(path) for _p, path, _d in JARS
        ]
        asked_of_the_other_host = [
            count for path, count in hits.items() if "/ok/" in path
        ]
        assert asked_of_the_other_host == [1] * len(JARS), hits
    else:
        assert "no host gave the bytes pinned for it" in said, said
        assert left == []


@pytest.mark.skipif(not shutil.which("curl"), reason="the step downloads with curl")
@needs_digest_tool
@pytest.mark.parametrize(
    "answers, code_expected",
    [
        (("cut", "ok"), 0),
        (("cut", "cut"), 1),
        (("cut", "down"), 1),
        (("cut", "missing"), 1),
    ],
)
def test_a_download_cut_short_is_not_taken_for_the_jar(
    remote, tmp_path, answers, code_expected
):
    """Measured: a transfer that drops with the body unfinished is curl's exit
    18 (a connection reset, 56), it is not retried, and the status curl
    reports is the 200 it was answered. By the status alone the step could
    not tell it from the JAR, and stopped on the digest -- a red lane on a
    network blip, with the other host holding the file. A host that has not
    given the JAR is asked of it no more: the other host is. And what the cut
    transfer left on disk is not left there, by whichever way the step
    ends."""
    origin, hits = remote
    where = tmp_path / "cut"
    code, said, left, _ = run_step("ci.yml", origin, hits, answers, where)
    assert code == code_expected, (code, said)
    assert left == (THE_JARS if code_expected == 0 else []), left
    asked_of_the_cut = sorted(count for path, count in hits.items() if "/cut/" in path)
    asked_of_the_other = sorted(
        count for path, count in hits.items() if f"/{answers[1]}/" in path
    )
    if code_expected == 0:
        # Once at the host that cut it -- curl retries no failed transfer --
        # and once at the other, for each JAR.
        assert asked_of_the_cut == asked_of_the_other == [1] * len(JARS), hits
        assert what_is_held(where) == [answered(path) for _p, path, _d in JARS]
    elif answers == ("cut", "cut"):
        # Both hosts are the same remote here, and their hits cannot be told
        # apart: the first JAR once cut short, then refused to the cap.
        assert sum(hits.values()) == 1 + CAP_IN_A_TEST, hits
    else:
        # It ends at the first JAR, with nothing left.
        assert asked_of_the_cut == [1], hits
        if answers[1] == "missing":
            assert asked_of_the_other == [1], hits
        else:
            assert 2 <= sum(asked_of_the_other) <= retries_allowed("ci.yml"), hits


def test_the_pinned_digests_are_of_the_jars_the_lanes_test_with():
    """``lib/`` is not in git: a lane fills it with this very step, before its
    tests, and a checkout that has run the Deequ tests has it too. Where the
    JARs are, each is the bytes pinned for it -- read with Python's own
    ``hashlib``, not with the tool the step checked them with."""
    held = [REPOSITORY_ROOT / placed for placed, _path, _digest in JARS]
    if not all(path.is_file() for path in held):
        pytest.skip("needs the JARs: a lane downloads them before its tests")
    for path, (_placed, _on_a_host, digest) in zip(held, JARS):
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest, path


# ------------------------------------------------- what a test lane is given


def jobs_that_test():
    """Return each lane's job that runs the tests, by workflow."""
    return {
        workflow: next(
            job
            for job in _load(workflow)["jobs"].values()
            if any(step.get("name") == "Run tests" for step in job["steps"])
        )
        for workflow in LANES
    }


def test_each_test_lane_gives_the_link_check_s_tests_the_real_checker():
    """Recounting PR #91's tests found two that had been skipped in every CI
    run: the link check's own, which run the real ``lychee`` against a remote
    on a bad half hour -- "needs lychee". The checker was fetched by the job
    that checks the links, and never by the job that runs the tests, so the
    proof of PR #74 had run by hand and nowhere else. A skip count that reads
    the same in CI and in a replica hides nothing: it was read."""
    for workflow, job in jobs_that_test().items():
        steps = job["steps"]
        fetch = next(
            (step for step in steps if step.get("name") == "Fetch the link checker"),
            None,
        )
        run = next(step for step in steps if step.get("name") == "Run tests")
        assert fetch is not None, f"{workflow}: nothing fetches the checker"
        assert steps.index(fetch) < steps.index(run), f"{workflow}: fetched too late"
        told = run.get("env", {}).get("DQ_TEST_LYCHEE", "")
        assert told == "${{ runner.temp }}/lychee-v0.24.2/lychee", (workflow, told)
        # The link check's own download, line for line, of the same archive.
        link = link_checks()[workflow]
        assert link["run"].startswith(fetch["run"]), f"{workflow}: another download"
        assert (
            fetch["env"]["LYCHEE_ARCHIVE_SHA256"]
            == link["env"]["LYCHEE_ARCHIVE_SHA256"]
        )


def test_the_hang_guard_sits_well_above_the_suite():
    """The test step's limit is what ended the one hang (run 46181054090). It
    was ten minutes, written when the suite took four; by 2026-11-29 a lane
    took 7.1 -- 71% of it -- and nothing in the suite is there to take out
    (SPEC-009, amended that day). A timeout that the suite can reach is a red
    run that reads like a hang. The step's limit is three times the slowest run
    read; the job's leaves room for the install, and for a download that waits
    at both hosts."""
    for workflow, job in jobs_that_test().items():
        run = next(step for step in job["steps"] if step.get("name") == "Run tests")
        step_limit = int(run["timeout-minutes"])
        job_limit = int(job["timeout-minutes"])
        assert step_limit >= 20, (workflow, step_limit)
        assert job_limit >= step_limit + 5, (workflow, job_limit, step_limit)


def test_no_test_lane_is_cancelled_by_the_other_s_failure():
    """Twice a lane was cancelled by the matrix while it was being served or
    running its tests -- the lane on 3.13 of run 46258138506, and of run
    46682999647 -- and its evidence went with it. The lanes are each run to
    their own end; `build` waits for every one and fails on any (SPEC-009,
    amended 2026-12-01)."""
    for workflow, job in jobs_that_test().items():
        assert (
            job["strategy"].get("fail-fast") is False
        ), f"{workflow}: one lane's red cancels the other lane's evidence"
