# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The monthly lock refresh: its script and its workflow.

`.github/workflows/lock-refresh.yml` resolves the lock again once a month
and puts what moved to the repository as one pull request. These tests hold
both to what they are for. The script's account of what moved; each
command's answer to a lock that moved, did not, or could not be resolved,
run in a real repository against a real remote with Poetry and ``gh`` stood
in for. And the workflow's two jobs: the one that resolves runs other
people's code and holds a token that can read; the one that can write runs
nothing of anyone else's.
"""

import importlib.util
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPOSITORY_ROOT / "scripts" / "refresh_lock.py"
WORKFLOW = REPOSITORY_ROOT / ".github" / "workflows" / "lock-refresh.yml"


def load():
    spec = importlib.util.spec_from_file_location("refresh_lock", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


refresh = load()

#: Two lock files, as Poetry writes them: one package has moved.
BEFORE = """\
[[package]]
name = "boto3"
version = "1.44.12"

[[package]]
name = "filelock"
version = "4.3.1"
"""
AFTER = BEFORE.replace("1.44.12", "1.44.13")
RUN = "https://example.invalid/anvai/x/actions/runs/1"


def a_checkout(tmp_path, monkeypatch, lock=BEFORE):
    """Return a checkout of a committed lock, whose origin is a bare repository."""
    origin = tmp_path / "origin.git"
    root = tmp_path / "checkout"
    subprocess.run(["git", "init", "--bare", "-q", str(origin)], check=True)

    def git(*argv):
        return subprocess.run(
            ["git", "-C", str(root), *argv], check=True, capture_output=True, text=True
        )

    root.mkdir()
    git("init", "-q", "-b", "main")
    git("config", "user.name", "Tests")
    git("config", "user.email", "tests@example.invalid")
    (root / "pyproject.toml").write_text('[tool.poetry]\nname = "small"\n')
    (root / "poetry.lock").write_text(lock)
    git("add", ".")
    git("commit", "-q", "-m", "the lock as committed")
    git("remote", "add", "origin", str(origin))
    git("push", "-q", "-u", "origin", "main")
    monkeypatch.chdir(root)
    return root, origin


def wired(monkeypatch, lock=AFTER, fails=0, check=0, open_prs=0, push_refused=False):
    """Stand in for Poetry and ``gh``; let git through to the real repository.

    ``lock`` is what resolving writes; ``fails`` is how many resolutions
    fail before one succeeds; ``check`` is the exit of the check of what was
    resolved; ``open_prs`` is how many pull requests the branch has open;
    ``push_refused`` makes the push fail, as a remote that refuses it would.
    Every call is recorded in ``state.calls``, every wait in
    ``state.sleeps``: the script takes what waits as an argument, and the
    clock is not patched (``test_test_isolation.py``).
    """
    state = SimpleNamespace(
        calls=[],
        sleeps=[],
        pulls=[],
        fails=fails,
        open_prs=open_prs,
        push_refused=push_refused,
    )

    def run(argv, capture=False):
        argv = list(argv)
        state.calls.append(argv)
        if argv[0] == "poetry":
            if argv[1:] == ["lock", "--regenerate"]:
                if state.fails:
                    state.fails -= 1
                    return SimpleNamespace(
                        returncode=1, stdout="", stderr="PyPI did not answer"
                    )
                (Path("poetry.lock")).write_text(lock)
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            if argv[1:] == ["check", "--lock"]:
                return SimpleNamespace(returncode=check, stdout="", stderr="")
        if argv[0] == "gh":
            if argv[1:3] == ["pr", "list"]:
                return SimpleNamespace(
                    returncode=0, stdout=str(state.open_prs), stderr=""
                )
            if argv[1:3] in (["pr", "create"], ["pr", "edit"]):
                state.pulls.append(argv)
                state.open_prs = 1
                return SimpleNamespace(returncode=0, stdout=RUN, stderr="")
        if argv[:2] == ["git", "push"] and state.push_refused:
            return SimpleNamespace(returncode=128, stdout="", stderr="remote: refused")
        return subprocess.run(argv, check=False, text=True, capture_output=capture)

    state.run = run
    return state


def resolve(state, attempts=3, wait=20):
    return refresh.resolve(
        runner=state.run, sleep=state.sleeps.append, attempts=attempts, wait=wait
    )


def propose(state, branch=refresh.BRANCH, resolved=None):
    return refresh.propose(
        runner=state.run, run_url=RUN, branch=branch, resolved=resolved
    )


def of_kind(state, *start):
    """Return the calls made whose first words are ``start``."""
    return [call for call in state.calls if call[: len(start)] == list(start)]


def at(origin, ref):
    """Return a file as a remote's ``ref`` holds it."""
    return subprocess.run(
        ["git", "-C", str(origin), "show", f"{ref}:{'poetry.lock'}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


# --------------------------------------------------------- what moved


def test_what_differs_between_two_locks():
    before = BEFORE + '\n[[package]]\nname = "gone"\nversion = "1.0"\n'
    after = AFTER.replace('version = "4.3.1"', 'version = "4.3.2"') + (
        '\n[[package]]\nname = "new"\nversion = "0.1.0"\n'
        '\n[[package]]\nname = "new"\nversion = "0.2.0"\n'
    )
    assert refresh.moved(before, after) == {
        "moved": [
            ("boto3", {"1.44.12"}, {"1.44.13"}),
            ("filelock", {"4.3.1"}, {"4.3.2"}),
        ],
        "added": [("new", {"0.1.0", "0.2.0"})],
        "removed": [("gone", {"1.0"})],
    }
    assert not any(refresh.moved(BEFORE, BEFORE).values())


def test_one_line_a_table_and_a_title():
    found = refresh.moved(
        BEFORE + '\n[[package]]\nname = "gone"\nversion = "1.0"\n',
        AFTER + '\n[[package]]\nname = "new"\nversion = "0.1.0"\n',
    )
    assert refresh.summary(found) == (
        "1 package moved, 1 package added, 1 package removed."
    )
    assert refresh.summary(refresh.moved(BEFORE, AFTER)) == (
        "1 package moved, 0 packages added, 0 packages removed."
    )
    assert refresh.table(found).splitlines() == [
        "| package | before | after |",
        "| --- | --- | --- |",
        "| boto3 | 1.44.12 | 1.44.13 |",
        "| new | — | 0.1.0 |",
        "| gone | 1.0 | — |",
    ]
    assert refresh.title(found) == (
        "chore(deps): the lock, resolved again -- 1 package moved, "
        "1 package added, 1 package removed"
    )
    assert refresh.title(refresh.moved(BEFORE, AFTER)) == (
        "chore(deps): the lock, resolved again -- 1 package moved"
    )


# ------------------------------------------------------------- the command `lock`


def test_a_lock_that_moved_is_resolved_and_left_for_the_other_job(
    tmp_path, monkeypatch, capsys
):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)
    assert resolve(state) == refresh.RESOLVED
    assert (tmp_path / "checkout" / "poetry.lock").read_text() == AFTER
    assert [call for call in state.calls if call[0] == "poetry"] == [
        ["poetry", "lock", "--regenerate"],
        ["poetry", "check", "--lock"],
    ]
    assert "| boto3 | 1.44.12 | 1.44.13 |" in capsys.readouterr().out
    assert state.sleeps == []


def test_a_lock_that_did_not_move_says_so_and_checks_nothing(
    tmp_path, monkeypatch, capsys
):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, lock=BEFORE)
    assert resolve(state) == refresh.NOTHING
    assert "nothing moved" in capsys.readouterr().out
    assert of_kind(state, "poetry", "check") == []


def test_poetry_that_fails_is_tried_again_after_a_wait(tmp_path, monkeypatch, capsys):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=2)
    assert resolve(state, attempts=3, wait=7) == refresh.RESOLVED
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [7, 7]
    assert capsys.readouterr().out.count("again in 7 s") == 2


def test_three_tries_twenty_seconds_apart_are_the_default(tmp_path, monkeypatch):
    """What the workflow's step asks for, by asking for nothing."""
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=2)
    assert (
        refresh.main(["lock"], runner=state.run, sleep=state.sleeps.append)
        == refresh.RESOLVED
    )
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [20, 20]


def test_poetry_that_keeps_failing_is_given_up(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=9)
    assert resolve(state, attempts=3, wait=7) == refresh.FAILED
    assert len(of_kind(state, "poetry", "lock")) == 3
    assert state.sleeps == [7, 7]
    assert of_kind(state, "poetry", "check") == []


def test_a_resolved_lock_that_does_not_match_the_file_is_refused(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, check=1)
    assert resolve(state) == refresh.FAILED


def test_a_refresh_starts_from_the_lock_that_is_committed(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)
    assert resolve(state) == refresh.FAILED
    assert of_kind(state, "poetry") == [], "Poetry was run on a lock nobody committed"


# ---------------------------------------------------------- the command `propose`


def test_a_lock_that_moved_is_committed_pushed_and_put_as_a_pull_request(
    tmp_path, monkeypatch, capsys
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    committed = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    branch = f"refs/heads/{refresh.BRANCH}"
    assert at(origin, branch) == AFTER, "the remote holds the lock that moved"
    assert (
        subprocess.run(
            ["git", "-C", str(origin), "rev-parse", f"{branch}^"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        == committed
    ), "on top of what was checked out"
    who = subprocess.run(
        ["git", "-C", str(origin), "log", "-1", "--format=%an <%ae>|%s|%b", branch],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split("|")
    assert (
        who[0]
        == "github-actions[bot] <41898282+github-actions[bot]@users.noreply.github.com>"
    )
    assert who[1] == "chore(deps): the lock, resolved again -- 1 package moved"
    assert who[-1].strip().splitlines()[-1] == (
        "Co-Authored-By: Claude Code <noreply@anthropic.com>"
    )
    assert len(state.pulls) == 1
    created = state.pulls[0]
    assert created[:3] == ["gh", "pr", "create"]
    assert created[created.index("--base") + 1] == "main"
    assert created[created.index("--head") + 1] == refresh.BRANCH
    assert created[created.index("--title") + 1] == who[1]
    description = Path(created[created.index("--body-file") + 1]).read_text()
    assert "| boto3 | 1.44.12 | 1.44.13 |" in description
    assert f"[the run]({RUN})" in description and f"(`{committed}`)" in description
    assert "*Approve workflows to run*" in description
    assert "opened a pull request on chore/lock-refresh" in capsys.readouterr().out


def test_only_the_lock_is_committed(tmp_path, monkeypatch):
    """Whatever else lies in the checkout, the pull request carries the lock
    and nothing else."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    (root / "notes.txt").write_text("left in the job's checkout\n")
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    tree = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "ls-tree",
            "--name-only",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    assert tree == ["poetry.lock", "pyproject.toml"]
    changed = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "diff",
            "--name-only",
            f"refs/heads/main",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    assert changed == ["poetry.lock"]


def test_a_resolved_lock_from_another_path_is_put_where_the_commit_reads_it(
    tmp_path, monkeypatch
):
    """The artifact is fetched into a directory of its own; what is
    committed is the file in it."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "resolved").mkdir()
    (root / "resolved" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state, resolved="resolved/poetry.lock") == refresh.RESOLVED

    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    assert (root / "poetry.lock").read_text() == AFTER


def test_a_resolved_lock_that_is_not_there_refuses_before_anything_is_done(
    tmp_path, monkeypatch
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert propose(state, resolved="nowhere/poetry.lock") == refresh.FAILED

    assert state.calls == [], "nothing was asked of git or gh"
    assert at(origin, "refs/heads/main") == BEFORE
    assert (root / "poetry.lock").read_text() == BEFORE


def test_a_pull_request_already_open_is_brought_up_to_date_not_duplicated(
    tmp_path, monkeypatch, capsys
):
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, open_prs=1)

    assert propose(state) == refresh.RESOLVED

    assert [call[:3] for call in state.pulls] == [["gh", "pr", "edit"]]
    assert state.pulls[0][3] == refresh.BRANCH
    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    assert "updated the open pull request" in capsys.readouterr().out


def test_last_month_s_branch_is_replaced(tmp_path, monkeypatch):
    root, origin = a_checkout(tmp_path, monkeypatch)
    old = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    (root / "poetry.lock").write_text(
        BEFORE + '\n[[package]]\nname = "old"\nversion = "9"\n'
    )
    subprocess.run(
        ["git", "-C", str(root), "checkout", "-q", "-b", refresh.BRANCH], check=True
    )
    subprocess.run(["git", "-C", str(root), "commit", "-qam", "last month"], check=True)
    subprocess.run(
        ["git", "-C", str(root), "push", "-q", "origin", refresh.BRANCH], check=True
    )
    subprocess.run(["git", "-C", str(root), "checkout", "-q", "main"], check=True)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, open_prs=1)

    assert propose(state) == refresh.RESOLVED

    assert of_kind(state, "git", "push") == [
        ["git", "push", "--force", "origin", refresh.BRANCH]
    ]
    assert at(origin, f"refs/heads/{refresh.BRANCH}") == AFTER
    parents = subprocess.run(
        [
            "git",
            "-C",
            str(origin),
            "log",
            "-1",
            "--format=%P",
            f"refs/heads/{refresh.BRANCH}",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    assert parents == old, "on what was checked out, not on last month's commit"


def test_a_lock_that_did_not_move_proposes_nothing(tmp_path, monkeypatch, capsys):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch)

    assert propose(state) == refresh.NOTHING

    assert [call for call in state.calls if call[0] == "gh"] == []
    assert of_kind(state, "git", "checkout", "-B") == []
    assert "nothing to propose" in capsys.readouterr().out


def test_a_push_that_is_refused_stops_before_any_pull_request_is_opened(
    tmp_path, monkeypatch, capsys
):
    """Nothing is asked of ``gh`` once the remote has refused the branch: a
    pull request cannot point at what is not there."""
    root, origin = a_checkout(tmp_path, monkeypatch)
    (root / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch, push_refused=True)

    assert propose(state) == refresh.FAILED

    assert [call for call in state.calls if call[0] == "gh"] == []
    assert (
        subprocess.run(
            ["git", "-C", str(origin), "rev-parse", "refs/heads/chore/lock-refresh"],
            capture_output=True,
            text=True,
        ).returncode
        != 0
    ), "the remote holds no such branch"


def test_propose_runs_nothing_but_git_and_gh(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    state = wired(monkeypatch)

    assert propose(state) == refresh.RESOLVED

    assert {call[0] for call in state.calls} <= {"git", "gh"}


# ---------------------------------------------------------------- the command


def test_the_command_line_as_the_workflow_writes_it(tmp_path, monkeypatch):
    a_checkout(tmp_path, monkeypatch)
    state = wired(monkeypatch, fails=1)
    assert (
        refresh.main(
            ["lock", "--attempts", "2", "--wait", "5"],
            runner=state.run,
            sleep=state.sleeps.append,
        )
        == refresh.RESOLVED
    )
    assert state.sleeps == [5]
    (tmp_path / "checkout" / "poetry.lock").write_text(AFTER)
    assert (
        refresh.main(["propose", "--run", RUN, "--branch", "by-hand"], runner=state.run)
        == refresh.RESOLVED
    )
    assert state.pulls[0][state.pulls[0].index("--head") + 1] == "by-hand"


def test_no_command_is_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        refresh.main([])
    assert stopped.value.code == 2
    assert "usage: refresh_lock.py" in capsys.readouterr().err


def test_no_lock_here_is_a_usage_error(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    assert refresh.main(["lock"]) == refresh.USAGE
    assert "no poetry.lock here" in capsys.readouterr().err


# ---------------------------------------------------------------- the workflow


#: The Poetry command, wherever it is written: not `poetry.lock`, a file's name.
POETRY = re.compile(r"\bpoetry\b(?!\.lock)")


def the_workflow():
    """Return the workflow as YAML reads it."""
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def test_it_runs_on_its_own_once_a_month_and_by_hand():
    # YAML 1.1 reads the bare key `on` as the boolean True.
    workflow = the_workflow()
    on = workflow.get(True, workflow.get("on"))
    assert on["schedule"] == [{"cron": "47 6 1 * *"}]
    assert "workflow_dispatch" in on
    assert list(on) == ["schedule", "workflow_dispatch"], "on nothing else"


def test_one_refresh_at_a_time():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert workflow["concurrency"] == {
        "group": "lock-refresh",
        "cancel-in-progress": False,
    }


def test_the_job_that_resolves_cannot_write_and_the_one_that_writes_cannot_resolve():
    """Resolving runs other people's code, and resolves the newest releases:
    it holds a token that can read. The job that can write runs nothing of
    anyone else's."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert workflow["permissions"] == {}, "nothing by default"
    jobs = workflow["jobs"]
    assert jobs["resolve"]["permissions"] == {"contents": "read"}
    assert jobs["propose"]["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
    }
    assert jobs["propose"]["needs"] == "resolve"

    def words(job, key):
        return "\n".join(step.get(key, "") for step in jobs[job]["steps"])

    proposing = words("propose", "uses") + words("propose", "run")
    for word in ("pip install", "setup-python", "check_core_install"):
        assert word not in proposing, word
    # The Poetry command, not the file it writes: `poetry.lock` is a name here.
    assert not POETRY.search(proposing), "the job that can write runs Poetry"
    resolving = words("resolve", "run")
    for word in ("git push", "gh ", "GH_TOKEN"):
        assert word not in resolving, word
    assert POETRY.search(resolving), "the job that resolves runs Poetry"
    assert any(
        "setup-python" in step.get("uses", "") for step in jobs["resolve"]["steps"]
    )
    assert "scripts/refresh_lock.py lock" in words("resolve", "run")
    assert "scripts/refresh_lock.py propose" in words("propose", "run")


def test_the_lock_travels_between_the_jobs_as_an_artifact():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    kept = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if "upload-artifact" in step.get("uses", "")
    )
    fetched = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "download-artifact" in step.get("uses", "")
    )
    assert kept["if"] == "steps.lock.outputs.moved == 'yes'"
    assert kept["with"]["name"] == fetched["with"]["name"] == "lock"
    assert kept["with"]["path"] == "poetry.lock"
    assert kept["with"]["retention-days"] == 1
    assert workflow["jobs"]["propose"]["if"] == "needs.resolve.outputs.moved == 'yes'"


def test_the_lock_is_fetched_into_a_directory_the_checkout_does_not_have():
    """`actions/download-artifact` cannot write onto a file the checkout
    already holds: the workflow's first run failed on that, twice. The lock
    is fetched into a directory of its own, and the script is told the file
    there -- the same directory, named once by the download and once by
    the command that reads it."""
    workflow = the_workflow()
    fetched = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "download-artifact" in step.get("uses", "")
    )
    where = fetched["with"]["path"]
    assert where.endswith("/") and where != "./", "a directory, not a file"
    assert where.rstrip("/") not in ("", "."), "one of its own"
    committed = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if "refresh_lock.py propose" in step.get("run", "")
    )
    said = committed["run"].split("--lock", 1)[1].split()[0]
    assert said == f"{where}poetry.lock", (where, said)


def test_the_write_token_is_kept_only_where_it_is_used():
    """The checkout of the job that pushes keeps its credentials: the push
    uses them. The job that resolves leaves none behind."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    checkouts = {
        job: next(
            step
            for step in steps["steps"]
            if "actions/checkout" in step.get("uses", "")
        )
        for job, steps in workflow["jobs"].items()
    }
    assert checkouts["resolve"]["with"] == {"persist-credentials": False}
    assert "persist-credentials" not in checkouts["propose"].get("with", {})
    token = next(
        step
        for step in workflow["jobs"]["propose"]["steps"]
        if step.get("env", {}).get("GH_TOKEN")
    )
    assert token["env"]["GH_TOKEN"] == "${{ github.token }}"
    assert "github.token" not in yaml.safe_dump(workflow["jobs"]["resolve"])


def test_both_jobs_end_and_neither_waits_for_the_month():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    for job in ("resolve", "propose"):
        assert workflow["jobs"][job]["timeout-minutes"], job
    assert workflow["jobs"]["resolve"]["timeout-minutes"] <= 30


@pytest.mark.parametrize(
    ("code", "ends", "output", "summary"),
    [
        (0, 0, "moved=yes\n", ""),
        (3, 0, "", "The lock is current: nothing to put to the repository.\n"),
        (1, 1, "", ""),
        (2, 2, "", ""),
    ],
)
def test_the_resolving_step_answers_each_exit_code_of_the_script(
    tmp_path, monkeypatch, code, ends, output, summary
):
    """The step's own script, run as the workflow holds it, with the script
    stood in for by one exit code at a time: the lock moved, it did not,
    and the two ways resolving fails."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    step = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if step.get("id") == "lock"
    )
    # From a subshell: `exit` there would end the step's own shell.
    stood = step["run"].replace("python scripts/refresh_lock.py lock", f"(exit {code})")
    assert stood != step["run"], "the step no longer runs the script's `lock`"
    kept, said = tmp_path / "output", tmp_path / "summary"
    monkeypatch.setenv("GITHUB_OUTPUT", str(kept))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(said))
    done = subprocess.run(["bash", "-e", "-c", stood], capture_output=True, text=True)
    assert done.returncode == ends, done.stderr

    # A file the step had nothing to write is not written at all.
    def said_by(path):
        return path.read_text() if path.exists() else ""

    assert said_by(kept) == output
    assert said_by(said) == summary


def test_the_exit_codes_the_step_reads_are_the_script_s():
    """The workflow's step maps 0 to "moved" and 3 to "nothing moved". These
    are the script's, read from the script."""
    workflow = the_workflow()
    script = next(
        step
        for step in workflow["jobs"]["resolve"]["steps"]
        if step.get("id") == "lock"
    )["run"]
    assert refresh.RESOLVED == 0 and '0) echo "moved=yes"' in script
    assert refresh.NOTHING == 3 and '3) echo "The lock is current' in script
