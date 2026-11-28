# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""A child process where no optional package can be imported (SPEC-009, G5 of SPEC-020/021).

What runs in the test process proves nothing about needing no extra: the
session may hold pyspark or a vendor library already. This runs the code in
a fresh interpreter, with the checkout importable and with a meta-path
finder that fails the child if any optional package is so much as looked
up -- so that a module which imports lazily, or only *asks* whether a
library is installed, is caught too.
"""

import os
import subprocess
import sys
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]

_BLOCKER = """
import sys


class Block:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in BLOCKED:
            raise AssertionError(fullname + " was imported")


sys.meta_path.insert(0, Block())
"""


def run_with_every_extra_blocked(code: str, extras) -> "subprocess.CompletedProcess":
    """Run ``code`` in a fresh interpreter where every package in ``extras`` is forbidden.

    Args:
        code: The statements to run. ``BLOCKED`` is in its namespace: the
            names it must not import.
        extras: Those names, as ``dq.tests.test_spark_free.EXTRAS`` spells them.

    Returns:
        The completed process; ``returncode`` is 0 only if the code ran
        and imported none of them.
    """
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("COV_CORE_", "COVERAGE_", "PYTHONPATH"))
    }
    environment["PYTHONPATH"] = str(REPOSITORY_ROOT)
    return subprocess.run(
        [sys.executable, "-c", f"BLOCKED = {sorted(extras)!r}\n" + _BLOCKER + code],
        capture_output=True,
        text=True,
        timeout=120,
        env=environment,
        cwd=str(REPOSITORY_ROOT),
    )
