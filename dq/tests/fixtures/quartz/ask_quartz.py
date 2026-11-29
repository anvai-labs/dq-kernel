# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""Ask Quartz for its answers, and keep them as the fixture of the evaluator.

    python dq/tests/fixtures/quartz/ask_quartz.py --java /path/to/java \
        --quartz /path/to/quartz-2.3.2.jar --slf4j /path/to/slf4j-api-1.7.36.jar

Runs ``Ref.java``, beside this file, on the corpus of ``corpus.py`` and
writes ``reference.json``: for every case, the instants Quartz fires and
the instants around the window at which the zone changes its offset -- as
the JVM that answered reads them -- or why Quartz refuses the expression.

Nothing here runs in CI, and nothing here is needed to run the tests: the
fixture is kept in the repository. This is how it was made, and how it is
made again when the corpus, Quartz, or a time-zone database changes.

The engine is held to its identity. The two jars are checked against the
digests Maven Central publishes beside them, and the JDK that answers is
written into the fixture: a calendar's answers are the database's as much
as the engine's, and a JVM of 2022 and one of 2026 do not read Morocco
the same. Take a current JDK.

Requires a JDK from 11, where a single source file runs as a program.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))

import corpus  # noqa: E402

#: The most instants kept of one calendar. A calendar is Quartz's answers
#: from the first of them to just after the 250th: a window that is cut
#: short, not an answer that is changed. No window around a change of
#: offset reaches it (eighteen hours hold 216 at the densest), nor does a
#: form that fires monthly, weekly or daily over two years. Only a
#: schedule that fires many times a day is cut, and its days repeat.
MOST = 250

#: The engine, by the digest of its jar (SHA-1, as Maven Central names it).
QUARTZ = ("quartz-2.3.2.jar", "18a6d6b5a40b77bd060b34cb9f2acadc4bae7c8a")
SLF4J = ("slf4j-api-1.7.36.jar", "6c62681a2f655b49963a5983b8b0950a6120ae14")


def digest(path):
    """Return a file's SHA-1, as Maven Central names it."""
    return hashlib.sha1(Path(path).read_bytes()).hexdigest()


def ask(java, quartz, slf4j, cases):
    """Return what Ref.java answers, line by line, for ``cases``."""
    asked = "".join(
        f"{expression}\t{zone}\t{since}\t{until}\n"
        for expression, zone, since, until in cases
    )
    done = subprocess.run(
        [str(java), "-cp", f"{quartz}:{slf4j}", str(HERE / "Ref.java")],
        input=asked,
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        raise SystemExit(
            f"Quartz did not answer (exit {done.returncode}):\n{done.stderr[-2000:]}"
        )
    return done.stdout.splitlines()


def main(argv=None) -> int:
    """Write the fixture; return the command's exit code."""
    parser = argparse.ArgumentParser(
        prog="ask_quartz.py",
        description="Ask Quartz for its answers over the corpus, and keep them as the fixture.",
    )
    parser.add_argument(
        "--java", required=True, type=Path, help="the java program of a current JDK"
    )
    parser.add_argument("--quartz", required=True, type=Path)
    parser.add_argument("--slf4j", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=HERE / "reference.json")
    args = parser.parse_args(argv)
    for path, (name, sha1) in ((args.quartz, QUARTZ), (args.slf4j, SLF4J)):
        if path.name != name or digest(path) != sha1:
            raise SystemExit(
                f"{path} is not {name} as Maven Central publishes it (sha1 {sha1}): "
                "the fixture names what answered, so it answers with that and nothing else"
            )

    cases = list(corpus.cases())
    lines = ask(args.java, args.quartz, args.slf4j, cases)
    if not lines or not lines[0].startswith("jdk\t"):
        raise SystemExit(
            "Ref.java did not say which JDK answered:\n" + "\n".join(lines[:3])
        )
    _jdk, vendor, version, arch = lines[0].split("\t")
    if len(lines) != len(cases) + 1:
        raise SystemExit(f"Quartz answered {len(lines) - 1} of {len(cases)} cases")

    fired, refused = [], []
    for (expression, zone, since_ms, until_ms), line in zip(cases, lines[1:]):
        verdict, _expression, _zone, said, changes = line.split("\t")
        since, until = since_ms // 1000, until_ms // 1000
        if verdict != "OK":
            refused.append([expression, said.split(": ", 1)[1]])
        else:
            offsets = (
                [int(instant) // 1000 - since for instant in said.split(",")]
                if said
                else []
            )
            changes = (
                [
                    int(instant)
                    for instant in changes.split(",")
                    if since - 86400 < int(instant) <= until + 86400
                ]
                if changes
                else []
            )
            if len(offsets) > MOST:
                offsets = offsets[:MOST]
                until = since + offsets[-1] + 1
                # The zone's changes of the window that is kept, not of the one asked about.
                changes = [instant for instant in changes if instant <= until + 86400]
            fired.append([expression, zone, since, until, offsets, changes])

    head = {
        "engine": "Quartz 2.3.2, org.quartz.CronExpression, run from its jar",
        "jars_sha1": {"quartz": QUARTZ[1], "slf4j": SLF4J[1]},
        "jdk": f"{vendor} {version} {arch}",
        "asked": (
            "as a scheduler asks: from a day before each window, stepping from one fire "
            "to the next, and kept only from `since`"
        ),
        "units": "seconds since the epoch; a fire as seconds from `since`",
        "changes": (
            "for each calendar, the instants around its window at which the zone changes "
            "its offset, as the JDK that answered read them"
        ),
        "made_on": date.today().isoformat(),
        "most_instants_of_one_calendar": MOST,
        "cases": len(cases),
        "calendars": len(fired),
        "refused": len(refused),
        "instants": sum(len(case[4]) for case in fired),
    }
    one_to_a_line = (
        lambda items: "[\n"
        + ",\n".join(json.dumps(item, ensure_ascii=False) for item in items)
        + "\n]"
    )
    text = (
        json.dumps(head, indent=1, ensure_ascii=False)[:-2].rstrip()
        + ',\n "quartz_refused": '
        + one_to_a_line(refused)
        + ',\n "quartz_fired": '
        + one_to_a_line(fired)
        + "\n}\n"
    )
    json.loads(text)
    args.out.write_text(text, encoding="utf-8")
    print(
        f"{args.out}: {len(fired)} calendars ({head['instants']} instants), {len(refused)} refused, "
        f"answered by {head['jdk']}; {len(text) // 1024} KB"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
