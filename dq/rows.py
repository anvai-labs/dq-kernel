# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""A rule's ``rows`` block: which row outputs a rule produces, and where they go (SPEC-021).

A run reports which checks failed and how many rows they failed. A rule with
a ``rows`` block also routes those rows: the frame with the engine's own
failure columns on it (``tagged``), the rows that passed (``valid``), and
the rows that did not (``quarantine``), each written where the block says.

This module reads the block and judges it, and imports nothing beyond the
standard library and the kernel's identifier validators: ``dq-validate``
reports a malformed block before any engine is loaded, and the engine's
template and the loader refuse a block the engine cannot honour before any
data is read. The frames themselves are the engine's and the data sink's
(:mod:`dq.data_sinks`); nothing here sees one.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, List, Optional, Tuple

from dq.exceptions import ConfigurationError
from dq.identifiers import ColumnName, IdentifierError, TableName

#: The key a rule's block is read from.
ROWS_BLOCK = "rows"

#: What a row is quarantined by: the gate policy's words (ADR-013). ``error``
#: quarantines a row that failed an error-level check; ``any`` quarantines a
#: row that failed a warning too.
QUARANTINE_ON = ("error", "any")

#: The outputs a rule can ask for, in the order they are written. ``valid``
#: is written last, after everything else was: where it is, the rest is. A
#: pipeline reads the valid rows next, and never finds them without the
#: quarantine they were sorted from.
OUTPUTS = ("quarantine", "tagged", "valid")

#: What a destination's ``format`` may name.
FORMATS = ("parquet", "csv", "json", "orc", "avro", "delta")

#: What a destination's ``mode`` may name.
MODES = ("append", "overwrite", "error")

#: What a destination takes.
DESTINATION_KEYS = frozenset(
    {"path", "table", "format", "mode", "partition_by", "options"}
)

#: A path is absolute, or a URI with a scheme.
_A_PATH = re.compile(r"^(/|[a-zA-Z][a-zA-Z0-9+.-]*://)")


@dataclass(frozen=True)
class Destination:
    """Where one output is written.

    Attributes:
        path: A location on a file system or object store, or ``None``.
        table: A validated table name, or ``None``. Exactly one of the two.
        format: The writer's format; ``parquet`` for a path unless given,
            and the table's own where ``None``.
        mode: ``append``, ``overwrite`` or ``error``.
        partition_by: Columns to partition by.
        options: The writer's own options.
    """

    path: Optional[str]
    table: Optional[str]
    format: Optional[str]
    mode: str
    partition_by: Tuple[str, ...]
    options: Tuple[Tuple[str, str], ...] = ()

    @property
    def where(self) -> str:
        """The location as the writer is given it."""
        return self.path if self.path is not None else self.table


@dataclass(frozen=True)
class RowsRequest:
    """What a rule asks of its rows.

    Attributes:
        quarantine_on: ``error`` or ``any``.
        outputs: ``(name, destination)`` for each output asked for, in
            :data:`OUTPUTS`'s order.
    """

    quarantine_on: str
    outputs: Tuple[Tuple[str, Destination], ...]

    def destination(self, name: str) -> Optional[Destination]:
        """Return where the output ``name`` is written, or ``None`` if it is not asked for."""
        for asked, destination in self.outputs:
            if asked == name:
                return destination
        return None


def _spelled(names) -> str:
    return ", ".join(repr(name) for name in names)


def _is_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _destination_problems(spec: Any, where: str) -> List[str]:
    """Return what is wrong with one destination; empty where it is well formed."""
    if not isinstance(spec, Mapping):
        return [where + "must be a mapping naming a `path` or a `table`"]
    problems = []
    unknown = sorted(set(spec) - DESTINATION_KEYS)
    if unknown:
        problems.append(
            where
            + f"takes no {_spelled(unknown)}: it takes {_spelled(sorted(DESTINATION_KEYS))}"
        )
    path, table = spec.get("path", None), spec.get("table", None)
    if path is None and table is None:
        problems.append(
            where + "names neither `path` nor `table`: one destination is needed"
        )
    elif path is not None and table is not None:
        problems.append(
            where + "names both `path` and `table`: one destination, not two"
        )
    if path is not None:
        if not _is_text(path):
            problems.append(where + "'path' must be a non-empty string")
        elif not _A_PATH.match(path.strip()):
            problems.append(
                where
                + f"'path' {path!r} is neither absolute nor a URI: give /a/path or scheme://..."
            )
    if table is not None:
        try:
            TableName.parse(table, label="table name")
        except IdentifierError as error:
            problems.append(where + str(error))
    if "format" in spec and spec["format"] not in FORMATS:
        problems.append(
            where
            + f"'format' must be one of {_spelled(FORMATS)}, not {spec['format']!r}"
        )
    if "mode" in spec and spec["mode"] not in MODES:
        problems.append(
            where + f"'mode' must be one of {_spelled(MODES)}, not {spec['mode']!r}"
        )
    if "partition_by" in spec:
        columns = spec["partition_by"]
        if isinstance(columns, (str, bytes)) or not isinstance(columns, (list, tuple)):
            problems.append(where + "'partition_by' must be a list of column names")
        else:
            for column in columns:
                try:
                    ColumnName.parse(column, label="partition column")
                except IdentifierError as error:
                    problems.append(where + str(error))
    if "options" in spec:
        options = spec["options"]
        if not isinstance(options, Mapping) or not all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in options.items()
        ):
            problems.append(where + "'options' must be a mapping of text to text")
    return problems


def rows_problems(definition: Mapping, where: str = "") -> List[str]:
    """Return what is wrong with a rule's ``rows`` block; empty where there is nothing.

    A rule without one has nothing wrong.

    Args:
        definition: The rule's own mapping.
        where: What is being read, for the message.
    """
    block = (
        definition.get(ROWS_BLOCK, None) if isinstance(definition, Mapping) else None
    )
    if block is None:
        return []
    if not isinstance(block, Mapping):
        return [
            where
            + f"'rows' must be a mapping naming at least one of {_spelled(OUTPUTS)}"
        ]
    problems = []
    unknown = sorted(set(block) - {"quarantine_on"} - set(OUTPUTS))
    if unknown:
        problems.append(
            where
            + f"'rows' takes no {_spelled(unknown)}: it takes 'quarantine_on' and the outputs "
            + _spelled(OUTPUTS)
        )
    on = block.get("quarantine_on", None)
    if on is not None and on not in QUARANTINE_ON:
        problems.append(
            where
            + f"'quarantine_on' must be one of {_spelled(QUARANTINE_ON)}, not {on!r}"
        )
    if not any(block.get(name, None) is not None for name in OUTPUTS):
        problems.append(
            where + f"'rows' names no output: give at least one of {_spelled(OUTPUTS)}"
        )
    for name in OUTPUTS:
        if block.get(name, None) is not None:
            problems.extend(
                _destination_problems(block[name], f"{where}'rows.{name}' ")
            )
    return problems


def _read_destination(spec: Mapping) -> Destination:
    """Return the destination a well-formed ``spec`` names."""
    path = spec.get("path", None)
    table = spec.get("table", None)
    columns = spec.get("partition_by", None) or []
    options = spec.get("options", None) or {}
    given = spec.get("format", None)
    return Destination(
        path=path.strip() if path is not None else None,
        table=(
            str(TableName.parse(table, label="table name"))
            if table is not None
            else None
        ),
        format=given or ("parquet" if path is not None else None),
        mode=spec.get("mode", None) or MODES[0],
        partition_by=tuple(
            str(ColumnName.parse(column, label="partition column"))
            for column in columns
        ),
        options=tuple(sorted((key, value) for key, value in options.items())),
    )


def read_rows(definition: Mapping) -> RowsRequest:
    """Return what a rule's ``rows`` block asks for.

    Args:
        definition: The rule's own mapping, whose block is well formed (see
            :func:`rows_problems`).

    Raises:
        ConfigurationError: The first problem in the block.
    """
    problems = rows_problems(definition)
    if problems:
        raise ConfigurationError(problems[0])
    block = definition.get(ROWS_BLOCK, None)
    return RowsRequest(
        quarantine_on=block.get("quarantine_on", None) or QUARANTINE_ON[0],
        outputs=tuple(
            (name, _read_destination(block[name]))
            for name in OUTPUTS
            if block.get(name, None) is not None
        ),
    )


def rows_requested(
    definition: Mapping, capabilities: Mapping, *, engine: str
) -> Optional[RowsRequest]:
    """Return the rule's rows request, or ``None`` where it makes none.

    Asks first whether the engine can honour it: a block is read for what it
    says only where the engine declares ``row_outcomes``.

    Args:
        definition: The rule's own mapping.
        capabilities: The engine's capability manifest.
        engine: The engine's name, for the message.

    Raises:
        ConfigurationError: The block is malformed; or the rule asks for rows
            and the engine does not tag rows. Then nothing has been read:
            the loader asks before the engine is built, and the engine's own
            template asks before its checks.
    """
    if not isinstance(definition, Mapping) or definition.get(ROWS_BLOCK, None) is None:
        return None
    if not capabilities.get("row_outcomes", False):
        raise ConfigurationError(
            f"{engine} does not tag rows: it declares no 'row_outcomes' capability, "
            "and cannot produce the rows this rule asks for. Remove the rule's "
            "'rows' block, or use an engine that declares it -- dq-engines "
            "lists which engines do"
        )
    return read_rows(definition)


__all__ = [
    "FORMATS",
    "MODES",
    "OUTPUTS",
    "QUARANTINE_ON",
    "ROWS_BLOCK",
    "Destination",
    "RowsRequest",
    "read_rows",
    "rows_problems",
    "rows_requested",
]
