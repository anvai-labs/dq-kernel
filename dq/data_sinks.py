# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The data plane: where rows go (SPEC-021, ADR-015).

A run has two kinds of output. Evidence -- what a check answered -- is
persisted through an :class:`dq.sinks.OutcomeSink`, append-only and keyed.
Rows are data: the rows a check rejected, the rows that passed, the frame
with the engine's failure columns on it. They go through this port instead.
One persists evidence and the other writes data; neither implements the
other, and an evidence sink is never asked for a row (ADR-015).

This module imports no DataFrame library. The Spark implementation uses the
frame's own writer, so it is imported with nothing installed.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from dq.rows import Destination


class DataFrameSink(ABC):
    """Port for writing a frame of rows where a rule's ``rows`` block says."""

    @abstractmethod
    def write(self, frame, destination: Destination) -> str:
        """Write ``frame`` where ``destination`` says.

        Args:
            frame: A frame in the engine's own library.
            destination: Where it goes, as :mod:`dq.rows` read it.

        Returns:
            The location as the writer was given it: the path, or the
            table's name. It is what the run's evidence carries.

        Raises:
            Whatever the writer raises. A failure to write is a failure of
            the run, and is never dropped.
        """


class SparkDataFrameSink(DataFrameSink):
    """Writes a Spark DataFrame to a path or a table with the frame's own writer."""

    def write(self, frame, destination: Destination) -> str:
        """See :meth:`DataFrameSink.write`."""
        writer = frame.write.mode(destination.mode)
        if destination.format is not None:
            writer = writer.format(destination.format)
        for key, value in destination.options:
            writer = writer.option(key, value)
        if destination.partition_by:
            writer = writer.partitionBy(*destination.partition_by)
        if destination.path is not None:
            writer.save(destination.path)
            return destination.path
        writer.saveAsTable(destination.table)
        return destination.table


__all__ = ["DataFrameSink", "SparkDataFrameSink"]
