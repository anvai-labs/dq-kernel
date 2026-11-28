# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

import json
import logging
import time
import warnings
from abc import ABC, abstractmethod
from dataclasses import dataclass
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Dict, List, Optional
from pyhocon import ConfigTree

from dq.exceptions import ConfigurationError, ValidationError
from dq.engine.checkspec import build_result
from dq.rows import RowsRequest, rows_requested
from dq.utils import keys

if TYPE_CHECKING:  # light-core: the engine contract imports with no extras installed
    from pyspark.sql import DataFrame

#: How an engine can report per-rule severity.
CRITICALITY_LEVELS = ("native", "derived", "absent")

#: Boolean capability flags.
FLAG_CAPABILITIES = ("row_filter", "failed_rows", "persistence", "row_outcomes")

#: Every key a capability manifest may carry.
CAPABILITY_KEYS = ("criticality",) + FLAG_CAPABILITIES


@dataclass(frozen=True)
class RowSplit:
    """A frame's rows sorted, for a rule that asks for them (SPEC-021).

    Attributes:
        tagged: The frame with the engine's own failure columns on it.
        valid: The rows that passed: the input's columns, and nothing else.
        quarantined: The rows that did not: the input's columns and the
            engine's, so each names the checks it failed.
        input_rows: How many rows the frame held.
        valid_rows: How many of them are valid.
        quarantined_rows: How many are quarantined. The three come from one
            aggregation, and the first is the sum of the other two.
    """

    tagged: Any
    valid: Any
    quarantined: Any
    input_rows: int
    valid_rows: int
    quarantined_rows: int

    def output(self, name: str) -> Any:
        """Return the frame of the output ``name`` asks for.

        Args:
            name: One of :data:`dq.rows.OUTPUTS`: ``quarantine``, ``tagged``
                or ``valid``.
        """
        return self.quarantined if name == "quarantine" else getattr(self, name)


def capability_problems(capabilities) -> list:
    """Return what is wrong with a capability manifest (empty when valid).

    One definition of a valid manifest, shared by the loader (which refuses
    an engine whose manifest is invalid) and the conformance suite.

    Args:
        capabilities: The engine's ``CAPABILITIES`` attribute.

    Returns:
        Messages naming the offending key and value.
    """
    if not isinstance(capabilities, Mapping):
        return [
            "CAPABILITIES must be a mapping with the keys "
            f"{CAPABILITY_KEYS}, got {type(capabilities).__name__}"
        ]
    problems = []
    for key in sorted(capabilities):
        if key not in CAPABILITY_KEYS:
            problems.append(f"unknown capability {key!r}")
    criticality = capabilities.get("criticality", None)
    if criticality not in CRITICALITY_LEVELS:
        problems.append(
            f"criticality must be one of {CRITICALITY_LEVELS}, got {criticality!r}"
        )
    for key in FLAG_CAPABILITIES:
        value = capabilities.get(key, None)
        if type(value) is not bool:
            problems.append(f"{key} must be a boolean, got {value!r}")
    return problems


def outcome_frames(spark, outcomes):
    """Return the ``(metrics, verifications)`` frames outcomes persist as.

    The metrics frame is ``(check, success)``; the verifications frame adds
    ``details`` as JSON text. The schema is stated, never inferred, and that
    is the point. Outcome dictionaries differ in the shape of their
    ``details`` from one check to the next, and ``spark.createDataFrame``
    given a list of such dictionaries infers a map of strings and writes
    every nested value as its ``str()`` -- no error, the structure gone.
    An engine's own outcomes and an imported source's (``dq.harvest``) are
    framed here alike, so they reach the same sinks in the same shape.

    Args:
        spark: The Spark session the frames belong to.
        outcomes: Legacy outcome dictionaries: ``check``, ``success`` and
            ``details``, as :func:`dq.engine.checkspec.build_result` and
            every harvester return them.

    Returns:
        ``(metrics, verifications)`` DataFrames.
    """
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    metrics_df = spark.createDataFrame(
        [(outcome["check"], outcome["success"]) for outcome in outcomes],
        StructType(
            [
                StructField("check", StringType()),
                StructField("success", BooleanType()),
            ]
        ),
    )
    verifications_df = spark.createDataFrame(
        [
            (
                outcome["check"],
                outcome["success"],
                json.dumps(outcome["details"], sort_keys=True),
            )
            for outcome in outcomes
        ],
        StructType(
            [
                StructField("check", StringType()),
                StructField("success", BooleanType()),
                StructField("details", StringType()),
            ]
        ),
    )
    return metrics_df, verifications_df


class DQEngine(ABC):
    """Contract for all data quality engines (ADR-012).

    Engines subclass this ABC and implement the ``_execute`` hook; the
    ``apply`` template method standardizes the run lifecycle so every
    engine gets the same log preamble, capability guard, prepare-once
    caching seam, and persistence path. Engines loaded dynamically by
    ``EngineLoader`` based on the engine name in the HOCON configuration.

    The ``dataframe`` argument is the engine-native frame object (a
    pyspark DataFrame for Spark engines, duck-typed at this boundary --
    the ABC itself does not import pyspark, so non-Spark engines may
    subclass it and receive their own frame type).
    """

    #: Capability manifest: what this engine natively supports. The
    #: template and consumers branch on capabilities, never on engine
    #: names, so new engines plug in by declaring what they can do. A
    #: manifest is checked by :func:`capability_problems` when the engine
    #: is loaded; see the "Writing an engine" guide.
    #: * ``criticality`` -- ``native`` (the engine has per-rule severity),
    #:   ``derived`` (the kernel derives it), or ``absent``. An engine that
    #:   is not ``absent`` reports a canonical ``details.criticality`` on
    #:   every result.
    #: * ``row_filter`` / ``failed_rows`` -- boolean support flags.
    #: * ``persistence`` -- whether the engine persists evidence to a
    #:   repository (``False`` engines refuse one).
    #: * ``row_outcomes`` -- whether the engine can tag rows with what they
    #:   failed and sort them into valid and quarantined (SPEC-021). An
    #:   engine that declares it implements :meth:`_row_outcomes`.
    CAPABILITIES = {
        "criticality": "absent",
        "row_filter": False,
        "failed_rows": False,
        "persistence": True,
        "row_outcomes": False,
    }

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        # A subclass states only what differs; the rest is inherited from
        # its parent, so a capability added here later reaches every engine.
        # Merging over the parent (not the defaults) keeps a second-level
        # subclass from silently resetting what its parent declared.
        declared = cls.__dict__.get("CAPABILITIES", {})
        if isinstance(declared, Mapping):
            parent = cls.__mro__[1].CAPABILITIES
            cls.CAPABILITIES = {**parent, **declared}
        # Fail at the definition, not at first use: a manifest nobody
        # validated would make every capability-based decision a guess.
        problems = capability_problems(cls.CAPABILITIES)
        if problems:
            raise ConfigurationError(
                f"{cls.__name__} declares an invalid CAPABILITIES manifest: "
                + "; ".join(problems)
            )
        if "apply" in cls.__dict__:
            warnings.warn(
                f"{cls.__name__} overrides DQEngine.apply; engines implement "
                "_prepare/_execute hooks instead. apply() overrides are "
                "deprecated since 0.3 and rejected by the engine contract "
                "test.",
                DeprecationWarning,
                stacklevel=2,
            )

    def __init__(self, config: ConfigTree, dqts: Optional[int] = None):
        self._config = config
        self._dqts = dqts

    def apply(self, dataframe, repository=None, data_sink=None) -> List[Dict[str, Any]]:
        """Template method: guard, log, prepare, execute, sort rows, persist.

        Args:
            dataframe: Engine-native frame to validate.
            repository: Optional ``OutcomeSink``; nothing is persisted
                when falsy.
            data_sink: Optional :class:`dq.data_sinks.DataFrameSink`, where
                a rule's ``rows`` block has its outputs written (SPEC-021).

        Returns:
            List of metric dictionaries with ``check``, ``success``,
            and ``details`` keys. A rule that asks for rows has one more:
            the evidence of its split.

        Raises:
            ConfigurationError: When the engine declares
                ``persistence=False`` and a repository is configured; or
                when the rule asks for rows this engine cannot tag, or that
                have nowhere to be written. Each is asked before the
                engine's own work, so before any data is read.
            ValidationError: When the split does not partition the input.
                Nothing is written then.
        """
        rows = self._rows_asked_for()
        if rows is not None and data_sink is None:
            raise ConfigurationError(
                f"{type(self).__name__} is asked for rows and was given no data "
                "sink to write them to: a run writes rows only where it has one"
            )
        if repository and not self.CAPABILITIES.get("persistence", True):
            raise ConfigurationError(
                f"{type(self).__name__} declares persistence=False; engine "
                "cannot persist evidence. Remove the repository "
                "configuration or pick a persistence-capable engine."
            )
        self._log_processing_start()
        prepared = self._prepare(dataframe)
        metrics = list(self._execute(dataframe, prepared))
        if rows is not None:
            metrics.append(self._rows_evidence(dataframe, prepared, rows, data_sink))
        self._persist_outcomes(repository, metrics, dataframe)
        return metrics

    def for_run(self, dqts: Optional[int]) -> "DQEngine":
        """Prepare this engine for another run, under another key.

        A run key is given to an engine when it is built, and it stamps its
        artifacts with it. A streaming callback keeps one engine for every
        batch of a stream (SPEC-022) and calls this before each, so that
        what the engine built once -- its vendor's context, its checks --
        serves them all, and each batch's artifacts are kept under its own
        key. What an engine holds for one frame it writes again on the
        next, in ``_execute``.

        Args:
            dqts: The coming run's key, in milliseconds.

        Returns:
            The engine itself.
        """
        self._dqts = dqts
        return self

    def _rows_asked_for(self) -> Optional[RowsRequest]:
        """Return what the rule asks of its rows, or ``None`` where it asks for nothing.

        Raises:
            ConfigurationError: The ``rows`` block is malformed, or the rule
                asks for rows and this engine does not tag them.
        """
        return rows_requested(
            self._config, self.CAPABILITIES, engine=type(self).__name__
        )

    def _rows_evidence(
        self, dataframe, prepared, rows: RowsRequest, data_sink
    ) -> Dict[str, Any]:
        """Sort the rows, write what was asked for, and return the evidence of it.

        The split is the engine's (:meth:`_row_outcomes`), the writing is
        the sink's, and what comes back here is counts and locations:
        never a row.
        """
        split = self._row_outcomes(dataframe, prepared)
        if split.input_rows != split.valid_rows + split.quarantined_rows:
            raise ValidationError(
                "the rows this rule sorted do not partition the frame: "
                f"{split.input_rows} rows in, {split.valid_rows} valid and "
                f"{split.quarantined_rows} quarantined. Nothing was written"
            )
        written = {
            name: data_sink.write(split.output(name), destination)
            for name, destination in rows.outputs
        }
        label = self._config.get(keys.DQ_RULE_NAME, None) or "rule"
        return build_result(
            f"{label}:rows",
            True,
            {
                "rows": {
                    "input": split.input_rows,
                    "valid": split.valid_rows,
                    "quarantined": split.quarantined_rows,
                    "quarantine_on": rows.quarantine_on,
                },
                "written": written,
            },
            criticality="error",
        )

    def _row_outcomes(self, dataframe, prepared) -> "RowSplit":
        """Return the frame's rows sorted, for an engine that tags rows.

        Called by :meth:`apply` right after :meth:`_execute`, on the same
        frame, and only for a rule that asks for rows: an engine that kept
        the frame it checked uses it here rather than checking again.

        Returns:
            The :class:`RowSplit`. Its counts come from one aggregation over
            the tagged frame, so they agree with each other; no row is
            brought back for them.

        Raises:
            ConfigurationError: Always, here: an engine that declares
                ``row_outcomes`` implements this hook.
        """
        raise ConfigurationError(
            f"{type(self).__name__} declares row_outcomes and does not implement "
            "_row_outcomes: it cannot sort the rows this rule asks for"
        )

    def _log_processing_start(self) -> None:
        """Log the rule/engine preamble shared by engine ``apply`` methods."""
        rule_name = self._config.get(keys.DQ_RULE_NAME, "Unknown")
        engine_name = self._config.get(keys.DQ_ENGINE_NAME, "Unknown")
        # Log under the concrete engine's module channel so per-engine
        # log routing keeps working after this shared-helper extraction.
        logging.getLogger(type(self).__module__).info(
            "Processing %s with %s Engine", rule_name, engine_name
        )

    def _prepare(self, dataframe) -> Any:
        """Optional one-time vendor plumbing before the first execution.

        Engines may cache construction on ``self`` (lazy vendor imports,
        suite/definition building) -- the framework reuses engine
        instances across apply calls, so once-per-instance caching is the
        convention. The returned object is passed to ``_execute``.

        Args:
            dataframe: The engine-native frame for this run.

        Returns:
            Anything ``_execute`` needs; ``None`` by default.
        """
        return None

    @abstractmethod
    def _execute(self, dataframe, prepared) -> List[Dict[str, Any]]:
        """Run the engine's checks against the frame.

        Args:
            dataframe: The engine-native frame for this run.
            prepared: Whatever ``_prepare`` returned.

        Returns:
            Metric dicts built with :func:`dq.engine.checkspec.build_result`.
        """

    def _persist_outcomes(self, repository, metrics, dataframe) -> None:
        """Persist engine evidence under the run key.

        Default path: the standard (check, success, details-JSON) artifact
        frames via :meth:`_artifact_frames`. Engines with non-standard
        artifact shapes (raw vendor frames, native verification columns)
        override this method to keep their own -- artifact table schemas
        are downstream-consumed and are never silently reshaped.

        Args:
            repository: Optional ``OutcomeSink`` (falsy skips persistence).
            metrics: The metric dicts ``_execute`` returned.
            dataframe: The engine-native frame for this run.
        """
        if not repository:
            return
        metrics_df, verifications_df = self._artifact_frames(metrics, dataframe)
        self._persist(repository, metrics_df, verifications_df)

    def _persist(self, repository, successMetrics, checkVerifications) -> None:
        """Persist metrics and verification DataFrames under one result key.

        Args:
            repository: Optional ``OutcomeSink``; nothing is persisted when falsy.
            successMetrics: Metrics DataFrame to save under ``DQ_REPOSITORY_METRICS``.
            checkVerifications: Verification DataFrame to save under
                ``DQ_REPOSITORY_VERIFICATIONS``.
        """
        if repository:
            # One run key per run: the framework stamps every engine with the
            # run timestamp (dqts), so artifacts land under the same key as
            # run_scope(...) and the ts on each metric dict. Engines built
            # directly without a timestamp fall back to epoch millis.
            current_milli_time = (
                self._dqts if self._dqts is not None else int(time.time() * 1000)
            )
            repository.save(
                successMetrics,
                keys.DQ_REPOSITORY_METRICS,
                current_milli_time,
            )
            repository.save(
                checkVerifications,
                keys.DQ_REPOSITORY_VERIFICATIONS,
                current_milli_time,
            )

    @staticmethod
    def _artifact_frames(metrics, dataframe):
        """Build the run's metrics and verifications artifact DataFrames.

        The standard (check, success) and (check, success, details-JSON)
        pair of frames; see :func:`outcome_frames`.
        """
        return outcome_frames(dataframe.sparkSession, metrics)
