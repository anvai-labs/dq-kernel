# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The streaming runner: a rule pack for every micro-batch (SPEC-022, ADR-014).

A streaming job needs what a batch job has, once per micro-batch. The
callback :func:`per_batch` returns is handed to ``foreachBatch``; for each
batch that carries rows it runs the one run core, so a batch is judged,
evidenced, gated and announced exactly as a batch run is, and nothing of
the batch path is written twice here.

What the callback builds once, when it is made, it keeps for the stream:
the engines (each restamped with a batch's run key before it, through
:meth:`dq.engine.dq_engine.DQEngine.for_run`), the sink, the observer and
the notifier, and the pack's policies -- which read the runs before them,
so a stream's batches are history to each other. What it builds per batch,
it lets go when the batch is done.

The JVM calls the callback back on a thread of its own, through the
session's callback server at the port it was told of. When the callback is
made, the JVM is told where Python listens, whoever started that server
(:mod:`dq.spark_callbacks`): pydeequ starts one for every assertion, and
never tells.

This module imports no DataFrame library. The frame a batch brings is the
stream's own, and all the callback asks of it is whether it holds a row.

    from dq.streaming import per_batch

    callback = per_batch(
        load_config("rules.conf"),
        job_id=spark.sparkContext.applicationId,
        stream="orders-landing",
        on_failure="raise",
    )
    (spark.readStream.format("parquet").schema(ORDERS).load("/landing/orders")
        .writeStream.option("checkpointLocation", "/checkpoints/orders-landing")
        .trigger(processingTime="1 minute")
        .foreachBatch(callback)
        .start())
"""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, List, Optional, Tuple

from dq.config import parse_rule_pack
from dq.data_sinks import DataFrameSink, SparkDataFrameSink
from dq.engine.engine_loader import EngineLoader
from dq.exceptions import ConfigurationError, ValidationError
from dq.notifier import GateNotifier, notifier_from_config
from dq.observability import RunObserver, observer_from_config
from dq.run import run_rules
from dq.sinks import OutcomeSink, sink_from_config
from dq.spark_callbacks import ensure_the_jvm_can_call_python

logger = logging.getLogger(__name__)

#: What a callback does with a batch whose gate failed: say so and go on,
#: or raise -- after the batch's evidence is committed -- which stops the
#: stream.
ON_FAILURE = ("log", "raise")

#: Where a run's record says which stream and which batch it is.
STREAMING = "streaming"

#: How a run key is read: a count of milliseconds since the epoch.
_MILLIS = 1_000_000


def has_rows(frame) -> bool:
    """Return whether ``frame`` holds a row, without a DataFrame library.

    A Spark frame is asked through its RDD, which stops at the first row;
    a table through its length.

    Args:
        frame: The frame a batch brought.
    """
    rdd = getattr(frame, "rdd", None)
    if rdd is not None:
        return not rdd.isEmpty()
    return len(frame) > 0


def through_the_registry(rule, run_key: int):
    """Load an engine for one rule as a batch run does (``dq.dq_framework``)."""
    return EngineLoader().load_engine(rule.engine, rule.definition, run_key)


def _text(value: Any, what: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(
            f"a streaming callback needs {what}, as non-empty text"
        )
    return value.strip()


def per_batch(
    config: Any,
    *,
    job_id: str,
    stream: str,
    on_failure: str = ON_FAILURE[0],
    skip_empty: bool = True,
    sink: Optional[OutcomeSink] = None,
    notifier: Optional[GateNotifier] = None,
    observer: Optional[RunObserver] = None,
    data_sink: Optional[DataFrameSink] = None,
    load_engine: Callable[..., Any] = through_the_registry,
) -> Callable[[Any, int], None]:
    """Return the callback a streaming query hands to ``foreachBatch``.

    Everything the callback needs of the pack is judged here, when it is
    made: a rule pack that cannot run on a batch is refused before the
    query starts, not at its first batch. And the JVM is told where Python
    listens, whoever started the session's callback server: it calls the
    callback back on a thread of its own.

    Args:
        config: The rule pack: a ``ConfigTree`` or a mapping, as
            :func:`dq.config.parse_rule_pack` reads one. Each rule's
            dataframes name the batch's frame, whatever they are called.
        job_id: What identifies the job, on every outcome: a Spark
            application id.
        stream: The stream's name. Each run's record carries it with the
            batch's number.
        on_failure: What a batch whose gate failed does: ``log`` (the
            default) says so, with the checks that block, and the stream
            goes on; ``raise`` raises after the batch's evidence is
            committed, which stops the stream.
        skip_empty: A batch with no rows is not judged (the default).
        sink: Where each batch's evidence is kept, in place of the
            configured repository (``dqframework.repository``).
        notifier: Told of each batch's gate event, in place of the
            configured ones (``dqframework.notifiers``); one instance
            serves every batch.
        observer: Told what each batch's run did, in place of the
            configured ones (``dqframework.observers``).
        data_sink: Where a rule that asks for rows has them written
            (SPEC-021), in place of a Spark one where the pack asks.
        load_engine: ``(rule, run_key) -> engine``, in place of the
            loader; called once per rule, here.

    Returns:
        The callback: ``callback(batch, batch_id) -> None``.

    Raises:
        ConfigurationError: For a malformed pack, a gate policy or a policy
            that cannot be had, a ``stream`` or ``job_id`` that is not
            text, an unknown ``on_failure``, or an engine that cannot be
            loaded. Or for a batch's result that would go nowhere: no sink
            and nobody told of it, since a stream has no caller to return
            outcomes to.
    """
    stream = _text(stream, "the stream's name")
    job_id = _text(job_id, "a job id")
    if on_failure not in ON_FAILURE:
        raise ConfigurationError(
            f"on_failure must be one of {ON_FAILURE}, not {on_failure!r}"
        )
    pack = parse_rule_pack(config)
    policy = pack.gate_policy
    if sink is None:
        sink = sink_from_config(pack.repository)
    # A policy reads the runs before it: one named where the repository
    # keeps no history is refused here, for the whole stream.
    policies, history = pack.judged_by(sink)
    if (
        sink is None
        and notifier is None
        and not pack.notifiers
        and observer is None
        and not pack.observers
    ):
        # A batch run returns its outcomes to whoever called it. A stream
        # has no one to return them to: unless they are kept, or someone
        # is told of them, a batch would be judged and forgotten.
        raise ConfigurationError(
            "a stream has no caller to return a batch's outcomes to: keep "
            "them with `dqframework.repository` or a sink, or be told of them "
            "with `dqframework.observers`, `dqframework.notifiers` or the "
            "callback's `observer` or `notifier`"
        )
    if notifier is None:
        notifier = notifier_from_config(pack.notifiers)
    if observer is None:
        observer = observer_from_config(pack.observers)
    engines: Tuple[Any, ...] = tuple(
        load_engine(rule, time.time_ns() // _MILLIS) for rule in pack.rules
    )
    rows_sink = (
        data_sink
        if data_sink is not None
        else (SparkDataFrameSink() if pack.asked_for_rows else None)
    )
    dataset_name = pack.dataset or getattr(sink, "dataset", None) or stream
    last_key: List[Optional[int]] = [None]

    def next_key() -> int:
        """Return this batch's run key: its time, and never an earlier batch's."""
        now = time.time_ns() // _MILLIS
        last_key[0] = (
            now if last_key[0] is None or last_key[0] < now else last_key[0] + 1
        )
        return last_key[0]

    def callback(batch, batch_id: int) -> None:
        """Judge one micro-batch; keep nothing of it (SPEC-022)."""
        if skip_empty and not has_rows(batch):
            return
        run_key = next_key()
        for engine in engines:
            restamp = getattr(engine, "for_run", None)
            if restamp is not None:
                restamp(run_key)
        result = run_rules(
            pack.rules,
            load_engine=lambda rule, key: engines[rule.index],
            dataset=lambda name: batch,
            run_key=run_key,
            job_id=job_id,
            dataset_name=dataset_name,
            policy=policy,
            observer=observer,
            notifier_factory=lambda: notifier,
            sink=sink,
            data_sink=rows_sink,
            policies=policies,
            history=history,
            identity={STREAMING: {"stream": stream, "batch_id": int(batch_id)}},
        )
        decision = result.decision
        if not decision.passed:
            # The gate's own words: what stops the pipeline under this
            # policy, and what failed and is reported without stopping it.
            said = (
                f"stream {stream!r}, batch {batch_id}, run {run_key}: the gate "
                f"failed under {decision.policy}; blocking: "
                f"{', '.join(decision.blocking) or 'none'}; advisory: "
                f"{', '.join(decision.advisory) or 'none'}"
            )
            if on_failure == "raise":
                # The run has committed what it kept: raising now stops
                # the stream after the batch's evidence, not before.
                raise ValidationError(said)
            logger.error(said)

    # The JVM calls the callback back on a thread of its own, through the
    # session's callback server at the port it was told of. Whoever started
    # that server -- pydeequ starts one for every assertion, and never
    # tells the JVM -- the JVM is told now, before the query can start.
    ensure_the_jvm_can_call_python()

    return callback


__all__ = ["ON_FAILURE", "STREAMING", "has_rows", "per_batch", "through_the_registry"]
