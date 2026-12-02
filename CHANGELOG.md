# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Quartz cron expressions, evaluated in a time zone** (`dq.schedule`,
  SPEC-026). `dq.schedule.Quartz("0 15 10 ? * MON-FRI").fires(since, until,
  "America/New_York")` answers the instants a Quartz expression fires in a
  window, in UTC; a reading Quartz refuses raises `NotQuartz`. It is a port
  of Quartz Scheduler 2.3.2's own expression class, needs no package beyond
  the standard library, and is held to Quartz itself: 398 calendars and 29
  refusals, with the engine's answers kept as the fixture. The first piece
  of the Databricks job-timeliness rebuild (SPEC-026).
- **`DatabricksCheck.timeliness`: whether a scheduled job ran when its
  schedule asked** (SPEC-026). Pass the job names, the creator, and a
  window; it reads each job's schedule and its scheduled runs and returns
  a report. `report.outcomes()` is one outcome per job judged -- in the
  contract every outcome keeps, with `origin.system = "databricks"` and
  the schedule as the reference -- for the report, the sinks and the gate.
  `report.not_judged` names each job the window says nothing of, and why:
  a paused schedule, one with a condition, no fire in the window, a
  window too wide for its schedule, a job with no schedule. Judged in the
  job's own time zone on Quartz, by `dq.schedule`; a run has fifteen
  minutes of grace unless given, and a fire is judged once its grace has
  passed -- a window that ended a grace ago is judged whole, and one that
  ends now says how many fires it has left (`observed.pending`). Needs no
  Spark.
- **The lock is resolved again once a month** (SPEC-009). The `Lock refresh`
  workflow resolves `poetry.lock` on the first of each month and opens one
  pull request with what moved, for the lanes to judge: Dependabot asks for a
  direct dependency when a newer release fits its constraint, and nothing had
  asked for the rest of the lock. It holds no credential -- the pull request's
  checks wait for an approval from someone with write access -- and it merges
  nothing. It is scheduled a second time, on the third: GitHub delays a
  scheduled run under load and can drop one, and the first of December 2026
  never came. A scheduled run asks first whether a run of the workflow has
  already succeeded on its branch since the first of the month, and does
  nothing if one has -- so the second chance opens no second pull request. A
  run started by hand does not ask.
  The pull request's table also lists, for each package that moved, what
  changed in its own requirements -- which Pythons it asks for, what it
  depends on, or what one of its extras brings.

### Changed

- **`DatabricksCheck.check_scheduled_jobs_timeliness` is deprecated and
  counts differently** (SPEC-026). It still writes its three names of
  rows to the domain's metrics table, now on Quartz in each job's own
  time zone: a paused schedule or one with a condition is not judged, a
  run keeps the fire it follows (not one it leads), and a fire is judged
  once fifteen minutes have passed since it -- a window that ended a
  grace ago is judged whole, and one that ends now is judged to a grace
  before its end, with the fires after that logged. It used to count the
  expected runs in the machine's clock, by an approximation of Quartz
  last released in 2019, and to expect a hundred runs at most. Use
  `DatabricksCheck.timeliness`, which returns outcomes.

### Removed

- **`cron-schedule-triggers` and `pytz`** (SPEC-026). A Quartz expression
  is evaluated by `dq.schedule`, in the kernel, with no package beyond
  the standard library. The `cron` extra stays, empty, so that
  `dq-kernel[cron]` still installs; the `databricks` extra no longer
  brings the old engine or its time-zone database of 2019.

### Fixed

- **A CI lane's JARs are held to a digest and come from more than one host**
  (SPEC-009). Maven Central now answers 429 to a shared egress path that has
  crossed a consumption limit, for longer than the download step retried: one
  lane of PR #91's run was refused eight times in two minutes while the other
  lane was being served. After its retries, a host that has not given the JAR
  is not asked again -- the same path is asked of Google's mirror of Maven
  Central -- and a 404 is final only from every host. A transfer cut short
  counts as not given: curl reports it with the 200 it was answered, and does
  not retry it. And each JAR is now pinned by one sha256, which nothing had
  checked before. Both lanes take the same step.
- **A false 404 no longer fails a lane before a test runs, and one lane's
  failure no longer cancels the other's** (SPEC-009). In one lane of a run
  Maven Central answered 404 for the Deequ JAR while the other lane was being
  given it (run 46682999647); the step had taken a 404 from its first host as
  final, and never asked the mirror. A 404 is now final only when every host
  gives it, and is not retried at a host that gives it. And the public
  lane's matrix no longer fails fast, as the owner lane's did not: twice a
  lane's red cancelled the other lane while it was being served or running
  its tests. `build` still waits for every lane, and fails on any.
- **The link check's own tests run in CI.** Two tests that run the real
  `lychee` against a remote on a bad half hour had been skipped in every CI
  run: the checker was downloaded by the job that checks the links, and
  never by the job that runs the tests. Each test lane now fetches it before
  its tests -- the same download, held to the same digest -- and tells pytest
  where it is.
- **A test that says nothing was logged hears only the kernel's loggers.**
  In one CI run (46686515620) a test that had turned the root logger up to
  INFO counted nine of py4j's reports as its own -- the JVM saying it had
  garbage-collected Python objects -- and failed. It turns up the kernel's
  logger now and keeps only its records; and a new contract in
  `dq/tests/test_test_isolation.py` keeps every test that counts records
  from turning up the root logger (SPEC-009).
- **The test step's limit follows the suite.** It was ten minutes, written
  when the suite took four; a lane took 7.1 minutes on 2026-11-29. The limit
  is the guard against a hang, so it moved rather than the suite: twenty
  minutes for the step, thirty for the job.
- **A change to the lock can no longer quietly lower a package** (SPEC-009).
  Three of Dependabot's pull requests were green in every lane while each
  dropped the lock's SQLAlchemy 2.1.9 for Python 3.13 and handed it 2.0.58:
  `poetry check --lock` compares the content hash alone, and a lane tests
  whatever lock it is given. On a pull request the public lane's lint job now
  reads the lock against the branch's (`scripts/check_lock.py`), Python by
  Python: for each Python the project supports, a package may not be locked
  at a lower version, nor lost while something requires it, unless the change
  asked for it.

## [0.4.0] - 2026-11-29

_0.3.0 was prepared on `main` on 2026-11-24 and never tagged or published. What it lists is in this release._

### Added

- **Release signing and verification** (SPEC-003). A release is made by one
  pipeline that publishes nothing it has not verified. Its tools are pinned
  by hash (`requirements/release.in`); the wheel is built by the
  `poetry-core` CI builds with, and must be reproducible; the SBOM describes
  the release's own dependencies as locked; GitHub attests the wheel, the
  sdist and the SBOM; and Sigstore signs each of the three under the
  workflow's own identity. `scripts/check_release.py` verifies all of it
  before publishing, again in the job that publishes, on what PyPI serves,
  and on the release's assets downloaded again -- and proves its own teeth
  on every run, by requiring a copy of each file with one byte appended to
  be refused as a failed verification. The tag must be `v<version>` of the
  files. Each release's notes carry the commands that verify it, written by
  the code that runs them. The pipeline also runs when it changes and once a
  week, so that a release is never the first run since something under it
  moved. Measured before it was built: a file with no signature beside it is
  exit 2 from `sigstore`, its answer to any misused command line, which a
  test asking only for a non-zero status would take for a refusal; the SBOM
  tool lists the development tools as required components by default; and
  two builds of one commit give the same wheel and sdist
- **Streaming validation** (SPEC-022, ADR-014). A Structured Streaming job
  can run a rule pack on every micro-batch: `dq.streaming.per_batch` builds
  the callback `foreachBatch` takes, and for each batch that carries rows it
  runs the one run core, so a batch is judged, evidenced, gated and
  announced as a batch run is. A batch with no rows is not judged. Each
  batch's record names the stream and the batch's number; engines are built
  once and restamped per batch (`DQEngine.for_run`); nothing stays on the
  driver between batches. A failed gate is logged and the stream goes on,
  or raised after the batch's evidence is committed; a batch that could not
  be judged stops the stream. When the callback is made, the JVM is told
  where Python listens, whoever started the session's callback server:
  pydeequ starts one for every assertion and never tells the JVM, which
  refused a stream's callback. Measured before it was built: a file stream
  reads no sub-directory that is not shaped like a partition, and a rate
  source's first batch is empty. See `examples/streaming_validation.conf`
- **Row outcomes: tagging and quarantine** (SPEC-021, ADR-015). A rule with a
  `rows` block has the frame its engine checked sorted into valid and
  quarantined rows, and writes them where the block says, through a data
  sink that is not the evidence sink. The `row_outcomes` capability is
  declared by the DQX engine first; any other engine asked for rows refuses
  before any data is read, by the loader before the engine is built. A row
  is quarantined by the rule that blocks a pipeline (`quarantine_on`:
  `error`, or `any`); the counts come from one aggregation and nothing is
  written until they partition the frame; the evidence is one outcome with
  counts and locations. Measured before it was built: under Spark's ANSI
  mode a clean row does not compare as empty, and a plain split writes no
  valid rows at all. See `examples/dqx_row_outcomes.conf`
- **History and trend policies** (SPEC-020, ADR-007). One run cannot say whether
  the data is fresh, whether a count moved, or whether a check is failing for
  the first time; a policy answers from the runs before. A run now keeps a
  record where its repository can hold one -- its outcomes in the kernel's one
  shape whatever the engine, and the gate's decision, written inside the run's
  own transaction -- in the durable SQL sink and the in-memory sink. Four
  policies under `dqframework.policies`: `freshness`, `volume_change`,
  `new_failure` and `outlier`, with three detectors (`z_score`,
  `robust_z_score`, `rolling_range`). They are judged after the rules and before
  the gate, so what they return is ordinary evidence. A number is read from a
  named check and path, never assumed; what cannot be judged passes and says so
  in `details.skipped`; what cannot be read refuses the run, and `dq-validate`
  reports every problem of the configuration. See
  `examples/history_policies.conf`
- **Spec lifecycle and progress tracker** (SPEC-008):
  `docs/roadmap.adoc` is the one place that says what is planned, in
  flight, and done. Spec format v2 adds a `Milestone`, optional
  `Depends on` and `Gate` header fields, and a per-gate `Progress`
  checklist; a status of `Verified` requires every gate checked with an
  evidence citation. The tracker table is generated from the spec files
  by `scripts/roadmap.py` and held to them by a contract test, which also
  proves (by mutating a real spec) that it rejects each kind of drift
- Seventeen new specs, SPEC-008 through SPEC-024, across five milestones
  (CI gates, configuration, engine SDK, gate policy, SQLAlchemy sink,
  evidence importers, observability, Arrow and SQL compute, the pandera
  and Soda engines, profiling, history, row quarantine, streaming, and
  platform/distribution work), each with testable acceptance gates
- ADR-013 (gate policy and severity), ADR-014 (one run core, many
  runners) and ADR-015 (row outcomes and the data-plane sink) as proposals
  recording the decisions those specs depend on
- **Gate policy** (SPEC-012, ADR-013): `dqframework.gate.fail_on` decides
  which failed checks block a pipeline -- `any` (the default, which keeps
  today's behaviour), `error` (checks whose `criticality` is `warn` are
  reported but do not block) or `never`. `dq.gate.evaluate_gate` is the one
  place the decision is made, and `DQFramework.last_gate_decision` records
  it for each run
- Notifier adapters `slack` and `teams`, and a recording `memory` notifier
  (`InMemoryNotifier`); a `report` reference on `GateEvent`; and
  `DQFramework(..., notifier=..., report_reference=...)` for injecting a
  notifier and naming the run's report. An unknown gate policy now fails
  before any engine runs
- `examples/gate_policy.conf`, and a "Gate policy" section in the operator
  reference
- **Rule packs in YAML and JSON** (SPEC-010), alongside HOCON. The format
  follows the file extension (`.conf`/`.hocon`, `.yaml`/`.yml`, `.json`)
  for local files and for `s3://`, `abfss://` and `http(s)://` sources.
  The same rule pack loads to the same configuration and produces the same
  run outcomes in all three formats. YAML is loaded with `safe_load` only
- A published JSON Schema for the rule-pack envelope,
  `dq/schemas/rule-pack.schema.json`, shipped in the wheel (CI verifies it
  is there) for editor validation. Engine payloads stay open; each built-in
  engine's required payload key is declared in the registry
- A typed, validated `RulePack` snapshot (`dq.config`). The whole rule
  pack is checked before any engine runs, so a broken rule no longer costs
  the earlier rules' Spark work. Messages name the rule index and the key
- `dq-validate` validates every format, and in stages: syntax, the
  envelope against the schema, the shape of each rule, then each built-in
  engine's payload. It reports every problem of the first failing stage.
  Its `--format json` output gains `format` and `errors`
- `examples/basic_deequ_validation.yaml` and `.json` (twins of the HOCON
  example) and `examples/overlays/` (per-environment overlays)
- **Engine SDK** (SPEC-011): `dq.sdk.conformance` runs an engine through
  the engine contract -- manifest, template, outcome boundary, unique
  labels, canonical severity, determinism, attribution under reordering,
  persistence honesty, run key -- and reports each violation by the check
  that found it; every built-in engine passes. The reordering check takes a
  factory for the same engine with its checks in another order, and
  requires every check to keep its outcome under its own name: that is what
  finds an engine that reads a vendor's result positions as identities,
  which no other check can see. Without it the report says attribution was
  not checked. `dq.sdk.fixtures` is one semantic corpus for all compute
  adapters: 19 cases across counts/v1, groups/v1 and ranges/v1, each stating
  the metrics an adapter must compute and the decisions that follow. The
  decisions are checked against the kernel with no engine, and the metrics
  against Spark, with a Deequ cross-check on every counts/v1 rule where the
  two semantics coincide
- `dq-engines`: lists the engines this installation can resolve, built-in
  and entry-point, with each engine's capability manifest and how to
  install a missing optional dependency
- `scripts/new_engine.py NAME`: scaffolds an engine that passes the
  formatter, its own unit tests and the repository's guards as generated
- `docs/writing-an-engine.adoc`: the engine contract with a complete example
  that is executed as a test
- **Run observability** (SPEC-014): a run tells an observer five things --
  that it started, that each rule started and finished against each dataset
  and how long that took, that it finished, and what the gate decided --
  through `dq.observability.RunObserver`. Every notification is an immutable
  record, and an observer that raises is logged and swallowed, so observing a
  run can never change it. With nothing configured the run is logged under
  `dq.run_events`, one line per notification, naming the run and, where one
  applies, the rule and the engine; `DQ_LOG_FORMAT=json` writes each line as
  JSON. `dqframework.observers` is configured like `dqframework.notifiers`
  (`logging`, `memory`, `otel`), and `DQFramework(..., observer=...)` injects
  one. A rule or a run that raises is still announced as finished, with the
  error
- An `otel` extra, `pip install dq-kernel[otel]`: an `OpenTelemetryObserver`
  with one span per run and one per rule application, and one counter of
  outcomes by status and criticality. It depends on `opentelemetry-api` only;
  the application brings its own SDK, and until its providers are configured
  the observer records nothing
- `examples/observability.conf`, and "Observing a run" in the operator
  reference
- **Evidence importers** (SPEC-013): `dq.harvest` reads another tool's
  quality results as this framework's own evidence, and imports no vendor
  library to do it. Three sources: dbt's `run_results.json` (its data tests),
  a Great Expectations validation result, and a columnar file -- CSV, or a
  JSON array of records with `check`, `success`, an optional `criticality`
  and an optional `details` -- that any tool can write. Every imported
  outcome carries `details.origin`: the source system, the reference, the
  digest of the bytes that were parsed, and the run the source names. A
  source that cannot be imported -- a status the importer does not know, no
  check in it, a malformed record, two checks with one name -- is refused
  with a `HarvestError` naming the record and its position
- `dq-import SOURCE --dataset-id ID --dataset-sha256 SHA --report-json PATH`:
  reads a source once, applies the gate policy (`--fail-on`) and writes a
  `dq-report/v1` document. It exits 0, 1 or 2 as `dq-kernel` does
- `examples/import/`: a `run_results.json` as dbt-core 1.12.7 wrote it, a
  validation result as Great Expectations 1.24.1 wrote it, and the columnar
  format in CSV and JSON. The tests import all four
- "Importing evidence" in the operator reference: what each source becomes,
  the columnar format, and the refusals
- Property-based tests (Hypothesis) for the pure kernel: the sanitizer
  always produces strict JSON, gate decisions partition the failures, exact
  thresholds stay exact where doubles would not, labels stay unique
- **Durable SQL sink on SQLAlchemy Core** (SPEC-007, ADR-010):
  `dq.sqlalchemy_sink.SqlAlchemyOutcomeSink` takes an injected SQLAlchemy
  `Engine` or `Connection`. Statements are `text()` with named binds;
  schema, table and namespace names are validated by `dq.identifiers` and
  quoted only where the database's dialect requires it, so a mixed-case
  schema keeps its case. The DDL is compiled for the engine's own dialect
  (`JSONB` on PostgreSQL), and `ddl_statements()`, `verify_schema()`,
  `prune()` and `run_scope()` keep their meaning (ADR-006, SPEC-001, SPEC-006).
  A `Connection` the caller owns is never closed, and a run started inside
  the caller's transaction is a savepoint
- Optional extras `sqlalchemy` (`>=2.0,<2.2`) and `arrow` (`pyarrow`).
  The durable sink's tests run its statements on a real database;
  `dq/tests/test_sqlalchemy_sink_postgres.py` runs them against a real
  PostgreSQL when `DQ_TEST_POSTGRES_URL` names one
- `examples/durable_evidence.conf`, and a "Durable SQL sink" section in the
  operator reference
- **Arrow compute adapter** (SPEC-015, ADR-010, ADR-014):
  `dq.arrow_adapter` executes counts/v1, groups/v1 and ranges/v1 plans over
  Arrow tables and hands the values to the kernel's own evaluation, so a
  decision is made in one place whichever engine computed. It accepts a
  pyarrow table, a record batch, anything that exports Arrow's stream
  interface (Polars, DataFusion, pandas 2.2 and later), a DataFusion frame's
  `to_arrow_table()`, a pandas DataFrame, or a Spark DataFrame through its
  Arrow export, and imports no library but pyarrow. It computes what the
  Spark adapter computes: the same semantic corpus, and on real Spark the
  two agree on every metric, decision and refusal. A column is brought to a
  form Arrow can compute on before it is measured, each step lossless.
  Dictionary-encoded columns are decoded: undecoded, a float column's type
  says `dictionary` and a present count cannot tell that a NaN is in it.
  Polars' `string_view` strings become strings; half and single floats are
  widened to double, where adding `0.0` also makes a signed zero one value,
  as Spark counts it; `decimal32` and `decimal64` become `decimal128`. What
  Arrow cannot compute on -- a list or a struct -- is refused, naming the
  dataset, the column and the metric
- A portable rule chooses its compute. `adapter = "arrow"` runs its plan on
  the Arrow adapter, inside the Spark facade or with no Spark at all; the
  key is `spark` when absent, and any other value is refused before data is
  read
- **A Spark-free runner** (ADR-014): `dq.runner.run(rule_pack, {name: path},
  report=...)` and the `dq-run` command read datasets with pyarrow --
  Parquet, Arrow IPC, CSV and newline-delimited JSON by a file's extension,
  a directory as the dataset it holds -- and run portable rules on Arrow
  through the same run core as the Spark facade, gate policy, observers and
  notifiers included: `dq-run rules.conf --dataset orders=orders.parquet
  --report report.json`. No Spark session and no sink: the evidence is a
  `dq-report/v1` document with `runtime.spark` null. Everything a run over
  files cannot do is refused before a dataset is read and all at once: a
  rule that needs Spark, a portable rule that does not name the Arrow
  adapter, a configured sink, a dataset missing, unused, remote or
  unreadable
- The run core, `dq.run.run_rules`, extracted from `DQFramework.run()`: the
  rule loop, outcome normalization, the gate policy, notifiers and observers
  in one place for every runner. `DQFramework` keeps its signature and its
  outcomes
- `dq.compute_support`: what every compute adapter shares -- which metric
  kinds each semantic version defines, the exact-column and exact-fraction
  refusals, the order a plan's datasets and groupings are visited, and a
  plan's execution (validate, check the bindings, compute, evaluate) -- so
  adapters cannot drift apart in what they accept or in what they say. A new
  compute adapter is three callables and one entry in `ADAPTER_MODULES`
- `examples/arrow_rule.conf`, one rule per semantic version for `dq-run`,
  and a "Running over files, without Spark" section in the operator
  reference, whose Python is run by a test
- `polars` and `datafusion` as development dependencies, so the interchange
  tests run in CI instead of skipping
- **SQL compute adapter** (SPEC-016, ADR-011): `dq.sql_adapter` compiles a
  counts/v1, groups/v1 or ranges/v1 plan into one aggregate `SELECT` per
  dataset, has the database run it, and hands the row back to the kernel's
  own evaluation. The data does not move. A dataset is bound as a
  `SqlDataset`: a SQLAlchemy table whose columns declare their types, and
  the `Engine` or `Connection` that reaches it; `adapter = "sql"` on a
  portable rule names it. DuckDB is the certified lane: the corpus passes
  there, and the Spark and SQL adapters agree on every metric over the same
  rows. Every corpus statement is held as a PostgreSQL snapshot, and was run
  once by hand on a real PostgreSQL 14
- Everything checkable is refused before any query runs, naming the rule
  that asked: a column not there exactly; a dialect the adapter does not
  know; a type it cannot measure; a bound of a text, temporal, binary or
  UUID column; a float on a dialect that cannot keep NaN out; a parameter of
  a bound subquery with no value. The order matters because DuckDB has no
  savepoint and leaves a failed statement's transaction aborted
- Two DuckDB behaviours the adapter undoes: a decimal read through a typed
  expression comes back rounded to a double, so the statement is run as
  text; and PostgreSQL has no `min` or `max` of a boolean, so a boolean's
  bounds are taken of it cast to an integer there
- `engine_from_env` builds a bind from a URL the environment holds: a
  credential never enters a rule pack
- `duckdb` and `duckdb-engine` as development dependencies, so the lane runs
  in CI; and a "The SQL adapter" section in the compute-engines reference,
  whose Python is run by a test
- **pandera engine** (SPEC-017, ADR-012): `engine = "pandera"` validates a
  pandas or a Polars DataFrame against a schema in pandera's own serialized
  form. A rule's `schema` is the document `DataFrameSchema.to_json()` writes,
  so a schema already in use travels into a rule pack unchanged. Every check
  and every enforced column property gets one outcome, passing or failing,
  carrying pandera's reason and, where pandera counts them, how many rows
  failed; a check marked `raise_warning` is reported with
  `criticality: warn`. The engine imports no pandera until it is used. It is
  the first engine whose frame is not Spark's, so it declares no persistence
  and refuses a repository
- What pandera would silently ignore is refused. pandera drops a check or a
  key it does not recognise, after which the schema validates anything; the
  engine writes the schema back out and refuses every key of the input that
  pandera did not keep, naming where it was written. It also refuses what it
  cannot report on: `coerce`, `strict`, a check over the whole frame,
  `unique` over several columns
- A warning-level check is never reported as passed on pandera's word alone.
  Under lazy validation pandera says nothing about one that fails, so the
  engine makes every such check strict before it validates, and remembers
  which they were
- `pandera` (>=0.36,<0.37) as an optional dependency and an extra: the lock
  gains three packages and moves none. `examples/pandera_validation.conf`;
  a "pandera" section in the user guide, whose Python is run by a test; and
  a row for the engine in the compute-engines reference
- The validator takes a third kind of engine payload, a document: a mapping,
  or the text of one
- **Profiling and rule suggestion** (SPEC-019, ADR-007): start from the
  data instead of a blank rule pack. `dq-profile` summarizes a dataset --
  with the Arrow profiler by default, or with the Spark one
  (`--profiler spark`) -- and writes the summary as JSON: `dq-profile/v1`,
  one bounded entry per column, saying its
  type, how many values are null and how many are distinct, its least and
  greatest value where the type has an order, and its length bounds where
  it has a length. Its size depends on the column count alone. It makes the
  notebook-only `DeequConstraintsBuilder` unnecessary for the three
  suggestions below; that class stays
- The two profilers mean the same thing by every number, measured over the
  same rows: Spark and Arrow return equal profiles for integers, floats,
  decimals, text, booleans, dates, timestamps (zoned and not), binary and a
  nested column. The rules that make it so: a null is a SQL null, and a
  float that is not a number is a value, counted on its own and never a
  bound; a signed zero is one value; a timestamp with a zone is spelled in
  UTC, and one without as it stands; a decimal is spelled exactly, in plain
  notation to its own scale. A nested column, or one of a type the profile
  does not know, is typed and counted for nulls and nothing more: no column
  fails a profile. Where the two engines do not read one Parquet file alike
  -- a null type, an unsigned long, a duration -- each says what its own
  engine was handed
- A column is the column whatever its name is. The Spark profiler asks for
  it by its name in backticks: measured, Spark reads `col("s.t")` as the
  field `t` of a struct column `s` where the frame has one -- and profiles
  that field, without a word, beside a column actually called `s.t` -- and
  as nothing at all where the frame has not. The two profilers agree on a
  name with a dot, a backtick or a space in it. A dataset that names a
  column twice is refused by both, before anything is measured
- `dq-profile` refuses alike, on both engines, what cannot be read: a file
  Arrow cannot read, and data Spark itself cannot -- a corrupt Parquet file
  -- reported by Spark's own error class in one line, without its stack
  trace. Anything else is exit 1, which is no verdict on the data
- The Spark profiler asks one job, and the driver sees one row: a test
  intercepts its `collect`, `take`, `head`, `first`, `toPandas` and
  `toLocalIterator`, and each returns one row that holds no column of the
  table. The job's plan grows with the column count. Measured on 20,000
  rows: an aggregate holding N exact distinct counts copies every row N + 1
  times and judges every count on every copy -- 8.5 seconds for 60 columns,
  22 for 120, and no answer in five minutes for 240 -- where the profiler
  lays every value beside its column's number and counts it once, taking
  2.3 seconds for 60 columns, 5.8 for 1,000 and 60 for 5,000. A test holds
  the plan to no such copy. `--approximate-distinct` takes the same plan
  without the exact counting
- A profile's shape is published as `dq/schemas/profile.schema.json`, which
  ships in the wheel beside the rule pack's. It is held to its reader: every
  profile the profilers write is valid against it, and on a document's
  shape the two agree. Every key is always present, null where there is
  none; a reader refuses a key or a version it does not know, so anything
  added is a new version. `validate_config_document` takes `report=False`
  to give a verdict without logging it, which `dq-suggest` uses to report
  the draft it wrote in its own words
- `dq-suggest` turns a profile into a draft rule pack in HOCON, YAML or
  JSON, for `portable`, `deequ`, `dqx` or `greatexpectations`, written in
  words its engine already accepts. Three suggestions, each only where the
  profile warrants it: that a column with no nulls is complete; that a
  column exactly distinct by an exact count is unique (not for the portable
  subset, which has no such check); and that an integer, decimal or float
  column whose least value is 0 or more is non-negative. The command
  validates what it wrote, a printed draft as much as a written one
- Every suggested rule is a warning, and the pack names the gate policy
  under which a failed warning is reported and blocks nothing
  (`gate.fail_on = "error"`). Measured: the default policy blocks on a
  failed warning as on any other, so each engine's draft, without that
  line, stopped a pipeline over data that broke it. An engine's draft is on
  the dataset of its profile by name, and runs through the framework once
  that frame is registered
- A draft passes on the data it was drawn from -- a test asks it of every
  vocabulary over a corpus of corner tables -- and three measurements made
  that true:
  - No suggestion is made for a column whose name is not a plain
    identifier, which is how a rule asks for a column. Such a rule was
    refused by the portable engine, raised in Deequ, and failed every row
    in DQX
  - The portable `isComplete` counts a float that is not a number as
    missing, where the profile counts it a value, so the portable draft
    says nothing of the completeness of such a column
  - Deequ's `isComplete` refuses a nested column, so its draft says nothing
    of that either

  The command names each column it leaves out
- The portable draft holds one rule per semantic version and carries the
  snapshot it certifies -- the digest of the bytes `dq-profile` read -- so
  `dq-run` runs it over the same files
- CI's bare install asks more of the wheel: each profiler, asked to work,
  names its extra; `dq-profile` exits 2 and says which to install; and
  `dq-suggest`, which needs none, turns a profile into a draft that
  validates
- From Python: `dq.profile.profile.Profile`, the Arrow profiler
  `dq.profile.arrow.profile_table`, the Spark profiler
  `dq.profile.spark.profile_frame`, and `dq.profile.suggest.suggest`

- `dqx` engine (Databricks Labs DQX): validates Spark DataFrames against
  `databricks-labs-dqx` metadata checks (`checks = [{check = {function =
  "is_not_null", arguments = {column = "id"}}}]`). Entries pass through to
  DQX's native schema with kernel guarantees layered on top -- `criticality`
  defaults to `error` (must be `error`/`warn`; Deequ-style spellings
  accepted), explicit deterministic check names (`<function>_<index>` when
  absent, duplicates fail closed) so results map 1:1 to configured checks,
  and DQX structural validation runs before any data flows.
  `for_each_column` passes through to DQX and reports one aggregated result
  per entry. Two client modes: `client.mode = "stub"` (default) runs on
  plain local Spark with no Databricks workspace; `client.mode =
  "workspace"` builds a real `WorkspaceClient` (optional `client.profile`).
  DQX results (`_errors`/`_warnings`) are aggregated into one metric per
  configured check with `failed_rows` and capped sample messages. New `dqx`
  extra: DQX 0.17.x requires Python <3.13, so the extra carries a Python
  marker and is skipped on 3.13 (its `databricks-sdk` requirement overlaps
  the `databricks` extra; the two are co-installable)
- **Engine plugin contract** (ADR-012): template-method `apply` on the
  `DQEngine` ABC (capability guard -> shared log preamble -> `_prepare` ->
  abstract `_execute` -> `_persist_outcomes`) with `CAPABILITIES` v2
  (`persistence` joins `criticality`/`row_filter`/`failed_rows`); all
  built-in engines migrated to hooks -- artifact table schemas per engine
  are preserved exactly (deequ-family raw vendor frames, businessrules
  native frames) and pinned by shape-guard tests
- **Declarative engine registry** (`dq.engine.registry`): one `EngineSpec`
  per engine (module, class, payload key/type, extra, renamed-from);
  `EngineLoader` resolves registry -> `dq_kernel.engines` entry-point
  group (third-party engines on PyPI) -> naming-convention fallback;
  `dq-validate` reads payload rules from the registry (the hardcoded
  table is gone); a drift-guard test pins every engine directory to a
  registry entry; `EngineNotFoundError(DQFrameworkError, ImportError)`
  replaces raw ImportError/AttributeError leaks
- **`portable` engine**: the kernel's portable plans run through
  `DQFramework.run()` like any engine (`engine = "portable"`; payload
  `plan` + `dataset` + caller-certified `snapshot_sha256` -- the digest
  is required and never auto-derived). Fail-closed translation only
  (ADR-002)
- Shared **check seam** (`dq.engine.checkspec`): rule identity and
  per-rule severity (`criticality`, normalized across DQX's
  `error`/`warn`, Deequ's `Error`/`Warning` and common short forms)
  normalize in one fail-closed place; engine check vocabularies stay
  native. Shared helpers remove the per-engine duplications:
  `checkspec.build_result` (the one result constructor),
  `dq.utils.imports.require_extra` (the one lazy-import install hint),
  `dq.utils.sanitization` (strict-JSON sanitizer), run-artifact frames on
  the `DQEngine` base class, and the shared pydeequ VerificationSuite
  scaffold (`dq.engine.deequ.verification`)
- Notifier wired into `DQFramework.run()` (config-driven
  logging/webhook/composite): one `GateEvent` per run with an additive
  severity split (`blocked`/`warned` from `details.criticality`; absent
  severity blocks conservatively); `status`/`failed` semantics unchanged
- Light-core import contract extended to the orchestrator and the engine
  contract: `import dq.dq_framework` and `from dq.engine.dq_engine import
  DQEngine` succeed with pyspark/pydeequ/boto3/databricks blocked
- `docs/compute-engines.adoc`: vendor support matrix and recipes for
  non-Spark compute (pandas/Arrow engine skeleton, SQLAlchemy/DuckDB via GX)

### Changed

- **CI's own downloads retry what is transient** (SPEC-009). The step that
  downloads the Deequ JARs tried once, and twice a run went red on an error
  response from Maven Central, then green on a rerun with nothing changed.
  It is `curl` now: retrying a timeout or an HTTP 408, 429 or 5xx with
  backoff for two minutes at most, failing a 404 at once, and never saving
  an error page as the JAR. A contract test runs each lane's step as
  written against a local remote that fails
- **An engine whose library is absent is refused when it is loaded**
  (SPEC-011), where it was loaded and refused when it was first applied to a
  frame; the extra that installs the library is named as before. `dq-engines`
  JSON reports `extras` (every extra an engine needs), `missing` (the modules
  that are not installed) and `problem` (why an installed engine could not be
  imported) in place of `extra`
- **A rule asks for a column by a plain name** (SPEC-025, ADR-002). Spark
  reads any other string as an expression: `s.t` is the field `t` of a
  struct `s`, `x-y` is a subtraction. Measured on Spark 3.5, over data
  where a column literally called `s.t` held a null beside a struct `s`,
  a not-null check on it was answered *passed* by DQX and by the
  business-rules engine; Deequ failed the same column when it was clean;
  and the portable engine refused the name before any data was read. Now
  every engine does. Each built-in engine declares where its payload
  names a column (`EngineSpec.column_keys`), and the kernel refuses a
  name that is not letters, digits and underscores in `dq-validate` and
  when the engine is loaded, before the engine is imported. **This
  narrows engines that happened to take more:** a rule naming such a
  column on Great Expectations, or on Deequ or DQX with a space in the
  name, ran before and is refused now, with the reason. Rename the column
  upstream, or write the check as an expression of your own where an
  engine takes one. The conformance suite takes a `misnamed_factory` to
  hold an extension engine to the same promise
- **The link check no longer goes red on a remote's bad half hour.** It went
  red three times in one day on a link no pull request had touched. Two
  things were measured: the checker does not retry a status code, and
  GitHub's file pages answer 503 to everybody -- a browser included -- for
  half an hour at a time, while the same file at its raw address answers
  steadily, 404 included when the file is not there. So
  `scripts/check_links.py` runs the check again while only such failures
  remain (a 5xx answer, a refused connection, a timeout), and still fails
  when they persist; a broken link fails at once. And a GitHub file page is
  asked for as the file itself. Both lanes download the checker against one
  pinned checksum and make the same check; the public lane no longer goes
  through a third-party action to do it
- **CI proves the wheel needs no extra.** The build job installs the built
  wheel, and nothing else, into an empty environment and runs
  `scripts/check_core_install.py` there. It refuses an environment that holds
  an optional dependency, then checks what the package says works with none:
  every module of the wheel imports, except sixteen declared to need an extra
  to import, and each of those stops at a missing package; every command
  answers `--help`, and the validator accepts an example; each entry point
  that needs an extra, asked to work, names it; and each command that needs
  one, asked to run, exits with 2, the code its help promises, and says what
  to install. No other lane can show this: the development group carries three
  extras' packages (datafusion brings pyarrow, duckdb-engine brings SQLAlchemy,
  the OpenTelemetry SDK brings the OpenTelemetry API), and every lane has
  Spark. The lint lane's step that used to claim it is now named for what it
  does, validating an example in a development install
- **The wheel and the source distribution no longer carry the tests and the
  notebooks.** Nothing a user installs needed them: the tests want pytest and
  the notebooks a Databricks workspace, and together they were 114 of the 198
  Python files in the wheel. The wheel is 224 KB where it was 531. The check
  above walks the whole package now and skips nothing: were they built in
  again, it would import them and fail
- **The whole lock is re-resolved**, with every constraint in `pyproject.toml`
  unchanged: 41 movements, where updating one dependency at a time had left
  the transitive ones behind. Great Expectations 1.24.1 → 1.25.0, pandas
  3.0.5 → 3.1.1, and 38 more, most of them patches. Two packages are now held
  in two versions, split by Python version, which the lock format allows and
  an incremental lock never produces: SQLAlchemy is 2.0.58 on Python 3.12,
  where DQX requires below 2.1, and 2.1.9 on 3.13; protobuf likewise 6.33.6
  and 7.36.2. The one major movement, `importlib-metadata` 9 → 10, is in the
  `delta` extra, which no CI lane installs
- **Every check has its own name, and its own verdict.** The engine
  conformance suite found that the Deequ, Great Expectations, businessrules
  and schema-validation engines reported several checks under one name
  (`Schema Validation`, `Compliance`, an expectation type), so their evidence
  could not be attributed to a rule. Every engine now labels a check by its
  configured name -- `constraint_name`, `alias` or `description` for Deequ;
  `name` for Great Expectations and DQX; `constraint_name` or the constraint
  for businessrules -- else by its kind and columns (`isComplete_id`,
  `expect_column_values_to_not_be_null_id`). A rule whose two checks would
  report the same label is refused. Labels therefore change for existing
  rule packs that relied on the old defaults; set an explicit name to keep
  a particular label. The Great Expectations `derive_names` flag is
  withdrawn: naming by type and column is the default
- **A constraint's verdict is its own.** Where several constraints share
  one Deequ Check -- the `single_check_mode` flag, and schema validation's
  default -- a passing constraint was reported as failed as soon as a
  sibling failed. Each is now reported by its own status
- **`PostgresOutcomeSink` takes a SQLAlchemy `Engine` or `Connection`, not
  a DB-API `connect` callable** (SPEC-007). The name still resolves to the
  sink; what it is given changes. A callable is refused with a message that
  says to build an engine with `sqlalchemy.create_engine(url)`. Rule packs
  need no change: `repository { type = "postgres" ... }` builds the sink
  from the same `dsn_env` setting as before
- **The database driver must be installed when the sink is built.** It used
  to be imported at the first connection; SQLAlchemy imports it when the
  engine is created. A missing driver, or a URL naming a dialect nothing
  provides, is a configuration error (exit code 2) that names what to
  install
- The value of `DQ_POSTGRES_DSN` is read as a SQLAlchemy URL. One written
  `postgresql://` means the psycopg 3 driver, as it always did for this
  sink, and a URL naming another driver (`postgresql+psycopg2://`) keeps it.
  A libpq keyword/value DSN is still read by psycopg 3
- **An artifact row is stored as strict JSON.** A NaN becomes `null`, and a
  decimal or a timestamp its text. The row used to be serialized with
  `json.dumps` as it was, which wrote `NaN` -- text a `jsonb` column
  refuses -- and could not store a decimal at all
- **Artifacts are read through Arrow when pyarrow is installed**: a Spark
  DataFrame through the Arrow export it has, a pyarrow table or anything
  that exports the Arrow stream interface directly. Otherwise the frame's
  own rows are read, as before. The stored payload is the same either way,
  so evidence does not depend on whether pyarrow is installed. Set
  `repository { arrow = false }` to turn it off. Classic PySpark 3.5 has no
  public Arrow export, so its `_collect_as_arrow` is used when present
- `prune()` deletes a namespace's old artifacts with a correlated `EXISTS`
  where it used PostgreSQL's `DELETE ... USING`; the decision is the same
  and the statement is no longer PostgreSQL-only
- `WriteResult.targets` names the sink's table as `postgresql:dq.artifacts`
  (it was `postgres:"dq"."artifacts"`)
- An engine's capability manifest is inherited: a subclass states only what
  differs. An invalid manifest, and an engine that cannot persist handed a
  repository, are refused when the engine loads, before any rule
- The portable engine reports a canonical `criticality` from the kernel's
  severity. Without it a Warning-level portable rule blocked under the
  `error` gate policy
- **Fixed: `dq-kernel rules.conf` failed on a bare file path.** The
  framework parsed any string without a URI scheme as inline HOCON text, so
  the most natural invocation died with a parser dump, while
  `dq-validate rules.conf` accepted the same path. A scheme-less reference
  that is not inline HOCON is now read as a file; `file://` still works
- **Configuration errors are readable.** A HOCON parse failure showed
  thousands of characters of parser internals. It now states the file, the
  line and column, and -- when the cause is known, such as several keys on
  one line -- what to change
- One rule-pack loader serves the framework and `dq-validate`, replacing
  two copies of the source-dispatch logic. `load_from_uri` raises
  `ConfigurationError` on a non-200 response instead of returning `None`
- A rule with `dataframes = []` fails closed before any engine runs. It
  used to validate nothing and return no outcomes
- Ten tests that used the Spark session without the `spark` marker are
  marked now; they had been starting a JVM inside the unit lane, which is
  documented to run without one
- **The coverage gate refuses a report that is not this repository's.** A
  test that runs pytest in a scratch copy of the tree had that copy measured
  and merged into the parent's report, as a second, untested `dq` package:
  with pytest-cov 6 it took line coverage from 92.8% to 37% with no code
  changed. The children are no longer armed, and `scripts/check_coverage.py`
  stops on any reported path outside the checkout before it reads a floor
- The semantic corpus refuses a cell no engine can store as written. Spark
  stores a decimal `NaN` as null and rounds `1.234` in a `decimal(10,2)`
  column to `1.23` without a word, so a case could pass validation and then
  run on data other than the one it documents
- **The coverage floors can fail again.** They had been 55% combined, 57%
  line and 46% branch since v0.1.0 while CI measured 93%; they are now 90%,
  90% and 88% — a few points under the measured value, so a real drop fails
  the build. The owner's private CI lane now installs the `dqx` extra like
  the public lane, so the DQX engine is tested on the owner's own pull
  requests, where that lane runs instead of the public one
- **`dq-kernel` exit codes**: 0 when the quality gate passed, 1 when it
  failed or the run errored, and 2 when the configuration is invalid or a
  dependency is missing. Every failure used to return 1, so a caller could
  not tell a data problem from a typo; scripts that test specifically for
  exit code 1 on a configuration error will see 2
- The notifier configuration key is `dqframework.notifiers` (it was
  `dqframework.notify`); the webhook adapter makes three attempts with
  capped exponential backoff (it made one); and the gate event is emitted
  after the run scope has exited, as ADR-008 requires. The first wiring
  emitted it inside the scope, so notification joined the durability
  transaction
- `dq-report/v1.summary` gains the additive counts `blocked` and `warned`.
  `status` is unchanged and never follows a gate policy
- SPEC-001 through SPEC-007 are reconciled against the code: 001, 004 and
  006 are `Released — 0.2.0` with a test cited for every gate; the two
  gates SPEC-002 lacked are delivered by SPEC-012; SPEC-003 and SPEC-007
  are accepted and unbuilt in part or whole; SPEC-005 is deferred because
  its control plane moved to a closed repository
- The historical planning documents state that they are proposals and
  point at the tracker; every proposal they make has a recorded disposition
- The rule-pack schema declares `dqframework.observers`, so a misspelled
  observer type is refused before any rule runs, and `RulePack.observers`
  reads it back
- `dq.utils.imports.require_extra` takes a `kind`, so something that is not
  an engine names itself in the missing-dependency message. Every existing
  message is unchanged
- `dq.engine.dq_engine.outcome_frames(spark, outcomes)` frames outcome
  dictionaries for the sinks, as the engine base has always framed its own
  (`_artifact_frames` now calls it). The schema is stated rather than
  inferred: given outcome dictionaries whose `details` differ in shape,
  `spark.createDataFrame` infers a map of strings and stringifies every
  nested value, without an error
- A DQX check without a `name` is labelled by its function and its columns
  (`is_not_null_id`, `is_unique_a_b` for `for_each_column`), as every other
  engine labels a check. It was `is_not_null_0`: a name that changed
  whenever the checks were reordered, so evidence recorded under it changed
  meaning
- `docs/index.adoc` links the tracker instead of a hand-maintained list of
  specs, lists ADR-011 through ADR-015, and no longer links two review
  files in a `docs/reviews/` directory that does not exist
- The shared semantic corpus has 24 cases instead of 19: the two signed-zero
  cases (as a value and as a grouping key), an empty ranges input, a `-0.0`
  bound that is zero, and boolean bounds. Each was verified on a real Spark
  session before it was written
- A portable rule reads an optional `adapter` key (`spark`, the default, or
  `arrow`)
- The SQL sink reads a frame's rows through `dq.arrow_adapter.table_of`, the
  one place that knows how to get an Arrow table out of a frame. What it
  stores is unchanged

- `greatexpectations` engine: entries accept optional `name` (labels the
  metric result; the default label stays the expectation `type`) and
  `criticality` (default `error`, surfaced in every result's `details`);
  opt-in `derive_names = true` labels results `<type>_<column>`; results
  are zipped with suite labels `strict=True`
- `deequ` engine: `level` accepts canonical spellings (`error`/`warn`)
  alongside `Error`/`Warning`, and every result's `details` carries
  `criticality`
- One run key per run: `_persist` uses the framework-injected `dqts`
  (epoch-millis fallback for directly constructed engines), so artifact
  writes, `run_scope`, metric `ts` and `GateEvent.run_key` share one key
- `dq.utils.constants` removed: import `dq.utils.keys` (HOCON key
  constants) or `dq.engine.schemavalidation.datatypes` (pydeequ datatype
  maps) -- the foundation layer imports no vendor libraries
- schemavalidation subclasses `DQEngine` directly (composition through the
  shared deequ scaffold replaces engine-to-engine inheritance)
- CI: the main test matrix installs the `dqx` extra too (Poetry skips it on
  the 3.13 job) and runs the live DQX round trips; the `build` gate
  requires every lane listed in `needs` to succeed; CI runs on every pull
  request regardless of base branch, so stacked pull requests are tested;
  lint runs `poetry check --lock` and a sha256-pinned actionlint

### Deprecated

- Overriding `DQEngine.apply`: engines implement the `_prepare`/`_execute`
  hooks. External overrides keep working through MRO with a
  `DeprecationWarning` (a trivial `_execute` stub is required to
  instantiate)

### Fixed

- **The release workflow checked nothing** (SPEC-003). It installed the tools
  that built and described the wheel unpinned on the day; built the wheel
  with whichever `poetry-core` an isolated build resolved to, where CI
  builds with the one its Poetry pins; described the runner's own
  environment in an SBOM that nothing uploaded; attested the wheel and not
  the sdist; made the GitHub release whether or not PyPI had accepted the
  files; and never looked at what PyPI served afterwards. The release of
  0.2.0 shipped that way: on PyPI a publish attestation for each file and
  no provenance, on GitHub a provenance attestation for the wheel alone, no
  SBOM, and no signature
- **The root logger's level is each test's own** (SPEC-009). A test that ran a
  command with `--verbose` left the root logger at `DEBUG` for every test
  after it, so py4j's report of each command to the JVM was captured with
  everything else. The repository's conftest hands each test the root logger
  as it found it. Measured over the whole suite: that level was the one
  thing a test left changed
- **A test of the link check could hang CI for ten minutes** (SPEC-009). It
  recorded the wait between attempts by patching `time.sleep` itself -- a
  patch for every thread in the process, and a Spark session has one that
  sleeps on that clock (py4j's finalizer). When that thread's sleep ended
  inside the patch's few milliseconds, the test's own comparison failed and,
  on CI, where pytest truncates no explanation, the run spent its step
  formatting a list that was still growing. The check takes what waits as an
  argument now, as the notifiers do, and `dq/tests/test_test_isolation.py`
  refuses any test that patches the clock
- **The Deequ engines leave a session the JVM can call back into, and a job
  that ends** (SPEC-011). pydeequ starts PySpark's callback server itself for
  every check that takes a Python function -- every assertion -- on a thread
  that is not a daemon, and without telling the JVM. After a Deequ or
  schema-validation rule with an assertion, or a run of the constraints
  builder, a stream's `foreachBatch` callback was refused (`Error while
  obtaining a new communication channel`), and the process did not end when
  `main` returned. With the threads not pinned, a second process on a
  machine could no longer take the port pydeequ's server claims, and lost
  its own gateway. The kernel starts the server PySpark's way before it
  hands pydeequ a function (`dq.spark_callbacks.ensure_the_jvm_can_call_python`): a
  daemon, and the JVM told where Python listens
- **`dq-validate` translates a portable rule's plan as its engine will read
  it.** It did not, so it accepted a plan the engine refuses at run time:
  `examples/durable_evidence.conf` had validated since it was written and
  could not run, its size check being in a form the portable engine refuses.
  One function, `dq.portable_config.plan_of`, now judges a portable rule's
  payload for the engine and for the validator alike, and the validator
  reports the engine's own words before any engine is loaded. An adapter's
  name is judged without importing it. Every checked-in example that names
  the portable engine is translated by a test
- **An engine that cannot run here says so, the same way, everywhere**
  (SPEC-011). `dq-engines` crashed with a traceback on a machine with pydeequ
  installed and no `SPARK_VERSION` set -- asking whether a library is
  installed imported its parent package; nothing is imported to answer now.
  Where no library is installed, the loader said an engine module could not
  be found, after Spark had started; it now names what is missing and every
  extra that installs it, before anything is imported, and `dq-kernel` says
  it before it starts Spark. An engine on Spark names `spark` beside its own
  extra, since no extra pulls in another. The business-rules engine is listed
  with a hint; a library that is installed and still cannot be imported is
  reported with its own reason; the PostgreSQL sink no longer calls itself an
  engine; `dq-kernel` advises installing Spark only when Spark is what is
  missing
- **A key is one key in every rule-pack format** (SPEC-010). pyhocon reads
  a key as a path, so a JSON or YAML key holding one of its structural
  characters -- a dot above all -- was split on its way into the tree,
  and a quoted HOCON key came back out with its quotes. A pandera
  schema's column called `order.id` was refused from every format, or
  validated under a name with quotes in it. The loader now keeps such a
  key whole, and refuses one it cannot keep: not text, a structural
  character and a double quote, a double quote at an edge. A YAML key
  that is a number or a boolean is refused with a message, where pyhocon
  raised a traceback of its own
- The `greatexpectations` engine attributed GX's results to checks by
  position. GX groups expectations by column and returns results in that
  order, not the order they were defined in, so in any rule that mixed
  column-level and table-level expectations a check was reported with
  another's verdict. Criticality travels with the label, so a failed
  `error` check could be reported as passed, a passing one as failed at
  `warn`, and a gate set to `fail_on = error` opened. Each result is now
  matched on the expectation it carries (type, arguments and severity), and
  a run that cannot be attributed is refused with the position and the
  check names. Two expectations GX treats as the same (one type and
  arguments) are refused when the suite is built: GX silently ran only one
  of them, and the engine then failed with a bare `zip` length error
- `examples/portable_rule.conf` no longer translated: its size check was
  written as `min = 1`, which the translator refuses. It is repaired, and a
  test now runs it. `docs/index.adoc` said the `build` check was not yet
  required and that numeric ranges were outside the portable translator;
  both statements were out of date
- `dq-kernel` crashed where Spark is not installed, with an
  `UnboundLocalError`, instead of exiting 2 as its help promises for a
  missing dependency: the handler read exit codes that were bound inside the
  `try` whose first import had just failed. No test lane could reach it,
  since every lane has Spark. It now logs what to install and exits 2, and it
  judges the configuration before it looks for Spark, so an invalid rule pack
  is reported as such with or without Spark installed

- pytest `addopts` no longer pass `--no-summary`: pytest 9 skips the whole
  terminal summary under that flag, which hid every failure traceback, in
  CI as well. Subprocess contract tests pin the traceback visibility, and
  a workflow contract test pins the CI gate rules

## [0.2.0] - 2026-10-23

### Changed

- **Breaking**: the `custom` engine is renamed to `businessrules` --
  `engine = "custom"` no longer resolves. Update rule packs to
  `engine = "businessrules"` (constraint names are unchanged;
  `dq-validate` rejects the old keyword with a migration hint). Code
  surface moves to `dq.engine.businessrules.businessrules_engine.BusinessrulesEngine`
  and tests/examples follow the new name

### Added

- `dq.cdf_adapter` (ADR-011 role B): validates Delta table increments
  through the portable kernel -- `read_changes` reads a Change Data
  Feed window (change batch of insert/update_postimage rows; counts
  measure change volume, one row per commit), fail-closed on missing
  `delta.enableChangeDataFeed`, and `execute_cdf_plan` evaluates
  counts/groups/ranges semantics scoped to the change batch under the
  `spark-cdf` adapter, reusing the Spark adapter's metric computation;
  new `delta` extra provides delta-spark for OSS Spark

- `PipelineExpectationsHarvester`
  (`dq.engine.databricks.pipeline_expectations`): harvests Lakeflow
  Declarative Pipeline expectation metrics from the Unity Catalog
  event log (`flow_progress` events via the `event_log(TABLE(...))`
  function or the pipeline's configured event-log table) into the
  framework outcome contract, joining platform-native checks with the
  engines' evidence stream; ADR-011 records the DQ-federation and
  JVM-bound deployment strategy

- The `greatexpectations` engine is now fully fledged on GX Core
  (`great_expectations >=1.24,<2`, install with the `greatexpectations`
  extra): modern ephemeral-context Spark validation, snake-case
  expectation `type` resolution that fails closed on typos, a
  strict-JSON result sanitizer (depth/size bounded) so GX payloads can
  never breach the outcome limits, metrics+verifications persistence
  under one run key, live and mocked test suites in CI, and
  `examples/greatexpectations_validation.conf`
- `dq.spark_adapter.execute_envelope`: one entry point that computes every
  subplan of a `RulesetEnvelope` with its own semantics and capabilities and
  returns the envelope's aggregate verdict; Spark-backed end-to-end tests
  pin the dispatch across counts/v1, groups/v1, and ranges/v1


### Performance

- Test-suite CI cost cut by 13 Spark executions (~12s per lane) with
  production coverage byte-identical to the pre-cut baseline: the dtype
  failure axis runs for one representative dtype, an exact duplicate
  persistence test and two legacy alias tests are removed (paths covered
  elsewhere), and five dead conftest fixtures are deleted

### Removed

- **Breaking** (for external consumers only): compiler-graph-guided
  dead-code removal (victor tier-3 SCIP index, 1,836 compiler-proven
  reference edges; every target verified two ways -- zero incoming
  graph edges, zero repo references): the unused `dq.utils.catalog_utils`
  module, the relic `dq.dq_repository` package, the unused
  `dq.utils.s3_utils` wrapper, and the uncalled
  `DQFramework.pivot_configuration` method. None were referenced inside
  this repository; downstream code importing them must migrate

### Fixed

- Businessrules checks omitting `level` now default to `"Error"`: the
  previous `None` default inferred a NullType `check_level` column that
  broke sink persistence
- `DQEngine._persist` no longer requires pydeequ (epoch-millis run key
  computed directly), so any extras combination can persist artifacts
- `GroupedDistinctBounds` and `ConsecutivePercentChange` custom constraints
  accept a bare string for `columns` and `group_by` as the one-column form
  (previously the string was iterated character by character and died inside
  Spark with a cryptic `UNRESOLVED_COLUMN 'r'`); mis-typed parameters now
  fail before Spark with a `ValueError` naming the constraint and parameter,
  and `sort_by` accepts exactly one ordering column in either form (#25)

## [0.1.0]

### Added

- Semantic kernel with three sibling versions: counts/v1 (completeness),
  groups/v1 (grouped distinct-count bounds), ranges/v1 (value-range bounds),
  each with exact-arithmetic rules, capability negotiation, and canonical
  fingerprints
- `RulesetEnvelope` composing mixed-semantics plans into one certified
  ruleset identity with an aggregate verdict
- Native Spark adapter executing all three versions through shared
  aggregates, with differential certification against PyDeequ
- Translation subset converting six legacy constraints into portable plans
- Outcome sink port with `InMemorySink`, `RepositorySink`, and durable
  `PostgresOutcomeSink` (namespaces, retention, prune, verify_schema)
- Gate-event notifier port with logging, webhook, and composite adapters
- Error catalog covering 154 raise sites across 19 modules with an
  enforcing AST contract test
- Centralized identifier value objects at every catalog and SQL boundary
- 10 architecture decision records and 7 specifications

### Changed

- Fail-closed boundaries: strict JSON outcomes, validated identifiers,
  capability negotiation, semantic-version pinning
- Gate events delivered fail-open (notification failures never alter run
  outcomes)
- No telemetry, no phone-home, no license checks
