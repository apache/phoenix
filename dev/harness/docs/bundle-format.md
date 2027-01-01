<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# The result bundle

A result bundle is the directory created for a single run at `$PX_OUT/runs/<run-id>`. During a run, `px-run` creates the directory, the workload driver and checks write evidence into it, `px-report` merges the verdicts, and `px-bundle` writes the manifest and validates the layout. Each run writes only to its own bundle and shares no files with other runs, so every bundle is self-contained. This document specifies every file path, column, and key in the bundle format. `lib/bundle.sh` holds the path lists and the writer and reader functions, and the self-test checks that the required paths in code match this document.

The format version is set by `PB_FORMAT_VERSION` in `lib/bundle.sh` (currently 1) and stored in `manifest.json` under `bundle_format_version`. Any change to a path, column, or key bumps this version, and `px-bundle validate` rejects any unrecognized format version.

Excerpts in this document that do not require an active cluster come from direct runs; live cluster excerpts are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology. The excerpts align tab separated columns with spaces and wrap long rows for display.

## The run id

Each run identifier pairs a sortable UTC timestamp with a hyphen and a four-character suffix in the form `<YYYYMMDDTHHMMSSZ>-<xxxx>`, such as `20261120T171109Z-co61`. The four suffix characters form a base-36 value of digits and lowercase letters encoding the millisecond within the second, a per-process counter, and one random digit. Identifiers sort lexicographically in creation order: first by second, then by millisecond, and within the same millisecond of a single process by the counter. Only when two separate processes generate an identifier in the same millisecond does order depend on the random digit. On hosts whose clock does not report milliseconds, the millisecond field is 0 and the counter keeps creation order within one process. `px_run_dir` creates the target directory atomically and retries with a fresh identifier if the directory already exists, so two runs started in the same second (within one process or across two) never share a directory. The grammar is `^[0-9]{8}T[0-9]{6}Z-[0-9a-z]{4}$`.

## Layout

```text
runs/<run-id>/
  manifest.json                 the run manifest
  run-record.tsv                the execution record and the runtime diagnostics
  stages.tsv                    the stage anchors
  verdicts.tsv                  the verdict stream
  tables.tsv                    UPDATE_CACHE_FREQUENCY of each table               optional
  breach.tsv                    the sample that made the health monitor tear down  optional
  thresholds.properties         the cluster-check thresholds in force              optional
  metrics/timeline.tsv          the timeline metric export
  metrics/aggregate.tsv         the aggregate metric export
  metrics/index.tsv             the collector index                                optional
  metrics/host.tsv              the host samples of px-collect                     optional
  metrics/container/<role>-<index>.tsv  the samples of one instance               optional
  metrics/hiccup/<role>-<index>.hlog    the jHiccup log of one target JVM         optional
  metrics/hiccup/<role>-<index>.<n>.hlog  the log of the n-th JVM of a target    optional
  metrics/hiccup/control.hlog   the jHiccup log of the idle control JVM            optional
  cluster/images.tsv            the image of each instance
  cluster/topology.env          the topology and version record of the deployment
  cluster/services.tsv          the services, sizing and JDK of the deployment
  cluster/sizing.tsv            the sizing record of the deployment                optional
  cluster/plugins/<id>/         the render-time hook records of each plug-in         optional
  collect/started.tsv           the collectors that px-collect start started       optional
  drivers/<name>/describe.json  the describe document of the driver
  drivers/<name>/...            the private files of the driver
  logs/<verb>.log               the output of each verb that ran
  logs/hook-<hook>.log          the output of each run hook of the plug-ins         optional
  logs/check-cluster.log        the output of suites/check-cluster.sh               optional
  logs/px-report.log            the output of px-report                            optional
  logs/px-bundle.log            the output of px-bundle write and validate         optional
  logs/px-collect.log           the stderr of px-collect start and stop under px-run  optional
  logs/px-run.log               the log lines of px-run until the finalization     optional
  logs/collect.log              the remote tool output and the sampler log         optional
  logs/instance/<role>-<index>.log  the daemon log of each instance
  logs/instance/<role>-<index>.previous.log  the previous container, Kubernetes  optional
  logs/gc/<role>-<index>.log    the garbage-collection log of each JVM instance     optional
  plugins/<id>/                 the output of each plug-in, its hooks.tsv           optional
  plugins/<id>/manifest.tsv     the output manifest of a plug-in                    optional
  report/verdicts.tsv           the effective verdict rows
  report/run-summary.tsv        the run summary table
  report/cluster-summary.tsv    the cluster summary table
  report/traces.tsv             the ten slowest traces in traces/index.tsv         optional
  profiles/<role>-<index>.jfr   the async-profiler recording of one target JVM     optional
  jfr/<role>-<index>.jfr        the Java Flight Recorder recording of one target   optional
  jmx/start.tsv stop.tsv        the Phoenix JMX counters before and after run      optional
  jmx/counters.tsv              the change of each JMX counter over the run        optional
  traces/                       the trace export of the trace collector            optional
  oplog/                        sampled operation logs                             optional
  meta/                         run metadata of any shape, read by no gate         optional
```

Tabular files in the bundle fall into two groups with one shared field-encoding rule. Stream files have no header line because the first column or column count identifies each row: `run-record.tsv`, `stages.tsv`, `verdicts.tsv`, `metrics/index.tsv`, `collect/started.tsv`, and `plugins/<id>/hooks.tsv`. Export files begin with a single header line naming the columns: the metric exports, `cluster/images.tsv`, `tables.tsv`, `plugins/<id>/manifest.tsv`, the report tables, the collector sample files, and the `jmx/` files. No field contains a tab or newline; writers either reject such values or replace them with spaces, and empty fields stay in their column position.

## Reading a bundle

Readers query effective verdicts and aggregate metrics through the two `px-bundle` subcommands, which match shell glob patterns against check names, stage anchors, and metric keys while resolving either a run id or a directory path; all other bundle files are read directly. Scripts typically capture `RUN="$(px-run ...)"` and pass it to each reader.

| Path | What it answers | How to read it |
|---|---|---|
| `report/verdicts.tsv` | which checks held, after the authority rule demoted time verdicts | `px-bundle verdicts BUNDLE [CHECK...]` |
| `metrics/aggregate.tsv` | the measured numbers per anchor and key | `px-bundle metrics BUNDLE [ANCHOR [KEY...]]` |
| `manifest.json` | identity, result, versions, sizing digest, steady windows, disruptions, `anomaly` | open it; `px-bundle validate BUNDLE` checks it |
| `report/run-summary.tsv` | the result, severity counts, contamination and sizing digest in one row | open it |
| `report/cluster-summary.tsv` | each instance: image, states, restarts, change, OOM | open it |
| `stages.tsv` | when each verb, steady, setup and collector window began and ended | open it |
| `run-record.tsv` | what `px-run` did: verbs, snapshots, quiet host, disruptions, recovery, result | open it |
| `metrics/index.tsv` | which collector files exist, and why one is missing | open it |
| `jmx/counters.tsv` | the server-side work of each RegionServer over the run | open it |
| `traces/`, `report/traces.tsv` | where single requests spent their time across the client and the servers | `px-report BUNDLE` for the slowest traces, `jq` on `traces/spans/<id>.json` |
| `profiles/`, `jfr/` | CPU and allocation samples; GC, lock, park and I/O events of each JVM | the `jfr` tool of the build JDK |
| `metrics/hiccup/` | stalls of each JVM and of the host | `org.HdrHistogram.HistogramLogProcessor` in the Pherf jar |
| `metrics/host.tsv`, `metrics/container/` | host load and memory; CPU and memory of each instance | open it; summaries via `px-bundle metrics BUNDLE 'container@*' 'container.*'` |
| `logs/instance/`, `logs/gc/` | daemon logs and GC logs of each instance | open it |
| `drivers/<name>/` | the driver's own output, such as `results_HDR/` of Pherf or `out/run-<n>.out` of psql | per driver, in `driver-contract.md` |

The build record `$PX_OUT/build/phoenix/build.tsv` lists both the build JDK (`java_home`, whose `bin/jfr` inspects JFR recordings) and the Pherf jar (`pherf_jar`, which provides `HistogramLogProcessor`); see [Find hot code with flamegraphs](howto/find-hot-code-with-flamegraphs.md) and [Root-cause a missed SLA or a latency regression](howto/root-cause-a-latency-miss.md) for examples.

## Required paths

`px-bundle validate` reports every missing required path and exits with code 1. `PB_REQUIRED` and `PB_REQUIRED_CLUSTER` in `lib/bundle.sh` hold these path lists.

| Path | Producer | Required |
|---|---|---|
| `manifest.json` | `px-bundle write` | always |
| `run-record.tsv` | `px-run` | always |
| `stages.tsv` | `px-run` and the workload driver | always |
| `verdicts.tsv` | `px-run`, the driver, the checks, and the plug-ins | always |
| `metrics/timeline.tsv` | `pb_sample` writers, after `px-run` writes the header | always |
| `metrics/aggregate.tsv` | `pb_metric` writers, after `px-run` writes the header | always |
| `cluster/images.tsv` | `px-run`, containing only the header when run without a cluster | always |
| `report/verdicts.tsv` | `px-report` | always |
| `report/run-summary.tsv` | `px-report` | always |
| `report/cluster-summary.tsv` | `px-report` | always |
| `cluster/topology.env` | `px-run`, copied from the deployment directory | runs with a cluster |
| `cluster/services.tsv` | `px-run`, copied from the deployment directory | runs with a cluster |
| `logs/instance/` | `suites/checks/cluster.sh`, saving one log per instance | instance after run |
| `drivers/<name>/describe.json` | `px-run`, capturing `describe` stdout | runs with a driver |
| `logs/<verb>.log` | `px-run`, capturing the verb stderr and stdout | every verb that ran |

A run has a cluster when the `run` row of `run-record.tsv` includes a scope, and has an instance after the run when `run-record.tsv` contains an `instance` row for the `post` phase (a vanished instance leaves no log to read). `PB_REQUIRED_DAEMON` defines the daemon log requirement. The six artifact classes map to these paths: timeline and aggregate metrics live in `metrics/`; container inspection snapshots and runtime diagnostics live in `run-record.tsv` and `cluster/`; daemon logs live in `logs/instance/` as one file per surviving instance (written by the cluster log check, including for instances covered by a planned action); execution logs live in `logs/`; and the run and cluster summary tables live in `report/`.

## Optional paths

A missing optional path never fails bundle validation: `px-bundle validate` reports it as `skip`, and the manifest inventory records its status as `skipped`. `PB_OPTIONAL` lists the fixed optional paths of the standard layout. A driver declares its own optional paths in `artifacts` inside its `describe` document and lists optional paths it never produces in `unsupported.artifacts`, which the manifest marks as `unavailable` with the stated reason. Each enabled plug-in writes under `plugins/<id>/` and lists its generated files in `plugins/<id>/manifest.tsv`. For every plug-in named in the `plugins` context row of `run-record.tsv`, the inventory includes `plugins/<id>/manifest.tsv` (marked `skipped` if absent), followed by each path after the manifest header resolved relative to `plugins/<id>/` and marked `present` or `skipped`. The harness inspects no other plug-in files. Every missing declared driver or plug-in artifact (`skipped` or `unavailable`) also gets a `SKIP` verdict row under `artifact.<path>` in the report so validation and reporting stay consistent.

## run-record.tsv

The execution record of `px-run` is a headerless TSV stream. Column 1 identifies the row type, and rows appear in chronological order. Where a row type allows superseding entries, readers keep the final row of that type.

| Type | Fields after the type | Writer and meaning |
|---|---|---|
| `run` | run_id run_class backend scope driver_path | records the core identity of the run |
| `context` | key value | records `driver`, `suite`, `test`, `session`, and `plugins` of the run |
| `stage` | name ts_ms | marks a `px-run` milestone that a disruption trigger can reference |
| `verb` | verb exit_code elapsed_ms timed_out | one row per verb call, with timed_out 0 or 1 |
| `version` | phase component version | substrate tooling versions from `sb_version_info` |
| `preflight` | check status detail | host preflight check rows captured during cluster bring-up |
| `instance` | phase role index instance_id state ready image_ref node | state of each instance |
| `restart` | phase role index count | records the container restart count per snapshot |
| `sample` | phase ts_ms role index cpu_pct mem_bytes mem_limit_bytes ... | resource usage sample |
| `diff` | role index before after verdict pre_state post_state | state transition of an instance |
| `term` | role index reason exit_code signal finished_at | evidence of an unplanned state change |
| `oom` | role index oom evidence | out-of-memory evidence of an unplanned instance change |
| `quiet` | kind, followed by the fields for that kind below | results of the quiet-host check |
| `contamination` | cause detail | `quiet-host`, `dedicated-node`, `sizing`, or `trace`: no time evidence |
| `monitor` | phase dir | records the run directory of the background health monitor |
| `disrupt` | ordinal kind when action role index argument state | the final row for each counts |
| `action` | ts_ms action role index argument state exit_code | one injected disruption action |
| `phase` | role index phase status elapsed_ms | records the sub-phases of a drain-aware restart |
| `recover` | ordinal injected_ms recovered_ms state | the recovery gate outcome of a disruption |
| `abort` | ts_ms role index change | records the unplanned instance change that aborted the run |
| `breach` | path | records the bundle copy of the breach sample from the health monitor |
| `skip` | phase subject reason | a skipped step and its reason, including a missed disruption |
| `result` | exit_code name anomaly | the final row; a record lacking this row was interrupted |

A `quiet` row is either `sample ts_ms load_pct threshold_pct` or `quiet_host state samples waited_s load_pct` (the rows of `px-tool quiet-host` without its closing `result` row). The `preflight` rows record the contents of `preflight.tsv`, written to the deployment directory by a passing host preflight during `px-cluster up` and kept across scaling; a cluster not brought up by `px-cluster up` has none. A `diff` verdict is `unchanged`, `planned`, `unplanned`, `vanished`, or `unknown`. A `quiet_host` state is `quiet`, `contaminated`, `refused`, `unmeasured`, or `off`. On a remote Kubernetes target, where the dedicated-node check replaces the quiet-host check (local `px-k3d` clusters still run the quiet-host check like Compose), the state is `dedicated` (the target sets `PX_K8S_DEDICATED_NODES=1`, so timing evidence counts), `undeclared` (unset, recording `dedicated-node` contamination), or `refused` (unset on a run requiring a quiet host, stopping before `prepare` with exit code 2). `px-run` records `quiet-host` and `dedicated-node` rows before `prepare`, and records `sizing` after a measurement run's workload based on `cluster.resources`: an `ADVISORY` row (resource shortfall) copies its detail text, a `SKIP` row (missing evidence) prefixes its detail with `unmeasured:` and a space, and an `ERROR` or absent row records `unmeasured:`, a space and the reason. A run whose workload did not execute gets no `sizing` row, and sizing values that depart from the run class or the selected host file are recorded in the `sizing` manifest member rather than as contamination. A `disrupt` kind is `offset` (with `when` in seconds after `run` starts) or `phase` (naming a lifecycle milestone). A `disrupt` state is `pending`, `ok`, `skip`, `fail`, or `missed`; `missed` means an anchor opened and closed before `px-run` saw it open, so the disruption never fired (a matching `skip` row also records it). A `recover` state is `ok`, `timeout`, or `fail`, with `recovered_ms` empty unless the state is `ok`. A `sample` phase is `pre` or `post` for boundary snapshots, or `monitor` for continuous health-monitor samples from run start onward. The `plugins` context row lists enabled plug-in ids separated by spaces. The `instance`, `sample`, `term`, `oom`, and `phase` fields follow "Schemas" in `docs/backends.md`.

## stages.tsv

`stages.tsv` has one row per stage boundary: `ts_ms event anchor source detail`. `event` is `begin` or `end`, and `anchor` has the form `<kind>@<name>` matching `^[a-z]+@[A-Za-z0-9_.-]+$`. `pb_stage` writes a single boundary row, and `pb_stage_pairs` pairs each `begin` row with the first later `end` row for the same anchor.

| Anchor | Writer | Window |
|---|---|---|
| `verb@<verb>` | `px-run` | one verb invocation of the driver |
| `collector@<name>` | the collector | the active collection window of a single collector |
| `steady@<name>` | the driver, during `run` | the steady-state measurement window |
| any other `<kind>@<name>` | the driver | a phase declared in the describe document |

Only `steady` carries special meaning to the harness. A `steady@<name>` window is the half-open interval from `begin` to `end` during which configuration is fixed, warm-up is done, and the driver runs its measured workload. Every complete bundle has at least one closed steady window. Whenever `px-run` stops a verb, it closes any open anchors with source `px-run` so a finished bundle never leaves an anchor open.

**Steady anchors of the built-in drivers:**

| Driver | Steady anchor | Setup anchor in `prepare` | The steady window spans |
|---|---|---|---|
| `psql` | `steady@script` | `setup@schema` (with `--prepare`) | sequential run script execution |
| `pherf` | `steady@pherf` | `setup@load` | Pherf JVM in client 0 (`-q`): start, warmup, queries |
| `pherf-distributed` | `steady@pherf` | `setup@load` | measured fleet plan from start to finish |
| `java-main` | `steady@main` | `setup@schema` | Execution of the configured Java main class. |

In the `pherf` driver, `steady@pherf` begins just before starting the Pherf JVM and ends when that JVM exits, so the window covers JVM startup and any configured `warmupExecutions`. Warmup executions emit no metrics (only `steady` histogram keys produce metrics) and every emitted metric window is clamped to the steady window (see "pherf" in `driver-contract.md`), so the steady window bounds all measured metrics even though continuous profiling and resource samples across the run also cover startup and warmup.

`px-run` starts configured collectors in the order `trace`, `profile`, `jfr`, `hiccup`, `host`, `container`, and `jmx` before opening `verb@run`, and stops them after `verb@run` closes. Each `collector@<name>` window therefore encloses `verb@run`, which encloses the steady window. Because session-based collectors attach to target instances sequentially and write their `begin` row only after attaching to the last target, `profile` and `jfr` open several seconds before `verb@run` (about 13 s and 9 s in the example below), and each target's recording starts slightly before the `begin` timestamp:

```text
1795638986828  begin  collector@profile  collector:profile  async-profiler cpu and alloc
...
1795639000341  begin  collector@jmx  collector:jmx  Phoenix counters of every RegionServer
1795639000356  begin  verb@run       px-run
1795639001502  begin  steady@pherf   driver:pherf
1795639004210  end    steady@pherf   driver:pherf
1795639006566  end    verb@run       px-run
1795639009010  end    collector@jmx  collector:jmx
```

The detail column of the last five rows is empty, so those rows end at the source column. In this run, `steady@pherf` opened about 1.1 s after `verb@run` began because the driver first staged files into `client` 0, and Pherf JVM startup falls inside the steady window.

An offset disruption (`+SECONDS`) is measured from the start of `run`, which precedes the steady window by the driver's setup time (such as staging files into `client` 0 for Pherf). A `phase:steady@<name>` disruption triggers when `px-run` sees the steady `begin` row; for Pherf, that row precedes JVM launch, so the fault can land during startup or warmup. To inject a fault during measured query sets, use a `+SECONDS` offset large enough to clear staging, JVM startup, and warmup, and verify timing by comparing `disruptions[].injected_ms` in `manifest.json` against the steady `begin` row.

Metric records also use finer-grained subject anchors: `op@<operation>`, `schedule@<scenario>.<querySet>`, and `group@<group>` for `pherf`; `script@<file>` and `statement@<file>.<statement>` for `psql`; `slot@<step>.<slot>` for `pherf-distributed`; and `container@<role>-<index>` for collector summaries. These anchors identify a metric's subject and observation window, never appear in `stages.tsv`, and are not graded (`driver-contract.md`).

## verdicts.tsv

The verdict stream has one row per verdict: `check severity class source detail`.

* `check`: check identifier, such as `driver.run`, `cluster.restart`, or `plugin.example.marker`. Never contains a tab.
* `severity`: a keyword from the severity ordering below. Because severity is always column 2, a reader checking only the worst severity needs no other column.
* `class`: evidence class (`count`, `share`, `duration`, or `none`). `none` marks a functional or structural check. Only `duration` verdicts are ever demoted.
* `source`: emitting component from `PX_RECORD_SOURCE` (`px-run`, `driver:<name>`, `check:cluster`, `plugin:<id>`, or `collector:<name>`), or `action` if unset. The source `pherf` identifies rows copied unchanged from Pherf's verdict file by the pherf driver.
* `detail`: operator-readable explanation. Every `SKIP` row states why the check did not run.

`sx_verdict_row check severity class detail...` in `suites/lib/common.sh` is the single writer for the verdict stream and rejects unknown severities or classes with exit code 2. `sx_verdict check severity detail...` delegates to it with class `none`. Readers reject any verdict row with an unknown severity or class and count it as `ERROR`.

## Metric exports

Both `metrics/aggregate.tsv` and `metrics/timeline.tsv` share one header and column layout:

```text
start_ms end_ms source anchor key class value unit run_class contamination
```

* `start_ms`, `end_ms`: epoch milliseconds covered by the metric. Point-in-time timeline samples set `start_ms` equal to `end_ms`.
* `source`: writer identity from `PX_RECORD_SOURCE`.
* `anchor`: stage anchor (`<kind>@<name>`) or `run` for the entire execution.
* `key`: metric identifier matching `^[A-Za-z0-9_][A-Za-z0-9_.:@-]*$`.
* `class`: metric evidence class (`count`, `share`, or `duration`; see `docs/driver-contract.md`).
* `value`: JSON number, paired with `unit` (a single token such as `rows`, `ms`, `ops/s`, or `ratio`).
* `run_class`: `validation` or `measurement`, captured from `PX_RUN_CLASS` at write time.
* `contamination`: active contamination causes from `PX_CONTAMINATION` at write time, or `none` when clean. When `px-run` adds the `sizing` cause after the workload finishes, `pb_restamp_contamination` updates the `contamination` column across every file under `metrics/` that has that column (both metric exports, `host.tsv`, and `container/*.tsv`), replacing each file atomically via a temporary file and rename. Any failed restamp writes a `metrics.contamination ERROR` verdict so the bundle never disagrees with its manifest. Driver-local files (such as the Pherf controller's verdict file and manifest) keep the causes known at run start; the harness report and manifest are authoritative.

`pb_metric key class value unit [anchor [start_ms end_ms]]` appends to the aggregate export, with one effective value per `(source, anchor, key)` where a later row replaces an earlier one. `pb_sample key class value unit [anchor [ts_ms]]` appends a point-in-time row to the timeline export. Both reject writes when no valid run class is set so no metric loses its run-class tag. Any metric written under `validation`, or with contamination other than `none`, is never authoritative time evidence regardless of which tool reads it.

**Reading metrics.** `px-bundle metrics [BUNDLE] [ANCHOR [KEY...]]` reads `metrics/aggregate.tsv` and prints every row whose anchor matches `ANCHOR` and whose key matches at least one `KEY` (shell glob patterns `*`, `?`, `[...]`, defaulting to `*`; `KEY` may be repeated) as `anchor key value unit`, exiting with code 6 if the table is empty or nothing matches. When multiple rows share `(source, anchor, key)`, the last row wins while keeping the initial output order. A first operand matching the run-id grammar or containing `/` selects `BUNDLE`; otherwise the newest finished bundle is used (so a relative path must be written `./NAME`). For example, `px-bundle metrics 'op@*' 'pherf.latency.*_us' pherf.rows` prints latency and row-count metrics across all operations.

**Reading verdicts.** `px-bundle verdicts [BUNDLE] [CHECK...]` reads `report/verdicts.tsv` written by `px-report` and prints every row matching at least one `CHECK` shell glob (defaulting to `*`) in file order as `check severity class detail`. The severity column shows the effective severity after `px-report` applies run-class and contamination demotion rather than the raw severity in `verdicts.tsv`. `BUNDLE` resolves the same way as in `px-bundle metrics`. The command exits with code 6 if the report is missing (run `px-report` first) or no row matches; under `-n`, it prints `plan read <bundle>/report/verdicts.tsv`.

**Analyzing replicate sets.** `px-bundle analyze SET [SET]` runs the Pherf offline analyzer (`phoenix-pherf/ANALYSIS.md`) on either a single replicate set or a baseline set and a candidate set. Each `SET` must be a directory under `PX_OUT` whose immediate subdirectories are replicate bundles; a slash-free `SET` matching the run-id grammar or two sets with the same base name fails with exit code 2. Using `java_home` and `pherf_classpath` from `$PX_OUT/build/phoenix/build.tsv` (exiting 6 if missing), the command creates a fresh working directory at `$PX_OUT/analysis/<id>`. Inside `sets/<name>/`, it stages each replicate in lexicographical order as a symlink to the replicate directory, or for a distributed fleet bundle as a staging directory linking the outer harness `manifest.json` alongside the `drivers` directory of `drivers/pherf-distributed/controller` (where merged results live under `drivers/pherf/results_HDR`). That lets the analyzer read the outer run result, contamination causes, and cluster sizing from `px-run`, and reject any fleet replicate whose harness result is `ERROR`. Timing comparisons are authoritative only within one cluster sizing: if any replicate has a `sizing` member, all replicates must share the same sizing digest, or the regression verdict is demoted to `ADVISORY` with the observed sizings listed in the detail column. When no replicate carries a sizing record (older bundles or bare result directories), this rule does not apply; operation-count parity never depends on cluster sizing. The analyzer runs with `-label <id>`, writing `RESULTS/ANALYSIS_<id>.json`, `analyze.out`, and `analyze.log`. Stdout streams `pherf.analysis.*` verdict rows followed by `result SEVERITY CODE REPORT` (where `SEVERITY` is the report's top-level `result`, or `ERROR` with `REPORT` set to the analysis directory if no report was written). Analyzer exit codes map as: 0 to 0, 67 (`FAIL` verdict) to 1, 1 and 66 (rejected replicate set or mixed run classes) to 2, and any other non-zero code to 1; on non-zero exit, any `ERROR` lines from `analyze.log` are echoed to stderr.

## The other exports

* `cluster/images.tsv`: columns `role index image_ref image_id`, one row per instance in the pre-run snapshot. `px-run` reads `image_ref` from `sb_list` and `image_id` from `sb_image_ref` (local image ID on Compose, image digest on Kubernetes).
* `tables.tsv`: columns `schema table update_cache_frequency`, one row per table created or altered by `prepare`, read back from `SYSTEM.CATALOG`. `pb_table` writes this file and encodes an empty schema or attribute value as `default`.
* `cluster/topology.env` and `cluster/services.tsv`: copies from the deployment directory (see `docs/backends.md`), recording the HBase profile, HBase and Hadoop releases, ZooKeeper and Hadoop client versions bundled with HBase, and each service's JDK version.
* `cluster/sizing.tsv`: copy of the deployment's sizing record, whose digest is stored in `topology.env` as `PX_SIZING_DIGEST` (see "The topology record" in `docs/backends.md`). It captures the rendered cluster shape for timing comparisons without runtime JDKs or component versions. Runs without a cluster and deployments rendered before sizing records existed omit it.
* `breach.tsv`: copy of the health monitor's breach sample whenever a host-memory breach stopped the run.
* `thresholds.properties`: effective thresholds used by cluster checks after merging `PX_THRESHOLD_<KEY>` overrides and plug-in `thresholds` hooks in the precedence order under "The cluster checks" below. `px-run` resolves this set once before the first verb (including in `-n` dry runs) and exits 2 before doing any work if an override names an unknown key or a line does not match `key=number`.
* `plugins/<id>/hooks.tsv`: columns `ts_ms hook status elapsed_ms`, one row per hook call plus one row with hook name `check` per check script run by `suites/check-cluster.sh`. `plugins/<id>/manifest.tsv` uses columns `path description` to list files written by the plug-in relative to `plugins/<id>/`.

**The pherf driver files.** The pherf driver copies two Pherf output directories into the bundle unchanged: the legacy result reports and the HDR latency and verdict files. Because the driver declares each path in its describe document, the manifest inventory tracks them and reports any missing file as a standard `SKIP` row. That `SKIP` applies only to the manifest inventory: the `report` verb records `pherf.verdict` and `pherf.latency` as `FAIL` whenever `VERDICT_run.tsv` or `LATENCY_run.json` is absent. File schemas are documented in `phoenix-pherf/LATENCY.md` and `phoenix-pherf/VERDICT.md`.

| Path | Content |
|---|---|
| `drivers/pherf/results/` | legacy result reports (`RESULT_*_aggregate.csv`, `RESULT_*_run.xml`) |
| `drivers/pherf/groups.tsv` | query-group rows from the aggregate CSV with run count and timings |
| `drivers/pherf/results_HDR/` | verbatim copy of `<pherf.default.results.dir>_HDR` |
| `drivers/pherf/results_HDR/LATENCY_run.json` | JSON latency report emitted for the `run` verb |
| `drivers/pherf/results_HDR/LATENCY_run.hlog` | run histogram log with one HDR histogram per key |
| `drivers/pherf/results_HDR/LATENCY_run_intervals.hlog` | interval log, written when exported |
| `drivers/pherf/results_HDR/VERDICT_run.tsv` | Pherf health verdicts emitted for the `run` verb |

Because `prepare` invokes Pherf with the label `load`, `results_HDR/` also holds the matching `LATENCY_load.*` and `VERDICT_load.tsv` files, and `results/` holds the data-load summary `RESULT_Data_Load_Summary_load.csv`. During `report`, the driver parses `LATENCY_load.json` for the `op@load_*` metrics and reads the load summary for `setup@load`; the remaining load files are not read by downstream tools. `report` also parses `RESULT_*_run.xml` for per-query `pherf.rows` counts. The interval histogram log is written only when `pherf.default.hdr.intervalMs` is set.

**The pherf-distributed driver files.** The pherf-distributed driver copies the controller run bundle produced during its `run` verb into `controller/` file by file without modification, and copies the load bundle produced during its `prepare` verb into `load/`. The structure of a controller bundle is defined in `phoenix-pherf-distributed/README.md`, section "Run bundle". A controller bundle is distinct from a harness bundle: `controller/manifest.json` is the controller's own manifest with its own `bundle_format_version`, while `px-bundle validate` validates the enclosing harness bundle around it. Because the driver declares each of these paths in its describe document, this table introduces no new required paths and leaves the harness bundle format version unchanged.

| Path | Content |
|---|---|
| `drivers/pherf-distributed/agents.json` | controller agent inventory captured prior to the run |
| `drivers/pherf-distributed/plan-load.json` | workload execution plan submitted by `prepare` |
| `drivers/pherf-distributed/plan-run.json` | workload execution plan submitted by `run` |
| `drivers/pherf-distributed/tests.tsv` | verb, test id, run id, and final state of each test |
| `drivers/pherf-distributed/run.tsv` | steady window, test id, run id, and final run state |
| `drivers/pherf-distributed/report.json` | run latency report, identical to the fleet report |
| `drivers/pherf-distributed/load/` | controller run bundle captured from the data load phase |
| `drivers/pherf-distributed/controller/` | controller run bundle captured from the measured run |
| `drivers/pherf-distributed/controller/manifest.json` | manifest generated by the controller |
| `drivers/pherf-distributed/controller/status.json` | run status snapshot at bundle commit time |
| `.../controller/drivers/pherf/results_HDR/LATENCY_run.json` | fleet latency report, merged keys |
| `.../controller/drivers/pherf/results_HDR/LATENCY_run.hlog` | merged run HDR histogram log |
| `.../controller/drivers/pherf/results_HDR/VERDICT_run.tsv` | fleet verdict stream of eight rows |
| `.../controller/drivers/pherf/results_HDR/slots/<step>-<slot>.hlog` | raw histogram log per slot |

Because Pherf `-analyze` inspects each replicate from its root directory and the inner controller manifest captures only the controller's local view of the execution, `px-bundle analyze` stages each fleet replicate by pairing the outer harness manifest with the controller results, as described in "Analyzing replicate sets". The enclosing harness report and manifest are authoritative for the run, while `controller/manifest.json` and `VERDICT_run.tsv` preserve the controller's internal state.

A `run` verb that `px-run` terminates upon reaching its time bound also preserves the controller bundle. On receiving TERM, the driver cancels the active controller run (causing the controller to write its bundle with the state `CANCELLED`) and copies that bundle into `controller/` using the same retrieval procedure within an 8 s time budget that concludes before `px-run` escalates to `KILL` 10 s after sending TERM. The driver appends the run entry to `tests.tsv` with the state recorded in the copied manifest, and records `PASS` for the `pherf.bundle` verdict row when the copy completes in full. If the time budget expires before the transfer finishes, all files that arrived completely are retained, the file currently in flight remains at `<path>.part`, and `pherf.bundle` is recorded as `FAIL` along with the completed file count and the failure cause. If TERM arrives after the verb has already written its own `pherf.bundle` row, both the completed copy and that verdict row are preserved. Because a cancelled execution produces neither `run.tsv` nor `report.json`, the `report` verb emits no steady-state metrics from the copied bundle. Instead, the archived copy provides diagnostic evidence for downstream inspection: `-analyze` evaluates it as a replicate with an overall result of `FAIL` because its `pherf.fleet.agents` verdict row is `FAIL` for a `CANCELLED` run.

## The collectors

`px-collect` is the entry point for the seven telemetry collectors. During a test run, `px-run` invokes `px-collect start` on the active bundle for the collectors in `PX_COLLECTORS` (`none`, `all`, or a comma-separated list) right before `run`, and invokes `px-collect stop` immediately after `run` finishes. Passing `px-run --collect LIST` overrides the collector list for a single run, and `--targets LIST` overrides `PX_COLLECT_TARGETS`. `PB_COLLECTORS` in `lib/bundle.sh` names the collectors. `px-collect` starts `trace` first and `jmx` last, and stops them in reverse order:

| Collector | Tool | Files |
|---|---|---|
| `profile` | `px-collect`: async-profiler, CPU and alloc, 7919 us, all frames | `profiles/*.jfr` |
| `jfr` | `px-collect`: Java Flight Recorder via `jcmd` using the `profile` settings | `jfr/*.jfr` |
| `hiccup` | `px-collect`: jHiccup in each target and an idle JVM in tooling 0 | `metrics/hiccup/` |
| `host` | `px-collect`: host load and memory utilization samples | `metrics/host.tsv` |
| `container` | `px-collect`: instance samples in the sample schema | `metrics/container/*.tsv` |
| `jmx` | `px-collect`: Phoenix JMX counters from every RegionServer | `jmx/*.tsv` |
| `trace` | `px-collect`: the trace server, armed clients, drain and export at stop | `traces/` |

By default, the measurement run class enables every collector except `trace`, while the validation class enables none. Driver HDR histogram logs are not managed as collectors, so `px-run` never disables them. Target instances for `profile`, `jfr`, `hiccup`, and `container` are the instances in `cluster/services.tsv` whose roles match `PX_COLLECT_TARGETS` (default `all`). The `all` target selects every service role except `setup` and the `pherf` role group, because `setup` runs no persistent daemon, the pherf image has no async-profiler, JFR tooling, or jHiccup, and the tier is the load generator rather than a cluster daemon. The one exception is `container`, whose `all` target includes the `pherf` role group because it samples from outside the container and `cluster.resources` needs the load generator's CPU usage. Collectors reach the cluster through `sb_exec`, copy remote files by streaming `cat`, and capture remote tool diagnostics in `logs/collect.log`. The trace collector also reads the logs of the armed clients and of the trace server through `sb_logs`. On each target instance, remote artifacts are staged under `/tmp/px/<run-id>/collect/<collector>/`. After copying an artifact into the bundle, a second `sb_exec` call removes the remote file along with any parent directories up to `/tmp/px/<run-id>` that become empty, leaving any directory that still holds the driver working directory or another artifact file. If copying fails, the file stays on the target as diagnostic evidence and its index row records the failure. This cleanup applies to both automated runs and manual collections, and `PX_KEEP` does not change it. Each sample row in `metrics/host.tsv` and `metrics/container/<role>-<index>.tsv` records one sampling pass at `PX_COLLECT_INTERVAL_S` (default 5 s), ending with `run_class` and `contamination`; because the first pass runs before `run` starts and the final pass runs after it finishes, the sample series spans the workload.

**The collector files.** The collectors write the following per-target and host telemetry files (the `jmx/` files are detailed below):

| File | Format | Content |
|---|---|---|
| `profiles/<role>-<index>.jfr` | async-profiler JFR | CPU (7919 us) and allocation samples |
| `jfr/<role>-<index>.jfr` | JDK JFR recording | GC, lock, park, I/O, and thread events |
| `metrics/hiccup/*.hlog` | jHiccup HdrHistogram log | stalls in ms per `PX_COLLECT_INTERVAL_S` |
| `metrics/host.tsv` | tabular export (first header below) | one host sample row per pass |
| `metrics/container/<role>-<index>.tsv` | tabular export (second header) | one row per pass |

```text
ts_ms  load_pct  mem_available_bytes  mem_total_bytes  run_class  contamination
```

```text
ts_ms  role  index  cpu_pct  mem_bytes  mem_limit_bytes  rx_bytes  tx_bytes  blk_read_bytes
blk_write_bytes  run_class  contamination
```

The first header above defines the schema of `metrics/host.tsv`, and the second defines the single-line header of `metrics/container/<role>-<index>.tsv` (wrapped here for display).

In `metrics/host.tsv`, `load_pct` is the one-minute load average of the host running the harness as an integer percentage of its processor count, leaving a field empty when its source is unavailable. In `metrics/container/<role>-<index>.tsv`, `cpu_pct` is CPU usage as a percentage of one core, so `100` means one full core and values above `100` mean multi-core usage (from `docker stats` on Compose and from `kubectl top` millicores divided by 10 on Kubernetes). On Kubernetes, where the Metrics API reports only CPU and memory usage, the network and block I/O columns stay empty.

Each `profiles/<role>-<index>.jfr` recording captures `jdk.ExecutionSample` CPU samples every 7919 us along with `jdk.ObjectAllocationInNewTLAB` and `jdk.ObjectAllocationOutsideTLAB` allocation samples across all stack frames in one session, and records the active async-profiler sampling engine and interval (in ns) as `jdk.ActiveSetting` events (`engine` and `interval`). Each `jfr/<role>-<index>.jfr` recording is started via `jcmd JFR.start settings=profile` to capture GC, monitor lock (`jdk.JavaMonitorEnter`), thread park (`jdk.ThreadPark`), socket and file I/O, and thread events. Async-profiler uses Linux `perf` events when the container has permission to open them and falls back to `ctimer` otherwise (`ctimer` on Docker Desktop). Because the harness grants no extra Linux capabilities to containers, check the recorded engine in the JFR file and compare CPU profiles only across runs that used the same sampling engine. Under the default target selection, `client-0` and `tooling-0` record `skip` rows for `profile`, `jfr`, and `hiccup` (`no JVM or no such instance in client-0`) because neither container runs a persistent daemon JVM when collection begins: the Pherf workload JVM starts later inside `run`, leaving container resource samples as its only collector telemetry.

**The summaries.** When stopped, the periodic samplers append summary metrics to `metrics/aggregate.tsv` under their collector source. For each `metrics/container/<role>-<index>.tsv` file, `container@<role>-<index>` records `container.cpu_pct.mean` and `container.cpu_pct.max` (class `share`, unit `%`) plus `container.mem_bytes.max` (class `count`, unit `bytes`). For `metrics/host.tsv`, `collector@host` records `host.load_pct.max` (class `share`, unit `%`). Each summary aggregates all numeric samples in its column from the earliest to the latest `ts_ms` in the file, omitting any column with no numeric samples. Means are formatted to two decimal places; maxima keep the exact text of the winning sample. `container@` anchors do not appear in `stages.tsv`, and because `px-report` grades only `steady@` anchors, these summaries never change a run verdict. Query them with `px-bundle metrics BUNDLE 'container@*' 'container.*'`.

**Collections by hand.** `px-collect start [BUNDLE]` starts the collectors named by `--collect LIST` in an existing bundle, in the cluster's active collection directory, or in a new directory at `$PX_OUT/collect/<run-id>` populated with `cluster/services.tsv` from the deployment record; it prints the directory path and returns while background samplers keep running. A bare run id resolves first under `$PX_OUT/collect` and then under `$PX_OUT/runs`. `px-collect stop [BUNDLE]` stops the recorded collectors, writes their index rows, and prints `result ok|fail|skip CODE DIR`, leaving any bundle with no live collectors untouched. Active collections for a cluster are tracked in `state/collect-<cluster>.tsv` so `px-cluster down` stops them before teardown. Each collector runs at most once per bundle; starting the same collector a second time exits with code 2.

**collect/started.tsv.** This headerless stream records one row per started collector with fields `collector targets pid duration_s start_ms`. `targets` is `-` for `host`, `jmx`, and `trace`. `pid` is the background sampler PID for `hiccup`, `host`, and `container` and `-` for other collectors. A collector stays live from its startup row until it writes its closing `collector@<name>` stage row with source `collector:<name>`. Because that closing row is written only after the collector emits its index and verdict rows, repeating `stop` never writes duplicate rows.

**The index.** `metrics/index.tsv` is a headerless stream with one row per collection target: `collector target status file detail`. Status is `ok`, `skip` (target not running, not running a JVM, or missing the tool needed by `jfr` or `jmx`), or `fail` (any other fault, including a missing async-profiler or jHiccup binary). The path named by an `ok` row becomes a required path in the artifact inventory, so a missing file from a successful collection fails `px-bundle validate`. For any other status, the file is optional: if stopping a `profile` or `jfr` session fails, the collector still copies any partial recording it can retrieve and logs it under a `fail` row. A retrieved jHiccup log is marked `ok` only when it contains at least one recorded interval line, with the detail column reporting the interval count. A header-only log is marked `skip` ("the JVM was replaced before its first interval") if the sampler later attached or tried to attach to a replacement JVM on that instance, and `fail` ("holds no interval") otherwise, so both the control JVM log and the log from the latest JVM of each target instance must contain intervals. A failed attach to a replacement JVM writes its own `fail` row under target `<role>-<index>.<n>` with an empty file column. The excerpt below shows `metrics/index.tsv` from a default three-RegionServer run with the six collectors of `all` active:

```text
profile    client-0        skip    no JVM or no such instance in client-0
profile    tooling-0       skip    no JVM or no such instance in tooling-0
jmx        start           ok    jmx/start.tsv  480 counters
jmx        stop            ok    jmx/stop.tsv  480 counters
jmx        counters        ok    jmx/counters.tsv  the change of each counter over the run
hiccup     control         ok    metrics/hiccup/control.hlog  the log of the idle control JVM, 16
intervals
hiccup     regionserver-2  ok    metrics/hiccup/regionserver-2.hlog  the jHiccup log, 17 intervals
container  regionserver-2  ok    metrics/container/regionserver-2.tsv  18 samples
profile    regionserver-2  ok    profiles/regionserver-2.jfr  the profile stop
```

**jHiccup across a recovery.** At collection startup, the `hiccup` sampler attaches jHiccup to the daemon JVM of each target instance. When `px-run` injects a `kill` or `restart` disruption, that JVM is replaced: Compose restarts the container in place, and Kubernetes recreates the pod with a new uid. On each sampling pass, the sampler checks `recover` rows in `run-record.tsv`; for each new entry from a `kill` or `restart` disruption on a target instance, it attaches jHiccup to the replacement JVM regardless of recovery outcome, bounded by the remaining `--duration`. Any recover rows written before collection started are treated as already handled, and a standalone collection without a run record attaches only once at startup. The n-th JVM of an instance writes to its own log file so output from replaced JVMs is kept: the first JVM writes `<role>-<index>.hlog`, and each later JVM writes `<role>-<index>.<n>.hlog` under the matching index target name. Because remote staging files survive the restart (in the container's writable layer on Compose or on the pod's `tmp` claim on Kubernetes), stop copies every log.

**The JMX counters.** At collection startup and shutdown, the `jmx` collector runs `px-jmx-counters` inside `client` 0 to query JMX over HTTP without starting a JVM, polling all `PX_RS_COUNT` RegionServers regardless of `--targets` (and recording `-` as the target in `collect/started.tsv`). For each RegionServer, it inspects five MBeans (the HBase `Server` bean plus `PhoenixIndexer`, `GlobalIndexChecker`, `PhoenixMetadata`, and `MetadataCaching`) and emits every integer attribute ending in `Count` or `_num_ops`, omitting unpublished beans. Both `jmx/start.tsv` and `jmx/stop.tsv` use the header `role index bean counter value`, and `jmx/counters.tsv` joins them under `role index bean counter start stop delta` (`role` is `regionserver`, `delta` is `stop - start`; a counter seen only at stop leaves `start` and `delta` empty, and one seen only at start is omitted). Because several `*Count` attributes are gauges (`regionCount`, `storeCount`, and `storeFileCount`), their delta shows a net level change rather than cumulative work. A counter delta is valid only for a RegionServer that kept the same JVM throughout the run, because a JVM restart resets counters to 0 and is recorded in the instance's `diff` row in `run-record.tsv`. An unresponsive RegionServer writes a `fail` row (giving `collector.jmx` an `ADVISORY` verdict); if `client` 0 lacks the reader utility or is absent or not running, the collector writes a `skip` row under target `cluster`. Because `px-bundle metrics` does not read the jmx files, open `jmx/counters.tsv` directly and divide deltas by the `pherf.operations` metric of `steady@pherf` to compare runs of different lengths:

```text
role          index  bean             counter                start  stop  delta
regionserver  0      Server           totalRequestCount      812    6906  6094
regionserver  0      Server           rpcScanRequestCount    160    6233  6073
regionserver  0      Server           storeFileCount         6      6     0
regionserver  1      Server           totalRequestCount      790    6777  5987
regionserver  1      Server           rpcScanRequestCount    151    6117  5966
regionserver  1      Server           storeFileCount         5      5     0
regionserver  2      Server           totalRequestCount      803    6780  5977
regionserver  2      Server           rpcScanRequestCount    149    6106  5957
regionserver  2      Server           storeFileCount         6      6     0
regionserver  0      PhoenixMetadata  metadataCacheHitCount  13     27    14
```

In this sample, request traffic distributed evenly across all three RegionServers while `storeFileCount` stayed unchanged.

**The trace export.** The `trace` collector runs only when a run names it, and only on a cluster whose `cluster/topology.env` holds `PX_TRACE=1`. On any other cluster it writes one `trace cluster skip` row. The reason is `PX_TRACE=1 was skipped at up, <reason>` when `px-cluster up` skipped a traced request. Otherwise the reason is `the cluster has no trace server, deploy with PX_TRACE=1`. A traced request that was skipped also shows as the `trace warn` preflight row `PX_TRACE=1 skipped: <reason>`. On a traced cluster the collector reads the trace server through `px-trace-api` inside `traceserver` 0. At start it writes `traces/status-start.json`, arms `client` 0 with `/tmp/px/<run-id>/trace.opts` at the ratio `PX_TRACE_RATIO` (default 0.01), and writes `traces/config.tsv`. At stop it disarms the client, waits up to `PX_TRACE_DRAIN_S` (default 30 s) for the queue of the trace server to drain, and exports the run window:

| File | Content |
|---|---|
| `traces/status-start.json`, `traces/status-stop.json` | the status document of the trace server at start and after the drain |
| `traces/config.tsv` | `key value` rows for `ratio`, `agent_version`, `servers`, `store` (`cluster` or `external`), `store_site` (1 when operator site files configure the store), `statement_text`, and `ui` |
| `traces/counters.tsv` | `identity counter start stop delta` for each counter of the status, where identity `-` holds the totals and `<anonymous>` the one ingest identity |
| `traces/index.tsv` | `trace_id start_ns duration_ns service root_name error user` for every trace of the window, at most 100 pages of 500 |
| `traces/spans/<id>.json` | the full trace, at most 10000 spans, for the `PX_TRACE_KEEP` (default 50) slowest and the `PX_TRACE_KEEP` error traces |
| `traces/services.json`, `traces/ops.json`, `traces/servicemap.json` | the services, the operations, and the service map of the window |

The index rows are `trace start|stop|counters|index|export ok <file>`. The span files stay raw, and the collector never flattens them. A span file holds the `services` array with the time on the critical path and the self time of each service, in the order of the time on the critical path, and the `spans` array, in which `critical` marks the spans of the critical path. `px-report` lists the ten slowest traces of `traces/index.tsv` in `report/traces.tsv` with the columns `rank trace_id duration_ms root_name services regionserver`, and prints them on standard error.

A loss gives a `fail` row that names each graded counter with a delta above 0, for example `trace loss fail "" "spans_dropped 120"`. The graded counters are `spans_dropped`, `spans_rate_limited`, `spans_rejected`, `requests_rejected`, `writerErrors`, `spansLost`, `root_server_kind`, and `root_server_service`, and the last two mean that a server started a trace. `spans_truncated` is recorded only. These conditions also give `fail` rows: a drain that does not settle, no accepted span at a ratio above 0, the cap of the index walk, the export budget `PX_TRACE_EXPORT_MIB` (default 256) or the export deadline, an exported trace with orphans or incomplete spans (`trace completeness`), and a log hit (`Failed to export` in the logs of the armed instances and of the driver, or an ERROR line in the trace server log after its ready marker). A run that collects `trace` together with `profile` or `jfr` writes `trace confound fail "" "profile and jfr samples include the tracer overhead"`. A `px-trace-api` call that finds no instance gives a `skip` row, and an image without the tool gives the skip text "traceserver 0 has no px-trace-api". Thus `collector.trace` is `PASS`, `ADVISORY`, or `SKIP`.

The spans of each statement hold its SQL text by default, so the span files of a traced cluster hold SQL text. Deploy with `PX_TRACE_STATEMENT_TEXT=0` to keep the text out when you trace real queries. The bundle holds no store material: rule 13 below fails a bundle that holds a private key or a site file password.

**The verdict.** Each collector writes one verdict row under `collector.<name>` with evidence class `none` and source `collector:<name>`: `ADVISORY` if any target row failed, `PASS` if none failed and at least one succeeded with `ok`, or `SKIP` otherwise. A header-only jHiccup log therefore never yields `PASS`: it produces `ADVISORY` unless a replacement JVM for that instance recorded interval data, while a target instance that jHiccup could never attach to stays a `skip` row with its skip reason. A sampler that fails to start or stop within its timeout bound also writes `ADVISORY`, and `px-run` writes `ADVISORY` for each configured collector if `px-collect start` or `stop` exits with a code other than 0 or 1. Collectors never emit `FAIL` or `ERROR` verdicts, so lost telemetry never fails a workload run.

**The bounds.** Each `px-collect` call made by `px-run` budgets one `PX_TIMEOUT_VERB` interval per synchronous step: one each for `profile`, `jfr`, and `jmx`, two for `trace`, plus one shared interval for the background sampler process. Every collector is also bounded by `--duration` (at least 1 second, default `PX_TIMEOUT_RUN`); `px-run` sets `--duration` to expire one verb bound after the `run` deadline so every remote session (asprof timeout, JFR duration, jHiccup duration) and the local sampler process terminate on their own. Collectors stop in reverse startup order (`jmx`, background samplers, `jfr`, `profile`, then `trace`), and `px-run`'s exit trap runs this shutdown on any early exit after the active driver verb stops and before releasing the host sleep inhibitor. Stopping a collection that already stopped is a no-op that writes no rows. During shutdown, `px-collect stop` sends TERM to the sampler process and escalates to KILL across its process tree if it has not exited within half of `PX_TIMEOUT_VERB` (at least 1 s); `px-collect start` waits up to that same half-bound for sampler stage windows to open, keeping forced shutdown and closing rows within the overall call timeout. Each collector brackets its active window with `collector@<name>`; if `px-run` stops the driver on an interrupt, it closes open driver stage windows before the closing collector stage rows are written.

## manifest.json

After `px-report` completes, `px-bundle write` builds `manifest.json` from the bundle files above. Because it is never edited by hand, `px-bundle write` can regenerate it at any time. Every member below is required; unknown strings are `""` and unknown numbers are `null`.

```json
{
  "bundle_format_version": 1,
  "run": {
    "id": "20261120T171109Z-co61", "class": "validation", "backend": "compose",
    "scope": "px-default", "driver": "psql", "suite": "smoke", "test": "create",
    "session": "20261120T171100Z-ab12", "started_ms": 1795194669000,
    "ended_ms": 1795194690000, "result": "PASS"
  },
  "versions": {
    "phoenix_hbase_profile": "2.6", "hbase": "2.6.7", "hadoop": "3.4.3",
    "zookeeper": "3.8.6", "hbase_hadoop_client": "3.4.3",
    "jdk": { "regionserver": "17", "client": "17" }
  },
  "images": [
    { "role": "regionserver", "index": 0, "image_ref": "phoenix-harness:local",
      "image_id": "sha256:..." }
  ],
  "tables": [ { "schema": "default", "table": "T1", "update_cache_frequency": "default" } ],
  "quiet_host": { "state": "off", "tags": ["quiet-host"] },
  "sizing": { "table": "validation", "backend": "compose", "mem_mib": 15616,
              "overrides": [], "digest": "a0e42d703242fa51" },
  "breach": null,
  "anomaly": null,
  "stages": [
    { "anchor": "steady@script", "source": "driver:psql", "start_ms": 1795194680000,
      "end_ms": 1795194685000 }
  ],
  "steady": [
    {
      "anchor": "steady@script", "start_ms": 1795194680000, "end_ms": 1795194685000,
      "metrics": {
        "query_latency.p50_ms": null,
        "query_latency.p99_ms": null,
        "query_errors": { "value": 0, "start_ms": 1795194685000, "end_ms": 1795194685000 },
        "offered_rate": null,
        "achieved_qps": null
      }
    }
  ],
  "disruptions": [
    { "ordinal": 1, "action": "kill", "role": "regionserver", "index": 1, "argument": "hard",
      "when": "phase:steady@script", "state": "ok", "recovery": "ok",
      "injected_ms": 1795194681000, "recovered_ms": 1795194721450, "mttr_seconds": 40.450 }
  ],
  "artifacts": [
    { "path": "run-record.tsv", "status": "present", "required": true, "reason": "" }
  ],
  "kubernetes": {
    "api_version": "v1.37.2+k3s1",
    "mesh": "namespace.sidecar-injector.istio.io",
    "placement": [ { "role": "regionserver", "index": 0, "pod": "regionserver-0",
      "node": "k3d-px-agent-0" } ],
    "registry_digests": [ { "image_ref": "phoenix-harness:local", "digest": "sha256:..." } ]
  }
}
```

| Member | Source | Meaning |
|---|---|---|
| `bundle_format_version` | `PB_FORMAT_VERSION` | the schema version of this bundle |
| `run` | `run` and `context` rows, `report/run-summary.tsv` | the run identity and final result |
| `versions` | `cluster/topology.env`, `cluster/services.tsv` | the complete cluster version set |
| `images` | `cluster/images.tsv` | the container image metadata of each instance |
| `tables` | `tables.tsv` | the effective `UPDATE_CACHE_FREQUENCY` of each table |
| `quiet_host` | the `quiet` result and `contamination` rows | host quiescence state and tags |
| `sizing` | `cluster/topology.env`, `cluster/sizing.tsv` | the cluster sizing metadata, or null |
| `breach` | `breach.tsv` | the relative path of the breach sample, or null |
| `anomaly` | `abort`, `diff`, `term`, `oom` rows | every unplanned change and its evidence |
| `stages` | `stages.tsv` | every closed stage anchor and its time window |
| `steady` | `stages.tsv`, `metrics/aggregate.tsv` | each steady-state window and its metrics |
| `disruptions` | `disrupt` and `recover` rows | each disruption and its recovery outcome |
| `artifacts` | `pb_artifact_rows` | the complete file inventory of the bundle |
| `kubernetes` | `version`, `preflight`, `instance` pre rows, `cluster/images.tsv` | for k8s runs |

`run.started_ms` is the timestamp of the first `px-run` milestone, `run.ended_ms` is when the manifest is written, and `run.result` is the merged outcome from `px-report`. `quiet_host.state` comes from the `quiet` result row (defaulting to `unknown`), and `quiet_host.tags` lists all contamination causes (an empty array means time evidence is clean). Each entry in `artifacts` has a status of `present`, `missing`, `skipped`, or `unavailable`.

**The sizing member.** Set to `null` when the bundle has no `cluster/sizing.tsv`. Otherwise: `table` is `PX_RUN_CLASS` from `topology.env` (so a measurement run on a validation cluster reports `validation`); `backend` is the `backend` entry from `sizing.tsv`; `mem_mib` is `PX_TOPOLOGY_MEM_MIB`; `overrides` lists the variable names in `PX_SIZING_OVERRIDES`; and `digest` is `PX_SIZING_DIGEST`. Two runs share the same cluster sizing if and only if their digests match. Because the host file sets the sizing of both run classes, a validation cluster and a measurement cluster rendered with identical settings share the same digest and differ only in `table`. The digest covers the name of the host file, so `docker/env/host-24g.env` and `docker/env/host-48g.env` give different digests. A sizing departure produces a new digest and lists the changed variables under `overrides`. For example, the one node shape (`-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1`) lists those three names. Both sides of a timing comparison must therefore use the same host file and the same departures.

**The kubernetes member.** Included only for runs on the Kubernetes backend, leaving Compose manifests unchanged. `api_version` holds the `api_server` value from the pre-run version rows, and `placement` records the pod and node for each instance in the pre-run snapshot. The optional `mesh` field records the Istio sidecar injector webhook from the `mesh_injector ok` preflight row during cluster bring-up; runs on flat deployments or clusters not brought up via `px-cluster up` omit `mesh`, so a bundle never reports a service mesh that preflight did not verify. Bundle validation does not inspect `mesh`. `registry_digests` lists each image reference from `cluster/images.tsv` once with the trailing `sha256` digest of its image ID, capturing the digest resolved by the nodes (the registry digest for a pulled image or the content digest for an imported one).

**The anomaly member.** Set to `null` when no instance changed state without a planned action (matching anomaly flag `no` in the `result` row of `run-record.tsv`). Otherwise it has the shape:

```json
"anomaly": {
  "aborted": true, "abort_ms": 1795194683000,
  "instances": [
    { "role": "regionserver", "index": 0, "change": "went from running to exited",
      "restarts_before": 0, "restarts_after": 0, "termination_reason": "oom",
      "exit_code": 137, "oom": true }
  ]
}
```

`aborted` is `true` if an `abort` row stopped `prepare` or `run`, and `abort_ms` is the timestamp of the first `abort` row (or `null` if none). `instances` has one entry per instance named in an `abort` row or in an `unplanned` or `vanished` `diff` row, carrying the change text from the `abort` row (or `diff` row), before/after restart counts from `diff`, termination reason and exit code from `term`, and out-of-memory flag from `oom`. Missing attributes default to `""` or `null`. The `cluster.restart` check reports the same fields in its verdict detail.

**The steady window.** `steady` has one entry per `steady@` anchor. Its `metrics` object always lists the five steady-state metric keys (`query_latency.p50_ms`, `query_latency.p99_ms`, `query_errors`, `offered_rate`, and `achieved_qps`), each set to `null` or to the final aggregate record for that key and anchor with its value and observation window. The sixth steady-state metric is recorded in `disruptions[].mttr_seconds`.

**Recovery time.** For each disruption, `mttr_seconds` is `(recovered_ms - injected_ms) / 1000` formatted to three decimal places, or `null` if the recovery gate did not pass. `injected_ms` is recorded immediately before the substrate disruption call. Before injecting a disruption, `px-run` reads the baseline online region count by summing `regionCount` across RegionServers via `px-region-count` inside `client` 0. Right after a restart or rebalance, a RegionServer can respond before publishing `regionCount`, so a failed read means the server is not ready yet; `px-run` retries the read within `PX_TIMEOUT_READY` and the active verb time bound. If the read still fails when that bound expires, no disruption is injected and the disruption state is `fail`. A resume skips this read because a paused server cannot respond, reusing the baseline count captured before the pause. `recovered_ms` is recorded when `px-run`'s recovery gate passes three checks in order: any killed RegionServer is restarted via drain-aware restart, every configured instance reports ready, and the summed online region count returns to the pre-disruption baseline. Because the region-count wait shares the remainder of the post-restart `PX_TIMEOUT_READY` budget, one disruption takes at most one `PX_TIMEOUT_DRAIN` and two `PX_TIMEOUT_READY` intervals. The readiness wait runs as a series of 1 s barrier waits. Before each barrier wait, before each region-count read, and again after observing a full region count, the gate checks the disrupted instance's state: if the instance has exited with any code or is absent, the gate stops immediately with state `fail`, because a terminated server cannot restore online regions. Because the readiness barrier waits only for instances not yet seen ready and the backend treats an exit code of 0 as ready, a single long barrier wait would miss an instance that exits after being seen ready while another instance remains unready (as the master does when a RegionServer aborts). An instance that exits with a non-zero code while a barrier wait is watching it also ends the gate immediately with the barrier's diagnostic message. If restart or readiness times out, recovery state is `timeout`; if the online region count has not returned to baseline when the bound expires, recovery state is `fail` with both counts in the diagnostic message. A disruption firing while a verb runs shares that verb's deadline (the combined `prepare` and `run` budget), so each recovery step gets at most the time left in the verb budget; any step cut short by that deadline enters `timeout`, ends the verb at its deadline with exit code 4, and makes `px-run` exit 4. `mttr_seconds` therefore measures the full time until the server is back and every region is online. The recovery gate does not read `ritCount` (which can lag by up to a minute) and excludes rebalancing because a rejoined server can serve traffic before regions rebalance. A kill action must target a RegionServer (the role with drain label `regionmover`) with mode `hard`, because only drain-aware restart brings a killed instance back and a deleted instance cannot be restarted; `px-run` rejects any other kill configuration with exit code 2 before any verb runs. `cluster.recovery` compares `mttr_seconds` against `recovery.seconds.max`.

**A pause.** A `signal` disruption sending `STOP` or `TSTP` pauses the target instance's daemon JVM (`sb_signal` in [backends.md](backends.md)), and the JVM cannot recover while paused. Its recovery gate is deferred until the next scheduled `signal` `CONT` resumes the same instance. That recovery gate runs after the `CONT` and writes a `recover` row for both the `CONT` and each pause entry it ends, measured from each entry's own injection timestamp; a pause's `mttr_seconds` covers the full span from the initial `STOP` until the server is live and every region is back online after the `CONT`. If the `run` verb ends while an instance is still paused, `px-run` sends `CONT` itself as a planned action, writes an `action` row, and runs the recovery gate for the pause. On an abnormal exit, `px-run` sends `CONT` without running the gate or writing a record row so no instance is left paused after `px-run` exits. A `STOP` or `TSTP` whose post-signal state check failed after the signal was sent may still leave the JVM stopped and is tracked as a pause too: its disruption state is `fail` and it gets no recovery gate or `recover` row, yet the following `CONT` from the schedule or from `px-run` is still sent to it. No other disruption may run between a pause and its resuming `CONT`, because another entry's baseline region read and recovery gate would block on the paused server and delay the `CONT`; any other entry that triggers in that window injects nothing and is recorded with state `fail`. Pausing a server longer than its ZooKeeper session timeout causes the master to expire the server as dead, forcing the daemon to abort on resume and failing the recovery gate. Because the container image bounds the ZooKeeper session timeout to at most 40 s, a schedule that pauses a server must deliver `CONT` less than 25 s after `STOP`.

## Validation

`px-bundle validate [BUNDLE]` validates a result bundle offline without a driver or cluster. `BUNDLE` is a directory path or a run id under `$PX_OUT/runs`, defaulting to the newest finished bundle, and must resolve inside `PX_OUT`. Output is one TSV row per check (`check status detail`, where status is `ok`, `fail`, or `skip`) followed by `result ok|fail CODE BUNDLE`. Exit codes: 0 if all checks pass, 1 if any check fails, 2 on usage error or a path outside `PX_OUT`, and 6 if the bundle does not exist or no finished bundle exists. Validation checks:

1. `manifest.json` exists and is a single valid JSON document.
2. `bundle_format_version` is present and equals `PB_FORMAT_VERSION`.
3. `run.id` matches the bundle directory name and conforms to the run-id grammar.
4. `run.class` is `validation` or `measurement`, and `run.backend` is non-empty.
5. `versions`, `images`, `tables`, and `quiet_host.tags` exist with the right types; each `images` entry has `image_id`; each `tables` entry has `update_cache_frequency`; and `anomaly` is `null` or an object with `aborted`, `abort_ms`, and at least one `instances` entry containing all fields shown above. A `k8s` bundle with a scope also requires non-empty `kubernetes.api_version`, non-empty `kubernetes.placement` where each entry names its node, and non-empty `kubernetes.registry_digests` where each digest matches `sha256:<64 hex>`, emitting one check row each for `kubernetes.api_version`, `kubernetes.placement`, and `kubernetes.registry_digests` (Compose bundles emit none of these rows). `sizing` must be `null` when `cluster/sizing.tsv` is absent, and otherwise an object with string fields `table`, `backend`, and `digest`, numeric `mem_mib`, and array `overrides`, with `digest` matching the value recomputed from `cluster/sizing.tsv`.
6. `steady` has at least one `steady@` entry with a closed window. Each entry has a name and integer `start_ms` and `end_ms` with `end_ms >= start_ms` (naming the specific defect when invalid). Each entry has all five steady-state metric keys, and every non-`null` metric lies within its enclosing anchor window (`start_ms` at or after anchor start, `end_ms` at or before anchor end).
7. `disruptions` is present and every entry has `mttr_seconds`.
8. No entry in `stages` is left open.
9. Every required path is present, and every absent optional path is reported as a `skip` row.
10. The saved driver `describe.json` passes `pb_describe_load`.
11. Every metric export row has ten fields, a valid metric class, a numeric value, a `run_class` matching the manifest, and `contamination` set to `none` on a clean run. Every row in `verdicts.tsv` has a valid severity and evidence class.
12. Every row in `metrics/index.tsv` has five fields, a collector name from `PB_COLLECTORS`, a status of `ok`, `skip`, or `fail`, and (when status is `ok`) a valid relative path inside the bundle. Rule 9 fails validation if the file named by an `ok` row is missing; an absent index file is reported as a `skip` row.
13. No bundle file holds the PEM marker of a private key (`-----BEGIN [A-Z ]*PRIVATE KEY-----`) or a Hadoop site property whose name holds `password` in any case. No harness step copies key material or a site file password into a bundle, so a hit means a leak. Each of the two `secrets` rows names the count and the first path of its hits, and never the matched text.

`px-bundle write BUNDLE` writes `manifest.json` via `pb_manifest_write`. It exits 0 on success, 1 if the write fails, 2 on usage error or a path outside `PX_OUT`, and 6 if the bundle directory is missing. `write` requires an explicit bundle operand, and no subcommand reads `PX_RUN_DIR`.

## Verdict severity

Every verdict carries one severity from the ordered scale in `suites/lib/common.sh`:

```text
PASS  <  SKIP  <  ADVISORY  <  FAIL  <  ERROR
```

| Severity | Meaning | Fails the run |
|---|---|---|
| `PASS` | the check invariant held | no |
| `SKIP` | the check could not run for a stated reason, or an item was unavailable | no |
| `ADVISORY` | the check did not hold, but its timing evidence is not authoritative | no |
| `FAIL` | the check did not hold, and its evidence is authoritative | yes |
| `ERROR` | the harness or the infrastructure failed, so the run result cannot be trusted | yes |

`ERROR` is reserved for harness or infrastructure faults: an unplanned restart, an unexpected container exit or OOM kill, a driver returning exit code 2 or 3, or a check script that failed to run. This keeps cluster and harness anomalies separate from workload failures and aligns with exit code 3. Because `SKIP` sits below `ADVISORY`, a missing optional artifact never hides an advisory verdict.

`px-report [BUNDLE]` merges a run's verdict rows in four steps. `BUNDLE` is a directory path or run id under `$PX_OUT/runs` resolving inside `PX_OUT`; when omitted, `px-report` reads the newest finished bundle unless `--verdict` gives explicit verdict files to merge, in which case only those streams are evaluated. When reading a bundle, `px-report` regenerates `report/` from all merged streams (including any extra `--verdict` files), while `manifest.json` keeps the original run result.

1. **Collect.** Read the bundle's `verdicts.tsv` and every `--verdict FILE`. Any row with an unknown severity or evidence class becomes `ERROR` with an explanation.
2. **Demote.** Demote any `duration`-class `FAIL` row to `ADVISORY` unless time evidence is authoritative (`run_class` is `measurement` and the run has no `contamination` row). Count, share, and functional checks do not change, and no rule raises a severity. `pb_effective_severity` implements this step.
3. **Join.** The run result is the highest effective severity across all rows. A run with no verdict rows, or with only `SKIP` rows, gets `INCONCLUSIVE` (a run result, never a row severity).
4. **Write.** When reading a bundle, write the three report tables below. Print the effective verdict rows to stdout followed by `result <result> <exit code> <bundle>` (using `-` when no bundle was read).

`px-report` exits 0 for `PASS`, `SKIP`, and `ADVISORY`; 1 for `FAIL` and `INCONCLUSIVE`; 3 for `ERROR`; 2 for usage errors, a path outside `PX_OUT`, or an unreadable record; and 6 if the bundle is absent, no finished bundle exists, or `run-record.tsv` is missing. When merging standalone verdict streams without a bundle, it reads run class and contamination from `PX_RUN_CLASS` and `PX_CONTAMINATION`.

### The report files

* `report/verdicts.tsv`: columns `check severity class source detail written`, with effective severity in column 2 and original written severity in the last column. `px-suite` reads the worst severity from this file for driver tests.
* `report/run-summary.tsv`: one summary row under header `run_id class backend driver suite test result rows pass skip advisory fail error contamination sizing`, where `sizing` is `PX_SIZING_DIGEST` (or `-` if absent), so multi-sizing suites can show each run's digest.
* `report/cluster-summary.tsv`: one row per pre-run snapshot instance under header `role index image_id state_pre state_post restarts_pre restarts_post change oom`, built from `instance`, `restart`, `diff`, and `oom` rows plus `cluster/images.tsv`. Contains only the header when there are no cluster instances.
* `report/traces.tsv`: written only for a bundle with `traces/index.tsv`. It holds the ten slowest traces of the index under header `rank trace_id duration_ms root_name services regionserver`. `services` lists the services of the span file `traces/spans/<id>.json`, and `regionserver` is `yes` when `hbase-regionserver` is one of them. Both are `-` for a trace without a span file. `px-report` also prints these rows on stderr, so its stdout keeps only the verdict rows and the result row.

## The cluster checks

`suites/check-cluster.sh` runs after the `report` verb while the cluster is still up. It loads the threshold set merged by `px-run`, runs the built-in subjects in `suites/checks/cluster.sh` and the steady-state checks in `suites/checks/steady.sh`, and then runs the check scripts of each enabled plug-in, appending verdict rows to the bundle. `px-run` invokes it automatically for any cluster run. Each plug-in check script has a timeout of `PX_TIMEOUT_VERB`, while `px-run` bounds all of `suites/check-cluster.sh` to twice `PX_TIMEOUT_VERB` (one combined budget covering the nine cluster subjects of the harness, the two steady state checks, and the check scripts of all plug-ins). If that budget expires, remaining checks are skipped and `px-run` writes a `cluster.checks ERROR` verdict with `exit 124`.

**Thresholds.** Baseline thresholds live in `suites/thresholds.properties` as `key=value` lines; no check script hardcodes a threshold literal. An enabled plug-in's `thresholds` hook may emit `key=value` lines that override existing keys or add new ones without altering other keys. Run configuration can also override keys via `PX_THRESHOLD_<KEY>` (the key uppercased with dots replaced by underscores, such as `PX_THRESHOLD_LOG_WARNINGS_MAX=5`). Precedence runs from lowest to highest: the base properties file, run-class, `--config`, or backend default files (`k8s/env/k8s.env` sets the Kubernetes recovery bound), plug-in `thresholds` hooks in `PX_PLUGINS` order, and explicit operator values from the environment or `px-run -e`. A plug-in thus overrides run-class and backend defaults (matching the config loader), while explicit operator values win over everything. Any `PX_THRESHOLD_<KEY>` matching no key in the base file or enabled plug-ins is rejected as a usage error so typos never silently fall back to defaults. `px-run` resolves the threshold set once before the first verb (including in `-n` dry runs): an unknown variable or a line not matching `key=number` exits 2 before doing any work, and a failing `thresholds` hook exits 1. The merged thresholds are written to `thresholds.properties` in the bundle, and `PX_THRESHOLDS_FILE` points `suites/check-cluster.sh` and each check script to that file; only when `suites/check-cluster.sh` is run directly with `PX_THRESHOLDS_FILE` unset does it merge thresholds itself. Because the log check archives daemon logs before reading thresholds, a missing log threshold leaves the log archive intact. `sx_threshold key` looks up one threshold and exits 6 if missing, causing the calling check to record an `ERROR` verdict.

| Key | Default | Subject |
|---|---|---|
| `wrapper.terminations.max` | 0 | verbs terminated by `px-run` at a time limit or by a signal |
| `restart.unplanned.max` | 0 | unplanned restarts, unexpected exits, and vanished instances |
| `oom.kills.max` | 0 | out-of-memory container kills |
| `oom.peak_pct.max` | 95 | peak memory usage of an instance as a percentage of its limit |
| `log.errors.max` | 0 | `ERROR` and `FATAL` lines in the daemon instance logs |
| `log.warnings.max` | 100 | `WARN` lines in the daemon instance logs |
| `gc.pause_ms.max` | 1000 | longest garbage-collection pause of any JVM instance, in milliseconds |
| `gc.full.max` | 0 | G1 full collections and evacuation failures during the timed windows |
| `cpu.saturation_pct.max` | 90 | minimum CPU share, in %, for a `cluster.resources` shortfall |
| `recovery.seconds.max` | 120 | maximum MTTR per disruption, in seconds (230 on Kubernetes) |
| `post_recovery.faults.max` | 0 | readiness or probe faults remaining after the final recovery |
| `steady.p99_ms.max` | 1000 | highest `query_latency.p99_ms` of any steady window, in ms |
| `steady.attainment_pct.min` | 90 | lowest `achieved_qps` of a window, as a % of `offered_rate` |

**The nine subjects.** Each cluster subject of the harness writes one or more verdict rows with source `check:cluster`:

| Check | Evidence | Over the threshold | Class |
|---|---|---|---|
| `cluster.wrapper` | `verb` rows with timed_out set or an exit code above 128 | `FAIL` | none |
| `cluster.restart` | `diff` `unplanned` and `vanished`, `abort`, live counts | `ERROR` | count |
| `cluster.oom` | `oom`, `sb_oom_killed`, all `sample` peaks | kill `ERROR`, peak `FAIL` | count |
| `cluster.log` | `sb_logs` output since run start | errors `FAIL`, warnings `ADVISORY` | count |
| `cluster.trace` | `trace-agent.env` and the daemon log of each HBase server | `FAIL` | count |
| `cluster.gc` | the GC log of each JVM instance retrieved via `sb_copy_out` | `FAIL` | duration |
| `cluster.resources` | `cluster.oom`, the GC logs, and container samples | `ADVISORY` | none |
| `cluster.recovery` | `disrupt`, `action`, `recover` rows | `FAIL`, and `fail` or `missed` | none |
| `cluster.post_recovery` | readiness and bootstrap probe checks after recovery | `FAIL` | count |

`cluster.trace` runs when `cluster/topology.env` holds `PX_TRACE=1`, and it writes `SKIP` on any other cluster. For each HBase Master and RegionServer it copies `trace-agent.env` from the log directory into `logs/trace-agent/<role>-<index>.env`. That file must name the agent path `/opt/px-tools/trace/opentelemetry-javaagent.jar`, the sampler `parentbased_always_off`, the executors instrumentation and the service name of the role (`hbase-master` or `hbase-regionserver`). The daemon log must also hold `-javaagent:/opt/px-tools/trace/opentelemetry-javaagent.jar` in the JVM arguments that HBase logs at startup, because `bin/hbase` falls back to the agent in its own `lib/trace` when the configured path does not exist. A missing file, a wrong setting or a log without that argument gives `FAIL`, and the detail names each instance and fault.

Any subject lacking applicable evidence writes `SKIP` with the reason (no cluster, no disruption, no GC log, etc.). `cluster.recovery` emits `FAIL` for any `fail` (failed injection) or `missed` disruption or when recovery time exceeds the threshold; it emits `SKIP` only when no disruption is `ok`, `fail`, or `missed` (`skip` or unfired entries give no recovery evidence). `cluster.restart` also compares each instance's live `sb_restart_count` against its post-run snapshot count (or pre-run count if post-run is absent), reporting any post-snapshot increase not already covered by an anomaly row as "restart count A to B after the post-run snapshot". For each instance counted by `cluster.restart` or `cluster.oom`, the check fetches the previous container log via `sb_logs ... previous=1` into `logs/instance/<role>-<index>.previous.log` and names it in the verdict detail, or notes `no previous log of <role>/<index>, exit N` when unavailable (exit 5 on Compose, or 6 when no previous container exists). `cluster.log` saves each daemon log in `logs/instance/`, and `cluster.gc` saves each GC log in `logs/gc/`. When a planned action covered an instance, `cluster.log` still archives its log but excludes its lines from error and warning counts. It also excludes any line logged by any instance during a disruption's recovery window (from the injection timestamp to the `recover` row's recovery timestamp, with 2 s of slack at each end), because an intentional fault causes peer instances to log expected errors such as a DataNode whose write pipeline from a killed RegionServer breaks. Each line's timestamp comes from its leading UTC date and time. Lines logged after the recovery window are counted as usual, and `cluster.post_recovery` checks for any remaining faults. Because instances in the `pherf` group of `cluster/services.tsv` (the Distributed Pherf controller and agents) act as the load generator rather than cluster daemons, `cluster.log` archives their logs without counting their lines and notes them in the verdict detail as `load generator, kept and not counted`, while the restart, OOM, and container checks still monitor them. The `traceserver` instance is a harness service and not part of the cluster under test, so `cluster.log` also archives its log without counting its lines and notes it as `trace server, kept and not counted`. The trace collector checks that log for store failures instead. `cluster.log` also excludes known benign server log lines matching an entry in `suites/log-allow.txt`, and the verdict detail lists each matched entry (for example `1 allowed: hbase-dispatcher-delayqueue`). Each allowlist entry defines a unique `id`, a log `level`, the exact `logger` name as formatted by the container image layout (the last two components of the class name right after the thread name), an awk regular expression `message` matched against the text after `<logger>:` and the space that follows it, a per-instance `max` count of at least 1, an inclusive `release` version range for `hbase` or `hadoop`, and a `reason` with a supporting reference. An entry allows at most `max` matching lines in one instance's log; any additional matching lines are counted as ordinary log lines and noted in the detail as `over the max of the allow list, counted: <id>`, since a benign message repeating excessively can indicate a real fault. An entry applies only when the active release in `cluster/topology.env` (`PX_DIST_HBASE_VERSION` or `PX_DIST_HADOOP_VERSION`) falls in its declared version range, so the message is counted again on newer releases until a review extends the range. The same message text under a different logger or severity level is still counted. Only the harness owns this allowlist; plug-ins cannot extend it. For each affected instance, `cluster.restart` reports the state change, restart counts, termination reason, exit code, and OOM flag matching `manifest.json`'s `anomaly` member.

`cluster.oom` evaluates peak memory per role against its limit across both `pre`/`post` snapshots and continuous health-monitor samples copied by `px-run` as `monitor`-phase `sample` rows. If no monitor samples exist, the verdict detail notes that the peak came from boundary snapshots alone. `cluster.gc` parses pause times from `$PX_LOG_DIR/gc-<role>-<index>.log`. Because all roles in the image share one `PX_LOG_DIR` `ENV` value, `cluster.gc` reads that path once from `client` 0 via `sb_exec` and copies each JVM's GC log with `sb_copy_out`; every backend must keep one shared `PX_LOG_DIR` across roles. Only lines inside the run window (from the first `stage` row to `snapshot_post`) are counted. The container image prefixes each GC log line with a UTC timestamp (`-Xlog:...:time,uptime,level,tags`); lines without that prefix are retained because their timestamp cannot be determined.

**The resources subject.** `cluster.resources` checks whether the run's own evidence shows a resource shortfall during its timed windows (each closed `steady@` window, or `verb@run` when there are no steady windows). Under `validation`, whose timing is never authoritative, it writes `SKIP`. Under `measurement`, it evaluates three signals:

| Signal | Evidence | Shortfall |
|---|---|---|
| S1 memory | same run's `cluster.oom` row, with a peak from a limited sample | `FAIL` or `ERROR` |
| S2 heap | `Pause Full`, `To-space exhausted`, and `Evacuation Failure` lines in `logs/gc/` | above `gc.full.max` |
| S3a engine CPU | total `cpu_pct` in `metrics/container/` | at or above `cpu.saturation_pct.max` |
| S3b CPU limit | `cpu_pct` vs `cluster/sizing.tsv` limit | at or above `cpu.saturation_pct.max` |

S3a computes the mean across sampling passes of summed `cpu_pct` in `metrics/container/` as a share of engine processors x 100 (`engine_cpus` from preflight on Compose, or `node_cpus` of the largest node on px-k3d where nodes share one engine) and applies on local-host runs (Compose and local px-k3d) rather than remote targets. On Kubernetes, S3b computes the mean `cpu_pct` x 10 of each non-RegionServer container as a share of its `cluster/sizing.tsv` millicores. Evaluating S3 requires a container sample for every instance in `cluster/services.tsv` outside an inactive on-demand group, so runs that restrict collectors with `--targets` have a coverage gap; on Kubernetes, S3b also needs a sample in each window for every evaluated container with a CPU limit. Because RegionServers are the system under test, their CPU usage is the measured workload rather than a shortfall, and GC pause duration is checked by `cluster.gc`. The verdict is `ADVISORY` (naming the signal, instance, value, window, and threshold) if any signal trips, `SKIP` (naming the missing evidence) if a signal cannot be evaluated, and `PASS` with observed values otherwise. On a measurement run, `px-run` turns any outcome other than `PASS` (including a missing row) into the `sizing` contamination cause, so only `PASS` leaves time evidence authoritative. S1 hides nothing because a `cluster.oom` `FAIL` or `ERROR` still fails the run, while S2 and S3 can demote a performance regression they trigger (such as a heap leak) while naming the resource shortfall in the verdict detail. Because the Pherf tier writes no harness GC log, it is checked under S1 and S3.

`cluster.post_recovery` runs only when a disruption was injected: it verifies that every configured instance outside an intentionally stopped group is running and ready, and runs `px-bootstrap-probe` inside `client` 0 via `sb_exec` (passing `--yarn` when the `yarn` group is active).

No check ever launches a JVM inside a daemon container (for example, running `hbase hbck` inside the master container can push a tightly sized daemon past its memory limit). Any check that needs a client tool runs it inside `client` 0.

**Steady-state checks.** `suites/checks/steady.sh` writes two `duration`-class verdict rows with source `check:steady`, so `px-report` demotes a `FAIL` on either row to `ADVISORY` unless time evidence is authoritative. Each check evaluates the final aggregate metric for its key within each `steady@` anchor:

| Check | Evidence | Over the threshold |
|---|---|---|
| `steady.query_latency.p99_ms` | `query_latency.p99_ms` per window | above `steady.p99_ms.max` |
| `steady.attainment` | `achieved_qps` as % of `offered_rate` | below `steady.attainment_pct.min` |

Either check writes `SKIP` with a reason when no steady window records its keys (for example, when a driver declares them unsupported). A bundle whose only threshold failures are these two rows still passes under `validation` and on a contaminated host.

By contrast, `cluster.recovery` has class `none` and is never demoted. Its two-minute upper bound acts as a structural liveness gate across both run classes and on any host, leaving a wide margin above the typical 40 to 70 second recovery time rather than acting as a tight timing benchmark. On Kubernetes, the 230 s bound accounts for the extra time pod CPU limits add to a drain-aware restart, as derived in `k8s/env/k8s.env`.

**Plug-in checks.** See "Check scripts" in `docs/PLUGINS.md`. A plug-in check writes verdict rows with `sx_verdict_row` and may record aggregate metrics with `pb_metric`. Any plug-in check that exits non-zero causes the runner to append an `ERROR` row under `plugin.<id>.<name>`.

`suites/check-cluster.sh` exits 0 when every check script ran, 1 when any check script failed to run, 2 on usage errors (such as an unset `PX_RUN_DIR` or a malformed threshold line), and 6 when a `--config` file passed by `px-run` is absent. Because `px-run` passes its `--config` files to the script, each threshold resolves with its expected configuration origin.
