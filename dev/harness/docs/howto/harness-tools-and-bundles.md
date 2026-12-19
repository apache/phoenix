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

# Harness tools and result bundles

This reference covers the harness front-door commands, the structure of the result bundle produced by each run, and how to interpret verdicts and exit codes. It also describes how the Pherf driver forwards scenarios and options, how to launch the Distributed Pherf fleet tier and YARN on demand when a workload requires them, how to run workloads on the 48 GiB host, and how to diagnose a failed run or cluster bring-up. You can consult individual sections as referenced by a task guide, or read the document end to end in about 15 minutes for a complete overview of the toolset. For help choosing a guide for your task and configuring the shared environment (PATH, PX_OUT, JDK 17, Maven, Docker), see [the hub](README.md); for the rules that govern whether a timing measurement counts as authoritative, see [Plan a trustworthy measurement](measurement-protocol.md). Command outputs that require no cluster are verbatim, whereas live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and the 48 GiB figures are estimates pending execution on that host. Run all commands from the root of the Phoenix checkout:

```sh
HOWTO="$PX_OUT/howto/harness-tools-and-bundles"
mkdir -p "$HOWTO"
```

## The command map

All harness operations go through seven front-door entry points in `dev/harness/bin`, and task guides never invoke internal scripts under `scripts/` directly:

| Command | Use it to | What you will type |
|---|---|---|
| `px-cluster` | build the images, bring up, inspect and tear down the one cluster on the host | `build [--tree DIR]`, `up [--keep]`, `status [ROLE [INDEX]]`, `config [PATTERN...]`, `exec ROLE INDEX -- COMMAND`, `logs ROLE INDEX [--previous]`, `endpoint ROLE INDEX PORT`, `scale ROLE COUNT`, `group start\|stop\|status GROUP`, `down` |
| `px-run` | run one test: one driver against the cluster, one result bundle | `px-run DRIVER [--disrupt SPEC] [--collect LIST] [-- DRIVER-ARGUMENT...]`; drivers `psql`, `pherf`, `pherf-distributed`, `java-main` |
| `px-suite` | run a declarative suite file as one session of tests | `px-suite SUITE [--only IDS] [--skip IDS] [--continue-on-failure]`; shipped suites `smoke`, `functional`, `fleet`, `fleet-ab`, `fleet-rww`, `fleet-rules` |
| `px-pherf` | start, check and stop the Distributed Pherf tier, and run a suite on it | `start`, `status`, `scale COUNT`, `run SUITE`, `stop` |
| `px-collect` | start profilers and samplers by hand, outside `px-run` | `start [--collect LIST] [--targets LIST]`, `stop`, `list` |
| `px-bundle` | read and check a result bundle, and analyze replicate sets | `validate [BUNDLE]`, `metrics [BUNDLE] [ANCHOR [KEY...]]`, `verdicts [BUNDLE] [CHECK...]`, `analyze SET [SET]` |
| `px-report` | merge the verdicts of one bundle again and print its result | `px-report [BUNDLE]` |

The `px-cluster kill`, `signal`, and `restart` subcommands perform planned disruption actions during fault-injection tests (see [Survive faults and restarts](survive-faults-and-restarts.md)), while `px-cluster matrix` and `push` are documented in the [harness README](../../README.md#commands).

- Every command and subcommand accepts `--help`, which lists its supported options and exit codes. The guides write arguments in the standard help order, `CMD SUBCOMMAND [OPERAND...] [option...]`, using long option names (`--dry-run` rather than `-n`).
- Passing `--dry-run` to `px-cluster up`, `px-pherf start`, `px-pherf run`, `px-run`, or `px-suite` prints the execution plan without modifying state; on `up`, it executes the complete read-only preflight check.
- Configuration overrides use a single uniform syntax: pass `-e NAME=VALUE` for individual variables or `--config FILE` for a file of assignments (which is repeatable, with earlier files taking precedence over later ones and `-e` overriding all files). File paths resolve relative to the current working directory, so from the repository root a host file is written as `dev/harness/docker/env/host-24g.env`. Running `px-cluster config NAME` prints a setting's effective value and its origin.
- Every command that renders or brings up a cluster needs one host file: pass `--config dev/harness/docker/env/host-24g.env` on the small host, or `host-48g.env` on the large host. Without one, the command exits with code 2 and names both files. See [the host files](../../README.md#the-host-files).
- Running `px-cluster up` persists the active cluster record; every subsequent command inherits the run class, the host sizing, `--config` files, and `-e` values from that record, so later commands never repeat them.
- Workflows rely on captured handles rather than filesystem discovery: `px-run` prints the bundle path on stdout so you can capture it with `RUN="$(px-run ...)"`, and `px-suite` prints one row per test with the bundle path in column 7 followed by a closing `result` row containing the session directory; never list `$PX_OUT` to locate a run.
- Only one cluster may exist on a host at a time: a second `up` fails with exit code 2, and an existing cluster belonging to another backend on the host fails with exit code 3. Neither `px-run` nor `px-suite` tears down the cluster; finish your workflow with `px-cluster down` (which exits 0 even when no cluster is running), and in scripts register `trap 'px-cluster down' EXIT` immediately after `px-cluster up` returns 0.

## Preflight and memory_fit

Before starting any containers, `px-cluster up` verifies that the cluster's container memory limits fit within the container engine budget and aborts the bring-up (exit 3) with the full memory breakdown if they do not. Passing `--dry-run` runs the exact same verification without starting anything, so run it first whenever you modify the cluster shape. The harness runs this same memory check again before `px-pherf start`, `px-cluster group start`, `px-cluster scale`, and any suite test that declares `requires: yarn`.

```sh
px-cluster up --class measurement --config dev/harness/docker/env/host-24g.env --dry-run
```

```text
... INFO  compose.gen.sh: rendered 12 services for cluster default, class measurement: 15616 MiB of
  container limits, 0 MiB of them on demand, into .../phoenix-harness/plan/...
...
memory:zookeeper     ok  1 x 768 MiB = 768 MiB
memory:namenode      ok  1 x 1536 MiB = 1536 MiB
memory:datanode      ok  3 x 1024 MiB = 3072 MiB
memory:hbase-master  ok  1 x 1024 MiB = 1024 MiB
memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
memory:client        ok  1 x 2048 MiB = 2048 MiB
memory:tooling       ok  1 x 512 MiB = 512 MiB
memory:setup         ok  1 x 512 MiB = 512 MiB
memory_fit           ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to
  spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096
  MiB (4.00 GiB)
...
cpus  ok  processors: 10 (host 10, engine 10), 8 required
result  ok  0  default
```

Each of the `compose.gen.sh` and `memory_fit` output rows is emitted as a single line and is wrapped here only for readability.

The memory budget equals the engine's total memory minus 4096 MiB of reserved headroom, which gives 19905 MiB on the 24 GiB engine that Docker Desktop reports as 24001 MiB (while px-k3d reserves a further 2304 MiB for k3s, leaving 17601 MiB). With `host-24g.env`, the default 3/3 shape requires 15616 MiB, leaving 4289 MiB (4.19 GiB) of spare capacity. `result ok 0` indicates that preflight succeeded, and the dry run exits with the exact status code that a live bring-up would return. On-demand role groups (the fleet tier and YARN) are counted in the budget from initial bring-up even while stopped. On the small host, the default shape with one of these groups requires 19712 MiB and fits only on Compose. The default shape with both groups requires 23808 MiB and is rejected:

```sh
px-cluster up --class measurement --config dev/harness/docker/env/host-24g.env \
  -e PX_PHERF=1 -e PX_YARN=1 --dry-run
```

```text
memory_fit  fail  the limits 23808 MiB (23.25 GiB) exceed the budget by 3902 MiB (3.81 GiB); the
  budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB
  (4.00 GiB)
result  fail  3  default
... ERROR px-cluster: up ends (exit 3, anomaly)
```

The `memory_fit` output row is emitted as a single line and is wrapped here only for readability.

Render one on-demand group at a time on the small host. The large host with `--config dev/harness/docker/env/host-48g.env` accommodates either group on both backends, but not both groups together (46336 MiB). See [what fits](../../README.md#what-fits) for the complete table of cluster shapes.

An exit code of 6 before preflight starts indicates either a missing container image (build it with `px-cluster build`) or a nonexistent `--config` file (whose path resolves relative to the current working directory).

While a cluster is running, the background host monitor samples free host memory every 30 s and tears the cluster down automatically if available memory falls below 1024 MiB (`PX_MONITOR_HOST_FREE_MIB`). Any active run then exits with code 3 and records `breach.tsv` in its bundle. Because `host-24g.env` leaves about 4 GiB of spare memory on Compose, and much less with an on-demand group, close other applications that use much memory before starting a long run.

## The result bundle

Each `px-run` execution creates one self-contained directory at `$PX_OUT/runs/<run-id>` and prints its path on stdout; because the run id combines a UTC timestamp with a four-character suffix, ids sort chronologically:

```sh
RUN="$(px-run pherf -- --scenario dev/harness/suites/pherf/px_functional_scenario.xml \
  --schema dev/harness/suites/pherf/px_functional_schema.sql)"
```

```text
... INFO  px-run: run 20261129T101503Z-k2m7 in .../phoenix-harness/runs/20261129T101503Z-k2m7
...
... INFO  px-run: run 20261129T101503Z-k2m7 ends at ADVISORY (exit 0, ok)
```

Diagnostic log lines go to stderr while the bundle path goes to stdout, and the cluster stays up.

| Path | What it holds |
|---|---|
| `manifest.json` | identity, run class, result, versions, images, sizing digest, contamination, and the `anomaly` member when an instance changed with no planned action |
| `report/` | the effective verdicts (`verdicts.tsv`), the run summary and the cluster summary, written by `px-report`, and `traces.tsv` (the ten slowest traces) when the trace collector ran |
| `verdicts.tsv` | the raw verdict stream from the driver, the checks and the plug-ins |
| `metrics/aggregate.tsv` and `metrics/timeline.tsv` | every metric record, with its run class and contamination tags |
| `thresholds.properties` | the check thresholds this run used |
| `cluster/` | `topology.env` (versions and topology), `sizing.tsv` (the sizing record), `images.tsv`, `services.tsv` |
| `drivers/<name>/` | the driver's own files, for example `drivers/pherf/results_HDR/` with `LATENCY_run.json` and `VERDICT_run.tsv` |
| `logs/` | `<verb>.log` for each driver verb, `px-run.log`, `instance/<role>-<index>.log` daemon logs, `gc/` |
| `profiles/`, `jfr/`, `metrics/hiccup/`, `jmx/counters.tsv`, `traces/`, `breach.tsv` | optional collector files when collectors ran, including the trace export in `traces/`, and `breach.tsv` after a host-monitor teardown |

Inspect a bundle through `px-bundle metrics` and `px-bundle verdicts` (which support shell globs on anchors, keys, and check names) rather than parsing its files directly; the only files you open directly are specific artifacts that have no reader subcommand, such as `jmx/counters.tsv`, a psql `drivers/psql/out/run-N.out`, `logs/*.log`, and the `anomaly` member of `manifest.json`. See [the result bundle reference](../bundle-format.md#layout) for the full specification of every path, column, and key.

```sh
px-bundle metrics "$RUN" 'op@query_*' pherf.operations pherf.latency.p99_us
```

```text
op@query_px_functional_count  pherf.operations      20       ops
op@query_px_functional_count  pherf.latency.p99_us  1035775  us
op@query_px_functional_scan   pherf.operations      20       ops
op@query_px_functional_scan   pherf.latency.p99_us  12615    us
```

Each output row reports the anchor, key, value, and unit; `op@query_px_functional_count` identifies one query of the scenario, and a reader exits with code 6 when no records match.

## Verdicts and the authority rule

Every check emits one verdict row carrying a severity level and an evidence class, and the overall result of the run equals the highest severity across all of its rows:

```text
PASS  <  SKIP  <  ADVISORY  <  FAIL  <  ERROR
```

- Only FAIL and ERROR cause a run to fail. SKIP indicates that a check had nothing to evaluate (for example, the psql driver records no per-operation latency); it is the normal outcome of many correct runs and outranks PASS, so a healthy run often concludes at SKIP.
- ERROR is reserved for failures in the harness or the underlying infrastructure (such as an unplanned restart, an out-of-memory kill, or a driver usage error), so the run cannot be used to evaluate your change.
- A run that produces no verdict rows, or only SKIP rows, is classified as INCONCLUSIVE, which fails the run (exit 1).
- The four evidence classes are `count`, `share`, `duration`, and `none` (functional). Under [the authority rule](measurement-protocol.md#the-authority-rule), a `duration` FAIL is demoted to ADVISORY unless the run executes in the measurement class on a quiet host with no contamination, whereas `count`, `share`, and functional rows remain authoritative on any host. Validation-class runs therefore establish functional correctness and count checks, not timing.

```sh
px-bundle verdicts "$RUN" cluster.restart steady.query_latency.p99_ms pherf.health.tail_latency
px-report "$RUN" | tail -n 1
```

```text
pherf.health.tail_latency  ADVISORY  duration  noisy host (pherf.verdict.noisyHost): FAIL reads as
  ADVISORY; 1 of 2 keys over the bounds p99 1000 ms, p99.9 5000 ms; worst query:px_functional:count
  p99 1035.775 ms, p99.9 1035.775 ms
cluster.restart              PASS      count     0 instances changed with no planned action;
restart.unplanned.max=0
steady.query_latency.p99_ms  ADVISORY  duration  steady@pherf has a p99 of 1035.775 ms;
  steady.p99_ms.max=1000
result  ADVISORY  0  .../phoenix-harness/runs/20261129T101503Z-k2m7
```

Each of the two ADVISORY rows and the `cluster.restart` row is emitted as a single line and is wrapped here only for readability.

Because the cold initial execution of the count query took approximately one second, both timing checks breached the 1000 ms p99 bound; under the validation class, both were demoted to ADVISORY, allowing the run to exit 0. Those same rows on a quiet measurement host would remain FAIL and cause the run to exit 1, whereas `cluster.restart` is a count check whose verdict holds on any host. The output columns report the check name, effective severity, evidence class, and detail; because `px-bundle verdicts` prints the effective severity, you should never inspect the raw `verdicts.tsv` directly, and `px-report` recomputes the merged rows from the bundle alone (see [Verdict severity](../bundle-format.md#verdict-severity) for the four merge steps).

## Thresholds

The cluster checks evaluate metrics against `dev/harness/suites/thresholds.properties` (which defines 13 keys, such as `steady.p99_ms.max=1000`, `recovery.seconds.max=120`, and `log.warnings.max=100`); you can override an individual key for a run with `-e PX_THRESHOLD_<KEY>=VALUE`, where `<KEY>` is the property name in uppercase with each `.` replaced by `_`. Thresholds are merged in order from the base file, followed by any run-class or `--config` file, then each enabled plug-in's `thresholds` hook, and finally the environment or `-e` options; the latest assignment of a key wins, and `px-run` writes the merged set into the bundle's `thresholds.properties` file:

```sh
px-run pherf -e PX_THRESHOLD_STEADY_P99_MS_MAX=50 --dry-run -- \
  --scenario dev/harness/suites/pherf/px_functional_scenario.xml \
  --schema dev/harness/suites/pherf/px_functional_schema.sql | grep threshold
```

```text
plan  thresholds  13 keys
plan  threshold   steady.p99_ms.max=50 from config:PX_THRESHOLD_STEADY_P99_MS_MAX
```

```sh
px-run pherf -e PX_THRESHOLD_STEADY_P99_MAX=50 --dry-run -- \
  --scenario dev/harness/suites/pherf/px_functional_scenario.xml
```

```text
... ERROR px-run: PX_THRESHOLD_STEADY_P99_MAX names no threshold key of the base file or of a
  plug-in
... ERROR px-run: px-run ends (exit 2, usage)
```

The first `ERROR` message is emitted as a single line and is wrapped here only for readability.

Running a dry run requires no active cluster; an override name that matches no declared key is rejected before any verb runs and produces no bundle (exit 2), ensuring that a typo never leaves the default threshold silently in force. See [the cluster checks](../bundle-format.md#the-cluster-checks) for the complete key table and [plug-in thresholds](../PLUGINS.md#thresholds) for instructions on adding custom keys.

## Exit codes

Every harness command uses a single shared exit-code vocabulary, and the final stderr line of any failing command concludes with `(exit N, name)` so that automated scripts can branch on the numeric code while human operators read the diagnostic line. For `px-run`, `px-suite`, `px-report`, and `px-pherf run`, the merged verdict determines the exit code: PASS, SKIP, and ADVISORY return 0, FAIL and INCONCLUSIVE return 1, and ERROR returns 3.

| Code | Name | Means | Do this |
|---|---|---|---|
| 0 | ok | PASS, SKIP or ADVISORY; or the command did what it should | go on; ADVISORY is a timing note, not evidence |
| 1 | failure | FAIL or INCONCLUSIVE; a failed build or check; a bundle that fails validation | read the FAIL rows of the bundle: your change or your workload |
| 2 | usage | a bad option or value, a misspelled threshold, an undeclared name under `--strict`, a cluster that is up already | fix the command; nothing ran |
| 3 | anomaly | the evidence cannot be trusted: an unplanned restart, exit or OOM kill, an ERROR verdict, a memory check failure, another cluster on the host, a host-monitor teardown | stop and look (see [Diagnose a failed run](#diagnose-a-failed-run)); do not retry blindly |
| 4 | timeout | a bounded wait expired; a busy host when the class requires a quiet one | find what was slow or busy, then rerun |
| 5 | unsupported | the backend or host lacks a capability or a tool | use another backend or install the tool |
| 6 | no such object | no cluster, image, bundle, suite, test, group or configuration file; or no metric or verdict matched | build, bring up or fix the name |

Without strict mode, a misspelled `PX_*` variable name is accepted as an unrecognized variable and ignored (leaving the default setting in force); every command accepts `--strict` to reject undeclared names, and `export PX_STRICT_CONFIG=1` enables strict checking across an entire script or CI job:

```sh
px-cluster config -e PX_RS_CUONT=3 --strict >/dev/null
```

```text
... ERROR px-cluster: undeclared name 'PX_RS_CUONT' from cli. Add it to lib/varnames.txt.
... ERROR px-cluster: config ends (exit 2, usage)
```

The exit status conventions for commands run via `px-cluster exec`, Pherf's internal exit codes, and the INT/TERM signal codes are documented in the [harness README](../../README.md#exit-codes) and the [driver contract](../driver-contract.md#exit-codes); for an example of an agent or CI job that branches on these codes, see [Let an agent validate its own change](agent-driven-performance-validation.md).

## The Pherf driver

Invoking `px-run pherf` runs a Pherf scenario on client 0, performing data loading during the prepare phase and executing queries during the run phase before collecting Pherf's latency report and health verdict into the result bundle; you pass it your scenario and schema files followed, after a second `--`, by any native Pherf options.

```text
--scenario FILE [--schema FILE]... [--properties FILE] [--scenario-name NAME] [--read-skew]
[-- PHERF_OPTION...]
```

```sh
RUN="$(px-run pherf -- --scenario dev/harness/suites/pherf/px_functional_scenario.xml \
  --schema dev/harness/suites/pherf/px_functional_schema.sql -- -connectionCache)"
```

- **Two `--` separators.** The first `--` ends the `px-run` options, while the second ends the driver options and forwards all remaining tokens to Pherf. Relative paths resolve against the current working directory, or against the suite file's directory when run inside a suite.
- **The lifecycle verbs.** The `prepare` verb applies the schema and loads data (`-l`, label `load`) within the `setup@load` window; `run` executes the query sets (`-q`, label `run`) within `steady@pherf`; `restore` drops every table created by a `CREATE TABLE` statement in a `--schema` file; and `report` reads only the artifact copies stored inside the bundle.
- **Schema files.** Put one SQL statement per file with no trailing semicolon, applied in file-name order; add a sorting prefix (`a-table.sql`, `b-index.sql`) so that each index is created after its base table. A scenario whose table is created by its own embedded DDL requires no `--schema` option, in which case `restore` drops no tables.
- **`--properties FILE`.** The supplied file is overlaid onto `phoenix-pherf/config/pherf.properties`, so it needs to list only the keys you wish to change. The driver appends four managed keys last: the results directory, the summary file, `pherf.verdict.noisyHost` (set to `true` on a contaminated run so that Pherf demotes its own timing verdicts as well), and `pherf.verdict.serverJmx` (populated only when `--read-skew` is passed).
- **Restricted or scoped options.** Passing `-label` fails with exit code 2 because the driver assigns verb labels itself; a `querySet` profile specified with an absolute path or a path that escapes the scenario directory via `..` also fails with exit code 2 (profiles must sit alongside the scenario file so the driver can stage them). The `-runDurationMs`, `-threadCount`, and `-targetRate` flags are forwarded only to the `run` verb, whereas every other option, including `-allowUnknownTags`, is passed to both `prepare` and `run`.
- **The validation gate.** The driver's host-side `validate` verb checks only that the referenced files exist and follow naming conventions (a `.xml` scenario containing a `<scenario>` element and `.sql` schema files whose names do not collide). Pherf's own XML and rule validator, the pre-run gate, executes during `prepare` against the live cluster; a gate failure records one FAIL row and exits with code 1, writing the detailed findings to `logs/prepare.log`:

```sh
px-bundle verdicts "$RUN" pherf.gate
```

```text
pherf.gate  FAIL  none  the Pherf pre-run gate refused the scenario files (exit 65), the findings
  are in logs/prepare.log
```

The `pherf.gate` output row is emitted as a single line and is wrapped here only for readability.

Before committing a full cluster run to a new scenario, see [Iterate on a scenario](iterate-on-a-scenario.md) and [Author a scenario](../../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md).

- **Where the outputs land.** Pherf's CSV and XML results land under `drivers/pherf/results/`, while `drivers/pherf/results_HDR/` holds the latency and verdict files (`LATENCY_run.json`, `LATENCY_run.hlog`, `VERDICT_run.tsv`, and their `_load` counterparts). Exported metrics include per-query records under `op@<kind>_<scenario>_<id>` (`pherf.operations`, `pherf.latency.*_us`, `pherf.rows`, `pherf.rows_min`, `pherf.rows_max`), open-loop query set records under `schedule@<scenario>.<querySet>` (`pherf.schedule.*`), and run-level records under `steady@pherf` (`pherf.operations`, `query_latency.p50_ms`, `query_latency.p99_ms`, `achieved_qps`); exported verdicts include the five `pherf.health.*` rows from Pherf alongside `pherf.verdict`, `pherf.latency`, and `pherf.results` from the driver.
- **Client heap capacity.** A single-client run retains roughly 1.5 KB of client heap per operation: the 1536 MiB client heap of `host-24g.env` accommodates about one million operations per run, and the 3072 MiB client heap of `host-48g.env` accommodates about two million. Beyond those bounds, split the workload across runs or use the fleet tier.

See [the driver contract](../driver-contract.md#pherf), [the pherf driver files](../bundle-format.md#the-other-exports), [the Pherf README](../../../../phoenix-pherf/README.md), [Pherf latency outputs](../../../../phoenix-pherf/LATENCY.md), and [the Pherf health verdict](../../../../phoenix-pherf/VERDICT.md).

## The fleet tier

The Distributed Pherf tier consists of one controller and N agents that partition a single Pherf workload by weight across multiple client JVMs; use it when a single client is the bound (see [client-bound or cluster-bound](load-and-latency-concepts.md#client-bound-or-cluster-bound)) or when a test requires multiple clients operating on disjoint keys. It is managed as the on-demand role group `pherf`: rendered when `PX_PHERF=1` is set, kept stopped until explicitly started, and counted by preflight from initial bring-up.

```sh
px-cluster build -e PX_PHERF=1
```

This command also builds `phoenix-pherf-distributed` and the pherf image; rebuild it after every source change, just as you do for the base image. On the small host, the default fleet of two agents fits alongside the default cluster shape on Compose with 193 MiB to spare (19712 MiB):

```sh
px-pherf start --class validation --config dev/harness/docker/env/host-24g.env --dry-run
px-pherf start --class validation --config dev/harness/docker/env/host-24g.env
px-pherf status
```

```text
memory:pherf-controller  ok  1 x 1024 MiB = 1024 MiB, group pherf starts on demand
memory:pherf-agent       ok  2 x 1536 MiB = 3072 MiB, group pherf starts on demand
memory_fit               ok  the limits 19712 MiB (19.25 GiB) fit the budget with 193 MiB (0.19 GiB)
  to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom
  4096 MiB (4.00 GiB)
...
... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
pherf-agent-0  IDLE  0445ed9e-244a-4c46-8dac-2602cfa22f20
pherf-agent-1  IDLE  a5c3a6eb-c2e2-403b-87a5-ecb4e5f179cb
pherf  3  3  up
pherf-agent-0  IDLE  0445ed9e-244a-4c46-8dac-2602cfa22f20
pherf-agent-1  IDLE  a5c3a6eb-c2e2-403b-87a5-ecb4e5f179cb
```

The `memory_fit` output row is emitted as a single line and is wrapped here only for readability.

When no cluster is recorded, `start` brings up the entire cluster with `PX_PHERF=1` and leaves it running until `px-cluster down`; the status rows report the group (name, running, desired, state) followed by each agent (id, state, incarnation). On an active cluster that was rendered without the fleet tier, `start` exits with code 6 and instructs you to run `px-cluster down` followed by `px-pherf start`.

The controller requires 1024 MiB and each agent requires 1536 MiB (or 2048 MiB on the large host, where the fleet tier fits on both backends at an estimated 38656 MiB). Two agents run by default. The validation class allows 1 to 2 agents and the measurement class allows 1 to 9 (`-e PX_PHERF_AGENT_COUNT=N` at bring-up, or `px-pherf scale COUNT` on a running tier). On px-k3d, the fleet of the small host does not fit, even with one agent (18176 MiB against 17601 MiB). The fleet tier and YARN do not fit together, even on the large host (requiring 46336 MiB against its estimated 43905 MiB budget).

```text
--scenario FILE [--schema FILE] [--properties FILE] [--agents N] [--weights W,...] [--seed N]
[--rows N] [--rate N] [--duration-ms N] [--threads N] [-- PHERF_OPTION...]
```

```sh
RUN="$(px-run pherf-distributed -- --scenario dev/harness/suites/pherf/px_fleet_scenario.xml \
  --schema dev/harness/suites/pherf/px_fleet_schema.sql \
  --rows 6000 --rate 100 --duration-ms 30000 --threads 4)"
px-bundle metrics "$RUN" 'slot@*' pherf.slot.rate pherf.slot.rows
```

```text
... INFO  px-run: run 20261129T103122Z-f61q ends at SKIP (exit 0, ok)
slot@0.0  pherf.slot.rate  50    ops/s
slot@0.0  pherf.slot.rows  3000  rows
slot@0.1  pherf.slot.rate  50    ops/s
slot@0.1  pherf.slot.rows  3000  rows
```

The `--rows`, `--rate`, and `--threads` options specify fleet totals that the controller divides by weight (here into two equal halves), whereas `--duration-ms` is not divided; the default seed 8070 makes the split repeatable, and each agent queries the keys that it loaded. At most one `--schema` file is allowed. Because the driver manages `-l`, `-q`, `-label`, `-scenarioFile`, `-schemaFile`, `-disableSchemaApply`, `-runDurationMs`, `-threadCount`, `-targetRate`, and `-rowCountOverride`, passing any of them exits with code 2. The run bundle nests the controller's bundle under `drivers/pherf-distributed/controller/`, which `px-bundle analyze` reads directly; the tier's own logs are preserved in the bundle, but `cluster.log` does not count them because the fleet tier is the load generator.

Running `px-pherf run SUITE` validates the suite, brings up whatever infrastructure is missing (the cluster with the tier, or only the tier), executes the suite, and tears down only what it brought up unless `--keep` is passed:

```sh
px-pherf run fleet-rww --class validation --config dev/harness/docker/env/host-24g.env --dry-run
```

```text
plan  check  px-suite --class validation --config dev/harness/docker/env/host-24g.env
  --dry-run fleet-rww
...
result  ok  0  default
plan  start  px-cluster group start pherf
plan  wait   GET /v1/agents
plan  suite  px-suite --class validation --config dev/harness/docker/env/host-24g.env
  fleet-rww
plan  down  px-cluster down
```

Each of the `plan check` and `plan suite` output rows is emitted as a single line and is wrapped here only for readability.

This dry run was executed with no cluster recorded, so the resulting plan includes the bring-up preflight and the final `down`. The shipped fleet suites are `fleet` (`r1` to `r3`, measurement class), `fleet-ab` (`a1` and `b1` to `a3` and `b3`), `fleet-rww` (`r1`, `r2`), and `fleet-rules` (`rules`); `dev/harness/suites/pherf/px_rww_scenario.xml` runs only on the fleet tier because the controller substitutes its `${pherf.slot.offset}` tokens.

To target a cluster running outside the harness, passing `-e PX_PHERF_TARGET=external` and `-e PX_PHERF_ZOOKEEPER=<quorum>` renders the controller and agents alone; `px-pherf start` brings up that standalone deployment and `px-pherf stop` tears it down. Every agent must resolve and reach the ZooKeeper quorum, the Master, and every RegionServer by hostname; because there is no client 0 container, the driver leaves created tables in place (`pherf.tables` is SKIP).

Running `px-pherf stop` stops the role group while keeping the cluster running, whereas `px-cluster down` removes both; see [the Distributed Pherf tier](../backends.md#the-distributed-pherf-tier), [the driver contract](../driver-contract.md#pherf-distributed), [the Distributed Pherf README](../../../../phoenix-pherf-distributed/README.md), and [How to run a plan on a fleet](../../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md).

## YARN on demand

YARN (consisting of the ResourceManager, one NodeManager, and JobHistory) is disabled by default because no shipped test requires it; render it only for a test that runs a MapReduce job by passing `-e PX_YARN=1` at bring-up, which keeps its three containers stopped until something starts the group. On the small host, the default cluster shape plus YARN (19712 MiB) fits only on Compose:

```sh
px-cluster up --class validation \
  --config dev/harness/docker/env/host-24g.env -e PX_YARN=1
```

```text
memory:resourcemanager  ok  1 x 768 MiB = 768 MiB, group yarn starts on demand
memory:nodemanager      ok  1 x 2560 MiB = 2560 MiB, group yarn starts on demand
memory:jobhistory       ok  1 x 768 MiB = 768 MiB, group yarn starts on demand
memory_fit              ok  the limits 19712 MiB (19.25 GiB) fit the budget with 193 MiB (0.19 GiB)
  to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom
  4096 MiB (4.00 GiB)
...
role             index  ready    elapsed_ms
jobhistory       0      stopped  21095
...
nodemanager      0      stopped  21095
...
resourcemanager  0      stopped  21095
```

The `memory_fit` output row is emitted as a single line and is wrapped here only for readability.

The bring-up preflight counts the stopped group in the memory budget. You can start, inspect, and stop the group manually:

```sh
px-cluster group start yarn
px-cluster group status yarn
px-cluster group stop yarn
```

```text
group  running  desired  state
yarn   3        3        up
```

Running `start` runs the memory check again first and then waits for service readiness (exiting with code 3 if the memory check fails), while `stop` preserves the group's state for a subsequent start. A suite test that declares `requires: yarn` causes `px-suite` to start the group before the test and stop it afterward, even when the test fails:

```sh
SUITES="$PWD/dev/harness/suites"
cat >"$HOWTO/yarn.suite" <<EOF
suite: with-yarn
class: validation
timeout: 600

test: count
  name: Load and count the smoke table while YARN is up
  requires: yarn
  driver: psql
  args: --prepare $SUITES/sql/smoke-schema.sql $SUITES/sql/smoke-query.sql
EOF
px-suite "$HOWTO/yarn.suite"
```

```text
... INFO  px-suite: group yarn is up for the next test
1  count  SKIP  0  58731  the verdicts of this test reach SKIP  .../runs/20261129T104042Z-c21v
result  SKIP  0  .../phoenix-harness/sessions/20261129T104010Z-y71d
```

The heredoc delimiter is left unquoted so that `$SUITES` expands to an absolute path (because relative `args:` paths resolve against the suite file's directory). On a cluster brought up without `-e PX_YARN=1`, the same suite fails because YARN was not rendered:

```text
1  count  ERROR  2  1840  group yarn did not start (usage)
result  ERROR  3  .../phoenix-harness/sessions/20261129T104500Z-k01e
```

The test row has no bundle, so it ends at the detail field. The session's stderr identifies the cause (`no instance in scope px-default carries the group label 'yarn'`); tear down and bring up again with `-e PX_YARN=1`. `yarn` is the only requirement that `px-suite` recognizes, and the harness does not validate Phoenix MapReduce tools (CsvBulkLoadTool, IndexTool) inside client 0; YARN is provided for custom tests that submit their own jobs.

## Running on the large host

When a workload requires more concurrency, larger datasets, or bigger heaps, run the harness on the 64 GiB host (48 GiB engine) and copy the finished bundles back to your workstation; do not point your workstation CLI at the remote engine. The cluster topology stays 3/3, and the large host file `dev/harness/docker/env/host-48g.env` gives every supporting role a 1 GiB heap, each RegionServer 4352 MiB of heap inside a 6400 MiB container, the client 3072 MiB inside 4096 MiB, fleet agents 2048 MiB, and the NodeManager 3072 MiB of capacity. Either the fleet tier or YARN then fits on both backends. Connect over ssh, clone or copy the checkout onto that host, and set up the shell environment as the hub describes:

```sh
px-cluster build
px-cluster up --class measurement --config dev/harness/docker/env/host-48g.env --dry-run
```

```text
memory:regionserver  ok  3 x 6400 MiB = 19200 MiB
memory:client        ok  1 x 4096 MiB = 4096 MiB
...
memory_fit  ok  the limits 33536 MiB (32.75 GiB) fit the budget with 10369 MiB (10.13 GiB) to spare;
  the budget 43905 MiB (42.88 GiB) is the engine 48001 MiB (46.88 GiB) less the headroom 4096 MiB
  (4.00 GiB)
...
result  ok  0  default
```

The `memory_fit` output row is emitted as a single line and is wrapped here only for readability.

The 48001 MiB engine figure, the 43905 MiB budget, and the 10369 MiB spare capacity are estimates until a run on that host records the engine's actual report; on the 24 GiB reference engine, the same command fails preflight (exit 3). Copy a completed bundle back to your workstation with `rsync`, where `LARGE` is the host alias defined in your ssh configuration (preserve the directory name and place it under `PX_OUT`, then inspect it with `px-bundle` as usual):

```sh
rsync -a "$LARGE:phoenix-harness/runs/20261130T140512Z-7d3q" "$PX_OUT/runs/"
```

- Pass `--config dev/harness/docker/env/host-48g.env` on every command that renders or brings up a cluster. Later commands on that cluster read the host sizing from the cluster record. You may instead copy the assignments into `dev/harness/docker/env/local.env` on that host (which is git-ignored and loaded at configuration stage 3). The sizing record then names the host `none` and lists every copied value as a departure, so prefer `--config`.
- Use `-e` settings for other shapes. A microbenchmark adds `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1`. Five RegionServers of the large host file need 46336 MiB and do not fit. For a scale out curve, add `-e PX_RS_MEM_MIB=5120 -e PX_RS_HEAP_MIB=3584 -e PX_RS_DIRECT_MIB=512` to every point, so that every N keeps a uniform RegionServer size (39936 MiB at N = 5).
- Do not set `DOCKER_HOST=ssh://...` to drive the remote engine from your workstation: the harness publishes every endpoint on 127.0.0.1 of the engine host, which the workstation cannot reach.
- On a native Linux engine, the engine reports the entire host's physical memory; the committed `host-48g.env` sizes still apply, and preflight simply verifies that they fit.
- Never compare a bundle from the large host against a bundle from the small host: the two host files give different sizing digests, and a comparison is valid only within a single sizing digest (see [Plan a trustworthy measurement](measurement-protocol.md)).

## Diagnose a failed run

Start from the handle printed by the failing command (the bundle path of `px-run`, column 7 of a `px-suite` row, or the command line of a bring-up) and read from the high-level summary outward; the exit code tells you where to begin (see [Exit codes](#exit-codes)).

| What failed | Look first | Then |
|---|---|---|
| A run, exit 1 | `px-bundle verdicts "$RUN"` and read the FAIL rows and their detail | the failing verb's output in `logs/<verb>.log` (the detail names it), daemon logs in `logs/instance/` |
| A run, exit 3 | the `anomaly` member of `manifest.json` (which instance, what change, OOM or not) | the daemon log `logs/instance/<role>-<index>.log` in the bundle; on px-k3d also `logs/instance/<role>-<index>.previous.log` (or `px-cluster logs ROLE INDEX --previous`) |
| A host-monitor teardown (exit 3, `breach.tsv` in the bundle) | free host memory fell below 1024 MiB | close applications that use much memory, then bring up again |
| A suite test | its row: severity, code, reason (the reason names `tests/<id>/stderr.log` in the session directory) and the bundle in column 7 | treat that bundle as a run; the session stops at the first FAIL or ERROR unless `--continue-on-failure` |
| A bring-up | it tore itself down; rerun the same `up` with `--keep` | `px-cluster status`, `px-cluster logs ROLE INDEX`, then `px-cluster down`; exit 3 with `memory_fit fail`: see [Preflight and memory_fit](#preflight-and-memory_fit); exit 2 "is up already": `px-cluster down` first; exit 6: build the image or fix the `--config` path |
| The fleet tier | `px-pherf status` (FAULTED or missing agents give `pherf.agents` ERROR, exit 3) | `px-pherf stop`, then `px-pherf start` (`px-pherf start --keep` keeps a failed tier bring-up); a plan the controller rejects is `pherf.plan` FAIL, and one the agents reject is `pherf.gate` FAIL |
| A Pherf run | `pherf.gate` FAIL: the scenario broke a rule, findings in `logs/prepare.log` | `pherf.load` or `pherf.execution` FAIL: Pherf failed after the gate, see `logs/prepare.log` or `logs/run.log` |

When a suite test fails because a SQL statement threw an exception, read its summary row and inspect the bundle path listed in column 7:

```sh
px-suite functional | tee "$HOWTO/functional.tsv"
```

```text
1  schema  FAIL  1  31877  exit 1 (failure), messages in
  .../phoenix-harness/sessions/20261129T105500Z-p61r/tests/schema/stderr.log
  .../phoenix-harness/runs/20261129T105501Z-q71s
... ERROR px-suite: schema reached FAIL, 3 tests did not run.
  Pass --continue-on-failure to run them.
result  FAIL  1  .../phoenix-harness/sessions/20261129T105500Z-p61r
```

Each of the `schema` row and the `ERROR` message is emitted as a single line and is wrapped here only for readability.

```sh
RUN="$(awk -F '\t' '$3 == "FAIL" || $3 == "ERROR" { print $7; exit }' "$HOWTO/functional.tsv")"
px-bundle verdicts "$RUN" | awk -F '\t' '$2 == "FAIL" || $2 == "ERROR"'
```

```text
driver.run      FAIL  none  exit 1, output in logs/run.log
psql.execution  FAIL  none  .../dev/harness/suites/sql/functional-query.sql: PhoenixRuntime failed
  with driver code 1, so the later files did not run
query_errors  FAIL  count  1 of 1 script files failed
```

The `psql.execution` output row is emitted as a single line and is wrapped here only for readability.

The `psql.execution` detail names the failing script file, and the exception is recorded in `logs/run.log`. If a new shell session lost the captured handle, `px-run` logs `run ID in DIR` when it starts and `run ID ends at RESULT` when it finishes; both `px-report` and `px-bundle` accept that run id in place of the directory path, and when given no operand they read the newest finished bundle (recovering a lost handle is the only occasion where a guide may use a run id instead of a captured handle).

## Archive a bundle

Because a result bundle is self-contained (holding its manifest, verdicts, metrics, thresholds, versions, and image ids), archiving it requires only a `tar` of its directory:

```sh
ID="${RUN##*/}"
tar -C "$PX_OUT/runs" -czf "$HOWTO/$ID.tar.gz" "$ID"
mkdir -p "$PX_OUT/restore" && tar -C "$PX_OUT/restore" -xzf "$HOWTO/$ID.tar.gz"
px-bundle validate "$PX_OUT/restore/$ID" | tail -n 1
```

```text
result  ok  0  .../phoenix-harness/restore/20261129T101503Z-k2m7
```

Preserve the directory name when archiving and extracting because `px-bundle validate` verifies that `run.id` matches it, and always extract under `PX_OUT` because the bundle readers reject paths outside `PX_OUT` (exit 2). `px-run` already validates every bundle it writes, and a validation failure turns exit 0 into exit 1. To rebuild the exact same image later, record the `tree` row of `$PX_OUT/build/phoenix/build.tsv` alongside the archive.
