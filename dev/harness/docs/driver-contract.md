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

# The driver contract

A driver runs a single workload against a cluster and writes its results into the run bundle. Drivers are always invoked by `px-run` rather than directly by an operator. Every driver, whether built-in or provided by a plug-in, follows the contract in this document. The result bundle layout is defined in `docs/bundle-format.md`, and plug-in drivers are defined in `docs/PLUGINS.md`.

The contract version is defined by `PB_CONTRACT_VERSION` in `lib/bundle.sh` (currently 1). Any change to a verb, exit code, environment variable name, or `describe` document key bumps this version.

## The executable

Each driver is a single executable file: `drivers/<name>/driver.sh` for a built-in driver, or the path named by `PX_PLUGIN_DRIVER` for a plug-in driver. The driver name matches its directory name or its plug-in id, and a suite selects it with `driver: <name>`. The built-in drivers are `psql`, `pherf`, `pherf-distributed`, and `java-main`.

The command line takes the lifecycle verb followed by the test arguments:

```text
driver.sh describe
driver.sh <verb> [argument...]      verb: validate prepare run restore report
```

The positional arguments are the `args:` and `arg:` values configured for the test, in the order passed by `px-suite`. Every verb other than `describe` receives this same argument list. Relative paths in arguments resolve against the working directory of `px-run`, or against the directory containing `PX_SUITE_FILE` when running under a suite (which is also the initial working directory for each verb). A missing verb, an unknown verb, or an invalid argument exits with code 2.

A driver is a bash script that sources `lib/common.sh`, `lib/bundle.sh`, and (for verbs that touch the cluster) `lib/backend/contract.sh`, then calls `sb_load "$PX_BACKEND"`. Shared helpers used by the built-in drivers live in `drivers/lib/driver.sh` (see "The driver kit" below). A driver can source `drivers/lib/driver.sh` directly, which loads `lib/common.sh` and `lib/bundle.sh`, and call `dv_cluster` to load the substrate contract.

## The six verbs

`px-run` invokes the six lifecycle verbs in the order below. Each verb runs as its own OS process and shares no in-memory state with later verbs; persistent state between verbs lives on disk under `$PX_DRIVER_DIR`.

| Verb | Cluster | Purpose | Writes, besides `$PX_DRIVER_DIR` |
|---|---|---|---|
| `describe` | no | Declares phases, metric classes, and unsupported items. | Document on stdout. |
| `validate` | no | Validates the workload definition. | Verdict rows. |
| `prepare` | yes | Creates the schema, loads data, and warms up. | Stage rows and `tables.tsv`. |
| `run` | yes | Executes the workload and its assertions. | Stage rows and metric records. |
| `restore` | yes | Reverses the state changes introduced by `prepare`. | Nothing. |
| `report` | no | Converts what `run` left into records. | Metric records and verdict rows. |

Only `prepare` may create or alter a table, and only `run` may record a `steady@` window.

Five invariants apply to every verb:

1. **Order and guarantees.** `px-run` always invokes `describe` first; if `describe` fails, no other verb runs. If `validate` fails, `prepare` and `run` are skipped. If `prepare` fails, `run` is skipped. `restore` always runs if `prepare` started, even after a verb failure, timeout, or abort, with one exception: after an anomaly abort the cluster state can no longer be trusted, so `restore` does not run and `px-run` writes a `SKIP` verdict for `driver.restore` with reason `anomaly abort`. `report` always runs if `validate` ran. Because of this, `restore` must tolerate a partially completed `prepare` and a cluster missing an instance, and `report` must handle a bundle to which `run` never wrote.
2. **Idempotence.** Running `prepare` or `restore` twice in a row must produce the same result.
3. **No cluster for three verbs.** `describe`, `validate`, and `report` must not open cluster connections or call substrate functions. `describe` and `validate` run before cluster health checks, and `report` must work offline against a copied bundle on another host.
4. **Measured traffic only in `run`.** No `prepare` activity may overlap with or fall inside a `steady@` window.
5. **Output stays in the bundle.** Every verb writes only under `$PX_RUN_DIR`, either through the record writers in `lib/bundle.sh` or directly inside `$PX_DRIVER_DIR`. Any file copied out of the cluster goes into `$PX_DRIVER_DIR`, and nothing is written into the source working tree.

### describe

`describe` writes a single JSON document to stdout and nothing else to stdout; diagnostics go to stderr. It runs without an active run, a live cluster, or any environment variables beyond `PX_HOME` and `PX_DRIVER_NAME`, so dry runs of `px-suite` and `px-run` can call it directly. If a driver's capabilities depend on test arguments, it declares the union of all phases, metrics, and artifacts it can produce. `px-run` saves the document to `drivers/<name>/describe.json` and rejects it with exit 2 if `pb_describe_load` finds a schema or contract violation.

```json
{
  "contract": 1,
  "driver": "psql",
  "summary": "Runs SQL scripts and records the rows of each statement and the time of each file.",
  "phases": [
    { "anchor": "setup@schema", "verb": "prepare" },
    { "anchor": "steady@script", "verb": "run" }
  ],
  "metrics": {
    "count": ["psql.statements", "psql.rows", "query_errors"],
    "share": [],
    "duration": ["psql.file_duration_ms"]
  },
  "unsupported": {
    "checks": [
      { "key": "query_latency.p50_ms", "reason": "no latency per operation" },
      { "key": "driver.storage_scans", "reason": "request metrics are off" },
      { "key": "driver.rpc_calls", "reason": "request metrics are off" }
    ],
    "artifacts": [
      { "path": "oplog/", "reason": "no operation log" }
    ]
  },
  "artifacts": [
    { "path": "drivers/psql/statements.tsv" }
  ]
}
```

Every key below is required unless marked optional:

* `contract`, a number: must equal `PB_CONTRACT_VERSION`. `pb_describe_load` rejects any other value with an error naming both the expected and actual versions.
* `driver`, a string: the driver's registered name.
* `summary`, a string, optional: a one-line description for operators.
* `phases`, an array: phase objects in execution order. Each object has `anchor` (the `<kind>@<name>` identifier recorded on stage rows for that phase) and `verb` (`validate`, `prepare`, `run`, or `restore`). At least one anchor must start with `steady@`.
* `metrics`, an object with three string arrays (`count`, `share`, and `duration`): the metric keys the driver emits, grouped by metric class. Each key may appear in only one class; any array may be empty.
* `unsupported`, an object with two arrays: `checks`, containing `{ "key", "reason" }` objects for each verdict check or steady-state metric the driver does not provide, and `artifacts`, containing `{ "path", "reason" }` objects for each optional bundle path the driver never creates.
* `artifacts`, an array, optional: `{ "path" }` objects listing the optional bundle paths the driver may produce.

Unrecognized top-level or nested keys are preserved without error. Every artifact path must be relative to the bundle root and stay inside the bundle directory; a trailing `/` denotes a directory.

**Metric classes.** Every metric belongs to one of three classes, each with its own rule for authoritative grading:

| Class | Meaning | Authoritative |
|---|---|---|
| `count` | Whole units of work: statements, rows, operations, scans, calls, or bytes. | always |
| `share` | A ratio from 0 to 1 of two counts, such as a busiest-server share. | always |
| `duration` | A time-derived value: a latency, a wall-clock time, or a rate. | quiet runs |

Timing evidence is authoritative only during a measurement-class run on an uncontaminated host. Under any other condition, `px-report` demotes a failing `duration` verdict to `ADVISORY`. Every metric record also stamps the active run class and host contamination state at write time, so downstream consumers see those conditions even without running the demotion logic themselves. See "Verdict severity" in `docs/bundle-format.md` for details.

**Unsupported items.** For every entry in `unsupported.checks`, `px-run` writes a `SKIP` verdict row with that check key, class `none`, and detail `unavailable: <reason>`. Any gate inspecting that key sees an explicit `SKIP` instead of missing data. Each entry in `unsupported.artifacts` is recorded in the manifest's artifact inventory with status `unavailable`. Neither declaration fails a run.

**Steady-state metrics.** For each `steady@` window, the run manifest reports `query_latency.p50_ms`, `query_latency.p99_ms`, `query_errors`, `offered_rate`, and `achieved_qps`. A driver must either emit each key as an aggregate metric bound to that steady anchor (see `run` below) or list the omitted key in `unsupported.checks`, in which case the manifest sets that field to `null`.

### validate

`validate` checks the workload definition: confirming that referenced files exist, parse cleanly, and satisfy workload rules. It emits a primary verdict row named `driver.workload_valid` plus one verdict row per violated rule, reporting all validation errors to stderr instead of stopping on the first defect. It exits 0 when valid and 1 when invalid. Any underlying tool that uses a different exit code for a bad workload (such as the Pherf validator) must map that status to 1; a driver must never exit outside 0 to 3.

### prepare

`prepare` creates or alters schema objects, configures table properties, loads initial data, and performs any warm-up needed before measurement. For every table it creates or alters, it queries `SYSTEM.CATALOG` to read back the effective `UPDATE_CACHE_FREQUENCY` value and records it via `pb_table schema table update_cache_frequency`. Because the run manifest reads its `tables` member from these records, `UPDATE_CACHE_FREQUENCY` comes from a single producer. `prepare` may also bracket its work with stage rows such as `pb_stage begin setup@schema` and `pb_stage end setup@schema`.

### run

`run` executes the measured workload and its functional assertions. It brackets the measured phase with `pb_stage begin steady@<name>` and `pb_stage end steady@<name>` using the anchor declared by `describe`. The interval between those two rows is the steady window. Steady-state metrics are recorded as aggregate rows under that anchor with timestamps inside the steady window:

```sh
window="$(pb_stage_window steady@script)" || exit "$?"
pb_metric query_errors count 0 errors steady@script "${window%%$PX_TAB*}" "${window#*$PX_TAB}"
```

`run` must tolerate fault disruptions injected by `px-run`: connection drops during a scheduled disruption are expected and must be retried or counted. If `px-run` stops `run` on a timeout or abort, the harness closes any open stage anchors so the stage file stays valid. Whenever `run` exits non-zero, it must emit an explanatory verdict row so the verdict merge does not have to infer the failure from the exit code alone.

A driver that records HDR histograms writes each raw histogram log as a `.hlog` file under `drivers/<name>/` and declares each path in `artifacts` so the run manifest includes it in the artifact inventory. Because HDR histogram recording is built into the driver rather than managed as an external collector, `px-run` never disables it in either run class. The pherf driver copies Pherf's histogram logs into `drivers/pherf/results_HDR/`.

### restore

`restore` drops or truncates the database objects created by `prepare`, using the state saved in `$PX_DRIVER_DIR` to see what `prepare` created. If cleanup fails, the harness writes a `FAIL` verdict row under `driver.restore` so leaked tables do not silently affect later tests.

### report

`report` works only from files already in the bundle, reading `$PX_DRIVER_DIR` and `stages.tsv`. It writes any aggregate metrics not already emitted by `run`, plus verdict rows for functional assertions and deterministic counts. Its exit code reports only whether report generation itself succeeded: 0 if the report was written, 1 if reporting failed. Even when the workload failed, `report` exits 0 and encodes workload failures in verdict rows so `px-report` computes the final run outcome.

## Exit codes

Every verb exits with one of four codes matching codes 0 through 3 of the harness exit code table in the README:

| Code | Name | Meaning for a verb |
|---|---|---|
| 0 | ok | The verb completed its task; for `validate` and `run`, all assertions also held. |
| 1 | failure | The workload, the workload definition, or the driver itself failed. |
| 2 | usage | The invocation is invalid, indicating a harness or suite defect. |
| 3 | anomaly | The underlying cluster, rather than the workload, is at fault. |

Exit code 1 (failure) covers a rejected workload definition, a failed data load, a failed assertion, incomplete cleanup, or an ungenerated report. Exit code 2 (usage) covers an unknown verb, an invalid argument, a missing environment variable, or a `describe` document rejected by `px-run`, and never indicates a product bug. Exit code 3 (anomaly) covers a substrate that cannot reach a client instance (`sb_exec` returning 125 to 127), a cluster refusing all connections outside a scheduled disruption window, or a missing required cluster role.

`px-run` normalizes any other exit status (including signal termination) to code 1 while logging the raw return value. Code 3 is also the abort code of `px-run` itself: if a cluster instance unexpectedly restarts, exits, disappears, or runs out of memory outside a planned action, `px-run` stops the active verb, records an `abort` row, and exits with code 3 regardless of what the driver returned. Both backends return code 3 for all such infrastructure faults and record the root cause in the cluster-check verdict and the manifest's `anomaly` field rather than using separate exit codes.

For each executed verb, `px-run` writes a `driver.<verb>` verdict row with class `none`: code 0 maps to `PASS`, codes 2 and 3 map to `ERROR`, and any other code maps to `FAIL`. A verb killed by `px-run` at its time limit gets exit code 4 and is recorded as `FAIL`. If `describe` exits non-zero, `px-run` writes a `driver.describe` verdict row matching that exit status and exits with the same status (1 for `FAIL`, or 4 on timeout). Only a `describe` document rejected by `pb_describe_load` produces an `ERROR` verdict with exit code 2.

The overall exit code of `px-run` starts as the first non-zero verb exit code, adjusted by three rules. First, a cluster anomaly overrides code 0 or 1 with code 3. Second, a timeout produces code
4. Third, when every verb exits 0, `px-run` uses the exit code of `px-report`'s merged verdict: 0 for `PASS`, `SKIP`, and `ADVISORY`; 1 for `FAIL` or `INCONCLUSIVE`; and 3 for `ERROR`. Finally, if `px-bundle validate` rejects the bundle, a 0 exit status becomes 1.

## The environment

`px-run` exports the variables below to every verb except `describe`, and verbs must treat them as read-only. `px-run` also exports the run class, timeout bounds, and all other resolved configuration values for the run.

| Name | Value |
|---|---|
| `PX_HOME` | The absolute path to the `dev/harness` directory. |
| `PX_OUT` | The root directory for harness output. |
| `PX_RUN_ID` | The unique run identifier, formatted as `<YYYYMMDDTHHMMSSZ>-<4 characters>`. |
| `PX_RUN_DIR` | The run bundle directory, located at `$PX_OUT/runs/<run-id>`. |
| `PX_RUN_CLASS` | Either `validation` or `measurement`; every real run is assigned one. |
| `PX_CONTAMINATION` | `quiet-host`, `dedicated-node` or empty pre-prepare; `sizing` is restamped. |
| `PX_BACKEND` | The bound substrate backend identifier passed to `sb_load`. |
| `PX_SCOPE_ID` | The cluster scope (opaque to a driver), or empty when running without a cluster. |
| `PX_DRIVER_NAME` | The registered name of the driver. |
| `PX_DRIVER_DIR` | The driver directory `$PX_RUN_DIR/drivers/<name>`, created by `px-run`. |
| `PX_VERB` | The lifecycle verb currently being executed. |
| `PX_RECORD_SOURCE` | The source tag `driver:<name>`, which every writer puts into its record. |
| `PX_SUITE_NAME` | The enclosing suite name when `px-suite` runs the test, or empty otherwise. |
| `PX_SUITE_FILE` | The absolute path to that suite file, or empty otherwise. |
| `PX_TEST_ID` | The test identifier within the suite, or empty otherwise. |

`describe` receives at least `PX_HOME`, `PX_DRIVER_NAME`, and `PX_VERB=describe`. Any verb that requires a cluster and sees an empty `PX_SCOPE_ID` must exit immediately with code 2.

## Time limits

`describe`, `validate`, `restore`, and `report` each have an individual timeout of `PX_TIMEOUT_VERB` (default 300 seconds). `prepare` and `run` share a single combined deadline from `px-run --timeout` (`PX_TIMEOUT_RUN`). In the built-in drivers, the workload JVM launched during `prepare` and `run` is bounded by `PX_TIMEOUT_RUN`, while short catalog queries use `PX_TIMEOUT_DEFAULT`. When a verb exceeds its time limit, the harness sends TERM followed ten seconds later by KILL. Drivers must trap TERM, stop child processes cleanly, and leave files in `$PX_DRIVER_DIR` readable.

## Reaching the cluster

A driver interacts with the cluster only through three substrate functions targeting `client` instances: `sb_exec`, `sb_copy_in`, and `sb_copy_out` (`sb_load` only binds the backend locally without contacting the cluster). Because a driver never calls any other `sb_*` function or references container runtimes or Kubernetes CLIs directly, it runs unmodified across both backends. On Kubernetes, file copies require a running pod because `kubectl cp` runs `tar` inside the container, so the `client` Pod stays running for the lifetime of the cluster. The self-test statically scans `drivers/` and all plug-in drivers for forbidden `sb_*` calls and tool names, and a runtime trap in `lib/common.sh` rejects unauthorized calls with exit code 2.

All client workloads run inside `client` instance 0, which exists in every deployment topology. Inside the container image, Phoenix client JARs and the required bson JAR live in `$PX_PHOENIX_HOME/client`, rendered client configuration files live in `$PX_CONF_DIR`, and role-specific JVM flags are listed one per line in `$PX_CONF_DIR/jvm.opts`. The cluster JDBC URL is stored in `phoenix.jdbc.url` inside `$PX_CONF_DIR/phoenix-client.properties`; drivers must read that property instead of assembling hostnames or ports themselves.

Drivers run Java main classes directly instead of wrapper scripts like `bin/psql.py` or `bin/pherf-standalone.py`, avoiding any Python dependency in the container image and keeping one standard classpath:

```sh
sb_exec "$PX_SCOPE_ID" client 0 "$timeout" -- bash -c '
  exec "$PX_JDK_ROOT/$PX_JDK/bin/java" $(cat "$PX_CONF_DIR/jvm.opts") \
    -cp "$PX_CONF_DIR:$PX_PHOENIX_HOME/client/*:$PX_HBASE_HOME/lib/client-facing-thirdparty/*" \
    "$@"' px-java org.apache.phoenix.util.PhoenixRuntime "$url" "$remote/script.sql"
```

Single quotes defer variable expansion to the shell inside the client container. Passing the role's `jvm.opts` gives the client JVM the configured heap budget for the client role. Never start client programs inside daemon containers, where an extra JVM can push a tightly sized daemon past its memory limit.

The trace collector arms a run on a cluster deployed with `PX_TRACE=1`. At collector start it writes `/tmp/px/<run-id>/trace.opts` inside `client` 0, and at collector stop it removes the file. The file holds the trace agent, the sampler and its ratio, and the export settings, and it holds no secret. When the file exists, `DV_JAVA_SCRIPT` in `drivers/lib/driver.sh` adds its options after `jvm.opts` and before the `--opt` options of `dv_java`. Thus every JVM that a driver starts with `dv_java` traces exactly inside the collector window, and a driver needs no change to trace. The prepare verb runs before the collectors start, so a data load in `prepare` is never traced. A driver that starts its JVM without `dv_java` does not trace.

One built-in driver talks to a second role. Because `pherf-distributed` launches no client JVM, it calls the Distributed Pherf controller's REST API through `sb_exec` inside `pherf-controller` instance 0, where the pherf image's `curl` queries `127.0.0.1:$PHERF_REST_PORT` just like the image's 5 s health probe. This request helper lives in `lib/fleet.sh`. No driver connects to a host-published port, since the `127.0.0.1` endpoint on the host is for operator access. The self-test scans `lib/fleet.sh` and `drivers/lib/` alongside the drivers.

A driver stages input and output files in `/tmp/px/<run-id>` inside `client` 0. It creates that directory with `sb_exec ... -- mkdir -p`, uploads inputs with `sb_copy_in`, and copies outputs back to `$PX_DRIVER_DIR` with `sb_copy_out`. `restore` removes `/tmp/px/<run-id>`. On Kubernetes, `/tmp/px` is backed by the persistent volume claim `tmp-client-0`, so the directory survives if the client pod is replaced.

`sb_exec` returns the remote command's exit status. For harness-managed substrate steps (`dv_remote`, `dv_put`, `dv_get`, and cleanup), drivers map return codes as follows: 0 to 0; 2 to 2; 124 (timeout) to 1; 125, 126, 127, and 6 (launch failure or missing instance) to 3; and all other codes to 1. Because a Java main class exit code reflects the workload outcome, `dv_java` maps 0 to 0, 124 to 1, 125 through 127 to 3, and all other codes (including 2 and 6) to 1. Because `sb_exec` forwards standard input to the remote command, a driver calling it while iterating over rows on standard input must redirect the call's input from `/dev/null`.

## The driver kit

`drivers/lib/driver.sh` provides shared helpers used by the built-in drivers and available to plug-in drivers. Every helper exits with code 2 if called with invalid arguments. In addition, `drivers/lib/pherf.sh` provides the Pherf output parsers shared by `pherf` and `pherf-distributed` (scenario profile resolution, the JSON latency report and its metrics, the verdict stream copy, and the latency summary record), operating only on local bundle copies with no substrate calls.

* `dv_main "$@"` validates the verb and dispatches to `verb_<verb>` with the remaining arguments. It disables the shell failure trap so a non-zero return from the verb becomes the driver's exit code. Exits 2 if the verb is unknown or the function is undefined.
* `dv_cluster` sources the substrate contract, binds `$PX_BACKEND`, and checks that `PX_SCOPE_ID` is set, exiting 2 if no scope is present.
* `dv_remote` creates `/tmp/px/<run-id>` inside `client` 0 and prints its path on stdout.
* `dv_put LOCAL NAME` copies a local file or directory into the remote working directory under `NAME`.
* `dv_get NAME LOCAL` copies a file or directory from the remote working directory into `LOCAL`.
* `dv_java TIMEOUT [--cp ENTRY]... [--opt OPTION]... CLASS [ARG...]` runs a Java main class in `client` 0 using the standard command above. Extra classpath entries (relative to the remote working directory) are prepended to the classpath, and extra JVM options are appended after the role's default `jvm.opts`. Stdout streams through unmodified. Exit 0 maps to 0, 124 to 1, 125 to 127 to 3, and all other statuses to 1. On timeout or TERM, the helper sends TERM to the remote Java process, waits up to 5 seconds, and sends KILL.
* `dv_jdbc_url` reads and prints `phoenix.jdbc.url` from client configuration, mapping timeout 124 to 1 and returning 3 if the URL is missing.
* `dv_window CHECK ANCHOR WHAT` reads the closed time window for `ANCHOR` during `report` into `DV_START` and `DV_END`. If `run` produced no `run.tsv` or the stage window is unclosed, it writes a `SKIP` verdict for `CHECK` with detail `"run left no record, so <WHAT>"` and returns 1.
* `dv_tables_restore` drops every table listed in `$PX_DRIVER_DIR/tables.list` with `DROP TABLE IF EXISTS ... CASCADE` under `PX_TIMEOUT_VERB`, then removes the remote working directory. It preserves the first non-zero status and is idempotent across repeated calls.

## The built-in drivers

### psql

```text
[--prepare FILE]... FILE...
```

Runs one or more SQL script files in order via `org.apache.phoenix.util.PhoenixRuntime`. Scripts passed with `--prepare` run during `prepare` inside `setup@schema`. The driver parses stdout for each statement (`N row(s) upserted`, `deleted`, and `selected`, `no rows selected`, and `Time: N sec(s)`), writing per-statement row counts, statement counts, and per-file durations to `metrics/aggregate.tsv`: `psql.statement_rows` under `statement@<file>.<statement>`, `psql.file_duration_ms` under `script@<file>`, and rolled-up totals `psql.statements`, `psql.rows`, and `psql.file_duration_ms` under `steady@script`. `drivers/psql/statements.tsv` records the same per-statement row counts with each statement's operation type. Because `PhoenixRuntime` stops a script file at the first failing statement, `query_errors` counts failed script files and any failed file emits a `FAIL` verdict. Its steady anchor is `steady@script`. It declares `query_latency.p50_ms`, `query_latency.p99_ms`, `offered_rate`, and `achieved_qps` unsupported because it neither measures per-operation latency nor follows a rate schedule, and marks storage scan and RPC checks unsupported because request-level metrics are off.

### pherf

```text
--scenario FILE [--schema FILE]... [--properties FILE] [--scenario-name NAME] [--read-skew]
[-- PHERF_OPTION...]
```

Runs a Pherf scenario via `org.apache.phoenix.pherf.Pherf` after staging scenario and schema files into the remote working directory. Because Pherf resolves these files by bare filename from the classpath, the driver prepends the remote staging directory to the classpath and redirects Pherf's output directory into the remote working directory instead of Pherf's default relative path `RESULTS`. Its steady anchor is `steady@pherf`. The schemas for the Pherf output files it reads are documented in `phoenix-pherf/LATENCY.md` and `phoenix-pherf/VERDICT.md`.

**The profiles.** Pherf resolves a `querySet`'s `profile="PATH"` attribute relative to the scenario file. The driver extracts each referenced profile path from the scenario, skipping any `querySet` inside an XML comment, and stages the file alongside the scenario at the same relative path so test definitions do not need to declare profile files separately. Because an absolute path or a `..` segment would escape the staging directory, every verb rejects it with exit code 2. `validate` emits a `FAIL` verdict row under `pherf.profile` for any referenced profile that is not a readable file.

**The command line.** `prepare` runs Pherf with `-l` and `-label load`, while `run` runs it with `-q` and `-label run`. Separate labels keep the two verbs' files distinct: Pherf's pre-run gate executes before Pherf clears prior files for a label, so an early failure cannot leave load-phase files under the run label. Because the driver owns the label, passing `-label` in `PHERF_OPTION` exits with code 2. The workload overrides `-runDurationMs`, `-threadCount`, and `-targetRate` (whether the value is the next token or attached with `=`) are passed only to `run`, since Pherf rejects them without `-q`. Every other option, including `-allowUnknownTags`, is passed to both verbs because the pre-run gate runs in both.

**The staged properties.** The driver builds the staged `pherf.properties` file as an overlay, starting from the working-tree default `phoenix-pherf/config/pherf.properties` followed by `--properties FILE`. Later definitions override earlier ones. When `FILE` refers to the working-tree default itself, it is staged once, and outside a working tree `FILE` is used alone, so a test's properties file only needs to set the keys it customizes. The driver manages four keys in the staged file (the result directory, the summary file, `pherf.verdict.noisyHost`, and `pherf.verdict.serverJmx`): it strips any existing lines defining them from both sources, including lines with leading whitespace or a `:` or space delimiter, and appends the driver-managed values at the end so they always take effect. `pherf.verdict.noisyHost` is `true` when `PX_CONTAMINATION` is non-empty and `false` otherwise. Only `--read-skew` populates `pherf.verdict.serverJmx`, listing `http://regionserver-<i>:<port>` for each RegionServer in the deployment topology and resolving ports from `PX_PORT_REGIONSERVER_HTTP_<i>` with the same rule as `px-jmx-counters`. Without `--read-skew`, `serverJmx` is left empty, keeping Pherf's default of no JMX source. Only a test designed to measure read skew should enable `--read-skew` (paired with a measured window of at least 60 s), because the share check is never demoted and a single-region table across 3 RegionServers will fail it. A deployment with no RegionServer exits with code 3. All verdict thresholds stay in the test's properties file.

**The gate.** If Pherf's pre-run gate rejects the scenario files, Pherf exits with code 65. The active verb emits a `FAIL` verdict row under `pherf.gate` pointing to `logs/<verb>.log` and exits with code 1. Because `prepare` is the first verb with a cluster and a client JDK (neither is available during `validate`), it is the first phase that runs the pre-run gate. Any other Pherf execution failure emits a `FAIL` verdict row under `pherf.load` or `pherf.execution`.

**The copies.** Before starting Pherf, `run` creates the `<results>_HDR` directory. Afterward it copies the legacy result directory to `drivers/pherf/results/` and `<results>_HDR` to `drivers/pherf/results_HDR/` unchanged. If Pherf writes no output there, the directory stays empty. See "The pherf driver files" in `docs/bundle-format.md` for the full layout.

**The report.** `report` reads only the local bundle copies on the host using the JSON reader in `lib/bundle.sh`, emitting these metrics and verdict rows:

* All rows in `VERDICT_run.tsv` are appended unchanged to `verdicts.tsv` with source `pherf`, even when the workload failed. The file must have five rows, each with five tab-separated fields: a `pherf.health.*` check key, a valid severity, a valid evidence class, and source `pherf`. Otherwise no rows are copied and the driver emits `FAIL` under `pherf.verdict`. When absent, `pherf.verdict` is recorded as `FAIL` with detail ending in `is absent`.
* `LATENCY_run.json` must declare format `pherf-latency`, version 1, and the recorder settings from `LATENCY.md`, and its referenced run histogram log must start with the matching header. If any check fails, `pherf.latency` is recorded as `FAIL` and no latency metrics are emitted; if the JSON report is absent, `pherf.latency` is also recorded as `FAIL` with detail ending in `is absent`. Both checks require a closed `steady@pherf` window: without one, `report` records `pherf.results` as `SKIP` and inspects no output files. The driver never decodes raw histograms directly and reads all metric values from the JSON report.
* For each `steady` histogram key, the driver emits under anchor `op@<operation>` (characters outside `[A-Za-z0-9_.-]` replaced by `_`): `pherf.operations` (`count`) and `pherf.latency.{min,max,mean,p50,p90,p99,p999}_us` (`duration`, in `us`). `warmup` keys emit no metrics.
* For each query in `RESULT_*_run.xml`, the driver emits deterministic row-count metrics (`count`, in `rows`) across the steady window under `op@<kind>_<scenario>_<id>`. This anchor matches the latency key `<kind>:<scenario>:<id>` after the same character normalization (`scan` for `SCAN`, `delete` for `DELETE`, `query` otherwise). The emitted metrics are `pherf.rows` (sum of `resultRowCount` across executions), `pherf.rows_min`, and `pherf.rows_max`. Workloads that write no XML result file (such as `-mt`) emit neither row metrics nor a verdict.
* For each `steady` key in `LATENCY_load.json` written by `prepare`, the driver emits `pherf.operations` and `pherf.latency.*_us` under `op@load_<scenario>_<table>` just like run keys, with the report interval clamped to `setup@load`. From `RESULT_Data_Load_Summary_load.csv` (formatted with the `AGGREGATE_DATA_LOAD` header in `Header.java`), it also emits two metrics under `setup@load`: `pherf.load.rows` (`count`, in `rows`, sum of `ROW_COUNT`) and `pherf.load.rows_per_s` (`duration`, in `rows/s`, row sum * 1000 / sum of `LOAD_DURATION_IN_MS`, omitted when total duration is 0). No verdict checks the data-load phase; if a load file is absent, empty, or fails to parse, the driver logs a warning and omits its metrics.
* For each open-loop query-set schedule, the driver emits under `schedule@<scenario>.<querySet>`: `pherf.schedule.{scheduled,completed,late,dropped,aborted,max_queue_depth,max_in_flight}` (`count`) and `pherf.schedule.max_drift_us` (`duration`). Every schedule entry must carry all of these fields, including `maxInFlight`; otherwise `pherf.latency` is recorded as `FAIL`.
* Under `steady@pherf`, the driver emits: `pherf.operations` (sum across steady keys of kinds `query`, `scan`, `delete`, and `operation`); summed schedule counts along with the maximum `max_queue_depth`, `max_in_flight`, and `max_drift_us`; and `query_latency.p50_ms` and `query_latency.p99_ms` (maximum in ms across steady keys of kinds `query`, `scan`, `delete`, `response`, and `operation`, matching the key set graded by `pherf.health.tail_latency`).
* When `LATENCY_run.json` is valid, the driver emits one `achieved_qps` record computed by dividing `pherf.operations` across the steady window; otherwise `achieved_qps` is omitted.

Every emitted metric window stays within the steady window: histogram keys use the recording interval from the JSON report, schedules use their own start and stop timestamps, and both are clamped to the steady window bounds.

**The CSV.** When `RESULT_*_aggregate.csv` files are present (formatted with `AGGREGATE_PERFORMANCE` in `phoenix-pherf/src/main/java/org/apache/phoenix/pherf/result/file/Header.java`), the driver emits one aggregate interval record per query group under `group@<group>` with run count and average, minimum, and maximum durations bounded by that group's execution interval, plus the total run count under `steady@pherf`. This path runs whenever an aggregate CSV is present and is not a fallback for a missing JSON latency report. When no aggregate CSV is present, `pherf.results` is `SKIP` if a valid JSON latency report exists (such as during a `-mt` workload), and `FAIL` otherwise.

**The verdict keys.** Because `pherf.health.*` verdicts come from Pherf while `steady.*` and `cluster.*` verdicts come from harness check scripts, verdict keys never collide. The harness check `steady.query_latency.p99_ms` grades the same worst-case steady key as `pherf.health.tail_latency`, and both default to 1000 ms, so they diverge only when one threshold is overridden independently. `px-report` demotes failed `duration` verdicts during validation or contaminated runs, and `pherf.verdict.noisyHost` tells Pherf to apply the same demotion on a contaminated host, keeping both sources aligned.

**Unsupported.** The driver declares `offered_rate` unsupported because Pherf grades open-loop rate attainment directly under `pherf.health.attainment`; computed over the whole `steady@pherf` window (which includes JVM startup, the pre-run gate, and any closed-loop query sets), the harness `steady.attainment` formula would underreport attainment and disagree with Pherf. The driver also declares `query_errors` unsupported because the Pherf report does not count failed closed-loop operations (failed open-loop operations are counted under `aborted`). Finally, `driver.storage_scans` and `driver.rpc_calls` are declared unsupported because the driver does not enable request-level metrics.

### pherf-distributed

```text
--scenario FILE [--schema FILE] [--properties FILE] [--agents N] [--weights W,...] [--seed N]
[--rows N] [--rate N] [--duration-ms N] [--threads N] [-- PHERF_OPTION...]
```

Runs a Pherf scenario across the Distributed Pherf agents through the controller's REST API and copies the resulting controller run bundle into the harness bundle. The plan format, REST API, and controller bundle layout are documented in `phoenix-pherf-distributed/README.md`, and `bin/px-pherf` manages the tier lifecycle. Its steady anchor is `steady@pherf`.

**The plan.** Each data-load or measurement verb submits one execution plan as a single controller test with one step. The step documents are the scenario file, every profile referenced by a `querySet` in the scenario, and the schema file, each registered under its base filename. Because the controller accepts only flat document names, any profile path containing `/`, any document name with characters outside `[A-Za-z0-9._-]` or a leading dot, or any two documents with the same filename exits with code 2. The agent count comes from `--agents` or defaults to `PX_PHERF_AGENT_COUNT` from `cluster/topology.env`, and the random seed comes from `--seed` or defaults to 8070. Run-level properties combine `--properties` followed by `pherf.verdict.noisyHost` (`true` when `PX_CONTAMINATION` is non-empty); appending that key last prevents the properties file from overriding it. Because each agent overlays run-level properties onto its own defaults, the test's properties file only needs to set the keys it customizes, matching the `pherf` driver. The plan's `runClass` comes from `PX_RUN_CLASS`. Because the driver manages `-l`, `-q`, `-label`, `-scenarioFile`, `-schemaFile`, `-disableSchemaApply`, `-runDurationMs`, `-threadCount`, `-targetRate`, and `-rowCountOverride`, passing any of them in `PHERF_OPTION` in any form exits with code 2. The controller's plan validator is the final authority: an HTTP 400 response emits a `FAIL` verdict row under `pherf.plan` naming the rejected JSON path and exits with code 1.

**prepare** waits until every agent needed by the plan reports `IDLE` and saves the final polled agent list to `agents.json`. Seeing a `FAULTED` agent aborts the wait immediately because a faulted state requires an explicit reset. Inside `setup@load`, the verb submits `plan-load.json` with step options `-schemaFile slice/<schema> -l` (or `-disableSchemaApply -l` when no schema file is given), plus `rows` and `weights` when supplied by the test. Because each agent runs Pherf in its working directory with staged documents under `slice/`, the agents apply the schema during load, and at most one `--schema` argument is allowed. The verb polls run status every `PX_POLL_INTERVAL_S` until the state leaves `RUNNING`, copies the controller bundle into `load/`, ends the test on the controller, and appends a row to `tests.tsv`. An `ABORTED` run (agent-side validation rejected the plan before launching the workload) writes a `FAIL` verdict row under `pherf.gate`, while any other terminal state besides `COMPLETE` writes `FAIL` under `pherf.load`; both exit with code 1. Against a harness cluster, `client` 0 then queries and records the effective `UPDATE_CACHE_FREQUENCY` for every table defined in the schema file.

**run** waits for the required agents to return to `IDLE` and submits `plan-run.json` with `-disableSchemaApply -q` plus `rate`, `durationMs`, `threads`, and `rows`. Inside `steady@pherf`, it starts the controller run, polls until the state leaves `RUNNING`, and writes `run.tsv`. It then fetches the run report into `report.json`, retrieves the controller bundle listing, and downloads each listed artifact into `controller/<path>` through a temporary `.part` file whose byte count must match the declared size. Every listed path must be relative, use only characters in `[A-Za-z0-9._/-]`, and contain no empty, `.`, or `..` segments, and `report.json` must match `controller/drivers/pherf/results_HDR/LATENCY_run.json`. The verb then ends the test. Verdict rows: `pherf.agents` lists the idle agents, `pherf.bundle` records `PASS` or `FAIL` with any failure cause, and `pherf.execution` records `FAIL` and exits with code 1 unless the run ended in `COMPLETE`. The controller bundle is copied for every terminal state so failed runs keep their diagnostic evidence. An HTTP 409 response when starting the run (for example from a faulted agent), an unresponsive controller, or a missing, busy, or `FAULTED` agent writes an `ERROR` verdict row under `pherf.agents` and exits with code 3, because the driver never resets an agent automatically. On TERM, the verb cancels any active controller run and stops any Java process in `client` 0 just like the other drivers. During `run`, after cancelling the active controller run, the handler copies the resulting `CANCELLED` bundle into `controller/` and appends its record to `tests.tsv`. Cancellation and bundle copy share an 8 s time budget that ends before `px-run` escalates to `KILL` 10 s after TERM: each call is bounded to finish `PX_TIMEOUT_GRACE_S` before the budget expires, and the status polling loop sleeps inside a `wait` built-in so the signal handler runs immediately on TERM. A complete copy records a `PASS` row for `pherf.bundle`; a copy cut short by the budget keeps every file that transferred completely, leaves the in-flight file at `<path>.part`, and records a `FAIL` row for `pherf.bundle` with the file count and failure cause. If TERM arrives after the verb has already written its own `pherf.bundle` row, both the existing copy and that verdict row are preserved.

**restore** ends every test listed in `tests.tsv`, where an already ended test idempotently returns HTTP 200. Against a harness cluster, it then drops the tables from the schema file through `client` 0 just as the `pherf` driver does. An unresponsive controller or `client` 0 exits with code 3. Against an external cluster, there is no `client` 0, so `pherf.tables` is recorded as `SKIP` and the tables stay in place.

**report** reads only the downloaded bundle copies. It appends the eight rows of the fleet verdict file, `controller/drivers/pherf/results_HDR/VERDICT_run.tsv`, to `verdicts.tsv` unchanged (five `pherf.health.*` rows and three `pherf.fleet.*` rows), using the same validation rules as `pherf`. It parses the merged latency report `LATENCY_run.json` to emit the same metrics as `pherf` and checks the header of the merged run histogram log. Because each open-loop schedule in the report belongs to one execution slot, its metrics bind to `schedule@<scenario>.<querySet>.<step>.<slot>`. From the report's `fleet` object, it emits per-slot metrics under `slot@<step>.<slot>`: `pherf.slot.{rate,threads,rows,samples}` (`count`) and `pherf.slot.start_lag_ms` (`duration`). It also emits fleet-wide metrics under `steady@pherf`: `pherf.fleet.agents` (`count`, the slot count of the largest step) and `pherf.fleet.start_skew_ms` (`duration`, the maximum start-skew bound across all steps). `achieved_qps` is total steady-state operations divided by the fleet report's time window. Because timestamps in the fleet report use the controller's clock, every emitted metric window is clamped to the host's steady window bounds.

**Unsupported.** Matching `pherf`, `pherf-distributed` declares `offered_rate`, `query_errors`, `driver.storage_scans`, and `driver.rpc_calls` unsupported.

### java-main

```text
[--cp FILE]... [--prepare FILE]... CLASS [ARG...]
```

Runs the Java main class named by the first test argument, passing all remaining arguments to it. Files or directories given via `--cp` are prepended ahead of the Phoenix client JARs. Each `--prepare` option names a SQL script following `psql --prepare`: its filename must end in `.sql` (otherwise `validate` emits `FAIL` for `java-main.prepare`), `prepare` runs it through `PhoenixRuntime` inside `setup@schema` and records `UPDATE_CACHE_FREQUENCY` for every table it creates, and `restore` drops those tables. This lets a class query its own user table even though earlier tests drop their tables during `restore`. Without `--prepare`, `prepare` opens no setup window. The driver passes the cluster JDBC URL via `-Dpx.jdbc.url=...` with `RequestMetric=true` appended. When the class opens its connection using `System.getProperty("px.jdbc.url")`, Phoenix enables request-level metrics (checked via `JDBCUtil.isCollectingRequestLevelMetricsEnabled`); a class that builds its own JDBC URL will not collect request metrics. The class may write ad hoc metrics to stdout, one per line:

```text
px-metric <key> <class> <value> <unit>
```

Each `px-metric` line is recorded as an aggregate metric under `steady@main`, while all other stdout lines pass through as normal program output. Any non-zero exit status from the Java class produces a `FAIL` verdict row. If the class emits no `px-metric` line for `query_errors`, `report` records `query_errors` as 0 when the class exited 0 and 1 otherwise. The driver declares phase anchors `setup@schema` (`prepare`) and `steady@main` (`run`), with `steady@main` as its steady anchor. Aside from `query_errors`, all standard steady-state metrics are declared unsupported because only the custom class knows what it measures.

## Dry runs

During a dry run, `px-run` or `px-suite` resolves each configured driver executable, calls its `describe` verb under `PX_TIMEOUT_VERB`, and checks the JSON output with `pb_describe_load`. No other verbs run, no substrate calls happen, and no run bundle is created. If any driver fails to resolve or returns a `describe` document rejected by `pb_describe_load`, the dry run exits with code 2.
