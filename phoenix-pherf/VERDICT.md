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

# Pherf health verdict

At the end of a run, Pherf evaluates five health checks and writes the results to a verdict file.
This document describes that artifact, whose rows are copied into the result bundle by the harness
Pherf driver and read by `px-report`. The implementation lives in
`org.apache.phoenix.pherf.verdict`.

The verdict is an output-only artifact and is always enabled with no configuration switch. It never
changes the exit code of a run: failures to delete a prior verdict file or to write the new one are
logged without failing execution.

## Location and lifecycle

The verdict is written to `<pherf.default.results.dir>_HDR/VERDICT<suffix>.tsv` next to the latency
report `LATENCY<suffix>.json` (see [LATENCY.md](LATENCY.md)). The `<suffix>` token is `_` followed
by the `-label` argument value, or `_` followed by a generated timestamp.

- Every run that executes a scenario file (including a run that ends with a failure) writes the
  verdict file along with the latency report. Runs that execute no scenario produce neither file.
- When latency recorders start, Pherf deletes any existing verdict file with the same label so a
  stale verdict is never paired with a new report.
- When the measured workload begins (right after a `-l` data load finishes, or before a `-mt`
  workload starts), Pherf takes the baseline sample of server read counts.
- After writing the latency report, Pherf takes the final server read sample, evaluates the five
  checks, writes the verdict to a temporary file, and atomically renames it into place so readers
  never see a partial file.
- If writing the latency report fails, Pherf skips writing the verdict file as well.
- No verdict file is added to the legacy results directory.

## Format

The file is a harness verdict stream matching the `verdicts.tsv` schema in
`dev/harness/docs/bundle-format.md`:

- UTF-8 encoded with LF line endings and no header line.
- Five rows, one per check, in the order shown in the table below.
- Five TAB-separated fields per row: `check severity class source detail`.
- `severity` is one of `PASS`, `SKIP`, `ADVISORY`, `FAIL`, or `ERROR`, in increasing severity order.
- `class` is the evidence class: `count`, `share`, or `duration`.
- `source` is always `pherf`.
- `detail` is human-readable diagnostic text, including the reason when a check produces `SKIP`;
  tabs, CR, and LF characters in a field are replaced with spaces.

Only `FAIL` and `ERROR` count as check failures. `ERROR` indicates an infrastructure problem rather
than a workload problem, specifically that Pherf could not read a configured server read-count
source.

## Checks

| check | class | FAIL when | SKIP when |
|---|---|---|---|
| `pherf.health.attainment` | duration | Minimum is below `attainment.minPct`. | No schedule ran. |
| `pherf.health.saturation` | duration | Highest peak lag exceeds `lag.maxMs`. | No schedule ran. |
| `pherf.health.client_pool` | count | A task waited for a pool thread. | No task used the pool. |
| `pherf.health.tail_latency` | duration | A p99 or p99.9 exceeds its bound. | No key is measured. |
| `pherf.health.read_skew` | share | Server read skew exceeds `readSkew.max`. | See rules below. |

A value equal to its configured threshold passes.

**Attainment.** For each open-loop query set that scheduled at least one operation and started,
attainment is `completed / scheduled x min(1, durationMs / elapsed)`, where `durationMs` is the
declared schedule window and `elapsed` is `lastTakeMs - startMs` (floored at 1 ms). These inputs
come from the `schedules` entries in the latency report. Because `lastTakeMs` records when a worker
last pulled an operation from the dispatch queue, the service time of the final operations is
excluded from `elapsed`. A schedule that stops on duration after dropping operations, or after
building a queued backlog that workers drain past the declared window, gets a lower attainment
score. A schedule that stops early is graded over the portion that ran. The detail identifies the
lowest-scoring query set. Closed-loop runs and `-mt` load profile runs have no schedule entries, so
the check reports `SKIP`.

**Saturation.** Peak scheduling lag comes from `maxDriftUs` on each schedule entry, measuring the
delay between an operation's intended dispatch time and when a worker pulled it from the queue. Lag
accumulates only while arrivals outpace worker completion. The detail reports the worst query set's
peak queue depth against its queue bound (equal to concurrency), peak in-flight operations
(`maxInFlight`) against concurrency, and late and dropped counts. A peak queue depth reaching the
bound means workers could not keep up with the arrival rate. When peak lag exceeds the threshold
while the queue stays below its bound, two causes are possible: if peak in-flight operations reached
concurrency, all workers were busy and the bottleneck is in the cluster; if at least one worker
stayed free, the dispatcher thread fell behind and the bottleneck is on the client. A schedule
whose queue hits capacity while keeping peak lag within the threshold passes. Cause attribution is
included in the detail only on `FAIL`.

**Client pool.** Pherf runs general workloads and closed-loop query runners on one fixed-size
thread pool sized by `pherf.default.threadpool`. A task waits whenever the number of unfinished
tasks already submitted exceeds the thread count at submission time. When that happens, the run
falls short of its declared concurrency due to client thread starvation rather than cluster
performance. The detail reports peak concurrent task demand, which is the minimum pool size needed
to avoid thread contention. Open-loop workers run outside this shared pool and are graded by the
saturation check instead, so the two checks measure independent sources of contention. Any wait
fails this check; it has no tunable threshold.

**Tail latency.** Evaluates the run-total histogram for every `steady` phase key of kind `query`,
`scan`, `delete`, `response`, or `operation` in the latency report, comparing the JSON summary's
p99 and p99.9 percentiles against their bounds. Both `load` keys and `warmup` phase keys are
excluded. The detail identifies the worst offending key and the total number of keys over a bound.

**Read skew.** Server read skew is the read count of the busiest server divided by the mean read
count across all configured servers, including servers with zero reads. The check reports `SKIP`
when no read-count source is configured, when the run ended before the measured workload began,
when the sampling window is under 60 s, when fewer than 2 servers are configured, when total reads
are zero, or when any server's read counter decreased between samples (indicating a region move or
server restart). The check reports `ERROR` if any configured server source cannot be read on either
the initial or final pass.

## Server reads

Pherf queries the RegionServer JMX servlet directly because it does not track server-side read
counts internally. For each base URL in `pherf.verdict.serverJmx`, Pherf requests
`<url>/jmx?qry=Hadoop:service=HBase,name=RegionServer,sub=Tables` at the start of the measured
workload and again at the end of the run, with a 10 s connect and read timeout. The read window is
measured between the completion times of the two passes. Each server's read count is the sum of
`Namespace_<namespace>_table_<table>_metric_readRequestCount` across all user tables, excluding
tables in the `hbase` and `SYSTEM` namespaces and `SYSTEM.*` tables in the default namespace. A
server with no table metrics bean gets a count of 0, and the configured base URL identifies the
server in the verdict detail.

Operational limitations:

- JMX counters are not instantaneous. Each RegionServer refreshes table-level aggregates every
  `hbase.regionserver.metrics.period` (5 s by default), and the JMX servlet caches responses for
  one metrics2 period (10 s by default). Any sample can lag live execution by about 15 s, with
  independent phase offsets per server. To bound this jitter, the check requires a minimum read
  window of 60 s and returns `SKIP` for shorter runs; smoke-length runs are not graded, and longer
  windows still carry up to about 15 s of read traffic uncertainty per server.
- The sampling window begins after a `-l` data load completes, so it still includes warmup
  executions performed by query sets.
- Per-table counters aggregate reads across regions currently online on that server, so an
  in-flight region move shifts the count. Concurrent reads from external clients against user
  tables are also counted, and SPNEGO authentication is not supported.

## Thresholds

All verdict settings are keys in `pherf.properties`; an omitted or empty property uses its default.
Pherf validates these properties at startup. An invalid value aborts the run before any database
connection opens, exiting with code 1 and an error message naming the offending key.

| key | default | rule |
|---|---|---|
| `pherf.verdict.attainment.minPct` | `90` | Decimal number in (0, 100]. |
| `pherf.verdict.lag.maxMs` | `1000` | Decimal number greater than or equal to 0. |
| `pherf.verdict.tail.p99MaxMs` | `1000` | Decimal number greater than 0. |
| `pherf.verdict.tail.p999MaxMs` | `5000` | Decimal number greater than 0. |
| `pherf.verdict.readSkew.max` | `1.5` | Decimal number greater than or equal to 1. |
| `pherf.verdict.noisyHost` | `false` | `true` or `false`. |
| `pherf.verdict.serverJmx` | empty | Unique comma-separated `http`/`https` info server base URLs. |

Default values for `attainment.minPct` and `tail.p99MaxMs` match the harness thresholds
`steady.attainment_pct.min` and `steady.p99_ms.max`. Threshold bounds in ms are compared directly
against microsecond measurements without rounding. Note that `lag.maxMs` is separate from the
`maxLagMs` attribute on an open-loop query set: the query set attribute controls per-arrival late
marking or dropping during execution, while this property grades overall run health. Verdict
thresholds live in host configuration rather than scenario files because they grade execution
health in a given host environment.

## Noisy host

When `pherf.verdict.noisyHost` is `true`, any `FAIL` verdict in the `duration` evidence class
(attainment, saturation, and tail latency) is downgraded to `ADVISORY`, with the downgrade noted in
its detail text. Verdicts in the `count` or `share` class and any `ERROR` row are unchanged, and no
severity is ever raised. This matches the contaminated-run downgrade policy in `px-report`. The
harness sets this property when it detects host contamination; Pherf does not read environment
variables.

## Use by the harness

The harness Pherf driver runs Pherf with a fixed `-label`, copies `results_HDR` into the artifact
bundle, and appends the generated verdict rows verbatim to `verdicts.tsv`. `px-report --verdict`
can also read the verdict file directly. With label `run`, the driver reads `VERDICT_run.tsv`,
enables the noisy-host flag when host contamination is detected, and sets `pherf.verdict.serverJmx`
from the cluster topology only when invoked with `--read-skew`. Set `pherf.verdict.serverJmx` only
for tests that evaluate read balance over at least 60 s, since a single-region table on 3
RegionServers will fail the read skew check.
