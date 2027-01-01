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

# How to read Pherf results, grade a run and compare replicates

A single benchmark run is only one sample from a noisy system. Before acting on any number, confirm that the run delivered the declared workload, read the latency keys that match your question, and compare replicate sets so normal run-to-run variance is not mistaken for a real change. For end-to-end validation workflows, see [Smoke test a fix or feature][smoke-test] and [A/B test a code or configuration change][ab-test] (linked from the [harness HOWTO hub][harness-hub]). The full format and grading rules are documented in [VERDICT.md][verdict-doc], [LATENCY.md][latency-doc], and [ANALYSIS.md][analysis-doc].

## Before you start

- Set up the `pherf` launcher `$PX_OUT/howto/pherf-env.sh` and a completed build from [How to run your first Pherf workload][first-run], along with JDK 17 and `jq`.
- Steps 1-2 need a running cluster whose ZooKeeper quorum is reachable from your host and assigned to `ZK` (as in step 4 of that guide). Steps 3-7 run offline and need neither a cluster nor `-z`.
- When running through the harness, the same output files are stored inside each result bundle; see [Harness bundles](#harness-bundles).

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p06"; mkdir -p "$HOWTO/work"
. "$PX_OUT/howto/pherf-env.sh"
cd "$HOWTO/work"
```

Run every command from `$HOWTO/work`, where Pherf writes its `RESULTS` and `RESULTS_HDR` directories. Transcripts for offline commands come from direct runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, while 48 GiB figures remain estimates until run directly on that host.

## Make replicate runs

1. Copy the reference scenario and its profile, then run three interleaved rounds of baseline and candidate runs:

   ```sh
   cp "$PHX_ROOT"/phoenix-pherf/config/reference/relational_{scenario,smoke_profile}.xml "$HOWTO/"
   REF=(-z "$ZK" -l -q -disableSchemaApply -scenarioFile "$HOWTO/relational_scenario.xml")
   for i in 1 2 3; do
     pherf "${REF[@]}" -label "base$i" 2>>"$HOWTO/runs.log"
     pherf "${REF[@]}" -label "cand$i" -connectionCache 2>>"$HOWTO/runs.log"
   done
   ls RESULTS_HDR | grep VERDICT
   ```

   `ls` lists six verdict files from `VERDICT_base1.tsv` through `VERDICT_cand3.tsv`. Each replicate reloads the table (`-l`) because the workload deletes half of its rows, so every run starts from the same state. Because the scenario uses co-generation, every replicate runs the exact same 100 operations (70 point lookups, 20 range scans, and 10 range deletes). The two sets differ only in `-connectionCache` (which reuses a cached connection so query latency excludes connection setup), and interleaving the runs spreads any gradual host drift across both sets. A zero exit code does not mean the run was healthy, because the health verdict never changes Pherf's exit status.

2. After the cluster runs finish, drop the benchmark table; the rest of this guide runs offline:

   ```sh
   pherf -z "$ZK" -disableSchemaApply -drop 'PHERF\.REF_RELATIONAL' 2>"$HOWTO/drop.log"
   ```

## Read one run

| File | What it answers |
|---|---|
| `RESULTS_HDR/VERDICT_<label>.tsv` | Was the run healthy: did the client deliver the load? Read it first. |
| `RESULTS_HDR/LATENCY_<label>.json` | Counts and us percentiles per operation key and phase. |
| `RESULTS_HDR/LATENCY_<label>.hlog` | The full histograms, for HdrHistogram tools ([LATENCY.md, Histogram logs][latency-hlog]). |
| `RESULTS/RESULT_*_<label>.*` | Legacy whole-ms CSV and XML; the XML is needed for count parity. |

Pherf writes an interval histogram log (`LATENCY_<label>_intervals.hlog`) only when `pherf.default.hdr.intervalMs` is set. Legacy report durations are rounded half-up to whole milliseconds and `AVG_*` columns use truncating integer division, so use the HDR artifacts when evaluating operations that finish in a few milliseconds ([LATENCY.md, Legacy reports][latency-legacy]).

<!-- The steps keep one number sequence through the whole guide. -->
<!-- markdownlint-disable MD029 -->

3. Check the run health verdict with `cut -f1-2 RESULTS_HDR/VERDICT_base1.tsv`:

   ```text
   pherf.health.attainment    PASS
   pherf.health.saturation    PASS
   pherf.health.client_pool   PASS
   pherf.health.tail_latency  PASS
   pherf.health.read_skew     SKIP
   ```

   | Check | Class | FAIL when (default) | What a FAIL means |
   |---|---|---|---|
   | `pherf.health.attainment` | duration | lowest open-loop attainment < `attainment.minPct` (90) | the client did not offer the declared rate; the latency is for a different workload |
   | `pherf.health.saturation` | duration | peak dispatch lag > `lag.maxMs` (1000 ms) | arrivals queued; workers or the cluster could not keep up (detail names which) |
   | `pherf.health.client_pool` | count | any task waited for a pool thread | client thread starvation, not cluster performance |
   | `pherf.health.tail_latency` | duration | a steady p99 > `tail.p99MaxMs` (1000 ms) or p99.9 > `tail.p999MaxMs` (5000 ms) | the tail is over your bound |
   | `pherf.health.read_skew` | share | busiest server's reads / mean > `readSkew.max` (1.5) | load is concentrated on one server |

   Each verdict file has five TAB-separated rows formatted as `check severity class source detail`, with severities ordered `PASS < SKIP < ADVISORY < FAIL < ERROR`. Thresholds are configured via `pherf.verdict.<name>` properties in `pherf.properties` ([VERDICT.md, Thresholds][verdict-thresholds]). `read_skew` reports SKIP here because `pherf.verdict.serverJmx` is unset and the measurement window is under 60 s. With JMX endpoints configured and a steady window of at least 60 s, this single-region table would FAIL the check across three RegionServers because every read lands on one server. Setting `pherf.verdict.noisyHost=true` downgrades any `duration` FAIL to ADVISORY and prefixes the detail message with `noisy host (pherf.verdict.noisyHost): FAIL reads as ADVISORY`; count, share, and ERROR rows are never downgraded.

4. Extract microsecond percentiles from the JSON latency report:

   ```sh
   jq -r '.histograms[] | [.operation, .phase, .count, .p50Us, .p99Us, .p999Us] | @tsv' \
     RESULTS_HDR/LATENCY_base1.json
   ```

   ```text
   delete:referenceRelational:rangeDelete         steady  10  5871   8131   8131
   load:referenceRelational:PHERF.REF_RELATIONAL  steady  20  35967  55871  55871
   query:referenceRelational:lookup               steady  70  2901   7443   7443
   response:referenceRelational:lookup            steady  70  3295   7835   7835
   response:referenceRelational:rangeDelete       steady  10  6419   8471   8471
   response:referenceRelational:rangeScan         steady  20  3711   4927   4927
   scan:referenceRelational:rangeScan             steady  20  3317   4595   4595
   ```

   The columns show the operation key `<kind>:<scenario>:<name>`, phase (`steady` or `warmup`), sample count, and the p50, p99, and p99.9 percentiles in microseconds. Each prefix marks what the timer measures:

   - `query`, `scan`, `delete`: one statement execution from connection acquisition until the last row is read (or until commit completes for a DELETE). Under an open-loop schedule, this is the service time.
   - `response`: recorded only for open-loop schedules in the `steady` phase, measuring from the scheduled arrival timestamp until the last row is read.
   - `load`: one committed write batch during data loading. `operation`: one operation executed in a `-mt` (multi-tenant) load profile.

   For any individual sample, `response` equals scheduling lag plus service time, so `response` minus `query` reflects time spent waiting in the client ([service time and response time][queue]). Here, the lookup median response time of 3295 us versus 2901 us service time points to roughly 0.4 ms of client wait time (subtracting two percentiles only approximates queueing delay).

   Sample counts should match the declared schedule: 70, 20, and 10 executions plus 20 load batches. Because failed operations record no sample, a lower count signals failures, while values clustered near `timeoutDuration` indicate timeouts. With only 10 samples, p99 and p99.9 both return the single slowest sample ([samples per percentile][sample-count]). For the full latency distribution, read the `.hlog` file, which is a standard HdrHistogram log in microseconds ([LATENCY.md, Histogram logs][latency-hlog]). Do not apply coordinated-omission correction to this log, because the `response` keys already measure from each request's scheduled arrival time ([coordinated omission][omission]).

## Compare replicates

5. Stage the replicate set directories:

   ```sh
   for s in base cand; do
     for i in 1 2 3; do
       mkdir -p "$HOWTO/sets/$s/r$i"
       cp RESULTS_HDR/*_"$s$i"[._]* RESULTS/RESULT_*_"$s$i".xml "$HOWTO/sets/$s/r$i/"
     done
   done
   ```

   A replicate set is a directory whose immediate subdirectories each hold one replicate containing a single `LATENCY_<label>.json` file, matching the layout in step 13 of [How to run your first Pherf workload][first-run]. Copying the legacy XML report alongside the HDR files tells the analyzer that the scenario uses co-generation (requiring exact count parity) and supplies the returned row count for each query. A bare directory with no bundle manifest gets the `undeclared` run class: its timing results are never authoritative, and it can only be compared against other bare directories.

6. Run the offline analyzer on one set with `pherf -analyze "$HOWTO/sets/base" -label base 2>/dev/null`:

   ```text
   Set set $HOWTO/sets/base: run class undeclared
     r1 bare class undeclared contamination none
     r2 bare class undeclared contamination none
     r3 bare class undeclared contamination none
   pherf.analysis.count_parity  PASS  count  pherf  10 count key(s) equal in 1 set(s)
   Analysis: PASS. Report: RESULTS/ANALYSIS_base.json
   ```

   The analyzer prints a human-readable summary to stdout, logs operational details to stderr, and writes the JSON report to `RESULTS/ANALYSIS_base.json`. The 10 count keys cover the sample counts of the 7 latency keys plus the returned row counts of the 3 queries. Count parity is checked across replicates inside each set; for a co-generated scenario, any mismatch produces a FAIL verdict that is never demoted, because host conditions cannot change operation counts ([ANALYSIS.md, Count parity][analysis-parity]). Running the analyzer on a set whose third replicate executed 105 arrivals instead of 100 produces this verdict row and exits with code 67:

   ```text
   pherf.analysis.count_parity  FAIL  count  pherf  6 co-generated key(s) differ, 0 rule-based; first: set query:referenceRelational:lookup steady count: r1=70 r2=70 r3=74
   ```

   In the JSON report, `.sets[0].metrics[]` stores `n`, `median`, `ciLow`, and `ciHigh` for each metric using a 95% bootstrap confidence interval with a fixed seed so repeated runs produce the same bounds. With 3 replicates, the interval runs from the minimum to the maximum observation (for lookup `p50Us`, median 2901 us, interval 2681 to 3157 us). Because lookup has 70 samples per run, only `p50Us` and `p90Us` are emitted.

7. Compare baseline and candidate sets, passing the baseline directory first:

   ```sh
   pherf -analyze "$HOWTO/sets/base" "$HOWTO/sets/cand" -label ab 2>/dev/null |
     grep -E '^(Improvement|Regression|pherf|Analysis)'
   ```

   ```text
   Improvement delete:referenceRelational:rangeDelete steady p50Us -25.8% [-34.1%, -5.1%]
   Improvement delete:referenceRelational:rangeDelete steady p90Us -25.2% [-32.3%, -4.0%]
   Improvement query:referenceRelational:lookup steady p50Us -41.7% [-51.0%, -27.6%]
   ...
   pherf.analysis.count_parity  PASS  count     pherf  20 count key(s) equal in 2 set(s)
   pherf.analysis.regression    PASS  duration  pherf  15 metric(s) compared, no regression, 12 improvement(s)
   Analysis: PASS. Report: RESULTS/ANALYSIS_ab.json
   ```

   For each metric, the analyzer computes candidate median minus baseline median as a percentage of the baseline median, paired with a two-sample bootstrap confidence interval. A metric is marked `regression` or `improvement` only when the median shifts by more than 10% and the confidence interval excludes 0 on that side; otherwise it is `unchanged`. Higher values are worse for latency metrics, and lower values are worse for `opsPerSec`. Here 12 of the 15 metrics improved (including -41.7% on lookup p50), while `load` and `run opsPerSec` stayed unchanged because connection caching affects only query connections and the open-loop arrival rate is fixed. `.comparisons[]` in `RESULTS/ANALYSIS_ab.json` lists all 15 comparisons. When comparing bare directories, any regression is capped at ADVISORY because their run class is `undeclared`.

<!-- markdownlint-enable MD029 -->

## Read the answer

- **One run.** Read the health verdict first: PASS on attainment and saturation confirms that the client delivered the declared schedule, and PASS on `client_pool` confirms that tasks did not wait for executor threads. Once the run is healthy, compare the `response` latency percentiles against your target and compare the service keys to separate cluster time from client queueing delay.
- **A set.** Check for PASS on `count_parity` first to verify that all replicates ran the same work. Use the replicate median as the point estimate and the confidence interval to gauge run-to-run noise; a wide interval calls for more replicates, a quieter host, or a longer measurement window ([replicates][replicates]).
- **Two sets.** A regression FAIL is authoritative only when every replicate ran in the measurement class with no contamination tags, the same sizing digest, and at least 3 replicates per set ([the authority rule][authority]). An ADVISORY verdict means the numbers point toward a regression, and the detail message explains why the result is not authoritative. An `unchanged` result does not prove there is no effect, since shifts smaller than the fixed 10% threshold are not flagged.
- **A gate.** With only 3 replicates per side, a false-positive regression on at least one metric is likely by chance. An automated regression gate should use 5 replicates per set after confirming baseline stability with an A/A comparison of two baseline sets ([ANALYSIS.md, Comparison][analysis-comparison]).

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Report written, no `FAIL` verdict row. |
| `1` | Bad invocation or unusable input; no report written (any older report for the label is deleted). |
| `66` | Replicate run classes differ; no report written. |
| `67` | Report written with at least one `FAIL` verdict row. |

`-analyze` never exits with code 65, which is reserved for the scenario validator. Because a Pherf load or query run does not reflect the health verdict in its exit status, a CI job should check `VERDICT_<label>.tsv` for single-run health, gate A/B comparisons on the `-analyze` exit code, and archive the JSON report (which is byte-for-byte identical for identical inputs). For automated CI workflows, see [Let an agent validate its own change][agent-validation].

## Harness bundles

In a harness result bundle, these Pherf files live under `drivers/pherf/results_HDR/` with the fixed label `run`. Running `px-bundle verdicts "$RUN" 'pherf.*'` prints the Pherf verdict rows after any harness-level severity downgrades. Because the bundle manifest records the run class, contamination tags, and cluster sizing digest, the offline analyzer enforces the authority rule automatically. If `$SETS` holds one directory of replicate bundles per side, as built in [A/B test a code or configuration change][ab-test], run:

```sh
px-bundle analyze "$SETS/baseline" "$SETS/candidate"
```

```text
pherf.analysis.count_parity  PASS      count     pherf  4 count key(s) equal in 2 set(s)
pherf.analysis.regression    ADVISORY  duration  pherf  3 regression(s) of 9 metric(s); worst: query:px_fleet:lookup steady p90Us +44.1% [+35.5%, +47.9%]; timing is not authoritative: run class validation
result  ADVISORY  0  .../analysis/20261129T101512Z-3f7q/RESULTS/ANALYSIS_20261129T101512Z-3f7q.json
```

Each set directory lives under `PX_OUT` and holds individual result bundles as immediate subdirectories. `px-bundle analyze` invokes the offline analyzer using the JDK and class path recorded by `px-cluster build`. It exits with 0 when no row reports FAIL, 1 when at least one row reports FAIL, 2 when a set is rejected or mixes run classes (matching analyzer exit codes 1 or 66), and 6 when no build record exists. In the output above, the regression verdict is ADVISORY because the bundles ran under the validation run class ([the Pherf driver][pherf-driver]). A Distributed Pherf run is analyzed through its controller bundle, whose latency report merges raw histograms across all participating agents for each operation key; never average percentiles across agents ([merged fleet histograms][fleet-merge], [How to run a plan on a fleet][first-fleet]).

## See also

- [Pherf offline analysis (ANALYSIS.md)][analysis-doc]
- [How to generate verifiable data with co-generation][co-gen]
- [Plan a trustworthy measurement][protocol]

[first-run]: 01-first-pherf-run.md
[co-gen]: 04-co-generation.md
[verdict-doc]: ../../VERDICT.md
[verdict-thresholds]: ../../VERDICT.md#thresholds
[latency-doc]: ../../LATENCY.md
[latency-hlog]: ../../LATENCY.md#histogram-logs
[latency-legacy]: ../../LATENCY.md#legacy-reports
[analysis-doc]: ../../ANALYSIS.md
[analysis-comparison]: ../../ANALYSIS.md#comparison
[analysis-parity]: ../../ANALYSIS.md#count-parity
[harness-hub]: ../../../dev/harness/docs/howto/README.md
[smoke-test]: ../../../dev/harness/docs/howto/smoke-test-a-change.md
[ab-test]: ../../../dev/harness/docs/howto/ab-test-a-change.md
[agent-validation]: ../../../dev/harness/docs/howto/agent-driven-performance-validation.md
[pherf-driver]: ../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver
[protocol]: ../../../dev/harness/docs/howto/measurement-protocol.md
[replicates]: ../../../dev/harness/docs/howto/measurement-protocol.md#replicates
[authority]: ../../../dev/harness/docs/howto/measurement-protocol.md#the-authority-rule
[omission]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#coordinated-omission
[queue]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#service-time-and-response-time
[sample-count]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#samples-per-percentile
[fleet-merge]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#merged-fleet-histograms
[first-fleet]: ../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md
