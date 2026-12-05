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


# Pherf offline analysis

The `-analyze` command evaluates completed Pherf runs offline without opening a database
connection. It computes medians and bootstrap confidence intervals for latency and throughput
metrics across replicate runs, checks that repeated runs of the same scenario produce equal
operation and row counts, and compares a candidate set against a baseline set. This document
describes the inputs, evaluation rules, exit codes, and report schema implemented in
`org.apache.phoenix.pherf.analysis`.

## Invocation

```
bin/pherf-standalone.py -analyze SET [-label LABEL]
bin/pherf-standalone.py -analyze BASELINE CANDIDATE [-label LABEL]
```

- Pass one directory to analyze a single set of replicates.
- Pass two directories to compare a baseline set against a candidate set. A baseline regression
  check and an A/B comparison run the same comparison; for an A/B test, pass A first.
- `-analyze` reads only `-label` (for the output report name) and ignores all workload execution
  options. Passing any number of directories other than 1 or 2 exits with status 1.

For harness run bundles, `px-bundle analyze SET [SET]` invokes this command with the build's JDK
and classpath and translates its exit codes.

## Inputs

A set is a directory whose immediate subdirectories are replicates, loaded in name order. Because
harness run IDs sort chronologically, a set of run bundles is processed in execution order. Regular
files placed directly inside a set directory are ignored. If any subdirectory is not a valid
replicate, analysis exits with status 1 and names the offending subdirectory.

Each replicate uses one of two layouts.

**Run bundle.** A directory containing `manifest.json` as written by the harness
(`dev/harness/docs/bundle-format.md`). Analysis reads the following files:

| Path | What the analysis uses |
|---|---|
| `manifest.json` | `bundle_format_version` (must be 1), `run.id`, `run.class`, `run.result`, `quiet_host.tags` and optional `sizing` (`null`, or an object with a non-empty string `digest`) |
| `drivers/pherf/results_HDR/LATENCY_run.json` | The latency report ([LATENCY.md](LATENCY.md)). |
| `drivers/pherf/results/RESULT_*_run.xml` | Legacy XML result files, when present. |

For a distributed fleet run, `px-bundle analyze` stages each replicate in this layout by linking
the top-level harness `manifest.json` next to the controller bundle's `drivers` directory, so the
run result, contamination tags, and cluster sizing come from the enclosing harness run.

**Bare results directory.** A Pherf `<pherf.default.results.dir>_HDR` directory without a manifest.
It must contain one `LATENCY_<label>.json` file. Analysis also reads matching
`RESULT_*_<label>.xml` files placed in the same directory when copied from the legacy results
directory for exact operation and row count checks. Because a bare directory declares no run class,
it is assigned the `undeclared` class: its timing evidence is never authoritative, it can be
compared only with other bare directories, and there is no CLI option to assign a class to it.

Analysis ignores `.hlog` files, interval logs, verdict files, CSV reports, and `metrics/*.tsv`
files in a bundle.

Legacy XML result files carry two fields not stored in the latency report: each scenario result
keeps the `<coGeneration>` element from the scenario definition (identifying co-generated
scenarios), and each measured query execution records a run time entry with its `resultRowCount`.
Runs executed with `-mt` do not produce XML result files.

### Refusals

Any of the following aborts analysis with exit status 1 without writing a report, and reports the
offending directory:

- A latency report whose `format`, `version`, or `recorder` parameters do not match
  `pherf-latency`, `1`, and (`lowestUs` 1, `highestUs` 600000000, `significantDigits` 3), since
  measurements from different histogram configurations are not comparable.
- A replicate missing a latency report, or a bare directory with more than one latency report.
- A run bundle with an unsupported `bundle_format_version`, a `run.class` other than `validation`
  or `measurement`, or a manifest missing any required field listed above.
- A run bundle whose `run.result` is `ERROR`, indicating an infrastructure or harness failure.
- A latency report or XML result file that cannot be read or parsed.
- A set directory that does not exist or has no replicate subdirectories.

## Metrics

Each metric is keyed by `(operation, phase, metric)`, using the operation and phase names from the
latency report.

| Metric | Keys | Value of one replicate |
|---|---|---|
| `p50Us`, `p90Us`, `p99Us`, `p999Us` | each `steady` key of each kind whose `count` is at least 2, 10, 100 and 1000 | the percentile from the latency report |
| `opsPerSec` | one key: operation `run`, phase `steady` | the `steady` counts of `query`, `scan`, `delete`, and `operation`, x 1000 / (`endMs` - `startMs`) |
| `count` | Every key across both phases. | The `count` recorded in the latency report. |
| `rows` | `<kind>:<scenario>:<query id>`, phase `steady` | the sum of `resultRowCount` over the query's run times in the XML results |

- Warmup keys contribute counts only. `maxUs` (a single sample) and `meanUs` are not evaluated.
- A percentile `q` is included for a replicate only when the key's `count` is at least
  `1 / (1 - q)`. Below that count, the HdrHistogram percentile degenerates to the slowest sample
  (`maxUs`). For example, a default query set of 10 executions reports `p50Us` and `p90Us` but
  omits `p99Us` and `p999Us`. This cutoff is a property of the percentile definition, not a tuning
  parameter.
- Throughput excludes `response` (which duplicates `query` counts) and `load` (which counts commit
  batches). A replicate where `endMs` equals `startMs` emits no throughput metric.
- The synthetic operation name `run` cannot collide with per-operation keys because operation keys
  always include a `:` separator.
- Latency and throughput metrics (the first two rows) undergo median calculation, bootstrap
  confidence intervals, and cross-set comparison. `count` and `rows` are used only for count
  parity.
- Within a set, each metric is aggregated across the replicates that report it, and the report
  records that replicate count as `n`.

### Whole-run values

Medians and confidence intervals are computed from the percentile values in each replicate's JSON
latency report instead of merging `.hlog` files. Pherf derives the JSON percentiles from the same
whole-run histogram written to the log, so both hold the same values per replicate. Treating each
replicate as the unit of independent experimental variation requires one summary value per
replicate for bootstrap resampling; pooling histograms across replicates would weight replicates by
operation count and hide run-to-run variance. Because analysis never reads interval timestamps from
`.hlog` files, it is also unaffected by the HdrHistogram log reader behavior that can report an
interval bound 1 ms low.

## Statistics

- **Median.** Replicate values are sorted ascending; for an even count, the median is the mean of
  the two middle values.
- **Interval.** Confidence intervals use a 95% percentile bootstrap of the median with 10,000
  resamples drawn with replacement, taking nearest ranks 250 and 9,750 of the sorted resample
  medians.
- **Seed.** Each metric uses an independent `java.util.Random` stream seeded with
  `mix64(8070 ^ fnv1a64(operation|phase|metric))` for a single set, and
  `mix64(8070 ^ fnv1a64(comparison|operation|phase|metric))` for a cross-set comparison (using the
  hash functions in `org.apache.phoenix.pherf.rules.IndexHash`). Because the JDK fixes the
  `java.util.Random` algorithm, the same inputs and seeds produce the same intervals on any JVM.
  Because each metric's seed and resamples depend only on its key and replicate values, a set gets
  the same confidence intervals whether analyzed alone, as a baseline, or as a candidate. The base
  seed 8070 is fixed, recorded in the report, and cannot be overridden on the command line.
- A set with one replicate produces a point interval whose lower and upper bounds equal that value.

## Comparison

For every latency or throughput key with values in both the baseline and candidate sets:

- `delta` is `median(candidate) - median(baseline)`.
- The confidence interval of `delta` comes from a two-sample bootstrap of
  `median(candidate*) - median(baseline*)`, drawing resamples independently from each set. Metrics
  are paired across sets by key; individual replicates are never paired across sets.
- `deltaPct`, `ciLowPct`, and `ciHighPct` scale `delta` and its interval bounds by
  `100 / median(baseline)`. When `median(baseline)` is 0, the outcome is `skip` and these
  percentage fields are omitted.

Comparison outcomes follow these rules:

| Outcome | Rule |
|---|---|
| `regression` | `deltaPct` exceeds 10% in the worse direction and the interval excludes 0. |
| `improvement` | `deltaPct` exceeds 10% in the better direction and the interval excludes 0. |
| `unchanged` | Does not meet the criteria for `regression`, `improvement`, or `skip`. |
| `skip` | The baseline median is 0. |

Higher values are worse for latency metrics; lower values are worse for `opsPerSec`. A shift of
exactly 10% is `unchanged`. The 10% threshold matches the tolerance implied by the harness minimum
throughput attainment of 90%. With 3 or fewer replicates per set, a bootstrap interval excluding 0
means the observed ranges of the two sets do not overlap. Keys present in only one set are listed
under `unpaired`.

At small replicate counts, actual coverage of a percentile bootstrap interval is below the nominal
95% level. For 3 replicates, the interval spans from the sample minimum to the sample maximum,
which covers the true median with 75% probability. For two independent samples of `n` observations
from the same distribution, the probability of non-overlap in a given direction by chance is
`1 / C(2n, n)`: 1/6 for `n=2`, 1/20 for `n=3`, 1/70 for `n=4`, and 1/252 for `n=5`. Each operation
key produces up to four metrics, any single regression sets the regression verdict row to `FAIL`,
and the analyzer applies no multiple-comparison correction. To limit false positives, a regression
triggers `FAIL` only when both sets have at least 3 observations for that metric (see Verdicts).
Even then, across roughly 10 metrics whose run-to-run variance approaches 10%, an unchanged build
has about a `1 - (19/20)^10` (40%) false-positive rate at 3 vs. 3 replicates, dropping to about 4%
at 5 vs. 5. For a reliable regression gate, run 5 replicates per set and run an A/A baseline
comparison first to verify zero regressions and measure the noise floor.

## Count parity

Count parity is checked within each set because replicates in a set are repeated runs of the same
configuration. Parity is not checked across sets because an A/B comparison with changed parameters
may intentionally change operation or row counts.

A count key is **exact** if an XML result file in any replicate of the set marks its scenario `S`
as co-generated. For a co-generated scenario `S`, exact operations are `<kind>:S:<query id>` and
`response:S:<query id>` for each query in the XML result, plus `load:S:<table>`. Exact parity
applies to both warmup and steady phases and to both `count` and `rows`. All other count keys are
advisory, including rule-based scenarios, `-mt` load profiles (which write no XML results), and
bare result directories without copied XML result files.

A closed-loop query in a co-generated scenario has deterministic counts only when every reader
thread completes `numberOfExecutions`. If any thread records fewer run times, it stopped at
`executionDurationInMs` (default 10000 ms), making its count time-dependent. When any replicate in
a set has a duration-limited thread for a query, that query's operations are demoted to advisory in
that set and the count report entry sets `reason`. Open-loop query sets are governed by a schedule
rather than an execution count, so this check does not apply to them.

If a key is present in some replicates of a set and missing from another, that absence counts as a
mismatch. If one replicate in a co-generated set is missing its XML result file, its missing row
counts trigger a parity failure on every exact `rows` key.

## Verdicts

The analysis report emits verdict rows using the harness verdict stream fields
(`dev/harness/docs/bundle-format.md`): `check`, `severity`, `class`, `source` (always `pherf`),
and `detail`. Severities follow the harness order `PASS` < `SKIP` < `ADVISORY` < `FAIL` < `ERROR`.

| check | class | Severity |
|---|---|---|
| `pherf.analysis.count_parity` | `count` | `FAIL` when an exact key differs in a set; `ADVISORY` when only advisory keys differ; `PASS` when all are equal; `SKIP` when no set has two or more replicates, or there is no count key |
| `pherf.analysis.regression` | `duration` | Two sets only. `FAIL` when a comparison with at least 3 values in each set is a regression; `ADVISORY` when each regression has fewer than 3 values in a set; `PASS` when there is no regression; `SKIP` when no key has a nonzero baseline median in both sets |

The `detail` field names either the first mismatched count key with its per-replicate values, or
the worst regression with its percentage shift and confidence interval. When a regression verdict
is demoted to `ADVISORY`, `detail` also states the reason (such as `fewer than 3 replicates in a
set`). Count parity verdicts are never demoted.

**Run class and authority.** Every replicate in an analysis (across both sets for a two-set
comparison) must have the same run class (`validation`, `measurement`, or `undeclared`). If any
replicate differs, analysis exits with status 66 without writing a report and prints each set,
replicate, and class. This check runs after loading all replicates and before computing statistics.

Timing evidence is authoritative only when three conditions hold: the common run class is
`measurement`, every replicate has an empty `quiet_host.tags` list, and all replicates ran with the
same cluster sizing (if any replicate records a `sizing` digest, every replicate across all sets
must record that same digest). When no replicate has a sizing record (such as bare result
directories or bundles written without sizing), the sizing check does not apply. If any authority
condition fails, every regression is demoted from `FAIL` to `ADVISORY`, and `detail` gives the
reason: the non-measurement run class, the contaminated replicates and their host tags, or one
representative replicate per distinct sizing with its digest, table, backend, and memory total (or
`no sizing record`). The first two conditions match the `px-report` authority policy; count parity
never depends on cluster sizing.

The top-level `result` of the report is the maximum severity across its verdict rows.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | The analysis report was written and contains no `FAIL` verdict row. |
| 1 | The invocation was invalid or an input could not be processed; no report is written. |
| 66 | Refused because replicate run classes differ; no report is written. |
| 67 | The analysis report was written and contains at least one `FAIL` verdict row. |

Offline analysis never exits with status 65, which is reserved for scenario validation.

## Report

Analysis writes `ANALYSIS<suffix>.json` to `pherf.default.results.dir`, where `<suffix>` matches
legacy result files (`_` plus the `-label` argument, or `_` plus a timestamp). At startup, analysis
deletes any existing report for the same label so a refusal never leaves a stale report behind. The
new report is written to a temporary file and atomically moved into place. Because the payload
omits generation timestamps, identical inputs and labels produce identical bytes.

| Field | Meaning |
|---|---|
| `format`, `version` | `pherf-analysis`, `1`. Increments only for changes an existing reader cannot read; readers ignore unknown fields. |
| `label` | The file suffix with its leading `_` removed. |
| `bootstrap` | Object recording `resamples` (10000), `confidencePct` (95), and `seed` (8070). |
| `regressionThresholdPct` | Fixed at 10. |
| `timingAuthoritative` | `true` when timing evidence is authoritative. |
| `sets` | One entry per analyzed set (fields below). |
| `comparisons` | Two sets only: one entry per key in both sets, sorted by key. |
| `unpaired` | Two sets only: `operation`, `phase`, `metric`, and `set` (`baseline` or `candidate`) for keys in one set only. |
| `verdicts` | Verdict rows, starting with count parity. |
| `result` | Maximum severity across all verdict rows. |

Each entry in `sets` contains:

| Field | Meaning |
|---|---|
| `role` | `set` for one set, or `baseline` / `candidate` for two sets. |
| `dir` | Set directory path as passed on the command line. |
| `runClass` | Common run class of the replicates in the set. |
| `replicates` | Each replicate in order: `name`, `layout` (`bundle` or `bare`), `runId` and `result` (bundles only), `runClass`, `contamination` (tags), `sizing` (digest, when recorded), `latencyReport` and `xmlResults` (paths within the replicate), and `coGenerated` (co-generated scenario names). |
| `metrics` | Each latency and throughput key: `operation`, `phase`, `metric`, `values` (one per replicate in order; null when absent), `n`, `median`, `ciLow`, `ciHigh`. |
| `counts` | Each count key: `operation`, `phase`, `metric` (`count` or `rows`), `values` (as above), `exact`, `equal`, and `reason` when a co-generated key is advisory because a thread stopped on time. |

Each entry in `comparisons` records `operation`, `phase`, `metric`, `baselineMedian`,
`candidateMedian`, `delta`, `deltaPct`, `ciLowPct`, `ciHighPct`, and `outcome`.

Analysis also prints a summary to stdout listing each replicate with its run class and
contamination tags, every regression and improvement, the verdict rows in verdict-stream format,
the overall result, and the report path. It does not write a separate verdict TSV file because
offline analysis is not a harness step.

## Limits

- A co-generated open-loop query set whose schedule drops overdue arrivals (under lag policy
  `DROP`) or stops early does not produce deterministic operation counts, so count parity reports
  `FAIL`. Schedule `late` counters and peak lag are timing measurements and are excluded from count
  parity. Closed-loop query sets that hit their duration limit are treated as advisory (see Count
  parity).
- All count keys from a `-mt` load profile run are advisory because `-mt` does not write XML result
  files.
- A bare results directory needs copied XML result files to enforce exact count parity and evaluate
  query row counts.
- Cross-set comparisons pair metrics by key name, so baseline and candidate sets must use matching
  scenario names and query IDs.
- Because legacy XML result files from long runs can be large, analysis parses them one replicate
  at a time.
- Comparing sets with one replicate each collapses every confidence interval to a point, reducing
  the comparison to the threshold check; any regression with fewer than 3 observations in either
  set is reported as `ADVISORY`.
