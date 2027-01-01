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

# Iterate on a scenario and watch the system respond

When modeling a mixed workload (for example, point lookups, short scans, and range deletes at a few hundred operations per second with a 50 ms p99 latency target), it helps to iterate quickly as you adjust arrival rate, operation mix, row count, concurrency, or schema. This guide shows how to run a fast edit-validate-measure loop on a single kept cluster. To compare two builds or configurations, see [A/B test a change](ab-test-a-change.md); to find the highest sustainable throughput rate, see [Find the throughput limit](find-the-throughput-limit.md). Command outputs that do not require an active cluster are verbatim; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, while 48 GiB figures are estimates pending runs on that host.

## What you need

- The default topology (3 DataNodes and 3 RegionServers) in the `validation` class, keeping one cluster running for the session. With `docker/env/host-24g.env` it fits with 4289 MiB to spare, so close other applications that use much memory.
- A completed `px-cluster build` (`$PX_OUT/build/phoenix/build.tsv` provides the paths used by the offline validator).
- Expect a few seconds per offline validation, about 1 minute for cluster bring-up, and roughly 2 minutes per iteration. Shared setup instructions are in the [hub](README.md).

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/iterate"; mkdir -p "$HOWTO/work"
```

## Run it

Each iteration follows the same loop: edit the scenario or options, validate offline with the exact run flags, execute against the running cluster, inspect the summary metrics, and record one row. Change only one variable per iteration so its effect is clear.

1. **Copy the reference scenario and edit the lines that shape the workload.**

   ```sh
   cp phoenix-pherf/config/reference/relational_{scenario,smoke_profile}.xml "$HOWTO/"
   ```

   The scenario file defines the table, row count, queries, and concurrency, while the accompanying profile file defines the arrival rate curve and operation mix. Keep both files in the same directory because the `profile` attribute resolves relative to the scenario file.

   ```xml
   <!-- relational_scenario.xml -->
   <scenario tableName="PHERF.REF_RELATIONAL" rowCount="200000" name="referenceRelational">
   <querySet concurrency="4" profile="relational_smoke_profile.xml">
   <!-- relational_smoke_profile.xml -->
   <openLoop arrival="POISSON" seed="8070" maxLagMs="250" lagPolicy="LATE">
       <stage durationMs="60000" rate="200"/>
       <operation kind="SELECT" weight="80"/>
       <operation kind="SCAN" weight="15"/>
       <operation kind="DELETE" weight="5"/>
   ```

   These settings define the baseline workload: 200000 rows, 4 workers, Poisson arrivals at 200/s for 60 s with a fixed seed (so every run sees the same arrival sequence), and an 80/15/5 mix. Setting `maxLagMs` to 250 counts any operation dispatched more than 250 ms late as `late`. For authoring details, see [How to author a scenario and validate it offline][p-author] and [How to drive an open-loop workload with profiles and operation mixes][p-openloop].
2. **Validate offline with the options you will run with.** Because the pre-run gate checks the files as written, the driver's `validate` verb checks only file existence and naming, and `px-run --dry-run` does not parse the scenario, running Pherf's offline validator with your exact launch overrides is the only way to check the effective configuration before spending cluster time.

   ```sh
   B="$PX_OUT/build/phoenix/build.tsv"
   JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
   PHERF_CP="$(awk -F '\t' '$1 == "pherf_classpath" { print $2 }' "$B")"
   pherf() { "$JAVA" -cp "$PHERF_CP" org.apache.phoenix.pherf.Pherf "$@"; }
   (cd "$HOWTO/work" && pherf -validate -disableSchemaApply -label it \
     -scenarioFile "$HOWTO/relational_scenario.xml" -q -targetRate 800 -threadCount 16 \
     2>"$HOWTO/validate.log")
   echo "exit=$?"
   ```

   ```text
   Validation: 0 error(s) in 2 file(s). Report: RESULTS/VALIDATION_it.json
   exit=0
   ```

   The count of `2 file(s)` covers the scenario and its profile. The `-q` flag is required when passing launch overrides. If validation fails with exit code 65, it prints one finding per line; fix the first finding and re-run validation.

| You wrote | Finding | Fix |
|---|---|---|
| `arrival="POISSON"` without `seed` | `openloop.seed` | Add `seed="N"` so every run sees the same arrival sequence |
| a query whose kind has no `<operation>` weight | `openloop.mix` | Weight every query kind in the mix, or remove the query |
| `concurrency="1-4"` on an open-loop query set | `openloop.rate`, even with `-threadCount` | Specify a single integer in the file and vary it with `-threadCount` |
| `lagPolicy="LAET"` | `xml.value` with file and line | Use `LATE` or `DROP`; otherwise the parser treats it as absent |
| `maxLagMS="250"` | `xml.unknown-attribute` with file and line | Use `maxLagMs`; otherwise the parser ignores it |

The validator checks only the initial state, so it cannot detect `DELETE` operations exhausting the table mid-run. Keep `rowCount` above arrivals x DELETE share x `blockSize` (see If it goes wrong).

<!-- The steps keep one number sequence through the whole guide. -->
<!-- markdownlint-disable MD029 -->

3. **Bring up one validation cluster and keep it.**

   ```sh
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env
   ```

   ```text
   ... INFO  compose.gen.sh: rendered 12 services for cluster default, class validation: 15616 MiB
     of container limits, 0 MiB of them on demand, into .../phoenix-harness/deploy/default
   ...
   role          index  ready  elapsed_ms
   regionserver  0      ready  22877
   regionserver  1      ready  23015
   regionserver  2      ready  23190
   ```

   The `compose.gen.sh` line is emitted as a single line and is wrapped here for readability.

   ```sh
   printf '%s\n' pherf.default.threadpool=16 pherf.verdict.lag.maxMs=250 \
     pherf.verdict.tail.p99MaxMs=50 >"$HOWTO/customer.properties"
   ```

   Because the table is created by `preScenarioDdls` and no `--schema` option is passed, the table persists across runs while each run reloads its rows (avoiding leftover delete gaps without requiring a manual reload). The properties overlay overrides only the keys you want to change (grading lag against 250 ms and p99 against 50 ms, with 16 cached connections); see [VERDICT.md][p-verdict] and [the pherf driver](harness-tools-and-bundles.md#the-pherf-driver).
4. **Write the loop script.** Wrap offline validation, execution, and result logging into one repeatable command:

   ```sh
   cat >"$HOWTO/iterate.sh" <<'EOF'
   #!/usr/bin/env bash
   # iterate.sh LABEL [PHERF_OPTION...]: validate offline, run once, append one row.
   set -uo pipefail
   H="$PX_OUT/howto/iterate" B="$PX_OUT/build/phoenix/build.tsv" label=$1 && shift
   JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
   CP="$(awk -F '\t' '$1 == "pherf_classpath" { print $2 }' "$B")"
   (cd "$H/work" && "$JAVA" -cp "$CP" org.apache.phoenix.pherf.Pherf -validate -disableSchemaApply \
     -label "$label" -scenarioFile "$H/relational_scenario.xml" -q "$@" 2>/dev/null) || exit 65
   RUN="$(px-run pherf -- --scenario "$H/relational_scenario.xml" \
     --properties "$H/customer.properties" -- -connectionCache "$@")"
   rc=$? && [ -n "$RUN" ] || exit "$rc"
   m() { px-bundle metrics "$RUN" steady@pherf "$1" | cut -f 3; }
   printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$label" "${RUN##*/}" "$rc" \
     "$(m query_latency.p99_ms)" \
     "$(m pherf.schedule.late)" "$(m pherf.schedule.dropped)" "$(m pherf.schedule.aborted)" \
     "$(px-bundle verdicts "$RUN" pherf.health.saturation | cut -f 2)" >>"$H/iterations.tsv"
   exit "$rc"
   EOF
   printf 'label\trun\texit\tp99_ms\tlate\tdropped\taborted\tsaturation\n' >"$HOWTO/iterations.tsv"
   ```

   Offline validation runs first (exiting 65 without using cluster time if invalid). If validation passes, `px-run` executes the scenario with the properties overlay and options, then appends the worst response p99 (`query_latency.p99_ms`), `late`, `dropped`, `aborted`, and the saturation verdict severity to `iterations.tsv`.
5. **Run one iteration per change.**

   ```sh
   bash "$HOWTO/iterate.sh" warmup
   bash "$HOWTO/iterate.sh" base
   bash "$HOWTO/iterate.sh" rate400 -targetRate 400
   bash "$HOWTO/iterate.sh" rate800 -targetRate 800
   bash "$HOWTO/iterate.sh" rate800-t16 -targetRate 800 -threadCount 16
   # edit the profile mix to 90/8/2 (SELECT/SCAN/DELETE weights), then:
   bash "$HOWTO/iterate.sh" mix90-8-2 -targetRate 800 -threadCount 16
   cat "$HOWTO/iterations.tsv"
   ```

   ```text
   label        run                    exit  p99_ms   late  dropped  aborted  saturation
   warmup       20261129T101204Z-a31k  0     17.023   0     0        0        PASS
   base         20261129T101433Z-k72p  0     14.847   0     0        0        PASS
   rate400      20261129T101652Z-q09d  0     19.455   0     0        0        PASS
   rate800      20261129T101911Z-7m2c  0     421.887  2214  0        0        ADVISORY
   rate800-t16  20261129T102130Z-e5n1  0     31.735   0     0        0        PASS
   mix90-8-2    20261129T102349Z-u40b  0     24.575   0     0        0        PASS
   ```

   The launch overrides adjust the workload without editing the XML: `-targetRate R` scales the peak rate to `R` while preserving the curve shape, `-runDurationMs` stretches the stages while preserving proportions, `-threadCount` sets the worker count and dispatch queue bound, and `-rowCountOverride` changes the row count loaded and queried (the driver adds `-q` automatically). Running `warmup` first populates caches, region location metadata, and JIT compilation so `base` provides a clean reference row. Keep the row count above arrivals x DELETE share x `blockSize` (800/s x 60 s x 5% x 50 = ~120000 < 200000) and keep total operations within client heap capacity (~1.5 KB/op, or ~1 million ops in the 1536 MiB client).
6. **Look closer at a row.**

   ```sh
   px-bundle metrics 20261129T101911Z-7m2c 'op@*_referenceRelational_lookup' pherf.latency.p99_us
   px-bundle verdicts 20261129T101911Z-7m2c pherf.health.saturation | cut -f 4
   ```

   ```text
   op@query_referenceRelational_lookup     pherf.latency.p99_us  8191    us
   op@response_referenceRelational_lookup  pherf.latency.p99_us  409599  us
   noisy host (pherf.verdict.noisyHost): FAIL reads as ADVISORY; peak lag 618.403 ms (scenario
     referenceRelational query set 1), above 250 ms; queue peak 4 of 4, at its bound; in-flight peak
     4 of 4: the workers could not keep up; late 2214, dropped 0
   ```

   The verdict detail is emitted as a single line and is wrapped here for readability. In `rate800`, the lookup took 8 ms inside Phoenix (`op@query_`) but 410 ms end to end (`op@response_`), showing that the extra delay came from queueing in the client, as confirmed by the saturation detail. Run `px-bundle metrics RUN 'op@response_*' pherf.latency.p99_us` to list every query's response p99.
7. **End the session.**

   ```sh
   px-cluster down
   ```

<!-- markdownlint-enable MD029 -->

## Read the answer

- **Saturation `PASS` with `late`, `dropped`, and `aborted` all `0`:** the client delivered the intended workload cleanly, so `p99_ms` reflects Phoenix latency at this shape and can be compared against the 50 ms target.
- **Saturation not `PASS` with `"the workers could not keep up"`:** the client worker pool fell behind (`rate800`: 2214 late, 421.887 ms); raise `-threadCount` before interpreting the latency (`rate800-t16`: 0 late, 31.735 ms). If the detail instead reads `"the workers were busy"`, Phoenix is the bottleneck at this shape; proceed to [Find the throughput limit](find-the-throughput-limit.md) (see [client-bound or cluster-bound](load-and-latency-concepts.md#client-bound-or-cluster-bound) and [service time and response time](load-and-latency-concepts.md#service-time-and-response-time)).
- **Comparing differences between rows:** counts are exact, but each row is a single `validation` run with `ADVISORY` timings, so comparing `base` (14.847 ms) against `mix90-8-2` (24.575 ms) shows directional behavior rather than formal proof. To validate a difference statistically, use [A/B test a change](ab-test-a-change.md) with [replicates](measurement-protocol.md#replicates) under [the authority rule](measurement-protocol.md#the-authority-rule); to evaluate the performance cost of a design choice, see [Quantify the cost of a change](quantify-the-cost-of-a-change.md).
- **`p99_ms` increases while saturation passes and service-time p99 rises as well:** the latency increase is inside Phoenix or HBase; investigate with [Root-cause a latency miss](root-cause-a-latency-miss.md) and [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md).
- **Once the workload matches your target profile:** freeze the scenario and profile files and proceed to [Design an SLA and validate it at scale](design-and-validate-an-sla.md).

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `iterate.sh` exits 65 and prints findings | A defect in the scenario files or launch options | Fix the first finding and re-run; no cluster time was spent |
| Run row `exit` 1, `pherf.execution FAIL`, `aborted` > 0, `logs/run.log` holds `no committed block is left to delete` | Deletes exhausted the loaded rows | Raise `rowCount` or pass `-rowCountOverride` above arrivals x DELETE share x `blockSize` |
| `pherf.gate FAIL` with findings in `logs/prepare.log` | Files were run without offline validation | Validate offline with the run's options first (as `iterate.sh` does) |
| Run exits 3 with `breach.tsv` in the bundle | Free host memory fell below 1024 MiB | Close applications that use much memory. `host-24g.env` leaves about 4 GiB spare on Compose |
| Saturation detail `"the dispatcher was late"` | The client host is short of CPU | Stop competing workloads on the host and rerun |

For other failures, see [diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

Automated workflows and agents can invoke `iterate.sh` directly. Exit code 65 indicates that offline validation failed before any cluster run started; otherwise the script exits with the `px-run` code, which is also recorded in the `exit` column ([exit codes](harness-tools-and-bundles.md#exit-codes)): `0` for `PASS`, `SKIP`, or `ADVISORY`; `1` for `FAIL` (`pherf.gate` or `pherf.execution`); `3` for an anomaly (discard the row); and `4` for a timeout. Always check the `saturation` column before trusting `p99_ms`. An agent can adjust one parameter at a time, call `iterate.sh`, inspect the appended row, and decide on the next change while leaving `iterations.tsv` as a readable summary for human review (see [Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Validate inside the kept cluster

If the host has no local build record, run the image's `pherf` launcher inside `client 0` (the standalone launcher in [How to run your first Pherf workload on a cluster][p-first] works as well):

```sh
COPYFILE_DISABLE=1 tar --no-xattrs -C "$HOWTO" -cf - relational_scenario.xml \
  relational_smoke_profile.xml |
  px-cluster exec client 0 -- bash -c 'mkdir -p /tmp/iterate && tar -xf - -C /tmp/iterate'
px-cluster exec client 0 -- bash -c 'cd /tmp/iterate && pherf -validate -disableSchemaApply \
  -label it -scenarioFile /tmp/iterate/relational_scenario.xml -q "$@" 2>/dev/null' \
  validate -targetRate 800 -threadCount 16
```

```text
Validation: 0 error(s) in 2 file(s). Report: RESULTS/VALIDATION_it.json
```

### Iterate on the schema

Because `preScenarioDdls` uses `CREATE TABLE IF NOT EXISTS`, editing its DDL does not alter an existing table on the kept cluster. To iterate on schema changes (such as salting, indexes, or column families), move the DDL into `--schema` files passed in `iterate.sh` (one statement per file, no trailing semicolon, named in apply order such as `a-table.sql` and `b-index.sql`) and remove `preScenarioDdls`. The `restore` verb then drops those tables after each run so every iteration starts from the updated DDL (with cold regions). Validate each schema file offline by passing `-schemaFile FILE` in place of `-disableSchemaApply`. Using `--schema` also ensures the table is emptied when you reduce `rowCount`.

### Larger shapes on the large host

On the 64 GiB host (48 GiB engine), RegionServers receive 4352 MiB heaps and the client receives 3072 MiB, accommodating roughly 2 million operations per run (estimates pending runs on that host). Run directly on that host and copy finished bundles back ([running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)); compare rows only within a single cluster sizing (the same host file and the same `-e` sizing settings).

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-48g.env
```

[p-first]: ../../../../phoenix-pherf/docs/howto/01-first-pherf-run.md
[p-author]: ../../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md
[p-openloop]: ../../../../phoenix-pherf/docs/howto/03-open-loop-profiles-and-mixes.md
[p-verdict]: ../../../../phoenix-pherf/VERDICT.md
