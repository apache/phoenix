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

# How to drive an open-loop workload with profiles and operation mixes

When a production workload arrives at a known rate with a specific mix of reads, scans, and deletes, the main questions are whether the cluster can sustain that rate and how long callers wait. In a closed-loop run, each worker thread waits for its previous operation to finish before sending the next one, so a slow cluster quietly reduces the offered load (see [service time and response time](../../../dev/harness/docs/howto/load-and-latency-concepts.md#service-time-and-response-time)). An open-loop run instead dispatches requests at the configured arrival rate regardless of how quickly the cluster responds, avoiding [coordinated omission](../../../dev/harness/docs/howto/load-and-latency-concepts.md#coordinated-omission). This guide shows how to define an arrival curve and operation mix in a workload profile, run it at your target scale, force overload to observe lag behavior, and read the resulting schedule metrics and health verdict. For follow-up workflows on SLAs, throughput ceilings, and latency diagnosis, see [Design an SLA and validate it at scale](../../../dev/harness/docs/howto/design-and-validate-an-sla.md), [Find the throughput limit](../../../dev/harness/docs/howto/find-the-throughput-limit.md), and [Root-cause a latency miss](../../../dev/harness/docs/howto/root-cause-a-latency-miss.md).

## Before you start

- Set up the `pherf-env.sh` launcher and a reachable cluster using steps 1-4 of [Run your first Pherf workload on a cluster](01-first-pherf-run.md), with JDK 17 in `JAVA_HOME` and `jq` installed. For background on scenario XML structure, see [Author a scenario and validate it offline](02-scenario-authoring-and-validation.md). If you do not have a cluster available, see "Run it through the harness" below.
- The exercises in this guide create, populate, and delete rows in `PHERF.REF_RELATIONAL`, which is created by the scenario's embedded DDL.
- Pherf retains about 1.5 KB of client heap per operation until the run ends: `-Xmx3072m` holds roughly 2 million operations and the 1536 MiB harness client container holds about 1 million operations. The largest run in this guide executes 2,512 operations.

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p03"; mkdir -p "$HOWTO/work"
. "$PX_OUT/howto/pherf-env.sh"
cd "$HOWTO/work"
ZK="zk1.example.invalid,zk2.example.invalid,zk3.example.invalid:2181"
counts() { jq -r '.histograms[] | [.operation, .phase, .count] | @tsv' "$1"; }
sched() {
  jq -r '.schedules[] | [.querySet, .stopReason, .scheduled, .completed, .late, .dropped,
    .aborted, .maxQueueDepth, .maxInFlight, .maxDriftUs] | @tsv' "$1"
}
```

Set `ZK` to your ZooKeeper quorum (as in step 4 of [Run your first Pherf workload on a cluster](01-first-pherf-run.md)) and run all commands from `$HOWTO/work`. Re-run this setup block and the `use_profile` helper from step 5 in any new shell session. The `counts` helper prints the operation key, phase, and completed count for each latency histogram entry. The `sched` helper prints the query set identifier, stop reason, scheduled count, completed count, late count, dropped count, aborted count, peak queue depth, peak in-flight concurrency, and peak dispatch lag in microseconds from a `LATENCY_<label>.json` report (or harness bundle). Transcripts for offline commands are from direct runs; live cluster transcripts are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and any 48 GiB figures remain estimates until run directly on that host.

## Characterize the workload first

1. Define the operation mix: the shares of point reads, range scans, and deletes (for write traffic, see "Other ways to mix reads and writes").
2. Describe the arrival process: steady rate, stepped plateaus, linear ramps, or quiet pauses, and whether arrivals are evenly spaced (`UNIFORM`) or random and memoryless (`POISSON`).
3. Choose the peak arrival rate and how long the peak lasts.
4. Set the latency target as a percentile and upper bound, such as p99 under 50 ms.

A workload profile captures items 1 through 3, while the `response` latency keys and the health verdict evaluate item 4 (to formalize an SLA, see [Design an SLA and validate it at scale](../../../dev/harness/docs/howto/design-and-validate-an-sla.md)).

## The open-loop model

- Adding an `<openLoop>` element puts a query set into open-loop mode. Its `concurrency` attribute must be a single integer, which sets both the worker thread count and the dispatch queue limit.
- Each `<stage durationMs="D" rate="R"/>` defines a flat arrival rate stage. Adding `endRate` creates a linear ramp, and setting `rate="0"` adds a quiet pause. Stages run sequentially in the order declared.
- `arrival="UNIFORM"` (the default) spaces arrivals evenly. `POISSON` draws memoryless inter-arrival intervals and requires a `seed` attribute for repeatable arrival times.
- `maxLagMs` paired with `lagPolicy="LATE"` (the default) runs overdue arrivals and increments the late count. `lagPolicy="DROP"` (which requires `maxLagMs`) skips overdue arrivals and increments the dropped count. When `maxLagMs` is omitted, `late` stays 0.
- A `<mix>` of `<operation kind="SELECT|SCAN|DELETE" weight="w"/>` entries divides the weights by their GCD to form a repeating cycle of W arrivals, so over N arrivals an operation with reduced weight w runs within 1 of N x w / W times.
- An external `<workloadProfile>` file holds one `openLoop` schedule and an optional `mix`. Referencing it with `profile="FILE"` replaces inline schedule settings (combining an inline `openLoop` or `mix` with a profile fails validation instead of merging).
- The closed-loop attributes `executionType`, `numberOfExecutions`, and `executionDurationInMs` have no effect on an open-loop query set.

For the full reference, see [Open loop query sets](../../README.md#open-loop-query-sets), [Workload profiles](../../README.md#workload-profiles), [Launch overrides](../../README.md#launch-overrides), and [LATENCY.md](../../LATENCY.md#schedule-entries).

## Run the reference workload at your scale

1. Copy the reference scenario and its smoke profile into the same directory, because `profile=` resolves relative to the scenario file's directory:

```sh
cp "$PHX_ROOT"/phoenix-pherf/config/reference/relational_{scenario,smoke_profile}.xml "$HOWTO/"
```

The reference scenario loads 1,000 co-generated rows in blocks of 50 and runs a single open-loop query set at concurrency 1 with a point `lookup`, a `rangeScan` (`SCAN`), and a `rangeDelete` (`DELETE`). Its smoke profile offers 50/s over 2 s with a 70/20/10 mix, giving 100 arrivals split into 70, 20, and 10 operations (see [Reference scenarios](../../README.md#reference-scenarios) for the JSON and BSON scenarios).

<!-- The steps keep one number sequence through the whole guide. -->
<!-- markdownlint-disable MD029 -->

2. Validate offline with the same command-line overrides you will pass at runtime so the validator checks both the XML files and the schedule after overrides are applied. Passing a launch override without `-q` fails before opening a cluster connection (exit 1 with `IllegalArgumentException: -targetRate needs -q, because the overrides change only query sets`):

```sh
pherf -validate -q -disableSchemaApply -label scaled \
  -scenarioFile "$HOWTO/relational_scenario.xml" \
  -runDurationMs 20000 -targetRate 100 -rowCountOverride 20000 2>/dev/null
```

```text
Validation: 0 error(s) in 2 file(s). Report: RESULTS/VALIDATION_scaled.json
```

3. Run the workload for ten times the baseline duration at twice the peak rate with a larger initial dataset:

```sh
pherf -z "$ZK" -l -q -disableSchemaApply -connectionCache -label scaled \
  -scenarioFile "$HOWTO/relational_scenario.xml" \
  -runDurationMs 20000 -targetRate 100 -rowCountOverride 20000
counts RESULTS_HDR/LATENCY_scaled.json | grep -v '^response'
```

```text
delete:referenceRelational:rangeDelete         steady  200
load:referenceRelational:PHERF.REF_RELATIONAL  steady  400
query:referenceRelational:lookup               steady  1400
scan:referenceRelational:rangeScan             steady  400
```

Passing `-runDurationMs 20000` stretches the 2,000 ms stage tenfold, and `-targetRate 100` doubles every stage rate (100 divided by the baseline peak of 50). Together they scale the arrival volume 20x to 2,000 arrivals (1,400 / 400 / 200 across the mix). Loading 20,000 rows in blocks of 50 produces 400 committed load batches, and `-connectionCache` reuses JDBC connections across operations so measured service time excludes connection setup.

**Keep rows ahead of deletes.** Each DELETE removes an entire row block, and later reads fail once no committed rows remain, so the loaded row count must be larger than the number of deletes times the block size (here, 200 x 50 = 10,000 rows deleted out of 20,000). Scale `-rowCountOverride` by at least the same factor as the total arrival count, because the offline validator does not check this limit. Since DELETE removes rows from the table, include `-l` on every run that needs a full table.

## Describe your own workload in a profile

4. Write a stepped workload profile with `POISSON` arrivals:

```sh
cat >"$HOWTO/steps_profile.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workloadProfile>
    <openLoop arrival="POISSON" seed="8070" maxLagMs="250" lagPolicy="LATE">
        <stage durationMs="5000" rate="50"/>
        <stage durationMs="5000" rate="100"/>
        <stage durationMs="5000" rate="200"/>
        <stage durationMs="2000" rate="0"/>
        <stage durationMs="5000" rate="50" endRate="250"/>
    </openLoop>
    <mix>
        <operation kind="SELECT" weight="80"/>
        <operation kind="SCAN" weight="15"/>
        <operation kind="DELETE" weight="5"/>
    </mix>
</workloadProfile>
EOF
```

This profile steps through plateaus of 50, 100, and 200/s for 5 s each, pauses for 2 s, and ramps linearly over 5 s from 50 to 250/s. The expected mean is 250 + 500 + 1,000 + 0 + 750 = 2,500 arrivals, and seed 8070 fixes N at 2,512. With `maxLagMs="250"` and `lagPolicy="LATE"`, any arrival delayed by more than 250 ms still runs while incrementing the late counter. The weights 80/15/5 reduce to 16/3/1 over a repeating cycle of W = 20.

5. Point a copy of the scenario at the new profile and validate offline:

```sh
use_profile() {
  sed "s/relational_smoke_profile\.xml/$1_profile.xml/" "$HOWTO/relational_scenario.xml" \
    >"$HOWTO/$1_scenario.xml"
}
use_profile steps
pherf -validate -q -disableSchemaApply -label steps \
  -scenarioFile "$HOWTO/steps_scenario.xml" -threadCount 4 -rowCountOverride 10000 2>/dev/null
```

```text
Validation: 0 error(s) in 2 file(s). Report: RESULTS/VALIDATION_steps.json
```

```xml
            <querySet concurrency="1" profile="relational_smoke_profile.xml">
                <query id="lookup"
                       statement="SELECT NAME, QTY, SCORES FROM PHERF.REF_RELATIONAL WHERE K1 = [K1] AND K2 = [K2]"/>
                <query id="rangeScan" kind="SCAN"
                       statement="SELECT K2, QTY FROM PHERF.REF_RELATIONAL WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
                <query id="rangeDelete" kind="DELETE"
                       statement="DELETE FROM PHERF.REF_RELATIONAL WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
            </querySet>
```

The scenario file keeps the table name, DDL, `coGeneration` settings, worker `concurrency`, and SQL statements, while the external profile controls the arrival curve and operation mix. When adapting this template to your own schema, replace the table name, DDL, data generation rules, and queries, making sure every operation kind in the mix has a matching query and every query has a kind in the mix. Combining an inline `openLoop` or `mix` with `profile=` fails validation under rule `xml.profile` because Pherf never merges inline and external schedule definitions. For how co-generation keeps every point lookup on a loaded key and aligns each `SCAN` and `DELETE` to a single row block, see [Generate verifiable data with co-generation](04-co-generation.md).

6. Run the custom profile with four worker threads:

```sh
pherf -z "$ZK" -l -q -disableSchemaApply -connectionCache -label steps \
  -scenarioFile "$HOWTO/steps_scenario.xml" -threadCount 4 -rowCountOverride 10000
sched RESULTS_HDR/LATENCY_steps.json
counts RESULTS_HDR/LATENCY_steps.json | grep -E '^(query|scan|delete):'
```

```text
1  duration  2512  2512  0  0  0  2  3  9645
delete:referenceRelational:rangeDelete  steady  126
query:referenceRelational:lookup        steady  2009
scan:referenceRelational:rangeScan      steady  377
```

The schedule output shows that the client delivered the full workload: completed = scheduled = 2,512, with zero late, dropped, or aborted operations and a peak dispatch lag under 10 ms. The operation counts match N x w / W within 1, and the 126 deletes remove 6,300 of the 10,000 loaded rows. With four concurrent workers, the row count returned by individual scans can vary from run to run as deletes progress, while the operation counts stay fixed.

## Overload it: LATE and DROP

7. Create an overloaded profile and a `DROP` variant:

```sh
cat >"$HOWTO/late_profile.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workloadProfile>
    <openLoop arrival="UNIFORM" maxLagMs="100" lagPolicy="LATE">
        <stage durationMs="3000" rate="600"/>
    </openLoop>
    <mix>
        <operation kind="SELECT" weight="8"/>
        <operation kind="SCAN" weight="1"/>
        <operation kind="DELETE" weight="1"/>
    </mix>
</workloadProfile>
EOF
sed 's/lagPolicy="LATE"/lagPolicy="DROP"/' "$HOWTO/late_profile.xml" >"$HOWTO/drop_profile.xml"
use_profile late; use_profile drop
```

This profile offers 600 arrivals/s over 3 s (1,800 arrivals) to a single worker thread, which saturates whenever mean service time exceeds 1/600 s (about 1.67 ms). Because 180 deletes x 50 rows removes 9,000 rows, we load 20,000 rows. If `late` stays 0 in step 8, your cluster's mean service time is below 1.67 ms; raise the arrival rate with `-targetRate`.

8. Run the scenario under both lag policies:

```sh
for p in late drop; do
  pherf -z "$ZK" -l -q -disableSchemaApply -connectionCache -label "$p" \
    -scenarioFile "$HOWTO/${p}_scenario.xml" -rowCountOverride 20000 >"$HOWTO/$p.log" 2>&1
  sched "RESULTS_HDR/LATENCY_$p.json"
done
```

```text
1  duration  1800  1800  1644  0    0  1  1  1152871
1  duration  1800  1352  0     448  0  1  1  117903
```

Under the LATE policy, Pherf runs all 1,800 scheduled arrivals (1,644 of them overdue) and continues past the 3 s arrival window until the backlog drains. The peak lag of about 1.15 s reflects 1,800 arrivals taking roughly 2.31 ms each minus the 3 s window. Under the DROP policy, completed + dropped = 1,800 while peak dispatch lag stays near `maxLagMs` (118 ms in this run); see [LATE and DROP](../../../dev/harness/docs/howto/load-and-latency-concepts.md#late-and-drop).

9. Compare database service time against end-to-end response time:

```sh
jq -r '.histograms[] | select(.operation | endswith(":lookup"))
  | [.operation, .p50Us, .p99Us] | @tsv' RESULTS_HDR/LATENCY_late.json
```

```text
query:referenceRelational:lookup     1662    7411
response:referenceRelational:lookup  578559  1146879
```

The database completes a point lookup in 1.7 ms at p50, but a caller waits 0.58 s at p50 and 1.15 s at p99 behind the dispatch queue. The gap between `response` and `query` is client-side queueing delay, while `response` reflects the latency callers actually experience.

10. Check the health verdict, then remove the client-side worker bottleneck:

```sh
cut -f1,2,5 RESULTS_HDR/VERDICT_late.tsv
```

```text
pherf.health.attainment    FAIL  lowest attainment 72.3% (scenario referenceRelational query set 1: 1800 of 1800 completed, taken in 4151 ms of a 3000 ms window); below the minimum 90%
pherf.health.saturation    FAIL  peak lag 1152.871 ms (scenario referenceRelational query set 1), above 1000 ms; queue peak 1 of 1, at its bound; in-flight peak 1 of 1: the workers could not keep up; late 1644, dropped 0
pherf.health.client_pool   PASS  no task waited: tasks 2, peak demand 1 of 10 threads
pherf.health.tail_latency  FAIL  3 of 6 keys over the bounds p99 1000 ms, p99.9 5000 ms; worst response:referenceRelational:lookup p99 1146.879 ms, p99.9 1155.071 ms
pherf.health.read_skew     SKIP  no source: pherf.verdict.serverJmx is empty
```

The attainment check computes completed / scheduled x min(1, window / elapsed). Draining the backlog stretched the 3,000 ms schedule window to 4,151 ms, pulling attainment down to 72.3% (below the 90% floor in `pherf.verdict.attainment.minPct`). Saturation fails because peak lag exceeded `pherf.verdict.lag.maxMs` (1000 ms), tail latency fails on all three `response` keys, and `client_pool` passes (its 2 submitted tasks are the data load and the query set driver, not open-loop worker threads). Pherf still exits with status 0.

```sh
pherf -z "$ZK" -l -q -disableSchemaApply -connectionCache -label late8 \
  -scenarioFile "$HOWTO/late_scenario.xml" -rowCountOverride 20000 -threadCount 8
sched RESULTS_HDR/LATENCY_late8.json
grep saturation RESULTS_HDR/VERDICT_late8.tsv | cut -f5
```

```text
1  duration  1800  1800  0  0  0  3  5  14207
peak lag 14.207 ms (scenario referenceRelational query set 1), within 1000 ms; queue peak 3 of 8, below its bound; in-flight peak 5 of 8; late 0, dropped 0
```

With eight worker threads, every arrival dispatches on schedule and peak lag drops to 14 ms, confirming that a single client worker was the bottleneck. When the saturation check reports FAIL, its detail message explains where the bottleneck occurred after the in-flight peak: "the workers could not keep up" means the dispatch queue hit its bound (add worker concurrency or lower the target rate first); "the workers were busy" means the queue stayed below its bound while all workers were in flight (pointing to the cluster); and "the dispatcher was late" means at least one worker was idle while the client fell behind schedule. A PASS row reports only the observed peaks (see [client-bound or cluster-bound][bound]).

<!-- markdownlint-enable MD029 -->

## Read the result

- **Delivered.** The client offered the declared workload only when completed = scheduled, late = dropped = aborted = 0, and the stop reason is `duration` (both attainment and saturation report PASS). Any other outcome means the cluster did not receive the configured load.
- **Late.** A nonzero late count means operations ran after exceeding `maxLagMs`. Check the `response` latency keys rather than the service time keys, and set `maxLagMs` to your acceptable lag budget (when omitted, `late` stays 0 and dispatch lag is graded only against `pherf.verdict.lag.maxMs`).
- **Dropped.** A nonzero dropped count means the client shed load. Because latency histograms include only executed operations, a low p99 with dropped arrivals is not a passing run.
- **Aborted, or a stop reason other than `duration`.** Either condition indicates an early halt or an execution error; check the run log for the cause.
- **Mix.** The completed count for each operation kind should be within 1 of N x w / W. A wider gap means a query failed at runtime or you are reading output from a different run.
- **Queue.** At concurrency 1, peak queue depth always reaches its bound of 1, so hitting `concurrency` alone is weak evidence of overload. Real saturation shows up in dispatch lag and in the late and dropped counts.
- **Echo.** The XML result summary at `RESULTS/RESULT_*_<label>.xml` echoes the effective `profile`, `openLoop`, and `mix` settings after launch overrides are applied.

When you finish, drop the test table with `pherf -z "$ZK" -disableSchemaApply -drop 'PHERF\.REF_RELATIONAL'`. For more on health checks and result analysis, see [VERDICT.md](../../VERDICT.md#checks) and [Read Pherf results, grade a run and compare replicates](06-results-verdict-and-analysis.md).

## Other ways to mix reads and writes

- Setting `writeParams` starts `writerThreadCount` background writer threads alongside each measured query execution, so total write volume scales with query execution count instead of following its own schedule (see [Generate verifiable data with co-generation](04-co-generation.md)).
- The `-mt` `<loadProfile>` mode runs a fixed total of `numOperations` closed-loop operations weighted by `<opDistribution>`. It does not support `openLoop` or `mix`, rejects `coGeneration`, and records metrics under `operation:<scenario>:<group>` keys (see [Generate Phoenix types, documents and tenant workloads](05-types-and-multi-tenant.md)). Neither mechanism dispatches traffic at a configured open-loop arrival rate.

## Run it through the harness

Because a host JDBC client cannot route into a harness container network, the harness pherf driver runs the same scenario and profile files inside client 0 and packages the outputs into a result bundle. Build the artifacts and start the default 3-DataNode, 3-RegionServer validation cluster following the "Run it on a harness cluster" section of [Run your first Pherf workload on a cluster](01-first-pherf-run.md).

```sh
export PATH="$PHX_ROOT/dev/harness/bin:$PATH"
px-cluster up --class validation --config "$PHX_ROOT/dev/harness/docker/env/host-24g.env"
RUN="$(px-run pherf -- --scenario "$HOWTO/steps_scenario.xml" \
  -- -connectionCache -threadCount 4 -rowCountOverride 10000)"
sched "$RUN/drivers/pherf/results_HDR/LATENCY_run.json"
px-bundle verdicts "$RUN" 'pherf.health.*'
px-cluster down
```

The harness driver stages `steps_profile.xml` at its declared relative path (absolute paths and `..` segments fail with exit code 2), manages run labels automatically (rejecting `-label`), and passes options after the second `--` to both the load and query phases while stripping query-set overrides from the load phase. Unlike standalone Pherf, `px-run` exits with code 1 when the merged verdict contains a FAIL, and on a contended host any duration-sensitive FAIL is downgraded to ADVISORY with a `noisy host (pherf.verdict.noisyHost)` prefix (see [the pherf driver](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver)).

## See also

- See [README.md](../../README.md), [LATENCY.md](../../LATENCY.md), [VERDICT.md](../../VERDICT.md), [load and latency concepts](../../../dev/harness/docs/howto/load-and-latency-concepts.md), and [Find the throughput limit](../../../dev/harness/docs/howto/find-the-throughput-limit.md) for reference documentation and capacity methodology.
- See [Iterate on a scenario](../../../dev/harness/docs/howto/iterate-on-a-scenario.md) for the iterative scenario refinement workflow.
- Follow [How to run a plan on a fleet](../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md) to scale out across distributed agents, where each agent slot gets its own POISSON seed (see [per-slot arrival seeds](../../../dev/harness/docs/howto/load-and-latency-concepts.md#per-slot-arrival-seeds)).

[bound]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#client-bound-or-cluster-bound
