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

# Design an SLA and validate it at scale

Consider a target service-level agreement (SLA) for a Phoenix workload:

> Order lookups and recent-order scans answer within 50 ms at p99 and 200 ms at p99.9, for every operation, at 1,000 operations per second with one-minute peaks of 2,000, 90% lookups and 10% scans, over 5,000,000 orders.

This guide translates that SLA into a test graded by the harness. It rehearses the workload on a workstation at a scaled-down rate and dataset size, then validates the full target numbers on a large host, adding a fleet of load generators when one client cannot sustain the offered rate. To find how much load the cluster can carry overall, see [Find the throughput limit](find-the-throughput-limit.md); when the SLA misses, see [Root-cause a latency miss](root-cause-a-latency-miss.md); to compare two builds, see [A/B test a change](ab-test-a-change.md). Offline command outputs in this guide are captured from real runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until run on a host of that size.

## What you need

- **Topology:** The default 3 DataNodes and 3 RegionServers at HDFS replication factor 3, with no YARN. Do not use the one node shape (one DataNode and one RegionServer) for SLA validation.
- **Host files:** Use the small host (`--config dev/harness/docker/env/host-24g.env`, 24 GiB engine) to rehearse the workload shape, and the large host (`--config dev/harness/docker/env/host-48g.env`, 48 GiB engine) to validate the full target rate and row count. The fleet tier supports 2 agents on the small host (Compose only) and up to 4 agents on the large host.
- **Run class:** Use `validation` to rehearse (timings are `ADVISORY`), and `measurement` on a quiet host for an authoritative claim; see [the authority rule](measurement-protocol.md#the-authority-rule).
- **Wall time:** About 5 minutes for cluster bring-up, about 7 minutes per run (a 300 s measured window plus data loading and checks), and about 25 minutes for three replicates.
- **Memory:** With `host-24g.env`, the default topology uses 15616 MiB of the 19905 MiB budget on a 24 GiB engine (4289 MiB spare). Close applications that use much memory before starting, because the host monitor tears down the cluster if free host memory falls below 1024 MiB.
- Complete the shared setup (build, `PATH`, `PX_OUT`, and lifecycle rules) in the [hub](README.md).

## Run it

Create a directory for the SLA files. Any path works because `px-suite` and the drivers accept explicit paths. Keep a copy of these files alongside the change they guard so the gate in step 10 reruns the exact same specification:

```sh
SLA="$PX_OUT/sla"; mkdir -p "$SLA"
```

### Write the SLA down

Before authoring any files, define six parameters for the target workload:

1. **Operation mix:** each statement and its share (90% point lookups by key, 10% scans of 20 keys).
2. **Arrival process:** steady, stepped, or ramped; use `POISSON` to model independent user arrivals (which produces heavier tails than `UNIFORM`).
3. **Peak and base rates:** base rate, peak rate, and peak duration (1,000/s base, 60 s peaks at 2,000/s).
4. **Data size and shape:** row count, row width, keys, and regions (5,000,000 rows salted across all RegionServers).
5. **Percentile and bound:** target percentiles and thresholds, per operation or across all operations (`p99 <= 50 ms` and `p99.9 <= 200 ms` on every operation).
6. **Run length:** long enough to collect enough samples for the highest target percentile (see the sample rule below).

Three principles govern the test design:

- **Open loop:** An SLA defines response time at a specified offered rate. A closed loop slows down with the cluster and hides queueing delay, so the scenario uses `<openLoop>` ([coordinated omission](load-and-latency-concepts.md#coordinated-omission)).
- **Response keys:** Grade `response:` keys (from scheduled arrival to the last row returned) rather than `query:` and `scan:` service times ([service time and response time](load-and-latency-concepts.md#service-time-and-response-time)).
- **Samples:** A percentile `q` exists from `1 / (1 - q)` samples and stabilizes at roughly ten times that count. Plan for at least 1,000 samples per operation for p99 and 10,000 for p99.9; the rarest operation sets the minimum run length.

### Encode it

**Step 1. Write the schema and the scenario.**

```sh
cat >"$SLA/sla_schema.sql" <<'EOF'
CREATE TABLE IF NOT EXISTS PX_SLA.ORDERS (
  K1 BIGINT NOT NULL PRIMARY KEY,
  V VARCHAR
) SALT_BUCKETS=6
EOF
cat >"$SLA/sla_scenario.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<datamodel name="px_sla">
  <datamapping>
    <column><type>BIGINT</type><userDefined>true</userDefined>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue>
      <maxValue>1000000000000</maxValue>
      <name>K1</name></column>
    <column><type>VARCHAR</type><userDefined>true</userDefined><dataSequence>RANDOM</dataSequence>
      <length>32</length><name>V</name></column>
  </datamapping>
  <scenarios>
    <scenario tableName="PX_SLA.ORDERS" rowCount="200000" name="sla">
      <coGeneration seed="8070" blockSize="20"/>
      <querySet concurrency="16" warmupExecutions="20" profile="sla_profile.xml">
        <query id="get" statement="SELECT V FROM PX_SLA.ORDERS WHERE K1 = [K1]"/>
        <query id="recent" kind="SCAN"
               statement="SELECT K1, V FROM PX_SLA.ORDERS WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
```

`rowCount` sets the initial dataset size and is raised at launch on the large host. `coGeneration` ensures every lookup hits a committed key and every count is exact so replicates can be compared ([co-generation](../../../../phoenix-pherf/docs/howto/04-co-generation.md)). `SALT_BUCKETS=6` places two regions on each RegionServer. `concurrency` sets both the worker count and the queue bound and should be sized well above `peak rate * service time`. `warmupExecutions` keeps connection, metadata, and region-location setup out of the measured window ([the measurement protocol](measurement-protocol.md)).

**Step 2. Write the profile and the thresholds.**

```sh
cat >"$SLA/sla_profile.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workloadProfile>
  <openLoop arrival="POISSON" seed="8070" lagPolicy="LATE">
    <stage durationMs="120000" rate="300"/>
    <stage durationMs="60000" rate="600"/>
    <stage durationMs="120000" rate="300"/>
  </openLoop>
  <mix>
    <operation kind="SELECT" weight="90"/>
    <operation kind="SCAN" weight="10"/>
  </mix>
</workloadProfile>
EOF
printf '%s\n' pherf.verdict.tail.p99MaxMs=50 pherf.verdict.tail.p999MaxMs=200 \
  pherf.default.hdr.intervalMs=5000 >"$SLA/sla.properties"
printf '%s\n' PX_THRESHOLD_STEADY_P99_MS_MAX=50 >"$SLA/sla.env"
```

The three stages model the 1:2 base-to-peak-to-base shape at 300/s and 600/s for the workstation rehearsal. Fixing `seed` keeps arrival times identical across replicates. Using `lagPolicy="LATE"` without `maxLagMs` executes every late arrival so queueing shows up in `response:` keys. `sla.properties` sets Pherf's tail bounds (overriding the 1000 ms and 5000 ms defaults; see [VERDICT.md](../../../../phoenix-pherf/VERDICT.md)) and enables a 5 s interval log for [Root-cause a latency miss](root-cause-a-latency-miss.md). `sla.env` sets the harness check `steady.p99_ms.max`; passing `--config` to `px-cluster up` records it for every subsequent run.

**Step 3. Validate the files offline.** The Pherf driver's `--dry-run` checks only that the files exist. Run Pherf's validator using the build record's host JDK to validate the XML, data rules, and profile:

```sh
B="$PX_OUT/build/phoenix/build.tsv"
JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
CP="$(awk -F '\t' '$1 == "pherf_classpath" { print $2 }' "$B")"
(cd "$SLA" && "$JAVA" -cp "$CP" org.apache.phoenix.pherf.Pherf -validate -disableSchemaApply \
  -label sla -scenarioFile "$SLA/sla_scenario.xml" 2>/dev/null; echo "exit=$?")
```

A valid configuration prints `Validation: 0 error(s) in 2 file(s)` (the scenario and profile) and `exit=0`. A refusal exits 65 and lists each error with its file and line number. The same check runs again during `prepare` on the cluster, where a refusal produces a `pherf.gate` `FAIL` row.

### Grade one run

**Step 4. Bring up a rehearsal cluster.** Preflight passes with 4289 MiB spare:

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env \
  --config "$SLA/sla.env"
```

**Step 5. Run the SLA once and read four rows.**

```sh
RUN="$(px-run pherf -- --scenario "$SLA/sla_scenario.xml" --schema "$SLA/sla_schema.sql" \
  --properties "$SLA/sla.properties")"
px-bundle verdicts "$RUN" pherf.health.attainment pherf.health.saturation \
  pherf.health.tail_latency steady.query_latency.p99_ms
px-bundle metrics "$RUN" 'op@response_sla_*' pherf.operations
```

```text
... INFO  px-run: run 20261129T091204Z-4k2p ends at SKIP (exit 0, ok)
pherf.health.attainment  PASS  duration  lowest attainment 100.0% (scenario sla query set 1: 107884
  of 107884 completed, taken in 299962 ms of a 300000 ms window); minimum 90%
pherf.health.saturation  PASS  duration  peak lag 38.416 ms (scenario sla query set 1), within 1000
  ms; queue peak 3 of 16, below its bound; in-flight peak 8 of 16; late 0, dropped 0
pherf.health.tail_latency  PASS  duration  all 4 keys within the bounds p99 50 ms, p99.9 200 ms;
  highest response:sla:recent p99 21.567 ms, p99.9 61.951 ms
steady.query_latency.p99_ms  PASS  duration  the highest p99 is 21.567 ms in steady@pherf;
  steady.p99_ms.max=50
op@response_sla_get     pherf.operations  97096  ops
op@response_sla_recent  pherf.operations  10788  ops
```

Each row is a single tab separated line, shown here with the columns aligned with spaces and wrapped for display. Attainment (at least 90% of the offered load completed) and saturation (peak dispatch lag at most 1000 ms) confirm that the run is a valid test. `pherf.health.tail_latency` (from `sla.properties`) and `steady.query_latency.p99_ms` (from `sla.env`) report whether the SLA held. The run ends at SKIP because checks with nothing to grade (no disruption) report SKIP and no row failed. The 97,096 lookups and 10,788 scans exceed the 10,000 samples needed for p99.9. On a `validation` run, a timing FAIL is reported as ADVISORY. When attainment falls below 90% or saturation fails, the run is **invalid rather than an SLA failure**, because its tail rows reflect an unbounded queue. See "Read the answer" below to identify which bound tripped ([client bound or cluster bound](load-and-latency-concepts.md#client-bound-or-cluster-bound)).

### Scale it to the customer's load

The small host rehearses the SLA structure (mix, arrival distribution, peak-to-base ratio, and bounds), but cannot prove full production rates or dataset sizes. The large host scales the same files using three launch overrides: `-targetRate R` scales every stage so the peak reaches `R`, `-rowCountOverride N` sets the loaded row count, and `-threadCount T` sets the worker count. A single client uses roughly 1.5 KB of heap per recorded operation: the 1536 MiB client of the small host holds about 1 million operations per run (the rehearsal above runs about 108,000), and the 3072 MiB client of the large host holds about 2 million (the run below has about 360,000). Run the harness directly on the large host and copy the bundles back ([running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)).

**Step 6. Run the full target numbers on the large host.** On that host, copy the `$SLA` files, complete the hub's shared setup, and run from the checkout root:

```sh
px-cluster up --class measurement --config dev/harness/docker/env/host-48g.env \
  --config "$SLA/sla.env"
RUN_BIG="$(px-run pherf -- --scenario "$SLA/sla_scenario.xml" --schema "$SLA/sla_schema.sql" \
  --properties "$SLA/sla.properties" -- -targetRate 2000 -threadCount 32 -rowCountOverride 5000000)"
px-bundle verdicts "$RUN_BIG" pherf.health.attainment pherf.health.tail_latency
```

```text
memory_fit  ok  the limits 33536 MiB (32.75 GiB) fit the budget with 10369 MiB (10.13 GiB) to spare;
  the budget 43905 MiB (42.88 GiB) is the engine 48001 MiB (46.88 GiB) less the headroom 4096 MiB
  (4.00 GiB)
pherf.health.attainment  PASS  duration  lowest attainment 100.0% (scenario sla query set 1: 359482
  of 359482 completed, taken in 299977 ms of a 300000 ms window); minimum 90%
pherf.health.tail_latency  PASS  duration  all 4 keys within the bounds p99 50 ms, p99.9 200 ms;
  highest response:sla:recent p99 28.415 ms, p99.9 93.695 ms
```

Each row is a single line wrapped here for display, and these 48 GiB figures are estimates. On a 24 GiB engine, preflight rejects `host-48g.env` (`memory_fit fail`, exit 3). Relative `--config` paths resolve against the current working directory (here, the checkout root).

**Step 7. Add the fleet when one client is the bound.** Switch to the fleet tier if the saturation detail points to the dispatcher or workers with short service times, if `pherf.health.client_pool` fails, or if raising `-threadCount` does not restore attainment. [The fleet tier](harness-tools-and-bundles.md#the-fleet-tier) runs one controller and `N` agents, each executing a share of the same plan:

```sh
px-cluster down
px-pherf start --class measurement --config dev/harness/docker/env/host-48g.env \
  --config "$SLA/sla.env" -e PX_PHERF_AGENT_COUNT=4
sed -e 's/name="sla">/name="sla_fleet">/' -e 's/sla_profile.xml/sla_fleet_profile.xml/' \
  -e 's/blockSize="20"/offset="${pherf.slot.offset}" blockSize="20"/' \
  "$SLA/sla_scenario.xml" >"$SLA/sla_fleet_scenario.xml"
sed 's/seed="8070"/seed="${pherf.slot.seed}"/' "$SLA/sla_profile.xml" >"$SLA/sla_fleet_profile.xml"
RUN_FLEET="$(px-run pherf-distributed -- --scenario "$SLA/sla_fleet_scenario.xml" \
  --schema "$SLA/sla_schema.sql" --properties "$SLA/sla.properties" \
  --rows 5000000 --rate 2000 --threads 64 --duration-ms 300000)"
px-bundle verdicts "$RUN_FLEET" pherf.health.attainment pherf.health.tail_latency \
  pherf.fleet.agents
```

```text
memory_fit  ok  the limits 42752 MiB (41.75 GiB) fit the budget with 1153 MiB (1.13 GiB) to spare;
  the budget 43905 MiB (42.88 GiB) is the engine 48001 MiB (46.88 GiB) less the headroom
  4096 MiB (4.00 GiB)
... INFO  px-pherf: the tier runs: one controller and 4 IDLE agents
pherf.health.attainment  PASS  duration  lowest attainment 100.0% (step 0 slot 2 (agent
  pherf-agent-2) scenario sla_fleet query set 1: 89874 of 89874 completed, taken in 299981 ms of a
  300000 ms window); minimum 90%
pherf.health.tail_latency  PASS  duration  all 4 keys within the bounds p99 50 ms, p99.9 200 ms;
  highest response:sla_fleet:recent p99 26.879 ms, p99.9 79.103 ms
pherf.fleet.agents  PASS  count  run COMPLETE with 4 slots done
```

Each row is a single line wrapped here for display.

- The two `sed` substitutions assign each agent its own row range (`${pherf.slot.offset}`) and arrival seed (`${pherf.slot.seed}`), both expanded by the controller. Because the offline validator rejects unexpanded tokens (exit 65), validate the single-client files first and derive the fleet copies from them.
- `--rate`, `--threads`, and `--rows` specify fleet totals that the driver splits evenly across agents (500/s, 16 workers, and 1,250,000 rows per agent here); `--duration-ms` is not split. The driver refuses driver-owned Pherf options passed after `--` (exit 2).
- Evaluate merged histograms only. Attainment grades the worst agent, `pherf.fleet.agents` and `pherf.fleet.telemetry` must PASS, and `pherf.fleet.start_skew` should stay within 50 ms. Keep each agent below about 200,000 operations per run with 1536 MiB agents, or 300,000 with the large host's 2048 MiB agents (estimated). See [the first fleet run](../../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md).
- On the small host, the fleet of two agents fits only on Compose (19712 MiB, 193 MiB spare). A comparison with a single client has a different sizing digest, because the fleet adds the Pherf roles. Because `px-pherf start` brings up the cluster with the fleet tier, and a cluster without the fleet refuses fleet runs (exit 6), run `px-cluster down` first:

```sh
px-pherf start --class validation --config dev/harness/docker/env/host-24g.env \
  --config "$SLA/sla.env"
```

### Match the customer's mix

An open-loop `<mix>` accepts `SELECT`, `SCAN`, and `DELETE`. `DELETE` provides open-loop writes by removing one co-generated block per execution in ascending key order, while subsequent reads sample only from remaining rows above that point. The commands below create a copy with a unique scenario name (required for co-generated scenarios) and profile while keeping the peak stage. Run it like step 5 with `--scenario "$SLA/sla_rw_scenario.xml"`:

```sh
sed -e 's/name="sla">/name="sla_rw">/' -e 's/sla_profile\.xml/sla_rw_profile.xml/' \
  -e '/<\/querySet>/i\
\        <query id="expire" kind="DELETE"\
\               statement="DELETE FROM PX_SLA.ORDERS WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>' \
  "$SLA/sla_scenario.xml" >"$SLA/sla_rw_scenario.xml"
sed -e 's/kind="SELECT" weight="90"/kind="SELECT" weight="85"/' \
  -e '/kind="SCAN" weight="10"/a\
\    <operation kind="DELETE" weight="5"/>' \
  "$SLA/sla_profile.xml" >"$SLA/sla_rw_profile.xml"
```

The table must hold more rows than `(scheduled deletes + warmup deletes) * blockSize` (about 114,000 of the 200,000 rows here), so scale the row count with the rate on the large host. Each replicate reloads the table. At 5% weight, deletes collect roughly 5,400 samples, which is enough for p99 but below the 10,000 needed for p99.9; lengthen the run or state the delete bound at p99 only. Open-loop mixes have no upsert kind. Pherf's `writeParams` writers add concurrent upserts on a single client without a declared arrival rate, framing the SLA as holding under that background write load ([open-loop profiles and mixes, "Other ways to mix reads and writes"](../../../../phoenix-pherf/docs/howto/03-open-loop-profiles-and-mixes.md)).

### Make it authoritative

**Step 8. Commit the SLA as a suite and run three replicates in the measurement class.**

```sh
cat >"$SLA/sla.suite" <<'EOF'
suite: sla
description: Order lookups, response p99 <= 50 ms and p99.9 <= 200 ms at 300/s with a 600/s peak
class: measurement
timeout: 1800

test: r1
  driver: pherf
  args: --scenario sla_scenario.xml --schema sla_schema.sql --properties sla.properties

test: r2
  driver: pherf
  args: --scenario sla_scenario.xml --schema sla_schema.sql --properties sla.properties

test: r3
  driver: pherf
  args: --scenario sla_scenario.xml --schema sla_schema.sql --properties sla.properties
EOF
px-cluster down
px-cluster up --class measurement --config dev/harness/docker/env/host-24g.env \
  --config "$SLA/sla.env"
px-suite "$SLA/sla.suite" | tee "$SLA/run.tsv"
```

```text
1  r1  SKIP  0  412306  the verdicts of this test reach SKIP  .../runs/20261129T101502Z-q81c
2  r2  SKIP  0  409877  the verdicts of this test reach SKIP  .../runs/20261129T102214Z-v3k0
3  r3  SKIP  0  410552  the verdicts of this test reach SKIP  .../runs/20261129T102925Z-1m7a
result  SKIP  0  .../phoenix-harness/sessions/20261129T101500Z-a2d9
```

Suite paths resolve against the suite file's directory. Tests run in file order under the run class recorded at `up`, and each row reports severity, exit code, elapsed milliseconds, and bundle path. Because `measurement` requires a quiet host, it waits on a busy host and exits 4 if the host stays busy. See [replicates](measurement-protocol.md#replicates) for why three replicates are used.

**Step 9. Keep the replicates as the accepted set.**

```sh
SETS="$PX_OUT/sla-sets"; mkdir -p "$SETS/accepted"
awk -F '\t' '$1 ~ /^[0-9]+$/ { print $7 }' "$SLA/run.tsv" |
  while read -r b; do ln -s "$b" "$SETS/accepted/"; done
px-bundle analyze "$SETS/accepted"
```

```text
pherf.analysis.count_parity  PASS  count  pherf  8 count key(s) equal in 1 set(s)
result  PASS  0  .../analysis/20261129T103640Z-h5w2/RESULTS/ANALYSIS_20261129T103640Z-h5w2.json
```

Analyzing one set produces only the `count_parity` row; a PASS confirms that all three replicates executed the same workload. A set lives under `$PX_OUT` and holds one symlink per bundle. Its timing is authoritative only when every replicate ran in `measurement` class on an uncontaminated host with one sizing digest ([the authority rule](measurement-protocol.md#the-authority-rule)). For the large host, append the step 6 launch overrides to every test:

```sh
sed -e 's/^suite: sla$/suite: sla-48g/' -e 's|^  args: --scenario.*|&\
  args: -- -targetRate 2000 -threadCount 32 -rowCountOverride 5000000|' \
  "$SLA/sla.suite" >"$SLA/sla-48g.suite"
```

**Loading the data once.** Each replicate loads its data in `prepare` during the `setup@load` window before measurement; no driver option skips the load. With `--schema`, `restore` drops the table after each run so every replicate starts from a fresh table with a new region layout and cold block cache. To keep the table across replicates, declare it in `<preScenarioDdls>` (inside `<scenario>`, before `<coGeneration>`) and omit `--schema`. Replicates then run sequentially on one cluster with regions, store files, and block cache carrying over, while each reload adds store files until compaction runs. Replicates on one cluster (how `px-suite` and `px-cluster matrix` run them) measure run-to-run variance only; to include cluster-lifecycle variance, bring up a fresh cluster per replicate (`px-suite ... --only r1` after each `up`). Use the same pattern on both sides of any comparison:

```xml
<preScenarioDdls>
  <ddl tableName="PX_SLA.ORDERS" statement="CREATE TABLE IF NOT EXISTS ? (K1 BIGINT NOT NULL
      PRIMARY KEY, V VARCHAR) SALT_BUCKETS=6"/>
</preScenarioDdls>
```

### Keep it holding

**Step 10. Rerun the SLA as a gate on every relevant change.** The suite, its two threshold files, and the exit codes form a standing gate for any fix, feature, configuration change, or dependency upgrade touching the workload path. The first block writes the script (run `"$SLA/gate.sh"` from the checkout root after the hub's shared setup), and the second shows a passing run. The script uses the small host file unless `HOST_ENV` names another host file:

```sh
cat >"$SLA/gate.sh" <<'EOF'
#!/usr/bin/env bash
# Runs the SLA suite on a fresh measurement cluster and compares it with the accepted set.
set -u
SLA="$(cd "$(dirname "$0")" && pwd)"
SETS="$PX_OUT/sla-sets"; SET="$SETS/$(git rev-parse --short HEAD)"; mkdir -p "$SET"
px-cluster build && px-cluster up --class measurement \
  --config "${HOST_ENV:-dev/harness/docker/env/host-24g.env}" --config "$SLA/sla.env" || exit
trap 'px-cluster down' EXIT
rc=0; px-suite "$SLA/sla.suite" >"$SET.tsv" || rc=$?
awk -F '\t' '$1 ~ /^[0-9]+$/ && $7 != "" { print $7 }' "$SET.tsv" |
  while read -r b; do ln -s "$b" "$SET/"; done
[ "$rc" = 0 ] || exit "$rc"
px-bundle analyze "$SETS/accepted" "$SET"
EOF
chmod +x "$SLA/gate.sh"
```

```text
pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    PASS  duration  pherf  17 metric(s) compared, no regression, 0
improvement(s)
result  PASS  0  .../analysis/20261130T084412Z-c6r0/RESULTS/ANALYSIS_20261130T084412Z-c6r0.json
```

The `pherf.analysis.regression` row is a single line wrapped here for display. Exit 0 confirms that every replicate held the SLA and that no metric regressed by more than 10% against the accepted set. Otherwise, either the `px-suite` FAIL row or the `analyze` regression row (for example `response:sla:recent steady p99Us +23.4% [+15.2%, +31.9%]`) names the cause. To accept a new baseline, run `rm -rf "$SETS/accepted" && cp -RP "$SET" "$SETS/accepted"` to copy the symlinks. Use [A/B test a change](ab-test-a-change.md) to compare two builds and bisect a regression, [Let an agent validate its own change](agent-driven-performance-validation.md) to run this gate in an agent's validation loop, [Survive faults and restarts](survive-faults-and-restarts.md) to hold the SLA through crashes or rolling restarts, and [Hold load for hours](hold-load-for-hours.md) for multi-hour soak runs; both of the latter guides reuse these files.

```sh
px-cluster down
```

## Read the answer

| What you see | What it means | Next |
|---|---|---|
| attainment and saturation PASS, tail_latency and steady p99 PASS, enough samples per key | The SLA holds at this rate, data size, and mix on this host | Make it authoritative, then scale it |
| attainment and saturation PASS, tail_latency or steady p99 FAIL (ADVISORY on validation) | The SLA missed | [Root-cause a latency miss](root-cause-a-latency-miss.md) |
| attainment below 90% or saturation FAIL with "the workers were busy" | Overload: the cluster cannot sustain the offered rate (invalid test, not an SLA result) | Lower the rate or [find the limit](find-the-throughput-limit.md) |
| saturation FAIL with "the dispatcher was late" or "the workers could not keep up" and short service times, or client_pool FAIL | Client-bound (invalid test, not an SLA result) | Raise `-threadCount`, then switch to the fleet (step 7) |
| PASS on a validation run or a contaminated host | Rehearsal result, not authoritative evidence | Run in `measurement` class on a quiet host with three replicates |
| A key with fewer than 1,000 (p99) or 10,000 (p99.9) samples | The percentile rests on too few samples | Lengthen the run |

Only a `measurement`-class run on a quiet host, using three replicates with one sizing digest, supports an SLA claim, and that claim applies only to the host file and host it ran on.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `px-run` exit 2, "PX_THRESHOLD_STEADY_P99_MAX names no threshold key" | Misspelled threshold name | Use `PX_THRESHOLD_` + the upper-case key with `_` for `.`: `PX_THRESHOLD_STEADY_P99_MS_MAX`; `px-run ... --dry-run` prints the resolved `threshold` row |
| `pherf.gate` FAIL, exit 1 | Pherf's validator refused the files in `prepare` | Run step 3 and inspect `logs/prepare.log` in the bundle |
| `memory_fit fail`, exit 3 | The host file does not fit this engine (`host-48g.env` on a 24 GiB engine, or the fleet on px-k3d with `host-24g.env`) | Use the host file that matches the engine, or Compose for the fleet on the small host |
| Exit 4 on a measurement run | The host stayed busy (quiet-host gate) or a verb exceeded its timeout | Close other workloads; pass `--timeout` to `px-run` for longer runs |
| Exit 3 with `breach.tsv` | Free host memory fell below 1024 MiB and the monitor tore the cluster down | Close memory-heavy applications |
| `pherf-distributed` exit 2, "the driver sets the Pherf option ..." | A driver-owned option was passed after `--` | Use `--rate`, `--threads`, `--rows`, and `--duration-ms` |
| Lookups or deletes fail late in a write-mix run | Deletes exhausted the table | Increase `rowCount` using the row rule in "Match the customer's mix" |

See [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run) for other failures.

## Automate it

The `gate.sh` script in step 10 implements the automated check. It exits immediately with the status of `px-cluster build` or `up` if either fails (for example, exit 3 when `memory_fit` fails). For `px-suite`, exit 0 indicates PASS, SKIP, or ADVISORY; exit 1 indicates FAIL (or INCONCLUSIVE when all tests were skipped); exit 3 indicates a cluster anomaly and should stop automation; and exit 4 indicates a busy host or timeout. For `px-bundle analyze`, exit 0 confirms the SLA and baseline comparison held, exit 1 indicates a regression or count mismatch, and exit 2 indicates a refused set or mixed run classes. Inspect `pherf.health.attainment`, `pherf.health.saturation`, `pherf.health.tail_latency`, `steady.query_latency.p99_ms`, and (for a fleet) `pherf.fleet.agents`. A `validation`-class gate downgrades timing failures to ADVISORY, so it verifies only that the workload runs. See [exit codes](harness-tools-and-bundles.md#exit-codes) and [Let an agent validate its own change](agent-driven-performance-validation.md).

## Variants

### A per-tenant SLA

Multi-tenant SLAs are often stated as fairness bounds: light tenants must remain within their p99 target while a heavy tenant runs concurrently. Encode the light tenants' traffic as its own open-loop scenario with `tenantId` on its queries so those operations report under separate metric keys, and grade only those keys. Because Pherf's `-mt` load profile runs as a closed loop without an arrival rate, it measures contention rather than a rate-bounded SLA. Comparing light tenants alone against light plus heavy tenants in alternating rounds is a variant of [A/B test a change](ab-test-a-change.md). Tenant binding is documented in [types and multi-tenant workloads](../../../../phoenix-pherf/docs/howto/05-types-and-multi-tenant.md).
