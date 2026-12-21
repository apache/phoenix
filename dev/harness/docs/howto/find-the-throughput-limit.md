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

# Find the throughput limit and what runs out first

Before committing to a throughput target of N ops/s at a p99 latency of M ms, determine the maximum rate that the workload can sustain and identify which resource saturates first: the cluster (or a single hot RegionServer), the client, or the host.

[The knee](load-and-latency-concepts.md#the-knee) is the highest flat load step that achieves at least 90% attainment (`pherf.verdict.attainment.minPct`), keeps response p99 within the target objective, and records `dropped` = 0. Any step that drops operations cannot demonstrate p99 compliance because dropped requests truncate the latency tail. At rates above the knee, the request backlog grows continuously throughout the step. This guide uses a 50 ms response p99 objective as its example (see [Design an SLA and validate it at scale](design-and-validate-an-sla.md)).

To diagnose the underlying cause of a latency miss, refer to [Root-cause a latency miss](root-cause-a-latency-miss.md); to evaluate the performance cost of a change, refer to [Quantify the cost of a change](quantify-the-cost-of-a-change.md).

## What you need

- **Topology.** Steps 1-8 deploy 3 DataNodes and 3 RegionServers on the small host with `docker/env/host-24g.env` (a 24 GiB engine with 15616 MiB of container limits, leaving 4289 MiB to spare on Compose and 1985 MiB on px-k3d). Step 9 adds the fleet tier with the same host file (19712 MiB in limits with 193 MiB to spare on Compose). On px-k3d, step 9 does not fit even with one agent, so run step 9 on Compose or on the large host. The scale out Variant runs on the large host. Because the measured knee depends on both the host file and the shape, always record the shape alongside every knee ([Read the answer](#read-the-answer)).
- **Class, builds, and time.** The `validation` class treats timing verdicts as `ADVISORY`, so a validation knee is an initial estimate that must be confirmed in the `measurement` class. Run `px-cluster build` once beforehand; step 9 also requires `px-cluster build -e PX_PHERF=1`. Total wall time is approximately 50 minutes, and standard setup and lifecycle rules are documented in [Harness HOWTOs](README.md). Outputs that do not require an active cluster are real; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, while the 48 GiB figures are estimates pending runs on that host.

## Run it

Because each step consumes the configuration files and result bundles produced by preceding steps, execute the entire sequence in a single shell session (or re-run the variable and function assignments from steps 1, 2, and 5 if you open a new shell).

### Step 1. Bring up the default cluster with 2 s resource samples

```sh
HOWTO="$PX_OUT/howto/throughput-limit"; mkdir -p "$HOWTO"
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env \
  -e PX_COLLECT_INTERVAL_S=2
```

```text
memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
memory_fit           ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to
  spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB)
  less the headroom 4096 MiB (4.00 GiB)
```

The `memory_fit` output row is emitted as a single line and is wrapped here for readability. The persisted cluster record retains the host sizing and the 2 s sampling interval across all subsequent runs, since 60 s test steps require finer granularity than the default 5 s interval.

### Step 2. Write the workload

```sh
cat >"$HOWTO/knee_schema.sql" <<'EOF'
CREATE TABLE IF NOT EXISTS PX_HOWTO.KNEE (
  K1 BIGINT NOT NULL PRIMARY KEY,
  V VARCHAR
) SALT_BUCKETS=6
EOF
cat >"$HOWTO/step.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<datamodel name="howto_knee">
  <datamapping>
    <column>
      <type>BIGINT</type>
      <userDefined>true</userDefined>
      <dataSequence>SEQUENTIAL</dataSequence>
      <minValue>0</minValue>
      <maxValue>1000000000000</maxValue>
      <name>K1</name>
    </column>
    <column>
      <type>VARCHAR</type>
      <userDefined>true</userDefined>
      <dataSequence>RANDOM</dataSequence>
      <length>32</length>
      <name>V</name>
    </column>
  </datamapping>
  <scenarios>
    <scenario tableName="PX_HOWTO.KNEE" rowCount="10000" name="step">
      <coGeneration seed="6"/>
      <querySet concurrency="8" warmupExecutions="50">
        <openLoop lagPolicy="DROP" maxLagMs="500">
          <stage durationMs="60000" rate="250"/>
        </openLoop>
        <query id="get" statement="SELECT V FROM PX_HOWTO.KNEE WHERE K1 = [K1]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
printf '%s\n' pherf.default.hdr.intervalMs=1000 >"$HOWTO/knee.properties"
K=(--schema "$HOWTO/knee_schema.sql" --properties "$HOWTO/knee.properties")
metric() { px-bundle metrics "$1" "$2" "$3" | cut -f 3; }
```

This scenario defines a single flat 60 s open-loop stage ([Coordinated omission](load-and-latency-concepts.md#coordinated-omission)) that issues point lookups across 8 workers against a table partitioned into 6 salt buckets, ensuring that reads distribute evenly across the three RegionServers; the `-targetRate` flag specifies the offered rate for each individual step ([Launch overrides](../../../../phoenix-pherf/README.md#launch-overrides)). Configuring the `DROP` lag policy with `maxLagMs` set to 500 terminates an overloaded step on time and truncates the latency tail, which works well for sweeping across a wide range of rates; the `LATE` policy executes every arrival so that the entire backlog is reflected in the latency numbers, making it suitable for refining the knee (step 7). The `knee.properties` file enables 1 s interval histograms for the ramp probe. Because Pherf retains approximately 1.5 KB of client heap per operation, the default 1536 MiB client can hold about 1 million operations per run; run a single step per `px-run` invocation rather than combining multiple stages into one run.

### Step 3. Probe with a ramp

```sh
sed -e 's/name="step"/name="ramp"/' -e 's|rate="250"/>|rate="500" endRate="7500"/>|' \
  "$HOWTO/step.xml" >"$HOWTO/ramp.xml"
RUN_RAMP="$(px-run pherf -- --scenario "$HOWTO/ramp.xml" "${K[@]}")"
B="$PX_OUT/build/phoenix/build.tsv"
PHERF_JAR="$(awk -F '\t' '$1 == "pherf_jar" { print $2 }' "$B")"
JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
"$JAVA" -cp "$PHERF_JAR" org.HdrHistogram.HistogramLogProcessor \
  -i "$RUN_RAMP/drivers/pherf/results_HDR/LATENCY_run_intervals.hlog" \
  -tag 'response:ramp:get|steady' -outputValueUnitRatio 1000 -csv -o "$HOWTO/ramp"
awk -F , 'NR > 3 { printf "%s s  completed/s %s  p90 %s ms  max %s ms\n", $1, $2, $4, $5 }' \
  "$HOWTO/ramp"
```

```text
...
47.005 s  completed/s 5841  p90 1.088 ms  max 10.204 ms
48.006 s  completed/s 5962  p90 9.437 ms  max 18.911 ms
49.005 s  completed/s 6071  p90 15.902 ms  max 27.415 ms
```

Do not pass `-targetRate` for this run, because doing so alters the ramp slope. In the output, p90 latency remains near 1 ms until 48 s (approximately 6000 ops/s) and then spikes sharply where a queue begins to form. Because a ramp dwells for only about one second at each throughput level, use it to bracket the step ladder rather than to measure the knee directly, and place the top step of the ladder above the observed jump.

### Step 4. Measure flat steps

```sh
ladder() {
  local name=$1 rate R; shift
  for rate in "$@"; do
    R="$(px-run pherf --collect host,container -- --scenario "$HOWTO/step.xml" "${K[@]}" \
      -- -targetRate "$rate")"
    printf '%s\t%s\t%s\n' "$rate" "$?" "$R"
  done | tee "$HOWTO/$name.tsv"
}
ladder ladder 500 1000 2000 4000 8000
```

Each step runs as an independent 60 s execution with its own result bundle and a freshly created table ([The Pherf driver](harness-tools-and-bundles.md#the-pherf-driver)), because shorter step durations can mask a steadily accumulating backlog. Each invocation appends a `rate`, `exit`, and `bundle` row to `ladder.tsv`, while `--collect host,container` enables the two samplers that validation leaves off by default. Every step exits 0, reporting `SKIP` (because the generic `steady.attainment` check has no offered rate for Pherf) or `ADVISORY` (because the validation class demotes failed timing verdicts).

### Step 5. Read each step and mark the knee

```sh
while read -r rate rc r; do
  s=schedule@step.1
  echo "rate $rate exit $rc sched $(metric "$r" $s pherf.schedule.scheduled)" \
    "completed $(metric "$r" $s pherf.schedule.completed)" \
    "dropped $(metric "$r" $s pherf.schedule.dropped)" \
    "svc_p99_us $(metric "$r" op@query_step_get pherf.latency.p99_us)" \
    "resp_p99_us $(metric "$r" op@response_step_get pherf.latency.p99_us)"
done <"$HOWTO/ladder.tsv"
r="$(awk '$1 == 4000 { print $3 }' "$HOWTO/ladder.tsv")"
px-bundle verdicts "$r" pherf.health.saturation | cut -f 2,4
```

```text
rate 500 exit 0 sched 30000 completed 30000 dropped 0 svc_p99_us 2794 resp_p99_us 3021
rate 1000 exit 0 sched 60000 completed 60000 dropped 0 svc_p99_us 2688 resp_p99_us 3047
rate 2000 exit 0 sched 120000 completed 120000 dropped 0 svc_p99_us 3212 resp_p99_us 4930
rate 4000 exit 0 sched 240000 completed 239781 dropped 219 svc_p99_us 3348 resp_p99_us 471322
rate 8000 exit 0 sched 480000 completed 391206 dropped 88794 svc_p99_us 4126 resp_p99_us 503317
PASS  peak lag 507.112 ms (scenario step query set 1), within 1000 ms;
  queue peak 8 of 8, at its bound; in-flight peak 8 of 8; late 0, dropped 219
```

The saturation verdict row is emitted as a single line and is wrapped here for readability. The throughput knee is 2000 ops/s (`dropped` is 0, with a response p99 of 4.9 ms against the 50 ms objective). At 4000, the step drops 219 operations and its response p99 climbs to 471 ms while the service p99 remains near 3.3 ms, indicating that operations spend their time queueing in front of the client workers rather than executing inside the cluster ([Service time and response time](load-and-latency-concepts.md#service-time-and-response-time)). Its saturation row nevertheless reports `PASS` because the `DROP` policy bounds the lag near 500 ms, which is below `pherf.verdict.lag.maxMs` (1000 ms); for this reason, always inspect `dropped`. At 8000, total completions plateau (391206 of 480000, or 81.5% attainment): while the raw throughput ceiling lies above 4000, the sustainable rate is 2000.

### Step 6. Find who is the bound

```sh
px-bundle metrics "$r" 'container@client-*' container.cpu_pct.mean
px-bundle metrics "$r" 'container@regionserver-*' container.cpu_pct.mean
px-bundle metrics "$r" collector@host host.load_pct.max
```

```text
container@client-0        container.cpu_pct.mean  251.37  %
container@regionserver-0  container.cpu_pct.mean  24.18   %
container@regionserver-1  container.cpu_pct.mean  22.91   %
container@regionserver-2  container.cpu_pct.mean  23.64   %
collector@host            host.load_pct.max       86      %
```

In bundle `$r` (which still references the 4000 step), a `cpu_pct` reading of 100 represents one full core, the containers run without CPU quotas, and the summary statistics ([The result bundle](../bundle-format.md)) span the entire `run` verb (including startup, warmup, and drain). Compare containers relative to one another rather than treating the averages as absolute costs ([Client-bound or cluster-bound](load-and-latency-concepts.md#client-bound-or-cluster-bound)):

- **The client is the bound** when `client-0` consumes several cores while each RegionServer remains lightly loaded, and response p99 increases while service p99 does not.
- **The cluster is the bound** when the RegionServers run hot (or a single server runs far hotter than its peers, indicating a hotspot as checked in step 8) or record GC pauses under `logs/gc/`, while `client-0` utilization remains moderate and service p99 grows with the offered rate.
- **The host is the bound** when both `client-0` and the RegionServers exhibit moderate utilization individually, yet `host.load_pct.max` approaches 100%.

In this sample, `client-0` consumes 2.5 cores compared to roughly a quarter of a core per RegionServer, while peak host load reaches 86%: the client is the limiting resource, and the host is close behind. A saturation `FAIL` verdict (reported as `ADVISORY` in validation) records `"the workers could not keep up"` when the queue was full, `"the workers were busy"` when every worker thread was blocked waiting on the cluster, or `"the dispatcher was late"` when a worker was free and the client itself fell behind. A `pherf.health.client_pool` `FAIL` verdict indicates that the Pherf thread pool (which defaults to 10 via `pherf.default.threadpool`) is smaller than a closed-loop query set's concurrency, preventing the run from reaching its declared concurrency; increase the pool size via `--properties` (open-loop workers do not use this pool).

### Step 7. Refine with LATE at the midpoint, 8 and 32 workers

```sh
sed -e 's/name="step"/name="knee"/' -e 's/lagPolicy="DROP" maxLagMs="500"/lagPolicy="LATE"/' \
  "$HOWTO/step.xml" >"$HOWTO/knee.xml"
for w in 8 32; do
  R="$(px-run pherf -- --scenario "$HOWTO/knee.xml" "${K[@]}" \
    -- -targetRate 3000 -threadCount "$w")"
  echo "workers $w drift_us $(metric "$R" schedule@knee.1 pherf.schedule.max_drift_us)" \
    "svc_p99_us $(metric "$R" op@query_knee_get pherf.latency.p99_us)" \
    "resp_p99_us $(metric "$R" op@response_knee_get pherf.latency.p99_us)"
done
```

```text
... INFO  px-run: run 20261129T102512Z-621q ends at SKIP (exit 0, ok)
workers 8 drift_us 391204 svc_p99_us 5112 resp_p99_us 304127
... INFO  px-run: run 20261129T102701Z-ba1v ends at SKIP (exit 0, ok)
workers 32 drift_us 171388 svc_p99_us 11406 resp_p99_us 118271
```

A rate of 3000 ops/s is the midpoint between the knee and the first failing step. Because the `LATE` policy executes every arrival rather than dropping lagging requests, the response p99 reflects the entire queueing backlog: both worker pool configurations miss the 50 ms objective (at 304 ms and 118 ms), confirming that 3000 lies above the knee. Scaling to 32 workers reduces schedule drift and lowers the response p99, but it drives the service p99 up from 5.1 to 11.4 ms: adding threads inside a single JVM shifts queueing into the cluster without relieving a client that step 6 proved to be CPU-bound. If 32 workers had met the objective where 8 did not, the worker pool concurrency would have been the limiting factor. Complete this check before altering the cluster shape in step 9.

### Step 8. If the cluster is the bound: check for a hot RegionServer

```sh
sed 's/^) SALT_BUCKETS=6$/)/' "$HOWTO/knee_schema.sql" >"$HOWTO/knee_one.sql"
for s in knee_one knee_schema; do
  R="$(px-run pherf -- --read-skew --scenario "$HOWTO/step.xml" --schema "$HOWTO/$s.sql" \
    -- -targetRate 2000 -runDurationMs 90000)"
  px-bundle verdicts "$R" pherf.health.read_skew | cut -f 2,4
done
```

```text
... INFO  px-run: run 20261129T103018Z-4a1u ends at FAIL (exit 1, failure)
FAIL  skew 3.00 (busiest / mean), above the maximum 1.5:
  http://regionserver-1:16035 has 171840 of 171840 reads on 3 servers
... INFO  px-run: run 20261129T103317Z-ji15 ends at SKIP (exit 0, ok)
PASS  skew 1.04 (busiest / mean), maximum 1.5:
  http://regionserver-0:16025 has 59612 of 171902 reads on 3 servers
```

The `FAIL` and `PASS` output rows are emitted as single lines and are wrapped here for readability. The `knee_one.sql` file defines the same table schema without salt buckets. Passing `--read-skew` provides Pherf with the RegionServer info endpoints so that it can compare per-table read counts across the three servers over an observation window of at least 60 s, which is why `-runDurationMs 90000` extends the step duration ([VERDICT.md](../../../../phoenix-pherf/VERDICT.md) details the SKIP conditions). The unsalted table concentrates all traffic into a single region on `regionserver-1` (producing a skew of 3.00); because read skew is a share verdict rather than a timing verdict, a FAIL is enforced in any class (exit 1). The salted table distributes the reads evenly across the cluster (skew 1.04). Always address a hotspot in the schema first by introducing salt buckets or split points tailored to the keys that the workload queries. If read traffic is already balanced and the RegionServers still run hot, consult the scale-out Variant and [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md).

### Step 9. If the client is the bound: compare one agent with two on one shape

Because a controlled comparison is valid only within a single sizing digest, both step ladders run with [The fleet tier](harness-tools-and-bundles.md#the-fleet-tier) started. Using a single fleet agent to represent the one-client case keeps the scenario, the driver, and the load-generator JVM identical while changing only the active agent count. Do not compare these results against the `client-0` ladder from step 4. That earlier ladder executed on a different topology shape with no fleet tier, so any direct comparison would cross sizing digests.

```sh
px-cluster down
px-pherf start --class validation --config dev/harness/docker/env/host-24g.env \
  -e PX_COLLECT_INTERVAL_S=2
```

```text
memory_fit  ok  the limits 19712 MiB (19.25 GiB) fit the budget with 193 MiB (0.19 GiB) to spare;
  the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB)
  less the headroom 4096 MiB (4.00 GiB)
... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
```

The `memory_fit` output row is emitted as a single line and is wrapped here for readability.

```sh
SUITES="$PWD/dev/harness/suites"
FLEET=(--scenario "$SUITES/pherf/px_fleet_scenario.xml"
  --schema "$SUITES/pherf/px_fleet_salted_schema.sql" --rows 10000 --duration-ms 60000 --threads 8)
for agents in 1 2; do
  for rate in 1000 2000 3000; do
    R="$(px-run pherf-distributed --collect host,container -- "${FLEET[@]}" \
      --agents "$agents" --rate "$rate")"
    printf '%s\t%s\t%s\t%s\n' "$agents" "$rate" "$?" "$R"
  done
done | tee "$HOWTO/fleet.tsv"
while read -r agents rate rc r; do
  echo "agents $agents rate $rate exit $rc" \
    "$(px-bundle verdicts "$r" pherf.health.attainment | grep -o 'attainment [0-9.]*%')" \
    "svc_p99_us $(metric "$r" op@query_px_fleet_lookup pherf.latency.p99_us)" \
    "resp_p99_us $(metric "$r" op@response_px_fleet_lookup pherf.latency.p99_us)" \
    "host_max $(metric "$r" collector@host host.load_pct.max)%"
done <"$HOWTO/fleet.tsv"
px-cluster down
```

```text
agents 1 rate 1000 exit 0 attainment 100.0% svc_p99_us 2817 resp_p99_us 3244 host_max 43%
agents 1 rate 2000 exit 0 attainment 100.0% svc_p99_us 3296 resp_p99_us 5418 host_max 63%
agents 1 rate 3000 exit 0 attainment 99.4% svc_p99_us 3712 resp_p99_us 298113 host_max 79%
agents 2 rate 1000 exit 0 attainment 100.0% svc_p99_us 2752 resp_p99_us 3139 host_max 45%
agents 2 rate 2000 exit 0 attainment 100.0% svc_p99_us 3203 resp_p99_us 4706 host_max 66%
agents 2 rate 3000 exit 0 attainment 100.0% svc_p99_us 3604 resp_p99_us 7981 host_max 82%
```

The fleet scenario executes `LATE` point lookups against a salted table matching the design in step 2 (so reads distribute evenly across the three RegionServers) and divides `--rate` and `--threads` across the active agents while keeping `--duration-ms` unsplit ([Work split](../../../../phoenix-pherf-distributed/README.md#work-split)). When two agents sustain a rate step that a single agent missed while maintaining the same service p99, the single client JVM was the limiting resource. When neither attainment nor response p99 improves with two agents, check `host_max`: a reading near 100% points to the host as the bottleneck, whereas a lower value means you should proceed to step 8. When two agents restore response latency compliance but service p99 rises, the cluster is approaching its own knee. At 3000 ops/s, one agent misses the objective (298 ms) while two agents sustain it (8.0 ms) at the same service p99 (3.7 and 3.6 ms), confirming that the single client was the bound; report the cluster limit as "at least 3000" because the top step passed. Because each agent assigns 35% of its 1536 MiB container to its child Pherf JVM (about 537 MiB), keep each agent under roughly 200000 operations per run (one agent at 3000 ops/s for 60 s executes 180000); to test higher rates, increase the rate only when using two agents. Running a local fleet removes the one-JVM ceiling without removing the host ceiling; to eliminate both limits, deploy the agents on dedicated hosts ([How to run a standalone Pherf fleet and drive it over REST](../../../../phoenix-pherf-distributed/docs/howto/01-standalone-fleet-and-rest-api.md)).

## Read the answer

- **Report the knee, the bound, and the shape.** The measured knee is 2000 ops/s, and the limiting component is the client, with the host close behind; when driven by two agents, the cluster sustained at least 3000 ops/s. Record the topology shape: running `grep '^PX_SIZING_DIGEST=' "$r/cluster/topology.env"` (with `r` set to the bundle path from the 2000 row of `ladder.tsv`) prints `PX_SIZING_DIGEST=a0e42d703242fa51`.
- **Compare within one shape and version set.** Verify that both `PX_SIZING_DIGEST` and `cluster/services.tsv` match across runs (the validation and measurement classes share `a0e42d703242fa51`, whereas the fleet shape in step 9 is `465ca14f9849f0ad`).
- **Separate test limits from Phoenix findings.** A client or host bottleneck reflects a limitation of the test harness setup: report it explicitly as an environment limit and never as Phoenix capacity. When the cluster is the bottleneck and reads are evenly distributed, use [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md) or the scale-out Variant.
- **Confirm before quoting.** Replicate the decisive load steps (both the knee and the first failing step) in the `measurement` class before quoting an official figure ([Replicates](measurement-protocol.md#replicates) and [The authority rule](measurement-protocol.md#the-authority-rule)).

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| A high step fails; the `client-0` log has `OutOfMemoryError` | About 1.5 KB of client heap per operation: the 1536 MiB client heap of `host-24g.env` holds about 1 million per run, an agent about 200000 | Lower the top rate, or move to the large host (3072 MiB client heap). |
| `pherf.health.read_skew` reads `SKIP` | Window under 60 s, fewer than 2 servers, or a counter went back (region moved or server restarted) | Keep `-runDurationMs 90000` and rerun. |
| `px-pherf start` exits 3 at `memory_fit` | The step 9 shape exceeds the budget (with `host-24g.env`, the fleet fits only on Compose) | Use Compose, or move to the large host. |
| Cluster vanishes mid-run, exit 3, bundle has `breach.tsv` | Host monitor saw free memory below `PX_MONITOR_HOST_FREE_MIB` (1024 MiB); `host-24g.env` leaves about 4 GiB spare on Compose and less with the fleet | Close applications that use much memory and rerun. |
| The knee moves when repeating the ladder | One ladder is a single sample on a noisy host | Replicate the decisive steps ([Replicates](measurement-protocol.md#replicates)). |

For any other failure modes, consult [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

- `px-run` exits with `0` for `PASS`, `SKIP`, or `ADVISORY` outcomes, `1` for `FAIL` (where `pherf.health.read_skew` counts as a failure in any class), `2` for invalid usage, `3` for an anomaly, and `4` for a timeout or a busy host in the `measurement` class ([Exit codes](harness-tools-and-bundles.md#exit-codes)).
- Because a timing failure still exits with `0` in `validation`, an automated agent must not branch on the command exit code to locate the knee: instead, it must evaluate the step 5 metrics to find the highest rate step that records `dropped` of 0, keeps response p99 within the latency objective, and achieves at least 90% `pherf.health.attainment`. Register `trap 'px-cluster down' EXIT` as soon as `up` returns `0` ([Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Scale out the RegionServers

When the cluster is the limiting resource and step 8 confirms that reads are evenly distributed, test whether adding RegionServers raises the knee ([Running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)): set `HOWTO`, substitute your own cluster-bound `step.xml` and schema (the point lookups in this guide are client-bound), and define `K`, `metric`, and `ladder`. Pass `host-48g.env` with smaller RegionServers, so that five of them fit. Five RegionServers of `host-48g.env` alone require 46336 MiB, which exceeds the estimated 43905 MiB budget of the large host. With 5120 MiB RegionServers, five of them need 39936 MiB and leave 3969 MiB spare on Compose. Set the same RegionServer values at both points, so that only the server count changes:

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-48g.env -e PX_RS_COUNT=3 \
  -e PX_RS_MEM_MIB=5120 -e PX_RS_HEAP_MIB=3584 -e PX_RS_DIRECT_MIB=512 -e PX_COLLECT_INTERVAL_S=2
ladder rs3 200 400 800 1600 3200
px-cluster scale regionserver 5
ladder rs5 200 400 800 1600 3200
px-cluster down
```

| RegionServers | knee X(N), ops/s | first failing step | regionserver CPU there | host.load_pct.max there |
|---|---|---|---|---|
| 3 | 800 | 1600 | about 590% each | 71% |
| 5 | 1600 | 3200 | about 520% each | 96% |

Evaluate `rs3.tsv` and `rs5.tsv` using the rule from step 5 (these 48 GiB figures are estimates): scaling to five RegionServers doubles the knee, but reaching 96% host load at the failing step demonstrates that the next bottleneck is the host rather than Phoenix, because running additional servers on a single machine adds JVMs rather than physical processors. Because each server count produces its own sizing digest, this experiment traces a capacity curve rather than an A/B comparison. The `px-cluster scale` command starts only the additional RegionServers, and each subsequent run creates its table after the scale operation completes, so the table regions spread across all five servers.

### Run the whole guide on the large host

When running on the large host over SSH, pass `--config dev/harness/docker/env/host-48g.env` ([Running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)): its 3072 MiB client heap accommodates roughly 2 million operations per run, so the step ladder can climb to higher rates, and the fleet tier fits on both backends. Because the knee will differ on that host, always record its sizing digest alongside the reported value.
