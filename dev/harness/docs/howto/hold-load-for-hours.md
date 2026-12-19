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

# Hold load for hours (soak)

A workload that meets its SLA for five minutes can still degrade over several hours due to heap leaks, growing off-heap memory, accumulating compaction debt that eventually blocks writes, creeping tail latency, or logs filling with warnings. This guide runs the SLA workload from [Design an SLA and validate it at scale](design-and-validate-an-sla.md) for one hour on the default cluster and checks four stability signals that short runs do not surface. To test SLA compliance through a RegionServer crash or a rolling restart, see [Survive faults and restarts](survive-faults-and-restarts.md); if a signal drifts during the soak, see [Root-cause a latency miss](root-cause-a-latency-miss.md). Command outputs that do not require an active cluster are verbatim; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, while 48 GiB figures are estimates pending runs on that host.

## What you need

- **Files:** the SLA files in `$SLA` from [Design an SLA and validate it at scale](design-and-validate-an-sla.md). Any open-loop scenario works if you adjust the key names in step 4.
- **Topology:** the default 3 DataNodes and 3 RegionServers at HDFS replication 3, with no YARN. Do not use the one node shape (one DataNode and one RegionServer), because a single RegionServer and DataNode cannot validate multi-node stability.
- **Run class:** the `validation` class on the small host (`docker/env/host-24g.env`) rehearses the soak at a reduced rate. Its count verdicts are authoritative, while its timing verdicts are reported as `ADVISORY`. Any timing claim requires the `measurement` class on a quiet host. Because the quiet-host gate samples the host once before load starts, keep the host quiet for the full hour ([the authority rule](measurement-protocol.md#the-authority-rule)). Running at full production rates and data volumes requires the large host (see the Variants section).
- **Wall time:** about 5 minutes for cluster bring-up, followed by about 65 minutes for each one-hour soak (covering data loading, the measured window, drain, and post-run checks).
- **Memory:** with `host-24g.env`, the default topology requires 15616 MiB of the 19905 MiB budget (4289 MiB spare). The host monitor samples free memory every 30 s; if free host memory falls below `PX_MONITOR_HOST_FREE_MIB` (1024 MiB), it writes `breach.tsv` and tears the cluster down, causing the active `px-run` to exit with code 3. Close other applications that use much memory before starting the soak.
- **Sleep and throttling:** `px-cluster up` and `px-run` keep the host awake (`caffeinate -i -s` on macOS, `systemd-inhibit --what=sleep:idle` on Linux). On macOS this prevents sleep only on AC power, so keep a laptop plugged in. Disable Docker Desktop's Resource Saver and any low-power mode, because CPU throttling shifts service times mid-run.
- Shared setup (build, `PATH`, `PX_OUT`, and lifecycle rules) is documented in the [hub](README.md).

## Run it

### Start the soak

**Step 1. Bring up the cluster.**

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env \
  --config "$SLA/sla.env"
```

```text
memory_fit  ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to spare;
  the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB
  (4.00 GiB)
```

The `memory_fit` output row is emitted as a single line (wrapped here for readability) and must report `ok`.

**Step 2. Size the soak and run it.** Pherf retains about 1.5 KB of client heap per operation until the run completes, so the 1536 MiB client heap on the small host holds roughly 1 million operations per run (mean offered rate multiplied by duration). At its unscaled rates (averaging 360 ops/s), the SLA profile executes about 1.3 million operations in an hour, which exceeds that heap budget. Passing `-targetRate 200` scales the three stages to 100, 200, and 100 ops/s (a mean of 120 ops/s), keeping the one-hour run to about 432,000 operations and roughly 620 MiB of client heap. Passing `-runDurationMs 3600000` stretches the stages to 24, 12, and 24 minutes. Options after the second `--` are forwarded to Pherf. To execute more operations, chain multiple runs (see the "Soak for more hours" variant) or use [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier), where each agent holds only its own share of operations. On the small host, the fleet fits only on Compose. A fleet soak has its own sizing digest, so compare it only against other fleet soaks with the same host file.

Passing `--timeout 4500` raises the timeout shared by `prepare` and `run` (default `PX_TIMEOUT_RUN`, 3600 s; exceeding the timeout ends the run with exit code 4) so that loading, the one-hour window, and drain all complete. Passing `--collect` enables four collectors: `container` (per-container memory samples), `host` (host load and free memory), `jmx` (RegionServer counters snapshotted at the start and end of the window), and `hiccup` (jHiccup in each daemon JVM plus an idle control JVM in tooling 0). These collectors stop automatically 300 s after the run deadline. Leave the `profile` and `jfr` profilers disabled during a soak, since the goal is to detect long-term drift rather than profile hot code paths ([Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md)).

```sh
S=(--scenario "$SLA/sla_scenario.xml" --schema "$SLA/sla_schema.sql"
  --properties "$SLA/sla.properties")
RUN="$(px-run pherf --collect container,host,jmx,hiccup --timeout 4500 -- "${S[@]}" \
  -- -targetRate 200 -runDurationMs 3600000)"
px-bundle verdicts "$RUN" pherf.health.attainment pherf.health.tail_latency \
  cluster.restart cluster.oom cluster.log cluster.gc
```

```text
... INFO  px-run: run 20261130T061407Z-q83k ends at SKIP (exit 0, ok)
pherf.health.attainment  PASS  duration  lowest attainment 100.0% (scenario sla query set 1: 431617
  of 431617 completed, taken in 3599961 ms of a 3600000 ms window); minimum 90%
pherf.health.tail_latency  PASS  duration  all 4 keys within the bounds p99 50 ms, p99.9 200 ms;
  highest response:sla:recent p99 16.383 ms, p99.9 71.167 ms
cluster.restart  PASS  count  0 instances changed with no planned action; restart.unplanned.max=0
cluster.oom      PASS  count  0 out-of-memory kills; peaks: client/0 61.2% of 2048 MiB, datanode/0
  44.1% of 1024 MiB, datanode/1 43.6% of 1024 MiB, datanode/2 44.8% of 1024 MiB, hbase-master/0
  51.9% of 1024 MiB, namenode/0 37.4% of 1536 MiB, regionserver/0 56.4% of 2048 MiB, regionserver/1
  55.4% of 2048 MiB, regionserver/2 57.5% of 2048 MiB, tooling/0 6.2% of 512 MiB, zookeeper/0 33.0%
  of 768 MiB; oom.kills.max=0 oom.peak_pct.max=95
cluster.log  PASS  count  0 ERROR or FATAL lines, 41 WARN lines in 12 logs; log.errors.max=0
  log.warnings.max=100; 1 allowed: hbase-dispatcher-delayqueue
cluster.gc  PASS  duration  the longest pause is 214.618 ms in regionserver/2; client/0:63.902ms
  datanode/0:24.771ms datanode/1:22.019ms datanode/2:26.540ms hbase-master/0:38.115ms
  namenode/0:31.402ms regionserver/0:176.230ms regionserver/1:189.844ms regionserver/2:214.618ms
  zookeeper/0:19.337ms; no GC log: setup/0 tooling/0; gc.pause_ms.max=1000
```

Each row is emitted as a single line and wrapped here for readability. The run ends at `SKIP` because checks with nothing to evaluate (such as disruption checks) report `SKIP`, and no check failed. The two `pherf.health` rows confirm that the client delivered all 431,617 scheduled operations and met the SLA over the hour as a whole. Because whole-run aggregates can hide a late creep, step 4 compares individual time intervals.

The `cluster.restart` and `cluster.oom` checks confirm that no daemon restarted or exited without a planned action, no container was OOM-killed, and every container stayed below 95% of its memory limit; as count checks, both verdicts are authoritative on any host. `cluster.log` counts daemon log lines written after the run starts against `log.errors.max=0` (`FAIL` when exceeded) and `log.warnings.max=100` (`ADVISORY` when exceeded). The harness-managed allow list in `dev/harness/suites/log-allow.txt` (which plug-ins cannot extend) excuses known benign messages up to a per-instance `max`; lines beyond that limit are counted again with the detail `over the max of the allow list, counted: <id>`, since a benign message that repeats excessively can indicate a real fault. The suffix `1 allowed: hbase-dispatcher-delayqueue` appears only when the Master logs that message while `restore` drops the table. Because warnings accumulate over longer runs, review every `WARN` line in `logs/instance/<role>-<index>.log` before raising `log.warnings.max`. Finally, `cluster.gc` evaluates the longest pause (214.618 ms) against the 1000 ms limit. As a timing check, it is reported as `ADVISORY` in `validation`; in `measurement`, `cluster.resources` also demotes timing evidence if the GC logs show a full collection.

### Read the four signals

The verdicts above evaluate the hour as a whole, while the four checks below detect gradual drift within the window.

**Step 3. Counter deltas.** The `jmx` collector snapshots every RegionServer's counters just before and just after the measured window into `jmx/counters.tsv` (which `px-bundle metrics` does not read). Sum the deltas across the three RegionServers:

```sh
awk -F '\t' '$3 == "Server" &&
  $4 ~ /^(storeFile|flushedCells|compactedCells|blockedRequest|splitRequest)Count$/ {
    s[$4] += $5; e[$4] += $6 }
  END { for (k in s) print k, s[k], e[k], e[k] - s[k] }' "$RUN/jmx/counters.tsv" | sort
```

```text
blockedRequestCount 0 0 0
compactedCellsCount 1872 1872 0
flushedCellsCount 5214 5214 0
splitRequestCount 0 0 0
storeFileCount 47 47 0
```

The columns show the counter name, start value, stop value, and delta. A read-only soak leaves all five deltas at 0 and does not exercise the storage engine (step 6 adds writes). A counter delta is valid only for a RegionServer whose JVM stayed up through the entire window; a restart resets its counters and appears in `cluster.restart`.

**Step 4. Latency and hiccup drift.** Compare the first and the last ten minutes of the hour:

```sh
SOAK="$PX_OUT/soak"; mkdir -p "$SOAK"
B="$PX_OUT/build/phoenix/build.tsv"
JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
JAR="$(awk -F '\t' '$1 == "pherf_jar" { print $2 }' "$B")"
hlog() { "$JAVA" -cp "$JAR" org.HdrHistogram.HistogramLogProcessor -csv "$@"; }
drift() { awk -F , -v n="${2:-120}" -v f="${1##*/}" '
  NR > 3 { c++; k[c] = $2; p[c] = $4; m[c] = $5 }
  END { for (i = 1; i <= n; i++) { k1 += k[i]; p1 += p[i]; m1 += m[i]
      j = c - n + i; k2 += k[j]; p2 += p[j]; m2 += m[j] }
    printf "%s: count %.0f -> %.0f, p90 %.3f -> %.3f ms, max %.3f -> %.3f ms\n",
      f, k1 / n, k2 / n, p1 / n, p2 / n, m1 / n, m2 / n }' "$1"; }
for k in get recent; do
  hlog -i "$RUN/drivers/pherf/results_HDR/LATENCY_run_intervals.hlog" \
    -tag "response:sla:$k|steady" -outputValueUnitRatio 1000 -o "$SOAK/$k" && drift "$SOAK/$k"
done
for j in regionserver-0 regionserver-1 regionserver-2 control; do
  hlog -i "$RUN/metrics/hiccup/$j.hlog" -o "$SOAK/hiccup-$j" && drift "$SOAK/hiccup-$j"
done
```

```text
get: count 450 -> 449, p90 4.118 -> 3.874 ms, max 10.903 -> 10.215 ms
recent: count 50 -> 50, p90 8.207 -> 7.966 ms, max 13.551 -> 12.887 ms
hiccup-regionserver-0: count 4339 -> 4338, p90 0.270 -> 0.279 ms, max 12.114 -> 12.476 ms
hiccup-regionserver-1: count 4338 -> 4339, p90 0.262 -> 0.287 ms, max 11.987 -> 12.402 ms
hiccup-regionserver-2: count 4339 -> 4338, p90 0.279 -> 0.283 ms, max 13.330 -> 13.198 ms
hiccup-control: count 4344 -> 4343, p90 0.311 -> 0.315 ms, max 1.402 -> 1.517 ms
```

The HdrHistogram log processor ships in the Pherf jar, and the build record provides the paths to both the jar and the JDK. Pherf logs timestamps in microseconds (hence `-outputValueUnitRatio 1000`), while jHiccup logs nanoseconds (where the default ratio outputs milliseconds); see [LATENCY.md](../../../../phoenix-pherf/LATENCY.md) for the interval log format. The `drift FILE [N]` helper averages the count, p90, and max over the first and last `N` five-second intervals (default 120, or 10 minutes) and prints the opening average followed by the closing average. Always compare windows running at the same offered rate; here both lie inside the 100 ops/s base stages, and the counts (450 and 50) match. Response latency decreased slightly due to warm-up rather than drift, and both the RegionServer and control hiccup measurements stayed flat.

**Step 5. Memory against the cap, and the GC floor.** Print each container's memory usage and the RegionServer heap occupancy after young GC pauses:

```sh
for j in regionserver-0 regionserver-1 regionserver-2 client-0; do
  awk -F '\t' -v j="$j" 'FNR == 2 { a = $5 } FNR > 1 { b = $5; if ($5 > m) m = $5 }
    END { printf "%s first %.0f MiB, last %.0f MiB, peak %.0f MiB of %.0f MiB\n",
      j, a / 1048576, b / 1048576, m / 1048576, $6 / 1048576 }' "$RUN/metrics/container/$j.tsv"
done
for i in 0 1 2; do
  grep 'Pause Young' "$RUN/logs/gc/regionserver-$i.log" | awk -v j="regionserver-$i" '
    { n++; a[n] = $(NF-1) } END { print j, n, a[1], a[int((n + 1) / 2)], a[n] }'
done
```

```text
regionserver-0 first 1089 MiB, last 1136 MiB, peak 1155 MiB of 2048 MiB
regionserver-1 first 1078 MiB, last 1119 MiB, peak 1134 MiB of 2048 MiB
regionserver-2 first 1100 MiB, last 1144 MiB, peak 1178 MiB of 2048 MiB
client-0 first 702 MiB, last 1238 MiB, peak 1253 MiB of 2048 MiB
regionserver-0 214 96M->29M(1280M) 788M->181M(1280M) 792M->184M(1280M)
regionserver-1 207 95M->28M(1280M) 784M->176M(1280M) 787M->179M(1280M)
regionserver-2 221 97M->29M(1280M) 794M->188M(1280M) 796M->190M(1280M)
```

The container samples (collected every 5 s, with `mem_bytes` in column 5 and the limit in column 6) report the initial, final, and peak memory usage of each container. Because daemon heaps are fixed (`-Xms` equals `-Xmx`), growth after the opening minutes reflects off-heap usage. Here the RegionServers grew by roughly 45 MiB and peaked at 55-58% of 2048 MiB, while the client grew because Pherf retains per-operation state in memory as described in step 2 rather than due to a Phoenix leak. The GC loop prints the young pause count alongside `BEFORE->AFTER(TOTAL)` for the first, middle, and final pauses, where `AFTER` is the live heap floor. Because the first pause occurs at JVM startup before block caches and memstores populate, compare the middle and final pauses: 181M and 184M remain steady. Note that the image rotates the GC log at 20 MB (5 files) and the bundle captures only the active file, so the earliest pauses may be absent on a very long soak.

### Add writes

**Step 6. Add deletes at a declared rate.** The open loop's only write operation is `DELETE`: each execution removes one co-generated 20-row block at the declared rate alongside the reads, going through the WAL (a three-DataNode pipeline) and the memstores. The delete markers remain in store files until a compaction clears them. If `$SLA` does not already contain `sla_rw_scenario.xml` and `sla_rw_profile.xml` (85% lookups, 10% scans, 5% deletes), generate them using the two `sed` commands in "Match the customer's mix" in [Design an SLA and validate it at scale](design-and-validate-an-sla.md), then run:

```sh
RUN_W="$(px-run pherf --collect container,host,jmx,hiccup --timeout 4500 \
  -- --scenario "$SLA/sla_rw_scenario.xml" --schema "$SLA/sla_schema.sql" \
  --properties "$SLA/sla.properties" \
  -- -targetRate 200 -runDurationMs 3600000 -rowCountOverride 1000000)"
```

The table must hold more rows than the total scheduled and warmup deletes multiplied by the block size: 5% of about 432,000 operations is about 21,600 deletes, plus 20 warmup deletes for each of 16 workers (320), times 20 rows, totaling about 438,000 rows. Because the default 200,000 rows would be exhausted late in the hour, pass `-rowCountOverride 1000000`. Pherf's offline validator checks only the initial state, so you must size `-rowCountOverride` manually. Run steps 3-5 on `$RUN_W` just as on `$RUN`; in step 4, loop over `get recent expire` with the tag `response:sla_rw:$k|steady` so that the delete key tracks write-path drift.

**Step 7. Write volume, flushes, compactions and splits.** Deletes alone generate modest write volume. Triggering flushes and compactions under read load requires writing more data than the memstores can hold: the global memstore capacity is the RegionServer count times the RegionServer heap times 0.35, or about 1.3 GiB on the small host and about 4.5 GiB on the large host (estimate). That write volume comes from data loading: each run's `prepare` phase writes `-rowCountOverride` rows before the window begins, and the compactions queued by those flushes continue into the measured window where their effect appears in read latency. To accumulate write volume over multiple hours, chain runs against a kept table (see the "Soak for more hours" variant). For sizing a load that reaches the sustained compaction regime, see "Burst or sustained" in [Quantify the cost of a change](quantify-the-cost-of-a-change.md).

Region splits require a table that grows continuously under load. Because the salted table starts with six regions and reloads overwrite existing keys without growing the table, expect `splitRequestCount` to remain 0; the open loop has no upsert operation and does not insert new rows during the read phase, so this guide does not cover soaking through region splits. Do not use Pherf's `writeParams` to generate background writes: each measured execution spawns another background writer pass over the scenario's rows with its own thread pool, which the client retains until the run ends, causing write concurrency, threads, and client heap usage to grow with the read count.

When you are done, tear the cluster down:

```sh
px-cluster down
```

## Read the answer

| Signal | Healthy | Failure, and next |
|---|---|---|
| `cluster.restart`, `cluster.oom`, `cluster.log` | PASS | Any unplanned restart or exit, OOM kill (exit 3), memory peak above 95% of a cap, or ERROR line fails the soak on any host; inspect the `logs/instance/` file named in the row ([cluster checks](../bundle-format.md#the-cluster-checks)) |
| Response drift (step 4) | last 10 min within 10% of the first at the same count ([ANALYSIS.md](../../../../phoenix-pherf/ANALYSIS.md)); a decrease reflects warm-up rather than drift | A rise above 10% at the same count, or upward drift across consecutive windows: see [Root-cause a latency miss](root-cause-a-latency-miss.md) |
| Hiccups (step 4) | RegionServers and control flat | One RegionServer rising while control stays flat indicates growing stalls in that JVM (inspect its GC log); control rising alongside all daemons indicates host stalls, so the window is invalid and should be rerun |
| Memory (step 5) | plateau well below the cap ([collectors](../bundle-format.md#the-collectors)) | Steady climb toward the cap with a fixed heap indicates off-heap growth, which leads to a 95% FAIL or an OOM kill |
| GC floor (step 5) | middle and final `AFTER` values within a few percent | A rising floor through the second half indicates a heap leak; `cluster.gc` reports FAIL above 1000 ms (ADVISORY in validation) |
| Counters (step 3) | read-only: all deltas 0; with writes: flushed and compacted cells above 0, `storeFileCount` bounded, `blockedRequestCount` 0 | Climbing `storeFileCount` indicates compaction debt; `blockedRequestCount` above 0 indicates writes stalled waiting for flushes |
| Attainment | 100% (at least 90%) | Below 90% indicates the soak ran in overload; lower `-targetRate` |

A passing `validation` soak rehearses the timing behavior and provides authoritative evidence for the count checks. Any timing claim requires running in the `measurement` class on a quiet host and applies only to the host file and host tested.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `px-run` exits 4 about 75 minutes in | Loading, the measured window, and drain exceeded `--timeout` | Set `--timeout` to the window duration in seconds plus roughly 900 |
| Exit 3 with `breach.tsv` in the bundle | Free host memory fell below 1024 MiB and the host monitor tore down the cluster | Close memory-heavy applications and rerun |
| Exit 3 with a `cluster.restart` or `cluster.oom` ERROR row | A daemon restarted, exited, or was OOM-killed | Indicates a real stability failure; inspect `logs/instance/<role>-<index>.log` for that instance, and on px-k3d check the `.previous.log` file named in the row (Compose does not retain previous containers) |
| The `run` verb fails late in the hour and `logs/run.log` shows `java.lang.OutOfMemoryError` from Pherf | Operations per run exceeded client heap capacity | Lower `-targetRate`, or split the hour into a sequence of shorter runs |
| Lookups or scans fail late in the write-mix soak | Deletes exhausted the table rows | Raise `-rowCountOverride` using the row calculation in step 6 |
| `drift` prints `count 0 -> 0` and the log processor prints a `NullPointerException` | The `-tag` matches no key in the log (the processor still exits 0) | List available keys with `hlog -i FILE -listtags` |
| Every JVM and the control stall simultaneously, or timings shift mid-run | The host slept, throttled, or ran competing work | Keep the host on AC power, disable Resource Saver, stop competing workloads, and rerun |

See [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run) for other failure modes.

## Automate it

An automated script or agent should branch on the `px-run` exit code ([exit codes](harness-tools-and-bundles.md#exit-codes)): `0` for `PASS`, `SKIP`, or `ADVISORY`; `1` for a `FAIL` row such as a `cluster.log` error or a `cluster.oom` peak; `3` for an anomaly (an unplanned restart or exit, an OOM kill, or a host-monitor breach), in which case stop immediately; and `4` for an exceeded `--timeout` or a busy host on a `measurement` run. Next, inspect the six verdict rows from step 2. Because the latency drift, container memory, and GC-floor checks are not built-in verdicts, run the commands from steps 3-5 and evaluate them using the criteria in "Read the answer" (see [Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Soak for more hours

```sh
for i in 1 2 3 4 5 6 7 8; do
  px-run pherf --collect container,host,jmx,hiccup --timeout 4500 -- "${S[@]}" \
    -- -targetRate 200 -runDurationMs 3600000 >>"$SOAK/runs.txt" || break
done
```

Because `px-run` prints each bundle path on stdout, `$SOAK/runs.txt` records the bundles in order and the loop stops on the first failing run. The daemons, HDFS, and WALs remain up across all eight hours; run steps 3-5 on each bundle and compare the first hour against the last. When `--schema` is passed, each run's `restore` verb drops the table and the next run reloads it. To preserve the table, its store files, and any compaction debt across hours, declare the table in the scenario's `preScenarioDdls` and omit `--schema`, as shown in "Loading the data once" in [Design an SLA and validate it at scale](design-and-validate-an-sla.md). To run a single longer execution instead, increase `-runDurationMs` and `--timeout` together while lowering `-targetRate` so total operations remain within the client heap limit.

### At the customer's rate on the large host

Run the harness directly on the large host and copy the completed bundles back to your workstation ([running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)). Bring the cluster up with the large host file:

```sh
px-cluster up --class measurement --config dev/harness/docker/env/host-48g.env \
  --config "$SLA/sla.env"
```

This cluster uses 33536 MiB with 10369 MiB spare (estimate). At full production load (`-targetRate 2000 -threadCount 32 -rowCountOverride 5000000`, averaging 1,200 ops/s), a full hour executes roughly 4.3 million operations, exceeding what the 3072 MiB client heap can hold (about 2 million operations; both estimates). Split the hour into four 15-minute runs instead by running the loop above for four iterations with `--timeout 2700` and these overrides plus `-runDurationMs 900000` in place of `-targetRate 200 -runDurationMs 3600000` (about 1.08 million operations and 1.6 GB of client heap per run, estimates). Use `drift FILE 60` when checking drift, since the stages of a 15-minute run are 6, 3, and 6 minutes and each comparison window must stay within a single base stage.
