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

# Root-cause a missed SLA or a latency regression
When customer point lookups, mutations, or index writes miss their latency targets, or when an
[SLA](design-and-validate-an-sla.md) or [A/B](ab-test-a-change.md) gate fails, this guide traces
the problem from the run bundle down to the specific code path, server, or setting taking time.
For on-CPU profiling analysis, see
[Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md); if the miss happens only above
a given offered rate, find the capacity ceiling with
[Find the throughput limit](find-the-throughput-limit.md) first. Command outputs that do not
require a cluster are real; live cluster outputs are synthesized from earlier runs on the
24 GiB reference host and rescaled to the three-node topology, and the 48 GiB figures remain
estimates until runs complete on that host.
## What you need
- **Bundles:** You need the `RUN` bundle (capturing the latency miss) and, when investigating a
  regression, the `BASE` bundle (capturing the last good run), both stored under
  `$PX_OUT/runs/<run id>`. The `px-bundle` tool rejects any bundle located outside `PX_OUT` with
  exit 2.
- **Shape:** Use the default topology of 3 DataNodes / 3 RegionServers on the small tier under the
  `measurement` class (which enables all six collectors), applying the same `--config` files as the
  gate so that runs share one sizing digest, without YARN or the fleet tier. On the
  [large host](harness-tools-and-bundles.md#running-on-the-large-host), the same investigative
  procedure applies.
- **Wall time:** Each diagnostic rerun takes a few minutes, and the complete investigation takes 20
  to 30 minutes. These diagnostic reruns execute far fewer than the roughly 1 million operations
  that the default 1536 MiB client heap can hold.
- **Memory:** Because the small tier leaves under 3 GiB of spare memory, close memory-intensive
  applications beforehand; the host monitor tears down the cluster if free host memory drops below
  1024 MiB, exiting with exit 3 and writing `breach.tsv`.
  ```sh
  px-cluster up --class measurement --dry-run
  ```
  ```text
  memory:regionserver	ok	3 x 2560 MiB = 7680 MiB
  memory_fit	ok	the limits 17152 MiB (16.75 GiB) fit the budget with 2753 MiB (2.69 GiB) to spare;
    the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB)
    less the headroom 4096 MiB (4.00 GiB)
  ```
  The `memory_fit` row appears as a single line in actual output and is wrapped here for
  readability. If the cluster is not currently running, execute the command without `--dry-run`.
- **Setup:** Common environment configuration (`PATH`, `PX_OUT`, and the build) is documented in
  the [hub](README.md).
```sh
SCENARIO="$PWD/walk.xml"            # your scenario; the worked example's is described below
W="$PX_OUT/howto/root-cause"; OUT="$W/decoded"; mkdir -p "$OUT"
BUILD="$PX_OUT/build/phoenix/build.tsv"
JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$BUILD")/bin/java"; JFR="${JAVA%java}jfr"
PHERF_JAR="$(awk -F '\t' '$1 == "pherf_jar" { print $2 }' "$BUILD")"
```
## Run it
Steps 1 through 5 trace the read example, which executes point lookups against `PX_HOWTO.WALK`
(using 20000 co-generated rows, a POISSON arrival rate of 100 ops/s over 90 s, and 8 workers; see
[Iterate on a scenario](iterate-on-a-scenario.md)). Within `$W`, `walk-b.sql` defines
`CREATE TABLE IF NOT EXISTS PX_HOWTO.WALK (K BIGINT NOT NULL PRIMARY KEY,
V VARCHAR) SALT_BUCKETS=6` (no `;`) and `walk-a.sql` adds `, UPDATE_CACHE_FREQUENCY=60000`.
1. **Check that the run is valid.** A broken cluster or undelivered load must be distinguished from
   a true latency miss:
   ```sh
   px-bundle verdicts "$RUN" 'pherf.health.*' cluster.restart cluster.resources
   ```
   ```text
   pherf.health.attainment	PASS	duration	lowest attainment 100.0% (scenario howtoWalk query set 1:
   9000 of 9000 completed, taken in 89991 ms of a 90000 ms window); minimum 90%
   pherf.health.saturation	PASS	duration	peak lag 18.204 ms (scenario howtoWalk query set 1), within
   1000 ms; queue peak 3 of 8, below its bound; in-flight peak 5 of 8; late 0, dropped 0
   pherf.health.client_pool	PASS	count	no task waited: tasks 1, peak demand 1 of 10 threads
   cluster.restart	PASS	count	0 instances changed with no planned action; restart.unplanned.max=0
   cluster.resources	PASS	none	peak memory 64.8% in regionserver/1; 0 full collections in the timed
   windows; engine CPU mean 27.3% of 10 processors in steady@pherf; gc.full.max=0
   cpu.saturation_pct.max=90
   ```
   Each row is emitted as a single line in actual output and is wrapped above for readability (with
   `tail_latency` and `read_skew` omitted).
   - Exit code 3 indicates an infrastructure anomaly (`cluster.restart ERROR`, a `manifest.json`
     `.anomaly` entry recording `oom` after an OOM kill, or a host monitor teardown) that
     invalidates timing measurements. Exit code 1 paired with a timing `FAIL` verdict indicates a
     genuine latency miss.
   - An attainment rate below 90% or a saturation `FAIL` verdict means the intended load was not
     delivered: `"the dispatcher was late"` indicates a client-bound run, while `"the workers were
     busy"` or `"could not keep up"` indicates that workers were waiting on the cluster (see
     [Find the throughput limit](find-the-throughput-limit.md) and
     [client-bound or cluster-bound](load-and-latency-concepts.md#client-bound-or-cluster-bound)).
   - A `cluster.resources PASS` verdict confirms that no resource shortfall occurred during the
     timed window; an `ADVISORY` verdict identifies the specific shortfall and marks the timing
     results as non-authoritative.
   - A planned restart (triggered via `--disrupt` or `px-cluster kill`/`restart`) preserves the
     `cluster.restart PASS` verdict and logs the event under `.disruptions[]` (see
     [faults and restarts](survive-faults-and-restarts.md)).
2. **Separate queueing from work.** The `query` metric key measures service time (the execution work
   itself) and `response` measures total response time, so the difference between response time and
   service time represents client queue wait (`p90_us` is omitted below; see
   [service time and response time](load-and-latency-concepts.md#service-time-and-response-time)):
   ```sh
   for r in "$BASE" "$RUN"; do
     echo "== ${r##*/}"
     px-bundle metrics "$r" 'op@*_howtoWalk_get' 'pherf.latency.p[59][09]_us'
   done
   ```
   ```text
   == 20261128T083702Z-p41a
   op@query_howtoWalk_get	pherf.latency.p50_us	1367	us
   op@query_howtoWalk_get	pherf.latency.p99_us	4591	us
   op@response_howtoWalk_get	pherf.latency.p50_us	1800	us
   op@response_howtoWalk_get	pherf.latency.p99_us	8351	us
   == 20261128T084410Z-q81c
   op@query_howtoWalk_get	pherf.latency.p50_us	1561	us
   op@query_howtoWalk_get	pherf.latency.p99_us	4751	us
   op@response_howtoWalk_get	pherf.latency.p50_us	1954	us
   op@response_howtoWalk_get	pherf.latency.p99_us	8303	us
   ```
   A p50 shift across both keys indicates additional work per request: in this example, service p50
   increased by 14% (from 1367 to 1561 us) and response p50 increased by 9%, while p99 remained
   flat. A shift isolated to p99 and higher percentiles points to an intermittent stall or a
   queueing burst. When response time rises substantially above a flat service time, requests are
   queueing on the client, so revisit the saturation row in step 1.
3. **Find when the time goes.** Pherf generates
   `drivers/pherf/results_HDR/LATENCY_run_intervals.hlog` only when
   `pherf.default.hdr.intervalMs` is configured (it is unset in the default `pherf.properties`; see
   [interval export](../../../../phoenix-pherf/LATENCY.md#interval-export)). An SLA gate typically
   enables this property, but if `$RUN` lacks the interval log, step 4 configures it so you can
   return to this step substituting `$B` for `$RUN`.
   ```sh
   "$JAVA" -cp "$PHERF_JAR" org.HdrHistogram.HistogramLogProcessor \
     -i "$RUN/drivers/pherf/results_HDR/LATENCY_run_intervals.hlog" \
     -tag 'response:howtoWalk:get|steady' -outputValueUnitRatio 1000 -csv -o "$OUT/resp" >/dev/null
   awk -F , 'NR == 2 { t0 = $0; sub(/^#\[StartTime: /, "", t0); t0 += 0 }
     NR > 3 { printf "%.0f %s %s %s\n", t0 + $1, $2, $4, $5 }' "$OUT/resp" |
     sort -k4 -rn | head -3 |
     while read -r t n p90 max; do
       echo "$(jq -rn --argjson t "$t" '$t | todate') count $n p90 $p90 max $max ms"
     done
   grep -E '2026-11-28T08:45:1.*(Pause|Slow sync|Blocking|too many store)' \
     "$RUN"/logs/gc/*.log "$RUN"/logs/instance/regionserver-*.log
   ```
   ```text
   2026-11-28T08:45:17Z count 500 p90 4.215 max 71.423 ms
   2026-11-28T08:45:42Z count 500 p90 4.087 max 12.511 ms
   2026-11-28T08:44:52Z count 500 p90 4.151 max 11.903 ms
   .../logs/gc/regionserver-1.log:[2026-11-28T08:45:15.218+0000][1043.442s][info][gc       ] GC(14)
     Pause Young (Normal) (G1 Evacuation Pause) 1152M->188M(1792M) 68.254ms
   ```
   The GC log entry is a single line in the log file, wrapped here for readability.
   Line 2 of `$OUT/resp` records StartTime in epoch seconds and each Timestamp marks the end of a
   5 s window, so the printed UTC timestamp shows when that window closed. Use the minute of the
   latency spike in the grep pattern: both GC and daemon logs record UTC timestamps (`injected_ms`
   for a disruption and `steady@pherf` in `stages.tsv` use epoch ms). In this output, a single
   interval has a 71 ms maximum at a normal request count and p90, which reflects an intermittent
   stall caused by a 68 ms young GC pause on `regionserver-1`. That pause explains the interval's
   maximum latency, not the overall p50 shift (which appears in every window's `Int_50%`). A drop
   in `Int_Count` paired with an elevated `Int_Max` signals a stall severe enough to block incoming
   arrivals.
4. **Rerun with the collectors on the right instances.** Because the `validation` class starts no
   collectors and `measurement` starts all six across every role, scope collection specifically to
   the RegionServers and client (when diagnosing an SLA miss without a baseline, run `B` alone and
   append the interval setting to the gate's properties file):
   ```sh
   echo pherf.default.hdr.intervalMs=5000 >"$W/diag.properties"
   diag() {
     px-run pherf --collect all --targets regionserver,client -- --read-skew \
       --scenario "$SCENARIO" --schema "$1" --properties "$W/diag.properties"
   }
   A="$(diag "$W/walk-a.sql")"; B="$(diag "$W/walk-b.sql")"
   ```
   ```text
   ... INFO  px-run: run 20261128T091502Z-a3k1 ends at SKIP (exit 0, ok)
   ... INFO  px-run: run 20261128T091836Z-b7m2 ends at SKIP (exit 0, ok)
   ```
   | Collector | What it gives | Where it lands |
   |---|---|---|
   |`profile`|async-profiler CPU and allocation sampling every 7919 us.|`profiles/<instance>.jfr`|
   |`jfr`|Java Flight Recorder (`profile` settings) for GC, locks, parks, I/O.|`jfr/<instance>.jfr`|
   |`hiccup`|Runs jHiccup in each target JVM and an idle tooling 0 control JVM.|`metrics/hiccup/`|
   |`host`|Tracks host load and free memory.|`metrics/host.tsv`|
   |`container`|Measures CPU, memory, network, and block I/O per instance.|`metrics/container/`|
   |`trace`|Reads RegionServer Phoenix and HBase counters before and after.|`traces/counters.tsv`|

   Regardless of whether collectors are active, every run archives each JVM's GC log under
   `logs/gc/` and daemon log under `logs/instance/` (see
   [the collectors](../bundle-format.md#the-collectors)). Verify the collector index:
   ```sh
   awk -F '\t' '$3 != "ok"' "$B/metrics/index.tsv"
   ```
   This command outputs only the `profile`, `jfr`, and `hiccup` `skip` rows for `client-0`
   (`no JVM or no such instance in client-0`): because the Pherf JVM launches during the run verb
   after collection has already started, only container-level sampling covers it. Any `fail` row in
   the index downgrades `collector.<name>` to ADVISORY rather than FAIL. Narrowing `--targets`
   leaves the remaining instances unsampled, causing `cluster.resources` to report SKIP and causing
   px-run to mark the run as sizing-contaminated, which sets its timing verdicts to ADVISORY. This
   behavior is expected during diagnosis, because authoritative proof comes from the final
   confirmation run (see Read the answer).
5. **Walk the elimination order.** Each stage eliminates an entire category of root causes before
   the next stage narrows the focus; stop at the first stage that accounts for both the magnitude
   of the shift and its percentile band.
   - **Stalls.** Decode the jHiccup logs (values are already recorded in ms, requiring no unit
     ratio, and you should compare p99 and p99.9 rather than the maximum):
     ```sh
     for h in regionserver-0 regionserver-1 regionserver-2 control; do
       "$JAVA" -cp "$PHERF_JAR" org.HdrHistogram.HistogramLogProcessor \
         -i "$B/metrics/hiccup/$h.hlog" -o "$OUT/hiccup-$h" >/dev/null
       awk -v h="$h" '$1 ~ /^[0-9]/ && $2 >= 0.99 && a == "" { a = $1 }
         $1 ~ /^[0-9]/ && $2 >= 0.999 && b == "" { b = $1 }
         END { printf "%s p99 %s ms p99.9 %s ms\n", h, a, b }' "$OUT/hiccup-$h.hgrm"
     done
     ```
     ```text
     regionserver-0 p99 0.64 ms p99.9 5.02 ms
     regionserver-1 p99 0.66 ms p99.9 5.21 ms
     regionserver-2 p99 0.62 ms p99.9 4.97 ms
     control p99 0.63 ms p99.9 4.96 ms
     ```
     A target JVM tail latency exceeding `control` points to an internal JVM stall (running
     `px-bundle verdicts "$B" cluster.gc` shows a maximum pause of 63.817 ms on `regionserver/1`
     against `gc.pause_ms.max=1000`); an elevated tail in `control` itself points to a host-level
     stall. Following an instance kill or restart, the replacement JVM writes to
     `<role>-<index>.<n>.hlog`, so decode each log file individually.
   - **Resource limits.** Inspect container CPU utilization (where `cpu_pct` is expressed as a
     percentage of a single core) alongside overall host load:
     ```sh
     px-bundle metrics "$B" 'container@*' container.cpu_pct.mean
     px-bundle metrics "$B" collector@host host.load_pct.max
     ```
     ```text
     container@client-0	container.cpu_pct.mean	41.27	%
     container@regionserver-0	container.cpu_pct.mean	7.91	%
     container@regionserver-1	container.cpu_pct.mean	14.22	%
     container@regionserver-2	container.cpu_pct.mean	7.64	%
     collector@host	host.load_pct.max	45	%
     ```
     Peak memory consumption reaches 826 MiB on `client-0` and 1.5 to 1.6 GiB out of 2560 MiB on
     the RegionServers. A
     [Client bound](load-and-latency-concepts.md#client-bound-or-cluster-bound) profile shows high
     utilization on `client-0` with moderate RegionServers, a cluster-bound profile shows high CPU
     or heavy GC on a RegionServer, and a host-bound profile shows moderate container utilization
     while `host.load_pct.max` approaches 100. None of these bottlenecks is present here, though
     `regionserver-1` consumes roughly twice the CPU of its peers, providing our first clue.
   - **Hotspot: which of the three RegionServers.** Check the distribution of user-table reads:
     ```sh
     px-bundle verdicts "$B" pherf.health.read_skew
     ```
     ```text
     pherf.health.read_skew	PASS	share	skew 1.03 (busiest / mean), maximum 1.5:
       http://regionserver-2:16045 has 3095 of 9004 reads on 3 servers
     ```
     The verdict row is a single line in actual output, wrapped here for readability.
     The `pherf.health.read_skew` verdict ([VERDICT.md](../../../../phoenix-pherf/VERDICT.md))
     requires `--read-skew`, at least two RegionServers, and a measurement window of at least 60 s.
     It evaluates only user tables (under the `share` class, which is never demoted, so a `FAIL`
     verdict such as skew 3.00 exits with code 1). Next, check the per-RegionServer counters, which
     also include system table traffic. These counters are in `traces/counters.tsv` (with columns
     `role index bean counter start stop delta`), which `px-bundle metrics` does not query:
     ```sh
     ops="$(px-bundle metrics "$B" steady@pherf pherf.operations | cut -f 3)"
     awk -F '\t' -v ops="$ops" 'NR > 1 && $7 != 0 && ($4 == "totalRequestCount" ||
       $3 == "PhoenixMetadata") { printf "%s-%s %s %s %.2f per op\n", $1, $2, $3, $4, $7 / ops }' \
       "$B/traces/counters.tsv"
     ```
     ```text
     regionserver-0 Server totalRequestCount 0.30 per op
     regionserver-1 Server totalRequestCount 1.20 per op
     regionserver-1 PhoenixMetadata metadataCacheHitCount 0.79 per op
     regionserver-2 Server totalRequestCount 0.30 per op
     ```
     While run A distributes requests evenly at 0.34 / 0.34 / 0.33 per operation, run B directs its
     additional requests to `regionserver-1`. Only the RegionServer hosting `SYSTEM.CATALOG`
     increments `PhoenixMetadata` counters because the metadata endpoint executes on that server.
     Region placement can change across cluster bring-ups, so always check it in each bundle.
   - **Profile.** Follow [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md) to
     inspect the on-CPU profile (flamegraphs and top frames), and compare the sample share of the
     suspect method on `regionserver-1`:
     ```sh
     for r in "$A" "$B"; do
       "$JFR" print --stack-depth 64 --events jdk.ExecutionSample "$r/profiles/regionserver-1.jfr" |
         awk -v r="${r##*/}" '/^jdk.ExecutionSample/ { n++; hit = 0 }
           /MetaDataEndpointImpl/ && !hit { m++; hit = 1 }
           END { printf "%s %d of %d samples (%.1f%%)\n", r, m, n, n ? 100 * m / n : 0 }'
     done
     ```
     ```text
     20261128T091502Z-a3k1 0 of 1712 samples (0.0%)
     20261128T091836Z-b7m2 31 of 1690 samples (1.8%)
     ```
     Always compare relative sample shares rather than raw sample counts. CPU profiles exclude
     off-CPU waiting; lock contention, WAL syncs, and RPC waits are recorded in
     `jfr/<instance>.jfr` (`jdk.JavaMonitorEnter` and `jdk.ThreadPark`). The profiler falls back to
     `ctimer` whenever the container cannot open perf events, which is always the case on
     Docker Desktop and on native Linux hosts unless both the host's `kernel.perf_event_paranoid`
     setting and the container's seccomp profile permit them (the harness modifies neither). The
     recording itself logs the active sampling engine:
     `"$JFR" print --events jdk.ActiveSetting FILE | grep -A1 -E 'name = "(engine|interval)"'`.
   - **Counters per operation.** Aggregated across all three RegionServers, `totalRequestCount` per
     operation rises from 1.01 in A to 1.80 in B, while `rpcScanRequestCount` drops from 1.01 to
     0.90. The 0.79 extra requests per lookup are therefore not scans; they match
     `metadataCacheHitCount` (0.79 per operation) on the catalog host. Running
     `tail -n +2 "$B/tables.tsv"` outputs `PX_HOWTO	WALK	0` (while A outputs `60000`), reflecting
     the table's `UPDATE_CACHE_FREQUENCY` value read from `SYSTEM.CATALOG` during the prepare phase.
     Counter deltas remain valid only if every RegionServer ran within a single JVM instance
     throughout the test, which an exit code of 0 guarantees.
6. **Follow the write path.** When diagnosing mutations and secondary indexes, complete steps 1
   through 5 first and then check four write-path signals. The psql driver runs `--prepare` scripts
   during the prepare phase and remaining scripts during the run phase, placing its UPSERT workload
   inside the active collector window. A Pherf data load runs during prepare, outside the collector
   window (requiring manual collection, as shown in Variants). The write example uses three files
   in `$W`: `orders-a.sql` creates a 6-bucket salted table `PX_HOWTO.ORDERS (ID BIGINT NOT NULL
   PRIMARY KEY, KIND VARCHAR, AMOUNT INTEGER)` with `UPDATE_CACHE_FREQUENCY=60000`; `orders-b.sql`
   adds covered index `CREATE INDEX IF NOT EXISTS ORDERS_KIND ON PX_HOWTO.ORDERS (KIND) INCLUDE
   (AMOUNT)`; `upsert.sql` executes 2000 single-row UPSERTs, each committed individually. Note that
   psql scripts terminate statements with `;`, unlike Pherf schema files. Run both configurations:
   ```sh
   wdiag() { px-run psql --collect all --targets regionserver,client \
     -- --prepare "$1" "$W/upsert.sql"; }
   WA="$(wdiag "$W/orders-a.sql")"; WB="$(wdiag "$W/orders-b.sql")"
   ```
   Next, inspect the write counters and RegionServer logs from the indexed run:
   ```sh
   awk -F '\t' 'NR > 1 && ($4 ~ /^(writeRequestCount|blockedRequestCount)$/ ||
     $4 ~ /^(FlushTime|CompactionTime|IndexPrepareTime|IndexRepairTime)_num_ops$/) {
     s[$3 " " $4] += $7 } END { for (k in s) print k, s[k] }' "$WB/traces/counters.tsv" | sort
   grep -c -E 'Slow sync cost|Blocking updates|too many store files|Over memstore limit' \
     "$WB"/logs/instance/regionserver-*.log
   ```
   ```text
   GlobalIndexChecker IndexRepairTime_num_ops 0
   PhoenixIndexer IndexPrepareTime_num_ops 2000
   Server CompactionTime_num_ops 0
   Server FlushTime_num_ops 0
   Server blockedRequestCount 0
   Server writeRequestCount 6000
   .../logs/instance/regionserver-0.log:0
   .../logs/instance/regionserver-1.log:0
   .../logs/instance/regionserver-2.log:0
   ```
   - **WAL sync:** Look for `Slow sync cost: N ms, current pipeline: [...]` entries in the
     RegionServer logs. Because HBase logs only sync operations that exceed
     `hbase.regionserver.wal.slowsync.ms` and the `trace` collector does not capture WAL metrics,
     faster syncs are not recorded in the bundle. Under the default topology, every sync waits on
     the three-DataNode pipeline listed in the log message, meaning a sluggish DataNode will appear
     repeatedly.
   - **Memstore blocking:** Check for `blockedRequestCount` values greater than 0, or log messages
     containing `Blocking updates` and `Over memstore limit` (indicating that writes stalled
     waiting for a flush; the global memstore limit is 0.35 of the RegionServer heap, or roughly
     627 MiB of the 1792 MiB small-tier heap).
   - **Flush and compaction stalls:** Watch for `FlushTime_num_ops` or `CompactionTime_num_ops`
     incrementing during the measurement window, or log entries reporting `too many store files`.
   - **Index write fan-out:** Look for a `writeRequestCount` per row exceeding 1 alongside elevated
     `PhoenixIndexer` operation counts; a non-zero `IndexRepairTime_num_ops` count indicates that
     reads encountered unverified index rows and triggered read repair.
## Read the answer
| What you found | What it means | What to do next |
|---|---|---|
| Exit 3, `cluster.restart ERROR`, `cluster.oom` kill | The failure comes from infrastructure instability rather than query latency. | Fix the cluster stability or sizing issue and rerun the test; see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run). |
| Attainment or saturation `FAIL`, or a client-bound split | The client load generator is the bottleneck. | Lower the offered request rate or follow [Find the throughput limit](find-the-throughput-limit.md) (which uses the fleet tier). |
| A p99-only shift, target hiccup above control, a GC pause at the spike | The latency spike is caused by a JVM stall. | Tune the heap size, GC settings, or allocation rate on the affected RegionServer, and check the allocation profile or try the larger heap on the large tier. |
| Hiccup in the control too | The pause is a host-level stall. | Quiet the host and rerun. |
| Read skew `FAIL` or one RegionServer carrying the extra requests | Traffic is concentrated on a single RegionServer hotspot. | Salt or pre-split the user table, or if the extra traffic targets `SYSTEM.CATALOG`, reduce metadata lookups by setting `UPDATE_CACHE_FREQUENCY` as shown in the read example. |
| A p50 shift with a frame share or counter per operation that moves with it | Each request is doing extra work. | Optimize that code path or adjust the corresponding configuration setting. |
| Write-path signals of step 6 | Write latency is bounded by WAL syncs, memstore pressure, compactions, or index fan-out. | For WAL sync delays, inspect the disk or host of the DataNode named in the slow-sync log entries; for memstore blocking, lower the write rate or use a larger RegionServer heap on the large tier; for flush or compaction stalls, configure fewer, larger flushes or tune compaction settings and verify with an A/B test; for index fan-out, batch commits, remove unnecessary covered columns, or drop unused indexes as shown in the write example. |

To **confirm the fix**, run replicates for both sides of the comparison following
[A/B test a change](ab-test-a-change.md) (using the measurement class, identical configuration
overlays, [replicates](measurement-protocol.md#replicates), and
[the authority rule](measurement-protocol.md#the-authority-rule)), and then rerun the gate from
[Design and validate an SLA](design-and-validate-an-sla.md) until it passes. Timing numbers from a
diagnostic rerun are never authoritative evidence. When verification is done, stop the cluster with
`px-cluster down`.
## Worked examples
### A read regression from metadata round trips
This example compares the default `UPDATE_CACHE_FREQUENCY` behavior against a setting of `60000`.
Step 2 shows extra per-request work, with service p50 rising by +14% and response p50 rising by +9%
while p99 stays flat. Step 5 rules out JVM or host stalls and resource limits, and confirms that
user-table reads are evenly balanced (skew 1.03), yet the extra requests land on `regionserver-1`,
which hosts the catalog: total server requests increase from 1.01 to 1.80 per lookup, with 0.79 of
those requests hitting metadata. `MetaDataEndpointImpl` also accounts for 1.8% of that server's CPU
samples (up from 0.0%). The root cause is that without an explicit cache frequency, the client
re-resolves the table definition in `SYSTEM.CATALOG` on nearly every statement, adding a network
round trip per lookup. Because a 1.8% server CPU share by itself cannot explain a 14% increase in
p50 latency, while the extra RPC round trip does, read CPU profiles together with request counters.
To fix the regression, set `UPDATE_CACHE_FREQUENCY=60000` on the table (or set the client-wide
default `phoenix.default.update.cache.frequency`) and verify the change with
[A/B test a change](ab-test-a-change.md).
### An indexed UPSERT that misses its p99
In this scenario, the target commit p99 latency is at most 15 ms. According to
`drivers/psql/statements.tsv` (which records `time_ms` at 1 ms resolution), adding the index raises
commit p50 from 5 ms (`WA`) to 8 ms (`WB`) and pushes p99 from 12 to 19 ms. Step 6 shows three
server write requests per row instead of one (the data table write plus the unverified and verified
index row updates), along with 2000 `IndexPrepareTime_num_ops` operations, and zero blocked
requests, flushes, compactions, slow WAL syncs, or read repairs. The root cause is index write
fan-out on every individual commit. To resolve the miss, try batching commits (because
`PhoenixIndexer` counters increment once per committed batch, amortizing the index RPC round trips
across rows), removing covered columns that queries do not read, or dropping an unused index, and
verify the change with [A/B test a change](ab-test-a-change.md).
## If it goes wrong
| Symptom | Cause | Action |
|---|---|---|
| `px-bundle: the bundle ... lies outside PX_OUT` (exit 2) | The target bundle is under a different `PX_OUT` directory tree. | Point `PX_OUT` to the directory tree containing that bundle. |
| No `LATENCY_run_intervals.hlog` | Periodic HdrHistogram interval export was disabled during the run. | Set `pherf.default.hdr.intervalMs` in the `--properties` file as shown in step 4. |
| `pherf.health.read_skew SKIP` | The run omitted `--read-skew`, ran for a window shorter than 60 s, or experienced a region move (`"a counter went back"`). | Address the underlying condition and rerun the workload. |
| A hiccup index row `skip` `"the JVM was replaced before its first interval"` | A process restart replaced the original JVM before the first sample completed. | Decode the replacement log files named `<role>-<index>.<n>.hlog`. |
| `trace cluster skip` `"client 0 has no px-trace-counters"` | The running container image was built without the counter reader utility. | Rebuild the container image by running `px-cluster build`. |
| Exit 3 with `breach.tsv` | The host monitor tore down the cluster because available host memory fell below `PX_MONITOR_HOST_FREE_MIB` (1024 MiB). | Close competing applications on the host and start the cluster again. |

For any other failure modes, see
[Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).
## Automate it
The `px-run` command [exits](harness-tools-and-bundles.md#exit-codes) with code 0 when verdicts are
`PASS`, `SKIP`, or `ADVISORY`, code 1 when a verdict is `FAIL`, code 3 on an infrastructure
anomaly, and code 4 on a timeout or when a busy host violates a run class that requires a quiet
host. An automated agent halts immediately on exit 3, treats an attainment or saturation `FAIL` as
undelivered load, treats any `cluster.resources` verdict other than `PASS` as non-authoritative
timing, and treats a `collector.*` `ADVISORY` verdict as missing diagnostic evidence before
proceeding through steps 2 to 6 (note that `px-bundle verdicts` exits with code 6 when no verdict
row matches the filter; see
[Let an agent validate its own change](agent-driven-performance-validation.md)).
## Variants
- **Collect by hand.**
  ```sh
  MAN="$(px-collect start --collect all --targets regionserver,client --duration 1800)"
  RUN1="$(px-run pherf --collect none -- --scenario "$SCENARIO" --schema "$W/walk-b.sql")"
  px-collect stop
  ```
  Use manual collection when a single collection session must span multiple runs, capture a Pherf
  data load (which executes during the prepare phase, outside px-run's automatic collector window),
  or profile a workload not driven by px-run. Passing `--collect none` prevents px-run from
  attaching a duplicate set of collectors on a measurement-class cluster. Collected artifacts are
  written under `$MAN` using the standard bundle layout so that all analysis commands above can
  read them directly; `px-collect stop` prints the collector index rows and finishes with a
  `result ok 0 DIR` summary row.
- **One code path on one RegionServer.** Applying `--config docker/env/override-micro.env` (which
  provisions 1 DataNode and 1 RegionServer with replication factor 1) isolates a single server for
  microbenchmarking a specific code path. Do not use it to support an SLA or stability claim, and
  always run both diagnosis and confirmation with the same configuration overlay.
