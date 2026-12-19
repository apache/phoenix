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

# Check that a change survives faults and restarts under load

Production applications must keep meeting their latency objectives when a RegionServer crashes, during a rolling restart for an upgrade, and when a DataNode fails, without losing committed writes. Before shipping changes to region assignment, client retries, the WAL, index maintenance, or a coprocessor, compare cluster recovery time, end-to-end client wait time, and exact row counts between a fault-free baseline and each failure mode. See [Design an SLA and validate it at scale](design-and-validate-an-sla.md) to define the target service objective, [Hold load for hours](hold-load-for-hours.md) to sustain workloads over extended durations, and [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md) to diagnose any service objective miss found during fault testing.

## What you need

- **Cluster:** Use the validation default topology of 3 DataNodes and 3 RegionServers with a replication factor of 3. Never use the one node shape (`-e PX_RS_COUNT=1` and the related settings), because a single server cannot relocate regions across nodes. Recovery verdicts and row counts are authoritative in this class, while a failing latency verdict reports as `ADVISORY` under the [authority rule](measurement-protocol.md#the-authority-rule).
- **Host:** Run on the small host (a 24 GiB container engine) with the host file `docker/env/host-24g.env`. The 15616 MiB container limits fit within the 19905 MiB memory budget with 4289 MiB to spare on Compose and 1985 MiB on px-k3d. Close applications that use much memory before starting, because when free host memory drops below 1024 MiB the host monitor tears down the cluster, aborts the run with exit code 3, and records `breach.tsv`.
- **Time, backend and setup:** Allow about 30 min for the full procedure (plus an optional 10 min wait in step 7). The reported timings come from Compose; on px-k3d (`k8s`) the recovery bound is 230 s instead of 120 s and a terminated DataNode restarts automatically (step 7). See [the hub](README.md) for setting `PATH` and `PX_OUT`, building container images, and managing cluster lifecycle.
- Outputs that do not require a running cluster are real; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and the 48 GiB figures remain estimates until measured on that host.

## Run it

Execute the steps sequentially within a single shell session; step 7 leaves the cluster in a degraded state, so it must run last.

1. **Bring up the cluster.** Receiving `memory_fit ok` confirms that the container limits fit the host memory budget, and `up` returns once all service instances report ready:

   ```sh
   HOWTO="$PX_OUT/howto/faults"; mkdir -p "$HOWTO"
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env
   ```

   ```text
   memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
   memory_fit           ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB)
     to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the
     headroom 4096 MiB (4.00 GiB)
   ```

   The `memory_fit` output row is a single line that has been wrapped here for readability.
2. **Run the shipped check first.** Before writing a custom workload, run the built-in `recover` test from the `functional` suite, which queries a salted and indexed schema through `psql` and injects a hard kill of RegionServer 0 when entering `steady@script`:

   ```sh
   px-suite functional --only schema,recover | tee "$HOWTO/functional.tsv"
   px-bundle verdicts "$(awk -F '\t' '$2 == "recover" { print $7 }' "$HOWTO/functional.tsv")" \
     cluster.recovery cluster.post_recovery | cut -f 1,2,4
   ```

   ```text
   2  recover  SKIP  0  81774  the verdicts of this test reach SKIP  .../runs/20261129T093205Z-7q1m
   result  SKIP  0  .../phoenix-harness/sessions/20261129T093110Z-c21d
   cluster.recovery  PASS  1 disruptions recovered; 1 kill regionserver/0: mttr 28.904 s;
     recovery.seconds.max=120
   cluster.post_recovery  PASS  0 faults after the recovery; px-bootstrap-probe in client/0 passed;
     post_recovery.faults.max=0
   ```

   Each of the two `cluster.*` rows is a single line that has been wrapped here for readability. Because `psql` tests do not emit per-operation latency metrics, the overall run verdict reaches `SKIP`; instead, `cluster.recovery PASS` (verifying that the killed server restarted, every instance is ready, and all online regions were restored within 120 s) together with `cluster.post_recovery PASS` determine the outcome, so stop and investigate if either reports FAIL.
3. **Write the workload and measure the baseline.** Deterministic [co-generation](../../../../phoenix-pherf/README.md#co-generation) computes every column value as a function of the row index and seed so that point lookups always target committed rows; using 6 salt buckets places 2 regions on each server (so a single server fault affects one-third of traffic), while the open-loop stage offers 40 lookups per second (seeded Poisson arrivals across 16 workers with the `LATE` lag policy) before running a final `COUNT(*)` query (omitting `;`):

   ```sh
   cat >"$HOWTO/fault.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.FAULT (
     K BIGINT NOT NULL PRIMARY KEY,
     V VARCHAR
   ) SALT_BUCKETS=6, UPDATE_CACHE_FREQUENCY=60000
   EOF
   cat >"$HOWTO/fault.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
   <datamodel name="howto_fault">
     <datamapping>
       <column>
         <type>BIGINT</type>
         <userDefined>true</userDefined>
         <dataSequence>SEQUENTIAL</dataSequence>
         <minValue>0</minValue>
         <maxValue>1000000000000</maxValue>
         <name>K</name>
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
       <scenario tableName="PX_HOWTO.FAULT" rowCount="60000" name="fault">
         <coGeneration seed="9" blockSize="1000"/>
         <querySet concurrency="16" warmupExecutions="2">
           <openLoop arrival="POISSON" seed="9" lagPolicy="LATE">
             <stage durationMs="120000" rate="40"/>
           </openLoop>
           <query id="get" statement="SELECT V FROM PX_HOWTO.FAULT WHERE K = [K]"/>
         </querySet>
         <querySet concurrency="1" executionType="SERIAL" numberOfExecutions="1"
                   executionDurationInMs="60000">
           <query id="count" statement="SELECT COUNT(*) FROM PX_HOWTO.FAULT"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   sed 's/rowCount="60000"/rowCount="2000000"/' "$HOWTO/fault.xml" >"$HOWTO/load.xml"
   read_run() {
     px-bundle metrics "$1" 'op@*_fault_get' pherf.latency.p99_us
     px-bundle verdicts "$1" pherf.health.attainment pherf.health.saturation | cut -f 1,2,4
     px-bundle metrics "$1" 'op@query_fault_*' pherf.rows_min
   }
   RUN_BASE="$(px-run pherf -- --scenario "$HOWTO/fault.xml" --schema "$HOWTO/fault.sql")"
   read_run "$RUN_BASE"
   ```

   ```text
   ... INFO  px-run: run 20261129T094015Z-p31g ends at SKIP (exit 0, ok)
   op@query_fault_get     pherf.latency.p99_us  6811   us
   op@response_fault_get  pherf.latency.p99_us  10342  us
   pherf.health.attainment  PASS  lowest attainment 100.0% (scenario fault query set 1: 4946 of 4946
     completed, taken in 119966 ms of a 120000 ms window); minimum 90%
   pherf.health.saturation  PASS  peak lag 9.871 ms (scenario fault query set 1), within 1000 ms;
     queue peak 4 of 16, below its bound; in-flight peak 4 of 16; late 0, dropped 0
   op@query_fault_get    pherf.rows_min  1      rows
   op@query_fault_count  pherf.rows_min  60000  rows
   ```

   Each of the `pherf.health` rows is a single line that has been wrapped here for readability. The derived `load.xml` file scales the table to 2 million rows for step 7 and the write-path Variant. The `read_run` function prints the service (`query`, 6.8 ms) and end-to-end client response (`response`, 10.3 ms) p99 latencies in microseconds along with the workload health checks, the minimum rows returned per lookup (1), and the total row count (60000); every run reloads the table from scratch because the `restore` phase drops the schema defined by `--schema`.
4. **Crash a RegionServer.**

   ```sh
   RUN_KILL="$(px-run pherf --disrupt '+30,kill,regionserver,0,hard' -- \
     --scenario "$HOWTO/fault.xml" --schema "$HOWTO/fault.sql")"
   jq -c '.disruptions[] | [.ordinal, .state, .recovery, .mttr_seconds]' "$RUN_KILL/manifest.json"
   steady="$(awk -F '\t' '$2 == "begin" && $3 == "steady@pherf" { print $1; exit }' \
     "$RUN_KILL/stages.tsv")"
   jq --argjson s "$steady" '.disruptions[] | .injected_ms >= $s' "$RUN_KILL/manifest.json"
   px-bundle verdicts "$RUN_KILL" cluster.recovery cluster.post_recovery | cut -f 1,2,4
   read_run "$RUN_KILL"
   ```

   ```text
   ... INFO  px-run: run 20261129T094422Z-d914 ends at ADVISORY (exit 0, ok)
   [1,"ok","ok",31.406]
   true
   cluster.recovery  PASS  1 disruptions recovered; 1 kill regionserver/0: mttr 31.406 s;
     recovery.seconds.max=120
   cluster.post_recovery  PASS  0 faults after the recovery; px-bootstrap-probe in client/0 passed;
     post_recovery.faults.max=0
   op@query_fault_get     pherf.latency.p99_us  9871     us
   op@response_fault_get  pherf.latency.p99_us  7913471  us
   pherf.health.attainment  PASS  lowest attainment 100.0% (scenario fault query set 1: 4946 of 4946
     completed, taken in 119971 ms of a 120000 ms window); minimum 90%
   pherf.health.saturation  ADVISORY  noisy host (pherf.verdict.noisyHost): FAIL reads as ADVISORY;
     peak lag 9204.117 ms (scenario fault query set 1), above 1000 ms; queue peak 16 of 16, at its
     bound; in-flight peak 16 of 16: the workers could not keep up; late 0, dropped 0
   op@query_fault_get    pherf.rows_min  1      rows
   op@query_fault_count  pherf.rows_min  60000  rows
   ```

   Each of the `cluster.*` and `pherf.health` rows is a single line that has been wrapped here for readability. Disruption specifications take the form `WHEN,ACTION,ROLE,INDEX[,ARGUMENT]` (where the trigger is either `+SECONDS` relative to the start of `run` or a phase anchor `phase:NAME` such as `phase:steady@pherf`), and faults for latency evaluation must be injected only after `steady@pherf` begins (verified by `true` above). The `mttr_seconds` timer runs from immediately before the kill until the server has come back through the drain-aware restart sequence, every cluster instance reports ready, and the online region count is restored (subsequent rebalancing is excluded from the timer), while any disruption `state` other than `ok` (`skip`, `fail`, or `missed`) invalidates the run. Evaluate `response` rather than `query` latency to account for [coordinated omission](load-and-latency-concepts.md#coordinated-omission): each worker thread times only its active call while new arrivals continue queuing behind all 16 workers stalled on the dead server's regions, and client wait time remains shorter than the full mttr because the two surviving servers take over those regions before the dead server finishes restarting. Exact row counts (1 and 60000) confirm that no committed row was lost (active writes are covered in step 7 and the second Variant).
5. **Roll a restart through the three RegionServers.** To simulate planned maintenance (such as a rolling upgrade or configuration push), `px-run` waits for each recovery to complete before triggering the next disruption entry, so extend the measurement window to 330 s:

   ```sh
   RUN_ROLL="$(px-run pherf --disrupt '+40,restart,regionserver,0' \
     --disrupt '+130,restart,regionserver,1' --disrupt '+220,restart,regionserver,2' -- \
     --scenario "$HOWTO/fault.xml" --schema "$HOWTO/fault.sql" -- -runDurationMs 330000)"
   read_run "$RUN_ROLL"
   ```

   ```text
   ... INFO  px-run: disruption 1: regionserver/0 recovered, mttr 80.217 s
   ... INFO  px-run: disruption 2: regionserver/1 recovered, mttr 78.904 s
   ... INFO  px-run: disruption 3: regionserver/2 recovered, mttr 81.533 s
   ... INFO  px-run: run 20261129T095210Z-di1q ends at SKIP (exit 0, ok)
   op@response_fault_get  pherf.latency.p99_us  12688  us
   pherf.health.saturation  PASS  peak lag 15.336 ms (scenario fault query set 1), within 1000 ms;
     queue peak 4 of 16, below its bound; in-flight peak 11 of 16; late 0, dropped 0
   ```

   The `pherf.health.saturation` row is a single line that has been wrapped here for readability. Each rolling restart records roughly 80 s of mttr (with drain and rebalance taking about 31 s each and readiness taking about 17 s across the `run-record.tsv` `phase` rows), yet response p99 latency stays close to the baseline (12.7 vs 10.3 ms) because each server's regions are relocated before its daemon stops, exposing clients only to brief region transitions rather than the outage seen in step 4; `pherf.rows_min` continues to report 1 and 60000 as in step 3. Passing `-runDurationMs` after the second `--` scales the open-loop stage to 330 s at 40 lookups per second during `run` only (Pherf rejects this option during the data load).
6. **Pause a RegionServer.** To simulate a stop-the-world GC pause, `STOP` suspends the daemon JVM and `CONT` resumes it:

   ```sh
   RUN_PAUSE="$(px-run pherf --disrupt 'phase:steady@pherf,signal,regionserver,1,STOP' \
     --disrupt '+20,signal,regionserver,1,CONT' -- \
     --scenario "$HOWTO/fault.xml" --schema "$HOWTO/fault.sql")"
   ```

   ```text
   ... INFO  px-run: disruption 1: regionserver/1 is paused; its recovery waits for a CONT
   ... INFO  px-run: disruption 2: regionserver/1 recovered, mttr 0.934 s
   ... INFO  px-run: run 20261129T095902Z-6h1t ends at ADVISORY (exit 0, ok)
   ```

   The pause lasts about 19 s, from the start of `steady@pherf` until 20 s after the `run` verb starts. Recovery waits for the `CONT` signal, and the `STOP` disruption entry's `mttr_seconds` (about 20 s) spans both the pause and the post-resume recovery check (`px-run` sends `CONT` automatically if `run` finishes first). Keep injected pauses under 25 s (`tickTime=2000`, giving a 40 s maximum session timeout): a 50 s pause configured with `--disrupt '+15,signal,regionserver,1,STOP'` and `--disrupt '+65,signal,regionserver,1,CONT'` expires the ZooKeeper session so the server aborts when resumed (exit code 1 and `cluster.recovery FAIL`), after which `px-cluster restart regionserver 1` starts the terminated server.
7. **Lose a DataNode during writes.** With a replication factor of 3 across 3 DataNodes, every HDFS block lives on all three DataNodes. Because `--disrupt` supports kill actions only for a RegionServer, run `px-cluster kill datanode 2` (recorded as a planned action) during the load:

   ```sh
   px-run pherf -- --scenario "$HOWTO/load.xml" --schema "$HOWTO/fault.sql" >"$HOWTO/dn.path" &
   PXRUN=$!; load="$(printf '\tbegin\tsetup@load')"
   until grep -qs "$load" "$(cat "$HOWTO/dn.path")/stages.tsv"; do
     kill -0 "$PXRUN" 2>/dev/null || break; sleep 1
   done
   kill -0 "$PXRUN" 2>/dev/null && sleep 15 && px-cluster kill datanode 2
   wait "$PXRUN"; RUN_DN="$(cat "$HOWTO/dn.path")"
   read_run "$RUN_DN"
   px-bundle verdicts "$RUN_DN" cluster.restart cluster.log | cut -f 1,2,4
   ```

   ```text
   ... INFO  px-run: run 20261129T101236Z-k41d ends at SKIP (exit 0, ok)
   op@response_fault_get  pherf.latency.p99_us  13377    us
   op@query_fault_get     pherf.rows_min        1        rows
   op@query_fault_count   pherf.rows_min        2000000  rows
   cluster.restart  PASS  0 instances changed with no planned action; restart.unplanned.max=0
   cluster.log      PASS  0 ERROR or FATAL lines, 38 WARN lines in 11 logs; log.errors.max=0
     log.warnings.max=100; planned action, kept and not counted: datanode/2
   ```

   The `cluster.log` row is a single line that has been wrapped here for readability. `px-run` writes its bundle path immediately upon startup, the polling loop waits for `setup@load`, and the kill lands 15 s into the bulk load. Optionally, on Compose, inspect HDFS status roughly 10.5 minutes after the kill, once the NameNode (under its default heartbeat settings) marks the DataNode dead (prior to that timeout it still counts 3 live nodes):

   ```sh
   px-cluster exec namenode 0 -- hdfs dfsadmin -report |
     grep -E 'Under replicated|Missing blocks:|datanodes \('
   ```

   ```text
       Under replicated blocks: 71
       Missing blocks: 0
   Live datanodes (2):
   Dead datanodes (1):
   ```

   A total row count of 2000000 and a minimum lookup return of 1 confirm that all committed writes remained durable across the two surviving DataNodes. Because every RegionServer's active WAL pipeline originally included DataNode 2, each server rolls over to a new WAL on the two survivors and `cluster.log` ([the cluster checks](../bundle-format.md#the-cluster-checks)) tallies the resulting 38 `WARN` lines (since a manual command does not open an exempted recovery window), while `cluster.restart PASS` confirms that the recorded planned action accounted for the state change. `Missing blocks: 0` proves no data was lost, while `Under replicated blocks` stays above 0 on Compose because a three-DataNode cluster at replication factor 3 has no fourth node to hold a replacement replica (on px-k3d the kubelet restarts the terminated DataNode container automatically, so the degradation is brief and full replication is restored).
   - **Covered:** This scenario validates a manual DataNode termination under active write load (`px-cluster kill datanode N`, recorded as planned) while the benchmark run continues, as well as DataNode suspension and resumption via `--disrupt` (`signal,datanode,N,STOP` and `CONT`).
   - **Not covered:** This procedure does not cover restarting DataNode 2 (`px-cluster restart datanode 2` and a `--disrupt` DataNode kill both fail with exit code 2), automated mttr measurement or a DataNode recovery gate, HDFS re-replication onto spare nodes, or network and disk fault injection; on Compose the cluster remains degraded at two DataNodes until `px-cluster down` tears it down (which is why this step runs last).

```sh
px-cluster down
```

## Read the answer

Compare each fault run against the fault-free baseline; a change is ready to ship when every condition in the table holds.

| Question | It holds when | If it does not |
|---|---|---|
| Does the cluster recover? | Both `cluster.recovery PASS` (with every mttr below 120 s on Compose or 230 s on Kubernetes) and `cluster.post_recovery PASS` hold across steps 2, 4, 5, and 6. | An mttr approaching the upper bound indicates delayed daemon readiness or slow region reassignment; inspect the `phase` rows of `run-record.tsv` and the daemon logs under `logs/instance/`. |
| Was any committed row lost? | Every point-lookup `pherf.rows_min` metric equals 1 and the total count matches the exact expected value (60000, or 2000000 in step 7). | Any lower value indicates a lost or non-visible committed write, which is a correctness defect regardless of latency; row counts are authoritative across every run class. |
| What did the customer see during a crash? | The response p99 latency and peak lag of the kill run remain within your target service objective, and workload attainment reaches at least 90%. | A client stall exceeding what your service objective tolerates represents a recovery-time finding; follow [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md). |
| Does the objective hold during maintenance? | The rolling restart maintains response p99 latency and peak lag close to the baseline while the saturation check passes. | Regions failed to drain before daemon stop; inspect the drain phases and verify `PX_TIMEOUT_DRAIN`. |
| Is the run valid? | Every disruption records a `state` of `ok`, injection occurred after `steady@pherf` began, and the run did not terminate with exit code 3. | Repeat the run, because a `skip` or `missed` disruption entry never fired within the active measurement window. |

A single fault run gives only one mttr observation; to claim faster or slower recovery, compare three or more kill [replicates](measurement-protocol.md#replicates) per build on the same cluster shape. In the validation run class, a failing latency verdict is demoted to `ADVISORY`, while `cluster.recovery` (authority class `none`) is never demoted.

### Planned and unplanned changes

Harness fault actions (`--disrupt`, `px-cluster kill`, `signal`, `restart`, `scale`) are recorded as [planned actions](../backends.md#planned-actions); any unplanned state transition (such as a daemon crash or container OOM) aborts the run with exit code 3, skips the `restore` phase, and sets `anomaly` in [manifest.json](../bundle-format.md#manifestjson):

```text
... ERROR px-run: instance regionserver/1 went from running to exited with no planned action while
  the driver runs: the run aborts with 3
cluster.restart  ERROR  1 instances changed with no planned action: regionserver/1 (went from
  running to exited; restarts 2 to 2; reason killed, exit 137; oom no); no previous log of
  regionserver/1, exit 5; restart.unplanned.max=0
```

Each of the `ERROR` log line and the `cluster.restart` row is a single line that has been wrapped here for readability. An exit code of 3 paired with `cluster.restart ERROR` indicates an unexpected infrastructure anomaly (reporting `went from running to exited` when an instance stops, `restarted 0 to 1` for an in-place container restart, or `oom yes` for an out-of-memory kill); no supported harness front-door command triggers an unplanned change.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `px-run` exits 2 at once: "kills a datanode: only a RegionServer kill has a recovery path" | The `--disrupt` kill specification targets a service role other than `regionserver`. | Terminate the DataNode manually as demonstrated in step 7. |
| A disruption reads `skip` or `missed` | The disruption never triggered inside the active window (because its offset fell past the end of the run), its phase anchor closed before `px-run` observed it, or the backend could not execute the action (exit code 5). | Move the trigger offset inside the window or extend the run duration using `-runDurationMs`. |
| `cluster.recovery FAIL` after a pause; px-run logs "... as exited, so it cannot recover" | The JVM suspension outlived the ZooKeeper session timeout (exceeding 25 s). | Shorten the pause duration, and execute `px-cluster restart regionserver N` to bring the terminated server back online. |
| `cluster.recovery FAIL` with an mttr over the bound | Cluster recovery succeeded, but took longer than the allowed recovery bound rather than failing outright. | Inspect the `phase` timing rows in `run-record.tsv`; note that on Kubernetes the recovery bound is 230 s. |
| Exit 3 with `cluster.restart ERROR` | An instance underwent an unplanned state change caused by a crash, an OOM kill, or an external tool. | Inspect the instance log under `logs/instance/` and check the `oom` field; resolve the underlying failure rather than relaxing the threshold. |
| Exit 3 and the bundle holds `breach.tsv` | The host monitor saw free host memory drop below 1024 MiB and tore down the cluster. | Close memory-heavy applications on the host and repeat the run. |
| `cluster.log FAIL` after step 7 | Peers of the terminated DataNode logged more than 100 `WARN` lines or any `ERROR` lines, and a manual action does not open an exempted recovery window. | Review the logged messages to confirm they are expected results of the DataNode fault, and do not raise `log.warnings.max` for other runs. |

See [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run) for any other failure mode.

## Automate it

- `px-run` returns exit code 0 for `PASS`, `SKIP`, or `ADVISORY` verdicts, exit code 1 for `FAIL` or `INCONCLUSIVE` outcomes, exit code 2 for a refused specification or an unknown threshold key, and exit code 3 upon detecting an infrastructure anomaly (see [exit codes](harness-tools-and-bundles.md#exit-codes)).
- Because `cluster.recovery` is authoritative across every run class, automation should verify its verdict alongside confirming that every `.disruptions[]` entry reports `"ok","ok"`, that `injected_ms` is not earlier than the start of `steady@pherf`, and that both `pherf.rows_min` metrics match the expected counts.
- Tighten the recovery threshold for a single run by passing `-e PX_THRESHOLD_RECOVERY_SECONDS_MAX=60` before `--`, or configure suite-level disruptions via `disrupt:` or `px-suite SUITE -e PX_DISRUPT_SPEC=SPEC`, and always register `trap 'px-cluster down' EXIT` after `up` (see [Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Faults under fleet load

To test resilience under multi-client load, inject a RegionServer pause on [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier) after running `px-cluster down` (`px-pherf start` provisions its own cluster; build images once with `-e PX_PHERF=1`). On the small host, `docker/env/host-24g.env` sizes the controller and two 1536 MiB agents next to the cluster for 19712 MiB total, which leaves 193 MiB spare on Compose. The fleet does not fit on px-k3d with this host file. On [the large host](harness-tools-and-bundles.md#running-on-the-large-host), pass `--config dev/harness/docker/env/host-48g.env` in place of the small host file (38656 MiB total with an estimated 5249 MiB spare). The salted fleet schema defines four salt buckets so table regions span all three RegionServers:

```sh
px-pherf start --class validation --config dev/harness/docker/env/host-24g.env
SUITES="$PWD/dev/harness/suites"
SALTED=(--scenario "$SUITES/pherf/px_fleet_scenario.xml"
  --schema "$SUITES/pherf/px_fleet_salted_schema.sql"
  --rows 20000 --rate 300 --duration-ms 60000 --threads 12)
F1="$(px-run pherf-distributed \
  --disrupt '+15,signal,regionserver,0,STOP;+35,signal,regionserver,0,CONT' -- "${SALTED[@]}")"
px-bundle verdicts "$F1" pherf.health.saturation pherf.fleet.agents cluster.recovery |
  cut -f 1,2,4
px-cluster down
```

```text
pherf.health.saturation  ADVISORY  validation run: FAIL reads as ADVISORY; peak lag 19644.208 ms
  (step 0 slot 0 (agent pherf-agent-0) scenario px_fleet query set 1), above 1000 ms;
  queue peak 6 of 6, at its bound; in-flight peak 6 of 6: the workers could not keep up;
  late 0, dropped 0
pherf.fleet.agents  PASS  run COMPLETE with 2 slots done
cluster.recovery    PASS  2 disruptions recovered; 1 signal regionserver/0: mttr 20.402 s;
  2 signal regionserver/0: mttr 1.118 s; recovery.seconds.max=120
```

Each of the `saturation` and `cluster.recovery` rows is a single line that has been wrapped here for readability. Because the fleet saturation verdict evaluates the worst-performing slot across all agents, a peak lag (19.6 s) close to the pause duration confirms that every agent stalled (if peak lag is much lower, verify that the salted schema was used).

### Kill a RegionServer while writing

Execute this check before step 7 (or on a fresh validation cluster using the workload files created in step 3) to verify durability when a server fails while writes are actively in flight. Triggering the kill at `phase:setup@load` terminates the RegionServer during the bulk data load in `prepare`, intentionally departing from the rule of injecting faults only after `steady@pherf` begins (which exists to protect steady-state latency measurements): in this test only row counts matter, and because the open-loop read stage runs after recovery has completed, its latency numbers should not be used to evaluate the fault:

```sh
RUN_LK="$(px-run pherf --disrupt 'phase:setup@load,kill,regionserver,0,hard' -- \
  --scenario "$HOWTO/load.xml" --schema "$HOWTO/fault.sql")"
read_run "$RUN_LK"
```

```text
... INFO  px-run: disruption 1: kill regionserver/0 hard
... INFO  px-run: disruption 1: regionserver/0 recovered, mttr 33.871 s
op@query_fault_get    pherf.rows_min  1        rows
op@query_fault_count  pherf.rows_min  2000000  rows
```

An exact total count of 2000000 rows confirms that in-flight writes retried across WAL splitting and replay without losing any committed data.
