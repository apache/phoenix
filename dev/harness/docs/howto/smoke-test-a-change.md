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

# Smoke test a fix or feature

Before submitting a patch for review or after rebasing a branch, verify that your Phoenix change compiles cleanly, deploys across 3 DataNodes and 3 RegionServers, passes the functional suites, and returns accurate query results. For performance evaluation, see [A/B test a change](ab-test-a-change.md) or [Quantify the cost of a change](quantify-the-cost-of-a-change.md); to test resilience under load, see [Survive faults and restarts](survive-faults-and-restarts.md). In this workflow, only row and operation counts are authoritative; timing measurements are not, per [the authority rule](measurement-protocol.md#the-authority-rule). Command outputs that do not require a running cluster come from real runs, while live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology; 48 GiB host figures remain estimates until runs are executed on that hardware.

## What you need

- **Cluster:** Targets the default validation class, which starts 3 DataNodes and 3 RegionServers with HDFS replication set to 3 and YARN disabled. Because this class starts no telemetry collectors and enforces no quiet-host gate, all timing verdicts carry an `ADVISORY` status.
- **Host:** Requires a container engine configured with 24 GiB of memory. Every command that renders or brings up the cluster passes the host file `docker/env/host-24g.env`. Container memory limits use 15616 MiB of the 19905 MiB usable budget, leaving 4289 MiB to spare. Close background applications that use much memory, because the host monitor tears down the cluster if free host memory drops below 1024 MiB, exiting with code 3 and recording the event in `breach.tsv`.
- **Time:** Allow about 10 minutes for the initial build and 15 minutes for execution: cluster bring-up in under a minute, the smoke suite in about 2 minutes, and the functional suite in about 3.5 minutes.
- **Setup:** Complete the shared environment setup in [the hub](README.md) (including `PATH`, `PX_OUT`, JDK 17, Maven, and Docker), then run all commands from the root of the repository:

  ```sh
  HOWTO="$PX_OUT/howto/smoke-test-a-change"; mkdir -p "$HOWTO"
  ```

## Run it

1. **Build your tree.**

   ```sh
   px-cluster build
   grep -E '^(tree|phoenix_version|built_at)' "$PX_OUT/build/phoenix/build.tsv"
   ```

   ```text
   tree             .../phoenix
   phoenix_version  5.4.0-SNAPSHOT
   built_at         2026-11-27T09:01:38Z
   ```

   `px-cluster build` compiles the Phoenix JARs from the current working checkout and builds the cluster container image; passing `--tree DIR` builds from another checkout directory such as a Git worktree. Check that `tree` in the build manifest points to the checkout with your change and that `built_at` is newer than your latest edit. Because a running cluster keeps the container image it started with, run `px-cluster down` and repeat step 3 after every rebuild.
2. **Check that the cluster fits before you start it.**

   ```sh
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env --dry-run
   ```

   ```text
   ... INFO  compose.gen.sh: rendered 12 services for cluster default, class validation: 15616 MiB
     of container limits, 0 MiB of them on demand, into
     .../phoenix-harness/plan/20261129T082214Z-nv1t
   ...
   image  ok  the host holds every image that .../phoenix-harness/plan/20261129T082214Z-nv1t names
   ...
   memory:datanode      ok  3 x 1024 MiB = 3072 MiB
   memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
   ...
   memory_fit  ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to
     spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom
     4096 MiB (4.00 GiB)
   result  ok  0  default
   ```

   In actual output, the `compose.gen.sh` and `memory_fit` entries each appear on a single line and are wrapped here for readability. A dry run validates the configuration without making changes and returns the same exit code that `up` would produce; `result ok 0` means the cluster is ready to start. Because the available budget equals container engine memory minus 4096 MiB of reserved host headroom, fitting the default container limits requires an engine reporting at least 19712 MiB. Exit code 3 is the most common first-run failure, shown below on a 16 GiB engine:

   ```text
   memory_fit  fail  the limits 15616 MiB (15.25 GiB) exceed the budget by 3711 MiB (3.62 GiB); the
     budget 11905 MiB (11.63 GiB) is the engine 16001 MiB (15.63 GiB) less the headroom 4096 MiB
     (4.00 GiB)
   result  fail  3  default
   ... ERROR px-cluster: up ends (exit 3, anomaly)
   ```

   In actual output, the `memory_fit` entry is a single line and is wrapped here for display. To fit on a smaller engine, either allocate 24 GiB to the container engine or add `-e PX_CLIENT_MEM_MIB=1024 -e PX_CLIENT_HEAP_MIB=512` to both the dry run and `up`. The smaller client brings the total to 14592 MiB, so it fits on any engine with at least 18688 MiB. It keeps three DataNodes and three RegionServers, which the `recover` test of the functional suite needs. The bundle records these settings as sizing departures. A 16 GiB engine is too small even with this client. Use this smaller client only for functional smoke testing, because performance timings are comparable only across identical resource allocations. Exit code 6 means a required container image is missing; in that case, the `image` row ends with `run px-cluster build --class validation`, indicating you need to run step 1 first.
3. **Bring up the cluster.**

   ```sh
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env
   px-cluster config PX_DN_COUNT PX_RS_COUNT PX_HDFS_REPLICATION PX_YARN
   ```

   ```text
   role          index  ready  elapsed_ms
   ...
   datanode      0      ready  6398
   datanode      1      ready  6421
   datanode      2      ready  6437
   ...
   regionserver  0      ready  21187
   regionserver  1      ready  21233
   regionserver  2      ready  21260
   ...
   PX_DN_COUNT          3  class:validation
   PX_HDFS_REPLICATION  3  class:validation
   PX_RS_COUNT          3  class:validation
   PX_YARN              0  class:validation
   ```

   `up` runs the preflight checks again, starts the service containers, and waits until every daemon reports ready. The config output confirms three DataNodes, three RegionServers, an HDFS replication factor of 3, and no YARN services. Later harness commands read the active cluster class and any `--config` overrides from the saved cluster state, so you do not need to pass `--class` again. If bring-up fails, the harness tears down partial containers automatically; see [If it goes wrong](#if-it-goes-wrong) for troubleshooting.
4. **Run the shipped suites.**

   ```sh
   px-suite smoke | tee "$HOWTO/smoke.tsv"
   px-suite functional | tee "$HOWTO/functional.tsv"
   ```

   ```text
   1  sql  SKIP  0  69312  the verdicts of this test reach
     SKIP  .../phoenix-harness/runs/20261128T093021Z-b31c
   2  client  SKIP  0  45660  the verdicts of this test reach
     SKIP  .../phoenix-harness/runs/20261128T093131Z-c41d
   result  SKIP  0  .../phoenix-harness/sessions/20261128T093020Z-a71k
   1  schema  SKIP  0  46118  the verdicts of this test reach
     SKIP  .../phoenix-harness/runs/20261128T093221Z-e61g
   2  client  SKIP  0  44803  the verdicts of this test reach
     SKIP  .../phoenix-harness/runs/20261128T093307Z-f71h
   3  recover  SKIP  0  66947  the verdicts of this test reach
     SKIP  .../phoenix-harness/runs/20261128T093352Z-g81i
   4  pherf  ADVISORY  0  39512  the verdicts of this test reach
     ADVISORY  .../phoenix-harness/runs/20261128T093459Z-h91j
   result  ADVISORY  0  .../phoenix-harness/sessions/20261128T093220Z-d51f
   ```

   In actual output, each test row is a single line and is wrapped here for readability. The `smoke` suite creates, populates, indexes, and queries a table via the `psql` driver, then runs `SchemaTool` through the `java-main` driver to check the client classpath. The `functional` suite runs equivalent checks against a salted table with a covered index, kills RegionServer 0 during the `recover` test, and loads and queries a small Pherf workload. Together, these suites verify that all SQL statements succeed and that the cluster stays healthy (zero unplanned restarts, no `ERROR` or `FATAL` lines in any daemon log, and recovery within 120 s). Because the built-in suites do not assert on returned query values, step 5 checks result accuracy. The output columns show test position, test id, severity, exit code, elapsed ms, reason, and bundle path. `SKIP` is expected for `psql` and `java-main` tests because those drivers do not record per-operation latency metrics, and `ADVISORY` is normal for the Pherf test because its uncached initial query can exceed the tail-latency threshold; both exit with code 0. Suite execution stops at the first `FAIL` (exit 1) or `ERROR` (exit 3).

   The `schema` and `recover` tests need no custom test files and give a 2-minute stability check you can rerun after any rebuild, especially when changing region management, RPC paths, WAL processing, or crash recovery. The `REC` assignment extracts the bundle path from the `recover` row of the latest functional session in `functional.tsv`. Note that the reported `mttr` reflects validation-class sizing rather than an authoritative recovery benchmark; formal recovery testing is covered in [Survive faults and restarts](survive-faults-and-restarts.md).

   ```sh
   px-suite functional --only schema,recover | tee "$HOWTO/functional.tsv"
   REC="$(awk -F '\t' '$2 == "recover" { print $7 }' "$HOWTO/functional.tsv")"
   px-bundle verdicts "$REC" cluster.recovery
   ```

   ```text
   cluster.recovery  PASS  none  1 disruptions recovered; 1 kill regionserver/0: mttr 21.384 s;
     recovery.seconds.max=120
   ```

   In the actual output, the `cluster.recovery` entry is emitted as a single line and is wrapped here for display.
5. **Exercise your change.** Select the verification approach appropriate for your modification:

   (a) **Your SQL through the `psql` driver.**

   ```sh
   cat >"$HOWTO/query.sql" <<'EOF'
   EXPLAIN SELECT ID, QTY FROM PX_SMOKE.ITEMS WHERE NAME = 'gamma';
   SELECT ID, QTY FROM PX_SMOKE.ITEMS WHERE NAME = 'gamma';
   SELECT COUNT(*) FROM PX_SMOKE.ITEMS WHERE QTY > 20;
   EOF
   RUN="$(px-run psql -- --prepare dev/harness/suites/sql/smoke-schema.sql "$HOWTO/query.sql")"
   awk '/^-+ / { getline; print }' "$RUN/drivers/psql/out/run-1.out"
   ```

   ```text
   ... INFO  px-run: run 20261128T095102Z-m51p ends at SKIP (exit 0, ok)
   CLIENT 1-CHUNK PARALLEL 1-WAY ROUND ROBIN RANGE SCAN OVER PX_SMOKE.ITEMS_NAME ['gamma'] ...
                                          3                                       30
                                          4
   ```

   Files passed via `--prepare` run during the prepare phase, while the remaining SQL files run during the run phase and write their output to `drivers/psql/out/run-N.out`. The `awk` command prints the first result row after each column header separator: `smoke-schema.sql` gives `gamma` an ID of 3 and a QTY of 30, and four rows have QTY greater than 20. Substitute your own `;`-terminated DDL, seed data, and queries for these files. At the end of the run, the driver drops any tables created by your scripts, records row counts without saving result values, and exits with code 1 if any statement throws an exception.

   (b) **A plan assertion**, when your change affects query planning or index selection:

   ```sh
   grep -q 'RANGE SCAN OVER PX_SMOKE.ITEMS_NAME' "$RUN/drivers/psql/out/run-1.out" &&
     echo "index plan ok"
   ```

   ```text
   index plan ok
   ```

   Seeing `FULL SCAN OVER PX_SMOKE.ITEMS` means the planner bypassed the index, so `grep` exits with code 1 and prints nothing. Match only the scan type and target table name, because surrounding plan wording can change across Phoenix releases.

   (c) **A Pherf scenario**, when you need repeated query executions, synthetic data generation, or coverage for a new data type or document function. Run your custom scenario file (such as `$HOWTO/scenario.xml`) with `RUN="$(px-run pherf -- --scenario "$HOWTO/scenario.xml")"`, and set `expectedAggregateRowCount="N"` on every `COUNT(*)` query whose expected result is fixed by the dataset. Because a count mismatch records 0 rows for that execution while still exiting with code 0, inspect `px-bundle metrics "$RUN" 'op@query_*' 'pherf.rows_m*'` to confirm that both `pherf.rows_min` and `pherf.rows_max` equal `N` rather than relying on the exit status alone. See [Cover Phoenix types and multi-tenant workloads][types] for arrays, JSON, and BSON, and see [Variants](#prove-exact-counts-with-co-generation) to verify exact row counts across all operations.
6. **Tear down.**

   ```sh
   px-cluster down
   ```

   This stops the cluster containers, removes the saved cluster state, and exits cleanly with code 0 even if no cluster is running. If you plan to run [Variants](#prove-exact-counts-with-co-generation), run it before tearing down the cluster.

## Read the answer

Your change is ready for code review when four conditions hold: (1) `tree` points to your working checkout, (2) `up` exited with code 0, (3) both suites exited with code 0 (`SKIP` or `ADVISORY` verdicts, where `ADVISORY` is a non-binding timing note rather than a test failure or performance evidence), and (4) your custom checks in step 5 returned the expected result values and query plan. When validating with a Pherf scenario, also confirm that `pherf.rows_min` and `pherf.rows_max` match the expected counts for every operation, that the schedule reports `scheduled` equal to `completed` with both `dropped` and `aborted` at 0, and that a final `psql` `COUNT(*)` returns the exact number of rows expected to remain. Never cite latency or throughput figures from a validation-class run; use [A/B test a change](ab-test-a-change.md) or [Quantify the cost of a change](quantify-the-cost-of-a-change.md) for performance measurements. Row and operation count discrepancies are deterministic across all hosts:

| What you see | What it means | What to do |
|---|---|---|
| Point lookup returns 0 rows (`pherf.rows_min` 0) | Read missed a committed row: lost write, stale region location or wrong key encoding | Fix the correctness bug in the change |
| A range scan's `pherf.rows_min` is below the block size (50 here) | Key range lost committed rows, or a delete removed too many | Check scan bounds and delete path in the change |
| `COUNT(*)` differs while per-query rows are right | Stored table and read visibility disagree (e.g. a delete a later read missed) | Check mutation visibility in the change |
| Plan assertion fails | Planner no longer chooses the expected index or scan | Inspect `EXPLAIN` in `drivers/psql/out/run-1.out` |
| `psql.execution FAIL` or a `FAIL` test row | A statement threw an exception | Read the exception in `logs/run.log` |
| Only `ADVISORY` rows | Timing threshold breached on a shared host | Nothing to do |

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `up` exits 3 with `memory_fit fail` | Engine cannot hold the limits | Step 2: 24 GiB engine, or `-e PX_CLIENT_MEM_MIB=1024 -e PX_CLIENT_HEAP_MIB=512` on an engine of at least 18688 MiB |
| `up` exits 6 | No image | `px-cluster build` |
| `up` exits 2, "is up already" | A cluster is running | `px-cluster down` first |
| Run exits 3 and monitor wrote `breach.tsv` | Free host memory fell below 1024 MiB | Close memory-heavy applications and start again |
| Suite row says `FAIL` | A check or statement failed | `px-bundle verdicts "$RUN"` on column 7 of that row; read the `FAIL` rows and detail |
| Row says `ERROR`, exit 3, `cluster.restart` | Instance restarted with no planned action | Read `anomaly` in `manifest.json` and the bundle's `logs/instance/<role>-<index>.log` (on px-k3d also `px-cluster logs ROLE INDEX --previous`; Compose keeps no previous container) |
| Bring-up fails or times out | It tore itself down | Rerun `px-cluster up --class validation --config dev/harness/docker/env/host-24g.env --keep`, check `px-cluster status` and `px-cluster logs ROLE INDEX`, then `px-cluster down` |

See [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run) for more troubleshooting steps.

## Automate it

An automated script or validation agent branches on the harness [exit codes](harness-tools-and-bundles.md#exit-codes): 0 for `PASS`, `SKIP`, or `ADVISORY`; 1 for `FAIL`, `INCONCLUSIVE`, or a bundle validation failure; 2 for a command usage error; 3 for an environmental or cluster anomaly (such as a preflight memory failure, an unplanned daemon restart, or a host monitor breach), which should stop for investigation rather than retry; 4 for a timeout; and 6 for a missing container image, suite, or test definition. Automation parses the `px-suite` `result` summary row (severity, exit code, and session directory in columns 2 to 4), reads the run bundle path from column 7 of each test row, and, for Pherf workloads, checks `pherf.rows_min`, `pherf.rows_max`, and the schedule metrics; see [Let an agent validate its own change](agent-driven-performance-validation.md).

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env || exit
trap 'px-cluster down' EXIT
px-suite smoke >"$HOWTO/smoke.tsv" && px-suite functional >"$HOWTO/functional.tsv" || exit
RUN="$(px-run psql -- --prepare dev/harness/suites/sql/smoke-schema.sql "$HOWTO/query.sql")" || exit
grep -q 'RANGE SCAN OVER PX_SMOKE.ITEMS_NAME' "$RUN/drivers/psql/out/run-1.out"
```

This script returns the exit status of the final check, and the shell trap ensures cluster teardown on every exit path.

## Variants

### Prove exact counts with co-generation

This check is a stronger alternative to step 5 (c) and takes about 2 extra minutes. Under co-generation, every generated column value is computed deterministically from the row index and a fixed seed, so expected row and operation counts are known before the run starts. [Survive faults and restarts](survive-faults-and-restarts.md) runs this workload across a RegionServer kill, and [Let an agent validate its own change](agent-driven-performance-validation.md) uses it as an exact-count gate. Run this check against the cluster from step 3 before step 6. The reference scenario `relational_scenario.xml` loads 1000 rows in contiguous blocks of 50. Its companion profile, `relational_smoke_profile.xml` (in the same directory and staged automatically by the driver), schedules 100 arrivals at concurrency 1 with a 70/20/10 split across point lookups, range scans, and range deletes; because each delete removes the next sequential block, exactly 500 rows remain when the run finishes:

```sh
RUN="$(px-run pherf -- --scenario phoenix-pherf/config/reference/relational_scenario.xml)"
px-bundle metrics "$RUN" 'op@*' 'pherf.rows_m*'
px-bundle metrics "$RUN" 'schedule@*' pherf.schedule.scheduled pherf.schedule.completed \
  pherf.schedule.dropped pherf.schedule.aborted
echo 'SELECT COUNT(*) FROM PHERF.REF_RELATIONAL;' >"$HOWTO/count.sql"
RUN_COUNT="$(px-run psql -- "$HOWTO/count.sql")"
cat "$RUN_COUNT/drivers/psql/out/run-1.out"
```

```text
op@query_referenceRelational_lookup        pherf.rows_min            1    rows
op@query_referenceRelational_lookup        pherf.rows_max            1    rows
op@scan_referenceRelational_rangeScan      pherf.rows_min            50   rows
op@scan_referenceRelational_rangeScan      pherf.rows_max            50   rows
op@delete_referenceRelational_rangeDelete  pherf.rows_min            50   rows
op@delete_referenceRelational_rangeDelete  pherf.rows_max            50   rows
schedule@referenceRelational.1             pherf.schedule.scheduled  100  ops
schedule@referenceRelational.1             pherf.schedule.completed  100  ops
schedule@referenceRelational.1             pherf.schedule.dropped    0    ops
schedule@referenceRelational.1             pherf.schedule.aborted    0    ops
                                COUNT(1)
----------------------------------------
                                     500
Time: 0.021 sec(s)
```

Every point lookup must return 1 row, range scans and range deletes must touch 50 rows each, the schedule must report 100 scheduled and 100 completed operations with 0 dropped and 0 aborted, and the final `COUNT(*)` must return 500 (the initial 1000 rows minus 10 block deletes of 50 rows each); see [Read the answer](#read-the-answer) to interpret any mismatch. Running with more than one worker thread while deletes execute, enabling warmup, choosing the `DROP` lag policy, or allowing another writer to modify the table breaks these deterministic counts. To test a custom feature with this pattern, copy both the scenario and its profile into `$HOWTO` and update the table, DDL, and queries while keeping concurrency at 1 during deletes. The companion JSON and BSON reference scenarios in the same directory use the same co-generation model for document columns; see [Pherf README, "Reference scenarios"](../../../../phoenix-pherf/README.md#reference-scenarios) and [Co-generation](../../../../phoenix-pherf/docs/howto/04-co-generation.md). These 100 operations use only a small fraction of the ~1 million operations that the default 1536 MiB client container can hold in memory per run (about 1.5 KB of JVM heap per recorded operation), so keep any scaled-up custom workload within that ceiling.

[types]: ../../../../phoenix-pherf/docs/howto/05-types-and-multi-tenant.md
