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

# Quantify what a change costs and where the cost goes

When evaluating a new index, coprocessor execution path, document representation, or configuration
parameter, measure its operational cost before committing to the design. This guide shows how to
measure per-operation cost (writes and RPCs/row from `traces/counters.tsv`, client and RegionServer
CPU per row from container samples, and latency and throughput deltas from Pherf metrics) and check
whether the change shifts a system bottleneck. See [A/B test a change](ab-test-a-change.md) for a
formal regression test, [Find the throughput limit](find-the-throughput-limit.md) to find the
maximum sustainable rate, and [Root-cause a latency miss](root-cause-a-latency-miss.md) to diagnose
a latency target violation.

## What you need
- **Default 3/3 (main path):** Provisions 3 DataNodes and 3 RegionServers with HDFS replication 3
  on the small tier (leaving 2753 MiB spare on the 24 GiB engine), giving realistic RPC fan-out
  across three servers, a three-DataNode WAL pipeline, and regions spread across three servers.
- **Micro:** Pass
  `--config dev/harness/docker/env/override-micro.env --config dev/harness/docker/env/host-48g.env`
  to isolate a single code path or configuration setting on 1 DataNode and 1 RegionServer with a
  4352 MiB heap and 2241 MiB spare (never use this topology for stability, SLA, or scale claims). In
  this mode, the rendered `hbase-site.xml` sets both `hbase.regionserver.hlog.replication` and
  `hbase.regionserver.hlog.tolerable.lowreplication` to match the HDFS replication factor of 1, so
  the WAL writes to a single-DataNode pipeline and never rolls due to a missing replica.
- **Large tier:** Pass `--config dev/harness/docker/env/host-48g.env` to evaluate sustained
  ingestion and data bulk that exceed memstore capacity across three 4352 MiB RegionServers.
  Because preflight checks reject this tier with exit 3 on a 24 GiB host, run it on the
  [large host](harness-tools-and-bundles.md#running-on-the-large-host).
- Compare only experimental sides run on the same cluster shape with one sizing digest.
- Run under the validation class without YARN; in this class, operational counters are exact while
  timings carry an `ADVISORY` status. Making a decisive timing claim requires the protocol in
  step 8.
- Expect about 15 min for the main path and an estimated 20 min for sustained runs on the large
  host; 12,000 lookups per side stay well below the ~1 million operation capacity of the 1536 MiB
  client heap.
- Complete the shared environment setup in the [hub](README.md) and run every step within a single
  shell session, because later steps reuse `HOWTO`, `side`, `T`, `P`, and the shell helper
  functions.

Outputs that do not require a running cluster come from real runs; live cluster outputs are
synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology,
and the 48 GiB figures remain estimates until runs are executed on that host.

## Run it
1. **Select the topology and start the cluster.** Verify memory capacity with a dry run before
   bringing up the 3/3 cluster:
   ```sh
   px-cluster up --dry-run --class validation
   px-cluster up --class validation
   ```
   ```text
   ... INFO  compose.gen.sh: rendered 12 services for cluster default, class validation: 17152 MiB
     of container limits, 0 MiB of them on demand, into
     .../phoenix-harness/plan/20261129T082349Z-6h1p
   memory:regionserver	ok	3 x 2560 MiB = 7680 MiB
   memory:client	ok	1 x 2048 MiB = 2048 MiB
   memory_fit	ok	the limits 17152 MiB (16.75 GiB) fit the budget with 2753 MiB (2.69 GiB) to spare;
     the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB
     (4.00 GiB)
   result	ok	0	default
   ```
   In terminal output, the `rendered` log line and the `memory_fit` row each appear on a single
   line and are wrapped here for display. The `memory_fit` row reports the spare memory; an exit 3
   status means the container engine cannot fit the requested shape, so close competing applications
   or switch to the micro shape by adding the two `--config` options to both commands.

2. **Define the workload and schema.** Configure the scenario to load 1,000,000 rows, run a single
   count query, and run 60 s of open-loop point lookups at 200/s across 8 workers using
   [co-generation](../../../../phoenix-pherf/docs/howto/04-co-generation.md). Six salt buckets
   assign two data regions and two index regions to each RegionServer, so a point lookup reads one
   region while a full scan fans out across all buckets. `SPLIT ON` balances load only when its
   explicit split points match the key distribution that the workload reads. Setting
   `UPDATE_CACHE_FREQUENCY=60000` excludes per-statement metadata RPCs from the comparison. Put one
   statement per file without a trailing semicolon, and prefix file names with `a-`, `b-`, and `c-`
   so lexicographic order creates each index after its base table; Pherf runs its own validator
   during `prepare` on the live cluster.
   ```sh
   HOWTO="$PX_OUT/howto/cost"; mkdir -p "$HOWTO"
   cat >"$HOWTO/cost.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
   <datamodel name="howto_cost">
     <datamapping>
       <column><type>BIGINT</type><userDefined>true</userDefined>
         <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue>
         <maxValue>1000000000</maxValue><name>ID</name></column>
       <column><type>VARCHAR</type><dataSequence>RANDOM</dataSequence><length>8</length>
         <name>KIND</name></column>
       <column><type>INTEGER</type><dataSequence>RANDOM</dataSequence><minValue>1</minValue>
         <maxValue>1000000</maxValue><name>AMOUNT</name></column>
     </datamapping>
     <scenarios>
       <scenario tableName="PX_HOWTO.COST" rowCount="1000000" name="howtoCost">
         <coGeneration seed="10" blockSize="1000"/>
         <querySet concurrency="1" executionType="SERIAL" numberOfExecutions="1">
           <query id="count" statement="SELECT COUNT(*) FROM PX_HOWTO.COST"/>
         </querySet>
         <querySet concurrency="8" warmupExecutions="5">
           <openLoop arrival="POISSON" seed="10" lagPolicy="LATE">
             <stage durationMs="60000" rate="200"/>
           </openLoop>
           <query id="get" statement="SELECT KIND, AMOUNT FROM PX_HOWTO.COST WHERE ID = [ID]"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   cat >"$HOWTO/a-cost.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.COST (
     ID BIGINT NOT NULL PRIMARY KEY,
     KIND VARCHAR,
     AMOUNT INTEGER
   ) SALT_BUCKETS=6, UPDATE_CACHE_FREQUENCY=60000
   EOF
   echo 'CREATE INDEX IF NOT EXISTS COST_KIND ON PX_HOWTO.COST (KIND) INCLUDE (AMOUNT)' \
     >"$HOWTO/b-cost-index.sql"
   echo 'CREATE INDEX IF NOT EXISTS COST_AMOUNT ON PX_HOWTO.COST (AMOUNT)' \
     >"$HOWTO/c-cost-amount.sql"
   ```

3. **Measure baseline and candidate sides in a single loop.** In this sequence, `idx0` establishes
   the baseline, `aa` repeats the baseline to establish the run-to-run noise floor, and `idx1` adds
   the covered index, while passing `-writerThreadSize 4` (stored in `P` and applied on every side)
   fixes the writer thread pool so that client concurrency does not scale with the host processor
   count.
   ```sh
   : >"$HOWTO/runs.tsv"
   side() {  # NAME DRIVER-ARG...: one run inside a load-time collection; appends a row to runs.tsv
     local c run
     c="$(px-collect start --collect trace,container -e PX_COLLECT_INTERVAL_S=1)"
     run="$(px-run pherf --collect trace -- --scenario "$HOWTO/cost.xml" "${@:2}")"
     px-collect stop "$c" >/dev/null
     printf '%s\t%s\t%s\n' "$1" "$run" "$c" >>"$HOWTO/runs.tsv"
   }
   T=(--schema "$HOWTO/a-cost.sql"); P=(-- -writerThreadSize 4)
   side idx0 "${T[@]}" "${P[@]}"
   side aa "${T[@]}" "${P[@]}"
   side idx1 "${T[@]}" --schema "$HOWTO/b-cost-index.sql" "${P[@]}"
   ```
   **Load-time counters.** Because the `trace` collector started by `px-run --collect` spans only
   the run verb while Pherf loads in `prepare`, `side` brackets the full execution with `px-collect
   start` and `stop` to capture 1 s container samples and load-phase counters, while the run
   bundle's own counters cover the steady-state lookups.

4. **Compile the cost table and verify correctness first.** Convert each row recorded in `runs.tsv`
   into a consolidated summary row:
   ```sh
   m() { px-bundle metrics "$@" | cut -f 3; }
   cpu() {  # COLLECTION BUNDLE ROLE N: CPU microseconds of the ROLE containers per loaded row
     awk -F '\t' -v n="$4" 'FNR == NR { if ($3 == "setup@load") t[$2] = $1; next }
       FNR == 2 { p = 0 } FNR > 1 && $1 >= t["begin"] && $1 <= t["end"] {
         if (p) s += $4 / 100 * ($1 - p); p = $1 } END { printf "%.1f", s * 1000 / n }' \
       "$2/stages.tsv" "$1"/metrics/container/"$3"-*.tsv
   }
   per() {  # COLLECTION N: write requests and index hook calls per row, then index repairs
     awk -F '\t' -v n="$2" '$4 == "writeRequestCount" { w += $7 }
       $4 == "IndexPrepareTime_num_ops" { h += $7 } $4 == "IndexRepairTime_num_ops" { r += $7 }
       END { printf "%.3f\t%.3f\t%d", w / n, h / n, r }' "$1/traces/counters.tsv"
   }
   table() {  # the cost table: one row per side in runs.tsv
     local name run c n
     { printf 'side\tcounted\trows/s\tload_p99\tget_p50\tget_p99\twr/row\thook/row\trepair\t'
       printf 'cli_us\trs_us\tucf\n'
       while IFS=$'\t' read -r name run c; do
         n="$(m "$run" setup@load pherf.load.rows)"
         printf '%s\t' "$name" "$(m "$run" op@query_howtoCost_count pherf.rows)" \
           "$(m "$run" setup@load pherf.load.rows_per_s)" \
           "$(m "$run" 'op@load_*' pherf.latency.p99_us)" \
           $(m "$run" op@response_howtoCost_get pherf.latency.p50_us pherf.latency.p99_us) \
           "$(per "$c" "$n")" "$(cpu "$c" "$run" client "$n")" \
           "$(cpu "$c" "$run" regionserver "$n")"
         awk -F '\t' 'NR == 2 { print $3 }' "$run/tables.tsv"
       done <"$HOWTO/runs.tsv"; } | column -t
   }
   table
   ```
   ```text
   side  counted  rows/s     load_p99  get_p50  get_p99  wr/row  hook/row  repair  cli_us  rs_us
     ucf
   idx0  1000000  52310.640  158719    1846     8447     1.000   0.000     0       55.1    51.8
     60000
   aa    1000000  50987.213  163839    1871     8703     1.000   0.000     0       56.0    52.6
     60000
   idx1  1000000  30871.402  251903    1859     8575     3.000   0.060     0       57.3    126.9
     60000
   ```
   Each output row appears on a single line in the console and is wrapped here for readability. The
   table columns come from the collector outputs described in
   [bundle-format.md](../bundle-format.md#the-collectors): `counted` reports the query row count
   (`pherf.rows`); `rows/s` gives load throughput (`pherf.load.rows_per_s`); `load_p99` for
   1000-row batches and `get_p50`/`get_p99` for point lookups report
   [response](load-and-latency-concepts.md#service-time-and-response-time) times in microseconds
   (us); `wr/row` and `hook/row` sum `writeRequestCount` and `PhoenixIndexer`
   `IndexPrepareTime_num_ops` per loaded row across the three RegionServers; `repair` reports
   `GlobalIndexChecker` `IndexRepairTime_num_ops`; `cli_us`/`rs_us` give the CPU microseconds per
   loaded row during `setup@load` for client 0 and across all three RegionServers; and `ucf` records
   the `UPDATE_CACHE_FREQUENCY` value from `tables.tsv`.

   Verify that `counted` equals 1000000 on every side and `repair` equals 0. A short count means
   rows were lost, and a non-zero repair count means a query read unverified index rows. Either
   condition is a functional defect: fix it and discard the timing measurements.

   The A/A noise floor is 2.5% in `rows/s` and ~3% at p99. Adding the index in `idx1` lowers
   `rows/s` by 41% and adds 59% to `load_p99`, while point lookups stay within the noise floor
   because primary-key reads do not touch the secondary index.

5. **Attribute the cost to its source.** Adding `idx1` steps `wr/row` from 1 to 3 (the data row
   plus the unverified and verified index rows, so 1 + 2 writes per covered index on a fresh load;
   deterministic whole-number steps need no replicates) and raises `hook/row` to 0.060 (called once
   per ~17-row batch). At the same time, `rs_us` increases by a factor of 2.45 (from 51.8 to 126.9)
   while `cli_us` stays flat, showing that the extra work is in RegionServer index maintenance
   rather than the client (`us/row x rows/s / 10^6` = ~3.9 busy RegionServer cores, ~1.8 client).
   Check that `ucf` reads 60000 on every side, because any difference adds per-statement metadata
   RPCs and changes two variables at once. Any side whose `px-run` output logs `(exit 3, anomaly)`
   on stderr had an unplanned service restart, so its counter deltas are invalid.

6. **Scale along a single dimension.** Add a second index and run `table` to reprint all summary
   rows (only the header and the `idx2` row are shown below):
   ```sh
   side idx2 "${T[@]}" --schema "$HOWTO/b-cost-index.sql" --schema "$HOWTO/c-cost-amount.sql" \
     "${P[@]}"
   table
   ```
   ```text
   side  counted  rows/s     load_p99  get_p50  get_p99  wr/row  hook/row  repair  cli_us  rs_us
     ucf
   idx2  1000000  22144.871  342015    1880     8639     5.000   0.060     0       58.2    198.6
     60000
   ```
   Each row appears as a single line in the terminal output and is wrapped here for readability.
   Each additional index contributes 2 writes/row (stepping from 3 to 5), `hook/row` remains at
   0.060, `rows/s` drops by another 28%, and RegionServer CPU consumption per row grows by a similar
   increment per index, confirming that the maintenance cost scales roughly linearly with the index
   count. You can also sweep rows (`side rows3m "${T[@]}" -- -writerThreadSize 4 -rowCountOverride
   3000000`) or writers (`side w8 "${T[@]}" -- -writerThreadSize 8`); options after the second `--`
   are passed directly to Pherf ([driver-contract.md](../driver-contract.md#pherf)).

   **Burst or sustained.** A volume of 1,000,000 rows fits entirely within the global memstore
   (`RegionServer count x heap x 0.35`, which provides ~1.8 GiB on the small tier and ~4.5 GiB on
   the large tier), capturing burst ingestion. Sustained ingestion is governed by memstore flushes,
   compactions, and the blocking store-file limit, and therefore requires a dataset several times
   larger than memstore capacity. On the large host, start the cluster with
   `px-cluster up --class validation --config dev/harness/docker/env/host-48g.env`, create the
   workload files and define `side`, `T`, and `P` as shown in steps 2 and 3, and then run:
   ```sh
   side burst "${T[@]}" "${P[@]}"
   side sust "${T[@]}" -- -writerThreadSize 4 -rowCountOverride 50000000
   c="$(awk -F '\t' '$1 == "sust" { print $3 }' "$HOWTO/runs.tsv")"
   awk -F '\t' '$4 ~ /^(flushedCells|compactedCells|blockedRequest)Count$/ { s[$4] += $7 }
     END { for (k in s) print k, s[k] }' "$c/traces/counters.tsv" | sort
   ```
   ```text
   blockedRequestCount 0
   compactedCellsCount 118467302
   flushedCellsCount 150000000
   ```
   Running `table` on the large host shows an estimated -27% drop in sustained `rows/s` (44917
   versus 61842) along with `rs_us` rising from an estimated 44.1 to 61.3 us; the flushed and
   compacted cell counts confirm that the workload exited the burst regime, while a
   `blockedRequestCount` above 0 indicates that writes stalled waiting for flushes, showing that the
   memstore or the store-file limit bounds ingestion (see
   [Hold load for hours](hold-load-for-hours.md)).

7. **Identify the bottleneck if one exists.** Inspect the write distribution across the three
   RegionServers:
   ```sh
   c="$(awk -F '\t' '$1 == "idx1" { print $3 }' "$HOWTO/runs.tsv")"
   awk -F '\t' '$4 == "writeRequestCount" { print $1 "-" $2, $7 }' "$c/traces/counters.tsv"
   ```
   ```text
   regionserver-0 1000391
   regionserver-1 1000228
   regionserver-2 999406
   ```
   An even distribution across servers confirms there is no regional hotspot; a much higher count
   on one server points to row-key or split-point skew. Check which resource bounds the run:
   - If client 0 runs near its share of the host while the RegionServers stay moderately loaded,
     the workload is client bound.
   - If the RegionServers are heavily loaded (high `rs_us` x rows/s, heavy GC activity, or
     `blockedRequestCount` above 0), the workload is cluster bound.
   - If both client 0 and the RegionServers stay moderate while the host is saturated, the workload
     is host bound.

   See [client bound or cluster bound](load-and-latency-concepts.md#client-bound-or-cluster-bound)
   for the classification rule and its significance,
   [Find the throughput limit](find-the-throughput-limit.md) to find the rate where the bound takes
   effect, [Root-cause a latency miss](root-cause-a-latency-miss.md) for the elimination sequence
   on a latency miss, and [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md) to
   see which RegionServer code paths use the extra CPU.

8. **Report the results and tear down the cluster.** Report the full cost table (including the `aa`
   noise floor), the deltas (`wr/row`, `hook/row`, `cli_us`, `rs_us`, `rows/s`, and p99s), and the
   cluster shape and sizing digest. Counter deltas are exact, while a timing delta becomes a
   decisive performance claim only when validated with interleaved replicates in the `measurement`
   class on a quiet host ([A/B test a change](ab-test-a-change.md),
   [replicates](measurement-protocol.md#replicates), and
   [the authority rule](measurement-protocol.md#the-authority-rule)).
   ```sh
   px-cluster down
   ```

## Read the answer
- If `counted` falls short of the loaded row total or `repair` is above 0, you have found a
  correctness defect; fix it before evaluating any timing data.
- When an operational counter steps by a deterministic whole number per row or per operation (such
  as writes, RPCs, or hook calls), that step is the direct mechanism of the cost; compare it
  against what the design expects.
- When a timing or CPU delta stays inside the A/A noise floor, the change has no measurable cost
  at this cluster shape; report that result or run interleaved replicates
  ([A/B test a change](ab-test-a-change.md)).
- When the extra cost appears in `rs_us` while `cli_us` stays flat, the overhead is on the server
  side and you should profile the RegionServers
  ([Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md)); when it appears in
  `cli_us`, the overhead is in the client path.
- When `rows/s` drops as the RegionServers approach saturation, the change lowers the throughput
  ceiling; find the new knee with [Find the throughput limit](find-the-throughput-limit.md).

## If it goes wrong
| Symptom | Cause | Action |
|---|---|---|
| `counted` below the loaded rows | The data load or the index maintenance path lost rows during ingestion. | Inspect the run verdicts and service logs via [diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run), and fix the defect before evaluating timings. |
| `repair` above 0 | Read queries encountered unverified index rows because index writes failed or completed only partially. | Check `PostIndexUpdateFailureTime_num_ops` in `traces/counters.tsv` and treat the issue as a functional defect. |
| `px-run` exits 3 (unplanned restart) | A RegionServer JVM restarted unexpectedly during the run and reset its counters. | Rerun the affected side because its counter deltas are invalid. |
| A run exits 3 with `breach.tsv` | The host monitor observed free host memory below `PX_MONITOR_HOST_FREE_MIB` (1024 MiB), as the 3/3 shape leaves under 3 GiB of spare memory. | Close memory-heavy applications on the host, or use the micro shape when evaluating a single code path. |
| `cli_us` or `rs_us` reads 0.0 | No container resource samples fell within the `setup@load` stage window. | Retain `-e PX_COLLECT_INTERVAL_S=1` in `side` and use data loads of ~1,000,000 rows or more. |
| `ucf` differs between sides | The schema files applied to the compared sides differ in more than the targeted change. | Make the schema definitions identical across sides except for the specific change under evaluation. |

For additional failure modes, see
[diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it
Automated workflows should branch on the `px-run` exit code (0 to continue, 3 to discard the side,
and 1 on a `FAIL` verdict) as well as on `px-collect stop` exit 1 (which indicates that a collection
target failed and left the counter sums incomplete); see
[exit codes](harness-tools-and-bundles.md#exit-codes). Enforce deterministic gates directly on
`table` counters without replicates (requiring `counted` to equal the loaded rows, `repair` to equal
0, and `wr/row` to match the design expectation, such as 3.000 for one covered index), and gate
timing measurements via `px-bundle analyze` ([A/B test a change](ab-test-a-change.md) and
[Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Covered-index write cost
The primary walkthrough shows this case: adding one covered global index adds 2 writes per row,
reduces burst `rows/s` by 41%, and uses 2.45 times the RegionServer CPU per row on the 3/3 shape
while leaving point lookups unchanged.

### Metadata RPCs per query
A table using the default `UPDATE_CACHE_FREQUENCY` setting queries `SYSTEM.CATALOG` for its schema
metadata on every statement. You can measure that per-operation cost on the main-path cluster before
the teardown in step 8 by reading the run bundle's own trace counters, which cover only the lookup
phase:
```sh
sed 's/, UPDATE_CACHE_FREQUENCY=60000//' "$HOWTO/a-cost.sql" >"$HOWTO/a-cost-default.sql"
side ucf0 --schema "$HOWTO/a-cost-default.sql" "${P[@]}"
for name in idx0 ucf0; do
  run="$(awk -F '\t' -v n="$name" '$1 == n { print $2 }' "$HOWTO/runs.tsv")"
  ops="$(m "$run" steady@pherf pherf.operations)"
  awk -F '\t' -v n="$name" -v ops="$ops" '$4 == "totalRequestCount" { s += $7; r[$2] = $7 }
    END { printf "%s %.2f requests/op (rs-0 %.2f, rs-1 %.2f, rs-2 %.2f)\n", n, s / ops,
      r[0] / ops, r[1] / ops, r[2] / ops }' "$run/traces/counters.tsv"
done
```
```text
idx0 1.01 requests/op (rs-0 0.34, rs-1 0.34, rs-2 0.33)
ucf0 1.80 requests/op (rs-0 0.33, rs-1 1.13, rs-2 0.34)
```
Default metadata caching adds 0.79 requests per operation on the RegionServer hosting
`SYSTEM.CATALOG` (`rs-1`), concentrating extra load on a single server; running `table` now reports
`ucf` as 0 for `ucf0` and shows its `get_p50` latency rising by ~9% (from 1846 to 2011 us) while
`get_p99` stays inside the A/A noise floor, because per-request work shifts p50 first.

### Per-row document function cost
Evaluating `JSON_VALUE` or `BSON_VALUE` across every row exercises a single code path on one server,
making it suitable to run on the micro shape after the teardown in step 8:
```sh
px-cluster up --class validation --config dev/harness/docker/env/override-micro.env \
  --config dev/harness/docker/env/host-48g.env
cat >"$HOWTO/doc.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<datamodel name="howto_doc">
  <datamapping>
    <column><type>BIGINT</type><userDefined>true</userDefined>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue>
      <maxValue>1000000000</maxValue><name>ID</name></column>
    <column><type>JSON</type><userDefined>true</userDefined><dataSequence>RANDOM</dataSequence>
      <length>8</length><prefix>j</prefix><name>JDOC</name></column>
    <column><type>BSON</type><userDefined>true</userDefined><dataSequence>RANDOM</dataSequence>
      <length>8</length><name>BDOC</name></column>
  </datamapping>
  <scenarios>
    <scenario tableName="PX_HOWTO.DOC" rowCount="100000" name="howtoDoc">
      <querySet concurrency="1" executionType="SERIAL" numberOfExecutions="50"
                warmupExecutions="5">
        <query id="count" statement="SELECT COUNT(*) FROM PX_HOWTO.DOC"/>
        <query id="json" statement="SELECT COUNT(*) FROM PX_HOWTO.DOC
          WHERE JSON_VALUE(JDOC, '$.s') LIKE 'j%'"/>
        <query id="bson" statement="SELECT COUNT(*) FROM PX_HOWTO.DOC
          WHERE BSON_VALUE(BDOC, 's', 'VARCHAR') IS NOT NULL"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
printf '%s\n' 'CREATE TABLE IF NOT EXISTS PX_HOWTO.DOC (ID BIGINT NOT NULL PRIMARY KEY,' \
  '  JDOC JSON, BDOC BSON) UPDATE_CACHE_FREQUENCY=60000' >"$HOWTO/a-doc.sql"
RUN_DOC="$(px-run pherf -- --scenario "$HOWTO/doc.xml" --schema "$HOWTO/a-doc.sql")"
px-bundle metrics "$RUN_DOC" 'op@query_howtoDoc_*' pherf.rows_min pherf.latency.p50_us
```
```text
op@query_howtoDoc_bson	pherf.latency.p50_us	272383	us
op@query_howtoDoc_count	pherf.latency.p50_us	47103	us
op@query_howtoDoc_json	pherf.latency.p50_us	341503	us
op@query_howtoDoc_bson	pherf.rows_min	100000	rows
op@query_howtoDoc_count	pherf.rows_min	100000	rows
op@query_howtoDoc_json	pherf.rows_min	100000	rows
```
Confirm that `pherf.rows_min` equals 100000 across all three queries (every generated `s` value
starts with `j`, and every BSON document contains `s`). The marginal per-row cost
`(filter p50 - count p50) / rows` is ~2.9 us for `JSON_VALUE` and ~2.3 us for `BSON_VALUE`
(reflecting the cost of reading the document column plus evaluating the function, since `COUNT(*)`
reads only keys). Run the same scenario across both builds or both settings on the micro shape to
measure a change to the function implementation. Tear down the micro cluster when finished with
`px-cluster down`.
