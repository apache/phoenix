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

# How to generate verifiable data with co-generation

Standard rule-based data generators pick random keys, so point reads rarely find an existing row, benchmarks mostly measure misses, and row counts vary from run to run. Co-generation derives every value deterministically from the row index, the column rule, and a seed. Reads then target the rows written by the load phase, every count is known before the run starts, and any mismatch indicates a real defect rather than noise. This guide shows how to write and read co-generated rows, run two processes on disjoint key ranges, scan and delete blocks, and create a key hotspot on purpose.

For operational workflows built on co-generation, see [Smoke test a change][sm], which uses exact counts as a smoke gate, and [Survive faults and restarts](../../../dev/harness/docs/howto/survive-faults-and-restarts.md), which checks the same counts across a RegionServer kill.

Command outputs that do not require a cluster come from direct runs. Live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until runs are completed on that host.

## Before you start

You need a Phoenix cluster with a reachable ZooKeeper quorum, JDK 17, and the `pherf` shell function from [How to run your first Pherf workload on a cluster](01-first-pherf-run.md); `jq` is not required. If you do not have a cluster available, see "On a harness cluster" below. The exercises populate `PHERF.HOWTO_COGEN` and `PHERF.HOWTO_CLUSTER` and take about 10 minutes.

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p04"; mkdir -p "$HOWTO/work" "$HOWTO/work-b" "$HOWTO/scenario"
. "$PX_OUT/howto/pherf-env.sh"
cd "$HOWTO/work"
ZK="zk1.example.invalid,zk2.example.invalid,zk3.example.invalid:2181"
rows() { grep -ho 'resultRowCount="[0-9]*"' RESULTS/RESULT_*_"$1".xml | sort | uniq -c; }
```

Set `ZK` to your ZooKeeper quorum. Process A runs in `$HOWTO/work` and process B runs in `$HOWTO/work-b`. The `rows LABEL` helper prints one line for each distinct `resultRowCount` in the XML result file, prefixed with how many times it appeared.

## Write and read your own rows

Scenario A loads 5000 rows in blocks of 100 and then reads each row once across four closed-loop reader threads.

```sh
cat >"$HOWTO/scenario/cogen_a.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<datamodel name="howto_cogen_a">
  <datamapping>
    <column><type>BIGINT</type><userDefined>true</userDefined><name>K1</name>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue><maxValue>999999999</maxValue>
    </column>
    <column><type>INTEGER</type><userDefined>true</userDefined><name>K2</name>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue><maxValue>999999999</maxValue>
    </column>
    <column><type>VARCHAR</type><userDefined>true</userDefined><name>V</name>
      <dataSequence>RANDOM</dataSequence><length>12</length><prefix>a</prefix></column>
  </datamapping>
  <scenarios>
    <scenario tableName="PHERF.HOWTO_COGEN" rowCount="5000" name="cogenA">
      <preScenarioDdls>
        <ddl tableName="PHERF.HOWTO_COGEN" statement="CREATE TABLE IF NOT EXISTS ? (
          K1 BIGINT NOT NULL, K2 INTEGER NOT NULL, V VARCHAR CONSTRAINT PK PRIMARY KEY (K1, K2))"/>
      </preScenarioDdls>
      <coGeneration seed="7" offset="0" blockSize="100"/>
      <!-- 4 threads x 1250 executions = 5000 reads: one pass over the 5000 rows. -->
      <querySet concurrency="4" numberOfExecutions="1250" executionDurationInMs="600000">
        <query id="get" statement="SELECT V FROM PHERF.HOWTO_COGEN WHERE K1 = [K1] AND K2 = [K2]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
```

| Attribute | Default | Effect |
|---|---|---|
| `seed` | `0` | Seeds column value computation and the reader walk |
| `offset` | `0` (at least 0) | Starting row index; global row index = `offset` + local index |
| `blockSize` | `1000` (at least 1) | Writer commit batch (replaces `pherf.default.dataloader.batchsize`), never crossing a multiple of `blockSize`; one `load` sample and one `SCAN` or `DELETE` unit |
| `clusterLimit` | absent (at least 1) | Maximum distinct leading-primary-key values per block; absent disables clustering |
| `watermark` | `COMMIT` | Block readable once it commits (`COMMIT`) or after all load writers finish (`LOAD`) |
| `walk` | `MULTIPLICATIVE` | Reader walk: hashed order visiting every committed row once per pass (`MULTIPLICATIVE`) or ascending index (`SEQUENTIAL`) |

Adding the `<coGeneration>` element is the only way to enable co-generation; there is no command-line option or configuration property for it. An unparsable attribute value aborts the run immediately with a `cogen.settings` diagnostic naming the scenario, attribute, and value. Value generation rules and `IndexedDataGenerator` are documented in [README, Co-generation](../../README.md#co-generation).

A reader produces the same keys as the writer only when it uses the same `seed`, `offset`, `rowCount`, `blockSize`, `clusterLimit`, and column rules. Because `K1` and `K2` both use `SEQUENTIAL` rules, each row index maps to a distinct primary key, and the leading `K1` column increases with the row index to support the range scans below. A query binds all of its placeholders from the same row, and thread i of C reads only row indexes congruent to i mod C, so 4 threads x 1250 executions read all 5000 distinct rows in one pass (with `warmupExecutions` omitted because warmup iterations also draw rows). Setting `executionDurationInMs="600000"` instead of the default 10000 ms gives every thread time to finish its quota; if a thread stops early on duration, the counts depend on cluster throughput and `pherf -analyze` demotes them to advisory.

```sh
pherf -z "$ZK" -l -q -disableSchemaApply -label a1 -scenarioFile "$HOWTO/scenario/cogen_a.xml"
rows a1
```

```text
5000 resultRowCount="1"
```

Every point lookup matched its target row, and the `load` latency metric recorded one sample per committed block (50 samples in this run). Any run with `-scenarioFile` executes offline validation first and exits with code 65 before opening a cluster connection if a rule fails; for standalone `-validate` usage, see [How to author a scenario and validate it offline](02-scenario-authoring-and-validation.md). Replicate runs should reproduce every operation count and row count identically, which `pherf -analyze` checks; see [How to read Pherf results, grade a run and compare replicates](06-results-verdict-and-analysis.md) and [ANALYSIS.md, Count parity](../../ANALYSIS.md#count-parity). Do not use the `DROP` lag policy in open-loop scenarios when comparing replicate counts, because dropped arrivals change execution counts; see [How to drive an open-loop workload with profiles and operation mixes](03-open-loop-profiles-and-mixes.md).

## Run several processes on disjoint keys

Scenario B copies scenario A with an offset of 5000, a new scenario name, and a different value prefix, covering global row indexes 5000 through 9999.

```sh
sed -e 's/howto_cogen_a/howto_cogen_b/' -e 's/name="cogenA"/name="cogenB"/' \
  -e 's/offset="0"/offset="5000"/' -e 's|<prefix>a</prefix>|<prefix>b</prefix>|' \
  "$HOWTO/scenario/cogen_a.xml" >"$HOWTO/scenario/cogen_b.xml"
pherf -z "$ZK" -q -disableSchemaApply -label a2 -scenarioFile "$HOWTO/scenario/cogen_a.xml" &
(cd ../work-b && pherf -z "$ZK" -l -q -disableSchemaApply -label b1 \
  -scenarioFile "$HOWTO/scenario/cogen_b.xml") &
wait %1; a=$?; wait %2; b=$?; echo "a=$a b=$b"
rows a2; (cd ../work-b && rows b1)
```

```text
...
a=0 b=0
5000 resultRowCount="1"
5000 resultRowCount="1"
```

In the output above, `...` omits the background job notices and log lines from both processes. Process A re-read its rows without loading: running `-q` without `-l` assumes a previous load already populated all `rowCount` rows. Pherf does not check the table first, and a missing row returns 0 rows without an error. At the same time, process B loaded and queried its own range; the two processes can also run on separate hosts against the same cluster. Keys stay disjoint as long as the offsets differ by at least the number of rows a process writes and the primary key includes a column that produces a distinct value per row index (`K2` here). Because `writeParams` writers append rows above the initial load range with no upper bound, leave enough offset headroom above each range or put the processes in separate tables. Two co-generated scenarios also need distinct scenario names (rule `cogen.watermark`). Keep in mind that `-validate` checks offset overlap (rule `cogen.offsets`) only among scenarios in the same invocation; it cannot see other processes, so you must space offsets manually.

Distributed Pherf automates multi-process key-space partitioning: putting `${pherf.slot.offset}` in `<coGeneration offset>` along with `rows` on the plan step gives slot i the row range `[o_i, o_i + n_i)`, so all slots together cover `[0, N)`. Use the same seed across all slots and keep slot tokens out of key columns so each primary key depends only on its global row index. When `clusterLimit` is set, the leading primary key is derived from the slot's local row index, so any step that reads rows loaded by an earlier step must use the same agent count and weights. Do not combine `writeParams` with a split workload; see [the first fleet run guide](../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md) and [Distributed Pherf README, Keyspace](../../../phoenix-pherf-distributed/README.md#keyspace).

## Scan and delete blocks

The range scenario below runs on process A's key space: five block scans, five block deletes, 100 point gets, and a table row count.

```sh
{ sed -e '/<!--/d' -e '/<querySet/,$d' "$HOWTO/scenario/cogen_a.xml"
  cat <<'EOF'
      <querySet numberOfExecutions="5" executionDurationInMs="600000">
        <query id="scan" kind="SCAN" statement="SELECT K2, V FROM PHERF.HOWTO_COGEN
          WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
        <query id="del" kind="DELETE" statement="DELETE FROM PHERF.HOWTO_COGEN
          WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
      </querySet>
      <querySet numberOfExecutions="100" executionDurationInMs="600000">
        <query id="get" statement="SELECT V FROM PHERF.HOWTO_COGEN WHERE K1 = [K1] AND K2 = [K2]"/>
      </querySet>
      <querySet numberOfExecutions="1" executionDurationInMs="600000">
        <query id="count" expectedAggregateRowCount="9500"
               statement="SELECT COUNT(*) FROM PHERF.HOWTO_COGEN"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
} >"$HOWTO/range_a.xml"
```

The `sed` command keeps scenario A's data mapping rules, table definition, and `coGeneration` settings while removing its XML comment and query set. Any query containing `COUNT(` records the returned aggregate as its `resultRowCount`, and `expectedAggregateRowCount="9500"` fails the execution if the first column does not equal 9500 (A's 5000 rows minus the 500 deleted here, plus B's 5000 rows). A failed execution logs `Exception while executing query iteration`, records `resultRowCount="0"`, and drops the latency sample so an incomplete load does not look like a fast run.

```sh
pherf -z "$ZK" -q -disableSchemaApply -label a3 -scenarioFile "$HOWTO/range_a.xml"
rows a3
```

```text
 100 resultRowCount="1"
  10 resultRowCount="100"
   1 resultRowCount="9500"
```

Because the query set runs in `SERIAL` order, all five scans finished before the five deletes began, and each operation covered one 100-row block (`10 resultRowCount="100"`). Each `SCAN` picks a committed block using its traversal walk, while each `DELETE` takes the next committed block in ascending index order across all deleter threads. The deleted rows form a contiguous prefix (indexes 0 to 499), the 100 point lookups drew only from indexes above that prefix, and the final count saw 9500 remaining rows. The range column, whose placeholder must appear twice in the SQL statement (lower bound first, then upper bound), has three requirements:

- It must be the leading primary-key column so the predicate bounds a contiguous key range.
- It must be the only rule-backed placeholder referenced in the statement.
- It must be monotonically non-decreasing with the row index, defined by a non-wrapping `SEQUENTIAL` `TINYINT`, `INTEGER`, `BIGINT`, `UNSIGNED_LONG`, `DATE`, or `TIMESTAMP` rule with no `nullChance` (`VARCHAR` is rejected).

Running a `DELETE` when no committed blocks remain fails the operation. Running `DELETE` at concurrency greater than 1 alongside active readers can also vary returned row counts across runs, so keep `DELETE` query sets at concurrency 1 when comparing replicate counts. Offline validation (`-validate`) rejects violations of the rules above under `cogen.range` (for example, `is not the leading primary key column`; see [README, SCAN and DELETE operations](../../README.md#scan-and-delete-operations)).

Now re-run the original point-read scenario on its own, first without loading data and then with `-l`:

```sh
pherf -z "$ZK" -q -disableSchemaApply -label a4 -scenarioFile "$HOWTO/scenario/cogen_a.xml"
rows a4
pherf -z "$ZK" -l -q -disableSchemaApply -label a5 -scenarioFile "$HOWTO/scenario/cogen_a.xml"
rows a5
```

```text
 500 resultRowCount="0"
4500 resultRowCount="1"
5000 resultRowCount="1"
```

Because a fresh JVM starts with no record of earlier deletes, run `a4` queried all 5000 row indexes: the 500 deleted keys returned 0 rows without error, and the other 4500 lookups hit. Run `a5` loaded data first, so all 5000 point reads hit again. Always pass `-l` after a workload that runs `DELETE`, since the load phase regenerates the exact same keys and values.

## Make a hotspot on purpose

```xml
<coGeneration seed="7" offset="0" blockSize="100" clusterLimit="1"/>
```

Applied to a separate table (`PHERF.HOWTO_CLUSTER`, otherwise identical to scenario A), a `blockSize` of B with a `clusterLimit` of L limits each block to at most L distinct leading keys (about B/L consecutive rows per leading key), while `K2` still comes from the row index to keep composite keys unique. Across the 5000 generated rows, `SELECT COUNT(DISTINCT K1) FROM PHERF.HOWTO_CLUSTER` returns 50 `K1` values, which can be checked with `expectedAggregateRowCount="50"`. Setting `clusterLimit` smaller than `blockSize` on a single-column primary key fails offline validation with `cogen.writer-blocks`, because rows in the same block would overwrite one another. Use `clusterLimit` to simulate a hot tenant or a single active date partition, concentrating many rows and commit batches onto a few leading key prefixes. To see which RegionServer takes the skewed load, check the read-skew verdict in [Root-cause a latency miss](../../../dev/harness/docs/howto/root-cause-a-latency-miss.md).

## On a harness cluster

Because a host JDBC client cannot connect directly to an isolated harness cluster, run the scenario through the harness `pherf` driver. First check host capacity with `px-cluster up --dry-run --class validation --config "$PHX_ROOT/dev/harness/docker/env/host-24g.env"`. Its `memory_fit` row shows that the default 3/3 topology leaves 4289 MiB of spare memory on the 24 GiB container engine.

```sh
export PATH="$PHX_ROOT/dev/harness/bin:$PATH"
px-cluster build
px-cluster up --class validation --config "$PHX_ROOT/dev/harness/docker/env/host-24g.env"
RUN="$(px-run pherf -- --scenario "$HOWTO/scenario/cogen_a.xml")"
px-bundle metrics "$RUN" 'op@*' pherf.operations 'pherf.rows_m*'
px-cluster down
```

```text
op@query_cogenA_get               pherf.operations  5000  ops
op@query_cogenA_get               pherf.rows_min    1     rows
op@query_cogenA_get               pherf.rows_max    1     rows
op@load_cogenA_PHERF.HOWTO_COGEN  pherf.operations  50    ops
```

Seeing `pherf.rows_min` = `pherf.rows_max` = `1` is the harness equivalent of the `rows` helper, and the load metric records 50 operations, one per block. [The Pherf driver](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver) runs the scenario inside `client` 0: the `prepare` phase loads the dataset (`-l`, automatically adding `-disableSchemaApply` when `--schema` is omitted so `preScenarioDdls` creates the table), and the `run` phase runs the query sets (`-q`). Because every `px-run` reloads data during preparation, a `DELETE` scenario does not need a separate reload step. Running two concurrent processes against one cluster belongs to the fleet tier. The driver drops only tables parsed from `--schema` files, so a table created by the scenario stays until `px-cluster down`. The 1536 MiB client heap holds roughly 1 million operations per run, well above the 5000 operations here.

When running against your own cluster, drop both tables when done (on a harness cluster, `px-cluster down` removes the cluster):

```sh
pherf -z "$ZK" -disableSchemaApply -drop 'PHERF\.(HOWTO_COGEN|HOWTO_CLUSTER)'
```

[sm]: ../../../dev/harness/docs/howto/smoke-test-a-change.md#prove-exact-counts-with-co-generation
