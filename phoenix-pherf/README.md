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

# Pherf

Pherf is a performance testing framework that exercises HBase workloads through Apache Phoenix.

## HOWTOs

Start with [How to run your first Pherf workload on a cluster](docs/howto/01-first-pherf-run.md) to
build Pherf and run a first workload, or browse the [Pherf HOWTO index](docs/howto/README.md) for
the full guide series. To run Pherf against a containerized harness cluster, see
[The Pherf driver](../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver). For
performance workflows such as smoke testing and A/B comparisons, see the
[Harness HOWTOs](../dev/harness/docs/howto/README.md).

## Build

From the repository root, build Pherf and its dependencies for the target cluster's HBase profile:

```sh
mvn -B -pl phoenix-pherf -am -Dhbase.profile=2.6 -DskipTests clean package
```

## Running

Pherf runs as a JDBC client against a live HBase cluster with the Phoenix server from this tree and
a reachable ZooKeeper quorum. Examples in this document use the `pherf` shell helper defined in
`pherf-env.sh` by
[How to run your first Pherf workload on a cluster](docs/howto/01-first-pherf-run.md) to launch
Pherf with its compiled classpath. To run from an IDE, invoke `org.apache.phoenix.pherf.Pherf` with
the same arguments. Against a harness cluster, run Pherf via `px-run pherf` (see
[The Pherf driver](../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver)). The
example below drops existing tables in the `PHERF` schema, loads the test dataset, and runs the
query workload from the user-defined scenario against a local cluster:

```sh
pherf -z localhost -drop all -l -q \
  -schemaFile "$PHX_ROOT/phoenix-pherf/config/datamodel/user_defined_schema.sql" \
  -scenarioFile "$PHX_ROOT/phoenix-pherf/config/scenario/user_defined_scenario.xml"
```

## Command-line options

Run `pherf -h` to print all supported options and their descriptions. The options are summarized
below:

| Option | Meaning |
|---|---|
| `-h`, `--help` | Print the command-line usage summary. |
| `-z`, `--zookeeper QUORUM` | ZooKeeper quorum for the target cluster; defaults to `localhost`. |
| `-l`, `--load` | Generate and load the dataset defined by the scenarios. |
| `-q`, `--query` | Run the scenario query sets and record metrics. |
| `-mt`, `--multi-tenant` | Run scenarios with a `loadProfile` as multi-tenant workloads (see Multi-tenant load profiles). |
| `-drop REGEX` | Drop tables in the `PHERF` schema matching REGEX; `all` expands to `.*` (`-drop all`). |
| `-scenarioFile FILE` | Scenario definition by file path or regex matched against `scenario/` classpath resources. |
| `-scenarioName NAME` | Under `-mt`, run only the scenario matching NAME; ignored in other modes. |
| `-schemaFile FILE` | Schema `.sql` file path or regex matched against `datamodel/` classpath resources. |
| `-disableSchemaApply` | Skip applying schema definitions; otherwise every run except `-validate` and `-analyze` applies `-schemaFile` (or all `datamodel/*.sql` resources). |
| `-disableRuntimeResult` | Disable incremental detail CSV writes during query execution; write once at the end. |
| `-listFiles` | List scenario and schema resources found on the classpath. |
| `-m`, `--monitor` | Enable the background runtime statistics monitor. |
| `-monitorFrequency MS` | Monitor sampling interval in ms, overriding `pherf.default.monitorFrequency`. |
| `-rowCountOverride N` | Override the scenario row count and load N rows instead. |
| `-hint HINT` | Inject the given SQL query hint (such as `SMALL`) into every query. |
| `-log_per_nrows N` | Log progress after every N rows loaded. |
| `-export` | Export query results to CSV files under `CSV_EXPORT`. |
| `-diff` | Diff query results against previously exported baseline results. |
| `-writerThreadSize N` | Number of writer threads, overriding `pherf.default.dataloader.threadpool`. |
| `-d`, `--debug` | Enable debug logging. |
| `-stats` | Update Phoenix table statistics immediately after `-l` data load. |
| `-label LABEL` | Append LABEL as a suffix to generated result file names. |
| `-compare LABELS` | Compare results across the specified labeled runs. |
| `-useAverageCompareType` | Compare runs using average query time instead of minimum query time. |
| `-t`, `--thin` | Connect through the Phoenix thin JDBC driver. |
| `-s`, `--server URL` | Phoenix Query Server URL. |
| `-b`, `--batchApi` | Use the JDBC batch API for writes. |
| `-connectionCache` | Reuse JDBC connections through a cache holding up to `pherf.default.threadpool` idle connections (see below). |
| `-runDurationMs MS`, `-threadCount N`, `-targetRate R` | Override duration, concurrency, and peak arrival rate across all query sets at launch; requires `-q` (see Launch overrides). |
| `-validate` | Validate scenarios offline and exit 0 on success or 65 if any rule fails (see Validation). |
| `-allowUnknownTags` | Allow scenario validation (pre-run gate and `-validate`) to pass unrecognized XML elements and attributes (see Validation). |
| `-analyze DIR [DIR]` | Run offline statistical analysis on a single replicate set, or compare a baseline set against a candidate set (see Offline analysis). |

The connection cache keys pooled connections by JDBC URL and connection properties (including
tenant), so query sets and DDL statements with matching connection parameters share connections.
Session state changed by SQL statements (such as `ALTER SESSION`) is not reset when a connection
returns to the cache and stays active for the lifetime of that connection.

## Adding Rules for Data Creation
See [test_scenario.xml](src/test/resources/scenario/test_scenario.xml) for syntax examples.

* Rules are defined as `<columns />` and are applied in the order they appear in file.
* Later rules for the same data type override earlier rules of that type. When
  `<userDefined>true</userDefined>` is set, the rule overrides an earlier rule only when both the
  data type and rule name match the target Phoenix column name.
* The column-level `<prefix>` tag prepends a constant string to generated CHAR and VARCHAR values.
* **Required field** Supported Phoenix types: VARCHAR, CHAR, DATE, DECIMAL, INTEGER
    * denoted by the `<type>` tag
* Setting `<userDefined>true</userDefined>` matches rules by both name and type.
    * When omitted, this flag defaults to false and rule matching uses only the data type. **Rules
      without the user-defined flag can still override prior definitions, applying globally across
      the data type rather than to a single column.**
* **Required field** Supported Data Sequences
    * RANDOM:       Random value which can be bound by other fields such as length.
    * SEQUENTIAL:   Monotonically increasing long prepended to random strings.
        * Only supported on VARCHAR and CHAR types
    * LIST:         Means pick values from predefined list of values
* **Required field** Length defines boundary for random values for CHAR and VARCHAR types.
    * denoted by the `<length>` tag
* Column-level minimum and maximum bounds constrain the range of generated numerical values. For
  DATES, these bounds define the temporal interval from which timestamps are drawn, using a
  granularity of one year at the column level and down to the Ms at the individual data value
  level.
    * denoted by the `<minValue>` tag
    * denoted by the `<maxValue>` tag
* The null-chance parameter specifies the probability of emitting a null value on a scale from
  \[0-100\], where larger values increase the likelihood of generating a null.
    * denoted by `<nullChance>`
* Name can either be any text or the actual column name in the Phoenix table.
    * denoted by the `<name>`
* A value list accompanies LIST data sequences, where each entry defines a DataValue carrying a
  specific candidate value for data generation.
    * Denoted by the `<valueList><datavalue><value/></datavalue></valueList>` tags
    * If the distribution attribute on the datavalue is set, values will be created according to
      the configured probability weight.
    * When distribution is used, values must add up to 100%.
    * When distribution weights are omitted, candidate values are selected uniformly at random from
      the list.

## Defining Scenario
A scenario configuration file is rooted at a `datamodel` element whose `scenarios` container holds
one or more scenario definitions, each of which may declare multiple query sets. Supply the file
via `-scenarioFile` either as an absolute filesystem path or as a regular expression matched
against the `scenario/` directory on the classpath. In the example below, a concurrency range of
1-4 executes each query in the first query set starting at a concurrency level of 1 and scaling up
to a maximum concurrency of 4, where each worker thread terminates upon reaching either 10
executions or 10 s, whichever threshold occurs first. By default, a query set runs its queries
serially; setting `executionType` to `PARALLEL` runs them concurrently. The optional
`warmupExecutions` attribute configures the number of unmeasured warmup iterations each thread
performs per query before timed execution begins. Warmup iterations are captured solely under the
"warmup" latency phase (see [LATENCY.md](LATENCY.md)) and omitted from the CSV and XML result
summaries; omitting this attribute or setting it to 0 disables the warmup phase. See
[user_defined_scenario.xml](config/scenario/user_defined_scenario.xml) for a complete working
scenario definition.

```

<datamodel name="example">
    <datamapping>
        <!-- The column rules: see Adding Rules for Data Creation. -->
    </datamapping>
    <scenarios>
        <scenario tableName="PHERF.TEST_TABLE" rowCount="1000" name="example">
            <!--Minimum of executionDurationInMs or numberOfExecutions. Which ever is reached first -->
            <querySet concurrency="1-4" executionType="PARALLEL" executionDurationInMs="10000" numberOfExecutions="10">
                <query id="q1" expectedAggregateRowCount="1000" statement="select count(*) from PHERF.TEST_TABLE"/>
                <query id="q2" tenantId="1234567890" ddl="create view if not exists
                myview(mypk varchar not null primary key, mycol varchar)" statement="upsert select ..."/>
            </querySet>
            <querySet concurrency="3" executionType="SERIAL" executionDurationInMs="20000" numberOfExecutions="100"
                      warmupExecutions="10">
                <query id="q3" statement="select count(*) from PHERF.TEST_TABLE"/>
                <query id="q4" statement="select count(*) from PHERF.TEST_TABLE WHERE TENANT_ID='00D000000000062'"/>
            </querySet>
        </scenario>
    </scenarios>
</datamodel>

```

### Open loop query sets
Configuring a query set with an `openLoop` element dispatches its queries according to a target
arrival rate schedule rather than running them in a closed loop. The scheduler enqueues each
operation at its intended dispatch timestamp, while a pool of `concurrency` worker threads pulls
operations from the queue for execution. The configured concurrency must be a single integer value
(rather than a range) and also defines the maximum capacity of the dispatch queue. Successive
arrivals cycle through the queries of the query set in their declared order. Whenever worker threads
cannot keep pace with the arrival rate, queued operations accumulate scheduling lag; the latency
report separately captures both the database service time (under key `query`) and the end-to-end
response time measured from the intended dispatch timestamp (under key `response`), preventing a
slow cluster from masking client-side queueing delay. Refer to [LATENCY.md](LATENCY.md) for full
details on latency keys and the `schedules` report entry generated for each open-loop query set.

```

<querySet concurrency="8" warmupExecutions="2">
    <openLoop arrival="POISSON" seed="7" maxLagMs="50" lagPolicy="DROP">
        <stage durationMs="10000" rate="100"/>
        <stage durationMs="10000" rate="100" endRate="400"/>
        <stage durationMs="10000" rate="400"/>
    </openLoop>
    <query id="q5" statement="select count(*) from PHERF.TEST_TABLE"/>
</querySet>

```

* `stage`: defines an interval using `durationMs` and an initial target `rate` (in operations per
  second at the beginning of the stage). Specifying `endRate` causes the arrival rate to interpolate
  linearly to `endRate` across the stage duration, whereas omitting it maintains a flat rate.
  Setting the rate to 0 introduces a pause. A single flat stage produces a constant arrival rate,
  multiple flat stages produce a stepped profile, and configuring `endRate` produces a linear ramp.
* `arrival`: selects the arrival distribution. `UNIFORM` (the default) spaces arrivals at equal
  intervals under a constant rate, while `POISSON` generates a Poisson arrival process over the
  configured rate curve and requires `seed` so that a given seed reproduces identical arrival
  timestamps across runs.
* `maxLagMs`: specifies the maximum tolerated scheduling lag, where omitting the attribute imposes
  no limit. `lagPolicy`: controls how overdue operations are handled; `LATE` (the default) executes
  an overdue operation and increments the late counter, whereas `DROP` skips execution, counts the
  operation as dropped, and requires `maxLagMs` to be configured.
* `warmupExecutions` causes each worker thread to execute the specified number of warmup runs of
  every query in the set before the open-loop schedule begins.
* `executionType`, `numberOfExecutions`, and `executionDurationInMs` have no effect on open-loop
  execution because the configured stages determine the overall schedule duration. Once the schedule
  window concludes, the remaining queue drains and all in-flight operations complete.
* Only standard performance runs honor `openLoop`, whereas `-diff` and `-export` invocations ignore
  it. Every executed operation contributes a single row recording its service time to the legacy CSV
  and XML result files.
* When running with `-connectionCache`, configure `pherf.default.threadpool` to be at least as large
  as the open-loop concurrency, since the connection cache retains at most that many idle
  connections.
* Because multiple worker threads draw dynamic placeholder values (`[COL]`) concurrently, the exact
  sequence of substituted values varies across runs.

### Co-generation
Configuring a scenario with a `coGeneration` element computes every column value as a deterministic
pure function of the row index, the column rule, and the seed. Writer threads claim disjoint blocks
of row indexes while readers sample only from committed index ranges, enabling queries to read keys
produced by writers running in another thread, JVM, or process without maintaining shared key state.
Scenarios that omit this element continue to use the standard rule-based generators unchanged; no
other configuration switch is required.

```

<scenario tableName="PHERF.COGEN" rowCount="100000" name="lookups">
    <coGeneration seed="7" offset="0" blockSize="1000" clusterLimit="4" watermark="COMMIT" walk="MULTIPLICATIVE"/>
    <querySet concurrency="4" executionType="SERIAL" numberOfExecutions="1000">
        <query id="get" statement="SELECT V FROM PHERF.COGEN WHERE K1 = [K1] AND K2 = [K2]"/>
    </querySet>
</scenario>

```

Every attribute on the element is optional. Supplying a value that fails to parse, such as
`walk="SEQUENTAIL"`, aborts the run with an error message identifying the scenario, the attribute,
and the invalid value:

* `seed` (default 0): specifies the seed governing both column value generation and the read
  traversal order.
* `offset` (default 0, minimum 0): defines the starting row index for the current process. The
  effective row index for any generated value equals this offset plus the process-local index,
  which begins at 0 in each process. Separate processes generate disjoint keys only when their
  offsets are separated by at least the total number of rows written per process (including rows
  written by `writeParams` writers) and the primary key includes a column that yields distinct
  values for every row index across the two ranges. A standard execution does not verify this
  requirement; `-validate` verifies that the offset ranges of co-generated scenarios targeting the
  same table within a single run are disjoint, but it cannot inspect other processes or prove that
  a subsequent key column produces unique values. For example, a SEQUENTIAL VARCHAR column wraps
  and repeats after 10 to the power of its unprefixed length (its length without the prefix).
* `blockSize` (default 1000, minimum 1): specifies the number of rows in a single writer block.
  Each block forms a single commit batch and never crosses an integer multiple of `blockSize`. The
  execution duration limit configured on `writeParams` is evaluated at block boundaries.
* `clusterLimit` (omitted for no clustering, otherwise at least 1): caps the maximum number of
  distinct values generated for the leading primary key column within each block. Pherf determines
  the leading column from the primary key metadata. Specifying a value below `blockSize` on a
  single-column primary key fails validation. In addition, the primary key must contain a
  subsequent column that produces a unique value for each row index (such as a SEQUENTIAL column);
  otherwise, generated rows will collide.
* `watermark`: controls when written rows become visible to readers. `COMMIT` (the default) exposes
  each block immediately after it is committed, whereas `LOAD` defers visibility until all writers
  in the data load phase have completed.
* `walk`: selects the order in which readers traverse committed rows. `MULTIPLICATIVE` (the
  default) visits committed rows in a hashed sequence using a stride coprime to the number of rows
  so that each pass reads every row once before reading any row again, whereas `SEQUENTIAL`
  traverses rows in ascending index order.

Column rules retain their standard semantics, subject to the following differences from the
traditional rule-based generators:

* SEQUENTIAL derives each value directly from the row index within the rule's sequence and is also
  supported for BIGINT and UNSIGNED_LONG columns. SEQUENTIAL DATE and TIMESTAMP rules begin at
  1970-01-01 00:00:00.000 and advance by one second per row.
* LIST selects entries according to their declared distribution weights, RANDOM honors the
  configured numeric bounds, length, and prefix of the rule, and `nullChance` preserves its
  configured null probability.
* `useCurrentDate` cannot be expressed as a pure function of the row index, so any column rule or
  list entry that enables it is rejected.
* A column rule may specify a custom generator class via `<generatorClass>`, referencing a class
  that implements `org.apache.phoenix.pherf.rules.RuleBasedDataGenerator` and provides a public
  single-argument constructor accepting a `Column`. Both the traditional and co-generation paths
  instantiate this class. Under co-generation, if the class also implements
  `org.apache.phoenix.pherf.rules.IndexedDataGenerator`, values are computed deterministically via
  `valueAt(index, seed)`; otherwise, the generator falls back to its standard value generation,
  whose results are not a pure function of the row index.

Read and write coordination behavior:

* A data load (`-l`) writes rows starting at index 0. An execution invoked without a data load
  (such as `-q` alone) reads across the `rowCount` rows that a data load of the same scenario would
  produce. Because this range is assumed rather than observed from live commits, the prior load
  must have run to completion with identical settings and `rowCount`; otherwise, point lookups
  return no matching rows without reporting an error. The `-validate` option checks read operations
  against this assumed start state (see Validation), though because it operates offline it cannot
  confirm that the prior load actually took place. Configuring `rowCount="0"` in such a run leaves
  no rows available to read, causing every read to fail. Concurrent writers configured via
  `writeParams` append new rows at indexes above that initial range.
* All placeholders within a single statement are resolved from the same row index, so a point query
  receives a complete, consistent primary key for one row. A statement draws a row index only when
  it contains at least one placeholder associated with a column rule.
* Under closed-loop execution, thread i at concurrency level C reads only from row indexes matching
  i mod C, so concurrent reader threads access disjoint sets of rows. Under open-loop execution,
  worker threads share a single traversal sequence across the query set: a complete pass still
  visits each row once, but the specific row bound to a given arrival depends on worker scheduling
  order.
* Report explain plan generation, `-diff`, and `-export` continue to use the rule-based generators.
  The load profile execution path (`-mt`) rejects scenarios configured with `coGeneration`.
* Each value substituted into a statement is rendered as a SQL literal matching the exact value
  bound by the writer. CHAR and VARCHAR values are enclosed in quotes, DATE and TIMESTAMP values
  are formatted as typed UTC literals with millisecond precision
  (`TIMESTAMP '2000-01-01 00:00:00.123'`), VARBINARY and VARBINARY_ENCODED values are formatted as
  hexadecimal literals (`X'0aff'`), and numeric values are emitted without quotes. DECIMAL values
  and array elements use a fixed decimal string representation that does not vary across JDK
  versions.
* Every scenario configured with `coGeneration` must have a unique scenario name across all data
  models included in the run.

### SCAN and DELETE operations
Configuring a query with `kind="SCAN"` reads the rows falling between two bounds, while configuring
`kind="DELETE"` removes the rows within those bounds. A query that omits this attribute or specifies
`kind="SELECT"` continues to execute as a point query. Supplying any other value aborts the run
before any query set starts, reporting the scenario, the query, and the invalid value in the error
message. The query statement must reference its range column placeholder twice: the first occurrence
specifies the lower bound and the second specifies the upper bound.

```

<querySet concurrency="1" executionType="SERIAL" numberOfExecutions="10">
    <query id="scan" kind="SCAN" statement="SELECT V FROM PHERF.T WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
    <query id="delete" kind="DELETE" statement="DELETE FROM PHERF.T WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
</querySet>

```

* Under standard rule-based generation, both occurrences of the range placeholder receive the same
  generated value from the rule, so a SCAN reads and a DELETE removes the rows matching a single
  leading key value. Every other placeholder in the statement appears once.
* With `coGeneration`, each statement draws a single block representing an aligned window of
  `blockSize` row indexes, or the remaining rows in the final window. The lower bound is set to the
  value of the block's first row and the upper bound to the value of its last row, ensuring that the
  bounds enclose the exact rows of the block, including when `clusterLimit` is active. The range
  column must be the sole placeholder backed by a rule: any additional rule-backed placeholder would
  introduce a filter whose value varies within the block, causing the statement to fail before
  drawing a block. Furthermore, the range column must be the leading primary key column so that the
  bounds define a key-range scan; specifying any other column fails the statement with an error
  message naming the scenario and both columns. The column rule must also generate values that
  increase monotonically with the row index: either a SEQUENTIAL TINYINT, INTEGER, BIGINT, or
  UNSIGNED_LONG rule that does not wrap across the written rows (the row count, or the highest index
  claimed by `writeParams` writers when greater, plus the offset, must not exceed
  `maxValue - minValue + 1`), or a SEQUENTIAL DATE or TIMESTAMP rule, with no `nullChance`. Any
  other rule, such as SEQUENTIAL VARCHAR whose lexical text order diverges from the row index order,
  causes the statement to fail before drawing a block.
* A SCAN selects a complete committed block along its own traversal walk across the blocks. A DELETE
  claims the next committed block in ascending index order; deleter threads share this sequence, and
  a block is eligible for deletion only after all of its rows are committed. If no committed block
  remains, the DELETE fails. Because deleted rows always form a prefix of the index space, point
  reads and scans draw only from rows above that prefix. A read that draws its target before
  a DELETE claims the corresponding block can execute concurrently with that DELETE, whereas any
  read that draws afterward never selects those rows. A failed DELETE leaves its rows in the table,
  and those rows are not read again during the run. Because a run containing DELETE operations
  removes rows from the underlying table, a subsequent run executed without a data load will find
  those rows missing; reload the data (`-l`) before the next run.
* A SCAN records its returned row count in the same manner as a standard query. A DELETE reports the
  number of rows it removes as the row count in the legacy reports and commits the transaction.
* The load profile execution path (`-mt`) runs SCAN and DELETE operations using rule-based
  generation, while query operations that omit the attribute continue to execute their statement as
  written.

### Workload profiles
A workload profile is a configuration file that defines the arrival rate curve and operation mix for
a query set, allowing a single rate curve and mix to be reused across multiple scenarios. Its root
element is `workloadProfile`, which contains a single `openLoop` element (configured identically to
a query set) and an optional `mix` element:

```

<workloadProfile>
    <openLoop>
        <stage durationMs="60000" rate="500"/>
    </openLoop>
    <mix>
        <operation kind="SELECT" weight="70"/>
        <operation kind="SCAN" weight="20"/>
        <operation kind="DELETE" weight="10"/>
    </mix>
</workloadProfile>

```

A query set references a workload profile using the `profile` attribute:

```

<querySet concurrency="4" profile="smoke_profile.xml">
    <query id="get" statement="SELECT V FROM PHERF.T WHERE K1 = [K1] AND K2 = [K2]"/>
    <query id="scan" kind="SCAN" statement="SELECT V FROM PHERF.T WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
    <query id="delete" kind="DELETE" statement="DELETE FROM PHERF.T WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
</querySet>

```

* The profile path may be specified relative to the scenario file or as an absolute path, and is
  opened in the same manner as the scenario file (from the filesystem, the classpath, or a JAR). The
  parser reads the profile anew for each query set that references it.
* The profile is the only source of the `openLoop` schedule and `mix` configuration for that
  query set. Specifying a profile on a query set that also declares its own `openLoop` or `mix`
  causes parsing to fail rather than merging the definitions. The scenario retains the queries and
  their kinds, `concurrency`, `warmupExecutions`, properties, DDL, `coGeneration`, and row
  definitions; a profile never specifies concurrency. A missing or unreadable profile file, an
  unexpected root element, a profile that omits `openLoop`, or a DTD declaration in the profile
  causes parsing to fail with an error message identifying the scenario, the query set, and the
  profile path.
* The launch overrides described below modify the rate curve after parsing completes, so they also
  transform curves loaded from a profile. Launch overrides take precedence over both the profile and
  the query set. Because a profile cannot be combined with an inline `openLoop` or `mix`, no
  precedence order exists between them.
* The XML result file records the `profile` attribute along with the effective `openLoop` and `mix`
  configurations that were executed.

The `mix` element defines the relative share of arrivals allocated to each query kind. A query set
may also declare an inline `mix` directly alongside its own `openLoop` element.

* `kind` must be `SELECT`, `SCAN`, or `DELETE`, with each kind appearing at most once. `weight` must
  be an integer of at least 1, and the sum of all weights must not exceed 10000.
* Every kind declared in the mix must match at least one query of that kind in the query set, and
  every query in the query set must belong to a kind present in the mix, since an unmatched query
  would never be executed.
* The configured weights are divided by their greatest common divisor to form a repeating cycle of W
  arrivals. Smooth weighted round-robin scheduling populates each cycle so that a kind with reduced
  weight w receives w arrivals distributed evenly across the cycle, while multiple queries of the
  same kind are dispatched in turn in their declared order, so the dispatch sequence is
  identical across runs and independent of worker thread scheduling.
* Each cycle is exact: after N arrivals, the operation count for a kind with reduced weight w is
  within 1 of N * w / W, and equals N * w / W exactly whenever W divides N. For example, a 70/20/10
  mix (W = 10) over 1000 arrivals dispatches 700, 200, and 100 operations.
* Warmup executions continue to run the queries in turn, just as when no mix is configured.
* Limitations: an operation mix requires an open-loop query set; closed-loop execution and the load
  profile execution path (`-mt`) do not support a mix. When DELETE operations run alongside readers
  at a concurrency greater than 1, a read can execute concurrently with a DELETE targeting its rows,
  so returned row counts may vary between runs whereas operation counts do not. Pherf validates the
  mix alongside `openLoop`, after the `-l` data load and before the first query set starts, while
  `-diff` and `-export` runs ignore it.

### Launch overrides
Three command-line options override the execution parameters of every query set at launch without
modifying the scenario file. These options require `-q` and affect only query set execution; the
data load phase (`-l`) and the load profile execution path (`-mt`) remain unchanged. Each option
value is validated at launch, and an invalid value aborts the run with an error message identifying
the option and the offending value. When `-runDurationMs` or `-targetRate` is specified, open-loop
validation runs at launch prior to scaling so that a malformed open-loop configuration fails before
any data load with its validation error message.

* `-runDurationMs <ms>` (1 to 9223372036854775): scales the stages of an open-loop query set so that
  their durations total the specified value while preserving the shape of the schedule. Each stage
  is assigned `floor(d * D / T)` ms and the final stage receives the remainder; any stage whose
  scaled duration falls below 1 ms is reported as an error. On a closed-loop query set, this option
  sets `executionDurationInMs`, while `numberOfExecutions` continues to stop a thread earlier if it
  is reached first.
* `-threadCount <n>` (1 to 999999999): sets the `concurrency` of every query set (including any
  configured concurrency range) to n. This value defines the thread count for closed-loop query sets
  (which remains bounded by `pherf.default.threadpool`) and both the worker pool size and dispatch
  queue capacity for open-loop query sets.
* `-targetRate <ops/s>` (above 0): multiplies every `rate` and `endRate` in an open-loop schedule by
  R / peak, where peak is the maximum rate across all stages, so that the curve retains its relative
  shape, its peak rate becomes R, and any pause stage remains at 0. If the run contains no open-loop
  query set, execution fails because the option would have no effect.

Launch overrides are applied after scenario parsing and profile resolution, taking precedence over
both. The XML result file and the `schedules` entry in the latency report record the effective
values that were executed.

### Multi-tenant load profiles
When invoked with `-mt`, Pherf executes every scenario containing a `loadProfile` definition as a
continuous stream of tenant-scoped operations. The guide [How to generate Phoenix types, documents
and tenant workloads](docs/howto/05-types-and-multi-tenant.md) demonstrates how to configure and
execute a multi-tenant workload, while [test_mt_workload_template.xml][mt-template] supplies a
complete reference configuration.

```

<scenario tableName="PHERF.MT_VIEW" name="light" generatorName="WEIGHTED">
    <loadProfile>
        <batchSize>10</batchSize>
        <numOperations>10000</numOperations>
        <tenantDistribution id="light" weight="100" numTenants="200"/>
        <opDistribution id="write" weight="40"/>
        <opDistribution id="page" weight="60"/>
    </loadProfile>
    ...
</scenario>

```

* Each `tenantDistribution` element defines a tenant cohort using a group `id`, a relative
  selection `weight`, and a tenant count `numTenants`. Pherf first chooses a tenant group according
  to its weight and then selects a specific tenant uniformly at random from that cohort. Tenant
  identifiers are constructed by prefixing `T`, appending the group identifier left-padded with `x`
  to 6 characters, and formatting an 8-digit zero-based tenant index; for example, the `light`
  group above produces identifiers ranging from `Txlight00000000` through `Txlight00000199`.
  Configuring `useGlobalConnection="true"` on a tenant group routes its operations over a shared
  global connection rather than a tenant-specific connection.
* Each `opDistribution` element assigns a selection weight to an operation. The operation identifier
  references an `upsert`, `query`, `idleTime`, or `udf` entry declared within the scenario. The
  `batchSize` element governs how many rows a single upsert operation writes, while `numOperations`
  specifies the total number of operations generated for the scenario.
* The scenario's `generatorName` attribute determines the sampling strategy across tenants and
  operations: `WEIGHTED`, `UNIFORM`, or `SEQUENTIAL`.
* Prior to executing the first operation for a given tenant, Pherf runs the scenario's
  `preScenarioDdls` statements once over that tenant's dedicated connection. If tenant
  initialization fails 3 consecutive times, the workload aborts with the error
  `Could not initialize tenant after 3 attempts`, reporting both the tenant identifier and the
  target view. Because these DDL statements run synchronously on the publisher thread that feeds
  the operation stream, initializing each newly encountered tenant temporarily pauses event
  publication for that scenario.
* Each scenario spawns `pherf.mt.handlers_per_scenario` worker handler threads (defaulting to 4),
  which consume and execute operations in an unthrottled closed loop.
* Every active scenario maintains an independent operation stream and executes concurrently with
  the others; supplying `-scenarioName` filters execution to only the matching scenario names.
* Latency histograms aggregate operation timings across all tenants within a scenario under the
  metric key `operation:<scenario>:<operation id>`, whereas legacy XML result files do not record
  `-mt` execution metrics.
* Each operation establishes its Phoenix JDBC connection passing only the tenant identifier.
  Scenario-level `phoenixProperties` provide the `pherf.mt.*` configuration keys, and Pherf merges
  these settings into a shared property map visible to subsequent scenarios in the same run;
  so every scenario in a run should declare consistent `pherf.mt.*` values.
* The `-mt` execution path rejects scenarios configured with `coGeneration`, does not support
  operation `mix` definitions, and ignores command-line launch overrides. Queries declaring
  `kind="SCAN"` or `kind="DELETE"` generate bind values using the traditional rule-based
  generators.

### Reference scenarios
The `config/reference` directory provides three co-generated reference scenarios, each paired with a
companion smoke profile in the same directory:

| Scenario | Table | Smoke profile | Arrivals | SELECT / SCAN / DELETE | Rows left |
|---|---|---|---|---|---|
| `relational_scenario.xml` | `PHERF.REF_RELATIONAL`: BIGINT and INTEGER keys, VARCHAR, INTEGER, DOUBLE ARRAY | 2000 ms at 50/s, mix 70/20/10 | 100 | 70 / 20 / 10 | 500 |
| `json_scenario.xml` | `PHERF.REF_JSON`: BIGINT and INTEGER keys, JSON document | 1000 ms at 20/s, then 1000 ms from 20/s to 60/s, mix 50/30/20 | 60 | 30 / 18 / 12 | 520 |
| `bson_scenario.xml` | `PHERF.REF_BSON`: BIGINT and INTEGER keys, BSON document | 1500 ms at 40/s, mix 60/20/20 | 60 | 36 / 12 / 12 | 700 |

Each scenario loads 1000 rows using `coGeneration` and executes a single open-loop query set at
concurrency 1 consisting of a point lookup on the full primary key (1 row), a range SCAN, and a
range DELETE on the leading key column K1 (spanning one block of 50, 40, or 25 rows). Because the
embedded scenario DDL creates the target table directly, no separate schema file is required. Invoke
the workload via the `pherf` shell function as follows:

```sh
pherf -z localhost -l -q -disableSchemaApply \
  -scenarioFile "$PHX_ROOT/phoenix-pherf/config/reference/relational_scenario.xml"
```

In the cluster distribution archive, the scenario path is
`config/reference/relational_scenario.xml`. Because DELETE operations remove rows from the table,
subsequent runs should include `-l` to reload the dataset. Workload intensity can be scaled up using
`-threadCount`, `-runDurationMs`, or `-targetRate`. Increasing the total number of arrivals
proportionally increases the number of delete operations, and because read operations fail if no
committed rows remain, the total row count must always exceed the number of deletes multiplied by
the block size, so `-rowCountOverride` must be increased by at least the arrival scaling
factor (the `-runDurationMs` factor multiplied by the `-targetRate` / peak factor). For example,
running `relational_scenario.xml` with `-runDurationMs 20000` produces 10 times as many arrivals and
requires `-rowCountOverride 10000` or greater.
These files are not packaged inside the JAR, and resource discovery does not scan
`config/reference`, so `-listFiles`, regex patterns passed to `-scenarioFile`, and default schema
application do not locate them.

### Validation
The `-validate` option validates the configured `-scenarioFile` files, their referenced workload
profiles, and the DDL statements of the run offline, and then exits immediately. It establishes no
database connection and performs no other execution phase: it does not drop tables, apply schemas,
load data, or execute queries.

```sh
pherf -validate -disableSchemaApply \
  -scenarioFile "$PHX_ROOT/phoenix-pherf/config/reference/relational_scenario.xml"
```

* Recognized options: `-scenarioFile` (required), `-label` (specifying the report name),
  `-schemaFile` (or the default schema files when omitted), `-disableSchemaApply` (disabling schema
  file loading), `-rowCountOverride`, `-allowUnknownTags`, and the launch overrides
  (`-runDurationMs`, `-threadCount`, and `-targetRate`, which require `-q`). All other execution
  options are ignored.
* Launch override evaluation: when launch overrides are supplied, the validation rules evaluate the
  files in two passes (first as written, matching the pre-run gate, and then after applying the
  overrides to reflect the effective runtime values). The report combines the findings from both
  passes, recording any duplicate finding produced by both (with the same rule, file, line, where,
  and message) only once, so any file that passes `-validate` will also pass the pre-run gate. A
  launch override that the runtime rejects is reported as a finding. When no launch overrides are
  specified, the validation report matches the pre-run gate report directly.
* Exit codes: returns 0 when all validation rules pass; returns 65 (EX_DATAERR) when any validation
  rule fails; returns 1, consistent with all other Pherf errors, for an invalid invocation or when
  no matching scenario or schema file is found.
* Output: emits one line per finding formatted as `<rule> <file>[:<line>] <where>: <message>`,
  followed by a summary line. It also writes the JSON report `VALIDATION_<label>.json` to the
  directory configured by `pherf.default.results.dir`, containing the top-level fields `format`
  ("pherf-validation"), `version` (1, incremented only for backward-incompatible schema changes
  that an older reader cannot parse), `label`, `files` (listing the scenario and profile files),
  `schemaFiles`, `errors`, and `findings`, where each finding entry contains `rule`, `file`, `line`
  (populated for structural rules only), `where`, and `message`.
* DDL resolution: table definitions are collected first from the schema files that the run would
  apply (discovered and read as single statements by the runtime schema reader) and then from the
  `preScenarioDdls` declared on the scenarios. Only CREATE TABLE statements define tables, and when
  a table is defined multiple times, the first definition takes precedence.

Any execution invoked with `-scenarioFile` (whether `-l`, `-q`, `-mt`, or `-diff`, using either the
thick or thin driver) runs the same validation first as a pre-run gate. The gate validates the
scenario files as written using the same validation rules along with the run's `-label`, schema
options, `-rowCountOverride`, and `-allowUnknownTags`, inspecting every scenario in the matched
files without filtering by `-scenarioName`. It runs before applying launch overrides, dropping
tables, applying schemas, or loading data, so no database connection is opened before the scenario
files pass validation. Launch overrides retain their own checks after the gate (exiting with status
1 on failure), so an open-loop query set must be valid as written in the file: a concurrency range
that resolves to a single integer only when overridden by `-threadCount` fails the gate. Runs
invoked without `-scenarioFile` bypass this gate.

* When all validation rules pass, execution proceeds as before. The gate writes nothing to stdout
  or to the results directory and logs a single INFO message. The execution phase reuses the data
  models already parsed by the gate rather than parsing the scenario files a second time.
* When any validation rule fails, the run terminates in the same manner as `-validate` (exiting
  with status 65), and no table drop, schema application, data load, or query execution takes place.
* The underlying XML parser remains unchanged and continues to ignore unrecognized elements and
  attributes when unmarshalling scenario files. Specifying `-allowUnknownTags` allows unrecognized
  element and attribute names to pass both the pre-run gate and `-validate` (for example, when
  evaluating a scenario authored for a newer version of Pherf). Each waived construct is logged at
  WARN level and omitted from the validation report, and the validator does not inspect the nested
  content of an unknown element. All other validation rules remain enforced, including `xml.parse`
  and `xml.value` (such as an invalid value assigned to a recognized attribute).
* The following error conditions abort execution before any table is dropped: a pattern matching no
  scenario file or no schema file (exit 1); a scenario file that fails XML parsing, such as one
  containing a DTD declaration (exit 65 under `xml.parse`, rather than exit 1); and an invalid
  launch override (exit 1).
* Pherf accepts the legacy `release` attribute on `<datamodel release="...">` produced by older
  Pherf releases and ignores its value (unused since PHOENIX-1920). Scenarios containing this
  attribute pass both the pre-run gate and `-validate` without requiring any flag, and execute as
  before.

All validation rules execute in a single pass, and each rule reports every configuration object
that violates it. Whenever a validation check corresponds to a check also enforced during a live
run, the validator produces the same diagnostic message as the runtime check. The rule identifiers
are stable and do not change:

- `xml.parse` (each file): fails when the XML document is malformed, declares a DTD, cannot be read,
  or has an unexpected root element.
- `xml.unknown-element` (each file): fails when an XML element is unrecognized by the Pherf schema
  model at its current location; nested content inside the unrecognized element is not traversed
  further.
- `xml.unknown-attribute` (each file): fails when an XML attribute is not defined by the Pherf
  schema model, though standard `xsi:` and `xml:` namespace attributes remain allowed.
- `xml.value` (each file): fails when a configured text or attribute value cannot be parsed as its
  target data type (an exact-match enumeration constant, a boolean, or a number), whereas the
  runtime parser silently treats an invalid enumeration value as absent, an invalid boolean as
  false, and an invalid element number as 0, raising an error only on an invalid numeric attribute.
  This rule also triggers when a required runtime attribute or element is missing (such as a
  scenario name, or the statement or table name on a `ddl` entry), in which case downstream rules
  are skipped for that object.
- `xml.profile` (each profile reference): fails when a referenced workload profile conflicts with an
  inline openLoop or mix declaration on the same query set, or when the profile document itself
  omits an openLoop definition.
- `query.kind` (each query): fails when a query's `kind` attribute is set to a value other than
  SELECT, SCAN, or DELETE.
- `queryset.warmup` (each query set): fails when a query set declares a negative `warmupExecutions`
  count.
- `openloop.rate` (each open loop): fails when the open-loop concurrency level, any stage
  configuration, the target arrival rates, the aggregate schedule duration, or the scheduling lag
  threshold is invalid.
- `openloop.seed` (each open loop): fails when an open-loop schedule selects a POISSON arrival
  distribution without specifying a seed.
- `openloop.mix` (each mix): fails when an operation mix violates any runtime mix constraint.
- `predicate.parse` (each statement): fails when a SQL statement cannot be parsed after column
  placeholder tokens are substituted.
- `predicate.casing` (each statement): fails when a placeholder token matches a column rule only
  under different character casing (which causes the runtime engine to leave the raw placeholder
  token unsubstituted in the SQL text), or when a double-quoted column identifier matches a DDL
  column definition only under different casing.
- `key.coverage` (co-generation): fails when a primary key column lacks a matching data generation
  rule; when a point lookup binds primary key columns on both sides of an intermediate key column
  that is not bound to its own placeholder (via `K = [K]`, `K IN ([K])`, or
  `(K1, K2) = ([K1], [K2])`), forcing a scan across all values of the omitted key column; or when a
  column of the scenario table is compared against the placeholder of a different column. Queries
  filtering on non-key columns, on a leading primary key prefix, or on another table remain valid
  because the statement decoder resolves every placeholder from the same sampled row.
- `cogen.settings` (co-generation): fails when any attribute on the `coGeneration` configuration
  element is invalid.
- `cogen.walk` (co-generation): fails when, at the assumed initial steady state, a point lookup,
  scan, or delete operation receives an empty partition share of rows or blocks, or when a
  multiplicative walk stride is not coprime to its window size. Although no user configuration sets
  the stride directly and the walk generator constructs coprime strides by design, the coprimality
  check acts as an internal invariant guarding against defects in the walk implementation.
- `cogen.writer-blocks` (co-generation): fails when `clusterLimit` is configured smaller than
  `blockSize` on a table with a single-column primary key, which would cause rows generated within
  the same writer block to overwrite each other.
- `cogen.offsets` (co-generation): fails when two scenarios within the same run target the same
  table with overlapping row index ranges `[offset, offset + rowCount)` (treating scenarios with
  `writeParams` as having an unbounded upper bound), or when a computed row index range overflows.
- `cogen.watermark` (co-generation): fails when two co-generated scenarios declare the same scenario
  name, which would cause them to share a single row cursor so that the second data load resets the
  commit watermark of the first.
- `cogen.range` (co-generation): fails when the SCAN and DELETE statement decoder rejects the range
  predicate configuration.
- `predicate.in-list` (co-generation): fails when an IN list contains multiple placeholder-bearing
  elements (because a single statement draws bind values from only one row), when a SCAN or DELETE
  statement includes an IN list containing a placeholder, or when an IN list element is not a
  constant expression.
- `predicate.row-value` (co-generation): fails when a SCAN or DELETE statement contains a row value
  constructor with a placeholder, or when an `=`, `!=`, or IN list predicate compares row value
  constructors of unequal arity, causing Phoenix to compare each trailing excess element against
  NULL. Inequality comparisons between row value constructors of unequal arity evaluate only their
  common prefix and are therefore permitted.
- `predicate.range-bounds` (co-generation): fails when the first occurrence of the range placeholder
  does not establish an inclusive lower bound or the second occurrence does not establish an
  inclusive upper bound, where each bound must appear as a top-level AND conjunct. Range bounds
  always compare logical column values, even when the key column is declared with DESC sort order.

To ensure that a single underlying defect produces only one finding, any rule that depends on the
output of a prerequisite rule is skipped whenever that prerequisite fails: a file that fails XML
parsing undergoes no further rule evaluation, co-generation rules that depend on valid settings are
skipped when `cogen.settings` fails, SQL parse-dependent rules are skipped when `predicate.parse`
fails, and `cogen.range` executes only after all other statement-level rules pass. Similarly, rules
that require the DDL metadata of a scenario table are skipped without reporting a finding when the
run contains no CREATE TABLE statement for that table.

For co-generated scenarios, the validator evaluates the initial steady-state condition of the run
in which the commit watermark equals the configured row count (representing both the state
immediately following a complete data load and the state assumed by a query-only run executed
without a load). Against this start state, the validator verifies that every reader partition share
and scan window share is non-empty, that range constraints hold across the configured row count,
and that the offset ranges of scenarios within the run are mutually disjoint, applying
`-rowCountOverride` in the same manner as a live execution. Because the validator operates offline
without database access, it cannot verify that a prior data load ran to completion with the same
seed, offset, row count, column rules, block size, and cluster limit, that no prior DELETE workload
or external writer modified the rows, what rows were appended by `writeParams` writers in earlier
runs, or whether the current invocation includes a data load. Likewise, it does not model dynamic
row growth produced by concurrent `writeParams` writers during execution, nor can it prove that a
subsequent primary key column governed by a RANDOM or LIST rule produces unique values.

## Results
Because `pherf.default.results.dir` defaults to the relative path `RESULTS`, Pherf writes its output
artifacts relative to the current working directory:

* `RESULTS/` contains the legacy millisecond-resolution CSV and XML result files, the
  `VALIDATION_<label>.json` report generated by `-validate`, and the `ANALYSIS_<label>.json` report
  generated by `-analyze`.
* `RESULTS_HDR/` contains the microsecond-resolution latency artifacts `LATENCY_<label>.json` and
  `LATENCY_<label>.hlog` (along with `LATENCY_<label>_intervals.hlog` when interval export is
  enabled; see [LATENCY.md](LATENCY.md)), as well as the run health verdict `VERDICT_<label>.tsv`.

The guide [How to read Pherf results, grade a run and compare
replicates](docs/howto/06-results-verdict-and-analysis.md) details how to examine and evaluate
each of these output artifacts.

### Health verdict
Every run that executes a scenario file also writes a `VERDICT_<label>.tsv` health verdict artifact
alongside its latency report. The verdict evaluates the run across five checks: throughput
attainment, schedule lag and queue saturation, client thread pool exhaustion, tail latency, and
server read skew. Verdict evaluation is purely diagnostic and never alters the process exit code.
Check thresholds are configured through the `pherf.verdict.*` keys in pherf.properties; see
[VERDICT.md](VERDICT.md) for full details.

### Offline analysis
Running `-analyze SET` or `-analyze BASELINE CANDIDATE` evaluates completed runs offline and writes
`ANALYSIS_<label>.json` to the results directory. Each subdirectory in a set is one replicate,
either a harness run bundle or a Pherf `results_HDR` directory. Analysis computes the median and a
seeded bootstrap confidence interval for each latency and throughput metric, requires equal
operation and row counts across replicates of a co-generated scenario (treating other count
differences as advisory), and compares the candidate set against the baseline set. It refuses to
compare runs from different run classes. The command exits 0 on success, 1 for unusable input, 66
when run classes differ, or 67 when a check fails; see [ANALYSIS.md](ANALYSIS.md) for details. For
harness run bundles, `px-bundle analyze` invokes offline analysis with the build's JDK and
classpath (see [A/B test a code or configuration change][ab-test]).

## Testing
From the repository root, run the unit tests with
`mvn -pl phoenix-pherf -Dskip.code-coverage -DPhoenixPatchProcess test`, or add
`-Dtest=ClassName#methodName` for a single test method. See the "Contributing to Pherf" section of
[How to extend Pherf with providers, report sections, metrics sinks and
generators](docs/howto/07-extending-pherf.md#contributing-to-pherf) for the full verification steps
and isolated integration test instructions. The command in the "Running" section also works as an
end-to-end smoke test against a local cluster.

[mt-template]: src/test/resources/scenario/test_mt_workload_template.xml
[ab-test]: ../dev/harness/docs/howto/ab-test-a-change.md
