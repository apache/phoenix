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

# How to run your first Pherf workload on a cluster

This guide covers building Pherf from source, writing a simple schema and closed-loop scenario, validating both offline, loading 100,000 rows into a table pre-split across three RegionServers, running three labeled replicates, and reading the steady-state latency percentiles and health verdict. The remaining Pherf guides build on the launcher and layout set up here. To evaluate a code or configuration change of your own (such as a smoke test, A/B comparison, or cost check), start at the [harness HOWTO hub][harness-hub] (see [smoke test a change] and [A/B test](../../../dev/harness/docs/howto/ab-test-a-change.md)); for full details on workload design, see [scenario authoring and validation](02-scenario-authoring-and-validation.md).

## Before you start

- You need a running cluster with the Phoenix server built from this source tree and a ZooKeeper quorum reachable from the client host. Pherf creates and drops tables in the `PHERF` schema, and a three-RegionServer topology matches the three-way table split below.
- Make sure JDK 17 (referenced by `JAVA_HOME`), Maven 3.9, and `jq` are installed on the host (see the [hub][harness-hub] for version details).
- If you do not have an external cluster available, see [Run it on a harness cluster](#run-it-on-a-harness-cluster) below.
- Memory and run time: Pherf keeps about 1.5 KB of JVM heap per recorded operation until a run finishes, so the launcher's 3 GiB heap (`-Xmx3072m`) holds roughly 2 million operations. Each replicate in this guide runs about 3,060 operations, and the data load plus the four query runs finish in a few minutes.

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p01"; mkdir -p "$HOWTO/work" "$HOWTO/conf/datamodel" "$HOWTO/conf/scenario"
```

In any new shell session, re-run those two lines, source `"$PX_OUT/howto/pherf-env.sh"`, run `cd "$HOWTO/work"`, and redefine `ZK` (step 4) and the `hsh` helper function (step 9).

**What a closed loop measures.** A query set without an `openLoop` section runs in a closed loop: each query waits for the previous one to finish, and Pherf serializes closed-loop executions behind one shared lock. As a result, the reported latencies measure the service time of a single self-paced request stream rather than response latency under concurrent load (see [service time][svc] and [coordinated omission][omission]). Running three replicates against one data load establishes the baseline noise floor that any later comparison must exceed (see [replicates][replicates]). To test latency under a target arrival rate, see [open-loop profiles and mixes](03-open-loop-profiles-and-mixes.md).

Command outputs that do not need a live cluster come directly from real runs. Live cluster outputs are adapted from earlier runs on the 24 GiB reference host and scaled to the three-node topology; the 48 GiB figures are estimates until verified on that host class.

## Build Pherf and its launcher

1. Build the Pherf module. Run steps 1 and 2 from the root of the Phoenix source tree (which step 2 saves in `PHX_ROOT`), choosing the `hbase.profile` value from `pom.xml` that matches your target cluster (such as `2.5` or `2.6`).

   ```sh
   mvn -B -pl phoenix-pherf -am -Dhbase.profile=2.6 -DskipTests clean package
   ```

   The build finishes with `[INFO] BUILD SUCCESS` in about 30 s with a warm Maven cache and writes `phoenix-pherf/target/classes/mrapp-generated-classpath`, which lists the runtime classpath for that profile.

2. Write the `pherf-env.sh` launcher script.

   ```sh
   mkdir -p "$PX_OUT/howto"
   echo "PHX_ROOT=\"$PWD\"" >"$PX_OUT/howto/pherf-env.sh"
   cat >> "$PX_OUT/howto/pherf-env.sh" <<'EOF'
   # Defines the function pherf for the Pherf HOWTOs. Source this file.
   : "${JAVA_HOME:?set JAVA_HOME to a JDK 17}"
   CPF="$PHX_ROOT/phoenix-pherf/target/classes/mrapp-generated-classpath"
   PHERF_CP="$PHX_ROOT/phoenix-pherf/target/phoenix-pherf-${PHX_VERSION:-5.4.0-SNAPSHOT}.jar"
   PHERF_CP="$PHERF_CP:$(tr ':' '\n' <"$CPF" | grep -v -e '-tests\.jar$' | paste -s -d : -)"
   # PHERF_CONF: a directory with pherf.properties, scenario/ or datamodel/. It comes first.
   # PHERF_EXT: extension jars, separated by ':' (see 07-extending-pherf.md). They come last.
   pherf() {
     "$JAVA_HOME/bin/java" -Xms512m -Xmx3072m --add-modules jdk.unsupported \
       -Dorg.apache.hbase.thirdparty.io.netty.tryReflectionSetAccessible=true \
       --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
       --add-opens java.base/java.lang=ALL-UNNAMED \
       --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
       --add-opens java.base/jdk.internal.ref=ALL-UNNAMED \
       --add-exports java.base/jdk.internal.misc=ALL-UNNAMED \
       --add-exports java.security.jgss/sun.security.krb5=ALL-UNNAMED \
       --add-exports java.base/sun.net.dns=ALL-UNNAMED --add-exports java.base/sun.net.util=ALL-UNNAMED \
       -cp "${PHERF_CONF:+$PHERF_CONF:}$PHERF_CP${PHERF_EXT:+:$PHERF_EXT}" \
       org.apache.phoenix.pherf.Pherf "$@"
   }
   EOF
   . "$PX_OUT/howto/pherf-env.sh"
   ```

   Sourcing this script defines the `pherf` shell function, which runs JDK 17 with the compiled Pherf jar, the generated runtime classpath without test jars, and the JVM module access flags from `bin/phoenix_utils.py`, with `PHERF_CONF` prepended and `PHERF_EXT` appended. Export `PHX_VERSION` beforehand if your build version differs from `5.4.0-SNAPSHOT`. A `tr` error about `mrapp-generated-classpath` means step 1 has not been run yet; a `NoClassDefFoundError` means you need to rebuild for your target profile and re-source the script.

3. Check the launcher.

   ```sh
   cd "$HOWTO/work"
   pherf -h 2>/dev/null | head -1
   ```

   This prints `usage: Pherf` (`-h` exits with status 1 by design). Because Pherf writes `RESULTS` and `RESULTS_HDR` relative to the current working directory, always run it from `$HOWTO/work` rather than from the source tree.

## Write a schema and a scenario

<!-- The steps keep one number sequence through the whole guide. -->
<!-- markdownlint-disable MD029 -->

4. Set the target cluster's ZooKeeper quorum address. Pherf prepends `jdbc:phoenix:` automatically when building the JDBC connection URL.

   ```sh
   ZK="zk1.example.invalid,zk2.example.invalid,zk3.example.invalid:2181"
   ```

5. Write the SQL schema file. Each file must contain a single DDL statement with no trailing `;` and is applied in lexicographical filename order (use prefixes like `a-` and `b-` when an index must follow its base table). `SPLIT ON ('BBB', 'CCC')` pre-splits the table into one region per tenant across the three RegionServers.

   ```sh
   cat > "$HOWTO/conf/datamodel/howto_events.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PHERF.HOWTO_EVENTS (
       TENANT CHAR(3) NOT NULL,
       EVENT_ID VARCHAR NOT NULL,
       KIND VARCHAR,
       AMOUNT INTEGER,
       NOTE VARCHAR
       CONSTRAINT PK PRIMARY KEY (TENANT, EVENT_ID))
       SPLIT ON ('BBB', 'CCC')
   EOF
   ```

6. Create the XML workload scenario definition.

   ```sh
   cat > "$HOWTO/conf/scenario/howto_events_scenario.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8"?>
   <datamodel name="howto_events">
     <datamapping>
       <!-- A general rule: any VARCHAR column without a rule of its own (here NOTE). -->
       <column>
         <type>VARCHAR</type><dataSequence>RANDOM</dataSequence><length>12</length>
         <name>GENERAL_VARCHAR</name>
       </column>
       <column>
         <type>CHAR</type><userDefined>true</userDefined><dataSequence>LIST</dataSequence>
         <length>3</length><name>TENANT</name>
         <valuelist>
           <datavalue distribution="50"><value>AAA</value></datavalue>
           <datavalue distribution="30"><value>BBB</value></datavalue>
           <datavalue distribution="20"><value>CCC</value></datavalue>
         </valuelist>
       </column>
       <column>
         <type>VARCHAR</type><userDefined>true</userDefined><dataSequence>SEQUENTIAL</dataSequence>
         <length>16</length><prefix>ev</prefix><name>EVENT_ID</name>
       </column>
       <column>
         <type>VARCHAR</type><userDefined>true</userDefined><dataSequence>LIST</dataSequence>
         <name>KIND</name>
         <valuelist>
           <datavalue><value>click</value></datavalue>
           <datavalue><value>view</value></datavalue>
           <datavalue><value>buy</value></datavalue>
         </valuelist>
       </column>
       <column>
         <type>INTEGER</type><userDefined>true</userDefined><dataSequence>RANDOM</dataSequence>
         <minValue>1</minValue><maxValue>10000</maxValue><nullChance>10</nullChance>
         <name>AMOUNT</name>
       </column>
     </datamapping>
     <scenarios>
       <scenario tableName="PHERF.HOWTO_EVENTS" rowCount="100000" name="events">
         <querySet concurrency="1" executionType="SERIAL" numberOfExecutions="1000"
                   executionDurationInMs="300000" warmupExecutions="20">
           <query id="count" expectedAggregateRowCount="100000"
                  statement="SELECT COUNT(*) FROM PHERF.HOWTO_EVENTS"/>
           <query id="perTenant"
                  statement="SELECT KIND, SUM(AMOUNT) FROM PHERF.HOWTO_EVENTS
                    WHERE TENANT = [TENANT] GROUP BY KIND"/>
           <query id="recent"
                  statement="SELECT EVENT_ID, AMOUNT FROM PHERF.HOWTO_EVENTS
                    WHERE TENANT = 'AAA' ORDER BY EVENT_ID DESC LIMIT 10"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   ```

   - Data generation rules: `RANDOM` picks uniform values bounded by `length` or by `minValue`/`maxValue`; `SEQUENTIAL` combines a prefix with a monotonic counter so every `EVENT_ID` is unique; `LIST` chooses values using `distribution` weights summing to 100 (or uniformly when weights are omitted); and `nullChance` sets the percentage chance of a SQL NULL. A rule without `userDefined` is the fallback for its data type (populating `NOTE` here), while a `userDefined` rule applies only to the column matching both its name and type. `[TENANT]` in a SQL statement substitutes a freshly generated value on each execution (single-quoted automatically for CHAR and VARCHAR columns).
   - Query set settings: `SERIAL` runs each query definition in order; worker threads stop at `numberOfExecutions` or `executionDurationInMs`, whichever comes first; the initial `warmupExecutions` iterations are recorded under the `warmup` phase; and `expectedAggregateRowCount` marks any mismatched row count as a failed execution without recording a latency sample (see [rules](../../README.md#adding-rules-for-data-creation)).

## Validate before you run

`pherf -validate` checks the scenario files, their referenced workload profiles, and the run's DDL statements offline without opening a database connection. Every run started with `-scenarioFile` runs this same check first as a pre-run gate, so configuration mistakes fail within a second instead of after a data load. Always validate with the same command-line options you plan to pass to the live run.

7. Validate the SQL schema and XML scenario offline.

   ```sh
   pherf -validate -label first \
     -schemaFile "$HOWTO/conf/datamodel/howto_events.sql" \
     -scenarioFile "$HOWTO/conf/scenario/howto_events_scenario.xml" 2>/dev/null
   ```

   ```text
   Trying to match resource pattern: $HOWTO/conf/datamodel/howto_events.sql
   File resourceList Loaded: [$HOWTO/conf/datamodel/howto_events.sql]
   Validation: 0 error(s) in 1 file(s). Report: RESULTS/VALIDATION_first.json
   ```

   In your terminal output, `$HOWTO` expands to the absolute path. The command exits with status 0 when all checks pass, status 65 when any rule fails (printing one `<rule> <file>[:<line>] <where>: <message>` line per finding and writing the report to `RESULTS/VALIDATION_first.json`), or status 1 on an invalid CLI invocation or unmatched file pattern. Include `-q` when checking [launch overrides](../../README.md#launch-overrides) (for example, `pherf -validate -q -threadCount 4 ...`): standalone validation checks both the files as written and the overridden shape, while the pre-run gate checks only the files as written (omitting `-q` with an override fails validation with exit status 1). Starting a live run (`-l -q`) against a defective file aborts with exit status 65 before dropping tables, applying DDL, or loading data.

| Mistake | What you see | Fix |
|---|---|---|
| Placeholder case differs from its rule, `[tenant]` | Fails with `predicate.casing ... placeholder [tenant] has no rule, and rule TENANT differs only in case` and exit status 65. | Align the placeholder casing with the exact column rule name. |
| Misspelled attribute or value, `warmupExecution="20"`, `executionType="SERIALL"` | Fails with `xml.unknown-attribute ... attr.xml:39 ...` or `xml.value ... is not one of SERIAL, PARALLEL` and exit status 65. | Correct the attribute or enumeration spelling, which the runtime XML parser would otherwise silently ignore. |
| SQL typo in a statement, `SUM(AMOUNT FROM` | Fails with `predicate.parse ... does not parse after the placeholder substitution: ERROR 603` and exit status 65. | Correct the SQL syntax error in the query statement. |
| A bare file name, `-scenarioFile howto_events_scenario.xml` | Fails with `FileLoaderException: Could not load the resource files using the pattern` and exit status 1. | Supply explicit absolute filesystem paths to the configuration files. |
| A trailing `;` or a second statement in a schema file | Passes `-validate`, but the data load fails with `ERROR 603 ... Expecting "EOF", got ";"` and exit status 1. | Restrict each schema file to a single DDL statement with no trailing `;`. |

See [README, Validation](../../README.md#validation) for the full list of validation rules, and [authoring and validation](02-scenario-authoring-and-validation.md) for scenario authoring, `-allowUnknownTags`, the JSON report schema, and CI integration.

## Load, run and read

8. Load the target table.

   ```sh
   pherf -z "$ZK" -drop 'PHERF\.HOWTO_EVENTS' -l -label load \
     -schemaFile "$HOWTO/conf/datamodel/howto_events.sql" \
     -scenarioFile "$HOWTO/conf/scenario/howto_events_scenario.xml" 2>"$HOWTO/load.log"
   echo "exit=$?"
   cat RESULTS/RESULT_Data_Load_Summary_load.csv
   grep -c ERROR "$HOWTO/load.log"
   ```

   ```text
   exit=0
   ZK,TABLE_NAME,ROW_COUNT,LOAD_DURATION_IN_MS
   zk1.example.invalid,zk2.example.invalid,zk3.example.invalid:2181,PHERF.HOWTO_EVENTS,100000,6873
   0
   ```

   Because Pherf runs `-drop` before applying the schema file, re-running this command recreates an empty table before loading data. Exit status 0 alone does not prove every write succeeded, so check both that `ROW_COUNT` is `100000` and that the trailing `0` confirms zero `ERROR` entries in the log.

9. Compact the table and record the starting region layout. Right after a data load, rows sit in memstores and multiple uncompacted HFiles; running a major compaction puts every replicate on the same storage read path, and saving region assignments before and after the runs catches any mid-run region split or move. The `hsh` helper runs one HBase shell command when `hbase` is on `PATH`.

   ```sh
   hsh() { echo "$1" | hbase shell -n 2>/dev/null | grep -v '^Took '; }
   hsh "major_compact 'PHERF.HOWTO_EVENTS'"
   sleep 5
   until hsh "compaction_state 'PHERF.HOWTO_EVENTS'" | grep -q NONE; do sleep 5; done
   hsh "list_regions 'PHERF.HOWTO_EVENTS', '', ['SERVER_NAME', 'REGION_NAME']" \
     >"$HOWTO/regions-before.txt"
   cat "$HOWTO/regions-before.txt"
   ```

   ```text
                           SERVER_NAME |                                           REGION_NAME |
    ---------------------------------- | ----------------------------------------------------- |
    regionserver-0,16020,1795873957118 |    PHERF.HOWTO_EVENTS,,1795874659402.5c1e0f...a2e86b. |
    regionserver-1,16020,1795873957341 | PHERF.HOWTO_EVENTS,BBB,1795874659402.9d3a71...04c2f1. |
    regionserver-2,16020,1795873957566 | PHERF.HOWTO_EVENTS,CCC,1795874659402.e27b5c...7f19d8. |
    3 rows
   ```

   The output shows three regions split at `BBB` and `CCC`, one per RegionServer (the encoded region names above are shortened for readability).

10. Run three replicates, check that no regions split or moved, and print the steady-state latency percentiles.

    ```sh
    for r in 1 2 3; do
      pherf -z "$ZK" -q -disableSchemaApply -connectionCache -label "run$r" \
        -scenarioFile "$HOWTO/conf/scenario/howto_events_scenario.xml" 2>"$HOWTO/run$r.log"
      echo "exit=$?"
    done
    hsh "list_regions 'PHERF.HOWTO_EVENTS', '', ['SERVER_NAME', 'REGION_NAME']" |
      diff "$HOWTO/regions-before.txt" -
    jq -r '.label as $r | .histograms[] | select(.phase == "steady")
      | [$r, .operation, .count, .p50Us, .p99Us, .p999Us] | @tsv' RESULTS_HDR/LATENCY_run[123].json
    ```

    ```text
    exit=0
    exit=0
    exit=0
    run1  query:events:count      1000  16127  21503  27391
    run1  query:events:perTenant  1000  26431  33215  40127
    run1  query:events:recent     1000  1187   2815   6003
    run2  query:events:count      1000  15935  22015  25871
    run2  query:events:perTenant  1000  26207  33791  38911
    run2  query:events:recent     1000  1171   2701   5311
    run3  query:events:count      1000  16319  21247  29183
    run3  query:events:perTenant  1000  26623  32959  42623
    run3  query:events:recent     1000  1203   2967   7167
    ```

    `-q` runs the scenario query sets, `-disableSchemaApply` skips DDL so the loaded table is left alone, `-connectionCache` reuses one JDBC connection per worker thread so latency samples do not include connection setup, and separate labels keep each replicate's output files apart. `diff` prints nothing when all regions stay put during the runs. The TSV columns are the replicate label, the operation ID formatted as `query:<scenario>:<query id>`, the sample count, and the p50, p99, and p99.9 latencies in microseconds. Each labeled run writes legacy CSV and XML summaries to `RESULTS`, plus `LATENCY_<label>.json`, `.hlog`, and `VERDICT_<label>.tsv` under `RESULTS_HDR`.

11. Inspect the run health verdict.

    ```sh
    cut -f1,2,5 RESULTS_HDR/VERDICT_run1.tsv
    ```

    ```text
    pherf.health.attainment    SKIP  no open loop schedule ran (a closed loop, a -mt run or no arrival)
    pherf.health.saturation    SKIP  no open loop schedule ran (a closed loop, a -mt run or no arrival)
    pherf.health.client_pool   PASS  no task waited: tasks 4, peak demand 2 of 10 threads
    pherf.health.tail_latency  PASS  all 3 keys within the bounds p99 1000 ms, p99.9 5000 ms;
    highest query:events:perTenant p99 33.215 ms, p99.9 40.127 ms
    pherf.health.read_skew  SKIP  no source: pherf.verdict.serverJmx is empty
    ```

    `attainment` and `saturation` report `SKIP` because a closed-loop workload has no target arrival schedule, `read_skew` reports `SKIP` when `pherf.verdict.serverJmx` is not set, and `client_pool` should report `PASS` (4 submitted tasks: the parent workload runner plus one worker task per query). A `PASS` for `tail_latency` names the operation key closest to its bound (written on a single line in the file and wrapped here for readability; see [VERDICT.md](../../VERDICT.md)).

12. Override runtime properties.

    ```sh
    cp "$PHX_ROOT/phoenix-pherf/config/pherf.properties" "$HOWTO/conf/"
    cat >> "$HOWTO/conf/pherf.properties" <<'EOF'
    pherf.default.hdr.intervalMs=1000
    pherf.verdict.tail.p99MaxMs=100
    EOF
    PHERF_CONF="$HOWTO/conf" pherf -z "$ZK" -q -disableSchemaApply -connectionCache \
      -label run4 -scenarioFile "$HOWTO/conf/scenario/howto_events_scenario.xml" \
      2>"$HOWTO/run4.log"
    ls RESULTS_HDR | grep run4
    ```

    ```text
    LATENCY_run4.hlog
    LATENCY_run4.json
    LATENCY_run4_intervals.hlog
    VERDICT_run4.tsv
    ```

    Pherf loads only the first `pherf.properties` found on its classpath without merging files, so always start from a copy of the default file. Setting the interval property above writes `LATENCY_run4_intervals.hlog` with 1 s interval histograms, which helps size the warmup phase (warmup is long enough once latencies across the initial steady-state intervals stop trending downward). Other useful properties include `pherf.default.threadpool` (default 10, used for both the closed-loop executor pool and the connection cache size), `pherf.default.dataloader.threadpool` (default 0, one writer thread per CPU core), `pherf.default.dataloader.batchsize` (default 1000 rows per commit batch), and `pherf.default.results.dir` (default `RESULTS`, with HDR files written to the sibling `RESULTS_HDR` directory). Because `run4` uses different settings, it is not a replicate of the baseline set.

## Keep the replicates for analysis

13. Copy the three baseline replicates into a directory set for `-analyze`.

    ```sh
    for r in 1 2 3; do
      mkdir -p "$HOWTO/sets/base/run$r"
      cp RESULTS_HDR/LATENCY_run$r.* RESULTS/RESULT_*_run$r.xml "$HOWTO/sets/base/run$r/"
    done
    ```

    Each replicate subdirectory holds one `LATENCY_<label>.json` report and its matching `RESULT_*_<label>.xml` summary. Running `pherf -analyze "$HOWTO/sets/base"` computes replicate medians, bootstrap confidence intervals, and operation count checks offline (see [results and analysis](06-results-verdict-and-analysis.md) and [ANALYSIS.md](../../ANALYSIS.md)).

<!-- markdownlint-enable MD029 -->

## Read the result

- **Units.** The legacy CSV and XML reports round timings to whole milliseconds (and `AVG_*` columns truncate via integer division); use the microsecond-resolution HDR report for millisecond-scale queries (see [LATENCY.md](../../LATENCY.md) for operation keys and latency phases).
- **Replicate spread.** Check `(slowest - fastest) / fastest` at p50 and p99 across the replicates. In step 10, the spread stays below 3% at p50 for every query and below 4% at p99, except for `recent` at p99 (around 3 ms), which varies by roughly 10% (2701 to 2967 microseconds) because system noise shows up first in short tail latencies. Keep this spread in mind as your baseline noise floor: a later change smaller than this floor cannot be separated from noise.
- **Counts.** Every query should record 1000 `steady` samples (plus 20 `warmup` samples, visible with `select(.phase == "warmup")`). A shortfall logs either `Exception while executing query iteration` at `ERROR` level or `Queryset timeout of 300000 ms reached` if `executionDurationInMs` runs out before all iterations finish (in which case raise the duration bound).
- **Invalid run.** Treat a run as invalid if any `ERROR` appears in the log, if any sample count is below 1000 or differs across replicates, if `client_pool` is `FAIL`, or if the region `diff` produces output.

## Run it on a harness cluster

Because a JDBC client on the host cannot route directly into a containerized harness cluster's internal network, the harness runs the same schema and scenario files inside container `client` 0. On the default 3/3 topology (on a 24 GiB container engine), the dry run's `memory_fit` check should report `ok` with `4289 MiB` of spare budget with the host file `$PHX_ROOT/dev/harness/docker/env/host-24g.env`. Close other applications that use much memory on the host before running `px-cluster up`.

```sh
export PATH="$PHX_ROOT/dev/harness/bin:$PATH"
px-cluster build
px-cluster up --dry-run --class validation --config "$PHX_ROOT/dev/harness/docker/env/host-24g.env"
px-cluster up --class validation --config "$PHX_ROOT/dev/harness/docker/env/host-24g.env"
RUN="$(px-run pherf -- --scenario "$HOWTO/conf/scenario/howto_events_scenario.xml" \
  --schema "$HOWTO/conf/datamodel/howto_events.sql" -- -connectionCache)"
px-bundle verdicts "$RUN" 'pherf.*'
px-cluster down
```

Here `px-cluster build` replaces step 1. The driver's prepare phase runs Pherf's pre-run validation gate, applies the `--schema` files, and loads the data; the run phase runs the query sets; and the restore phase drops the tables created from `--schema`. The harness driver manages run labels itself (passing `-label` fails with exit status 2) and forwards everything after the second `--` to both prepare and run. Because each `px-run` loads the data fresh, run multiple replicates as separate `px-run` calls. A defective configuration fails in prepare with a `pherf.gate` verdict of `FAIL` (gate exit status 65, with the findings logged in `logs/prepare.log` and inspectable via `px-bundle verdicts "$RUN" pherf.gate`). The 1536 MiB client heap holds about 1 million recorded operations (see [the Pherf driver], [smoke test a change], and [diagnose a failed run][diag]).

## Reproduce it

To reproduce the run later, record the source commit hash (`git rev-parse HEAD`), the HBase build profile, and the client JDK version (`"$JAVA_HOME/bin/java" -version`); the cluster's HBase, Hadoop, and Phoenix versions and RegionServer count; `$HOWTO/conf/` and the starting region snapshot `$HOWTO/regions-before.txt`; and the output directories `RESULTS`, `RESULTS_HDR`, and `$HOWTO/sets/base`. Because the standard rule-based data generators are unseeded, repeating the data load produces new values from the same distributions; use [co-generation](04-co-generation.md) when you need identical row values across loads.

## Clean up

```sh
pherf -z "$ZK" -disableSchemaApply -drop 'PHERF\.HOWTO_EVENTS' 2>"$HOWTO/drop.log"
echo "exit=$?"
```

This prints `exit=0`. Passing `-disableSchemaApply` keeps Pherf from re-applying the schema file and recreating the dropped table. Keep `$HOWTO/work` on disk, since later Pherf guides use its outputs.

## See also

- [README.md](../../README.md) for the complete command-line options and scenario XML reference.
- [Plan a trustworthy measurement](../../../dev/harness/docs/howto/measurement-protocol.md)
- [Distributed Pherf HOWTOs](../../../phoenix-pherf-distributed/docs/howto/README.md)

[harness-hub]: ../../../dev/harness/docs/howto/README.md
[svc]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#service-time-and-response-time
[omission]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#coordinated-omission
[replicates]: ../../../dev/harness/docs/howto/measurement-protocol.md#replicates
[the Pherf driver]: ../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver
[diag]: ../../../dev/harness/docs/howto/harness-tools-and-bundles.md#diagnose-a-failed-run
[smoke test a change]: ../../../dev/harness/docs/howto/smoke-test-a-change.md
