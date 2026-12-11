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

# How to author a scenario and validate it offline

A broken scenario can still run while measuring the wrong thing. A placeholder with the wrong
letter case stays unsubstituted in the SQL so every query fails, an unseeded Poisson schedule
produces different arrival times across replicates, and binding the wrong column measures empty
lookups. Pherf's validator catches these mistakes offline in about a second.

To refine a scenario against a running harness cluster in an iterative edit-run-read loop, see
[Iterate on a scenario and watch the system
respond](../../../dev/harness/docs/howto/iterate-on-a-scenario.md). This guide covers the scenario
authoring and validation concepts that workflow relies on.

The examples in this guide run without a cluster, and the output transcripts were captured from
offline runs on the 24 GiB reference host.

## Before you start

This walkthrough needs `jq` and the `pherf` shell function that [How to run your first Pherf
workload on a cluster](01-first-pherf-run.md) writes into `pherf-env.sh`. No cluster is needed.

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p02"; mkdir -p "$HOWTO/work"
. "$PX_OUT/howto/pherf-env.sh"
cd "$HOWTO/work"
```

Run every command from `$HOWTO/work` so validation reports are written to `RESULTS/` under that
directory. Pass scenario and schema files as absolute paths: if a path does not exist on disk,
Pherf treats it as a regular expression against the class path, finds no match, and exits with
status 1. The output excerpts below shorten the absolute path to `$HOWTO`.

## Write the schema and the scenario

The schema file holds the table DDL, and the scenario file defines the data generation rules, row
count, co-generation settings, and query sets. The validator checks both inputs together.

```sh
cat > "$HOWTO/orders.sql" <<'EOF'
CREATE TABLE IF NOT EXISTS PHERF.HOWTO_ORDERS (
  K1 BIGINT NOT NULL,
  K2 INTEGER NOT NULL,
  STATUS VARCHAR
  CONSTRAINT PK PRIMARY KEY (K1, K2))
EOF
```

Place a single statement in each schema file and omit any trailing semicolon (the section "What the
validator cannot see" explains why). Schema files are applied in lexicographic filename order, so
use prefixes such as `a-` and `b-` when an index must be created last.

```sh
cat > "$HOWTO/orders.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8"?>
<datamodel name="howto_orders">
  <datamapping>
    <column><type>BIGINT</type><userDefined>true</userDefined><name>K1</name>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue><maxValue>1000000000</maxValue>
    </column>
    <column><type>INTEGER</type><userDefined>true</userDefined><name>K2</name>
      <dataSequence>SEQUENTIAL</dataSequence><minValue>0</minValue><maxValue>2000000000</maxValue>
    </column>
    <column><type>VARCHAR</type><userDefined>true</userDefined><name>STATUS</name>
      <dataSequence>LIST</dataSequence>
      <valuelist>
        <datavalue distribution="80"><value>OPEN</value></datavalue>
        <datavalue distribution="20"><value>SHIPPED</value></datavalue>
      </valuelist>
    </column>
  </datamapping>
  <scenarios>
    <scenario tableName="PHERF.HOWTO_ORDERS" rowCount="1000" name="orders">
      <coGeneration seed="7" blockSize="100"/>
      <querySet concurrency="2" warmupExecutions="5">
        <openLoop arrival="POISSON" seed="11" maxLagMs="100" lagPolicy="DROP">
          <stage durationMs="10000" rate="20"/>
        </openLoop>
        <mix>
          <operation kind="SELECT" weight="80"/>
          <operation kind="SCAN" weight="20"/>
        </mix>
        <query id="get"
               statement="SELECT STATUS FROM PHERF.HOWTO_ORDERS WHERE K1 = [K1] AND K2 = [K2]"/>
        <query id="scan" kind="SCAN"
               statement="SELECT K2 FROM PHERF.HOWTO_ORDERS WHERE K1 &gt;= [K1] AND K1 &lt;= [K1]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
```

The `datamapping` rules define how Pherf generates values for each column. Placeholders such as
`[K1]` are replaced with that column's value from the row a worker draws, and placeholder names are
case-sensitive. The `coGeneration` settings (`seed`, `blockSize`) keep readers on the exact rows
committed by the writer so every lookup hits an existing row ([How to generate verifiable data with
co-generation](04-co-generation.md)). The `openLoop` scheduler dispatches arrivals at the
configured rate regardless of cluster latency, using a fixed `seed` so replicates share the same
arrival stream, and `mix` weights the query kinds ([How to drive an open-loop workload with
profiles and operation mixes](03-open-loop-profiles-and-mixes.md)). You can also embed the DDL in
the scenario's `preScenarioDdls` section, as in `config/reference`, and pass `-disableSchemaApply`
([Reference scenarios](../../README.md#reference-scenarios)).

## Validate it

```sh
pherf -validate -label orders -schemaFile "$HOWTO/orders.sql" \
  -scenarioFile "$HOWTO/orders.xml" 2>"$HOWTO/orders.log"
echo "exit=$?"
```

```text
Trying to match resource pattern: $HOWTO/orders.sql
File resourceList Loaded: [$HOWTO/orders.sql]
Validation: 0 error(s) in 1 file(s). Report: RESULTS/VALIDATION_orders.json
exit=0
```

The first two output lines show the schema file loaded for the check, and the summary line reports
the error count and the number of files checked (one here, or two when a workload profile is
referenced). Exit status 0 means all rules passed, 65 (`EX_DATAERR`) means one or more validation
rules failed, and 1 means an invalid invocation or an unmatched file pattern. The examples add
`echo "exit=$?"` because Pherf does not print its exit status. The stderr log ends with an INFO
entry when validation passes and records the cause of an exit status 1 failure. The report at
`RESULTS/VALIDATION_orders.json` records `format`, `version`, `label`, `files`, `schemaFiles`,
`errors`, and `findings` (each with `rule`, `file`, `line` for structural rules, `where`, and
`message`). Check `files` and `schemaFiles` to confirm that validation inspected the exact files
you plan to run.

## Read a finding

Introduce a defect by changing the point lookup so it compares column `K2` against the placeholder
for `K1`.

```sh
sed 's#K2 = \[K2\]#K2 = [K1]#' "$HOWTO/orders.xml" > "$HOWTO/d-key.xml"
pherf -validate -label d-key -schemaFile "$HOWTO/orders.sql" \
  -scenarioFile "$HOWTO/d-key.xml" 2>"$HOWTO/d-key.log"
echo "exit=$?"
```

```text
Trying to match resource pattern: $HOWTO/orders.sql
File resourceList Loaded: [$HOWTO/orders.sql]
key.coverage $HOWTO/d-key.xml scenario orders querySet 1 query 1: column K2 is compared with placeholder [K1], but the decoder binds [K1] to the value of K1 of the drawn row
Validation: 1 error(s) in 1 file(s). Report: RESULTS/VALIDATION_d-key.json
exit=65
```

Each finding has the form `<rule> <file>[:<line>] <where>: <message>`, with the message explaining
what would go wrong at runtime. Semantic rules such as `key.coverage` point to the scenario,
1-based query set, and 1-based query (here `orders`, query set 1, query 1). Structural `xml.*`
rules report `file:line` and an XPath-like element path such as `d-enum.xml:22` and
`datamodel/scenarios/scenario[1]/querySet[1]/openLoop/@arrival`. A validation pass reports all
independent findings and skips downstream rules whose prerequisites failed, so fix the first
finding in a file before re-running.

| You wrote | Finding | What the run would do |
|---|---|---|
| `[k2]` for the rule `K2` | `predicate.casing` | Keeps `[k2]` in SQL; every query fails and records no latency |
| `K2 = [K1]` | `key.coverage` | Binds the `K1` value to `K2` and measures empty lookups |
| `arrival="POISSON"` without `seed` | `openloop.seed` | Varies arrival times across replicates |
| `concurrency="1-2"` on an open loop | `openloop.rate` | Refused: an open loop needs one worker count, which also bounds its queue |
| a query whose kind has no `<operation>` weight | `openloop.mix` | Never dispatches that query |
| `arrival="POISON"` | `xml.value` (file, line) | Treats value as absent and defaults to UNIFORM |
| `warmupExecution="5"` | `xml.unknown-attribute` (file, line) | Ignores it; runs cold, no warmup |
| `<thinkTime>` under `<scenario>` | `xml.unknown-element` (file, line) | Ignores tag and content |
| two scenarios on one table with overlapping `offset` ranges | `cogen.offsets` | Lets the writers overwrite each other's keys |

The full list of validation rules and the invariants they check is in the
[Validation section of the Pherf README](../../README.md#validation).

## What the validator cannot see

The validator learns a table's schema only from a `CREATE TABLE` statement it can parse. If the DDL
supplied to the run does not define the target table, the validator skips schema-dependent rules
(such as `key.coverage`) without reporting an error. Always validate with the same schema options
you will pass to the run. A common cause of this problem is a trailing semicolon in an external
schema file.

```sh
sed 's#(K1, K2))$#(K1, K2));#' "$HOWTO/orders.sql" > "$HOWTO/d-semi.sql"
pherf -validate -label key-semi -schemaFile "$HOWTO/d-semi.sql" \
  -scenarioFile "$HOWTO/d-key.xml" 2>/dev/null | tail -n 1
```

```text
Validation: 0 error(s) in 1 file(s). Report: RESULTS/VALIDATION_key-semi.json
```

The `key.coverage` finding on `d-key.xml` disappears because the validator could not parse the DDL,
even though applying that schema to a live cluster fails with `ERROR 603 (42P00): Syntax error.
Unexpected input. Expecting "EOF", got ";"`. Passing `-disableSchemaApply` when the DDL lives in an
external schema file hides the same rules, and omitting both `-schemaFile` and
`-disableSchemaApply` leaves Pherf with no schema files on its class path so it exits with status 1.
The validator also assumes the target table already holds the configured `rowCount` from a
completed load; it cannot detect a missing or partial load, rows deleted by an earlier run, or
DELETE operations that consume more rows than were loaded ([How to generate verifiable data with
co-generation](04-co-generation.md), [How to drive an open-loop workload with profiles and
operation mixes](03-open-loop-profiles-and-mixes.md)).

## Validate with the options you will run with

Every Pherf run with `-scenarioFile` (`-l`, `-q`, `-mt`, `-diff`) runs this same validation check
as a pre-run gate, honoring `-label`, schema options, `-rowCountOverride`, and `-allowUnknownTags`.
If validation fails, Pherf exits with status 65 before dropping a table, applying a schema, loading
a row, or opening a connection, even when pointed at an unresolvable host:

```sh
sed 's# seed="11"##' "$HOWTO/orders.xml" > "$HOWTO/d-seed.xml"
pherf -drop all -l -q -z nohost.invalid -label gate -schemaFile "$HOWTO/orders.sql" \
  -scenarioFile "$HOWTO/d-seed.xml" 2>"$HOWTO/gate.log" | tail -n 2
```

```text
openloop.seed $HOWTO/d-seed.xml scenario orders querySet 1: openLoop of querySet 1 of scenario orders: arrival POISSON requires a seed
Validation: 1 error(s) in 1 file(s). Report: RESULTS/VALIDATION_gate.json
```

The command exits in about a second with status 65 without attempting a network connection. When
the pre-run gate passes, it prints nothing to standard output, writes no JSON report, logs a single
INFO message, and runs the workload directly from the models already parsed during validation.

The pre-run gate checks the scenario files as written on disk, before applying [Launch
overrides](../../README.md#launch-overrides) (`-threadCount`, `-runDurationMs`, `-targetRate`).
Because a launch override can break a scenario that is valid on disk, pass your intended runtime
overrides to `-validate`. It checks the scenario both as written and with overrides applied,
reporting shared findings once. Launch overrides require `-q`, or Pherf exits with status 1. This
closed-loop variant fails when overridden to 2000 threads:

```sh
sed -e '/<openLoop/,/<\/openLoop>/d' -e '/<mix>/,/<\/mix>/d' "$HOWTO/orders.xml" \
  > "$HOWTO/closed.xml"
pherf -validate -q -threadCount 2000 -label walk -schemaFile "$HOWTO/orders.sql" \
  -scenarioFile "$HOWTO/closed.xml" 2>/dev/null | tail -n 3
```

```text
cogen.walk $HOWTO/closed.xml scenario orders querySet 1: SELECT: worker 1999 of 2000 has no committed row at the start, with 1000 committed rows in all
cogen.walk $HOWTO/closed.xml scenario orders querySet 1: SCAN: worker 1999 of 2000 has no committed block at the start, with 10 committed blocks in all
Validation: 2 error(s) in 1 file(s). Report: RESULTS/VALIDATION_walk.json
```

With 2000 workers sharing 1000 rows across 10 blocks, the trailing workers have no committed rows or
blocks to read, even though the file on disk validates cleanly and passes the pre-run gate. On the
other hand, an open-loop query set with `concurrency="1-2"` fails even when run with `-q
-threadCount 2`, because scenario files must be valid as written on disk. Unlike the query-set
overrides, `-rowCountOverride` does not require `-q` and resolves the same way as during a run. In
the harness, the pherf driver's prepare phase runs this gate and records a failure as `pherf.gate
FAIL` with the findings in `logs/<verb>.log` ([The Pherf
driver](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver)). Distributed
Pherf also validates each agent's share of the plan using the run's options and aborts the fleet
run before any workload starts if validation reports an error ([Agent
workload](../../../phoenix-pherf-distributed/README.md#agent-workload)).

## Gate a CI job

Check the process exit status and pull structured findings from the JSON report, passing the CI job
the exact schema options and launch overrides used by the benchmark run.

```sh
pherf -validate -label ci -schemaFile "$HOWTO/orders.sql" -scenarioFile "$HOWTO/d-key.xml" \
  >/dev/null 2>"$HOWTO/ci.log"
case $? in
  0) echo "scenario ok" ;;
  65) jq -r '.findings[] | "\(.rule) \(.where)"' RESULTS/VALIDATION_ci.json; exit 1 ;;
  *) tail -n 5 "$HOWTO/ci.log"; exit 1 ;;
esac
```

```text
key.coverage scenario orders querySet 1 query 1
```

An exit status of 0 lets the job continue, 65 prints the findings and fails the job, and any other
status indicates an invocation or file-pattern error whose details are in the log. The
`-allowUnknownTags` flag waives only `xml.unknown-element` and `xml.unknown-attribute`, logging a
WARN for each waived item while still enforcing every other rule. Because the parser ignores
unrecognized XML, waived settings have no effect. Use `-allowUnknownTags` only when running a
scenario written for a newer Pherf version, not to hide a typo such as `warmupExecution`.
