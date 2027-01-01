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

# Pherf HOWTOs

These guides show how to use Pherf (Apache Phoenix's workload generator and result analysis tool) against your own cluster or through the test harness. They cover building Pherf, authoring scenarios, generating open-loop load, synthesizing data, reading results, and writing extensions. For a specific performance task (such as a smoke test, A/B test, cost measurement, SLA check, throughput limit search, or latency diagnosis), start at the [harness HOWTO hub](../../../dev/harness/docs/howto/README.md), whose task guides link back to the Pherf guides below. Command outputs that do not need a cluster come directly from real runs; live cluster outputs are adapted from earlier runs on the 24 GiB reference host and scaled to the three-node topology, while the 48 GiB figures are estimates until verified on that host.

## The guides

Start with guide `01`, which builds the `pherf` launcher used by the rest of the guides.

| Guide | What it teaches | Used by |
|---|---|---|
| [Run your first Pherf workload on a cluster](01-first-pherf-run.md) | build, the `pherf` launcher, a closed-loop scenario, replicates, the verdict file | [smoke test](../../../dev/harness/docs/howto/smoke-test-a-change.md) |
| [Author a scenario and validate it offline](02-scenario-authoring-and-validation.md) | schemas and scenarios, `-validate` offline, a CI gate; needs no cluster | [iterate on a scenario](../../../dev/harness/docs/howto/iterate-on-a-scenario.md) |
| [Drive an open-loop workload with profiles and operation mixes](03-open-loop-profiles-and-mixes.md) | open-loop arrivals, workload profiles, operation mixes, LATE and DROP | [SLA](../../../dev/harness/docs/howto/design-and-validate-an-sla.md), [throughput limit](../../../dev/harness/docs/howto/find-the-throughput-limit.md) |
| [Generate verifiable data with co-generation](04-co-generation.md) | data whose reads can check writes; disjoint keys; deliberate hotspots | [cost of a change](../../../dev/harness/docs/howto/quantify-the-cost-of-a-change.md), [smoke test](../../../dev/harness/docs/howto/smoke-test-a-change.md) |
| [Generate Phoenix types, documents and tenant workloads](05-types-and-multi-tenant.md) | arrays, VARBINARY_ENCODED, JSON, BSON values; tenant views and `-mt` | [SLA](../../../dev/harness/docs/howto/design-and-validate-an-sla.md) |
| [Read Pherf results, grade a run and compare replicates](06-results-verdict-and-analysis.md) | the result files, the health verdict, `-analyze` of replicates | [A/B test](../../../dev/harness/docs/howto/ab-test-a-change.md) |
| [Extend Pherf with providers, report sections, metrics sinks and generators](07-extending-pherf.md) | providers, report sections, metrics sinks, generators; contributing | - |

## Reference documents

- [README.md](../../README.md) documents the command-line options, scenario elements, data generation rules, launch overrides, and validator rule catalog.
- [LATENCY.md](../../LATENCY.md) specifies the latency report structure, its JSON keys, and the accompanying histogram logs.
- [VERDICT.md](../../VERDICT.md) defines the run health verdict and its thresholds.
- [ANALYSIS.md](../../ANALYSIS.md) describes offline statistical analysis of replicate sets and its exit codes.
- [config/reference](../../config/reference/) provides three co-generated reference scenarios (relational, json, and bson), each paired with a smoke profile.

## Run Pherf on your cluster or through the harness

Against your own cluster, run the `pherf` launcher from guide `01` on a host with JDK 17 that can reach ZooKeeper. On a harness cluster (three DataNodes and three RegionServers by default), a host client cannot reach the container network directly, so `px-run pherf` runs the same scenario and schema files inside `client` 0 and writes a result bundle; see [Run it on a harness cluster](01-first-pherf-run.md#run-it-on-a-harness-cluster) and [the Pherf driver](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-pherf-driver).

```sh
px-cluster up --dry-run --class validation --config dev/harness/docker/env/host-24g.env
```

```text
memory_fit  ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB (4.00 GiB)
```

Every command that renders or brings up a harness cluster passes one host file with `--config`. This command runs from the checkout root. The guides run from `$HOWTO/work`, so they pass the path as `"$PHX_ROOT/dev/harness/docker/env/host-24g.env"`. A status of `memory_fit ok` confirms that the 15616 MiB in limits across the 12 services fit the 24 GiB engine with 4289 MiB to spare. Close other applications that use much memory on the host before running `px-cluster up` so they do not take up that margin. See [the host files](../../../dev/harness/README.md#the-host-files) in the harness README for the large host and for changes to single values.

## Conventions

The Pherf guides follow the shared setup and lifecycle rules in the [harness HOWTO hub](../../../dev/harness/docs/howto/README.md), along with the conventions below.

- **Work directory.** Pherf writes `RESULTS` and `RESULTS_HDR` relative to the current working directory, so every guide runs from `$HOWTO/work` outside the source tree; do not run Pherf from the checkout root.
- **Setup.** Starting from the Phoenix checkout root, begin each shell session with the block below (`pNN` is the two-digit guide number, such as `p03` for `03-open-loop-profiles-and-mixes.md`, and `PX_OUT` defaults to `$HOME/phoenix-harness`, the harness output root; guide `01` runs only the first two lines at first because it creates the `pherf-env.sh` script sourced on the third line):

  ```sh
  export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
  HOWTO="$PX_OUT/howto/pNN"; mkdir -p "$HOWTO/work"
  . "$PX_OUT/howto/pherf-env.sh"
  cd "$HOWTO/work"
  ```

- **The launcher and its memory.** Sourcing `pherf-env.sh` sets `PHX_ROOT` and defines the `pherf` shell function, which runs the Pherf jar and build class path on the `JAVA_HOME` JDK (17) with `PHERF_CONF` (configuration directory) first and `PHERF_EXT` (extension jars) last. The guides do not use `bin/pherf-standalone.py` because its class path omits the JAXB jar needed for scenario parsing on JDK 11 and later. Pherf keeps about 1.5 KB of client heap per operation until the run ends, so the 3 GiB launcher (`-Xmx3072m`) holds about 2 million operations per run and the 1536 MiB harness client holds about 1 million; split longer workloads across multiple runs.
- **Files.** Each guide writes its scenarios, schemas, `pherf.properties` files, and Java sources under `$HOWTO` with heredocs. Always pass absolute paths: an argument that is not a regular file on disk is compiled as a regular expression and matched against class-path `scenario/` and `datamodel/` resources, so a mistyped relative path does not fail as missing, and instead matches other resources or nothing at all.
- **Exit codes.** Because Pherf does not print a final status line, steps that check how Pherf exited run `echo "exit=$?"`. Harness commands report status through result rows and do not need this.
- **Clean up.** On your own cluster, guide `01` drops only its table with `pherf -z "$ZK" -disableSchemaApply -drop 'PHERF\.HOWTO_EVENTS'`, where `-disableSchemaApply` keeps Pherf from re-creating the table. The `-drop` option uppercases the pattern, replaces every `ALL` with `.*`, and drops every `PHERF` table whose `SCHEMA.TABLE` name matches, so no table name may contain `ALL`. On a harness cluster, `px-cluster down` removes the tables along with the cluster.

## Distributed Pherf

Distributed Pherf runs a single Pherf plan across a fleet of agents coordinated by a central controller and merges their histograms into one fleet report; use it when a single client cannot generate enough load. See [the Distributed Pherf HOWTOs](../../../phoenix-pherf-distributed/docs/howto/README.md) for the tool and [the fleet tier](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier) for running it through the test harness.

## Not covered

None of the Pherf guides cover the Phoenix Query Server or the thin driver (`-t` and `-s`, which no guide exercises), vector data types, or MapReduce bulk load (`CsvBulkLoadTool`). The Pherf guides do not inject faults; the harness handles killing, signaling, and restarting RegionServers under load in [Check that a change survives faults and restarts under load](../../../dev/harness/docs/howto/survive-faults-and-restarts.md).
