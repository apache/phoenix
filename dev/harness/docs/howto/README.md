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

# Harness HOWTOs

These guides cover running `dev/harness` and Pherf on a local 3-DataNode, 3-RegionServer cluster to validate changes, measure performance impact, and verify SLAs. Each guide includes the commands, expected output rows, and interpretation criteria for its workflow. Choose a guide from the table below based on the question at hand, and refer to the background guides when linked from a task guide. New users should start with [Smoke test a fix or feature](smoke-test-a-change.md).

## Start here

Begin with [Smoke test a fix or feature](smoke-test-a-change.md) after completing [Shared setup](#shared-setup). The five commands below summarize that workflow: they build the local checkout into a container image, start the default cluster, run both verification suites, and confirm that the host environment is ready:

```sh
px-cluster build
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env
px-suite smoke
px-suite functional
px-cluster down
```

```text
... INFO  px-cluster: built the image px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6
... INFO  compose.gen.sh: rendered 12 services for cluster default, class validation: 15616 MiB of
container limits, 0 MiB of them on demand, into .../phoenix-harness/deploy/default
...
1  sql     SKIP  0  69312  the verdicts of this test reach SKIP  .../runs/20261128T093021Z-b31c
2  client  SKIP  0  45660  the verdicts of this test reach SKIP  .../runs/20261128T093131Z-c41d
result  SKIP  0  .../phoenix-harness/sessions/20261128T093020Z-a71k
1  schema   SKIP      0  46118  the verdicts of this test reach SKIP  .../runs/20261128T093221Z-e61g
2  client   SKIP      0  44803  the verdicts of this test reach SKIP  .../runs/20261128T093307Z-f71h
3  recover  SKIP      0  66947  the verdicts of this test reach SKIP  .../runs/20261128T093352Z-g81i
4  pherf    ADVISORY  0  39512  the verdicts of this test reach ADVISORY
.../runs/20261128T093459Z-h91j
result  ADVISORY  0  .../phoenix-harness/sessions/20261128T093220Z-d51f
... INFO  px-cluster: cluster default is down
```

- All five commands exit with status 0. The `rendered` log entry and the `pherf` session row are single lines wrapped here for display, and `...` indicates omitted preflight rows, readiness tables, and per-session logs.
- A healthy smoke session ends with SKIP rather than PASS because the `psql` and `java-main` drivers do not record per-operation latency; their timing checks emit SKIP rows, and SKIP takes precedence over PASS. The functional session can end with ADVISORY if the Pherf tail-latency check trips on a cold initial query, because the `validation` class downgrades failing timing checks to ADVISORY. Both SKIP and ADVISORY return exit code 0.
- Column 7 of each test row prints the path to that test's result bundle, and the final column of a `result` row prints the session directory. The guides capture these paths directly instead of scanning `$PX_OUT`.
- The initial build takes about 10 minutes; cluster bring-up and both test suites take roughly 7 additional minutes.

## Pick a guide for your task

| Your question | Guide | Cluster shape | Wall time |
|---|---|---|---|
| Does my fix or feature build, deploy, and return the right answers on a real cluster? | [Smoke test a fix or feature](smoke-test-a-change.md) | default 3/3, small host, validation | ~10 min build + ~15 min |
| Did my change make reads or writes faster or slower, and by how much? | [A/B test a code or configuration change](ab-test-a-change.md) | default 3/3, the same shape on both sides; measurement to claim | ~40 to 60 min + 2 builds |
| What does this index, feature, or setting cost per operation, and where does the cost go? | [Quantify what a change costs and where the cost goes](quantify-the-cost-of-a-change.md) | default 3/3; one node for one code path; large host for sustained ingest | ~15 min |
| Does my scenario resemble the target workload, and how does Phoenix respond as I change it? | [Iterate on a scenario and watch the system respond](iterate-on-a-scenario.md) | default 3/3, one kept cluster | ~2 min per iteration |
| How do I turn an SLA (p99 under X ms at N operations/s) into a test and prove it at scale? | [Design an SLA and validate it at scale](design-and-validate-an-sla.md) | default 3/3; large host for the claim | ~25 min for 3 replicates |
| How much load can the cluster carry within the objective, and what runs out first? | [Find the throughput limit and what runs out first](find-the-throughput-limit.md) | default 3/3; the fleet on Compose for the bound check | ~50 min |
| The SLA missed or a gate flagged a regression: where is the time going? | [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md) | the failing run's shape, measurement | ~20 to 30 min |
| Which code burns RegionServer CPU, and how much did my change shave off? | [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md) | default 3/3 or micro | ~10 min per run |
| Which requests are slow, and where does each one spend its time across the client and the servers? | [Trace a workload](trace-a-workload.md) | default 3/3 with `PX_TRACE=1`, validation | ~15 min + 1 build |
| A p99 objective is missed, or the p99 moves between two runs: which span holds the time, and does the fix hold? | [Trace a missed p99 to its slow span](trace-a-missed-p99.md) | default 3/3, untraced and with `PX_TRACE=1`, validation | ~30 min + 1 build, ~40 min for the A/B |
| Does my change keep answering, and lose no committed write, when a server crashes or restarts? | [Check that a change survives faults and restarts under load](survive-faults-and-restarts.md) | default 3/3 (never micro) | ~30 min |
| Does the cluster hold the SLA for hours without heap growth or latency creep? | [Hold load for hours (soak)](hold-load-for-hours.md) | the SLA's shape | ~70 min |
| An agent changed Phoenix for me: how does it prove the change correct and fast enough before I review? | [Let an agent validate its own change](agent-driven-performance-validation.md) | default 3/3, validation then a measurement A/B | 7 to 18 min per iteration |

The wall times above are estimates for the small host (24 GiB engine) that include cluster bring-up. The "Default 3/3" topology (3 DataNodes and 3 RegionServers), the "micro" shape, and the two host files are described under [Shared setup](#shared-setup).

## Background

- [Plan a trustworthy measurement](measurement-protocol.md) covers the methodology for authoring or reviewing timing claims (experiment design, run classes, the authority rule, replicates, and the review checklist).
- [Load and latency concepts](load-and-latency-concepts.md) explains how to interpret load and latency metrics (open- and closed-loop models, service and response time, coordinated omission, and the saturation knee).
- [Harness tools and result bundles](harness-tools-and-bundles.md) documents the command map, bundles, verdicts, exit codes, the Pherf driver, the fleet tier, YARN, large-host execution, and [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).
- For running Pherf as a standalone load generator, see the [Pherf HOWTOs][pherf-index], especially [scenario authoring and offline validation][p02] and [results and grading][p06].
- For Distributed Pherf, which coordinates a controller and a fleet of load-generating agents, see the [Distributed Pherf HOWTOs][d-index], including [a standalone fleet and the REST API][d01] and [a first fleet run][d02] (which also cover faults, cancel, controller restart, and load-generator limits). Inside the harness, this runs as [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier).
- For architecture and contract references, see [the harness README](../../README.md), [bundle-format.md](../bundle-format.md), [driver-contract.md](../driver-contract.md), [backends.md](../backends.md), and [PLUGINS.md](../PLUGINS.md), along with Pherf's [README][pherf-readme], [LATENCY.md][latency], [VERDICT.md][verdict], and [ANALYSIS.md][analysis].

## Shared setup

### Initialize a shell

Run every guide from the Phoenix checkout root, starting each shell session with the following environment setup:

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
```

Each guide stores its working files in a dedicated directory, such as `HOWTO="$PX_OUT/howto/smoke-test-a-change"; mkdir -p "$HOWTO"`. Everything written by the harness stays under `$PX_OUT` and does not modify the source checkout. The standalone Pherf guides use the initialization procedure described in the [Pherf HOWTOs][pherf-index].

### Host prerequisites

- Docker with the Compose subcommand and a 24 GiB container engine (reported by Docker Desktop as 24001 MiB). The `measurement` class also requires 8 CPUs and 20 GiB (20480 MiB) of free disk space under `$PX_OUT`, while `validation` requires 2 CPUs and 4 GiB.
- JDK 17 and Maven to build Phoenix (`px-cluster build`). Because the build does not resolve `java` from `PATH`, set `PX_BUILD_JAVA_HOME` if the platform's JDK registry cannot locate a JDK 17 installation.
- `jq` 1.7 (earlier releases round the 64-bit arrival seeds printed by the fleet guides), `curl` for the Distributed Pherf REST API, and `git` for the A/B and agent guides.
- `shellcheck` 0.11 for harness contributors, and `kubectl` 1.28 with `k3d` 5.0 or later if using the local Kubernetes backend.

### Tiers and shapes

- **Default shape.** Both run classes start 12 services: 3 DataNodes, 3 RegionServers, and HDFS replication factor 3, along with one ZooKeeper, NameNode, and HBase Master, the workload client, and the tooling and setup containers. Three nodes is the smallest cluster that exercises replica placement, region distribution, and survivable node loss; smaller hosts reduce heap allocations and workload intensity rather than daemon counts. YARN services are rendered only when `-e PX_YARN=1` is passed to `up`.
- **The host file.** The harness has no default host sizing. Every command that renders or brings up a cluster takes one host file with `--config`, and the cluster record keeps it for later commands. A command with no host file exits 2 and names both files. The guides use the small host file unless the text is about the large host.
- **Small host:** `--config dev/harness/docker/env/host-24g.env` targets a host of up to 32 GiB with a 24 GiB container engine. The default shape allocates 15616 MiB of container limits out of a 19905 MiB budget (the 24001 MiB engine capacity minus 4096 MiB of headroom), which leaves 4289 MiB spare. On local k3d, the budget is 2304 MiB smaller (17601 MiB), which leaves 1985 MiB spare. The fleet tier or the YARN tier fits on Compose, one at a time, with 193 MiB spare, but neither fits on local k3d. Close other applications that use much memory before starting a cluster (see the host monitor discussion under [Lifecycle rules](#lifecycle-rules)).
- **Large host:** `--config dev/harness/docker/env/host-48g.env` on a 64 GiB host with a 48 GiB engine provisions larger heaps, higher concurrency, larger data volumes, and capacity for the fleet or YARN tier on both backends. The figures for the large host in these guides are estimates until verified on a 64 GiB host. Run the harness directly on the large host and copy the resulting bundles back for analysis (see [Running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)).
- **Other shapes** use `-e` settings on top of the host file. The micro shape, `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1`, provisions one DataNode, one RegionServer, and replication factor 1 to microbenchmark a single code path or setting, and must not be used for stability, SLA, or scale claims. The scale out curve sets `-e PX_RS_COUNT=N` for 1, 3, and 5 RegionServers. On the small host, N = 5 fits only on Compose. On the large host, the curve also needs `-e PX_RS_MEM_MIB=5120 -e PX_RS_HEAP_MIB=3584 -e PX_RS_DIRECT_MIB=512` (see [The host memory check](../../README.md#the-host-memory-check)).
- **One sizing digest.** Timing comparisons are valid only within a single sizing digest, so run both sides of any comparison with the same host file, cluster shape, and `--config` files (see [Plan a trustworthy measurement](measurement-protocol.md) for the shape table and [The host memory check](../../README.md#the-host-memory-check) for budget verification).

Before bringing up a cluster, run the read-only preflight check with the exact options planned for `up`. Its `memory_fit` row reports whether the cluster shape fits the engine budget, and its `result` row reports the exit code that bring-up would return (exit code 3 when it does not fit):

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env --dry-run
```

```text
memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
memory_fit           ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to
spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom
4096 MiB (4.00 GiB)
result  ok  0  default
```

The `memory_fit` row is emitted as a single line and is wrapped here for display.

### Run classes and the authority rule

`validation` runs disable telemetry collectors and skip the quiet-host gate so they can quickly verify build integrity and workload correctness. `measurement` runs enable the six collectors of `all` and enforce a quiet-host gate that waits up to 300 s, producing authoritative timing evidence. The `trace` collector runs only when a run names it. Both run classes use the same topology shape, and the host file sets the sizing of both. Under [the authority rule](measurement-protocol.md#the-authority-rule), count, share, and functional verdicts are authoritative in every run, while a failing duration verdict is downgraded to ADVISORY unless the run executes in the `measurement` class on a quiet host with no `cluster.resources` shortfall. As a result, a `validation` run fails on a lost row but does not fail on a slow query; use `validation` for iteration and `measurement` for performance claims.

## Lifecycle rules

- **One cluster per host.** `px-cluster up` refuses to start when another cluster holds the host (exit 3) or when the target cluster is already running (exit 2; run `px-cluster down` first). See [One cluster per host](../../README.md#one-cluster-per-host).
- **Set it once at `up`.** The `up` command records the execution class, the host sizing, and every `-e` and `--config` value. Subsequent commands read those settings from the record without repeating them, and the recorded class overrides any class declared by a suite.
- **A rebuild needs a new cluster.** Because a running cluster keeps the container image it started with, run `px-cluster down` and `up` again after running `px-cluster build`.
- **One teardown.** A cluster is brought up via `px-cluster up`, `px-pherf start`, or `px-pherf run --keep`. Neither `px-run` nor `px-suite` tears down the cluster (a suite session stops only the on-demand role groups it started); `px-pherf run` tears down what it brought up unless `--keep` is passed, and `px-cluster matrix` tears down each version set's cluster when its suite completes. Finish with `px-cluster down` (which exits 0 even when no cluster is recorded), and in scripts register `trap 'px-cluster down' EXIT` immediately after `up` returns 0. A failed or interrupted bring-up tears itself down unless `--keep` is specified.
- **The host monitor.** While a cluster is active, a sleep inhibitor keeps the host awake and a background monitor samples available host memory. If free memory drops below 1024 MiB (`PX_MONITOR_HOST_FREE_MIB`), the monitor tears the cluster down and the active run exits 3 with `breach.tsv`.
- **A new shell.** Re-run the shell setup commands and redefine the guide's shell variables. Lost handles can be recovered from the `run <id> in <dir>` line logged by `px-run`: both `px-bundle` and `px-report` accept a run ID in place of a path, and when invoked without a bundle operand, `px-report`, `px-bundle validate`, `metrics`, and `verdicts` automatically inspect the newest finished bundle.
- **A failed run.** Run `px-report "$RUN"` and follow [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).
- **Disk.** Run bundles, suite sessions, and analysis outputs remain under `$PX_OUT/runs`, `$PX_OUT/sessions`, and `$PX_OUT/analysis` until deleted; archive the bundles supporting any claim before pruning them. Remove temporary images built under custom tags with `docker image rm TAG`.

## Out of scope

- These guides use the Docker Compose backend, though most workflows also run on a local k3d cluster (`--backend k8s`); see [Kubernetes (local k3d)](../../README.md#kubernetes-local-k3d) and [backends.md](../backends.md).
- Fault injection is limited to process termination, signal delivery, and service restarts. The `px-run --disrupt` option kills only a RegionServer, while other roles are disrupted via planned `px-cluster` actions (see [Check that a change survives faults and restarts under load](survive-faults-and-restarts.md)). Network partitions, synthetic latency injection, and full-disk faults are not covered.
- Every client runs inside the cluster's `client-0` or `tooling-0` container rather than directly on the host. The only exceptions are Pherf's offline modes (`-validate`, `-analyze`), which run on the host using the JDK and class path recorded by `px-cluster build` in `$PX_OUT/build/phoenix/build.tsv`.
- Neither the Phoenix Query Server nor the thin driver is provisioned, and MapReduce bulk loading (`CsvBulkLoadTool`) is not covered.

## Extending the harness

Package any new workload, cluster check, threshold, dataset, or suite as a plug-in (a directory containing a `plugin.env` manifest) so it can be added without modifying the harness core. Pherf extensions (value providers, report sections, metrics sinks, or generators) are covered in [Pherf's extension guide][p07].

- Plug-in discovery scans `dev/harness/plugins/` and `PX_PLUGIN_DIRS`, enabling only the plug-in IDs listed in `PX_PLUGINS` in that exact order. An unknown or conflicting ID causes the command to fail with exit code 2.
- The manifest defines `PX_PLUGIN_ID` and `PX_PLUGIN_CONTRACT=1`, and may optionally specify `PX_PLUGIN_DRIVER` (for a six-verb driver), `PX_PLUGIN_HOOKS`, role resource sizes, and JVM options.
- Nine lifecycle hooks are supported: `image-check`, `conf-overlay`, `jvm-opts`, `fetch-data`, `pre-workload`, `post-workload`, `collect`, `suites`, and `thresholds`. Custom check scripts under `checks/` run after the built-in checks, and `dev/harness/plugins/example` exercises all nine hooks.
- Build the container image with the same `PX_PLUGINS` list used at runtime, and enable identical plug-ins on both sides of any comparison because a plug-in that alters a role size changes the sizing digest.

See [PLUGINS.md](../PLUGINS.md) for the plug-in contract and a full walkthrough, [driver-contract.md](../driver-contract.md) for the six driver verbs, and [bundle-format.md](../bundle-format.md) for the check and threshold specifications.

### Contributor gates

Every change under `dev/harness` must pass the following offline checks before review:

- Run `dev/harness/test/run-tests.sh` to execute the offline self-test suite, which requires no container runtime, network access, or Maven build, takes about 24 minutes, and prints `# N assertions, all passed` on its final line.
- Run `shellcheck` across all harness shell scripts, tracked or untracked (lint external plug-ins separately):

  ```sh
  git ls-files -co --exclude-standard dev/harness |
    xargs awk 'FNR == 1 && /^#!.*sh/ { print FILENAME }' | xargs shellcheck -x
  ```

  Silent completion indicates a clean pass.
- Run `mvn -N spotless:check` and `mvn -N apache-rat:check` from the repository root.
- Document every shell function with a `##` shelldoc comment of one to three lines containing `@description` and an `@return` clause listing every exit code (the `sb_*` functions may also include `@param` lines).
- Register any new `PX_*` variable names in `dev/harness/lib/varnames.txt`, because `--strict` refuses unregistered variables.
- Keep every tracked line under `dev/harness` within 100 characters, except for the digest pins in `docker/versions.env` and Markdown table rows.
- Include the ASF license header on new files, avoid hard-coded home paths, and keep all container runtime calls inside the backend modules.
- Do not add Java source files under `dev/`, and do not edit files under `bin/`, `lib/`, or `suites/` in a plug-in-only change.

## Writing a guide

Every guide in this directory follows the same task structure and conventions below so readers can move between guides without relearning the layout.

### Command style

- **Help order.** Order command arguments as `CMD SUBCOMMAND [OPERAND...] [option...]`, matching the synopsis printed by `--help`, and place driver arguments last after `--`. Use long options except for `-e` (for example, write `--dry-run` rather than `-n`).
- **No exit echoes.** Because a failing harness command ends standard error with a single `(exit N, name)` line, guides do not append `echo $?` to harness invocations. A non-harness command whose exit status is being checked (such as invoking Pherf directly or running `diff`) may be followed by `echo "exit=$?"`.
- **Set once.** Specify the execution class and configuration overrides only at `up`, using a consistent flag style (`-e NAME=VALUE` or `--config FILE`), without inline environment prefixes or `export`/`unset` pairs.
- **Captured handles.** Capture output paths directly (using `RUN="$(px-run ...)"`, column 7 of a `px-suite` test row, or the final column of a `result` row) instead of listing `$PX_OUT` to locate the latest run.
- **Front doors only.** Invoke only the public CLI commands (`px-cluster`, `px-run`, `px-suite`, `px-pherf`, `px-collect`, `px-bundle`, and `px-report`), not internal scripts under `scripts/`. Inspect verdicts with `px-bundle verdicts` or `px-report` and read metrics with `px-bundle metrics`; read a bundle file directly only when no CLI subcommand covers it (for example `jmx/counters.tsv` or a `psql` `out/run-N.out` file).
- **The host JDK.** Resolve any host-side JDK tool from the build record rather than from `PATH` by setting `B="$PX_OUT/build/phoenix/build.tsv"` and then `JAVA="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"`.

### Transcripts and provenance

- Place commands and their outputs in separate code fences (`sh` followed by `text`) so command blocks can be copied cleanly.
- Display only the output rows needed for the step, using `...` for omitted output. Preserve column order and field names as the tools print them, align tab separated columns with spaces, and shorten log prefixes to `... INFO  px-x:` and paths to `.../phoenix-harness/...`.
- Keep every line, including lines inside code fences, within 100 characters (enforced by the self-test suite, with table rows exempt); wrap longer output lines and note once that they have been wrapped for display.
- Link to other guides by their full title and file name only, not by legacy short identifiers.
- Note output provenance explicitly in each guide: offline outputs are captured from real runs, while live cluster outputs are synthesized from earlier reference runs.

Offline command outputs in this guide are captured from real runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until run on a host of that size.

[pherf-index]: ../../../../phoenix-pherf/docs/howto/README.md
[p02]: ../../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md
[p06]: ../../../../phoenix-pherf/docs/howto/06-results-verdict-and-analysis.md
[p07]: ../../../../phoenix-pherf/docs/howto/07-extending-pherf.md
[pherf-readme]: ../../../../phoenix-pherf/README.md
[latency]: ../../../../phoenix-pherf/LATENCY.md
[verdict]: ../../../../phoenix-pherf/VERDICT.md
[analysis]: ../../../../phoenix-pherf/ANALYSIS.md
[d-index]: ../../../../phoenix-pherf-distributed/docs/howto/README.md
[d01]: ../../../../phoenix-pherf-distributed/docs/howto/01-standalone-fleet-and-rest-api.md
[d02]: ../../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md
