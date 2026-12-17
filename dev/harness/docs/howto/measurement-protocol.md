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

# Plan a trustworthy measurement

Every load test produces a number, whether you are checking if a change speeds up a query, measuring the write cost of a secondary index, or verifying that a cluster can sustain a customer's p99 target at 2,000 operations/s. That number becomes useful evidence for a reviewer, a customer, or a design decision only when you state up front what question the test answers, what inputs were held constant, what sources of noise were controlled, and what conditions invalidate the run. Every task guide follows this protocol and links here for the rationale; committers reviewing a performance claim can use the checklist at the end of this page. [Load and latency concepts](load-and-latency-concepts.md) defines service time, response time, coordinated omission, and the knee; this guide covers experimental design.

Outputs from commands that require no running cluster are real; the single live output is synthesized from prior runs on the 24 GiB reference host and rescaled to the three-node topology, and the 48 GiB figures remain estimates until runs are executed on that host.

## State the question

Write down the question before the first run by naming one workload, one metric, one baseline, and one numeric decision threshold. For example: "With the point-lookup workload at 2,000 operations per second on the default three-node cluster, does my change raise read p99 response time by more than 10% over the main branch?" Here the null hypothesis is that read p99 does not rise by more than 10%, and the experiment tests whether the data refutes it. Without a threshold set in advance, no outcome is decisive, and changing two variables at once (such as a new build and a new configuration) confounds the result so the effect cannot be attributed to a single cause. To support an equivalence claim ("no worse than 10%"), the entire confidence interval must stay inside the threshold in the adverse direction, rather than simply observing that no regression was flagged (see [Replicates](#replicates)).

## Topology and sizing

Across both run classes, the default topology has three DataNodes, three RegionServers, and an HDFS replication factor of 3, along with one ZooKeeper, one NameNode, one HBase Master, the workload client, and the tooling and one-shot setup containers (with no Secondary NameNode). A three-node footprint is the smallest cluster that exercises the distributed behavior a single server hides: replica placement and the three-DataNode write pipeline for every WAL and HFile, region distribution (and resulting load and skew) across servers, and single-node loss, where two RegionServers continue hosting all regions and HDFS keeps two copies of every block (see [Survive faults and restarts](survive-faults-and-restarts.md) for RegionServer loss under load). Measurements from a single RegionServer characterize one server rather than a distributed cluster, so one-node shapes are used only for microbenchmarks. Constrained hosts scale down heap sizes and offered load rather than reducing node counts; larger hosts scale up heaps, concurrency, and data volume.

The harness has no default sizing. Every command that renders or brings up a cluster takes one host file, and the host file sets the memory of every role. The small host file (`--config dev/harness/docker/env/host-24g.env`) targets a machine with up to 32 GiB of RAM running a 24 GiB container engine: ZooKeeper, the DataNodes, the HBase Master, and the YARN roles run with 512 MiB heaps, the NameNode uses 1 GiB, and the RegionServers and workload client split the remaining capacity. The default shape leaves about 4 GiB of spare memory on Compose, so close other applications that use much memory on the host (the host monitor tears down the cluster automatically if free host memory drops below 1024 MiB).

The large host file (`--config dev/harness/docker/env/host-48g.env`) targets a 64 GiB machine with a 48 GiB container engine: every supporting role gets a 1 GiB heap, the RegionServers and client get larger allocations, and either the fleet tier or the YARN tier fits on both backends. Its memory totals remain estimates until a run on that host records the engine's reported memory. See [Running on the large host](harness-tools-and-bundles.md#running-on-the-large-host) for instructions.

YARN stays disabled unless a scenario needs it: the service is rendered only when `-e PX_YARN=1` is passed at bring-up, its containers stay stopped until a step starts the yarn group, and a suite that declares `requires: yarn` on a cluster rendered without YARN fails rather than rendering YARN on the fly (see [YARN on demand](harness-tools-and-bundles.md#yarn-on-demand)). Both run classes take their sizing from the host file and differ only in their active collectors, the quiet-host gate, and timing authority (see [The authority rule](#the-authority-rule)).

### Pick the shape

RegionServer and client memory allocations are sized for each shape to fit within the budget left by the supporting roles. Pick the shape (a host file plus any `-e` settings) that matches your task, and keep that same shape across all runs you compare:

| Shape | Configuration | DN / RS / RF | RegionServer | Client | Use it for |
|---|---|---|---|---|---|
| Single client, small host | `--config dev/harness/docker/env/host-24g.env` | 3 / 3 / 3 | 2048 (1280 heap) | 2048 (1536 heap) | most tasks: smoke, A/B, SLA, root cause |
| Fleet or YARN, small host | `--config dev/harness/docker/env/host-24g.env`, then `-e PX_PHERF=1` or `-e PX_YARN=1` | 3 / 3 / 3 | 2048 (1280 heap) | 2048 (1536 heap) | one on-demand group on Compose: the Distributed Pherf fleet (controller 1024, two agents of 1536) or YARN |
| Large host | `--config dev/harness/docker/env/host-48g.env` | 3 / 3 / 3 | 6400 (4352 heap) | 4096 (3072 heap) | more concurrency and data; fleet agents 2048 each, YARN NodeManager capacity 3072 |
| One node | either host file, then `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1` | 1 / 1 / 1 | the host file's size | the host file's size | one code path or one setting only |

The two on-demand service groups never fit together, not even on the large host (together they would need 46336 MiB against an estimated 43905 MiB budget). On px-k3d (the local Kubernetes backend), neither group fits with the small host file, even a fleet of one agent (see [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier)). A scale out curve sets `-e PX_RS_COUNT=N` for N = 1, 3, and 5. With the small host file, N = 5 fits only on Compose. With the large host file, five RegionServers need smaller RegionServer values (see [Find the throughput limit](find-the-throughput-limit.md)). Because a single-client Pherf run holds about 1.5 KB of client heap per operation, the 1536 MiB client heap of the small host file fits roughly one million operations per run, and the 3072 MiB client heap of the large host file holds about two million (on the fleet tier, the agents rather than the client drive the workload). Size the run or cluster shape so the client does not become the bottleneck. Full allocation tables, total and spare budgets per shape, k3d memory budgets, and the fit arithmetic are in [The host memory check](../../README.md#the-host-memory-check).

Cluster rendering works offline without a running cluster. The per-service table below shows the resource allocations that the default shape assigns to each role:

```sh
px-cluster render --class measurement --config dev/harness/docker/env/host-24g.env --dry-run
```

```text
# service role index group start mem_limit_mib heap_mib direct_mib jdk
zookeeper-0     zookeeper     0      768   512   64   17
namenode-0      namenode      0      1536  1024  64   17
datanode-0      datanode      0      1024  512   128  17
datanode-1      datanode      1      1024  512   128  17
datanode-2      datanode      2      1024  512   128  17
hbase-master-0  hbase-master  0      1024  512   128  17
regionserver-0  regionserver  0      2048  1280  256  17
regionserver-1  regionserver  1      2048  1280  256  17
regionserver-2  regionserver  2      2048  1280  256  17
client-0        client        0      2048  1536  128  17
tooling-0       tooling       0      512   256   64   17
setup-0         setup         0      512   256   64   17
```

The numeric columns show the container memory limit, the fixed JVM heap (`-Xms` equals `-Xmx` so the heap never resizes during a run), and the direct-memory limit, all in MiB. Across all services, container limits total 15616 MiB against the 19905 MiB ceiling that preflight allows on a 24 GiB engine. Running `px-cluster up --dry-run` with the same options runs the read-only preflight check, where the `memory_fit` row shows whether the shape fits within your container engine.

### The one node shape

Passing `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1` scales the topology down to one DataNode and one RegionServer with an HDFS replication factor of 1. These settings do not change memory values, so each server keeps the allocation of the host file. The metrics of each server then remain comparable with the default shape. The rendered `hbase-site.xml` binds both `hbase.regionserver.hlog.replication` and `hbase.regionserver.hlog.tolerable.lowreplication` to the HDFS replication factor, so on a single DataNode the WAL writes through a single-node pipeline and never triggers a log roll for a missing replica (the first property sets WAL file replication for both WAL providers; the second sets the low-replication roll threshold read by FSHLog). Use this shape only for microbenchmarks that isolate one code path or one setting, and never for stability, SLA, or scale claims, since replica placement, region distribution, and node-loss dynamics are absent.

### Compare within one sizing digest

Timing comparisons are valid only across runs that share a sizing digest. Every rendered cluster writes its sizing specification to `cluster/sizing.tsv` inside the bundle (recording the backend, each role's instance count and memory limits, the replication factor, HBase heap fractions, and YARN allocations when YARN is rendered), and the bundle manifest stores the hash in its `sizing` field. JDK versions and component releases are excluded from this digest because comparing them is often the point of the experiment; collector selections and the quiet-host gate are excluded because they control run execution rather than cluster geometry. The digest also covers the name of the host file, so the two host files give different digests. A departure from the host file is not contamination: the harness records the overridden variable names and the resulting digest, and `px-bundle analyze` demotes any timing comparison across mismatched digests to `ADVISORY`. The validation and measurement classes for a given shape produce the same sizing digest (mismatched run classes are enforced separately, as the analyzer refuses to compare sets from different run classes), while picking the other host file, passing any `-e` sizing override, or enabling the fleet or YARN tier produces a different digest. Use the same cluster shape, host file, and flags for both sides of an A/B test. Do the same for the ladder of one client and the ladder of the fleet when you check for a client bound. A traced cluster has its own sizing digest, because the trace server and the agent memory change the rendered sizing. Compare timing only within one digest and one set of contamination tags. To compare a single client against the fleet, run both workloads against one cluster rendered with the fleet tier enabled. As shown in [A/B test a change](ab-test-a-change.md), running `px-bundle analyze` across replicate sets with different cluster shapes still reports the regressions, but demotes their verdict:

```text
pherf.analysis.count_parity  PASS      count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    ADVISORY  duration  pherf  2 regression(s) of 9 metric(s);
  worst: response:ab:get steady p99Us +21.4% [+15.2%, +28.9%];
  timing is not authoritative: the replicates ran different sizings:
  baseline/r1 a0e42d703242fa51 (measurement compose 15616 MiB),
  candidate/r1 588e8be31881380d (measurement compose 15616 MiB)
result  ADVISORY  0  .../analysis/20261129T101544Z-q7c2/RESULTS/ANALYSIS_20261129T101544Z-q7c2.json
```

In actual output, the `pherf.analysis.regression` entry is a single line, wrapped above for readability.

## Controls

Keep every input fixed except the single variable under test, and verify after the run that all controls held by checking [the result bundle](../bundle-format.md), which records each parameter:

| Control | Where the bundle records it |
|---|---|
| Version set: HBase profile, HBase, Hadoop, ZooKeeper, JDKs | `cluster/topology.env` |
| The image of each instance | `cluster/images.tsv`, `manifest.json` |
| The run class | `run-record.tsv` (`run` row), manifest `run.class` |
| Role counts, HDFS replication, YARN | `cluster/topology.env` |
| The sizing of each role and its digest | `cluster/sizing.tsv`, `cluster/services.tsv`, manifest `sizing` |
| The collectors | `metrics/index.tsv` and the `collector.<name>` verdict rows |
| The thresholds of the checks | `thresholds.properties` |
| Scenario, rates, durations, seeds | your scenario and suite files: keep them with the bundles |

Enable the same collector set on both sides of a comparison, because active collectors use CPU and memory inside the measured JVMs. By default, the measurement class enables the six collectors of `all` (`profile`, `jfr`, `hiccup`, `host`, `container`, and `jmx`). Passing `-e PX_COLLECTORS=none` on both sides runs a comparison without collector overhead. The same collector set includes `trace`. A traced cluster contaminates every measurement run (see [Contamination tags](#contamination-tags)), so both sides of a timing comparison run untraced.

## Noise sources

Even when the code under test is unchanged, several host and runtime factors can affect timing measurements:

* Concurrent host activity, such as browsers, builds, background indexers, or another container runtime, competes for CPU and memory.
* The container engine can asynchronously reclaim virtual machine memory between cluster lifecycles.
* Host power management and thermal state can shift clock speeds; the harness keeps the host awake while a cluster is up, but cannot prevent thermal throttling.
* JVM warmup effects, including JIT compilation, class loading, initial connection setup, and cold block or region-location caches, skew early latencies (see [Warmup and the connection cache](#warmup-and-the-connection-cache)).
* Background storage work, including memstore flushes, HFile compactions, region splits, and region balancer moves, introduces periodic spikes.
* Garbage collection pauses in both the client and server JVMs delay requests.
* Load generator behavior can distort measurements: a closed-loop generator hides queueing delay (see [coordinated omission](load-and-latency-concepts.md#coordinated-omission)), and a single client JVM can become the throughput bottleneck (see [Load and latency concepts](load-and-latency-concepts.md#client-bound-or-cluster-bound)). A Distributed Pherf fleet splits the target arrival rate across multiple agents and merges their latency histograms (see [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier)).
* Because all three RegionServers share the same physical CPUs and disks on a single host, adding server instances adds JVMs and RPC handlers rather than physical hardware. The harness therefore tests how Phoenix and HBase distribute work across nodes rather than measuring the raw hardware capacity of a multi-machine cluster.

The harness limits external host contention with the quiet-host gate and surfaces GC pauses and runtime stalls through its collectors (see [Root-cause a latency miss](root-cause-a-latency-miss.md)). You are still responsible for configuring enough warmup, choosing a steady window long enough to cover background maintenance work, and running enough replicates.

## Run classes

Every run declares one of two run classes (`dev/harness/docker/env/class-validation.env` and `class-measurement.env`), which are preset configurations rather than separate code paths. The validation class checks that a build and workload behave correctly: it disables telemetry collectors and the quiet-host gate, treats all timing verdicts as `ADVISORY`, and enforces authoritative verdicts for row counts and functional checks. The measurement class is for timing evidence: it enables the six collectors of `all`, enforces a quiet-host gate that waits up to 300 s for host load to settle, and checks preflight hardware minimums of 8 processors and 20 GiB of free disk space under `$PX_OUT`. Both classes capture complete HDR histograms, produce bundles with the same layout, and take the same topology and sizing from the host file (see [Topology and sizing](#topology-and-sizing)). Use the validation class while iterating and the measurement class for runs that back a performance claim.

## The authority rule

Every verdict belongs to one of four classes: `count`, `share`, `duration`, or `none` (functional checks). Verdicts of class `count`, `share`, and `none` are authoritative on every run regardless of run class. A failing `duration` verdict is demoted to `ADVISORY` unless the run used the measurement class, passed the quiet-host check, and showed no resource exhaustion in its post-run resource audit (`cluster.resources`). Cross-run timing comparisons are authoritative only when all compared runs share a sizing digest. The `px-report` tool enforces this rule, and each emitted metric record includes its run class and any contamination tags so a validation run cannot be mistaken for an authoritative timing baseline. In practice, a validation run fails on a missing row but not on a slow query, while a measurement run on a busy or resource-starved host still records latency distributions for inspection without acting as a pass/fail gate.

### The quiet-host gate

Between the `validate` and `prepare` phases, `px-run` checks the host's one-minute load average as a percentage of available processor cores against a 25% ceiling. Under the measurement class, the gate polls for up to 300 s waiting for load to drop and exits with code 4 if the host stays busy. Under the validation class, no load sample is taken and every run gets the `quiet-host` contamination tag. Because this gate samples host load only once before the workload starts, proving that the host stayed quiet throughout the run requires keeping the `host` collector enabled and checking its samples across the steady window. See [Host safety](../../README.md#host-safety) for configuration options and gate states.

### Contamination tags

A contamination tag marks a run's latency and throughput metrics as unsuitable for backing a timing claim. `px-run` writes one `contamination` row in the run record for each cause and records active tags in the manifest's `quiet_host.tags` array:

* `quiet-host`: The quiet-host gate was disabled or host load exceeded the permitted threshold.
* `dedicated-node`: The run targeted a remote Kubernetes cluster that does not declare dedicated workload nodes.
* `sizing`: Following workload completion on a measurement run, the `cluster.resources` audit detected an out-of-memory kill, container memory consumption reaching its limit, a full garbage collection or evacuation failure, or CPU utilization at or above 90%, or could not verify resource headroom because the required collector evidence was missing.
* `trace`: A measurement run ran on a cluster deployed with `PX_TRACE=1`. The trace agents run in the HBase servers, and in the Pherf agents of a fleet tier, whether or not the run collects traces, and the trace store runs on the cluster unless it is external. When the run collected traces, the text also names the sampling ratio. A run that collects `trace` together with `profile` or `jfr` also records the plan row `collect_confound`, because the samples then include the tracer overhead. When the reset of the Pherf agents to ratio 0 fails before the run, the text also says that the fleet can still sample at the ratio of an earlier run. A traced request that the harness skipped at bring up gives an untraced cluster, which has no tag and the sizing digest of an untraced cluster.

Using a non-default cluster sizing does not add a contamination tag; it produces a different sizing digest (see [Compare within one sizing digest](#compare-within-one-sizing-digest)).

## Warmup and the connection cache

The first requests against a fresh cluster pay one-time cold-start costs (class loading, initial socket and connection setup, system catalog lookups, and region-location discovery) that must stay out of the steady measurement window. Setting `warmupExecutions="K"` on a Pherf query set runs K unmeasured iterations of each query on each worker thread before measurement begins, and passing `-connectionCache` pools and reuses idle JDBC connections up to the `pherf.default.threadpool` limit (default 10) so measured operations do not include connection setup time. Harness workload drivers record measured operations only inside a `steady@<name>` phase window; [LATENCY.md](../../../../phoenix-pherf/LATENCY.md) explains how `warmup` keys are kept separate from `steady` keys.

A handful of warmup iterations removes one-time initialization costs, but is not enough to bring client and server JIT compilation to steady state. Find the needed warmup length from an exploratory run's interval log by checking when interval p50 and p90 stop dropping (see [Iterate on a scenario](iterate-on-a-scenario.md)), then raise `warmupExecutions` or prepend a separate warmup query set with its own query ID. Do not reuse the first stage of the measured query set as warmup, because its samples are merged into the same `steady` metric keys.

## Replicates

A single run is one sample. Run at least 3 replicates per side for standard comparisons, and at least 5 replicates per side for an automated gate (such as release qualification or CI). `px-bundle analyze` reduces each replicate to one summary value per metric and compares the medians of the two sets with a seeded bootstrap confidence interval (10,000 resamples at 95% confidence, base seed 8070; see [Pherf offline analysis](../../../../phoenix-pherf/ANALYSIS.md)). A metric is flagged as a regression when its median shifts by more than 10% in the adverse direction and the bootstrap confidence interval excludes zero in that direction. A regression produces `FAIL` only when both sets have at least 3 replicates and every replicate has authoritative timing; otherwise it is demoted to `ADVISORY`. The analyzer also refuses to compare replicate sets from different run classes (`px-bundle analyze` exits with code 2). Check count parity first: in a deterministic scenario, every replicate must execute the same operation counts, because a candidate build that silently drops work can look faster (`pherf.analysis.count_parity`).

| Unit | What it captures | When to use it |
|---|---|---|
| Runs on one kept cluster | Run-to-run noise only | Cheap exploration of workload or client-side changes; a `FAIL` is only a lead |
| A fresh cluster per run | Adds bring-up: region placement and cold JVMs | Required to compare two builds, because each build is its own image |
| Alternating sides A B A B | Also spreads host drift over both sides | The default for any claim |

Two independent sets of 3 samples from the same distribution fail to overlap in one direction with probability 1/20. When checking around 10 metrics near the 10% threshold without multiple-comparison correction, a 3-against-3 comparison of identical builds flags a false-positive regression about 40% of the time; increasing to 5 against 5 drops that rate to about 4%. Always run an A/A comparison between two replicate sets of the same build before running an A/B test. The A/A analysis should report zero regressions, and its percentage deltas set your empirical noise floor: any A/B delta within the A/A noise floor cannot be claimed as a real effect. Because the analyzer's regression threshold is fixed at 10%, this protocol cannot support a claimed change of 10% or less. An equivalence claim ("no worse than 10%") holds only when the metric is classified as `unchanged` and its confidence bound in the adverse direction stays inside the 10% margin: `ciHighPct` below +10% for latency metrics, and `ciLowPct` above -10% for throughput (`opsPerSec`). [A/B test a change](ab-test-a-change.md) walks through this workflow end to end.

## Reproducibility inputs

* Record the component version set and its artifact download pins (the repository commits SHA-512 pins for the default HBase and Hadoop distributions; see [Pinned downloads](../../README.md#pinned-downloads) for pinning alternate component versions and base container images).
* Keep the container image identities, including `PX_IMAGE_TAG` and the per-instance image digests recorded in `cluster/images.tsv`.
* Record the random seeds used for open-loop arrival schedules and co-generated datasets.
* Archive the complete result bundle directory under `$PX_OUT/runs/<run-id>`.

## What invalidates a result

Any of the following invalidates a run or cross-run comparison for backing a performance claim:

* Any contamination tag invalidates a timing or throughput claim.
* Running under the validation run class invalidates any timing claim.
* An unplanned container restart, process exit, or OOM kill during the run invalidates the execution (`px-run` aborts with exit code 3 and records the affected instance in the manifest's `anomaly` field).
* Mismatched record or operation counts across replicates of a deterministic workload invalidate the comparison.
* Mismatched controls between the compared sides (version set, container images, sizing digest, cluster topology, or enabled collectors, `trace` included) invalidate the comparison.
* Including warmup activity in the measured window, or running a steady window too short to cover background flushes and compactions, invalidates the measurement.
* Using an open-loop rate step shorter than multiple client queue drain intervals hides overload (for example, at 90% attainment, a 2.5 s step hides a 10% overload as a 250 ms queue backlog; always use rate steps of at least 60 s).
* Reporting closed-loop latency figures as end-user response times invalidates the claim (see [coordinated omission](load-and-latency-concepts.md#coordinated-omission)).
* Client-side saturation, shown by a failing `pherf.health.client_pool` or `pherf.health.saturation` verdict, invalidates the offered load (see [Pherf results, verdicts and analysis][pherf-results]).
* Reporting a microbenchmark result obtained with the one node shape as a cluster-wide, stability, SLA, or scalability claim is invalid.
* Collecting fewer than 3 replicates per side, or seeing a bootstrap confidence interval for the difference that spans zero, invalidates the statistical claim.

## Committer review checklist

Use this checklist when reviewing a performance claim in a JIRA ticket or pull request, and ask for the complete result bundles rather than accepting a text summary alone.

1. Both comparison sets ran under the measurement class (`run.class`) with zero contamination tags (`quiet_host.tags` is empty) and share the same sizing digest (`sizing.digest`).
2. The question and decision threshold were set before running the tests, and the claimed effect exceeds 10%.
3. Each side includes at least 3 replicates (or 5 replicates for an automated gate), run in interleaved order on fresh clusters whenever comparing different builds, with a clean A/A baseline comparison.
4. The bootstrap confidence interval (`ciLowPct`, `ciHighPct`) excludes zero in the claimed direction; for an equivalence claim, `ciHighPct` stays below +10% for latency metrics or `ciLowPct` stays above -10% for throughput (`opsPerSec`).
5. The `pherf.analysis.count_parity` verdict reports PASS.
6. The component version set, container images (apart from the build under test), enabled collectors, workload scenario, and random seeds match across both sides.
7. The target load was delivered: both `pherf.health.attainment` and `pherf.health.saturation` report PASS on every replicate, and the client was shown not to be the bottleneck.
8. Any latency claims use the `response:` metric keys from an open-loop workload, backed by at least 10 / (1 - q) recorded samples for each claimed percentile q (at least 1,000 samples for p99) collected over a steady window of at least 60 s.
9. The cluster topology matches the scope of the claim: a cluster-level claim uses the three-node topology rather than the one node shape.
10. Every result bundle is archived and passes `px-bundle validate`.

Treat any submission that fails item 1 as an exploratory lead that needs a proper measurement run on a quiet host, not as a reportable result.

### Fleet runs

A performance claim from a Distributed Pherf fleet ([First fleet run][first-fleet]) must also meet these criteria:

* Both `pherf.fleet.agents` and `pherf.fleet.telemetry` report PASS.
* `pherf.fleet.start_skew` reports PASS (within the 50 ms bound), and the observed start skew is negligible compared to the steady measurement window.
* Reported latency percentiles come from the merged fleet histogram report rather than averaging per-agent percentile summaries.
* Even the slowest agent in the fleet reports `dropped 0` and achieves full rate attainment.
* The fleet tier itself is not the throughput bottleneck (shown either through per-operation CPU utilization and headroom metrics, or by comparing one agent against two agents at the same aggregate arrival rate and observing unchanged server-side service times).

## See also

* [the HOWTO hub](README.md): Provides the task reading map, shared environment setup, and cluster lifecycle rules.
* [Load and latency concepts](load-and-latency-concepts.md): Explains service time, response time, coordinated omission, and the throughput knee.
* [Harness tools and bundles](harness-tools-and-bundles.md): Covers harness CLI commands, bundle management, and on-demand service tiers.
* [A/B test a change](ab-test-a-change.md): Details interleaved replicates, A/A noise-floor calibration, and `px-bundle analyze`.
* [Quantify the cost of a change](quantify-the-cost-of-a-change.md): Explains how to measure feature and secondary index overhead.
* [Find the throughput limit](find-the-throughput-limit.md): Covers open-loop rate sweeps and the RegionServer scale-out curve.
* [Trace a workload](trace-a-workload.md): Explains how traces show where single requests spend their time, and why traced timing needs an untraced A/B run.
* [the harness README](../../README.md): Documents configuration precedence, host safety mechanisms, and the host memory fit check.
* [the result bundle](../bundle-format.md): Specifies the manifest schema, metric records, and verdict merging rules.
* [Pherf offline analysis](../../../../phoenix-pherf/ANALYSIS.md): Describes the replicate bootstrap statistical methodology.
* [the Pherf health verdict](../../../../phoenix-pherf/VERDICT.md): Defines rate attainment and client saturation checks.

[first-fleet]: ../../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md
[pherf-results]: ../../../../phoenix-pherf/docs/howto/06-results-verdict-and-analysis.md
