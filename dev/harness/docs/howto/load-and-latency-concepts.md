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

# Load and latency concepts

This document explains the load and latency metrics reported by the harness so that Phoenix developers can judge whether a measurement answers an operational question (for example, whether a workload holds p99 under 50 ms at 2000 ops/s, and where time is spent if it does not). The task guides reference these concepts. Experimental design rules (addressing one question at a time, baselines, run classes, replicates, and authority) are covered in [Plan a trustworthy measurement](measurement-protocol.md), while commands, bundles, verdicts, and exit codes are documented in [Harness tools and bundles](harness-tools-and-bundles.md). Worked examples are computed analytically, while empirical figures are synthesized from earlier runs on the 24 GiB reference host and rescaled to the default topology of three DataNodes and three RegionServers.

## Closed loop and open loop

In a closed-loop generator, each operation starts only after the previous one completes. Because any cluster slowdown throttles the generated load along with it, a closed loop cannot evaluate a fixed target arrival rate. Validating a user-facing latency guarantee (such as an SLA or a tail-latency check) requires an open-loop configuration (`<openLoop>`), where `concurrency` sets both the worker thread count and the dispatch queue capacity bound, while stages define the arrival-rate trajectory (flat, stepped, ramp, or pause).
| run | offered rate | service p50 / p99 (query:) | response p50 / p99 (response:) | attainment |
|---|---|---|---|---|
| closed loop, 1 worker | none (set by the cluster: about 430/s) | 2.2 ms / 4.0 ms | not recorded | not graded (SKIP) |
| open loop, half the capacity | 215/s | 1.9 ms / 4.3 ms | 2.8 ms / 4.9 ms | 100.0% |
| open loop, three times the capacity, 10 s | 1290/s | 1.1 ms / 3.7 ms | 3.7 s / 6.8 s | 60.4% |

At half of cluster capacity, response time closely tracks service time; at three times capacity, response time escalates to several seconds behind an accumulating dispatch queue, whereas a closed-loop run records no response-time metric at all. A `UNIFORM` arrival process spaces operations at even intervals, whereas `POISSON` (configured with a deterministic `seed`) generates random arrival bursts characteristic of independent clients and elevates tail latency at the same mean rate (raising response p99 from 7.6 ms to 10.9 ms within the same run), so any performance claim must state its arrival process. See [Open loop query sets](../../../../phoenix-pherf/README.md#open-loop-query-sets) and [Open-loop profiles and mixes](../../../../phoenix-pherf/docs/howto/03-open-loop-profiles-and-mixes.md).

## Service time and response time

Service time measures the interval from the moment a worker thread begins executing an operation until the final row is consumed; response time measures the interval from the scheduled arrival timestamp until that final row is consumed (the sum of scheduling lag and service time, where the difference represents queueing delay).

```text
intended arrival      worker takes it                 last row
      |------- lag (queue) -------|------- service time -------|
      |<------------------------ response time --------------->|
```

Because external callers experience full response time, evaluate user-facing latency claims against `response:<scenario>:<id>` (recorded at anchor `op@response_<scenario>_<id>` during the open-loop `steady` phase only) and rely on `query:<scenario>:<id>` (along with `scan:` and `delete:`, at anchor `op@query_<scenario>_<id>`) to isolate the source of latency. When response time increases while service time remains constant, operations are queueing ahead of the worker pool due to an excessive arrival rate or a client bottleneck; when service time itself increases, individual requests are performing more work due to the code change or cluster contention. Both `pherf.health.tail_latency` and `steady.query_latency.p99_ms` evaluate the maximum p99 across the `query`, `scan`, `delete`, `response`, and `operation` metric keys, so the slower response key governs both. See [LATENCY.md](../../../../phoenix-pherf/LATENCY.md).

## Coordinated omission

When a server stalls, a closed-loop generator halts request dispatch until the blocked call returns, omitting the arrivals that independent clients would have submitted during the outage and recording only a single slow observation instead of hundreds. Consider an analytical example over a 60 s run at 100 ops/s with one worker, a 5 ms baseline service time, and a single 2 s server stall.
| | closed loop | open loop |
|---|---|---|
| samples recorded | 5801 | 6000 |
| samples slowed by the stall | 1 | 400 |
| p50 | 5 ms | 5 ms |
| p99 | 5 ms | 1.7 s |
| p99.9 | 5 ms | 2.0 s |
| max | 2.0 s | 2.0 s |

Although both loop modes observe the same 2.0 s maximum latency, only the open-loop schedule reveals that 400 operations were delayed and that the true p99 is 1.7 s rather than 5 ms: 200 scheduled arrivals accumulate during the 2 s stall, after which the worker drains the queue at 200 ops/s while new requests continue arriving at 100 ops/s, requiring an additional 2 s to clear the backlog. Even an open-loop test can hide stalls if misconfigured: setting `lagPolicy="DROP"` discards the most heavily delayed operations, and in a distributed fleet an agent failure or telemetry interruption produces a similar blind spot; always verify `dropped 0` in the saturation verdict row and confirm in fleet runs that both `pherf.fleet.agents` and `pherf.fleet.telemetry` report PASS. An unmitigated cold start within the measurement window produces a similar distortion: without a warmup phase, the initial second completed only 67 of 300 scheduled operations and interval maxima remained above 1 s for roughly 5 s while the resulting backlog drained, an artifact prevented by proper warmup (described below). For an analysis across a RegionServer termination, see [Survive faults and restarts](survive-faults-and-restarts.md).

## Offered rate, achieved rate and attainment

The offered rate is the target arrival rate specified by the scenario configuration, whereas the achieved rate measures actual completions/s, tracking the offered rate while the system operates below capacity and plateauing once capacity is exceeded and a backlog accumulates. The `pherf.health.attainment` metric is computed as `completed / scheduled * min(1, durationMs / elapsed)` (where elapsed time spans from the schedule start to the instant a worker last dequeued an operation, meaning dropped requests or backlogs that drain past the measurement window reduce attainment); below the 90% threshold (`pherf.verdict.attainment.minPct`), the execution reflects saturation and overload rather than steady performance at the requested rate.
| offered/s | completed | dropped | achieved/s | attainment | response p99 |
|---|---|---|---|---|---|
| 500 | 30000 | 0 | 500 | 100.0% | 3.0 ms |
| 1000 | 60000 | 0 | 1000 | 100.0% | 3.0 ms |
| 2000 | 120000 | 0 | 2000 | 100.0% | 4.9 ms |
| 4000 | 239781 | 219 | 3996 | 99.9% | 471 ms |
| 8000 | 391206 | 88794 | 6520 | 81.5% | 503 ms |

In this progression, achieved throughput matches the offered load through 4000 ops/s and then flattens near 6500 ops/s. Every query set records `pherf.schedule.scheduled`, `completed`, `late`, `dropped`, `aborted`, `max_queue_depth`, `max_in_flight`, and `max_drift_us` at the `schedule@<scenario>.<position>` anchor (`scheduled = completed + dropped + aborted`). The harness rule `steady.attainment` evaluates to SKIP for Pherf executions, because the Pherf-specific attainment row provides the authoritative grade. See [VERDICT.md](../../../../phoenix-pherf/VERDICT.md) and [LATENCY.md](../../../../phoenix-pherf/LATENCY.md).

## The knee

The knee of the latency curve is the highest flat-rate step that maintains at least 90% attainment, holds response p99 within the latency objective, and records `dropped` = 0 (because dropped requests artificially truncate the observed latency tail). Maximum sustainable throughput is defined as the achieved rate at this knee; at rates above the knee, the request backlog grows continuously throughout the step until queueing delay dominates total response time.

```text
response p99  |                     *------*
              |- - - - - - - - - - /- - - - - -  50 ms objective
              |*--------*---------'
              +------------------------------->  offered rate (ops/s)
                                2000 (knee) 4000
```

Evaluated against a 50 ms objective in the step ladder above, the knee lies at 2000 ops/s; the 4000 ops/s step is the first to fail (recording 219 dropped operations and a 471 ms response p99 even as service p99 holds near 3.3 ms), while the raw 8000 ops/s ceiling is not sustainable. By contrast, a continuous linear ramp first exhibits queueing near 5960 ops/s (well above the flat-step knee) because it dwells for only about 1 s at each rate level. Use a ramp only to position discrete step levels, and base capacity claims only on flat steps. Each step must run for many multiples of the queue drain interval and last long enough to include a memstore flush, which is why the task guides standardize on 60 s steps: at 90% attainment, a 2.5 s step masks a 10% overload as a 250 ms backlog. Always replicate the decisive step ([replicates](measurement-protocol.md#replicates)). See [Find the throughput limit](find-the-throughput-limit.md) for the complete procedure.

## Little's law

In a stable system that is not accumulating an unbounded backlog, the mean number of operations in flight obeys `L = λ * W` (the arrival rate multiplied by mean service time); across a pool of `c` workers, average thread utilization is `ρ = λ * W / c`, placing the pool's theoretical throughput ceiling at `c / W` ops/s (a rule of thumb based on averages, where transient peaks above the mean reflect arrival bursts rather than sustained saturation). This relationship is useful in two ways: estimating baseline capacity from a closed-loop measurement (`1 / 2.33 ms`, yielding about 430 ops/s in the first table), and diagnosing the bottleneck when the dispatch queue fills, where `ρ` approaching 1 implicates the worker pool or cluster while `ρ` remaining well below 1 alongside a full queue or growing lag implicates the client.
| offered/s | mean service | L (mean in flight) | rho (8 workers) | peak queue / in-flight | peak lag |
|---|---|---|---|---|---|
| 500 | 1.01 ms | 0.51 | 0.06 | 8 / 8 | 36 ms |
| 2000 | 0.81 ms | 1.62 | 0.20 | 8 / 8 | 28 ms |
| 4000 | 0.91 ms | 3.64 | 0.45 | 8 / 8 | 507 ms |

Here, `W` is obtained from `pherf.latency.mean_us` under the `op@query_...` anchor and `λ` is computed from `pherf.schedule.completed` divided by the step duration. At 4000 ops/s, the dispatch queue reaches its bound and peak lag exceeds 500 ms even though `ρ` is only 0.45; at that service time the worker pool could theoretically carry roughly 8800 ops/s, confirming that the client rather than the worker pool is the active bottleneck (detailed in the next section).

## Client-bound or cluster-bound

A client-side or host-level bottleneck reflects a limitation of the test harness environment rather than Phoenix itself: always report it as a measurement constraint and never tune Phoenix to compensate for it. The `pherf.health.saturation` rule evaluates peak scheduling lag against `pherf.verdict.lag.maxMs` (1000 ms) and, when reporting FAIL, attributes the cause to "the workers could not keep up" (dispatch queue reached its bound), "the workers were busy" (all worker threads in flight), or "the dispatcher was late" (at least one worker remained free), whereas a PASS row emits only the observed peak values. During a validation-class run, a failing saturation check is downgraded to `ADVISORY` with the noisy-host prefix; the emitted verdict row is a single line, wrapped below for readability:

```text
ADVISORY  noisy host (pherf.verdict.noisyHost): FAIL reads as ADVISORY;
  peak lag 1418.27 ms (scenario step query set 1), above 1000 ms;
  queue peak 3 of 8, below its bound; in-flight peak 7 of 8: the dispatcher was late;
  late 0, dropped 0
```

| bound | saturation row | rho | CPU | fleet check |
|---|---|---|---|---|
| client | "the dispatcher was late", or queue at its bound with rho well below 1 | well below 1 | client-0 several cores, RegionServers moderate | two agents restore attainment, service time unchanged |
| cluster | "the workers were busy", or queue at its bound with rho near 1 and service time grown | near 1 | RegionServers high (or one far above its peers), GC pauses in logs/gc/; client-0 moderate | two agents do not help, or help only while service time grows |
| host | either cause | any | every container moderate, host.load_pct.max near 100% | two agents on one host do not help |

Cross-check `container@<name>` `container.cpu_pct.mean` (where 100 equals one full processor core with no CPU quota across the entire `run` verb, and a single RegionServer running far above its peers indicates a hot region) against `collector@host` `host.load_pct.max`; in the excerpt below, `client-0` consumes roughly 2.5 cores while each RegionServer consumes roughly a quarter of a core, confirming that the execution is client-bound:

```text
container@client-0        container.cpu_pct.mean  251.37  %
container@regionserver-0  container.cpu_pct.mean  24.18   %
container@regionserver-1  container.cpu_pct.mean  22.91   %
container@regionserver-2  container.cpu_pct.mean  23.64   %
collector@host            host.load_pct.max       86      %
```

To verify a suspected client bottleneck experimentally, drive the same aggregate arrival rate (3000 ops/s) and total worker concurrency (8) first from a single agent and then split across two agents on the identical cluster shape. In a representative comparison, a single agent achieved 99.4% attainment with a 298 ms response p99, whereas two agents achieved 100.0% attainment with an 8.0 ms response p99 while service p99 remained essentially flat at 3.7 vs 3.6 ms: because attainment recovered completely without altering service time, the single client JVM was the bottleneck. If neither metric improves, the cluster or physical host is the limiting factor; if attainment recovers while service time increases, the cluster itself is approaching saturation. When co-located on a single machine, multiple agents still contend with cluster containers for physical processors, so a local fleet eliminates single-JVM bottlenecks without raising the host CPU ceiling. For closed-loop workloads, `pherf.health.client_pool` reports FAIL whenever a task waits for an available thread in `pherf.default.threadpool`; because this check relies on exact event counts rather than timing, it remains authoritative on any host. See [Find the throughput limit](find-the-throughput-limit.md), [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier), and [VERDICT.md](../../../../phoenix-pherf/VERDICT.md).

## LATE and DROP

Scheduling lag measures the delay between an operation's intended arrival timestamp and the moment a worker thread dequeues it; `maxLagMs` configures the scenario's per-operation lag tolerance (distinct from the verdict threshold `pherf.verdict.lag.maxMs`), while `lagPolicy` governs how late arrivals are handled:
| policy | what happens to a late arrival | counts | response tail | use it for |
|---|---|---|---|---|
| LATE (default) | runs; counted in late when maxLagMs is set and exceeded | completed = scheduled | complete: the backlog shows as response time | refining the knee, SLA grading |
| DROP (needs maxLagMs) | not run; counted in dropped | completed + dropped = scheduled | cut near maxLagMs + service time | sweeping a wide ladder with a bounded step time |

- Under `DROP`, the saturation verdict row can still report `PASS` even while operations are being discarded, so always inspect `dropped`; the emitted verdict row is a single line, wrapped below for readability:

```text
PASS  peak lag 507.112 ms (scenario step query set 1), within 1000 ms;
  queue peak 8 of 8, at its bound; in-flight peak 8 of 8; late 0, dropped 219
```

- Because `DROP` causes completion counts to fluctuate with runtime scheduling jitter, co-generated replicates will fail `pherf.analysis.count_parity`.

## Samples per percentile

A given percentile `q` is mathematically defined only once the sample count reaches `1 / (1 - q)` observations (below that threshold it simply aliases the single slowest sample, and offline analysis omits it) and becomes statistically stable only when roughly ten samples lie above it:
| percentile | exists from | stable from | at 100 ops/s of that operation |
|---|---|---|---|
| p50 | 2 | 20 | under 1 s |
| p90 | 10 | 100 | 1 s |
| p99 | 100 | 1,000 | 10 s |
| p99.9 | 1,000 | 10,000 | 100 s |

In a multi-operation mix, the least frequent operation dictates the minimum steady-state run duration (requiring 200 s to stabilize p99.9 for an operation with a 10% weight at an aggregate rate of 500 ops/s, excluding warmup). Because a single-client Pherf process retains roughly 1.5 KB of client heap per executed operation, the 1536 MiB client heap of `docker/env/host-24g.env` can hold about 1 million operations per run, and the 3072 MiB client heap of `host-48g.env` about 2 million. Runs that demand longer measurement windows or higher throughput require [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier) or [running on the large host](harness-tools-and-bundles.md#running-on-the-large-host). See [ANALYSIS.md](../../../../phoenix-pherf/ANALYSIS.md).

## Warmup and JIT

Configuring `warmupExecutions="K"` directs each worker thread to perform `K` preliminary executions of every query within the ungraded `warmup` phase; a modest warmup count absorbs initial cold-start costs (opening connections, resolving metadata, and populating region location caches) but cannot fully drive client and RegionServer JIT compilation, which can take a minute or longer to converge.
| steady time | service p50 | service p90 |
|---|---|---|
| 5 s | 3.7 ms | 4.9 ms |
| 20 s | 2.8 ms | 3.8 ms |
| 40 s | 2.4 ms | 3.4 ms |
| 60 s | 2.3 ms | 2.9 ms |
| 90 s | 2.1 ms | 2.7 ms |
| 120 s and later | 1.5 to 2.2 ms | 2.1 to 3.8 ms |

Even with 50 warmup executions per worker, steady-state service p50 continued to drop from 3.7 ms to approximately 2 ms over the first 60 to 100 s of execution. Inspect the service time (`query:`) series across recording intervals (`pherf.default.hdr.intervalMs`); if the opening intervals exhibit elevated latency, increase `warmupExecutions`, prepend a leading query set carrying a distinct query id that no performance claim grades, or exclude the initial intervals from analysis and explicitly report the trimmed measurement window. See [Warmup and the connection cache](measurement-protocol.md#warmup-and-the-connection-cache).

## Merged fleet histograms

A distributed fleet (Distributed Pherf) assigns one execution slot to each agent and merges every interval frame across all slots into a single unified histogram per metric key using identical recorder parameters, yielding the exact same distribution as a single recorder observing every sample directly. Never average per-agent percentiles: a percentile is a rank order statistic rather than a linear mean, so arithmetic or count-weighted averaging is mathematically invalid.
| case | slot 0 (9,000 ops) p99 | slot 1 (27,000 ops) p99 | mean of the two p99 | merged p99 (36,000 ops) |
|---|---|---|---|---|
| the big slot has the slow tail | 4 ms | 60 ms | 32 ms | 60 ms |
| the small slot has the slow tail | 60 ms | 4 ms | 32 ms | 4 ms |

When latency distributions diverge across slots, averaging individual p99 values can be badly misleading; when slots behave uniformly, the numerical discrepancy remains small (in one measured run, a merged p99 of 5615 us versus an averaged p99 of 5655 us), which easily masks the underlying methodological error. Always take fleet-level percentiles from the merged histogram (in the fleet report or `LATENCY_run.hlog`), verify that the merged sample count equals the sum of all individual slot counts (35898 = 8976 + 26922), and compare slots after normalizing by each slot's assigned `share`. See [Fleet report](../../../../phoenix-pherf-distributed/README.md#fleet-report).

## Per-slot arrival seeds

Within a distributed fleet, the `POISSON` arrival streams generated by individual slots must remain statistically independent; otherwise, correlated bursts across agents impose a far more volatile aggregate load than the scenario intended. Configure `seed="${pherf.slot.seed}"` in the workload profile so that each slot derives a distinct deterministic seed from the master plan seed; specifying a fixed literal seed (`seed="42"`) phase-locks arrivals across slots, an error immediately visible as identical per-slot `scheduled` operation counts:

```text
literal seed="42" in the profile: scheduled [6000,6000]
seed="${pherf.slot.seed}": scheduled [5984,5960]
```

Fleet agents synchronize step entry through a coordinated start gate, and `pherf.fleet.start_skew` reports FAIL if any step's start-skew bound (`skewMs` in the fleet report) exceeds 50 ms. Always evaluate this bound relative to the measurement window: a 9 ms skew across a 30 s step is negligible, whereas a skew comparable to the duration of a short step indicates that fewer agents were actively driving load for much of that interval. See [Identities](../../../../phoenix-pherf-distributed/README.md#identities), [Start synchronization](../../../../phoenix-pherf-distributed/README.md#start-synchronization), and [First fleet run](../../../../phoenix-pherf-distributed/docs/howto/02-first-fleet-run.md).

## Where these concepts are used

- [Find the throughput limit](find-the-throughput-limit.md) applies the latency knee, Little's law, client versus cluster bounds, and the LATE and DROP lag policies to locate maximum sustainable throughput.
- [Design and validate an SLA](design-and-validate-an-sla.md) relies on open-loop scheduling, end-to-end response time, and per-percentile sample requirements to verify service objectives.
- [Root-cause a latency miss](root-cause-a-latency-miss.md) contrasts service time against response time and inspects client, cluster, and host bound signatures to isolate regressions.
- [A/B test a change](ab-test-a-change.md) uses the distinction between service time and response time alongside warmup and JIT stabilization to compare candidate changes fairly.
- [Hold load for hours](hold-load-for-hours.md) tracks attainment over extended windows and guards against coordinated omission during sustained soak testing.
