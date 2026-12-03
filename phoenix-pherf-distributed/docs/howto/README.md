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

# Distributed Pherf HOWTOs
Distributed Pherf drives a single target cluster from multiple Pherf agents at the same time. A
central controller splits a workload plan across the agents, coordinates a synchronized start,
merges their latency histograms, and writes a combined fleet report, run bundle, and fleet verdict.
Use distributed execution when a single Pherf client becomes the
[bound](../../../dev/harness/docs/howto/load-and-latency-concepts.md#client-bound-or-cluster-bound)
instead of the target cluster, or when modeling traffic that arrives from multiple clients or hosts.
The two guides below cover the distributed tool itself. For a specific performance task, start at
the [harness HOWTO hub](../../../dev/harness/docs/howto/README.md); for single-client Pherf, see the
[Pherf HOWTOs](../../../phoenix-pherf/docs/howto/README.md).

## The guides
| Guide | What it shows | Where it runs | Wall time | Memory (container limits) |
|---|---|---|---|---|
| [Standalone fleet and REST API](01-standalone-fleet-and-rest-api.md) | Controller and agents from `dev/harness/docker/pherf/compose.yaml` against your own cluster; scale agents; drive runs over the REST API; read a refused plan (400, 409, `ABORTED`, `FAILED`). | Standalone Compose, no harness cluster | About 5 minutes, plus about 10 minutes for the first image build | 5632 MiB (controller 1024 + 3 agents x 1536); not beside a harness cluster on a 24 GiB engine |
| [First fleet run](02-first-fleet-run.md) | Author a fleet plan (slot tokens, fleet totals split by weight, warmup, separate load and measured tests); find and validate the results; recover a failed, cancelled or restarted run. | A harness cluster with the default 3 DataNodes and 3 RegionServers plus the fleet tier | About 15 minutes, plus the first image build | Small tier 18688 MiB (with `override-groups-24g.env`); large tier 38656 MiB (estimate) |

The memory figures above are the total container memory limits checked during preflight validation;
each guide's "What you need" section lists its full setup requirements. Command outputs that do not
need a live cluster come directly from real runs. Live cluster outputs are adapted from earlier runs
on the 24 GiB reference host and scaled to the three-node topology, and the 48 GiB numbers are
estimates until verified on that host.

## Fit the fleet on your host
The fleet tier (one controller and two agents by default) runs as an on-demand service group on top
of the default cluster topology of 3 DataNodes and 3 RegionServers.

- Small tier (24 GiB engine with a 19905 MiB budget under Compose): adding the fleet tier to the
  default container sizing requires 21248 MiB, which exceeds the budget by 1342 MiB and causes
  preflight validation to fail with exit status 3. Passing
  `--config dev/harness/docker/env/override-groups-24g.env` (which sizes each RegionServer at
  2048 MiB with a 1280 MiB heap and the client container at 1024 MiB with a 512 MiB heap) lowers the
  total to 18688 MiB, leaving 1217 MiB to spare. The fleet tier and the YARN tier cannot run
  together, even on the large tier (their combined 46336 MiB exceeds the estimated 43905 MiB
  budget).
- On a local Kubernetes cluster created with `px-k3d` (which has a 17601 MiB budget), the small-tier
  fleet fits only with a single agent via `-e PX_PHERF_AGENT_COUNT=1` (17152 MiB total, leaving
  449 MiB to spare).
- Large tier (`--config dev/harness/docker/env/host-48g.env` on a 48 GiB engine): each agent gets
  2048 MiB, for an estimated total of 38656 MiB with 5249 MiB to spare. Run this setup on the large
  [host](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#running-on-the-large-host).

Verify that the topology fits within your host memory budget offline before starting the cluster:
```sh
px-pherf start --class validation --config dev/harness/docker/env/override-groups-24g.env --dry-run
```
```text
memory:pherf-controller	ok	1 x 1024 MiB = 1024 MiB, group pherf starts on demand
memory:pherf-agent	ok	2 x 1536 MiB = 3072 MiB, group pherf starts on demand
memory_fit	ok	the limits 18688 MiB (18.25 GiB) fit the budget with 1217 MiB (1.19 GiB) to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB (4.00 GiB)
result	ok	0	default
```
Seeing `memory_fit ok` and `result ok 0` confirms the topology fits within the budget. A `fail`
status with exit code 3 means you need the small-tier sizing overlay above or the large tier.

## Tasks that use a fleet
- [Find the throughput limit](../../../dev/harness/docs/howto/find-the-throughput-limit.md):
  Compare one agent against two agents on the same workload shape when a single client is the
  throughput bottleneck.
- [Design and validate an SLA](../../../dev/harness/docs/howto/design-and-validate-an-sla.md):
  Use the distributed fleet when a single client process cannot sustain the target customer arrival
  rate.
- [A/B test a change](../../../dev/harness/docs/howto/ab-test-a-change.md): Run the distributed A/B
  comparison workflow (`fleet-ab.suite`) over merged fleet latency histograms.
- [Survive faults and restarts](../../../dev/harness/docs/howto/survive-faults-and-restarts.md):
  Inject component faults while the cluster handles sustained fleet load.
- [Hold load for hours](../../../dev/harness/docs/howto/hold-load-for-hours.md): Split a long soak
  test across multiple agents when a single client JVM heap cannot hold the full run's operation
  history.

The harness commands for the distributed tier (`px-pherf start`, `status`, `scale`, `run`, and
`stop`), the `pherf-distributed` driver, and the built-in workload suites `fleet`, `fleet-ab`,
`fleet-rww`, and `fleet-rules` are documented in
[the fleet tier](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier).
Reviewers checking a distributed performance claim can use the
[fleet runs](../../../dev/harness/docs/howto/measurement-protocol.md#fleet-runs) section of the
committer review checklist.

## Conventions
- Common environment prerequisites (the per-shell `PATH` and `PX_OUT` exports, required host
  utilities, and cluster lifecycle rules) are described in the
  [harness HOWTO hub](../../../dev/harness/docs/howto/README.md).
- Teardown: stop the harness cluster from the second guide with `px-cluster down`, and stop the
  standalone Compose deployment from the first guide with `docker compose down --volumes`.
- `PF` holds the base URL of the controller REST API. It is `http://127.0.0.1:8780/v1` for the
  standalone fleet; on a harness cluster (under Compose or `--backend k8s`, where `px-pherf` works
  the same way), the second guide resolves it from the service endpoint:
  ```sh
  PF="http://$(px-cluster endpoint pherf-controller 0 rest | tr '\t' :)/v1"
  ```
- Controller REST port 8780 is bound only to `127.0.0.1` on the host, and the internal agent channel
  on port 8790 is never exposed to the host network. The guides call the REST API with `curl` 7.76
  or newer (which supports `--fail-with-body`) and parse JSON responses with `jq`.

## Reference
The internal design of the distributed fleet (controller and agent processes, operational and
data-plane identities, workload plans, work partitioning, start synchronization, telemetry
streaming, the run bundle and fleet verdict, REST endpoints and error codes, and state persistence)
is documented in the [module README](../../README.md). Contributors working on this module should
also read its [Agent channel](../../README.md#agent-channel),
[Run bundle](../../README.md#run-bundle), and [Version rule](../../README.md#version-rule) sections,
along with the harness
[driver contract](../../../dev/harness/docs/driver-contract.md#pherf-distributed) for
`pherf-distributed` and
[the Distributed Pherf tier](../../../dev/harness/docs/backends.md#the-distributed-pherf-tier) in
`backends.md`. The distributed module does not implement authentication or TLS, so network isolation
is the security boundary (see [Security](../../README.md#security)).
