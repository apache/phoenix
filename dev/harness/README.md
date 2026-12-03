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

# Phoenix cluster and performance test harness

The test harness manages the lifecycle of a multi-role Phoenix cluster on a developer host: provisioning the cluster, running suites and individual tests against it, collecting runtime telemetry, and tearing the deployment down. Written in shell, it needs only a POSIX userland, `bash`, and a container runtime accessible to the active backend. It does not require `jq`, `python`, or Maven at runtime, and it never writes inside the repository working tree.

Every command interacts with a cluster through the substrate contract in `lib/backend/contract.sh`. That contract is backed by Docker Compose today and is designed to support a Kubernetes backend as well, so test drivers, suites, health checks, and telemetry collectors run unmodified on both substrates. `docs/backends.md` specifies the contract and documents how to implement another backend.

Three additional documents specify the interfaces layered above the contract. `docs/driver-contract.md` defines the six lifecycle verbs of a driver, their exit codes, the `describe` document, and the built-in `psql`, `pherf`, and `java-main` drivers. `docs/bundle-format.md` defines the structure of a run's result bundle, its manifest, the verdict merge logic, and the cluster checks. `docs/PLUGINS.md` defines the plug-in model, including its manifest, its nine hooks, its check scripts, and its driver, using `plugins/example` as a worked example.

## Quick start

```sh
export PATH="$PWD/dev/harness/bin:$PATH"   # or call the commands by path
px-cluster --help                          # every command answers --help
px-cluster config                          # every resolved value with its origin
px-suite my.suite --dry-run                # print the execution order, change nothing
px-run psql --class validation -- --prepare schema.sql query.sql   # one test, one bundle
dev/harness/test/run-tests.sh              # the self-test: no runtime, no network, no Maven
```

Because `px-cluster config` and `px-cluster render` do not contact a container runtime, both work before a runtime is installed on the host. Bringing up a live cluster requires two more inputs: a built container image and a rendered deployment directory. The deployment directory is the boundary between the topology generator and the substrate backend, so `px-cluster up DIR` provisions whatever directory it receives without hardcoded knowledge of roles, sizing, ports, or component versions. See "The deployment directory" in `docs/backends.md` for the directory layout.

Once the image is built, a single command brings up a cluster from a run class and a topology file. During staging, `stage-artifacts.sh` pins each base image by digest through `PX_IMAGE_BASE_JDK<N>_SHA256_<ARCH>`. Any digest not already declared in `docker/versions.local.env` is resolved and recorded on first use in `$PX_OUT/images/pins.env`, and later builds use that record:

```sh
px-cluster build                           # the Phoenix jars, jHiccup and the image
px-cluster up -n --class measurement --config dev/harness/docker/env/override-24gib.env
px-cluster --class measurement --config dev/harness/docker/env/override-24gib.env up
px-cluster down                            # idempotent: exits 0 when nothing is recorded
```

```text
plan  render  .../dev/harness/docker/compose.gen.sh --class measurement --cluster default
... INFO  compose.gen.sh: rendered 12 services for cluster default, class measurement: 15616 MiB of
container limits, 0 MiB of them on demand, into .../phoenix-harness/plan/20261129T093753Z-621u
plan           image      sb_image_present <render>
plan           preflight  .../dev/harness/scripts/preflight.sh --deployment <render>
plan           scope      sb_scope_create default
plan           provision  sb_provision <scope> <render> 900
plan           ready      sb_wait_ready <scope> 600
cluster        ok         cluster default has no record
one_cluster    ok         no cluster of px-k3d holds the host
image          ok         the host holds every image that
.../phoenix-harness/plan/20261129T093753Z-621u names
engine_binary  ok         /usr/local/bin/docker
...
memory:datanode  ok  3 x 1024 MiB = 3072 MiB
...
memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
memory:client        ok  1 x 2048 MiB = 2048 MiB
...
memory_fit  ok  the limits 15616 MiB (15.25 GiB) fit the budget with 4289 MiB (4.19 GiB) to spare;
the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB
(4.00 GiB)
disk_free  ok  175122 MiB (171.02 GiB) free under .../phoenix-harness on the host, 20480 MiB
required
cpus       ok  processors: 10 (host 10, engine 10), 8 required
result  ok  0  default
... INFO  compose.gen.sh: rendered 12 services for cluster default, class measurement: 15616 MiB of
container limits, 0 MiB of them on demand, into .../phoenix-harness/deploy/default
...
... INFO  px-cluster: provisioning cluster default in scope px-default from
.../phoenix-harness/deploy/default
...
role          index  ready  elapsed_ms
...
regionserver  0      ready  24391
regionserver  1      ready  24402
regionserver  2      ready  24418
...
... INFO  px-cluster: cluster default is down
```

The dry-run preview ends with `result ok 0 default`, matching the exit code returned by the subsequent bring-up.

The Distributed Pherf controller and agents run in a second local container image defined in `docker/pherf`, built on the `PX_IMAGE_BASE_JRE17` JRE base image and pinned by digest under the same policy (`PX_IMAGE_BASE_JRE17_SHA256_<ARCH>`). Setting `PX_PHERF=1` enables the tier: running `px-cluster -e PX_PHERF=1 build` also compiles `phoenix-pherf-distributed` and builds the `PX_PHERF_IMAGE_TAG` image, while rendering with that setting adds the tier to the deployment as the on-demand `pherf` role group. The `px-pherf` command starts the tier and runs a suite against it, and the `pherf-distributed` driver executes a workload plan on it:

```sh
px-cluster -e PX_PHERF=1 build             # also phoenix-pherf-distributed and the pherf image
px-pherf --class validation run fleet.suite -- --only r1   # up, start, the suite, then down
px-cluster --class validation -e PX_PHERF=1 up && px-pherf --class validation start
px-pherf status                            # the group and the agents; px-pherf stop stops them
```

```text
...
... INFO  px-cluster: built the image px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6
...
... INFO  px-cluster: built the image px-pherf:hbase-2.6.7-profile-2.6
...
1  r1  ADVISORY  0  110551  the verdicts of this test reach ADVISORY  .../runs/20261127T095847Z-lc1h
result  ADVISORY  0  .../phoenix-harness/sessions/20261127T095846Z-c41v
... INFO  px-suite: session 20261127T095846Z-c41v ends at ADVISORY: 0 pass, 0 skip, 1 advisory,
0 fail, 0 error (exit 0, ok)
... INFO  px-pherf: run ends, so the cluster that it brought up comes down
... INFO  px-cluster: cluster default is down
plan  render  .../dev/harness/docker/compose.gen.sh --class validation --cluster default
... INFO  compose.gen.sh: rendered 11 services for cluster default, class validation: 12800 MiB
of container limits, 4096 MiB of them on demand, into .../phoenix-harness/plan/...
...
memory:pherf-controller  ok  1 x 1024 MiB = 1024 MiB, group pherf starts on demand
memory:pherf-agent       ok  2 x 1536 MiB = 3072 MiB, group pherf starts on demand
memory_fit               ok  the limits 12800 MiB (12.50 GiB) fit the budget with 7105 MiB (6.94
GiB) to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the
headroom 4096 MiB (4.00 GiB)
...
result  ok  0  default
plan  start  px-cluster group start pherf
plan  wait   GET /v1/agents
... INFO  compose.gen.sh: rendered 11 services for cluster default, class validation: 12800 MiB
of container limits, 4096 MiB of them on demand, into .../phoenix-harness/deploy/default
...
role              index  ready    elapsed_ms
...
pherf-agent       0      stopped  31617
pherf-agent       1      stopped  31617
pherf-controller  0      stopped  31617
...
role              index  ready  elapsed_ms
pherf-agent       0      ready  6401
pherf-agent       1      ready  6392
pherf-controller  0      ready  6407
... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
pherf-agent-0  IDLE  148ca4e9-0af4-4613-b032-e1109ca85e53
pherf-agent-1  IDLE  86d54f82-e288-4939-8def-c3dbda197a9e
pherf  3  3  up
pherf-agent-0  IDLE  148ca4e9-0af4-4613-b032-e1109ca85e53
pherf-agent-1  IDLE  86d54f82-e288-4939-8def-c3dbda197a9e
... INFO  compose.gen.sh: rendered 14 services for cluster default, class validation: 18176 MiB of
container limits, 2560 MiB of them on demand, into .../phoenix-harness/deploy/default
...
memory_fit  ok  the limits 18176 MiB (17.75 GiB) fit the budget with 1729 MiB (1.69 GiB) to spare;
the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB
(4.00 GiB)
...
... INFO  px-pherf: the tier runs: one controller and 1 IDLE agents
pherf-agent-0  IDLE  148ca4e9-0af4-4613-b032-e1109ca85e53
... INFO  px-cluster: cluster default is down
... INFO  manifests.gen.sh: rendered 14 instances for cluster default in namespace px-default, class
validation: 17152 MiB of container limits, 2560 MiB of them on demand, into
.../phoenix-harness/deploy-k8s/default
...
1  rules  ADVISORY  0  271306  the verdicts of this test reach ADVISORY
.../runs/20261127T183738Z-3r1g
result  ADVISORY  0  .../phoenix-harness/sessions/20261127T183736Z-eo1d
... INFO  px-suite: session 20261127T183736Z-eo1d ends at ADVISORY: 0 pass, 0 skip, 1 advisory, 0
fail, 0 error (exit 0, ok)
... INFO  px-pherf: run ends, so the cluster that it brought up comes down
... INFO  px-cluster: cluster default is down
```

Every command exits with status 0. The fleet sessions end in `ADVISORY` because a validation run co-locates the agents, controller, and cluster on one host, making timing verdicts advisory while producing no `FAIL` rows. These commands pass `docker/env/override-groups-24g.env` because adding the tier (one 1024 MiB controller and two 1536 MiB agents) to the default cluster totals 21248 MiB, exceeding the 19905 MiB small-tier budget. The overlay trims the three RegionServers to 2048 MiB (1280 MiB heap) and the workload client to 1024 MiB (512 MiB heap), so the tier fits on Compose with 1217 MiB to spare, while px-k3d fits one agent (17152 of 17601 MiB). No overlay is needed on the large tier; see "The host memory check" for the full capacity table and [the fleet tier](docs/howto/harness-tools-and-bundles.md#the-fleet-tier) for details. During `start`, cluster bring-up leaves the tier stopped (since the `pherf` role group starts on demand), then `px-pherf` starts the group and waits until every agent reaches `IDLE`. In `status` output, the group summary row reports group, running, desired, and state, and each agent row reports id, state, and incarnation.

By default, the tier targets the harness cluster. Setting `PX_PHERF_TARGET=external` with `PX_PHERF_ZOOKEEPER` pointing to an external cluster's ZooKeeper quorum renders a deployment with only the tier, which `px-pherf start` provisions. Both the quorum endpoints and the hostnames registered by the external HBase cluster must resolve and be reachable from the tier containers:

```sh
px-pherf start --class validation -e PX_PHERF_TARGET=external \
  -e PX_PHERF_ZOOKEEPER=zk1.example.invalid:2181 --config dev/harness/docker/env/host-24g.env
px-pherf stop                              # takes the external deployment down
```

```text
... INFO  compose.gen.sh: rendered 3 services for cluster default, class validation: 4096 MiB of
container limits, 4096 MiB of them on demand, into .../phoenix-harness/deploy/default
...
memory:pherf-controller  ok  1 x 1024 MiB = 1024 MiB, group pherf starts on demand
memory:pherf-agent       ok  2 x 1536 MiB = 3072 MiB, group pherf starts on demand
memory_fit               ok  the limits 4096 MiB (4.00 GiB) fit the budget with 15809 MiB (15.44
GiB) to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the
headroom 4096 MiB (4.00 GiB)
...
... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
pherf-agent-0  IDLE  ae837264-61bc-42a9-8448-4f810cd9b155
pherf-agent-1  IDLE  79468357-3e1a-4da2-a8e4-544f570a79ba
... INFO  px-cluster: cluster default is down
```

Agents reach `IDLE` without contacting the quorum; the quorum connection happens when the first workload plan runs.

Outside the harness, `docker/pherf/compose.yaml` runs the same container image standalone against any cluster; see the `phoenix-pherf-distributed` README for image details.

When called without a directory argument, `px-cluster up` renders the deployment for the active run class into `$PX_OUT/deploy/<cluster>`. Calling it without a directory, `PX_DEPLOYMENT_DIR`, or a run class is a usage error and exits with code 2, and so is a render with no host file. Before creating any resources, `px-cluster up` runs `scripts/preflight.sh` against the deployment directory to check the container engine, credentials, and required loopback ports, and compares the sum of container memory limits against total engine memory minus 4 GiB. Any deployment exceeding this budget is rejected with exit code 3 and a diagnostic message showing the calculation. Running `px-cluster up -n` performs a read-only preflight check: it renders the deployment into a scratch directory, prints the plan rows alongside check rows for the cluster record, host environment, container image, engine memory, and ports, and returns the exit status that an actual bring-up would produce.

`px-cluster scale ROLE COUNT` adjusts the instance count of a DataNode, NodeManager, RegionServer, or Distributed Pherf agent role in a running cluster. It re-renders the deployment from the stored cluster record with the updated count, runs the memory check against it, starts or stops only the instances added or removed by the count change, and updates the count in the cluster record. If any command-line setting differs from the cluster record in a way that would alter another instance, the command rejects the render.

When `px-cluster up` succeeds, it saves the cluster record so later commands from any shell session can find the active cluster and its configuration automatically (see "Scope resolution" below). All generated artifacts go under `$PX_OUT`, which defaults to `$HOME/phoenix-harness`. Use the run directory path printed by each command; nothing is written into the source tree.

### Kubernetes (local k3d)

The same workflow runs against the local k3d cluster created by `px-k3d`. Create the k3d cluster before running the build so the build step can import the container images directly into the cluster; `--backend k8s` is needed only until cluster bring-up writes the cluster record:

```sh
px-k3d check                               # k3d, the helper pins and the engine memory
px-k3d create --class validation           # one server and two agents
px-cluster build --backend k8s             # build, then import the images into the cluster
px-cluster up --backend k8s --class validation
px-suite smoke
px-cluster down --label k3d.cluster=px     # the harness namespace, then the k3d cluster
```

```text
k3d_binary     ok  /opt/homebrew/bin/k3d
k3d_version    ok  k3d v5.9.0, floor 5.0
k3d_helpers    ok  the tag 5.9.0 of both helper pins is the version of k3d
engine_memory  ok  25167863808 bytes reported by the engine
result  ok  0  host
...
INFO[0016] Cluster 'px' created successfully!
...
... INFO  px-k3d: created the validation cluster px, context k3d-px, with 2 agents
...
... INFO  px-cluster: built the image px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6
INFO[0000] Importing image(s) into cluster 'px'
...
INFO[0061] Successfully imported 1 image(s) into 1 cluster(s)
... INFO  px-cluster: imported the images into the px-k3d cluster of k3d-px
... INFO  manifests.gen.sh: rendered 12 instances for cluster default in namespace px-default, class
validation: 15616 MiB of container limits, 0 MiB of them on demand, into
.../phoenix-harness/deploy-k8s/default
...
k3d_memory_fit  ok  17152 MiB (16.75 GiB) against 17601 MiB (17.19 GiB): the memory requests and the
budget, the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB (4.00 GiB) less the k3s
allowance 2304 MiB of PX_K3S_ALLOWANCE_MIB
...
... INFO  px-cluster: provisioning cluster default in scope k3d-px/px-default from
.../phoenix-harness/deploy-k8s/default
...
role          index  ready  elapsed_ms
...
regionserver  0      ready  86412
regionserver  1      ready  86437
regionserver  2      ready  86455
...
1  sql     SKIP  0  121630  the verdicts of this test reach SKIP  .../runs/20261127T181443Z-061d
2  client  SKIP  0  84790   the verdicts of this test reach SKIP  .../runs/20261127T181645Z-061c
result  SKIP  0  .../phoenix-harness/sessions/20261127T181441Z-dh14
...
namespace "px-default" deleted
... INFO  px-cluster: cluster default is down
INFO[0000] Deleting cluster 'px'
...
INFO[0004] Successfully deleted cluster px!
... INFO  px-k3d: deleted the cluster px of context k3d-px
```

Every command exits with status 0, and no k3d cluster remains after the final command. Because the default topology fits within the px-k3d budget with only 449 MiB of headroom, close other memory-heavy applications before bring-up (the host health monitor tears the cluster down if free host memory drops below `PX_MONITOR_HOST_FREE_MIB`, default 1024 MiB).

Without `--label`, `px-cluster down` deletes only the harness namespace and leaves the k3d cluster running for later runs. See "Kubernetes backend" in `docs/backends.md` for resource mapping, target files for external clusters, and image promotion.

## Commands

| Command | Purpose |
|---|---|
| `px-cluster` | Manages the cluster lifecycle: build, up, scale, faults, down, matrix, and push. |
| `px-suite` | Executes a declarative suite file: dependencies, boundaries, filters, and dry run. |
| `px-run` | Executes one test: one run directory, one driver, snapshots, disruptions, exit code. |
| `px-tool` | Runs host safeguards: the health monitor and the quiet-host check. |
| `px-collect` | Collects host and container samples to TSV and jHiccup logs with an idle control JVM. |
| `px-profile` | Runs async-profiler sessions (CPU and alloc) against target JVMs. |
| `px-jfr` | Captures Java Flight Recorder recordings of target JVMs. |
| `px-jmx-count` | Reads Phoenix JMX counters of every RegionServer before and after a run. |
| `px-bundle` | Writes and validates the result bundle produced by a run. |
| `px-report` | Merges verdict streams into a single run verdict and exit code. |
| `px-pherf` | Manages the Distributed Pherf tier: start, stop, status, and running a suite on it. |
| `px-k3d` | Manages the local k3d cluster used to test the Kubernetes backend (not yet implemented). |

Every command answers `--help` with exit code 0 and rejects any unrecognized flag with exit code 2. Commands that are not yet implemented exit with code 5 on any other invocation.

**Output conventions.** Standard output is formatted as TSV. Every stream of checks or verdicts ends with a `result STATUS CODE OBJECT` summary row reporting the outcome in the stream's status vocabulary (`ok|warn|fail|skip` or the verdict severity scale), the numeric exit code, and the target object. This applies to `px-report`, `px-bundle validate`, `px-suite`, `px-cluster matrix`, `px-cluster up -n`, `px-collect stop`, `px-tool quiet-host`, and `px-k3d check`. A `BUNDLE` operand accepts a directory path or a run id resolved under `$PX_OUT/runs` (or under `$PX_OUT/collect` first for `px-collect`); the resolved path must lie under `PX_OUT` (else exit 2) and must already exist (else exit 6), because missing bundles are never created automatically. Without a bundle operand, `px-report`, `px-bundle validate`, and `px-bundle metrics` default to the newest completed bundle (the latest run id containing `manifest.json`, breaking ties within the same second by the newer manifest). Passing `-n` prints execution plan rows without running any action, including for the read-only `px-report`, `px-bundle validate`, `px-bundle metrics`, and `px-tool quiet-host` commands.

**Collectors.** `px-collect` is the entry point for all six telemetry collectors: `profile`, `jfr`, `hiccup`, `host`, `container`, and `jmx`. During a test run, `px-run` invokes `px-collect start` on its result bundle for the collectors in `PX_COLLECTORS` immediately before `run`, and invokes `px-collect stop` immediately after `run` finishes. By default, the measurement run class starts all six collectors while the validation class starts none; `px-run --collect LIST` selects collectors and `--targets LIST` selects their target roles, while driver HDR histograms stay enabled in both classes. When run manually, `px-collect start` attaches to the cluster's active collection or opens a new directory at `$PX_OUT/collect/<run-id>`, and `px-collect stop` stops the collectors and copies their output into the bundle. Every collector writes only inside its assigned bundle, and a collector failure records an `ADVISORY` verdict instead of failing the run. See "The collectors" in `docs/bundle-format.md` for the output file layout.

## Policy

Five policy rules are built into the harness rather than exposed as configuration options. They protect developer workstations where the harness runs alongside normal engineering work.

### Local images only

The harness uses only locally built container images. It builds a single multi-role image from the local source tree and loads it directly into the local container engine; it never pulls a harness image from a remote registry, and a test run never pushes one. Remote registries are used in only one path: Kubernetes image promotion, which publishes the image digests recorded by a passing result bundle.

### Pinned downloads

Every third-party distribution needed for the container image is fetched with checksum verification. A declared pin gives an architecture-specific digest that the fetcher verifies over HTTPS after resolving an Apache mirror. When an artifact has no declared pin, the fetcher uses trust-on-first-use: the first download logs the observed hash and records it in `$PX_OUT/dist/pins.env` outside the source tree, and later downloads verify against that recorded value. Because each pin is tied to a specific release version, re-pinning a release never reuses another release's pin. Any hash mismatch aborts the download immediately.

Base container images follow the same digest-pinning rule. During build staging, `stage-artifacts.sh` pins each base image through `PX_IMAGE_BASE_JDK<N>_SHA256_<ARCH>` (and the Distributed Pherf base image through `PX_IMAGE_BASE_JRE17_SHA256_<ARCH>`), resolving any digest not declared in `docker/versions.local.env` on first use and recording it in `$PX_OUT/images/pins.env` for later builds. Only the four operating-system packages installed from the base distribution's package repository remain unpinned. Phoenix artifacts are never fetched from remote repositories; the container image includes only the jars compiled by the local Maven build.

### Output outside the tree

All runtime output stays outside the repository: every byte produced during execution goes under `$PX_OUT`. `PX_OUT` must be an absolute path, cannot be the filesystem root, and cannot lie inside the working tree containing the harness. Every output target, including `PX_LOG_FILE`, passes through one shared path resolver that anchors relative paths under `$PX_OUT` and rejects any path that escapes `$PX_OUT` or lands inside the working tree. Containment checks compare filesystem identities rather than raw strings, so the check holds across symbolic links and case-insensitive volumes. The self-test suite also fails if a run leaves any new path under the repository root.

### One cluster per host

Only one active cluster is allowed on a host at a time. Scope creation acquires a host-level lock and refuses to start if any harness container already exists on the host or if the state directory records another scope, because concurrent clusters compete for memory and loopback ports and skew performance measurements for both runs. The refusal message identifies the project and cluster currently holding the host. Tear down the existing cluster with `px-cluster down` before starting another. A scope record that outlives its cluster is treated as stale, and setting `PX_FORCE=1` reclaims it.

### Teardown by default

Every command defaults to tearing down only the resources it provisioned itself. When `px-cluster up` fails or is interrupted, it cleans up the partially provisioned cluster; `px-pherf run` and `px-cluster matrix` tear down the clusters they create; and `px-suite` stops only the on-demand role groups it started. A cluster started directly with `px-cluster up` stays running until an operator runs `px-cluster down`, which is idempotent and is the standard cleanup step in HOWTO workflows and script exit traps. Passing `--keep` retains resources that a command would normally remove so operators can inspect state after a failure. Every rendered deployment disables automatic container restarts, and every readiness or completion wait has a finite timeout.

## The output directory

`PX_OUT` sets the root directory for all harness output and defaults to `$HOME/phoenix-harness`. During initialization, `lib/common.sh` resolves this path once, creates the directory if needed, normalizes `PX_OUT` to its physical path, and exports it so child processes and deployment generators share the same root.

```text
$PX_OUT/
  runs/<run-id>/       one directory per px-run: artifacts, logs, run-record.tsv
  collect/<run-id>/    one collection that px-collect start made by hand
  sessions/<id>/       one directory per px-suite session: plan, results (with the
                       bundle of each test), suite.log
  analysis/<id>/       one px-bundle analyze: sets/, RESULTS/ANALYSIS_<id>.json,
                       analyze.out, analyze.log
  state/               the state directory, PX_STATE_DIR moves it under $PX_OUT
    scope-<backend>-<cluster>   the scope id that px-cluster up recorded
    cluster-<cluster>.env       the cluster record: the configuration of the
                                bring-up
    planned-<scope>.tsv         the planned actions of one scope
    collect-<cluster>.tsv       the collections of the cluster that may hold a
                                live collector, one directory per line
    deployment-<backend>-<cluster>  the deployment directory that up provisioned
    inhibit-<holder>            the sleep inhibitor of a cluster or a run
    monitor-<scope>             the health monitor of a cluster, and its
                                .heartbeat
    down-<scope>                the lock that one px-cluster down holds
    compose/                    the Compose backend: its scope records and its
                                host lock
  deploy/<cluster>/    the rendered deployment directory: compose.yaml,
                       ports.generated.env, topology.env, services.tsv
  dist/                the verified distributions, and pins.env, the pins that trust on
                       first use recorded
  build/phoenix/       the record and the log of the local Phoenix build: build.tsv holds
                       the jars, the bson jar, pherf_classpath (the pherf jar and the
                       class path of phoenix-pherf without its test jars) and java_home
                       (the JDK of the build)
  images/<context>/    the staged build context of the image: the tag, each : and / as _
  images/<context>.staged.tsv  the version set of that context
  matrix/<run-id>/     one directory per px-cluster matrix: matrix.tsv
  monitor/<run-id>/    one directory per health monitor: samples.tsv, breach.tsv
```

Each run identifier pairs a sortable UTC timestamp with a 4-character suffix in the form `<YYYYMMDDTHHMMSSZ>-<4 characters>`. The suffix encodes the millisecond, a per-process counter, and one random character so identifiers sort lexicographically in creation order even within the same second. The harness creates the run directory atomically so two runs started in the same second never share a directory. See "The run id" in `docs/bundle-format.md` for the full grammar.

## Scope resolution

Every command that targets a running cluster resolves the active scope identifier through `sb_scope_resolve`, checking `PX_SCOPE_ID` first and falling back to the scope record saved by `px-cluster up`. If neither yields a scope identifier, `sb_scope_require` exits with code 6 and prints `no cluster <cluster> is recorded: run px-cluster up, or name another with --cluster`. Because the active backend is read from the saved cluster record, `--backend` is needed only when bringing up the cluster. The one exception is `px-cluster down`, which exits with code 0 when no cluster is recorded. See `docs/backends.md` for the full scope resolution specification.

## The PX_* namespace

All harness configuration variables live in the `PX_*` namespace, and every recognized `PX_*` name is listed in `lib/varnames.txt`, one per line. An entry ending with `*` defines a prefix family, so `PX_PORT_*` covers all dynamic variables emitted in a generated port map. An entry marked `private` stays inside the process that loads it and is never exported to child processes; `PX_DOCKER_BIN` is the only variable with this restriction.

Passing `--strict` (or exporting `PX_STRICT_CONFIG=1`) makes the configuration loader reject any variable outside the `PX_` namespace as well as any `PX_*` name missing from the registry, naming the file, the configuration stage, and how to fix it. Misspelled variable names fail immediately instead of falling back to defaults. Setting `PX_STRICT_CONFIG` inside a configuration file is rejected with exit code 2 because strict mode must be decided before parsing the first file. Lax validation is the default so new variable families can be registered incrementally: in lax mode, unrecognized variables are logged at debug level without stopping configuration loading.

Whenever a change reads a new configuration variable, register it in the appropriate section of `lib/varnames.txt` in the same commit.

## Configuration precedence

A single loader resolves configuration in a fixed order and records where each value came from. The loader evaluates stages in the order below, and **the first stage that defines a variable wins**:

| # | Stage | Origin | Default location |
|---|---|---|---|
| 1 | Process environment | `env` | Exported `PX_*` variables |
| 2 | Command-line configuration files | the file path | `--config FILE`, such as a host file |
| 3 | Local environment overrides | `local` | `docker/env/local.env` |
| 4 | Run class defaults | `class:<name>` | `docker/env/class-<class>.env` |
| 5 | Baseline defaults | `defaults` | `docker/env/defaults.env` (mandatory) |
| 6 | Component version definitions | `versions` | `docker/versions.env` |
| 7 | Local version overrides | `versions-local` | `docker/versions.local.env` |
| 8 | Generated port map | `ports` | `<deployment directory>/ports.generated.env` |

Because a later stage never overwrites a value set by an earlier one, explicit overrides always win over defaults. `docker/versions.local.env` holds operator-declared pins (such as base image digests) and version selections that re-pin a release; `docker/versions.env` defines only the fallback default for each selection, which the loader applies after the last stage under the `derived` origin. Trust-on-first-use pins live outside the configuration loader: distribution digests are stored in `$PX_OUT/dist/pins.env` and read directly by `scripts/fetch-dist.sh`, while base image digests are stored in `$PX_OUT/images/pins.env` and read directly by `scripts/stage-artifacts.sh`. To replace a declared pin, place the override in `local.env`, which outranks both version files. Because run class defaults are evaluated before baseline defaults, the run class must come from the command line, the environment, a `--config` file, or `local.env`; declaring it in a later stage is too late to apply.

`local.env` is also where operators configure `PX_DOCKER_BIN` when the Docker CLI lives outside the standard paths checked by the backend. Every `px-*` command reads `local.env` directly, and the `private` rule keeps that value from leaking into child processes.

Because the generated port map is a runtime artifact, stage 8 loads it from the rendered deployment directory under `$PX_OUT` rather than from the source tree; setting `PX_PORT_MAP_ENV` points stage 8 at a different file. Stage 8 runs during initial configuration loading whenever `PX_DEPLOYMENT_DIR` or `PX_PORT_MAP_ENV` is already set, while `px-cluster up DIR` and the backend run stage 8 once the target deployment directory is known. Because stage 8 has the lowest precedence, evaluating it late does not change the precedence order.

Configuration files may contain only `KEY=VALUE` assignments, comment lines, and blank lines; shell constructs like `export K=V` are rejected. The loader parses these files as plain text instead of sourcing them in a shell, so files cannot run arbitrary commands and values are treated as literal strings without variable expansion. Run `px-cluster config` to print every resolved variable with its origin stage when debugging configuration issues.

## Versions and the HBase profile

A version set consists of the Phoenix HBase build profile, the HBase and Hadoop runtime releases, and the target JDK for each role. By default, these track the latest patch releases so test runs include upstream bug fixes that an older pin would miss: Hadoop 3.4.3 across every profile, and the latest HBase 2.6 release (2.6.7) for the default `2.6` profile.

`PX_PHOENIX_HBASE_PROFILE` sets the `-Dhbase.profile` argument passed to the Phoenix build. Each profile selects an HBase compatibility module and compiles Phoenix against the HBase and Hadoop versions declared for that profile in the root `pom.xml`. The cluster runs its own HBase release, which must fall within the range supported by that compatibility module. The lower bound comes from the `check-hbase-compatibility` enforcer rule in `phoenix-core-client/pom.xml`, and the upper bound is the last patch release before the next compatibility module in the same minor line, since Phoenix adds a new module whenever HBase changes an interface the module calls. This table is defined in `PX_HBASE_PROFILES` in `lib/common.sh`, and the build script rejects any root `pom.xml` that maps a profile to a different module.

| Profile | Module | Phoenix compiles against | Admitted runtime | Default runtime |
|---|---|---|---|---|
| `2.5.0` | 2.5.0 | HBase 2.5.3-hadoop3, Hadoop 3.2.4 | 2.5.0 to 2.5.3 | 2.5.3 |
| `2.5.4` | 2.5.4 | HBase 2.5.10-hadoop3, Hadoop 3.3.6 | 2.5.4 and later 2.5 | 2.5.10 |
| `2.5` | 2.5.4 | HBase 2.5.14-hadoop3, Hadoop 3.4.2 | 2.5.4 and later 2.5 | 2.5.16 |
| `2.6.0` | 2.6.0 | HBase 2.6.1-hadoop3, Hadoop 3.3.6 | 2.6.0 to 2.6.3 | 2.6.1 |
| `2.6.3` | 2.6.0 | HBase 2.6.3-hadoop3, Hadoop 3.4.2 | 2.6.0 to 2.6.3 | 2.6.3 |
| `2.6` (default) | 2.6.4 | HBase 2.6.5-hadoop3, Hadoop 3.4.2 | 2.6.4 and later 2.6 | 2.6.7 |

The floating `2.5` and `2.6` profiles track their minor release lines and default to the latest patch release in each series, while every other profile defaults to the exact release declared for it in the pom. Both artifact staging and host preflight reject any HBase release outside the admitted range with exit code 2, naming the active profile, the allowed range, and the offending release.

The ZooKeeper and Hadoop client libraries used by HBase daemons are the jars bundled in the HBase distribution's `lib/` directory. During staging, the harness inspects the archive to extract the exact version of each jar (requiring one match for each), passes those versions to the image build for verification, and records them in the staging manifest. Any deployment rendered from that image carries those versions into `topology.env` alongside the rest of the version set, and `px-suite` records the full version set in `summary.tsv` for each suite session.

Declared checksum pins, taken from Apache's official `.sha512` files, cover the default distributions: Hadoop 3.4.3 for both CPU architectures, HBase 2.6.7, and HBase 2.5.16. All other releases use trust-on-first-use verification. Because Apache Hadoop uses different arm64 archive filenames across releases, each Hadoop release entry declares its arm64 archive path: 3.4.3 uses `hadoop-3.4.3-aarch64.tar.gz`, whereas 3.4.2 used `hadoop-3.4.2-aarch64-lean.tar.gz`.

### Re-pinning

To re-pin component versions on one host without editing tracked files, write the selections into `docker/versions.local.env` (which is git-ignored):

```sh
cat >dev/harness/docker/versions.local.env <<'EOF'
PX_DIST_HBASE_VERSION=2.6.8
PX_DIST_HADOOP_VERSION=3.4.4
PX_DIST_HADOOP_3_4_4_PATH_ARM64=hadoop/common/hadoop-3.4.4/hadoop-3.4.4-aarch64.tar.gz
EOF
px-cluster build                           # with -e PX_PHERF=1, the pherf image too
```

Adding `PX_PHOENIX_HBASE_PROFILE=2.5` selects another build profile and that profile's default runtime release unless a release version is also set. Passing `--config FILE` with the same assignments applies those overrides to a single invocation. Because a newly re-pinned release has no declared checksum pin, its first download uses trust-on-first-use and records the observed hash in `$PX_OUT/dist/pins.env`. To promote that hash to a declared pin, copy the digest into `versions.local.env` under a variable such as `PX_DIST_HBASE_2_6_8_SHA512_ARM64`, splitting long values across `_2` and further continuation suffixes. Run `px-cluster config` to inspect the origin of each resolved version setting.

### The version matrix

`px-cluster matrix SUITE FILE...` runs one test suite sequentially across multiple version sets. Each `FILE` argument is a configuration file that re-pins the HBase profile, the runtime distribution releases, or the role JDK versions. For each file in turn, the command builds Phoenix, stages the container image, provisions the cluster, runs the suite, and tears the cluster down, evaluating the matrix file ahead of any `--config FILE` options on the command line. It prints one summary row per version set, writes the table to `$PX_OUT/matrix/<run-id>/matrix.tsv`, and records each set's resolved versions in its suite session directory.

```sh
px-cluster matrix smoke set-2.6.env set-2.5.env --class validation \
  --config dev/harness/docker/env/host-24g.env
```

## The cluster network

All cluster instances run on a dedicated bridge network managed by the harness and never use host networking. Each instance gets a fixed hostname of the form `<role>-<index>` (such as `namenode-0`, `regionserver-2`, or `client-0`), and cluster nodes address one another by these hostnames. Inside its container, each daemon binds its listening ports on all interfaces so peers on the bridge network can connect.

Every port in the port map is published only on the host's `127.0.0.1` loopback address using the same port number as inside the container. This keeps one port map across containers, host tools, and clients while preventing access to cluster services from outside the host. JVM debug ports are published only when the deployment is rendered with `PX_JVM_DEBUG=1`. During bring-up, host preflight aborts if any published port is already bound on `127.0.0.1`.

From the host, you can reach all published endpoints at `127.0.0.1:<port>`, including daemon web interfaces, JMX servlets, and JVM debug ports, and query `px-cluster endpoint` to find the port assigned to a specific instance. Running a JDBC or HBase client directly on the host is not supported because HBase returns internal container hostnames that do not resolve on the host. Run client workloads inside the `client` or `tooling` container instead, for example with `px-cluster exec client 0 -- /bin/bash`, where the rendered `phoenix-client.properties` file provides the JDBC URL. Running `px-cluster exec client 0 -- pherf ARGUMENT...` executes Pherf inside the client container on the standard driver classpath, with `PHERF_CONF` prepending a configuration directory and `PHERF_EXT` appending extra JARs. See "The network" in `docs/backends.md` for the full networking specification.

## Exit codes

The harness commands and the substrate contract share one exit code vocabulary. Callers branch on the numeric exit code, while detailed causes go into the error message, the cluster-check verdict stream, and the result bundle manifest.

| Code | Name | Meaning |
|---|---|---|
| 0 | ok | The requested operation succeeded, or `px-cluster down` found no recorded cluster. |
| 1 | failure | The system under test or the requested operation failed. |
| 2 | usage | The command-line syntax or a supplied value is invalid. |
| 3 | anomaly | The run outcome cannot be trusted. |
| 4 | timeout | A finite wait bound expired before its target condition was satisfied. |
| 5 | unsupported | The active backend or host environment lacks a required capability. |
| 6 | no such object | A referenced object does not exist. |
| 130, 143 | interrupted, terminated | An INT or TERM signal terminated the command. |

Exit code 0 covers PASS, SKIP, and ADVISORY verdicts. Exit code 1 covers FAIL and INCONCLUSIVE outcomes, a failed check or build, leftover resources remaining after down, an unwritable output path, and an unresponsive runtime. Exit code 2 covers invalid syntax or values, an unrecognized token from a fixed vocabulary, and an attempted write inside the repository tree. Exit code 3 covers an instance that restarted, exited, vanished, or ran out of memory, a failed gate or preflight check, another active cluster holding the host, and an ERROR verdict. Exit code 4 includes a host that remained busy. Exit code 5 covers an unsupported backend capability, a missing required tool, or a container engine that rejected the client connection. Exit code 6 covers an unknown cluster, scope, instance, port, bundle, session, suite, test, group, image, or configuration file. `px-cluster exec` forwards the target command's exit status verbatim, including codes 124 through 127.

Automation can rely on one main distinction: exit code 1 means the system under test failed, while exit code 3 means the collected evidence or execution environment cannot be trusted. The verdict mapping is defined in `lib/common.sh`: PASS, SKIP, and ADVISORY map to 0; FAIL and INCONCLUSIVE map to 1; and ERROR maps to 3. Every help message that maps a verdict to an exit code prints this table.

Exit code 3 signals a cluster anomaly on every backend. During a test run, `px-run` snapshots instance state before and after the workload, and overrides a verb exit status of 0 or 1 with code 3 whenever an instance not covered by a planned action shows any of three transitions: its restart count increased; it was running beforehand and is exited, dead, or unknown afterward; or it vanished. For every affected instance, the run record captures both the termination reason and the out-of-memory flag so operators can distinguish an unexpected restart from an OOM kill.

While the `prepare` and `run` verbs execute, `px-run` also compares the live cluster against the initial snapshot every `PX_POLL_INTERVAL_S` seconds. The first unplanned restart, exit, disappearance, or out-of-memory kill aborts the run immediately with exit code 3 regardless of what the verb would return: `px-run` stops the active verb, writes an `abort` row naming the affected instance and its state change, and takes the second snapshot to preserve failure evidence. Because a workload running against a broken cluster produces no valid measurements, the run does not wait for the verb to finish. After an anomaly abort, `restore` does not run against the untrusted cluster, and `px-run` records a `SKIP` verdict for `driver.restore` with reason `anomaly abort`.

An action counts as planned only when `px-cluster` (`kill`, `signal`, `restart`, `scale`, or `group`) or a scheduled disruption managed by `px-run` writes an entry to the planned-action record before executing the change. Only rows written during the active run apply, so disruptions from earlier runs never mask new failures. See `docs/backends.md` for the record schema and semantics.

`sb_exec` returns the exit status of the command it runs and reserves codes 124 through 127 for substrate framing errors (see `docs/backends.md`).

## Host safety

Because the harness runs on a developer workstation shared with other work, it enforces host-level safeguards. These checks read host state from standard utilities on `PATH` (`uname`, `uptime`, `vm_stat`, `df`, `getconf`, and `ps`) and read Linux host memory from `/proc/meminfo`. The self-test suite puts mock utilities first on `PATH`, and a mock `uname` reporting `Darwin` selects the `vm_stat` memory path on any host platform.

**Preflight.** `scripts/preflight.sh` runs a fast phase followed by a memory phase. The fast phase queries the backend to check the container engine, client credentials, component versions, and loopback ports, stopping at the first engine fault. Any refusal in the fast phase stops preflight before the memory phase runs, returning its specific exit code and diagnostic message: code 1 if the engine did not respond, code 5 if the engine refused the client, or code 3 if a port in the port map is already in use. The memory phase compares the sum of the container memory limits against total engine memory minus 4 GiB, and requires at least `PX_PREFLIGHT_MIN_DISK_MIB` of free disk space under `$PX_OUT` on the host and at least `PX_PREFLIGHT_MIN_CPUS` processors. The processor check uses the lesser of the host and engine processor counts and reports both values. Any check below its threshold rejects the deployment with exit code 3, naming the resource and the measured value. The active run class sets both thresholds.

**Sleep inhibition.** While a cluster is up or a test run is active, a sleep inhibitor keeps the host awake with `caffeinate -i -s` on macOS or `systemd-inhibit --what=sleep:idle` on Linux, or logs a warning if neither tool is installed. `px-cluster up` starts the cluster-scoped inhibitor and every teardown path releases it. `px-run` starts its own inhibitor for the duration of the run and releases it on every exit path, including interrupt and termination signals. That inhibitor also exits with `px-run` on both platforms even after `SIGKILL`: through `-w` on its process ID on macOS, and under `systemd-inhibit` on Linux through a watchdog command that exits as soon as the `px-run` process disappears. An inhibitor that exits immediately produces the same warning as a missing inhibitor tool. The inhibitor PID is stored in `$PX_OUT/state/inhibit-<holder>`. Releasing an inhibitor stops only that recorded process, and only while its command line still names the inhibitor, so an inhibitor started independently by the operator is never stopped.

**Health monitor.** `px-cluster up` launches `px-tool monitor` for the cluster, and every teardown stops it. Every `PX_MONITOR_INTERVAL_S` seconds (default 30), the monitor samples per-instance memory usage via `sb_sample_resources`, appends the rows to `samples.tsv`, and checks free host memory. A breach is declared only when available host memory drops below `PX_MONITOR_HOST_FREE_MIB` (default 1024), because host memory exhaustion affects the whole workstation, whereas an instance hitting its own memory limit stays confined to its container where `px-run` reports the OOM kill. When a breach occurs, the monitor writes the triggering sample to `breach.tsv` in its run directory at `$PX_OUT/monitor/<run-id>`, tears the cluster down with `px-cluster down`, and exits with code
3. Any active `px-run` copies `breach.tsv` into its own run directory and references it in its abort row. Concurrent `px-cluster down` calls for the same scope run sequentially, and the second call succeeds as already down. Each sampling cycle also refreshes `$PX_OUT/state/monitor-<scope>.heartbeat`, whose age is checked by the monitors subject of the bootstrap probe. The setup instance reads this heartbeat through a read-only mount of `$PX_OUT/state`, and the probe accepts a heartbeat age of up to three monitor intervals.

**Quiet-host check.** Timing measurements are meaningful only on a quiet host. After `validate` and before `prepare`, `px-run` runs `px-tool quiet-host`, which compares the host's one-minute load average (as a percentage of its processor count) against `PX_QUIET_HOST_LOAD_PCT`. Two settings control this check: `PX_QUIET_HOST_WAIT_S` bounds how long the check waits for load to drop (0 takes a single sample), and `PX_REQUIRE_QUIET_HOST=1` fails the run with exit code 4 if the host is still busy when the wait expires. The check is disabled and takes no sample only when the wait duration is 0 and no quiet host is required, which is the validation run class default. Both a disabled check and a busy host on a run that does not require a quiet host mark the run as contaminated: the run record gets a `contamination quiet-host` row, any failing timing verdict is downgraded to `ADVISORY`, and every verb receives `PX_CONTAMINATION=quiet-host`. The check prints its load samples, a `quiet_host STATE SAMPLES ELAPSED LOAD` summary row with state `quiet`, `contaminated`, `refused`, `unmeasured`, or `off`, and a closing `result STATUS CODE host` row where status is `ok` for a quiet host, `warn` when contaminated or unmeasured, `fail` when a required quiet host is refused or unmeasured, and `skip` when disabled; `px-run` records the `quiet_host` row in its run record.

Three causes can mark a run as contaminated: `quiet-host`, `dedicated-node` (a remote Kubernetes target with no dedicated nodes declared), and `sizing`. `px-run` records the first two before `prepare`, and records `sizing` after the workload of a measurement run whenever `cluster.resources` detects a memory, heap, or CPU shortfall in the run's own outputs or cannot measure one (`unmeasured`), then restamps every metric record with that cause. By contrast, a sizing departure does not contaminate a run. The topology record lists each departure in `PX_SIZING_OVERRIDES`, which the `sizing` manifest member exposes. A departure is a JDK selection, an instance count, the SNN or YARN switch, the replication factor, the agent count, an HBase fraction, or a YARN allocation that differs from the run class file. It is also any role memory value or YARN capacity that does not come from a shipped host file, even when it equals the value of that file. A value from `-e`, the environment, another `--config` file, `local.env`, or a plug-in is such a departure. Every bundle from a rendered cluster also includes `cluster/sizing.tsv`, whose `host` row names the shipped host file that gave the baseline (`host-24g`, `host-48g`, or `none`). Its digest appears in the `sizing` manifest member and in the `sizing` column of `report/run-summary.tsv`, and `px-bundle analyze` compares timing results only across runs with the same digest. Each metric record captures the run class and contamination state at write time. `px-report` demotes any failing `duration` verdict to `ADVISORY` unless the run is in the measurement class and has no contamination row, while count, share, and functional checks stay authoritative on any host. The measurement run class waits up to 300 seconds and requires a quiet host.

## The host memory check

Starting another role group commits its container resource limits against the container engine, so `px-cluster group start`, `px-pherf start`, and `requires` handling in `px-suite` run `scripts/preflight.sh --phase memory` through `px_memory_recheck` in `lib/common.sh` before starting each group. `px_memory_recheck` defines the invocation contract and exit codes; any non-zero status blocks the group from starting. This check evaluates only the `engine_memory` and `engine_cpus` rows from the backend preflight, because the full preflight's host port checks fail while a cluster is already running.

### The host files

Host preflight counts every rendered service, including on-demand role groups. The memory of every role comes from one host file. A host file sets the container memory limit, the fixed JVM heap (`-Xms` equals `-Xmx`), and the direct memory limit of each daemon role. It also sets the YARN capacities (`PX_NM_RESOURCE_MIB`, `PX_YARN_MAX_ALLOC_MIB`, and `PX_MR_TASK_MIB`) and the container limits of the Pherf controller and agents, whose JVMs derive the heap as a fraction of that limit. The run class files set only policy: the collectors, the preflight floors, the quiet host settings, the topology counts, the JDKs, and the HBase tuning. No run class file, backend default, or `docker/env/defaults.env` sets a memory value, and the harness has no default host sizing.

The harness ships two host files, and the operator picks one at configuration stage 2:

- `docker/env/host-24g.env` sizes a host of up to 32 GiB with a 24 GiB container engine.
- `docker/env/host-48g.env` sizes a 64 GiB host with a 48 GiB container engine.

Pass the file with `--config dev/harness/docker/env/host-24g.env` (or `host-48g.env`), or copy its assignments into `docker/env/local.env` on that host. Every command that renders or brings up a cluster needs the host sizing: `px-cluster render`, `px-cluster up` and its dry run, `px-cluster push`, `px-cluster matrix`, `px-pherf start`, `px-pherf run`, and the two generators. When no stage sets it, the command exits with code 2 before it renders anything and names both files. When some core role values are missing, the command fails in the same way and names the unset values. Commands that only read a bundle or the cluster record need no host file. The cluster record keeps the host sizing, so `px-cluster scale`, `px-cluster group start`, `px-pherf scale`, and the other commands on an up cluster need no `--config`.

Supporting roles use a 512 MiB heap on the small host (1 GiB for the NameNode) and a 1 GiB heap on the large host, which leaves the RegionServers and the workload client to split the remaining budget (values below are heap / container limit in MiB):

| Role | Count | `host-24g.env` (24 GiB engine) | `host-48g.env` (48 GiB engine) |
|---|---|---|---|
| ZooKeeper | 1 | 512 / 768 | 1024 / 1536 |
| NameNode | 1 | 1024 / 1536 | 1024 / 1536 |
| Secondary NameNode (`PX_SNN=1`) | 1 | 1024 / 1536 | 1024 / 1536 |
| DataNode | 3 | 512 / 1024 | 1024 / 1536 |
| HBase Master | 1 | 512 / 1024 | 1024 / 1536 |
| RegionServer | 3 | 1280 / 2048 | 4352 / 6400 |
| Workload client | 1 | 1536 / 2048 | 3072 / 4096 |
| Tooling, setup | 1 each | 256 / 512 | 256 / 512 |
| ResourceManager, JobHistory (`PX_YARN=1`) | 1 each | 512 / 768 | 1024 / 1536 |
| NodeManager (`PX_YARN=1`) | 1 | 512 / 2560, 1536 schedulable | 1024 / 4608, 3072 schedulable |
| Pherf controller (`PX_PHERF=1`) | 1 | container 1024 | container 1024 |
| Pherf agent (`PX_PHERF=1`) | 2 | container 1536 | container 2048 |

Supporting roles total 7424 MiB on the small host and 10240 MiB on the large host, which brings the default topology to 15616 MiB and 33536 MiB of total container limits. No Secondary NameNode is rendered by default (`PX_SNN=0`). All 48 GiB numbers assume a container engine reporting 48001 MiB, which remains an estimate until measured on that host. Run the harness directly on the large host (connecting over SSH to build and run locally, then copying result bundles back) rather than pointing a local harness run at a remote container engine; see [Running on the large host](docs/howto/harness-tools-and-bundles.md#running-on-the-large-host).

### Overlays

Committed sizing overlays load at configuration stage 2 with `--config`; when multiple files are passed, earlier files take precedence over later ones, and `-e` overrides all of them:

- `docker/env/override-groups-24g.env` (small tier only): trims each RegionServer to 1280 / 2048 MiB and the workload client to 512 / 1024 MiB so one on-demand role group (either the Distributed Pherf tier or the YARN tier, not both at once) fits alongside the core cluster. On px-k3d, the YARN tier exceeds the budget, and the Pherf tier fits only with a single agent (`-e PX_PHERF_AGENT_COUNT=1`).
- `docker/env/override-micro.env`: shrinks the topology to one DataNode, one RegionServer, and an HDFS replication factor of 1. Because it sets no memory sizes, it composes cleanly with either host tier (for example, `--config dev/harness/docker/env/override-micro.env` followed by `--config dev/harness/docker/env/host-48g.env`). The rendered `hbase-site.xml` binds both `hbase.regionserver.hlog.replication` and `hbase.regionserver.hlog.tolerable.lowreplication` to the HDFS replication factor so the WAL writes to a single-DataNode pipeline without rolling logs on under-replication. Use this overlay only for isolated microbenchmarks of a single code path or setting, never for stability, SLA, or scalability evaluations.
- `docker/env/override-rs5.env`: sets uniform per-instance sizing (matching `docker/env/override-groups-24g.env`) for a RegionServer scale-out curve at `-e PX_RS_COUNT=N` for N = 1, 3, 5 across three DataNodes. On the small tier, N = 5 fits only on Compose. On the large tier, place this overlay ahead of `docker/env/host-48g.env` so every point on the curve keeps the same RegionServer sizing.

Applying an overlay is recorded in the result bundle as a sizing departure (`PX_SIZING_OVERRIDES` and the sizing digest) rather than a run contamination. Because `px-bundle analyze` compares timing results only across runs with the same sizing digest, both sides of a comparison must use the same overlays.

### What fits

The totals below are the summed container limits from offline renders, and each spare column shows the remaining headroom below the budget (19905 MiB for Compose and 17601 MiB for px-k3d on the small host, and an estimated 43905 MiB and 41601 MiB on the large host). Both run classes and both backends render the same totals:

| Configuration | Limits (MiB) | Compose spare | px-k3d spare |
|---|---|---|---|
| host-24g, default | 15616 | 4289 | 1985 |
| host-24g + `PX_SNN=1` | 17152 | 2753 | 449 |
| host-24g + `PX_PHERF=1` (2 agents) or `PX_YARN=1` | 19712 | 193 | over |
| host-24g + `PX_PHERF=1` + `PX_PHERF_AGENT_COUNT=1` | 18176 | 1729 | over |
| host-24g + `PX_PHERF=1`, 3 agents (measurement) | 21248 | over | over |
| host-24g + `PX_PHERF=1` + `PX_YARN=1` | 23808 | over | over |
| host-24g, one node (`PX_DN_COUNT=1 PX_RS_COUNT=1 PX_HDFS_REPLICATION=1`) | 9472 | 10433 | 8129 |
| host-24g + `PX_RS_COUNT=N`, N = 1 / 3 / 5 | 11520 / 15616 / 19712 | 8385 / 4289 / 193 | 6081 / 1985 / over |
| host-48g (estimate) | 33536 | 10369 | 8065 |
| host-48g + `PX_SNN=1` | 35072 | 8833 | 6529 |
| host-48g + `PX_PHERF=1` | 38656 | 5249 | 2945 |
| host-48g + `PX_PHERF=1`, 3 agents (measurement) | 40704 | 3201 | 897 |
| host-48g + `PX_YARN=1` | 41216 | 2689 | 385 |
| host-48g + `PX_PHERF=1` + `PX_YARN=1` | 46336 | over | over |
| override-micro + host-48g | 17664 | 26241 | 23937 |

The YARN group (ResourceManager, one NodeManager, and JobHistory) is rendered only when `-e PX_YARN=1` is passed at bring-up, and its containers stay stopped until started (`px-cluster group start yarn` or a suite test with `requires: yarn`). Running a `requires: yarn` test against a cluster rendered without YARN fails instead of re-rendering the cluster (see [YARN on demand](docs/howto/harness-tools-and-bundles.md#yarn-on-demand)). The validation run class allows one or two Pherf agents (rendering rejects `PX_PHERF_AGENT_COUNT=3` under validation with exit code 2); a three-agent topology is a measurement-class configuration and fits only on the large host tier. These capacity totals are also noted in the header comments of `docker/env/class-measurement.env`, `docker/env/host-48g.env`, `docker/env/override-groups-24g.env`, and `docker/env/override-rs5.env`.

## Verdict severity

Every verdict record carries a severity level from a total order:

```text
PASS  <  SKIP  <  ADVISORY  <  FAIL  <  ERROR
```

When aggregating verdicts, the highest severity wins. Only `FAIL` and `ERROR` are failing outcomes. `ERROR` is reserved for harness or infrastructure faults, keeping a cluster anomaly separate from a functional or performance regression in the workload. Neither `SKIP` nor `ADVISORY` fails a run: a check whose required input artifact is missing emits `SKIP`, and a timing assertion evaluated on a noisy host emits `ADVISORY`. The severity ordering is implemented in `suites/lib/common.sh`.

`px-report [BUNDLE]` merges the verdict streams for a single run using this ordering after applying the demotion rule above, and writes `report/verdicts.tsv`, the run summary, and the cluster summary into the result bundle. Without an operand, it reads the newest completed bundle and prints a closing `result RESULT CODE BUNDLE` row. See "Verdict severity" in `docs/bundle-format.md` for the four steps of the merge procedure.

`px-suite` applies the same ordering to a suite session. Each test's exit code maps to an initial severity: 0 maps to `PASS`, 5 maps to `SKIP`, 2, 3, and 6 map to `ERROR`, and any other exit code maps to `FAIL`. If a test records verdicts, it takes the highest severity from its verdict stream when that exceeds the exit-code mapping; for a driver test, those are the effective rows of `report/verdicts.tsv` in its bundle. Any verdict record with a severity outside the defined ordering is rejected and elevates the test outcome to `ERROR`. At the suite level, the session takes the worst severity across all executed tests, with one exception: if no test verified anything (either because every test resolved to `SKIP` with no verdict of another severity, or because no tests ran), the session ends as `INCONCLUSIVE`. A driver test whose executed checks passed alongside `SKIP` rows for unsupported checks resolves to `SKIP` but still counts as having verified checks. `INCONCLUSIVE` is a summary result rather than a verdict severity, and no individual verdict record may carry it. Both `px-suite` and `px-report` print the final result and exit with 0 for `PASS`, `SKIP`, or `ADVISORY`, 1 for `FAIL` or `INCONCLUSIVE`, and 3 for `ERROR`. Each test result row printed by `px-suite` records the test's bundle in a seventh column (left empty if the test did not run), and `results.tsv` persists the same rows. A completed session ends stdout with a `result RESULT CODE SESSION_DIR` row; an interrupted session emits no closing row.

## Self-test

The self-test suite in `test/run-tests.sh` runs without a container runtime, network access, or a prior Maven build, so it works on a developer laptop or inside the pre-commit CI container. It emits TAP output and exits with code 1 on any assertion failure. To guard the backend boundary, it verifies through three independent layers that nothing outside the active backend invokes a container runtime or Kubernetes CLI directly: a static source scanner with a documented allowlist that fails on stale entries, a runtime shell trap that exits with code 2 on unauthorized calls, and a mock runtime shim tested with a negative control, a simulated hostile driver, and a positive control. These three layers are documented in `docs/backends.md`. Using the same mock runtime, the suite tests every substrate contract function and every `px-cluster` subcommand, and finishes by verifying that no new files or directories were left under the working tree root.
