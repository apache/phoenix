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

# How to run a standalone Pherf fleet and drive it over REST

A single Pherf JVM on one host can become the bottleneck of a load test before the target database
cluster reaches its capacity ([client-bound or cluster-bound][bound]). Distributed Pherf splits a
workload across an agent fleet on dedicated load hosts and drives an external cluster through its
ZooKeeper quorum. This guide covers deploying the standalone controller and agents, sizing their
container memory limits, and driving runs through the REST API. If you are testing against a
harness-managed cluster, use [The fleet tier][fleet-tier] instead. To run a live database workload
across the fleet and read the resulting report, see
[How to run a plan on a fleet](02-first-fleet-run.md).

## What you need

- Each load host needs Docker with Compose v2, `curl` 7.76+, and `jq`; the build host needs JDK 17
  and Maven ([shared setup][hub]).
- Container memory limits are 1024 MiB for the controller and 1536 MiB per agent (5632 MiB total for
  three agents), so the standalone fleet cannot run alongside a harness cluster on a 24 GiB Docker
  engine where 17152 of 19905 MiB is already used. Local port `127.0.0.1:8780` must also be free.
- The target cluster's ZooKeeper quorum and all advertised host names must resolve from inside the
  containers. You can use `zk.invalid:2181` when running without a cluster, because none of the
  steps below open a database connection unless you run a live workload.
- Expect about 5 minutes of wall time, plus roughly 10 minutes for the first container image build.

Command outputs that do not need a backing cluster come directly from real runs. Cluster-dependent
outputs are adapted from earlier runs on the 24 GiB reference host and need no scaling because the
standalone fleet does not depend on the target cluster topology.

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/standalone-fleet"; mkdir -p "$HOWTO"
export COMPOSE_FILE=dev/harness/docker/pherf/compose.yaml
PF=http://127.0.0.1:8780/v1
agents_n() {
  until [ "$(curl -fsS "$PF/agents" 2>/dev/null | jq '.agents | length')" = "$1" ]; do sleep 1; done
}
```

Here `COMPOSE_FILE` points every `docker compose` command at the standalone compose file, `PF` sets
the controller REST API base URL, and `agents_n N` polls until `N` agents have registered with the
controller.

## Start the fleet

```sh
px-cluster build -e PX_PHERF=1
export PX_PHERF_IMAGE_TAG="$(px-cluster config PX_PHERF_IMAGE_TAG | cut -f 2)"
export PHERF_ZOOKEEPER=zk1.example.net:2181   # your quorum, or zk.invalid:2181
docker compose up --detach --wait
agents_n 3
curl -fsS "$PF/agents" | jq -r '.agents[] | "\(.id) \(.state) \(.incarnation) \(.offsetMs) \(.delayMs)"'
```

```text
... INFO  px-cluster: built the image px-pherf:hbase-2.6.7-profile-2.6
...
 Container px-pherf-standalone-agent-3 Healthy
3156095d3d66 IDLE 84b950cb-9c30-4aae-9858-af0f46edbd7f 20 49
982b8b7f8e69 IDLE b3cfd988-4f7e-4fe2-8c30-575ad2287e5c 20 47
9837e11f37c6 IDLE bb5d79f0-a8a7-49cd-bcf8-58e009bb1ffb 20 48
```

- The output columns are `id` (the container host name by default), `state`, `incarnation` (a fresh
  identifier created on each process start), `offsetMs` (estimated agent clock minus controller
  clock), and `delayMs` (round-trip network delay of the best control exchange). Here two agents
  have delays of 48 ms or higher: the controller logs a warning that the 50 ms start-skew bound
  cannot be proven for those agents, and any step assigning two such slots will fail the
  `pherf.fleet.start_skew` verdict check in the fleet report, though the run still executes.
- The Compose file starts one controller container (1024 MiB memory limit with
  `-XX:MaxRAMPercentage=50`) and three agent containers (1536 MiB memory limit with
  `-XX:MaxRAMPercentage=35`). It publishes only `127.0.0.1:8780` on the host and keeps port 8790 on
  the internal Compose network.
- Keep both environment variables exported for every `docker compose` command (including `down`), or
  Compose exits with `required variable PHERF_ZOOKEEPER is missing a value: set the ZooKeeper quorum
  of the target cluster`.
- Because `--wait` returns as soon as container health checks pass rather than waiting for fleet
  registration, wait for the expected agent count with `agents_n`.
- Resize the fleet with `docker compose up --detach --wait --scale agent=N` (which uses 1024 + N x
  1536 MiB of memory; removed agents send `goodbye` immediately). Rebuild the image after source
  changes so every container runs the same build.

## Size the agents

Each agent runs Pherf in a child JVM (for offline validation during preparation and for workload
generation at launch) that inherits the agent's JVM options. With `-XX:MaxRAMPercentage=35`, the
resident agent JVM and the child JVM can each use up to 35% of the 1536 MiB container memory limit
(~537 MiB per JVM, or 70% combined). Always size container memory for both JVMs running at once: at
roughly ~1.5 KB of heap per operation, a 537 MiB heap holds at most ~350000 operations in total, so
keep each slot below ~200000 operations per run (for example, 3000 ops/s over 60 s is 180000
operations). For higher operation counts, add more agents or raise the per-agent container memory
limit while keeping the 35% heap percentage.

```sh
cat >"$HOWTO/agents-3g.yaml" <<'EOF'
services:
  agent:
    mem_limit: 3072m
    memswap_limit: 3072m
EOF
export COMPOSE_FILE="dev/harness/docker/pherf/compose.yaml:$HOWTO/agents-3g.yaml"
docker compose up --detach --wait
```

Running `docker compose config --format json` shows the merged container memory limit
(`"mem_limit":"3221225472"`, which is 3072 MiB).

## Put agents on dedicated hosts

A single Compose deployment puts all agent containers on one Docker engine, where they share the
same physical CPUs. To separate load generation from the database cluster host or spread client CPU
load across multiple machines, run the controller on one host and one agent container on each
dedicated load host using the same image
([Find the throughput limit and what runs out first][limit]).

```sh
docker save "$PX_PHERF_IMAGE_TAG" | ssh "$H" docker load
# On the controller host:
docker run --detach --name pherf-controller --memory 1024m --memory-swap 1024m \
  --env PHERF_JAVA_OPTS=-XX:MaxRAMPercentage=50 --volume pherf-run:/var/lib/pherf/run \
  --publish 127.0.0.1:8780:8780 --publish "$CTL:8790:8790" "$PX_PHERF_IMAGE_TAG" controller start
# On each load host:
docker run --detach --name pherf-agent --memory 1536m --memory-swap 1536m \
  --env PHERF_AGENT_ID="$(hostname -s)" --env PHERF_CONTROLLER="http://$CTL:8790" \
  --env PHERF_ZOOKEEPER="$QUORUM" --env PHERF_JAVA_OPTS=-XX:MaxRAMPercentage=35 \
  "$PX_PHERF_IMAGE_TAG" agent start
```

- Build the image on the controller host and copy it to each load host with `docker save`. Because
  the image targets the build engine's CPU architecture, all participating hosts must use that same
  architecture. Export `CTL` (the controller's private address), `QUORUM`, and `PX_PHERF_IMAGE_TAG`
  in the shell on each host.
- Give each agent a distinct ID with `PHERF_AGENT_ID` (matching `[A-Za-z0-9._-]{1,63}`). The image
  defines no default health check, so there is no `--wait` flag to wait on readiness; run
  `agents_n N` on the controller host to wait for registration.
- Make sure the ZooKeeper quorum and every host name advertised by the HBase master and
  RegionServers resolve inside each agent container. Pass `--add-host NAME:IP` for any host entries
  that live only in the load host's `/etc/hosts`. If the target cluster needs custom client settings,
  mount a client `hbase-site.xml` with
  `--volume "$PWD/hbase-site.xml:/opt/pherf/conf/hbase-site.xml:ro"`, since `/opt/pherf/conf/` is
  first on the class path for both the agent and its Pherf child processes.
- Because the protocol has neither authentication nor TLS, any client that can reach port 8780 can
  start workloads and download run bundles, and any process that can reach port 8790 can join the
  fleet and receive plans. Bind port 8790 only to a private network interface, bind port 8780 only
  to `127.0.0.1`, and reach the REST API remotely over an SSH tunnel with
  `ssh -L 8780:127.0.0.1:8780 <controller host>` ([Security](../../README.md#security)).
- The controller measures and compensates for clock offsets between hosts, but any agent with a
  `delayMs` of 48 ms or greater cannot meet the 50 ms start-skew guarantee. Keep load hosts close to
  the controller on the network, and note that the synchronization bound assumes no wall-clock step
  happens during startup ([Start synchronization](../../README.md#start-synchronization)).

## Drive a run over REST

A test plan is submitted as a JSON document. Fleet-wide workload totals go in structured step fields
for the controller to split across slots, and the remaining Pherf flags go in `args`
([Plans](../../README.md#plans), [Work split](../../README.md#work-split)).

| Step field | The agent passes | Split across slots |
|---|---|---|
| `scenario` | `-scenarioFile slice/<scenario>` | no |
| `rate` | `-targetRate r_i` | yes |
| `threads` | `-threadCount t_i` | yes |
| `rows` | `-rowCountOverride n_i` | yes |
| `durationMs` | `-runDurationMs D` | no |

- Include `-q` in `args` whenever you set `rate`, `threads`, or `durationMs`, because
  [launch overrides][overrides] require `-q` (otherwise the preparation phase aborts the run). The
  agent owns `-label`, `-z`, `-validate`, and the five structured step fields; submission validation
  rejects those flags along with `-analyze`, `-compare`, `-listFiles`, `-h`, `-t`, `-s`, and any
  split that assigns a 0 share. Note that concatenated short options such as `-zhost:2181` are not
  caught by the submit check, so plans must not pass agent-owned options in any form.

```sh
cat >"$HOWTO/base.json" <<'EOF'
{"seed": 8070, "runClass": "validation",
 "steps": [{"agents": 2, "scenario": "s.xml", "documents": {"s.xml": "<datamodel/>"},
            "args": ["-q", "-disableSchemaApply"], "rate": 100, "threads": 2, "rows": 1000}]}
EOF
create() {
  curl -fsS -H 'Content-Type: application/json; charset=utf-8' --data-binary "@$1" "$PF/tests" |
    jq -r .id
}
submit() {
  local r
  r="$(curl -sS --fail-with-body -d '' "$PF/tests/$1/runs")" || { echo "$r" >&2; return 1; }
  jq -r .runId <<<"$r"
}
```

The `create FILE` helper registers a test plan and prints its test ID; `submit TEST` starts a run
and prints its run ID (or writes the error body to standard error on failure). Adding
`-targetRate 50` or `-analyze` to `args`, or setting `rate` to 1 across two slots, causes the
controller to return HTTP 400 `bad_request` naming the offending JSON path before any work is sent
to an agent:

```text
{"error":"bad_request","message":"steps[0].args[2]: -targetRate belongs to the agent; use the step field rate"}
{"error":"bad_request","message":"steps[0].args[2]: -analyze is not allowed in a distributed run"}
{"error":"bad_request","message":"steps[0].rate: slot 1 gets a share of 0 of 1"}
```

Against a live database cluster, a full test lifecycle takes five REST API calls
([How to run a plan on a fleet](02-first-fleet-run.md) shows this sequence with live output):

```sh
T="$(create "$HOWTO/plan.json")"
R="$(submit "$T")"
until [ "$(curl -fsS "$PF/tests/$T/runs/$R/status" | jq -r .state)" != RUNNING ]; do sleep 1; done
curl -fsS "$PF/tests/$T/runs/$R/report" >"$HOWTO/report.json"
curl -fsS "$PF/tests/$T/runs/$R/bundle" | jq -r '.files[].path'
curl -fsS -d '' "$PF/tests/$T/end" | jq -c '{id, state}'
```

Each registered test holds one execution plan, each run under that test executes an independent
replicate with its own committed output bundle, and `end` closes the test once its final replicate
finishes ([REST API](../../README.md#rest-api)). The harness `pherf-distributed` driver drives fleet
runs with this same sequence of calls ([driver contract][driver]).

## Let the fleet validate before it sends traffic

During preparation, each participating agent runs Pherf's offline validator in a child JVM against
its assigned workload slice using the exact share overrides computed for the run. During step 0
preparation, each slot `s` of `n` also validates slices from later steps whose slot index `k`
satisfies `k mod n = s`, so a partitioning error in any step aborts the run before any database
traffic is sent.

```sh
jq -n --rawfile s phoenix-pherf-distributed/src/test/resources/fleet/closed_loop_scenario.xml \
  '{seed: 8070, runClass: "validation",
    steps: [{agents: 2, weights: [999, 1], scenario: "closed_loop_scenario.xml",
             documents: {"closed_loop_scenario.xml": $s},
             args: ["-q", "-disableSchemaApply"], rows: 1000}]}' >"$HOWTO/plan-abort.json"
T_AB="$(create "$HOWTO/plan-abort.json")"
R_AB="$(submit "$T_AB")"
until [ "$(curl -fsS "$PF/tests/$T_AB/runs/$R_AB/status" | jq -r .state)" != RUNNING ]; do sleep 1; done
curl -fsS "$PF/tests/$T_AB/runs/$R_AB/status" | jq -r '"\(.state): \(.reason)"'
curl -fsS "$PF/tests/$T_AB/runs/$R_AB/status" |
  jq -c '.steps[0].slots[] | {slot: .identity.slot, state, rows: .share.rows}'
```

```text
ABORTED: agent 9837e11f37c6: cogen.walk /tmp/pherf-agent-9837e11f37c6-.../slice/closed_loop_scenario.xml
scenario fleetClosedLoop querySet 1: SELECT: worker 1 of 2 has no committed row at the start, with 1
committed rows in all; cogen.walk ... SCAN: worker 1 of 2 has no committed block at the start, with
1 committed blocks in all
{"slot":0,"state":"CANCELLED","rows":999}
{"slot":1,"state":"FAILED","rows":1}
```

In actual output, the failure reason appears on a single line. Because the scenario defines two
reader workers, splitting 1000 rows with weights of 999:1 gives slot 1 only 1 row, leaving worker 1
on slot 1 without an initial row to read. The agent's offline validator checked slot 1's effective
share (`-rowCountOverride` 1) and rejected it, the controller cancelled slot 0, and the run moved to
`ABORTED` before any agent opened a database connection. Always validate the authored scenario
offline with Pherf's standalone validator first
([Author a scenario and validate it offline][validate]); the distributed preparation check catches
the extra constraints that show up only after the workload is split across slots
([Agent workload](../../README.md#agent-workload)).

## Read the answers

Every non-2xx HTTP response returns a JSON body of the form
`{"error": "<code>", "message": "<text>"}`. Automated clients should branch on the HTTP status and
error code rather than on the diagnostic message text.

| Answer | Meaning | Do this |
|---|---|---|
| 400 `bad_request` naming a JSON path | The submitted execution plan failed validation. | Fix the offending field (use structured step fields instead of agent-owned options). |
| 404 `not_found` | The test, run, or agent ID is unknown or fails pattern validation. | Pass the exact identifier returned when the resource was created. |
| 409 `conflict` on `POST .../runs` | The test has already ended, another run for the test is `RUNNING`, or too few idle agents are available (`step 0 needs 3 agents but 2 are free`, with `; faulted: <ids>` appended when agents are faulted). | Wait for the active run to finish, start or scale out agents, or call `POST /v1/agents/<id>/reset`. |
| `ABORTED` | The run failed before any `launch` command and sent no database traffic. | Fix the plan or scenario problem reported in the run failure reason. |
| `FAILED` | Execution failed after at least one step received `launch`, or the run was in flight when the controller stopped. | Database traffic may have been sent; check the individual slot errors and the committed run bundle. |
| `CANCELLED` | An operator cancelled the run or ended the enclosing test. | Check the per-slot states to see how far execution got. |

When the controller restarts, all registered tests and completed runs are recovered from the
persistent run volume, live agents re-register within about 6 s, and any run that was in flight when
the controller stopped moves to `FAILED`
([Cancel, faults and reset](../../README.md#cancel-faults-and-reset),
[Persistence and restart](../../README.md#persistence-and-restart),
[Run states](../../README.md#run-states)).

## Stop the fleet

```sh
docker compose down --volumes
# Dedicated hosts: on each load host, then on the controller host
docker stop pherf-agent && docker rm pherf-agent
docker stop pherf-controller && docker rm pherf-controller && docker volume rm pherf-run
```

Running `down` still requires both Compose environment variables to be exported. `docker stop` sends
SIGTERM to each container (each agent sends `goodbye` and exits within 5 s), and removing the run
volume deletes all persisted tests and run bundles, so download any bundles you want to keep first.

## Where the details live

- [Environment](../../README.md#environment) lists every configuration variable and the validation
  rules that trigger exit status 2.
- [Container image](../../README.md#container-image) describes the container directory layout,
  class path setup, and role-specific health probes.
- [Scripts](../../README.md#scripts) covers the `pherf-distributed.sh` lifecycle verbs for
  host-managed processes outside containers.
- [Errors](../../README.md#errors) and [Endpoints](../../README.md#endpoints) specify the REST error
  codes and route contracts.
- [Plans](../../README.md#plans) details the full submission validation rules.
- [Persistence and restart](../../README.md#persistence-and-restart) explains the on-disk directory
  layout, atomic write protocol, and lock acquisition rules.

Return to the [Distributed Pherf HOWTOs](README.md).

[bound]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#client-bound-or-cluster-bound
[fleet-tier]: ../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier
[hub]: ../../../dev/harness/docs/howto/README.md
[limit]: ../../../dev/harness/docs/howto/find-the-throughput-limit.md
[overrides]: ../../../phoenix-pherf/README.md#launch-overrides
[driver]: ../../../dev/harness/docs/driver-contract.md#pherf-distributed
[validate]: ../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md
