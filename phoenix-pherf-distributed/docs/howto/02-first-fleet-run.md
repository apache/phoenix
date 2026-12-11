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

# How to run a plan on a fleet

A single Pherf JVM can become the bottleneck before the target cluster saturates, and some test
scenarios need multiple clients writing and reading disjoint key ranges at the same time.
Distributed Pherf splits a workload across multiple agents according to their weights and combines
their telemetry into a single Pherf report. This guide shows how to populate and query a table using
two agents with weights 1 and 2 through the controller REST API, check the combined results, and
handle failures.

See
[The fleet tier](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier) to run
automated suites or drive `pherf-distributed` through the harness. To deploy against your own hosts
and cluster, see
[How to run a standalone Pherf fleet and drive it over REST](01-standalone-fleet-and-rest-api.md).

Command outputs that do not need an active cluster come directly from real runs. Live cluster
outputs are adapted from earlier runs on the 24 GiB reference host and scaled to the three-node
topology; the 48 GiB figures are estimates until verified on that host.

## What you need

- The default 3 DataNodes, 3 RegionServers, and the fleet tier in the validation class. The small
  tier requires `--config dev/harness/docker/env/override-groups-24g.env` (18688 MiB with 1217 MiB
  to spare; the unadjusted default shape plus the fleet tier needs 21248 MiB and fails preflight).
  The large tier uses `--config dev/harness/docker/env/host-48g.env` (an estimated 38656 MiB).
  Always compare runs executed on the same cluster shape
  ([Plan a trustworthy measurement](../../../dev/harness/docs/howto/measurement-protocol.md)).
- Container images built with the fleet tier enabled via `px-cluster build -e PX_PHERF=1` (rebuild
  the images after any source change).
- `curl` and `jq` installed on the host, with no other harness cluster running.
- About 15 minutes of wall time, excluding the initial container image build.
- Agent heap capacity: each agent's child Pherf JVM gets about 537 MiB of heap on the small tier
  (or 716 MiB on the large tier) and keeps 1 to 1.5 KB of memory per recorded operation. Keep each
  slot's total operations per run (rate multiplied by duration in seconds) below 200,000 on the
  small tier or an estimated 300,000 on the large tier; in this walkthrough, the heavier slot runs
  160 x 30 = 4800 operations.
- Shared environment setup is covered in
  [the harness HOWTO hub](../../../dev/harness/docs/howto/README.md).

Run all commands from the Phoenix repository root in one shell session, because test and run IDs are
stored only in shell variables:

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/first-fleet-run"; mkdir -p "$HOWTO"
create() {
  curl -fsS -H 'Content-Type: application/json; charset=utf-8' --data-binary "@$1" \
    "$PF/tests" | jq -r .id
}
submit() {
  local r
  r="$(curl -sS --fail-with-body -d '' "$PF/tests/$1/runs")" || { echo "$r" >&2; return 1; }
  jq -r .runId <<<"$r"
}
pf_wait() {
  local last="" now
  while now="$(curl -fsS "$PF/tests/$1/runs/$2/status" |
      jq -r '[.state] + [.steps[0].slots[].state] | join(" ")')"; do
    [ "$now" = "$last" ] || { echo "$now"; last=$now; }
    case "$now" in
    RUNNING*) sleep 0.5 ;;
    COMPLETE*) return 0 ;;
    *) curl -fsS "$PF/tests/$1/runs/$2/status" | jq -r .reason >&2; return 1 ;;
    esac
  done
  return 1
}
```

`create FILE` registers a test plan and prints its test ID; `submit TEST` starts a run and prints
its run ID (or writes the controller's error response to stderr on failure); and `pf_wait TEST RUN`
prints each state transition and returns 0 only when the run reaches `COMPLETE`.

## Start the tier

```sh
px-pherf start --class validation --config dev/harness/docker/env/override-groups-24g.env
PF="http://$(px-cluster endpoint pherf-controller 0 rest | tr '\t' :)/v1"
curl -fsS "$PF/agents" | jq -r '.agents[] | "\(.id) \(.state)"'
```

```text
... INFO  compose.gen.sh: rendered 15 services for cluster default, class validation: 18688 MiB of container limits, 4096 MiB of them on demand, into .../deploy/default
...
memory_fit	ok	the limits 18688 MiB (18.25 GiB) fit the budget with 1217 MiB (1.19 GiB) to spare; the budget 19905 MiB (19.44 GiB) is the engine 24001 MiB (23.44 GiB) less the headroom 4096 MiB (4.00 GiB)
...
... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
pherf-agent-0	IDLE	3f0c2a71-5d8e-4b9a-a1c6-7e24d90b18f3
pherf-agent-1	IDLE	b81d6e45-0c3f-4f72-9a5e-2d6c13e7a094
pherf-agent-0 IDLE
pherf-agent-1 IDLE
```

Preflight checks include the fleet tier's resource limits during cluster bring-up even though those
services start on demand. When no cluster is running, `start` brings up the cluster with the fleet
tier enabled and leaves it running until `px-cluster down`. The agent status lines show each agent's
ID, state, and incarnation, and the `curl` request confirms the host can reach the controller REST
API.

On the
[large host](../../../dev/harness/docs/howto/harness-tools-and-bundles.md#running-on-the-large-host),
start the tier with `--config dev/harness/docker/env/host-48g.env` instead (preflight admits an
estimated 38656 MiB with 5249 MiB to spare); every remaining step in this guide is the same on both
tiers. The validation class allows at most two agents. To run more agents, use the measurement class
with `-e PX_PHERF_AGENT_COUNT=N` during bring-up, or run `px-pherf scale COUNT` against a running
tier.

## Write documents that split cleanly

Each fleet step embeds its supporting Pherf documents inside the test plan, and each participating
agent writes those files into the `slice/` subdirectory of its working directory after substituting
the slot tokens. Quoting `'EOF'` keeps the shell from expanding the token expressions prematurely:

```sh
cat >"$HOWTO/fleet_scenario.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<datamodel name="howto_fleet">
  <datamapping>
    <column>
      <type>BIGINT</type>
      <userDefined>true</userDefined>
      <dataSequence>SEQUENTIAL</dataSequence>
      <minValue>0</minValue>
      <maxValue>1000000000000</maxValue>
      <name>K1</name>
    </column>
    <column>
      <type>VARCHAR</type>
      <userDefined>true</userDefined>
      <dataSequence>RANDOM</dataSequence>
      <length>12</length>
      <prefix>n</prefix>
      <name>NAME</name>
    </column>
  </datamapping>
  <scenarios>
    <scenario tableName="PX_HOWTO.FLEET" rowCount="1000" name="howto_fleet">
      <coGeneration seed="8070" offset="${pherf.slot.offset}" blockSize="50"/>
      <querySet concurrency="1" warmupExecutions="100" profile="fleet_profile.xml">
        <query id="lookup" expectedAggregateRowCount="1"
               statement="SELECT COUNT(*) FROM PX_HOWTO.FLEET WHERE K1 = [K1]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
cat >"$HOWTO/fleet_profile.xml" <<'EOF'
<workloadProfile>
  <openLoop arrival="POISSON" seed="${pherf.slot.seed}" lagPolicy="LATE">
    <stage durationMs="10000" rate="20"/>
  </openLoop>
</workloadProfile>
EOF
cat >"$HOWTO/fleet_schema.sql" <<'EOF'
CREATE TABLE IF NOT EXISTS PX_HOWTO.FLEET (K1 BIGINT NOT NULL PRIMARY KEY, NAME VARCHAR)
EOF
```

- Leaving slot tokens out of primary key `K1` while setting a fixed `seed="8070"` makes every
  generated key a function of its global row index, so a later read step with a different agent
  count or weight distribution can target the exact same `[0, N)` keyspace.
- Pairing `offset="${pherf.slot.offset}"` with a step-level `rows` target gives slot `i` its own
  contiguous row range `[o_i, o_i + n_i)`.
- Setting `seed="${pherf.slot.seed}"` on `<openLoop>` gives each slot an independent, reproducible
  arrival stream. A fixed literal seed would give every slot the same arrival instants and cause the
  agents to send synchronized request bursts.
- Setting `warmupExecutions="100"` runs 100 unmeasured `warmup` lookups per worker thread before the
  start synchronization gate, keeping cold client state out of the measured window (where an initial
  startup backlog would otherwise dominate response p99 latency).
- Setting `expectedAggregateRowCount="1"` causes any lookup for a missing key to fail without
  recording a latency sample, so a misconfigured keyspace split cannot pass as a fast run.
- Other partitioning rules not exercised here: never combine `writeParams` with a partitioned work
  split; when `clusterLimit` is set, the read phase must keep the same agent count and weight vector
  used during data load; and rule-based scenarios can partition their keyspace only through
  `${pherf.slot.prefix}`.

For more background on workload design, see
[co-generation](../../../phoenix-pherf/docs/howto/04-co-generation.md),
[open-loop profiles](../../../phoenix-pherf/docs/howto/03-open-loop-profiles-and-mixes.md), and
[Keyspace](../../README.md#keyspace).

## Build the load and run plans

```sh
jq -n --rawfile sc "$HOWTO/fleet_scenario.xml" --rawfile pr "$HOWTO/fleet_profile.xml" \
  --rawfile sq "$HOWTO/fleet_schema.sql" '
  {seed: 8070, runClass: "validation", properties: {"pherf.verdict.noisyHost": "true"},
   steps: [{agents: 2, weights: [1, 2], scenario: "fleet_scenario.xml",
            documents: {"fleet_scenario.xml": $sc, "fleet_profile.xml": $pr,
                        "fleet_schema.sql": $sq},
            args: ["-schemaFile", "slice/fleet_schema.sql", "-l"], rows: 6000}]}' \
  >"$HOWTO/plan-load.json"
jq '.steps[0].args = ["-disableSchemaApply", "-q"]
  | .steps[0] += {rate: 240, durationMs: 30000, threads: 3}' \
  "$HOWTO/plan-load.json" >"$HOWTO/plan-run.json"
```

The data-load plan runs `-l` and applies `slice/fleet_schema.sql`. The query plan keeps the same
seed, agent count, weights, row count, and embedded documents, replaces the arguments with
`-disableSchemaApply -q`, and sets `rate: 240`, `durationMs: 30000`, and `threads: 3` (setting
`runClass: "validation"` with `pherf.verdict.noisyHost=true` marks all duration verdicts as
ADVISORY).

| Step field | Each slot gets | Here (weights 1, 2) |
|---|---|---|
| `rows` (fleet total) | share via `-rowCountOverride` and offset token | 2000 at 0, 4000 at 2000 |
| `rate` (fleet total) | its proportional share via `-targetRate` | 80 and 160 per second |
| `threads` (fleet total) | its proportional share via `-threadCount` | 1 and 2 |
| `durationMs` | the full unsplit duration via `-runDurationMs` | 30000 each |

The slot shares always sum to the fleet total ([Work split](../../README.md#work-split)). Any split
that yields a share of 0 is rejected at validation time (so allocate at least 1 thread per agent).
The query step keeps the `rows` field because resolving the slot offset token requires the total row
count.

## Load, then run

```sh
T_LOAD="$(create "$HOWTO/plan-load.json")"
R_LOAD="$(submit "$T_LOAD")"
pf_wait "$T_LOAD" "$R_LOAD"
curl -fsS "$PF/tests/$T_LOAD/runs/$R_LOAD/status" | jq -c '.steps[0].slots[] |
  {slot: .identity.slot, offset: .identity.offset, rows: .share.rows, counters}'
curl -fsS -d '' "$PF/tests/$T_LOAD/end" | jq -c '{id, state}'
```

```text
RUNNING ASSIGNED ASSIGNED
RUNNING LAUNCHED LAUNCHED
COMPLETE DONE DONE
{"slot":0,"offset":0,"rows":2000,"counters":{"load:howto_fleet:PX_HOWTO.FLEET|steady":40}}
{"slot":1,"offset":2000,"rows":4000,"counters":{"load:howto_fleet:PX_HOWTO.FLEET|steady":80}}
{"id":"t-20261129T104802417Z-1","state":"ENDED"}
```

Each `load` sample represents one committed block of 50 rows (40 x 50 and 80 x 50 rows across the
two slots). Because a `-l` data-load step does not use a start synchronization gate, the slots move
directly from `LAUNCHED` to `DONE` (the brief `READY` state finishes faster than the 0.5 s polling
interval), and `end` closes the test.

```sh
T_RUN="$(create "$HOWTO/plan-run.json")"
R1="$(submit "$T_RUN")"
pf_wait "$T_RUN" "$R1"
curl -fsS "$PF/tests/$T_RUN/runs/$R1/status" >"$HOWTO/status-r1.json"
jq -c '.steps[0] | {skewMs}, (.slots[] | {slot: .identity.slot, seed: .identity.seed,
  offset: .identity.offset, share})' "$HOWTO/status-r1.json"
```

```text
RUNNING ASSIGNED ASSIGNED
RUNNING LAUNCHED LAUNCHED
RUNNING ARMED LAUNCHED
RUNNING RUNNING RUNNING
COMPLETE DONE DONE
{"skewMs":11}
{"slot":0,"seed":7126372246263655726,"offset":0,"share":{"durationMs":30000,"threads":1,"rate":80,"rows":2000}}
{"slot":1,"seed":2268977538148885555,"offset":2000,"share":{"durationMs":30000,"threads":2,"rate":160,"rows":4000}}
```

During a query step, participating agents validate their slices, run their warmup queries, and wait
in the `ARMED` state until the controller releases them together (`skewMs` is 11 ms across the 30 s
measurement window; see [Start synchronization](../../README.md#start-synchronization)). Because
slot seeds depend only on the plan seed 8070 and the logical slot index, submitting another run
under the same test produces a replicate with the same seeds and scheduled operation counts. Each
test allows only one active run at a time, and the combined report is available only after the run
finishes (earlier requests return HTTP 409).

## Where the results land

When a run reaches a terminal state, the controller writes its artifact bundle to disk (writing
`manifest.json` last as the commit marker) and serves the directory over REST in the standard Pherf
bundle layout so `pherf -analyze` can read it directly ([Run bundle](../../README.md#run-bundle)).

```sh
B="$PF/tests/$T_RUN/runs/$R1/bundle"
curl -fsS "$B" >"$HOWTO/files.json"
jq -r '.files[] | "\(.bytes)\t\(.path)"' "$HOWTO/files.json"
jq -r '.files[].path' "$HOWTO/files.json" | while read -r p; do
  mkdir -p "$(dirname "$HOWTO/bundle/$p")"
  curl -fsS -o "$HOWTO/bundle/$p" "$B/$p"
done
jq -c .run "$HOWTO/bundle/manifest.json"
```

```text
6121	drivers/pherf/results_HDR/LATENCY_run.hlog
4637	drivers/pherf/results_HDR/LATENCY_run.json
1163	drivers/pherf/results_HDR/VERDICT_run.tsv
17024	drivers/pherf/results_HDR/slots/0-0.hlog
22771	drivers/pherf/results_HDR/slots/0-1.hlog
301	manifest.json
1774	status.json
{"id":"20261129T104831122Z-2","class":"validation","result":"SKIP","state":"COMPLETE","seed":8070,"started_ms":1795905511122,"ended_ms":1795905548412}
```

`LATENCY_run.json` holds the [Fleet report](../../README.md#fleet-report) (the same document
returned by `GET .../report`), formatted as a Pherf version 1 report with one merged histogram per
operation and phase alongside the `fleet` metadata and `schedules` summaries
([Pherf latency outputs](../../../phoenix-pherf/LATENCY.md)). The `slots/<step>-<slot>.hlog` files
keep the raw interval histogram logs from each slot. In the manifest, the overall `result` is
`SKIP`, reflecting the most severe verdict row: `read_skew` reports `SKIP` whenever no server JMX
source is configured, and `SKIP` takes precedence over `PASS`. When run through the harness, this
same controller bundle is saved under `drivers/pherf-distributed/controller/` inside the harness run
bundle.

## Check that the run is valid

A fleet run is valid only when every participating agent completes its full assigned share and the
merged histograms account for every recorded sample. Here we read `VERDICT_run.tsv` directly (when
running through `px-run`, inspect it with `px-bundle verdicts`).

```sh
V="$HOWTO/bundle/drivers/pherf/results_HDR"
cut -f 1-3 "$V/VERDICT_run.tsv"
grep -E 'attainment|saturation|fleet' "$V/VERDICT_run.tsv" | cut -f 5
jq -c '.schedules[] | {slot, scheduled, completed, aborted, stopReason}' "$V/LATENCY_run.json"
jq -r '.histograms[] | "\(.operation)|\(.phase) count \(.count) p50Us \(.p50Us) p99Us \(.p99Us)"' \
  "$V/LATENCY_run.json"
```

```text
pherf.health.attainment	PASS	duration
pherf.health.saturation	PASS	duration
pherf.health.client_pool	PASS	count
pherf.health.tail_latency	PASS	duration
pherf.health.read_skew	SKIP	share
pherf.fleet.start_skew	PASS	duration
pherf.fleet.telemetry	PASS	count
pherf.fleet.agents	PASS	count
lowest attainment 100.0% (step 0 slot 0 (agent pherf-agent-0) scenario howto_fleet query set 1: 2364 of 2364 completed, taken in 30011 ms of a 30000 ms window); minimum 90%
peak lag 14.208 ms (step 0 slot 1 (agent pherf-agent-1) scenario howto_fleet query set 1), within 1000 ms; queue peak 1 of 2, below its bound; in-flight peak 2 of 2; late 0, dropped 0
highest start skew at most 11 ms (step 0), within the 50 ms bound
the held counts of 2 completed slots equal the counts that their agents reported; the merged histograms hold the sums of the held counts
run COMPLETE with 2 slots done
{"slot":0,"scheduled":2364,"completed":2364,"aborted":0,"stopReason":"duration"}
{"slot":1,"scheduled":4813,"completed":4813,"aborted":0,"stopReason":"duration"}
query:howto_fleet:lookup|steady count 7177 p50Us 1759 p99Us 5167
query:howto_fleet:lookup|warmup count 300 p50Us 2775 p99Us 48223
response:howto_fleet:lookup|steady count 7177 p50Us 2197 p99Us 8223
```

1. The overall run state is `COMPLETE` and `pherf.fleet.agents` is `PASS` (meaning every slot
   reached `DONE`); a run that ends any other way is not a valid replicate, even if its latency
   numbers look good.
2. `pherf.fleet.telemetry` is `PASS`, confirming that no interval frame was dropped or duplicated in
   transit and that each merged histogram count equals the exact sum of the slot counts (here
   2364 + 4813 = 7177).
3. Attainment is graded on the lowest-performing slot (slot 0 at 100.0%), with `completed` matching
   `scheduled` and `aborted` at 0 (with Poisson arrivals, `scheduled` stays close to the nominal
   rate x duration products of 2400 and 4800).
4. The saturation summary reports `dropped 0`; any non-zero `dropped` count means the response
   histogram is missing its slowest operations.
5. `pherf.fleet.start_skew` is `PASS` (within the 50 ms bound) and is a small fraction of the
   measurement window.
6. Always read fleet latency percentiles from the merged histograms rather than averaging per-slot
   percentiles (a percentile is an order statistic, not a mean), and base latency claims on
   `response` (which includes client-side queueing delay) rather than `query`; see
   [coordinated omission][omission].
7. Confirm that the host itself did not become the bottleneck, since the agents share the container
   engine's CPUs with the target cluster; see [client-bound or cluster-bound][bound].

Operation counts, workload shares, and slot identities are authoritative on any host topology, and
count-based verdict rows do not downgrade with the run class. Latency numbers from this validation
run are ADVISORY and show the shape of the fleet report rather than actual Phoenix performance (see
[the authority rule](../../../dev/harness/docs/howto/measurement-protocol.md#the-authority-rule)).
The [Fleet verdict](../../README.md#fleet-verdict) reference lists the rules for every verdict row.

## When a fleet run fails

No run that loses work is reported as `COMPLETE`. Any cancelled or failed run still writes a
readable artifact bundle unless the controller itself stopped mid-run, and participating agents
return to `IDLE` automatically.

```sh
R2="$(submit "$T_RUN")"
curl -fsS -d '' "$PF/tests/$T_RUN/runs/$R2/cancel" | jq -c '{state, reason}'
curl -fsS "$PF/tests/$T_RUN/runs/$R2/bundle/manifest.json" | jq -c '.run | {state, result, reason}'
```

```text
{"state":"CANCELLED","reason":"cancelled"}
{"state":"CANCELLED","result":"FAIL","reason":"cancelled"}
```

Cancelling a run stops each agent's child Pherf process (sending SIGTERM followed by SIGKILL after a
5 s grace period), so the agents return to `IDLE` within about 5 s. The controller writes the run
bundle with `pherf.fleet.agents` set to `FAIL` so downstream tools reject the incomplete run.
Calling `POST .../tests/T/end` cancels any active run (recording `cancelled: the test ended`) before
closing the test.

| What you see | What happened | What to do |
|---|---|---|
| `ABORTED` with a validation or slice error | the plan failed before launch; no traffic | fix the plan or documents and submit again |
| `FAILED`, `agent ID missed its heartbeat deadline` | the agent process died (10 s keepalive) | `px-pherf start` restarts it; it rejoins with a new incarnation; submit again |
| `FAILED`, `agent ID left the fleet` or `agent ID restarted` | the agent stopped or restarted during the run | `px-pherf start`; submit again |
| `FAILED`, `the controller stopped during the run`; report 404 | the controller died mid-run; the run is never resumed | `px-pherf start`; earlier runs keep their reports; submit again |
| 409 `step 0 needs 2 agents but 0 are free` | agents still leaving the last run | wait until `GET /v1/agents` shows them IDLE |
| 409 `...; faulted: pherf-agent-1` | the agent broke the protocol and is excluded | `POST /v1/agents/pherf-agent-1/reset`, or replace the agent |
| 409 `test T has an active run R` | one run per test at a time | wait for it, or cancel it |

Only the `faulted:` 409 conflict requires operator action; no other failure faults an agent. Because
the module enforces no run time limit of its own, clients that need a deadline must cancel the run.
For details, see [Cancel, faults and reset](../../README.md#cancel-faults-and-reset) and
[Persistence and restart](../../README.md#persistence-and-restart); for a failed bring-up, see
[Diagnose a failed run][diagnose].

## Finish

```sh
curl -fsS -d '' "$PF/tests/$T_RUN/end" | jq -c '{id, state}'
px-cluster down
```

The `end` endpoint is idempotent, `px-cluster down` stops both the target cluster and the fleet
tier, and `$HOWTO` along with the downloaded run bundle remain on disk for offline inspection. See
[the A/B guide](../../../dev/harness/docs/howto/ab-test-a-change.md) for multi-replicate workflows
and A/B comparisons, and
[the throughput limit guide](../../../dev/harness/docs/howto/find-the-throughput-limit.md) to find
the client throughput limit with a distributed fleet.

[omission]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#coordinated-omission
[bound]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#client-bound-or-cluster-bound
[diagnose]: ../../../dev/harness/docs/howto/harness-tools-and-bundles.md#diagnose-a-failed-run
