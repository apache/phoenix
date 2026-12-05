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

# Distributed Pherf

Distributed Pherf coordinates a fleet of Pherf agents to drive concurrent load against a single
target cluster. A central controller distributes workload assignments across the agent fleet, and
each agent streams its recorded interval histograms back to the controller for aggregation. The
communication layer is built on the standard JDK HTTP server and `java.net` using JSON
request and response bodies, avoiding any external RPC framework or servlet web container.

## HOWTOs

[docs/howto/README.md](docs/howto/README.md) indexes two tool-background guides for this module:
[How to run a standalone Pherf fleet and drive it over
REST](docs/howto/01-standalone-fleet-and-rest-api.md) and
[How to run a plan on a fleet](docs/howto/02-first-fleet-run.md). Operational tasks that require a
distributed fleet (such as
[finding the throughput limit](../dev/harness/docs/howto/find-the-throughput-limit.md) when a
single Pherf client becomes the bottleneck) begin at the
[harness HOWTO hub](../dev/harness/docs/howto/README.md). The harness entry point for this tier
(`px-pherf`), its `pherf-distributed` driver, and its fleet test suites are covered in
[The fleet tier](../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier).

## Processes

| Process | Main class | Role |
|---|---|---|
| Controller | `org.apache.phoenix.pherf.distributed.controller.ControllerMain` | Maintains the active agent table, test definitions, and runs. Serves the REST API and listens for inbound agent connections without opening outbound connections to agents. |
| Agent | `org.apache.phoenix.pherf.distributed.agent.AgentMain` | Establishes two outbound connections to the controller to receive and execute assigned workloads without binding any network listener of its own. |

An agent process remains resident across consecutive test runs and terminates only when it receives
a SIGTERM signal or a `shutdown` command from the controller.

Both processes report their termination cause through a shared set of exit status codes:

| Status | Cause |
|---|---|
| 0 | The process completed a requested stop triggered by SIGTERM or the `shutdown` command. |
| 1 | The process terminated due to an unexpected internal error. |
| 2 | The process halted due to a bad configuration or because the controller rejected the agent. |

Upon receiving SIGTERM, an agent cancels any active workload, transmits a `goodbye` message, and
terminates within 5 seconds. When the controller receives SIGTERM, it shuts down its network
listeners without finalizing active state, so a SIGTERM signal and an unexpected crash have the
same effect on any in-flight run (see Persistence and restart).

## Environment

This environment contract applies to the container image and to the harness tier across both Docker
Compose and Kubernetes deployments. The controller and agent JVM processes read their process-level
variables directly, whereas `pherf-distributed.sh` reads the script-level variables.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `PHERF_RUN_DIR` | controller | required | Specifies the controller data directory used to store run bundles, `tests/`, `controller.lock`, and `controller.pid`. The controller creates this directory automatically if it does not exist; on Kubernetes deployments, it corresponds to the PersistentVolumeClaim mount point. |
| `PHERF_REST_PORT` | controller | 8780 | Configures the TCP port for the REST listener. Setting `0` selects an available ephemeral port, which the controller reports in the `REST API listening on port N` log entry. |
| `PHERF_AGENT_PORT` | controller | 8790 | Configures the TCP port for the agent channel listener. Setting `0` selects an available ephemeral port, which the controller reports in the `agent channel listening on port N` log entry. |
| `PHERF_BIND_ADDRESS` | controller | all interfaces | Defines the network bind address for both listeners, specified as an IP literal or a host name that is resolved once during startup. |
| `PHERF_CONTROLLER` | agent | required | Defines the base URL of the controller's agent channel listener, such as `http://host:8790`. |
| `PHERF_ZOOKEEPER` | agent | required | Defines the ZooKeeper quorum string of the target cluster, which is passed to Pherf via `-z`. When the harness tier targets an external cluster (`PX_PHERF_TARGET=external`), the harness populates this variable from `PX_PHERF_ZOOKEEPER`. |
| `PHERF_AGENT_ID` | agent | `HOSTNAME`, then the host name | Sets the operational identifier for the agent matching `[A-Za-z0-9._-]{1,63}`. On Kubernetes deployments, this value corresponds to the pod name. |
| `PHERF_CLASSPATH` | script | `<bin>/../lib/*` | Configures the JVM class path containing the module jar, phoenix-pherf, the Phoenix client with its transitive dependencies, and an slf4j logging binding. |
| `PHERF_JAVA_OPTS` | script | empty | Provides additional JVM command-line options. Because the string is tokenized on whitespace without quote or glob evaluation, individual options cannot contain spaces. These options are appended after `-Djava.io.tmpdir=${TMPDIR:-/tmp}` and can therefore override the temporary directory property. Because an agent forwards these same options to its Pherf child JVMs, memory sizing for both the container image and the harness tier must accommodate the resident agent JVM alongside one concurrent child JVM. |
| `TMPDIR` | script | `/tmp` | Defines the directory passed to the JVM as `java.io.tmpdir`, determining where the agent creates its working directory and writes its pid file. |
| `JAVA_HOME` | script | `java` on `PATH` | Identifies the JDK or JRE installation directory used to launch the JVM process. |

Any invalid configuration value causes the process to terminate with exit status 2; termination is
immediate except when contending for a held run-directory lock, which aborts only after the bounded
wait described below. For the controller, fatal configuration errors include an unset
`PHERF_RUN_DIR`, a run directory that cannot be created, a port outside the range 0 to 65535, an
unresolvable bind address, or a run directory that continues to be locked by another controller
instance. If a starting controller discovers that `controller.lock` is held, it logs a single
informational message and retries lock acquisition every 500 ms for up to 150 s, accommodating
Kubernetes pod replacements where a new pod starts while the pod it replaces is still shutting
down. This timeout encompasses the default 120 s harness stop grace period (`PX_TIMEOUT_STOP`) plus
30 s for forced termination and kernel lock release. If the lock remains held for the full 150 s,
the process exits with status 2 and logs `another controller uses PHERF_RUN_DIR <dir>`. For an
agent, fatal configuration errors consist of an unset `PHERF_CONTROLLER`, an unset
`PHERF_ZOOKEEPER`, or a missing `pherf.properties` resource on the class path (normally supplied by
the phoenix-pherf jar).

The logging context key `pherf.agent` holds the operational id of the agent. A log4j2 pattern
shows it with `%X{pherf.agent}`.

## Identities

The architecture separates agent identity into two distinct concepts so that cluster membership is
decoupled from deterministic workload generation.

- The **operational identity** is the id and a new incarnation for each process start. Logs, traces
  and the controller agent table use it. It never changes generated data. A new incarnation of a
  known id replaces the old record, and the old process gets `rejected` and stops with status 2.
- The **data-plane identity** belongs to the slot of an assignment, not to the agent. The
  controller derives it from the run seed, the slot number and the row shares of the step, so the
  same plan gives the same identities:
  - seed: `IndexHash.mix64(runSeed + (slot + 1) * IndexHash.GAMMA)`
  - offset: the sum of the row shares of the lower slots, or 0 when the step gives no `rows`
  - prefix: `p000` to `p999`

During preparation, the agent substitutes the following placeholder tokens across every workload
document and property value in its assignment:

| Token | Value |
|---|---|
| `${pherf.slot.seed}` | The deterministic random seed derived for the slot. |
| `${pherf.slot.offset}` | The starting row offset computed for the slot. |
| `${pherf.slot.prefix}` | The key prefix assigned to the slot. |

Encountering any unrecognized `${pherf.slot.*}` token causes preparation to fail with an error,
while all other text passes through unchanged. For example:

```xml
<coGeneration seed="${pherf.slot.seed}" offset="${pherf.slot.offset}"/>
<openLoop seed="${pherf.slot.seed}" ... />
<prefix>${pherf.slot.prefix}</prefix>
```

Because rule-based data generators maintain their own internal seed, key partitioning across slots
on that code path relies only on the substituted prefix and row offset.

## Plans

An operator gives a run as a JSON plan. The controller reads it with `RunSpec.parse`, which is
strict: an unknown key, a repeated key, a number that is not an integer and a value of the wrong
type are errors, and each error names its JSON path, for example
`steps[1].weights: 3 weights for 2 agents`. The steps run in order.

```json
{"seed": 8070, "runClass": "measurement",
 "properties": {"pherf.verdict.noisyHost": "false"},
 "steps": [{
   "agents": 3, "weights": [1, 2, 1],
   "scenario": "relational_scenario.xml",
   "documents": {"relational_scenario.xml": "<datamodel...>",
                 "relational_smoke_profile.xml": "<workloadProfile...>"},
   "args": ["-q", "-disableSchemaApply"],
   "rate": 300, "durationMs": 60000, "threads": 12, "rows": 30000,
   "properties": {"pherf.default.threadpool": "16"}}]}
```

| Field | Required | Meaning |
|---|---|---|
| `seed` | yes | Any 64-bit integer. It derives the data-plane identities. |
| `runClass` | yes | `validation` or `measurement`. In a validation run, any duration-class `FAIL` in the fleet verdict is downgraded to `ADVISORY`. |
| `properties` | no | Run-level Pherf properties, which override step-level properties. Run-level `pherf.verdict.*` keys (see `VERDICT.md`) also configure the fleet verdict; step-level properties do not. |
| `steps` | yes | At least one step. |
| `steps[].agents` | yes | 1 to 1000. |
| `steps[].weights` | no | One integer of at least 1 for each agent. Absent means all 1. |
| `steps[].scenario` | yes | The name of the scenario document. |
| `steps[].documents` | yes | File name to text. It holds the scenario, its profiles and its `.sql` files. A name matches `[A-Za-z0-9._-]{1,128}` and does not start with `.`. |
| `steps[].args` | no | Pherf options, given to Pherf as written. |
| `steps[].rate` | no | The fleet peak rate in operations per second, at least 1. |
| `steps[].durationMs` | no | The run duration of each agent, at least 1. |
| `steps[].threads` | no | The fleet concurrency, at least 1. |
| `steps[].rows` | no | The fleet row count, at least 1. |
| `steps[].properties` | no | Step Pherf properties. |

A step pairs its scenario with a workload profile through the `profile` attribute of the query
set, and Pherf finds the profile among the documents. The rate schedule is the `<openLoop>` curve
of the profile, scaled to `rate` and `durationMs`, so a plan has no second schedule format.

The submit check refuses a plan before any agent gets work:

- an option that the agent sets, in any spelling (`-x`, `--x`, `-x=v`): `scenarioFile`, `label`,
  `z` and `zookeeper`, `runDurationMs`, `threadCount`, `targetRate`, `rowCountOverride` and
  `validate`;
- a mode that skips the validation or uses the query server: `analyze`, `compare`, `listFiles`,
  `h` and `help`, `t` and `thin`, `s` and `server`;
- a property that the agent sets: `pherf.default.results.dir` and `pherf.default.hdr.intervalMs`;
- `${pherf.slot.offset}` in a step with no `rows`;
- a slot with a share of 0 of `rate`, `threads` or `rows`, and a row share over 2147483647;
- an `assign` of slot 0 of a step that does not fit 1 KiB below the 16 MiB body limit. In step 0
  it holds the later slices that slot 0 validates (see Agent workload);
- a run-level `pherf.verdict.*` value that Pherf refuses, for example
  `properties: pherf.verdict.noisyHost=maybe is not true or false`.

A step with more agents than are free fails the submit, or for a later step, the run.

Each agent gets the Pherf properties in this order, lowest first: the `pherf.properties` of its
class path, the step properties, the run-level properties, and the agent keys.

## Work split

One rule splits each total of a step: the largest remainder method in exact integer arithmetic.
The shares sum to the total, each share is the floor or the ceiling of `total * w / W`, and a tie
goes to the lower slot.

| Quantity | Slot i gets | Pherf option |
|---|---|---|
| `rate` R | r_i, with sum R | `-targetRate r_i` |
| `threads` T | t_i, with sum T | `-threadCount t_i` |
| `rows` N | n_i, with sum N | `-rowCountOverride n_i` |
| keyspace | rows `[o_i, o_i + n_i)`, with o_i the sum of the lower n_j | `${pherf.slot.offset}` |
| `durationMs` D | D, not split | `-runDurationMs D` |

A quantity that the step does not give is not split: each agent runs the value of its documents.

- Open loop: `-targetRate` makes a flat stage exactly r_i, so each agent gets r_i * D / 1000
  arrivals, and the fleet R * D / 1000, when D * r_i is a multiple of 1000 (D in whole seconds is
  enough). On other curves each agent is less than 1 arrival from its exact part. The count of
  one operation kind is exact only when the total weight of the mix divides the arrivals.
- Closed loop and `-mt`: `numberOfExecutions` and `numOperations` are not split, because Pherf
  has no option for them. Each agent runs the document value.

## Keyspace

The offsets are contiguous, so a later step with another agent count or other weights covers the
same `[0, N)`. With a co-generation `clusterLimit`, the leading key comes from the local row index
of the slot, so a step that reads the rows of another step needs the same agent count and weights.

- Co-generation: put `${pherf.slot.offset}` in `<coGeneration offset>` and give the step `rows`.
  Keep the co-generation seed fixed and keep slot tokens out of the key columns, so that a key
  depends only on its global row index.
- Rule-based generators: divide the keys with `${pherf.slot.prefix}`.
- Poisson arrivals: Configuring `${pherf.slot.seed}` on the workload profile provides each agent
  with an independent arrival stream. Using a literal seed assigns identical arrival times to every
  slot, causing the fleet to emit phase-locked bursts rather than a single combined Poisson stream
  at the aggregate rate; identical `scheduled` counts across the slot schedules in the fleet report
  are the diagnostic sign of this misconfiguration.
- `writeParams` can write past the row share of a slot. Do not use it with a split.
- Place any `-l` data load in a dedicated step so that the subsequent measured `-q` query step
  starts simultaneously across every agent (see Start synchronization).

## Agent workload

An agent runs Pherf in a child JVM, never in its own JVM: one `-validate` child in each prepare
and one run child at each launch, so Pherf static state never carries over between runs, a Pherf
error cannot stop the agent, a cancel can stop the work, and the workload cannot starve the
heartbeat.

Each agent has one work directory, made at start in the temporary directory. Each prepare empties
it and writes:

| Path | Content |
|---|---|
| `slice/` | The documents, with the slot tokens replaced. It is on the class path of the child. |
| `overlay/pherf.properties` | The properties of the assignment and the agent keys. It is first on the class path of the child. |
| `RESULTS/`, `RESULTS_HDR/` | The Pherf results. The agent sets `pherf.default.results.dir` here. |
| `later/<step>-<slot>/` | In step 0: a later slice that the prepare validates, with its own `slice/`, `overlay/` and `RESULTS/`. |

The files stay until the next prepare. A child runs
`java <the agent JVM options, no jdwp> -cp overlay:slice:<agent class path>
org.apache.phoenix.pherf.distributed.agent.PherfChild <args> -scenarioFile slice/<scenario>
-label validate|run -z $PHERF_ZOOKEEPER [share options] [-validate]`
in the work directory, with the environment of the agent. The exit status is the status of Pherf.
A child stops at once when its stdin ends, so it never outlives its agent. Its output goes to the
agent log, with the exception of the two start gate marker lines (see Start synchronization).

- **Prepare** runs Pherf's own offline validation on the slice with the same options as the run.
  The share options change the scenario before the rules, as in the run, so the rules check the
  share of the slot. Exit 0 makes the agent READY. Exit 65 gives one error for each finding of
  `RESULTS/VALIDATION_validate.json`. Another exit gives the last 5 output lines.
- In step 0, slot s also validates slot k of each later step when k mod n = s, n being the agent
  count of step 0, one child at a time after its own slice. An error of a later slice starts with
  `step <step> slot <slot>: `. The prepare reports the errors of all its slices, so a bad slice of
  any step aborts the run before the first `start`. Each later step validates its own slices again
  in its prepare.
- **Launch** immediately spawns the run child process. The child connects to the cluster, applies
  the schema, performs its warmup phase, and then pauses at its start gate, at which point the
  agent reports `ARMED`. Every 1000 ms from launch onward, the agent reads newly completed lines
  from `RESULTS_HDR/LATENCY_run_intervals.hlog` and transmits each line as a telemetry frame for
  every operation and phase, allowing warmup frames to stream before the start gate opens. The
  interval time bounds are parsed directly from the decimal text of each line so that they remain
  exact to the millisecond. Once the child process exits, a final read drains any remaining lines.
  An exit status of 0 then completes the slot with its final report: the recording window and
  per-key counts from `RESULTS_HDR/LATENCY_run.json`, its `schedules` entries verbatim, and the
  lines of `RESULTS_HDR/VERDICT_run.tsv` (none if the file is absent). Exiting with status 0
  without a valid JSON report fails the slot with `pherf wrote no valid LATENCY_run.json: ...`.
  Any other exit status or a malformed line also fails the slot.
- **Start** writes `startAtMs` to the standard input stream of the armed child process, which opens
  its start gate at that timestamp.
- **Cancel** sends SIGTERM to a live child process, including one holding at its start gate, and
  escalates to SIGKILL after 5 seconds. Each stage reports its termination only after its child
  process has exited.

## Run states

| State | Meaning |
|---|---|
| `RUNNING` | The run has a step that is not complete. |
| `COMPLETE` | Every step is complete and the run bundle has been written. If the bundle cannot be written, the run becomes `FAILED` with the reason `cannot write the run bundle: ...`. |
| `ABORTED` | The run failed before any step received `launch`, so it sent no database traffic. |
| `FAILED` | Execution failed after at least one step received `launch`, or the run was still in flight when the controller stopped. |
| `CANCELLED` | An operator explicitly cancelled the run or ended its enclosing test. Because this state alone does not indicate whether database traffic was generated, the individual slot states, dispatch timestamps, and retained telemetry frames record how far execution progressed. |

| Slot state | Meaning |
|---|---|
| `ASSIGNED` | The agent has the slot and prepares it. |
| `READY` | The prepare passed. The slot waits for the other slots of the step. |
| `LAUNCHED` | The step received `launch` and the run child process is warming up. |
| `ARMED` | The run child process is holding at its start gate. |
| `RUNNING` | The slot has received its scheduled start time. |
| `DONE` | The controller holds every frame of the slot and its final report. |
| `FAILED` | The slot failed. Its error is `agent <id>: <error>`. |
| `CANCELLED` | Another slot failed the run or an operator cancelled it, causing this slot to receive a `cancel` or `release` command. |

One failing slot fails the run: a prepare error (for example a validation finding), a start
failure, an eviction, a `goodbye`, a new incarnation, a misconfigured recorder, or a mismatched
telemetry count. The run reason is the first slot error.
The other agents of the step get `cancel` (while they prepare, wait or run) or `release` (when
done), and all go idle. Their slots that are not `DONE` become `CANCELLED`. A cancelled slot that
subsequently reports its own failure transitions to `FAILED` and records its error so that the live
run view surfaces every failure. Because a committed run bundle is immutable, its on-disk
`status.json` preserves the snapshot captured at commit time. Failed slots are never retried and
subsequent steps are skipped. All participating agents return to idle, except that any agent
observed by the controller to have failed a launched slot due to an agent-side fault is marked
`FAULTED` and excluded from future slot assignments until reset (see Cancel, faults and reset).

## Agent channel

The controller's agent listener exposes two HTTP endpoints, each accepting `POST` requests with a
JSON payload.

| Path | Stream |
|---|---|
| `/v1/channel/control` | Carries registration requests, long-polled heartbeats, and commands. |
| `/v1/channel/telemetry` | Carries interval latency histograms and their acknowledgments. |

The server responds with HTTP status 200 containing the reply payload on success, 400 with a
`rejected` message when the body is not a valid request, 405 for any other HTTP method, 413 when a
request body exceeds 16 MiB, and 404 for any unrecognized path. Each agent request uses a 5 second
connect and read timeout. On the client side, an agent retries failed requests after a 1 second
backoff for every failure except HTTP 400, HTTP 404, or a reply that it cannot decode, any of which
causes the agent to terminate with status 2.

Every protocol message carries a common envelope consisting of `v` (currently 1), `type`, and
`trace`. Messages originating from an agent additionally carry `agent` (the operational id) and
`incarnation`. The trace identifier is formatted as `<agent>/<control|telemetry>/<n>`, and the
controller echoes the matching trace both in the JSON reply body and in the `X-Pherf-Trace`
response header.

### Control stream

Control communication follows a state reconciliation model in which each request reports the full
state of the agent and each reply carries a single command. Because the controller computes the
command from its desired state and the state reported by the agent, repeating the same request has
no additional effect. When no command is pending, the controller holds the poll for at most 1
second and then replies with `wait`, emitting the same command at most once per hold. Because only
one control request from a given agent is in flight at a time, a newer heartbeat that still
requires the previous command indicates that the earlier reply was lost, causing the controller to
retransmit that command immediately one time. The sole exception is `cancel`, because the agent
continues to report its active phase until its workload stops. Each reply also carries `rxMs`, the
controller wall-clock time when the request arrived, and `txMs`, the time when the reply was sent.

| Request | Fields | Meaning |
|---|---|---|
| `register` | | Requests admission of the agent into the active fleet. |
| `heartbeat` | `seq, status{phase, runId, step, finalSeq, error, startedMs, report}, clock{sentMs, rxMs, txMs, receivedMs}` | Issues a long-polled status report where `phase` is `IDLE`, `PREPARING`, `READY`, `LAUNCHED`, `ARMED`, `RUNNING`, `DONE`, or `FAILED`, `startedMs` records the agent clock time when the start gate opened (or 0 otherwise), `report` is present only with `DONE` as `{startMs, endMs, counts{tag: n}, schedules[], verdict[]}` carrying the final report of the slot (see Agent workload), and `clock` reports the timestamps of the last completed control exchange (omitted before the first completed exchange). |
| `goodbye` | | Notifies the controller that the agent is leaving the fleet immediately. |

| Reply | Fields | Meaning |
|---|---|---|
| `registered` | | The agent is in the fleet |
| `wait` | | The hold ended with no command |
| `assign` | `assignment{runId, step, identity{slot, seed, offset, prefix}, scenario, documents, args, share{durationMs, threads, rate, rows}, properties, validations}` | Prepare this slot. An absent share field means no override. `validations` holds the later slices that the prepare validates, each an `assignment` with no `validations`; it is absent when empty |
| `launch` | `runId, step` | Immediately launches the run child process for the prepared slot. |
| `start` | `runId, step, startAtMs` | Opens the armed slot start gate at this agent clock time. |
| `cancel` | `runId` | Stop the work of this run |
| `release` | `runId` | Forget this finished or failed run and go idle |
| `shutdown` | | Stop with status 0 |
| `reregister` | | The controller does not know the agent; register again |
| `rejected` | `reason` | The controller refuses the agent; stop with status 2 |

The `seq` field numbers each control request sequentially within an agent incarnation, starting
from 1. If the controller receives a heartbeat whose `seq` is not greater than the last sequence
number it applied for that incarnation, it immediately replies with `wait` so that a late duplicate
copy produces no side effects.

The controller evicts an agent when it gets no request from it for more than 10 seconds of
monotonic time. The slot of an evicted agent fails, and so does its run (see Run states). An agent
that gets no reply on either stream for more than 10 seconds cancels its work, so an evicted agent
does not keep its Pherf child running against the database.

To guarantee lossless telemetry delivery before completion, an agent reports the `DONE` phase only
after its final telemetry frame has been acknowledged, and the controller marks a slot complete
only after it holds every frame up to `finalSeq`. Reporting `DONE` without a `report` fails the
slot.

### Start synchronization

Step execution begins in two phases because the initialization time required for a run child
process to become ready (spanning JVM startup, JDBC driver initialization, ZooKeeper and metadata
discovery, the validation gate, schema application, and warmup) has no fixed upper bound.

1. Once every slot in the step reaches `READY`, the controller issues a `launch` command to each
   participating agent. The run child process executes its warmup phase and pauses at the Pherf
   start gate, after which the agent reports `ARMED`.
2. Once no slot in the step remains in `LAUNCHED` and at least one slot is `ARMED`, the controller
   computes the target start epoch on its own clock as now + 2000 ms + the largest round-trip
   delay among the armed agents. Each armed agent receives a `start` command carrying this epoch
   adjusted by the agent's estimated clock offset, ensuring that every agent targets the same
   physical instant on its local clock. The 2000 ms lead time accommodates delivery jitter as well
   as a single reset request followed by its 1 second retry backoff.
3. The child process waits until its local wall clock reaches `startAtMs`, opens the start gate to
   begin steady-state workload dispatch, and reports the actual opening timestamp in `startedMs`.

The controller estimates each agent's clock offset from its control exchanges using an NTP-style
calculation with the controller serving as the reference clock. For a single control exchange, let
t1 and t4 denote the agent timestamps when the request was sent and the reply was received, and
let t2 and t3 denote the controller timestamps (`rxMs` and `txMs`). The clock offset (defined as
agent minus controller) is ((t1 - t2) + (t4 - t3)) / 2, and the round-trip network delay is
(t4 - t1) - (t3 - t2), which excludes the controller's long-poll hold duration. A sample is valid
whenever the computed delay is non-negative and t3 is not earlier than t2. The controller retains
the last 8 valid samples for each agent and selects the sample with the smallest delay, breaking
ties in favor of the most recent sample. The estimation error of the offset is bounded by at most
half of that minimum delay plus 1 ms. Both controller and agent use wall clocks, and the child
process shares the wall clock of its agent host.

The run view exposes the step epoch along with each slot's agent clock offset and delay at the
epoch, its scheduled `startAtMs`, and its normalized dispatch time (`startedMs` minus the offset).
The error bound on a dispatch time equals half the round-trip delay plus 2 ms to account for
millisecond clock resolution. Because the estimated offset cancels out when computing the spread of
dispatch times, offset error affects only the error bounds. Once every slot that received `start`
reports a dispatch time, the controller computes and logs the step skew as an upper bound on the
true start skew: the latest dispatch time minus the earliest dispatch time, plus the two largest
error bounds. Any slot whose error bound exceeds 25 ms (a delay of 48 ms or more) logs a warning
that the 50 ms bound is not proven for it. A step containing a slot with no clock sample records no
skew.

- If a `start` command arrives after its epoch or a thread wakes late, the start gate opens
  immediately. The slot dispatches late and the computed skew reflects the delay, without aborting
  or retrying. A `start` reply lost to the 5 second read timeout arrives about 4 seconds after its
  epoch.
- An open-loop workload gates its schedule after all workers complete warmup, whereas a closed-loop
  workload gates each runner thread after its own warmup so that the first thread of each agent is
  synchronized.
- Data loads (`-l`) and `-mt` workloads use no start gate; their slots transition directly from
  `LAUNCHED` to `DONE` with no `start` command, and the step records no skew.
- The synchronization bound assumes that no wall clock steps during startup. Two slots with
  round-trip delays of 48 ms or more each cannot prove the 50 ms bound.

### Telemetry stream

| Message | Fields |
|---|---|
| `intervals` | `runId, step, frames[{seq, operation, phase, startMs, endMs, total, recorder{lowestUs, highestUs, significantDigits}, histogram}]` |
| `ack` | `runId, step, heldSeq` |

- `seq` numbers frames sequentially starting at 1 for each run and step. Each request batch carries
  at most 256 frames starting from the lowest unacknowledged sequence number, with at most one
  batch in flight at a time.
- `total` records the agent's cumulative sample count for the key (operation and phase) through
  this frame.
- `recorder` captures the actual precision and range parameters of the underlying histogram; Pherf
  recorders use 1 us, 600,000,000 us, and 3 significant digits.
- `histogram` carries the recorded latency distribution in the compressed base64 representation of
  an HdrHistogram log line.
- `heldSeq` reports the highest contiguous sequence number that the controller currently holds with
  no missing frames below it, and the agent retransmits every frame whose sequence number is above
  `heldSeq`. When a batch pertains to an unrecognized run, an unbound slot, or a superseded agent
  incarnation, the controller sets `heldSeq` to the highest sequence number in the batch without
  retaining any of its frames so that the agent discards them.
- The controller accepts a frame only when its sequence number equals `heldSeq + 1`, skipping any
  sequence number it already holds and stopping at the first gap. Each newly accepted frame is
  decoded once, and its sample count is added to both the slot total and the per-key counter
  exposed by `SlotView.getCounters`. If a frame cannot be decoded, the slot fails, the
  acknowledgment accepts no further frames, and the agent receives a `cancel` command while
  remaining in the active fleet.
- Any frame whose `recorder` parameters differ from 1 us, 600,000,000 us, and 3 significant digits,
  or whose encoded histogram uses different parameters than its `recorder` header, is never
  retained, because merging histograms reproduces a single recorder only when all inputs share one
  configuration. The controller removes the agent from the fleet and fails both its slot and the
  run with a message identifying each mismatched parameter, for example
  `agent a2 is misconfigured: frame 4 has highestUs 3600000000, not 600000000`. The reply is
  `rejected`, causing the agent to terminate with status 2.
- If a frame's `total` does not equal the controller's held counter for that key plus the frame's
  own sample count, frames were lost or duplicated: the slot fails with
  `lost or duplicated telemetry: ...`, the acknowledgment accepts no further frames, and the agent
  remains in the fleet.
- If the listener cannot decode a telemetry batch payload at all, it responds with HTTP 400
  `rejected`, causing the agent to terminate with status 2.
- If telemetry requests fail continuously for more than 10 seconds measured from the first failure
  following an acknowledgment while unacknowledged frames remain pending, the agent terminates its
  run child process and reports `FAILED` with the error
  `telemetry stream failed for more than 10000 ms`, so an agent buffers unacknowledged frames for
  at most approximately 15 seconds.
- Receiving an acknowledgment whose `heldSeq` is below the previously acknowledged sequence number
  indicates that the controller lost frames that the agent has already discarded; the agent fails
  its active work in the same manner.

### Keepalives

The long-polled control request serves as a bidirectional keepalive for the control stream: the
agent receives a reply within 1 second, immediately issues the next poll, and obtains a fresh clock
sample from every completed exchange. The telemetry stream transmits approximately one batch per
second while frames are pending and remains silent when the agent is idle, as an idle telemetry
stream holds no state. Because the 5 second socket read timeout is longer than the 1 second poll
hold duration and shorter than the 10 second liveness deadline, a single lost reply is retried
after 6 seconds and recovers before either side evicts or cancels the other.

| Side | Rule |
|---|---|
| Controller | Evicts any agent with no request on either stream for more than 10 seconds. |
| Agent | Cancels active work after no reply arrives on either stream for more than 10 seconds. |
| Agent | Fails active work if telemetry fails for more than 10 seconds with frames pending. |
| Agent | Fails active work if an acknowledgment is below the previously acknowledged sequence. |

### Guarantees

- Across transient disconnects, duplicate transmissions, or late copies of a request, the
  controller accepts each frame sequence of a slot exactly once, ensuring that the per-key counter
  for the slot equals the exact count recorded by the agent. The fleet verdict compares the
  counters of each completed slot against its final report. Any fault that causes frame loss fails
  the run, guaranteeing that a run with missing frames never reaches `COMPLETE`.
- Restarting an agent during an active run is not supported: the run child process terminates
  alongside its parent agent. When the new incarnation registers, it replaces the previous agent
  record, marks the assigned slot as failed, and transitions the run to `FAILED`. Any stale frames
  from the old incarnation are acknowledged without being retained, ensuring that no samples are
  counted twice.
- Restarting the controller terminates any runs in flight: each transitions to `FAILED` with reason
  `the controller stopped during the run`, and its directory has no `manifest.json`. Connected
  agents receive `reregister`, cancel their active workloads, and discard their buffered frames,
  while the restarted controller acknowledges any stale frames without retaining them, so no
  samples are counted twice and no interrupted run is ever reported as complete. Previously
  completed runs and their committed bundles remain intact (see Persistence and restart).
- Memory usage for an active run does not grow with run duration: the controller retains one
  histogram of roughly 172 KB per key, per-slot counters, and one buffered raw interval log per
  slot. Once the run bundle is written, the controller releases the histograms and final reports.
  Decoding and merging execute under the controller monitor at roughly 100 us per frame, allowing
  the controller to support about 1000 agents with 12 keys each.

## Run bundle

Submitting a run creates `$PHERF_RUN_DIR/<runId>/` and rejects the submission if directory creation
fails. Each accepted telemetry frame is streamed immediately to its slot's raw interval log. When
the run reaches any terminal state (`COMPLETE`, `FAILED`, `ABORTED`, or `CANCELLED`), the
controller writes the remaining bundle artifacts in the same transition step, writing `status.json`
followed by `manifest.json` last. A run transitions to `COMPLETE` only once its full bundle is in
place, and any run directory lacking a `manifest.json` indicates an interrupted run. The directory
layout matches the Pherf offline analysis run-bundle format (see `ANALYSIS.md`), allowing
`-analyze` to read the bundle directly.

| Path | Content |
|---|---|
| `status.json` | Stores the committed final run view, containing the exact JSON payload returned by `GET .../status` at commit time. Once the manifest is written, this file is never modified: if a cancelled slot subsequently reports its own failure, that late error appears only in live `GET .../status` responses and in the controller log until the next controller restart, when the run view is reconstructed from this file. |
| `manifest.json` | `bundle_format_version` 1; `run{id, class, result, state, reason, seed, started_ms, ended_ms}`, where `result` is the highest severity across the fleet verdict rows; `quiet_host{tags}`, containing `["noisy-host"]` when run-level `pherf.verdict.noisyHost` is true, or `[]` otherwise. |
| `drivers/pherf/results_HDR/LATENCY_run.json` | The fleet report. |
| `drivers/pherf/results_HDR/LATENCY_run.hlog` | The merged run log using the header format from `LATENCY.md`, base time `startMs`, and one merged histogram per key spanning `[startMs, endMs]`. |
| `drivers/pherf/results_HDR/VERDICT_run.tsv` | The fleet verdict. |
| `drivers/pherf/results_HDR/slots/<step>-<slot>.hlog` | The raw interval log for a slot using the `LATENCY.md` header, the comment `#[pherf-distributed run R step S slot I agent A, agent clock]`, base time set to the start of the first frame, and one line per held frame. Omitted for any slot with no frames. |

### Fleet report

The fleet report follows version 1 of the JSON report format defined in `LATENCY.md` so that
existing Pherf report readers can consume it unchanged: label `run`, the pinned recorder
parameters, `hlog` pointing to `LATENCY_run.hlog`, and no `intervals` field (per-interval series
are preserved in the raw slot logs). Each key (operation and phase) has a single histogram produced
by merging every held frame across all slots and steps, ordered by operation and then by phase.
Because all inputs share the pinned recorder configuration, the merged histogram is equivalent to a
single recorder that captured all samples directly, yielding the exact same count, p50, p99, p99.9,
and max. Always read fleet-wide percentiles from this merged histogram: averaging per-slot
percentiles, whether weighted by sample count or unweighted, does not produce a true fleet
percentile because a percentile is an order statistic (a rank). The raw per-slot logs are retained
for comparing individual agents against one another.

All timestamps in the fleet report are normalized to the controller clock by subtracting each
slot's clock offset from the agent timestamp. A slot without a start gate uses the agent's clock
offset observed at `DONE`. `startMs` and `endMs` span the recording windows of all slots, taken
from each slot's final report when present or from its first and last held frames otherwise; if no
frames were held, both equal the run end time. `schedules` collects the schedule entries from every
slot in step and slot order, with `startMs`, `endMs`, and `lastTakeMs` converted to the controller
clock and annotated with `step`, `slot`, and `agent`.

The report includes an additional `fleet` object, which standard `LATENCY.md` readers ignore:

| Field | Meaning |
|---|---|
| `runId`, `seed`, `runClass`, `contaminated`, `state`, `reason` | Run-level metadata and terminal status. |
| `steps[]` | `step, state, startAtMs, skewMs, startMs, endMs, slots[]`: step target epoch, skew upper bound, recording window, and per-slot details. |
| `steps[].slots[]` | `slot, agent, incarnation, seed, offset, prefix, share, state, error, offsetMs, delayMs, startAtMs` (agent clock), `dispatchMs`, `startLagMs` (slot dispatch time minus the earliest dispatch time in the step, measuring per-agent skew), `frames` (highest held sequence), `samples`, `counts{tag: n}`, and `intervals` (relative path to the raw slot log). |

### Fleet verdict

`VERDICT_run.tsv` uses the row format defined in `VERDICT.md` with source `pherf` and emits 8 rows
in the following order:

| Check | Class | Rule |
|---|---|---|
| `pherf.health.attainment` | duration | Runs the standard Pherf check across the schedules of all slots, so the worst schedule governs the result. |
| `pherf.health.saturation` | duration | Runs the standard Pherf check across the schedules of all slots. |
| `pherf.health.client_pool` | count | Selects the agent row with the highest severity (breaking ties by lowest step and slot), prefixed with `step S slot I (agent A): `, because pool evidence exists only on each agent host. Evaluates to `SKIP` when no slot reported a verdict. |
| `pherf.health.tail_latency` | duration | Runs the standard Pherf check over the merged fleet histograms. |
| `pherf.health.read_skew` | share | Same aggregation rule as `client_pool`. |
| `pherf.fleet.start_skew` | duration | `FAIL` if any step's skew upper bound exceeds 50 ms. Otherwise `SKIP` if any gated step lacks a skew bound (a slot had no clock sample or no dispatch) or if no step uses a start gate. |
| `pherf.fleet.telemetry` | count | `FAIL` when a frame total mismatch fails a slot (indicating lost or duplicated telemetry), when the accumulated counter for a key on a `DONE` slot differs from the count in its final report, or when the sample count of a merged histogram differs from the sum of the counters for that key across all slots (whether `DONE` or not). `SKIP` when no slot reaches `DONE`. |
| `pherf.fleet.agents` | count | `PASS` when the run is `COMPLETE` and every slot is `DONE`; otherwise `FAIL` with the run state, reason, and each failed slot. |

Verdict thresholds are configured through run-level `pherf.verdict.*` properties. Any `FAIL` of
evidence class `duration` is downgraded to `ADVISORY`, prefixed with `validation run: ` in a
validation run or with the noisy-host prefix from `VERDICT.md` in a contaminated run. Rows of class
`count` or `share` are never downgraded.

The harness command `px-bundle validate` validates a harness run directory rather than a standalone
controller bundle, because the controller has no backend, cluster facts, or steady window. Within
the harness, the `pherf-distributed` driver copies the committed controller bundle into its driver
directory and appends these 8 rows to the harness run's verdict stream.

### Version rule

The controller and all agents in a fleet must be deployed from the same build. Message parsers
ignore unrecognized JSON fields so that additive changes remain backward-compatible, whereas any
incompatible change that an existing parser cannot read must increment the protocol version `v` and
advance the HTTP path prefix to `/v2/`. Any request carrying a different `v` value is rejected with
HTTP status 400 and a `rejected` response.

## REST API

The REST listener (`PHERF_REST_PORT`, defaulting to 8780) services external clients such as the
`pherf-distributed` harness driver. It shares a single request executor, agent registry, and run
execution engine with the agent channel listener (port 8790), ensuring that both interfaces observe
a consistent view of system state. Each listener serves only its designated routes: requesting a
REST path on port 8790 returns the standard JDK HTTP server 404 response, whereas requesting an
agent channel path on port 8780 returns a JSON 404 error response.

### Resources

- An **agent** represents a registered agent process indexed by its operational identifier. The
  controller does not persist the agent registry to disk; following a controller restart, live
  agents automatically re-register within approximately 6 seconds.
- A **test** holds a validated execution plan (see Plans). Each **run** under a test represents a
  distinct execution of that plan, such as an individual replicate, with its own unique run
  identifier and output bundle. A test is in either the `OPEN` or `ENDED` state and permits at most
  one `RUNNING` run at a time, preventing concurrent executions of the same plan from writing
  overlapping keys simultaneously.
- Test identifiers follow the format `t-<UTC time>-<n>`, run identifiers follow `<UTC time>-<n>`
  (where the timestamp uses `yyyyMMdd'T'HHmmssSSS'Z'`), and agent identifiers match
  `[A-Za-z0-9._-]{1,63}`. Sequence numbers are monotonic and never repeat within a given run
  directory. Any URL path segment that fails to match its resource identifier pattern receives an
  HTTP 404 response.

### Endpoints

Request and response payloads use UTF-8 JSON with `Content-Type: application/json; charset=utf-8`
and a maximum body size of 16 MiB. URL query strings are ignored. Resource creation endpoints return
HTTP 201 with the assigned identifiers in the response body and omit the `Location` header.
Endpoints that take no input parameters accept either an empty body or `{}` and return HTTP 400 for
any other payload.

| Call | Success | Errors |
|---|---|---|
| `GET /v1/agents` | 200 with `{"agents": [AgentView...]}` sorted in ascending id order. | |
| `POST /v1/tests`, body: the plan | Returns 201 with the newly created TestView. | Returns 400 with the plan validation error message identifying the offending JSON path; 413 when the payload exceeds the size limit; or 500 when `plan.json` or `test.json` cannot be persisted to disk. |
| `POST /v1/tests/{id}/runs` | Returns 201 with the RunView of the newly created run in the `RUNNING` state with its slots in `ASSIGNED`. | Returns 404 when the test does not exist; 409 when the test has already ended, already has an active `RUNNING` run, or lacks sufficient idle agents (`step 0 needs N agents but M are free`, with `; faulted: <ids>` appended whenever any agents are faulted); or 500 when the run directory cannot be created or `test.json` cannot be updated to record the run (in which case the controller transitions the run to `CANCELLED` and omits it from the test's run list). |
| `GET /v1/tests/{id}/runs/{runId}/status` | Returns 200 with the current RunView. | Returns 404 when the run is unknown or does not belong to the specified test. |
| `GET /v1/tests/{id}/runs/{runId}/report` | Returns 200 with the exact bytes of `drivers/pherf/results_HDR/LATENCY_run.json`, the immutable fleet report. | Returns 409 while the run remains `RUNNING`; or 404 when the run terminated without committing a bundle. |
| `POST /v1/tests/{id}/runs/{runId}/cancel` | Returns 200 with the RunView in the `CANCELLED` state (operating idempotently and returning 200 if already cancelled). | Returns 404 when the run does not exist; or 409 when the run has already reached a different terminal state. |
| `POST /v1/agents/{agentId}/reset` | Returns 200 with the updated AgentView (operating as a no-op when the agent is not currently faulted). | Returns 404 when the agent is unknown; or 409 when the agent currently holds an active slot or is in the process of leaving. |
| `POST /v1/tests/{id}/end` | Returns 200 with the TestView in the `ENDED` state (operating idempotently and returning 200 if already ended). | Returns 404 when the test is unknown. |
| `GET /v1/tests/{id}/runs/{runId}/bundle` | Returns 200 with `{"files": [{"path", "bytes"}...]}` listing every regular file in the run directory in sorted order, excluding any `.tmp` files. | Returns 409 while the run remains `RUNNING`; or 404 when the run has no committed bundle. |
| `GET /v1/tests/{id}/runs/{runId}/bundle/{path}` | Returns 200 with the raw bytes of the requested file, serving `.json` as `application/json`, `.tsv` as `text/tab-separated-values`, `.hlog` as `text/plain`, and any other extension as `application/octet-stream`. | Returns the same run-state errors as the bundle listing endpoint, or 404 when the requested path is not present among the listed bundle files. |

Both the fleet report and the run bundle become available only after `manifest.json` has been
written as the terminal commit point of the run. Rather than streaming a single archive, the bundle
API exposes a JSON file manifest paired with individual file download requests because the standard
JDK lacks a built-in tar archive writer and this design allows clients to retrieve artifacts using
only a basic HTTP client and JSON parser.

- **TestView**: Contains `id`, `state` (`OPEN` or `ENDED`), `createdMs`, `endedMs` (included only
  when `ENDED`), and `runs` (the list of run identifiers in submission order).
- **RunView**: Includes `runId`, `state`, `reason`, `step`, and `steps[{index, state, startAtMs,
  skewMs, slots[{identity, agent, state, error, share, heldSeq, finalSeq, samples, counters,
  offsetMs, delayMs, startAtMs, dispatchMs}]}]`. Fields that have no value are omitted from the
  serialized JSON object.
- **AgentView**: Contains `id`, `incarnation`, `state` (`IDLE`, `ASSIGNED`, `READY`, `LAUNCHED`,
  `ARMED`, `RUNNING`, `DONE`, `LEAVING`, or `FAULTED`), `phase`, `runId`, `step`, `registeredMs`,
  `lastSeenMs`, `offsetMs`, `delayMs`, and `fault`.

A standard client workflow proceeds through five API calls:

1. `POST /v1/tests` registers the execution plan and returns the assigned test identifier.
2. `POST .../runs` initiates a single replicate run and returns its run identifier.
3. `GET .../status` is polled repeatedly until the reported run state leaves `RUNNING`.
4. `GET .../report` and `GET .../bundle`, followed by requests for each listed file, retrieve the
   run artifacts.
5. `POST .../end` closes the test once its final replicate has finished.

### Errors

Every non-2xx response returned by the REST listener carries a JSON payload formatted as
`{"error": "<code>", "message": "<text>"}`. The error codes form the programmatic contract, whereas
the message strings provide human-readable diagnostics.

| Status | Code |
|---|---|
| 400 | `bad_request` |
| 404 | `not_found` |
| 405 | `method_not_allowed`, accompanied by an `Allow` response header |
| 409 | `conflict` |
| 413 | `too_large` |
| 500 | `internal` |

Every state-mutating request logs a single INFO entry recording the HTTP method, request path,
response status code, and resource identifier. Read-only `GET` requests emit no access log entries
so that frequent status polling does not flood the controller log.

### REST version rule

Additive JSON fields may be introduced in any build, and clients must ignore unrecognized fields.
Any breaking change that an existing client cannot parse advances the REST endpoint prefix to
`/v2/`. This versioning policy operates independently of the agent channel protocol version `v`.

## Cancel, faults and reset

- **Cancel**: Cancelling an active `RUNNING` run transitions its state to `CANCELLED`, setting
  the termination reason to `cancelled`, or to `cancelled: the test ended` when an `end` request
  triggers the cancellation. Any slot not already in `DONE` or `FAILED` transitions to `CANCELLED`,
  and the controller commits the run bundle so that the fleet report of the cancelled run remains
  available for inspection. Within the committed bundle, the manifest records a state of `CANCELLED`
  and the `pherf.fleet.agents` verdict row evaluates to `FAIL`. Participating agents receive
  `cancel` or `release` commands and return to the idle state, while any active Pherf child process
  receives SIGTERM followed by SIGKILL after 5 seconds. Run cancellation never marks an agent as
  faulted. Because an agent becomes free only after its Pherf child process has terminated,
  submitting a new run during that brief teardown window can return HTTP 409 with
  `step 0 needs N agents but M are free`; callers should wait until `GET /v1/agents` reports the
  agents in the `IDLE` state.
- **Faulted agent**: When a slot fails after receiving `launch` and the controller determines that
  the agent process itself violated the protocol or internal invariants (by sending a corrupt
  histogram frame, exhibiting lost or duplicated telemetry sequence counts, reporting `DONE` without
  a final report, or reporting idle while assigned to an active slot), the controller transitions
  that agent to `FAULTED` and records the diagnostic reason in `fault`. The agent receives `release`
  and its process returns to idle, but the controller excludes it from future slot assignments until
  it is explicitly reset. By contrast, an execution error reported by the agent itself (such as a
  non-zero Pherf child exit or a prolonged telemetry stream failure) fails the current run without
  faulting the agent: external database or network disruptions (such as those induced during
  fault-injection testing) commonly trigger such errors, and subsequent replicates require the full
  agent fleet to remain available. Similarly, any failure occurring prior to the launch (such as an
  offline validation finding or slice preparation error) reflects a plan issue and does not fault
  the agent. Finally, a heartbeat timeout eviction, a `goodbye` message, a new incarnation, or a
  misconfigured histogram recorder removes the agent entry entirely, allowing a healthy process to
  rejoin under a fresh registration record. The recorded failure reason is then `agent <id> missed
  its heartbeat deadline`, `agent <id> left the fleet`, `agent <id> restarted` or `agent <id> is
  misconfigured: ...`.
- **Reset**: Resetting a faulted agent clears its fault state, returning the agent to the available
  pool so that subsequent runs can be scheduled. A reset operation only updates controller state and
  does not terminate runaway processes on the agent host; an agent whose child workload fails to
  stop must have its OS process restarted. Because agent fault state is held only in memory, a
  controller restart allows all agents to re-register cleanly without faults. An automated
  replicate driver can inspect the `faulted: <ids>` suffix in an HTTP 409 response from
  `POST .../runs` to identify and reset or replace faulted agents before retrying.

A run imposes no time limit of its own; Pherf itself determines when its child process terminates,
even when the target database stops. On a slow cluster, an open-loop workload configured with
`lagPolicy="LATE"` executes every arrival scheduled within its window, continuing after the window
closes until the accumulated backlog drains, so no fixed timeout after `durationMs` is
appropriate, because a fixed cutoff either fails a healthy run on a saturated fleet or waits too
long to be useful. Configuring `lagPolicy="DROP"` with `maxLagMs` bounds that backlog. On a stopped
cluster, the first failed operation halts the open loop, releasing no further arrivals and aborting
all queued arrivals. The run then finishes once the in-progress operations complete when their
Phoenix client timeouts expire. A fault scenario that must finish promptly configures short client
timeouts in the `phoenixProperties` of its query set. Any client that requires an explicit deadline
cancels the run directly; in particular, the `pherf-distributed` harness driver cancels the run when
its verb time limit expires.

## Persistence and restart

All persistent controller state resides under `PHERF_RUN_DIR`:

| Path | Content |
|---|---|
| `controller.lock` | An empty lock file on which the controller acquires and holds an exclusive file lock throughout its execution. A concurrent controller targeting the same run directory polls for up to 150 s to acquire this lock before exiting with status 2 and logging `another controller uses PHERF_RUN_DIR`. |
| `controller.pid` | Stores the process identifier of the active controller, written by `pherf-distributed.sh`. |
| `tests/<testId>/plan.json` | The raw test plan payload as submitted, written once upon creation. |
| `tests/<testId>/test.json` | Stores the serialized TestView. Written after `plan.json` and before HTTP 201 is returned, this file acts as the creation commit point for the test and is updated after each run submission and when the test ends. |
| `<runId>/` | The run bundle directory (see Run bundle), committed by writing `status.json` followed by `manifest.json` last. |

Every JSON metadata file and the fleet verdict file are updated using the same crash-safe sequence:
the controller writes the content to `<file>.tmp`, forces the file data to disk, atomically renames
the temporary file over the destination path, and forces the parent directory entry to disk. An
unexpected crash therefore leaves either the complete previous version or the complete new version.
Similarly, each per-slot raw interval log and the merged latency log are flushed and synced to disk
when closed, and every newly created directory (`<runId>/`, `tests/<testId>/`, and the nested bundle
subdirectories) is synced into its parent directory. Because all of these durability barriers
complete before `manifest.json` is committed, the presence of a manifest after a process or host
crash guarantees that the entire run bundle is intact, and any test creation request that received
HTTP 201 is guaranteed to have its test directory on disk. Once the manifest is written, no file
within the run bundle is ever modified. The controller intentionally does not persist the active
agent table, agent fault states, clock offset samples, pending long-poll connections, or in-memory
histogram aggregation state for in-flight runs.

During startup, the controller restores the state of the directory:

- A run directory containing `manifest.json` is treated as a completed terminal run, and its
  RunView is loaded directly from `status.json`.
- A run directory without a manifest that contains a `status.json` recording `ABORTED`, `FAILED`, or
  `CANCELLED` retains that terminal state, indicating that the failure was recorded before the
  bundle commit could finish.
- Any other run directory represents a run that was in flight when the previous controller stopped.
  The controller transitions it to `FAILED` with the recorded reason `the controller
  stopped during the run` in `status.json`, and leaves the directory without a manifest.
- A test directory containing `test.json` is restored and its plan is re-parsed. A test directory
  lacking `test.json` is ignored because its creation call never completed. If a restored plan fails
  validation under the current build, the test is forced to `ENDED` so that its historical runs
  remain accessible for inspection.
- Leftover `.tmp` files are ignored. Any unreadable or corrupt metadata file causes the controller
  to skip the affected run or test, emit a WARN log entry naming the file, and continue starting up.
- Monotonic sequence counters for new test and run identifiers resume above the highest sequence
  numbers discovered in the directory.

Runs that are in flight when the controller stops are always marked as failed rather than resumed.
Their partially merged fleet histograms existed only in controller memory, re-registering agents
abort their active workloads and discard unacknowledged telemetry frames, an interrupted open-loop
arrival schedule incurs a timing gap that cannot be repaired by resumption, and a synchronized start
epoch cannot be re-issued mid-step. Such runs are classified as `FAILED` rather than `ABORTED`
because the restarting controller cannot prove that no step had received a `launch` command prior to
the outage. Following restart, agents re-register through the standard control loop and any `OPEN`
test can immediately accept a new run. Graceful termination via SIGTERM follows this exact same
recovery path as an abrupt crash.

## Scripts

The launcher script `src/main/bin/pherf-distributed.sh ROLE VERB` manages a single process instance,
where `ROLE` is `controller` or `agent` and `VERB` is `start`, `stop`, `restart`, or `status`. The
script resolves `../conf` and `../lib` relative to its own installation directory, so a runtime
image requires only the `bin/`, `conf/`, and `lib/` directories. It places `conf/log4j2.properties`
(sourced from `src/main/conf`) at the head of the class path, configuring single-line standard
output logging that includes the operational agent identifier on every event.

| Verb | Effect | Exit status |
|---|---|---|
| `start` | Runs in the foreground by recording its pid in the pid file and replacing the shell process with the JVM, ensuring that logs stream to standard output, signals reach the JVM directly, and the exit code reflects the JVM exit status. | Returns the JVM exit status (see Processes); 1 when a live process for the same role is already running; or 2 when no Java executable is found, or when `lib/` contains no jars and `PHERF_CLASSPATH` is unset. |
| `stop` | Sends TERM and waits up to 15 seconds for the process to terminate before sending KILL, then removes the pid file (including any stale pid file). | Returns 0 when the process stops cleanly or no live process was running; or 1 if KILL was required. |
| `restart` | Runs `stop` followed immediately by `start` within the caller's shell, intended only for host-managed processes. | Returns 1 if the stop step fails; otherwise returns the exit status of `start`. |
| `status` | Prints either `running as pid N` or `not running` to standard output. | Returns 0 when the process is running; or 3 when it is not running. |

Any command-line usage error exits with status 2. Because the controller pid file is stored at
`$PHERF_RUN_DIR/controller.pid`, every controller verb requires `PHERF_RUN_DIR` to be set. The agent
pid file is stored at `${TMPDIR:-/tmp}/pherf-agent-<id>.pid`; the script resolves the operational
agent identifier using the same fallback rules as the agent JVM and exports it to the environment.
The launcher passes `-Djava.io.tmpdir=${TMPDIR:-/tmp}` ahead of `PHERF_JAVA_OPTS`, ensuring that the
agent's temporary working directory (`pherf-agent-<id>-*`, holding its workload slices, property
overlays, and Pherf child output) is also created under `TMPDIR`. In addition, the JVM command line
includes `-Dpherf.role.id=<id>` for an agent or `-Dpherf.role.id=<run dir>` for the controller. A
recorded pid is considered live only if it responds to `kill -0`, is not the current launcher script
process itself, and has an OS command line containing both the expected main class name and the role
identifier. As a result, an OS pid recycled for a different agent instance or unrelated process on
the same host is never misidentified as live. Because all files are confined to the run directory
and `TMPDIR`, the script operates without root privileges.

Inside a container image, the JVM runs as the single child of tini (PID 1), launched via `exec` in
`start`, and streams its output directly to the container log. In containerized deployments, restart
a role by restarting the container or pod (`docker restart` or a Kubernetes pod restart) rather than
invoking the `restart` verb: `stop` terminates the JVM and exits the container before `start` can
run, and launching a replacement process via `docker exec` would attach its output to that
interactive session instead of the container log. The `restart` verb is intended only for processes
running directly on a host.

## Container image

One container image runs both the controller and agent roles, defined by
`dev/harness/docker/pherf/Dockerfile` on top of the harness's pinned JRE 17 base image
`PX_IMAGE_BASE_JRE17`. The harness builds this image alongside the main harness image from the local
source tree and tags it as `PX_PHERF_IMAGE_TAG`:

```sh
dev/harness/bin/px-cluster build -e PX_PHERF=1
```

- `/opt/pherf/bin/pherf-distributed.sh`: Container entrypoint. Its default command is
  `controller start`, while an agent container runs `agent start`.
- `/opt/pherf/conf/`: Holds `log4j2.properties` and is placed first on the class path. A volume
  mount can supply additional configuration files here, such as an `hbase-site.xml`.
- `/opt/pherf/lib/`: Holds the jars that compose the class path of the harness Pherf driver: the
  client-embedded, Pherf, bson, and distributed jars, along with the jars from
  `lib/client-facing-thirdparty` and `lib/jdk11`, plus the commons-codec jar from the HBase release.
- `/opt/pherf/healthcheck.sh`: Runs the role-specific health probe. The `controller` probe issues a
  single `GET /v1/agents` request; the `agent` probe runs `agent status` and then sends a single
  request to the agent channel of `PHERF_CONTROLLER`, treating any HTTP response as healthy. Because
  a healthy agent may not have registered yet, fleet readiness is determined when `GET /v1/agents`
  lists the expected agent count; startup procedures waiting for the fleet must wait for that count
  rather than for agent container health.
- `/var/lib/pherf/run`: The `PHERF_RUN_DIR` directory, owned by the image user.

The container runs as a non-root user configured with the uid and gid of the host user. As PID 1,
tini forwards termination signals to the JVM and reaps orphaned processes reparented to PID 1.
During image construction, the build fails immediately if the JRE cannot load
`com.sun.net.httpserver.HttpServer` from the `jdk.httpserver` module required by both listeners.
The image omits a default health check so that each deployment can declare a role-specific probe
using `healthcheck.sh`.

The Compose file `dev/harness/docker/pherf/compose.yaml` defines the standalone deployment: one
controller (1024 MiB) and three agents (1536 MiB each, for a total fleet footprint of 5.5 GiB),
targeting whichever cluster `PHERF_ZOOKEEPER` specifies. The controller REST port is published only
on the host loopback interface at `127.0.0.1:8780`:

```sh
export PX_PHERF_IMAGE_TAG="$(dev/harness/bin/px-cluster config PX_PHERF_IMAGE_TAG | cut -f 2)"
export PHERF_ZOOKEEPER="$QUORUM"   # the ZooKeeper quorum of the target cluster
docker compose -f dev/harness/docker/pherf/compose.yaml up -d --wait  # --scale agent=N
curl -fsS http://127.0.0.1:8780/v1/agents
docker compose -f dev/harness/docker/pherf/compose.yaml down -v
```

Because the agents execute on the private network of the Compose project, the ZooKeeper quorum and
every host name advertised by the HBase cluster (the master and each RegionServer) must be
resolvable and reachable from that network. When targeting a harness-managed cluster, invoke
`px-pherf start` instead, which deploys the same container image as an integrated tier of the
cluster ([The fleet tier](../dev/harness/docs/howto/harness-tools-and-bundles.md#the-fleet-tier)).
To explore the controller and its REST API without a backing database, set `PHERF_ZOOKEEPER` to
`zk.invalid:2181` and follow the steps in
[How to run a standalone Pherf fleet and drive it over
REST](docs/howto/01-standalone-fleet-and-rest-api.md).

Both deployment modes configure `PHERF_JAVA_OPTS` with `-XX:MaxRAMPercentage=50` for the controller
and `-XX:MaxRAMPercentage=35` for each agent, allowing the resident agent JVM and its Pherf child
JVM to each allocate at most 35% of the agent container memory limit (537 MiB out of 1536 MiB, or
716 MiB out of 2048 MiB). Because Pherf retains approximately 1.5 KB of heap per operation and the
Phoenix client alongside the remaining runtime state consumes roughly half of the child heap, the
total operations executed by a single slot during a run (r_i * D / 1000, see Work split) should be
kept below roughly 200,000 for a 1536 MiB agent and roughly 300,000 for a 2048 MiB agent; larger
workloads should distribute the load across additional agents. By default, the harness tier deploys
a 1024 MiB controller and two agents (supporting 1 to 2 agents in the validation class and 1 to 9
in the measurement class) sized at 1536 MiB each, or 2048 MiB when using
`dev/harness/docker/env/host-48g.env`. When co-located with the default three DataNodes and three
RegionServers on a 24 GiB Docker engine, the default two-agent tier fits only when paired with
`dev/harness/docker/env/override-groups-24g.env` (consuming 18688 MiB of the 19905 MiB memory
budget, while px-k3d accommodates only a single agent); without that override, preflight rejects
the 21248 MiB total with exit code 3, whereas a single-agent configuration
(`-e PX_PHERF_AGENT_COUNT=1`) fits on Docker Compose with 193 MiB to spare.

## Security

This module provides neither authentication nor TLS, because its design specifies plain HTTP on the
standard JDK HTTP server. Any client able to reach port 8780 can initiate database load and read run
bundles, and any process able to reach port 8790 can join the agent fleet and receive workload
plans. Network exposure must therefore be restricted through `PHERF_BIND_ADDRESS` and deployment
topology: Docker Compose binds published ports only to `127.0.0.1`, while Kubernetes deployments
expose the controller through a ClusterIP Service accessed via loopback port-forwarding. For input
hardening, the REST listener caps request bodies at 16 MiB, validates every resource identifier
against its regular expression pattern, and serves bundle downloads only from regular files
(rejecting symbolic links) confined within the target run directory. Both HTTP listeners close any
connection that fails to transmit its complete request (request line, headers, and body) within 60
seconds, enforced via the `sun.net.httpserver.maxReqTime` system property configured by
`ControllerMain`. Because this timer applies only until the request body has been fully read,
long-polled agent control requests are unaffected during their server-side hold window. The HTTP
server places no cap on concurrent connections and spawns a handler thread per request, so an
untrusted client with access to port 8780 could exhaust controller heap memory by submitting many
large request bodies concurrently. Network isolation via the bind address and deployment environment
is the primary access control boundary.
