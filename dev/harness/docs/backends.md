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

# Substrate backends

The substrate contract is the interface between the test harness and the underlying container
runtime. It is declared in `lib/backend/contract.sh` and implemented in `lib/backend/<name>.sh`,
with one implementation file per backend. Because every layer above the contract calls only the 31
`sb_*` functions, drivers, checks, plug-in hooks, health monitors, collectors, and operator
commands run unmodified across all backends, and nothing above the contract needs direct access to
a container runtime.

Adding another backend requires only this document and the shelldoc in `lib/backend/contract.sh`,
which together specify the exit codes, output schemas, deployment directory layout, network model,
service labels, port map, and runtime boundary rules.

Two backends are targeted: Docker Compose, and Kubernetes on the local k3d cluster provisioned by
`bin/px-k3d`. Through a cluster target file, the Kubernetes backend can also target an
operator-provisioned multi-node cluster (verified against test doubles and a local three-node k3d
cluster, with dedicated multi-node hardware validation planned as a follow-up).

* `contract.sh` defines the function names, signatures, output schemas, value vocabularies, and
  exit codes, with the shelldoc on each `sb_*` function serving as the function reference. It
  binds one backend per process, checks that the binding is complete, and manages the two state
  records shared across commands: the scope record and the planned-action record.
* `compose.sh` implements the Docker Compose backend and is the only file in the repository
  permitted to invoke a container runtime directly.
* The Kubernetes backend is not yet implemented. The final section of this document outlines its
  planned object mapping for a later commit.

## Binding a backend

```sh
SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/../lib/backend/contract.sh
. "$SELF/../lib/backend/contract.sh"   # sources lib/common.sh itself
sb_load                                 # binds ${PX_BACKEND:-compose}
```

Sourcing `contract.sh` declares the contract definitions without binding a backend, so commands
that only inspect configuration never touch a backend implementation. Calling `sb_load` binds a
backend:

| Function | Purpose |
|---|---|
| `sb_load [backend]` | Binds a single backend; defaults to `${PX_BACKEND:-compose}`. |
| `sb_bound_backend` | Outputs the bound backend name on stdout, or returns 6 if none is bound. |
| `sb_verify_backend` | Lists missing function names on stdout; returns 0 if complete, 1 if not. |
| `sb_contract_functions` | Emits the 31 contract function names, one per line. |

Given an invalid or unknown backend name, `sb_load` exits with code 2 and prints the implementation
file path it looked for. It exits with code 1 if the backend omits any contract function, listing
the missing names. A second `sb_load` call naming the already-bound backend returns exit code 0 so
commands can call it idempotently, while calling it with a different backend exits with code 1
because each process binds only one backend.

Every contract function is required. Because both backends ship in the same repository, the
contract has no version number: any signature change updates both backends in the same commit. A
backend whose substrate cannot support an operation must still define the function and return exit
code 5 with an explanation on stderr (for example, `sb_logs` with `previous=1` on Compose), which
callers record as a skipped operation.

## Exit codes

Every `sb_*` function shares one exit-code vocabulary. Callers branch on the numeric exit code,
while the underlying cause is recorded in diagnostic messages, cluster-check verdicts, and the
bundle manifest.

| Code | Constant | Name | Meaning |
|---|---|---|---|
| 0 | `SB_EXIT_OK` | ok | The operation completed its intended action successfully. |
| 1 | `SB_EXIT_FAIL` | failure | The operation failed, or the container runtime failed to respond. |
| 2 | `SB_EXIT_USAGE` | usage | The arguments are invalid, or a specified mode is unknown. |
| 3 | `SB_EXIT_ANOMALY` | anomaly | An instance terminated or restarted without being requested. |
| 4 | `SB_EXIT_TIMEOUT` | timeout | A finite wait operation expired before completion. |
| 5 | `SB_EXIT_UNSUPPORTED` | unsupported | The backend cannot perform it on its substrate. |
| 6 | `SB_EXIT_NO_OBJECT` | no such object | The scope, role, index, port, or value is absent. |

When a container runtime fails to respond, functions return code 1; returning code 6 requires an
affirmative response from the runtime confirming that the target object does not exist. Two
functions differ from this rule, as documented in their shelldoc: `sb_exec` reports an unresponsive
runtime as exit code 125, while `sb_sample_resources` reports it as exit code 5.

Exit code 3 is the cluster-anomaly code across every backend. Each backend reports the underlying
evidence (the restart count, termination reason, and out-of-memory status), while `px-run`
evaluates that evidence to decide whether an anomaly occurred. While the workload driver runs,
`px-run` compares the active cluster against its initial snapshot on each poll interval, and any
unplanned restart, exit, instance loss, or out-of-memory kill aborts the run at once with exit 3.
See "Exit codes" in the README for this behavior, and "Exit codes" in `docs/driver-contract.md`
for the corresponding driver exit code.

`sb_exec` is the only contract function that forwards an external exit status, returning the exit
code of the command executed inside the instance. Four exit codes are reserved so callers can tell
substrate execution failures apart from in-container command failures; programs running inside a
role must never exit with these four codes. Because `sb_exec` forwards standard input to the remote
command, any caller invoking it inside a loop that reads rows from standard input must redirect the
call's input from `/dev/null`.

| Code | Constant | Meaning |
|---|---|---|
| 124 | `SB_EXEC_TIMEOUT` | The wait expired, following the coreutils `timeout` convention. |
| 125 | `SB_EXEC_NOSTART` | The substrate was unable to start the requested command. |
| 126 | `SB_EXEC_NOEXEC` | The target binary exists inside the instance but is not executable. |
| 127 | `SB_EXEC_NOTFOUND` | The target binary could not be found inside the instance. |

Calling `sb_exit_name <code>` translates any exit code above into its standard name and reports any
other numeric value as `command status`.

## Schemas

Every contract function that emits structured data outputs tab-separated value (TSV) rows through
`px_tsv_row`, which rejects any field containing a tab or newline. Free-form text is sanitized with
`px_tsv_clean` before output. Missing values appear as empty columns rather than omitted columns so
every row keeps a fixed column count.

The field order below is part of the contract. Callers resolve columns by name rather than
hardcoding numeric indices:

```sh
mem="$(px_tsv_field "$(sb_schema_index sample mem_bytes)" "$row")"
```

Each entry below lists the schema name, its ordered field names, and the contract functions that
produce rows with that schema.

```text
instance    role index instance_id state ready image_ref node
            sb_list, sb_provision, sb_scale
ready       role index ready elapsed_ms
            sb_wait_ready, sb_group_start
stopped     role index stopped
            sb_group_stop
group       group running desired state
            sb_group_status
phase       phase status elapsed_ms
            sb_restart_drain
term        reason exit_code signal finished_at
            sb_termination_reason
oom         oom evidence
            sb_oom_killed
sample      ts_ms role index cpu_pct mem_bytes mem_limit_bytes rx_bytes
            tx_bytes blk_read_bytes blk_write_bytes
            sb_sample_resources
check       check status detail
            sb_preflight
kv          key value
            sb_version_info
endpoint    host port
            sb_endpoint
image       image_ref image_id
            sb_image_ref, sb_image_build, sb_image_present,
            sb_image_base_digest
restart     role index count
            sb_restart_count
```

`sb_schema_fields <schema>` outputs the schema's field names in order,
`sb_schema_index <schema> <field>` returns the 1-based column index for a field, and
`sb_schema_count <schema>` returns the column count. All three helpers return exit code 6 for an
unknown schema or field name.

In these schemas, `instance_id` is an opaque backend-owned identifier, `node` identifies the host
running the instance, and `elapsed_ms` records how long the wait took rather than the instance's
uptime.

## Value vocabularies

Each backend maps its runtime-specific terminology into fixed vocabularies so higher-level checks
see identical states across substrates. `sb_vocabulary <kind>` lists the allowed values for a
vocabulary kind and returns exit code 6 if the kind is unknown. `sb_valid_value <kind> <value>`
returns exit code 0 if the value is valid, 1 if invalid, and 6 if the kind is unknown; backends use
it to validate mode arguments and return exit code 2 on an invalid value.

| Kind | Words |
|---|---|
| `state` | `pending running stopped exited unknown` |
| `ready` | `ready unready stopped` |
| `stopped` | `stopped already_stopped` |
| `group_state` | `up down partial` |
| `phase_status` | `ok fail skip` |
| `check_status` | `ok fail warn` |
| `term_reason` | `running completed error oom killed evicted unknown` |
| `kill_mode` | `hard delete` |
| `term_which` | `current previous` |
| `yes_no` | `yes no` |

`stopped` appears in the `ready` column only during a whole-scope `sb_wait_ready` call, where it
marks an instance in a role group that is intentionally stopped.

## Scope records and planned actions

Two shared state records live in `$(px_state_dir)` under `$PX_OUT`. Because `contract.sh` manages
both files directly, all commands and backends read and update them the same way, and commands in
separate shell sessions see updates written by earlier invocations.

### The scope record and scope resolution

Every cluster name must match `SB_CLUSTER_RE` (`^[a-z0-9][a-z0-9_-]*$`), since the name is embedded
in scope identifiers, container labels, and state file names.

`sb_scope_record [cluster]` prints the filesystem path to a cluster's scope record:
`$(px_state_dir)/scope-<backend>-<cluster>`. The backend segment uses the bound backend, falling
back to `PX_BACKEND` and then `compose`; the cluster segment uses the supplied argument, falling
back to `PX_CLUSTER_ID` and then `default`. The first line of the file holds the active scope
identifier. `px-cluster up` writes the file right after `sb_scope_create` succeeds, and
`px-cluster down` deletes it after `sb_scope_delete` finishes. The function returns exit code 0 on
success, 2 if the cluster name is invalid or the state directory path is rejected, and 1 if the
state directory cannot be created.

`sb_scope_resolve` finds the target scope identifier for a command. All cluster-targeted commands
(`px-cluster`, `px-run`, `px-suite`, `px-tool`, `px-collect`, and `px-pherf`) use this precedence:

1. `PX_SCOPE_ID`, if set, allowing an operator to target a scope that was never recorded locally on
   the host;
2. otherwise, the first line of the scope record for the bound backend and `PX_CLUSTER_ID`;
3. otherwise, exit code 6 with no message so the caller can report the missing cluster.

The function returns exit code 2 if `PX_CLUSTER_ID` is invalid or the state directory is rejected,
and 1 if the state directory cannot be created. Higher-level commands never build scope identifiers
themselves.

`sb_deployment_record [cluster]` outputs the path to a second per-cluster state record,
`$(px_state_dir)/deployment-<backend>-<cluster>`, whose first line stores the deployment directory
provisioned by `px-cluster up`. `px-cluster down` removes this file alongside the scope record.
Host preflight reads this record so that the memory check performed before starting a role group
sums the resource limits of the active deployment, regardless of where it was rendered. Its exit
codes match those of `sb_scope_record`.

### The cluster record

Right after writing the scope record, `px-cluster up` writes a third per-cluster state file:
`$PX_OUT/$PX_STATE_DIR/cluster-<cluster>.env`. Because the filename carries no backend identifier,
later commands learn the active backend directly from this file, and cluster names are unique
across all backends within a given `PX_OUT` directory. The record stores the bring-up configuration
as flattened `NAME='VALUE'` assignments covering all settings from the command line, `--config`
files, and the cluster target file, along with `PX_BACKEND` and `PX_RUN_CLASS`. Every command's
configuration loader reads this file at stage 2b under the `cluster` origin (immediately after the
target file and before `local.env`; see "Configuration precedence" in the README), so the scope
record for the recorded backend resolves without passing `--backend`. If an explicitly supplied
`PX_BACKEND` conflicts with the recorded backend, the loader aborts with exit code 2 and names the
precedence stage that introduced the conflicting value. `px-cluster scale` updates the recorded
replica count, `px-cluster down` deletes the record alongside the scope record, and
`px-cluster down --keep` retains it.

Running `px-cluster up` when the target cluster's scope already exists fails with exit code 2 even
when `PX_FORCE=1` is set. If the scope is absent, the leftover cluster record is treated as stale:
`up` proceeds only when `PX_FORCE=1` is set, and `px-cluster down` removes the stale record. Both
`px-cluster render` and `px-cluster push` write their render-time configuration to `render.env`
inside the deployment directory as `NAME='VALUE'` assignments. When provisioning from a
pre-rendered directory, `px-cluster up DIR` loads `DIR/render.env` after any `--config` files (so
the backend, run class, and target do not need to be repeated, while `-e` and environment overrides
still take precedence) and fails with exit code 2 if the requested target differs from the rendered
target, since the rendered manifests already embed the original target's settings. Those render
settings are saved in the cluster record at a lower precedence than command-line overrides. When no
cluster record exists, `sb_scope_require` exits with code 6 and prints
`no cluster <cluster> is recorded: run px-cluster up, or name another with --cluster`, whereas
`px-cluster down` exits with code 0.

### Planned actions

Intentional lifecycle operations change instance states and restart counts. So health checks do not
flag these changes as unexpected failures, every intentional action is logged before execution in
`$(px_state_dir)/planned-<scope>.tsv`, replacing any filename-unsafe characters in the scope
identifier with `_`. `px-cluster` logs `kill`, `signal`, `restart`, `scale`, and group-switch
operations, and `px-run` logs every scheduled fault disruption. Each entry is a TSV row with fields
`ts_ms action role index detail`.

* `sb_planned_record scope action [role] [index] [detail]` appends a planned-action row and writes
  a log entry. An empty index matches all instances of the role, while an empty role matches no
  instances, so a caller operating on a whole role group writes one row per role. It returns exit
  code 0 on success; 2 if the scope or action is empty or the state directory is rejected; and 1 if
  any field contains a tab or newline, the write fails, or the state directory cannot be created.
  The function returns a status code instead of exiting so the caller can decide how to handle
  errors; `px-cluster` refuses to run a disruptive action whose planned-action row cannot be
  recorded.
* `sb_planned_contains scope role index [since_ms]` returns exit code 0 if at least one row with
  `ts_ms >= since_ms` matches the role and either the exact index or an empty wildcard index, and
  returns 1 if no matching row exists or the file is absent. It returns exit code 2 if the scope or
  role is empty, the start timestamp is not an integer, or the state directory is rejected, and 1
  if the state directory cannot be created. `px-run` passes the epoch millisecond timestamp taken
  just before its pre-run snapshot, so entries from earlier runs or earlier clusters with the same
  scope identifier cannot mask unplanned restarts.

**Manual actions.** Five `px-cluster` subcommands change a live cluster by hand: `kill`, `signal`,
`restart`, `scale`, and `group start|stop`. `kill`, `signal`, `restart`, and `scale` write their
planned-action row via `sb_planned_record` before acting and refuse to proceed if the row cannot be
recorded; `group start|stop` writes one row per role after the backend responds and warns if a row
cannot be recorded. In either case, a concurrent `px-run` treats the change as planned
(`cluster.restart` PASS) rather than as an anomaly. A manual action opens no recovery window: it
gets no recovery gate, no `recover` row, and no `mttr_seconds`, which belong only to
`px-run --disrupt` entries. The log check (see "The cluster checks" in
[bundle-format.md](bundle-format.md#the-cluster-checks)) keeps the log of the instance covered by
the action without counting its lines, while lines logged by peer instances are still counted since
only a disruption recovery window excuses them.

| Command | Planned row | Behaviour |
|---|---|---|
| `px-cluster kill ROLE INDEX [--mode hard\|delete]` | `kill`, `mode MODE` | `sb_kill`. `hard`, the default, stops the process with no graceful shutdown and keeps the instance; `delete` removes the instance object. Any role. |
| `px-cluster signal ROLE INDEX SIGNAL` | `signal`, `signal NAME` | `sb_signal`: `KILL` and `TERM` to the instance, any other signal to its daemon JVM, such as `QUIT` for a thread dump or `STOP` and `CONT` for a pause; exit 1 when a pause or resume does not take effect, 6 when the instance has no JVM. |
| `px-cluster restart ROLE INDEX [--timeout SECONDS]` | `restart`, `drain Ns` | `sb_restart_drain`: drain, stop, start, ready and rebalance phase rows. Only a role with the `regionmover` drain label, the RegionServer; any other role exits 2. An exited instance starts with the drain, stop and rebalance phases skipped. The drain is bounded by `PX_TIMEOUT_DRAIN`, readiness by `--timeout` (default `PX_TIMEOUT_READY`). |
| `px-cluster scale ROLE COUNT [--timeout SECONDS]` | `scale`, `count N`, empty index | Re-renders the deployment with the new count (1 to 9), runs the memory check on the new render first (exit 3), then `sb_scale`. |
| `px-cluster group start\|stop GROUP [--timeout SECONDS]` | `group_start` or `group_stop`, `group NAME`, one row per role, empty index | `sb_group_start` or `sb_group_stop`; a start runs the memory check again first. The planned rows are written after the start or stop, one per role the backend names, and an unrecorded row produces a warning. |

There is no command to restart a killed instance of a role without drain semantics. Running
`px-cluster restart datanode 2` exits with code 2, and `px-run --disrupt` rejects a kill of any
role other than RegionServer with exit code 2 before the run, because only a RegionServer kill has
a recovery path (the drain-aware restart). On Compose, a killed DataNode stays exited and the
cluster runs one DataNode short until `px-cluster down`; on Kubernetes, the kubelet restarts the
killed container of a StatefulSet pod automatically (see "Faults: kill, signal and drain restart").
Restarting a killed RegionServer brings it back up with the drain, stop, and rebalance phases
skipped:

```sh
px-cluster kill regionserver 1
px-cluster restart regionserver 1
```

```text
... INFO  px-cluster: recorded planned kill regionserver/1 in
.../phoenix-harness/state/planned-px-default.tsv
... INFO  px-cluster: recorded planned restart regionserver/1 in
.../phoenix-harness/state/planned-px-default.tsv
phase      status  elapsed_ms
drain      skip    5
stop       skip    11
start      ok      141
ready      ok      16608
rebalance  skip    5
```

## The deployment directory

The rendered deployment directory is the boundary between a manifest generator and the Compose
backend. `sb_provision` takes the path to this directory and saves both the directory path and the
compose file path in the backend scope record so later processes can locate the active deployment.
Because the backend reads only the files defined in this section (with scaling operations also
reading `services.tsv`), a hand-written test deployment provisions the same way as a generated one
when it follows these rules, including the memory limit requirement below. Treated as run output,
the deployment directory is rendered under `$PX_OUT` by the deployment generator, which must follow
the layout below.

The Compose deployment generator is `docker/compose.gen.sh`, called by `px-cluster render`. It
writes only to the deployment directory, and the backend reads no files outside those specified in
this section.

When plug-ins are enabled (`docs/PLUGINS.md`), the generator also runs their render hooks and
aborts the render with exit code 2 if an `image-check` hook fails. It writes plug-in records to
`plugins/<id>/`, merges overlay templates from `conf-overlay` hooks into `conf-overlay/` (which
every service mounts read-only and exposes via `PX_CONF_OVERLAY_DIR` for `docker/image/render.sh`
to merge), and appends options from `PX_<KEY>_JVM_OPTS` and `jvm-opts` hooks to `PX_JVM_OPTS_EXTRA`
on each service of the target role. The backend reads neither directory.

### compose.yaml

The root of the deployment directory must contain `compose.yaml`; no other compose filenames are
recognized, and a missing `compose.yaml` fails with usage exit code 2. On every Compose call, the
backend passes the project name `<PX_PROJECT_PREFIX>-<cluster>` along with the compose file path
and project directory while the file exists, so `compose.yaml` does not need a top-level project
name. Every service must set its restart policy to `no` so failed containers stay exited and
preserve failure evidence; the backend does not restart failed instances automatically and does not
validate the restart policy. Because the container runtime counts only policy-driven restarts,
`sb_restart_count` also tracks each container's latest start timestamp in
`$(px_state_dir)/compose/starts-<scope>.tsv` and increments the count by 1 whenever that timestamp
changes between calls; an external restart outside the harness (such as `docker restart`) leaves
the container state as `running` and changes only its start time. `sb_scope_delete` removes this
state file. Services with a container healthcheck report readiness from that probe; services
without a healthcheck are ready while running; one-shot services are ready once they exit with
status 0.

Every service must declare a memory limit via `mem_limit` or `deploy.resources.limits.memory`,
formatted in YAML block style with one key per line. `px-cluster up` runs the host preflight check
against the deployment directory first and exits with code 1 if any service has a memory limit that
cannot be parsed.

### The network

The harness manages the deployment network. `compose.yaml` declares one network (the project's
default network) with the `bridge` driver and the cluster label, and attaches every service to it.
Compose names this network `<project>_default`, matching the name stored in the scope record so
teardown removes it cleanly. No service uses host networking.

Every service, including the setup and client roles, gets a stable hostname `<role>-<index>` that
matches its service name, such as `regionserver-2` or `client-0`. Because the container engine
resolves these names across the network, instances address one another by hostname: the ZooKeeper
quorum at `zookeeper-0`, `fs.defaultFS` on `namenode-0`, the ResourceManager on `resourcemanager-0`,
the JobHistoryServer on `jobhistory-0`, the master at `hbase-master-0`, and each RegionServer,
DataNode, and NodeManager under its own hostname. The container image receives the instance hostname
in `PX_HOSTNAME` and the bind address `0.0.0.0` in `PX_BIND_HOST`. Every daemon binds its service
ports on all interfaces inside its container through the bind-host and bind-address properties of
HDFS, YARN, MapReduce, and HBase, along with ZooKeeper's `clientPortAddress`, allowing peers on the
network to connect. A self-targeted health probe connects to `127.0.0.1` inside the container,
whereas a probe targeting another instance (such as the setup role's bootstrap probe) uses the
target instance's hostname. All health probes ignore environment proxy settings. Because commands
run via `sb_exec` (such as the region mover or `px-cluster exec`) do not inherit the environment
exported by the container entrypoint, the image defines `HADOOP_CONF_DIR`, `YARN_CONF_DIR`, and
`HBASE_CONF_DIR` pointing to the rendered configuration so executed commands also address each peer
by hostname.

Every port in the port map is published only on the host's loopback address as
`"127.0.0.1:<port>:<port>"`. Keeping the container port identical to the host port makes the
base-plus-step port map the single source of truth for containers, host tools, and clients. No port
is published on any other host interface, keeping cluster services inaccessible from outside the
host. A role's debug port is included in the port map and published only when `PX_JVM_DEBUG=1` is
set at render time.

From the host, operators reach every published port at `127.0.0.1:<port>`, matching the address
returned by `sb_endpoint`: the web interfaces for HDFS, YARN, the JobHistoryServer, and HBase, the
JMX servlets, and any enabled debug port. Running a JDBC or HBase client directly on the host is
not supported because HBase returns the internal hostnames of the master and RegionServers, which
resolve only on the harness network. Run clients inside the `client` or `tooling` container instead,
where the rendered `phoenix-client.properties` file provides the JDBC URL.

### Service labels

All harness label keys start with `PX_LABEL_PREFIX` (default `px.harness`). Every service defines
these entries in its `labels` block so containers inherit them.

| Label | Value | Required | What reads it |
|---|---|---|---|
| `px.harness.cluster` | The cluster id. | yes | Every selection; this label defines the scope. |
| `px.harness.role` | The logical role name. | yes | Every contract function that targets a role. |
| `px.harness.index` | The zero-based instance index. | no | Instance index resolution. |
| `px.harness.group` | The role group name. | no | `sb_group_*` calls and whole-scope waits. |
| `px.harness.start` | `on-demand` | no | `sb_provision`, which leaves matching services stopped. |
| `px.harness.drain` | `regionmover` | no | `sb_restart_drain`, which drains the target role. |

* `cluster`. If provisioning creates no containers carrying the scope's cluster label,
  `sb_provision` fails with exit code 2. Declared volumes and the project network also carry this
  label so teardown and `sb_scope_delete` can find and remove them.
* `role`. If omitted, the backend defaults to the Compose service name, mapping one service to one
  role.
* `index`. If omitted, the instance index is the Compose replica number minus one. Any role scaled
  with `sb_scale` must omit this label because all replicas of a scaled Compose service share the
  same service labels and would otherwise collide. A role whose services carry an explicit index
  label defines a separate Compose service per instance, so its instance count changes only by
  rendering a new deployment.
* `group`. Services sharing a group label start and stop as a unit. A group is intentionally
  stopped when none of its instances are running or restarting and either `sb_group_stop` stopped it
  or it is an on-demand group that no test step has started. A whole-scope readiness wait reports
  members of an intentionally stopped group as `stopped` immediately rather than blocking on them,
  whereas a group whose members crashed unexpectedly is never treated as intentionally stopped.
* `start`. `sb_provision` creates all services and starts every service except those labeled
  `on-demand`. Those stay created and stopped until `sb_group_start` activates their group, so they
  must also carry a `group` label.
* `drain`. Only roles labeled `regionmover` support graceful region draining; calling
  `sb_restart_drain` on any other role fails with exit code 2.

### The port map

The deployment generator writes all published port mappings to `ports.generated.env` at the root of
the deployment directory, using the standard configuration syntax (`KEY=VALUE` lines, comments, and
blank lines). Variable names use `PX_PORT_<ROLE>_<PORT>_<INDEX>` for a specific instance or
`PX_PORT_<ROLE>_<PORT>` for a single-instance role, with `<ROLE>` and `<PORT>` uppercased and `.`
and `-` replaced by `_`. When both exist, the indexed variable wins. Each value is both the
instance's internal container port and the host port published on loopback (`127.0.0.1`). The
generator handles all port allocation; the backend never computes port numbers. `compose.yaml`
publishes every port listed in the port map and no others.

A few internal container bindings are intentionally absent from the port map. The application
master of each MapReduce job runs inside a NodeManager container and binds three ephemeral sockets:
the client RPC port of `MRClientService`, the task umbilical port of `TaskAttemptListenerImpl`, and
the AM web application port. Hadoop has no configuration property to pin these ports. Because they
bind across all interfaces of the NodeManager container, they stay on the private harness network
and are never published on the host. The MapReduce shuffle handler likewise binds all container
interfaces on the `shuffle` port defined in the port map. Similarly, the Distributed Pherf
controller binds its agent channel on port 8790 across all interfaces of `pherf-controller-0`;
because only the agents connect to `http://pherf-controller-0:8790`, it is not published on the
host.

No HTTPS endpoints are bound because no configuration template sets an HTTPS policy, leaving all
policies at `HTTP_ONLY`. The self-test suite verifies that every published port conforms to
`127.0.0.1:<port>:<port>`, that all rendered configurations address peers by hostname and bind
`0.0.0.0`, and that no template configures an HTTPS policy.

The configuration loader reads `ports.generated.env` at stage 8 (the lowest-precedence stage; see
"Configuration precedence" in the README), so any port set in an earlier stage overrides it.
Setting `PX_PORT_MAP_ENV` points stage 8 at an alternate file. The loader reads the port map
automatically when `PX_DEPLOYMENT_DIR` or `PX_PORT_MAP_ENV` is set at load time; `px-cluster up
DIR` loads it from the target directory; and the backend loads it from the deployment directory
saved in its scope record. Any malformed line exits with code 2. A missing port-map file is not
fatal: without it, `sb_endpoint` returns exit code 6 and `sb_preflight` emits a warning row.
`sb_restart_drain` also looks up the instance's `rpc` port via `PX_PORT_<ROLE>_RPC_<INDEX>` when
the region-mover command template includes `{port}`.

### The Distributed Pherf tier

Setting `PX_PHERF=1` renders the Distributed Pherf tier (1 controller and `PX_PHERF_AGENT_COUNT`
agents: 1 to 9 in general, 1 to 2 in the validation class) as the on-demand `pherf` role group,
defining the roles `pherf-controller` and `pherf-agent` with group label `pherf` and start label
`on-demand`. Because `pherf-agent` is a scaled role, `px-cluster scale pherf-agent N` changes the
agent count. Both services run the `PX_PHERF_IMAGE_TAG` image built from `docker/pherf`, read no
harness environment file, and receive the `PHERF_*` variables described in
`phoenix-pherf-distributed/README.md`: `command` set to `["controller", "start"]` or
`["agent", "start"]`, `PHERF_JAVA_OPTS` with `-XX:MaxRAMPercentage` set to 50 for the controller
and 35 for an agent, the health probe `/opt/pherf/healthcheck.sh <role>`, and the memory limits
`PX_PHERF_CONTROLLER_MEM_MIB` and `PX_PHERF_AGENT_MEM_MIB` with swap limits equal to memory limits.
The controller declares the `rest` port family, `PX_PORT_PHERF_CONTROLLER_REST` (8780), passed as
`PHERF_REST_PORT` and published on `127.0.0.1` for operator access, and mounts the volume
`pherf-controller-0-data` at `/var/lib/pherf/run`. Each agent connects to the controller at
`http://pherf-controller-0:8790` and to the cluster through `PHERF_ZOOKEEPER`. Harness code reaches
the REST API only through `sb_exec` inside `pherf-controller` instance 0 (`lib/fleet.sh`) and never
through a host-published port. The preflight memory check includes this group alongside the other
on-demand groups, and `px-cluster group start pherf` re-runs the memory check before starting it.

`PX_PHERF_TARGET` selects which cluster the agents target:

* `harness` (the default): the tier joins the main cluster deployment and its network, setting
  `PHERF_ZOOKEEPER` to `zookeeper-0:<PX_PORT_ZOOKEEPER_CLIENT>`. Setting `PX_PHERF_ZOOKEEPER` in
  this mode fails with exit code 2.
* `external`: the deployment provisions only the tier in its own scope and network against an
  external cluster. `PHERF_ZOOKEEPER` comes from `PX_PHERF_ZOOKEEPER`, which the operator must set;
  any character outside `[A-Za-z0-9._:,/-]` fails with exit code 2, and no file in the repository
  hardcodes a ZooKeeper quorum. In this mode, the topology record captures the run parameters, tier
  settings, and version set from the pherf image staging record while omitting all harness cluster
  roles.

Because the tier is the load generator rather than a cluster daemon, the cluster log check keeps
the logs of the `pherf` group without counting their lines, and the `all` collector target omits
the group (just as it omits the setup role) across all collectors except `container`. The restart,
OOM, and container checks and the continuous anomaly monitor in `px-run` still monitor the tier.

### The topology record

The deployment generator writes `topology.env` at the root of the deployment directory.
`compose.yaml` attaches it as the environment file for every service, while the backend itself does
not read it. The file supplies every service with the bind address `PX_BIND_HOST` and the debug
flag `PX_JVM_DEBUG`. Alongside the topology parameters, it records the deployment's version set for
diagnostic bundles: `PX_PHOENIX_HBASE_PROFILE` (the Phoenix build's HBase profile),
`PX_DIST_HBASE_VERSION` and `PX_DIST_HADOOP_VERSION` (the daemon release versions for HBase, HDFS,
and YARN), and `PX_ZOOKEEPER_VERSION` and `PX_HBASE_HADOOP_VERSION` (the ZooKeeper and Hadoop
client jar versions bundled inside the HBase distribution). The last two values are read from the
image staging record, `$PX_OUT/images/<context>.staged.tsv`, and default to `unstaged` before image
staging. If a staging record belongs to a different profile or release, rendering fails with exit
code 2 so `topology.env` never records a version absent from the image. See "Versions and the HBase
profile" in the README for details on this version set. In addition, `PX_RUN_CLASS` records the run
class used during rendering, and `PX_SIZING_OVERRIDES` lists each sizing variable from that class's
configuration file whose effective value differs from the class default: a role memory size
(`PX_<KEY>_MEM_MIB`, `PX_<KEY>_HEAP_MIB`, `PX_<KEY>_DIRECT_MIB`) or JDK selection (`PX_<KEY>_JDK`),
an instance count, the SNN or YARN switch, the replication factor, the Pherf agent count, the HBase
memory fractions, or a YARN resource allocation. Both fields are informational and never mark a run
as contaminated: the manifest's `sizing` member exposes them, while a measurement run receives the
`sizing` contamination cause only when its own outputs show a resource shortfall or lack required
resource evidence. `PX_PHERF_CONTROLLER_MEM_MIB` and `PX_PHERF_AGENT_MEM_MIB` are tracked as role
sizing variables as well.

Alongside `topology.env`, both deployment generators write `sizing.tsv`, and `topology.env` records
its digest under `PX_SIZING_DIGEST` as the first 16 hex digits of its SHA-512 hash. `sizing.tsv`
holds sorted, tab-separated rows: `backend compose|k8s`; one `role NAME COUNT MEM HEAP DIRECT
CPU_MILLI` row per rendered role (including the Distributed Pherf tier), with `-` for values
derived by the generator (the heap and direct memory of a tier role) and `CPU_MILLI` set to the CPU
request from the requests table on Kubernetes or `-` on Compose; `hdfs_replication` (the effective
replication factor), `hbase_blockcache_size`, and `hbase_memstore_size`; `yarn NM_RESOURCE
NM_VCORES MIN MAX MR_AM MR_TASK` whenever YARN is rendered; and `cluster external` for the external
tier, which omits all cluster role rows and records no quorum. Runtime JDKs and component versions
are excluded because a JDK or version A/B comparison is the experiment itself; telemetry
collectors, the quiet-host gate, and preflight capacity floors are excluded because they govern run
execution rather than cluster shape. Two renders of the same cluster shape share one digest, while
`px-cluster scale` re-renders the deployment so a resized cluster gets a new digest. `px-run`
copies `sizing.tsv` into the result bundle, and `px-bundle analyze` treats timing comparisons as
authoritative only within one digest (`docs/bundle-format.md`).

When `PX_PHERF=1` is set, `topology.env` also records `PX_PHERF`, `PX_PHERF_TARGET`,
`PX_PHERF_AGENT_COUNT`, `PX_PHERF_IMAGE_TAG`, `PX_GROUP_PHERF`, and `PX_GROUP_PHERF_MEM_MIB`, and
appends `pherf` to `PX_GROUPS`, while `PX_TOPOLOGY_MEM_EAGER_MIB` excludes the on-demand tier.
Rendering without `PX_PHERF=1` leaves the generated files unchanged.

## The functions

The shelldoc on each `sb_*` function in `lib/backend/contract.sh` and `lib/backend/compose.sh` is
the function reference: `## @param` lines specify the arguments, and `## @return` specifies the
stdout schema and exit codes. `sb_load` rejects any backend that omits any of the 31 contract
functions. Callers always record exit code 5 as a skip rather than a failure. The rules below apply
across all contract functions.

Every function that operates on a cluster takes the scope identifier from `sb_scope_create` as its
first argument. Missing or malformed arguments return exit code 2, as does a scope identifier that
does not belong to the active backend (for Compose, any identifier without the
`<PX_PROJECT_PREFIX>-` prefix).

All timeout arguments are optional. When omitted or empty, a function uses its configured default
below; when supplied, it must be a positive integer number of seconds or the function returns exit
code 2. Defaults live in `docker/env/defaults.env`, and the Compose backend falls back to the same
values if called without the configuration loader:

| Name | Seconds | Used by |
|---|---|---|
| `PX_TIMEOUT_PROVISION` | 900 | `sb_provision` |
| `PX_TIMEOUT_READY` | 600 | `sb_wait_ready` and the readiness phase of `sb_restart_drain` |
| `PX_TIMEOUT_EXEC` | 600 | `sb_exec` |
| `PX_TIMEOUT_SCALE` | 600 | `sb_scale` |
| `PX_TIMEOUT_GROUP` | 600 | `sb_group_stop`, `sb_group_start` |
| `PX_TIMEOUT_DRAIN` | 600 | The drain and rebalance phases of `sb_restart_drain` |
| `PX_TIMEOUT_TEARDOWN` | 300 | `sb_teardown`, `sb_scope_delete` |
| `PX_TIMEOUT_STOP` | 120 | The stop grace period for teardown, group stop, kill, and signal |
| `PX_TIMEOUT_DEFAULT` | 300 | Non-following `sb_logs`, `sb_copy_in`, `sb_copy_out` |
| `PX_TIMEOUT_BUILD` | 3600 | `sb_image_build` |

When `PX_DRY_RUN=1` is set, functions that create, remove, stop, start, signal, or copy artifacts
log the intended action and return exit code 0 without emitting data rows, except that
`sb_scope_create` still prints the scope identifier it would have created.

**Signals.** `sb_signal scope_id role index name` delivers `KILL` and `TERM` directly to the
instance so they terminate it just as a kill or stop operation does. Every other signal goes to the
daemon JVM (the oldest `java` process in the instance) because the container's initial process is
`tini`: `tini` forwards catchable signals to its child, while `STOP` would halt only `tini` itself.
After sending `STOP` or `TSTP`, the function polls the JVM process state for up to 5 s and returns
exit code 1 unless the JVM is stopped; after sending `CONT`, it returns 1 unless the JVM is
running. A pause that does not take effect is reported as a failure rather than a success, and the
error message distinguishes a signal that could not be delivered from a process state that did not
appear within 5 s. Targeting an instance with no JVM returns exit code 6. Because a paused JVM
cannot respond, the instance's health probe (which queries its management server with a bounded
wait) also reflects the paused state.

**Scaling.** `sb_scale scope_id role count [timeout_s]` reads the target role's instance
definitions from `services.tsv` in the recorded deployment directory after `px-cluster scale`
re-renders the deployment with the new replica count. It creates and starts only the newly added
instances, or stops and removes only the excess instances along with their mounted project volumes.
If the requested count does not match the rendered deployment, `sb_scale` returns exit code 2. When
scaling an on-demand role whose existing instances are all stopped, `sb_scale` creates the new
instances in a stopped state without starting them.

**Images.** `sb_image_build` builds a single local container image from a staged build context
without pushing to any registry, rejecting any image tag that includes a registry hostname or
digest. The container engine builds for the host architecture; arm64 is the primary architecture
and amd64 is best effort, which the staging step notes in its output when running on an amd64 host.

## The runtime boundary

**Only a backend implementation may invoke a container runtime or a Kubernetes tool.** In the
current tree, `lib/backend/compose.sh` is the only file allowed to reference any of the eight tool
binaries (`docker`, `docker-compose`, `podman`, `nerdctl`, `kubectl`, `k3d`, `helm`, and `crictl`)
or either of the engine variables (`PX_DOCKER_BIN` and `_PXC_ENGINE`).

The Compose backend resolves the container engine binary once per process and stores its absolute
path in `_PXC_ENGINE`, a shell-private variable that is never exported. Only Docker is accepted. If
the operator sets `PX_DOCKER_BIN` (normally in `docker/env/local.env`), that path wins; otherwise
the backend searches `PATH` followed by `~/.docker/bin`, `/usr/local/bin`, `/opt/homebrew/bin`, and
`/usr/bin`. All Compose operations invoke the compose subcommand of the resolved engine binary
rather than the standalone `docker-compose` executable. Because `PX_DOCKER_BIN` is marked `private`
in `lib/varnames.txt`, the configuration loader keeps it unexported, and `compose.sh` scrubs it
from the environment on load so child processes cannot discover the engine path through it.

Every runtime invocation inside the backend goes through one function, `px_compose_call`, which
runs the resolved absolute path through the `command` builtin or `px_timeout`. Because an absolute
path containing slashes never resolves to a shell function, this single call site bypasses the
runtime trap below while any unqualified tool call is caught.

This boundary is what makes supporting a second backend practical. The self-test suite enforces it
through three independent layers so no single bypass can evade all three:

1. **Static scan.** `test/run-tests.sh` lists every file in the harness that can be executed,
   sourced, or rendered into executable form, including every file with a shell shebang, every file
   under `bin/`, and all `*.sh`, `*.env`, `*.tmpl`, and `*.suite` files. It scans each file for the
   eight prohibited tool names and two engine variables, ignoring comments and lines marked with
   the inline waiver `# px-allow-docker: <reason>`. Any unwaived match outside the explicit
   allowlist fails the test suite with the file path, line number, and line text. The allowlist in
   the test script carries one entry per path with a required justification, and **stale** entries
   also fail the test: if an allowlisted file no longer exists or no longer contains a restricted
   token, its entry must be removed rather than left as a loophole. Markdown files are excluded so
   this document can name the tools directly.
2. **Runtime trap.** `lib/common.sh` defines shell wrapper functions for all eight prohibited tool
   names that exit immediately with code 2, logging the attempted arguments and a message pointing
   to the substrate contract. Because every `px-*` command sources `lib/common.sh`, all workload
   drivers, checks, hooks, and collectors running inside those processes inherit the trap,
   including inside subshells and under `set -e`. External child binaries do not inherit shell
   functions, but they are covered by layers 1 and 3 and cannot read the unexported engine
   variable.
3. **Fake runtime shim.** The test suite places a mock `docker` executable in a temporary
   directory, prepends that directory to `PATH`, sets `PX_DOCKER_BIN` to the shim, and has the shim
   append its arguments to an audit log before answering from a fixture state file. It also creates
   mock executables for `kubectl`, `k3d`, `helm`, and `crictl` that log their binary name and
   arguments to the same file. Any `PATH`-resolved call to these tools lands in the audit log. A
   negative control runs every harness entry point that must stay runtime-agnostic and asserts the
   audit log stays empty; a simulated hostile driver tries to read `PX_DOCKER_BIN` and run
   `command "$PX_DOCKER_BIN" ps`, verifying that the variable is empty and nothing reaches the shim
   log. A positive control then runs a real backend call and asserts that the audit log is **not**
   empty and contains the expected scope label selector, verifying that the shim and `PATH`
   interception work.

Adding any new file that calls a runtime directly is an architectural decision, not a routine
allowlist tweak. The image build pipeline follows this rule: `scripts/stage-artifacts.sh` stages
the build context and calls `sb_image_build`, so the build pipeline never invokes a container
runtime directly and the allowlist stays unchanged.

## Rules a backend author must honour

* **Perform no runtime work when sourced.** `sb_load` sources the backend file before any command
  runs, and the self-test suite verifies that the runtime log stays empty after a bare `sb_load`. A
  backend file must only define functions when sourced.
* **Invoke the underlying runtime through a single call site** using an absolute binary path stored
  in an unexported private variable, and annotate that line with an inline waiver comment stating
  its reason.
* **Emit TSV rows in the declared schema field order** using `px_tsv_row`, sanitize free text with
  `px_tsv_clean`, and emit missing values as empty columns rather than omitting columns.
* **Validate mode arguments with `sb_valid_value`** and return exit code 2 on failure; never pass
  unvalidated mode strings to the underlying substrate.
* **Define every contract function, and return exit code 5 for any operation the substrate cannot
  support**, writing the reason to stderr. Callers record exit code 5 as a clean skip, whereas an
  undefined function causes a failure.
* **Return exit code 6 for an unknown scope, role, index, or port name, and exit code 1 when the
  runtime fails to respond.** Do not conflate missing resources with runtime failures.
* **Bound every wait operation** and return exit code 4 on timeout. Use `px_wait_until` or
  `px_timeout`, and fall back to the configured default when the timeout argument is empty.
* **Store all persistent backend state under `px_state_dir`** and validate every copy-out
  destination path through `px_out_resolve`. Never write backend state or artifacts into the
  repository working tree.
* **Consume the rendered deployment directory as specified above**, without reading undeclared
  files from it.
* **Reuse the shared utility functions** in `lib/common.sh` and `contract.sh` for logging,
  timeouts, retries, temporary directories, cross-platform compatibility, scope resolution, and
  planned-action tracking instead of duplicating that logic in the backend.

A backend implementation is complete when `sb_verify_backend` prints no missing functions, the
self-test contract suite confirms every required function is defined, and the standard verification
suite passes on the new backend just as it does on Compose.

## Kubernetes backend

**Status: not yet implemented.** The planned Kubernetes backend will cover core lifecycle
operations (binding, scope management, manifest generation, readiness probes, command execution and
file copy, and scaling) as well as fault injection, failure evidence, endpoints, images, preflight
checks, image promotion, and k3d verification. Everything specified earlier in this document
applies to Kubernetes as well: the backend will implement the same 31 contract functions, output
schemas, and exit codes without adding backend-specific verbs.

The planned mapping onto Kubernetes objects is summarized below:

```text
scope            <context>/<namespace>, the namespace carries the harness label
provision        apply the rendered manifests after a client-side dry run
                 StatefulSets with OnDelete, Jobs for one-shot work
wait_ready       pod readiness, where the probe delegates to the same healthcheck script
exec, logs, cp   the pod's named container, with --previous for previous logs
scale            statefulset replicas; an ordinal keeps an index aligned with Compose
group stop/start replicas to zero and back, which keeps the volume claims bound
kill             hard is a kill against pid 1; delete removes the pod, and OnDelete
                 recreates it only at the harness's direction
restart_drain    region-mover unload, delete the pod, wait for the replacement, load
evidence         restart counts, terminated reason and exit code, pod events; the
                 API already distinguishes an out-of-memory kill from an error
endpoint         a loopback-bound port-forward whose pid is recorded in the state dir
image_ref        the spec reference plus the resolved digest, which promotion reads
```
