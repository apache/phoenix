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

The substrate contract is the interface between the test harness and the underlying container runtime. It is declared in `lib/backend/contract.sh` and implemented in `lib/backend/<name>.sh`, with one implementation file per backend. Because every layer above the contract calls only the 32 `sb_*` functions, drivers, checks, plug-in hooks, health monitors, collectors, and operator commands run unmodified across all backends, and nothing above the contract needs direct access to a container runtime.

Adding another backend requires only this document and the shelldoc in `lib/backend/contract.sh`, which together specify the exit codes, output schemas, deployment directory layout, network model, service labels, port map, and runtime boundary rules.

Two backends are targeted: Docker Compose, and Kubernetes on the local k3d cluster provisioned by `bin/px-k3d`. Through a cluster target file, the Kubernetes backend can also target an operator-provisioned multi-node cluster (verified against test doubles and a local three-node k3d cluster, with dedicated multi-node hardware validation planned as a follow-up).

* `contract.sh` defines the function names, signatures, output schemas, value vocabularies, and exit codes, with the shelldoc on each `sb_*` function serving as the function reference. It binds one backend per process, checks that the binding is complete, and manages the two state records shared across commands: the scope record and the planned-action record.
* `compose.sh` implements the Docker Compose backend and is the only file in the repository permitted to invoke a container runtime directly. Through `sb_image_push`, it is also the sole component that writes to a container registry.
* `k8s.sh` implements the Kubernetes backend and is the only file in the repository permitted to invoke `kubectl` directly. The final section of this document describes its object mapping and backend-specific differences.
* `bin/px-k3d` is not a backend implementation; it manages the local k3d cluster and is the only file permitted to invoke `k3d`.

## Binding a backend

```sh
SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/../lib/backend/contract.sh
. "$SELF/../lib/backend/contract.sh"   # sources lib/common.sh itself
sb_load                                 # binds ${PX_BACKEND:-compose}
```

Sourcing `contract.sh` declares the contract definitions without binding a backend, so commands that only inspect configuration never touch a backend implementation. Calling `sb_load` binds a backend:

| Function | Purpose |
|---|---|
| `sb_load [backend]` | Binds a single backend; defaults to `${PX_BACKEND:-compose}`. |
| `sb_bound_backend` | Outputs the bound backend name on stdout, or returns 6 if none is bound. |
| `sb_verify_backend` | Lists missing function names on stdout; returns 0 if complete, 1 if not. |
| `sb_contract_functions` | Emits the 32 contract function names, one per line. |

Given an invalid or unknown backend name, `sb_load` exits with code 2 and prints the implementation file path it looked for. It exits with code 1 if the backend omits any contract function, listing the missing names. A second `sb_load` call naming the already-bound backend returns exit code 0 so commands can call it idempotently, while calling it with a different backend exits with code 1 because each process binds only one backend.

Every contract function is required. Because both backends ship in the same repository, the contract has no version number: any signature change updates both backends in the same commit. A backend whose substrate cannot support an operation must still define the function and return exit code 5 with an explanation on stderr (for example, `sb_logs` with `previous=1` on Compose), which callers record as a skipped operation.

## Exit codes

Every `sb_*` function shares one exit-code vocabulary. Callers branch on the numeric exit code, while the underlying cause is recorded in diagnostic messages, cluster-check verdicts, and the bundle manifest.

| Code | Constant | Name | Meaning |
|---|---|---|---|
| 0 | `SB_EXIT_OK` | ok | The operation completed its intended action successfully. |
| 1 | `SB_EXIT_FAIL` | failure | The operation failed, or the container runtime failed to respond. |
| 2 | `SB_EXIT_USAGE` | usage | The arguments are invalid, or a specified mode is unknown. |
| 3 | `SB_EXIT_ANOMALY` | anomaly | An instance terminated or restarted without being requested. |
| 4 | `SB_EXIT_TIMEOUT` | timeout | A finite wait operation expired before completion. |
| 5 | `SB_EXIT_UNSUPPORTED` | unsupported | The backend cannot perform it on its substrate. |
| 6 | `SB_EXIT_NO_OBJECT` | no such object | The scope, role, index, port, or value is absent. |

When a container runtime fails to respond, functions return code 1; returning code 6 requires an affirmative response from the runtime confirming that the target object does not exist. Two functions differ from this rule, as documented in their shelldoc: `sb_exec` reports an unresponsive runtime as exit code 125, while `sb_sample_resources` reports it as exit code 5.

Exit code 3 is the cluster-anomaly code across every backend. Each backend reports the underlying evidence (the restart count, termination reason, and out-of-memory status), while `px-run` evaluates that evidence to decide whether an anomaly occurred. While the workload driver runs, `px-run` compares the active cluster against its initial snapshot on each poll interval, and any unplanned restart, exit, instance loss, or out-of-memory kill aborts the run at once with exit 3. See "Exit codes" in the README for this behavior, and "Exit codes" in `docs/driver-contract.md` for the corresponding driver exit code.

`sb_exec` is the only contract function that forwards an external exit status, returning the exit code of the command executed inside the instance. Four exit codes are reserved so callers can tell substrate execution failures apart from in-container command failures; programs running inside a role must never exit with these four codes. Because `sb_exec` forwards standard input to the remote command, any caller invoking it inside a loop that reads rows from standard input must redirect the call's input from `/dev/null`.

| Code | Constant | Meaning |
|---|---|---|
| 124 | `SB_EXEC_TIMEOUT` | The wait expired, following the coreutils `timeout` convention. |
| 125 | `SB_EXEC_NOSTART` | The substrate was unable to start the requested command. |
| 126 | `SB_EXEC_NOEXEC` | The target binary exists inside the instance but is not executable. |
| 127 | `SB_EXEC_NOTFOUND` | The target binary could not be found inside the instance. |

Calling `sb_exit_name <code>` translates any exit code above into its standard name and reports any other numeric value as `command status`.

## Schemas

Every contract function that emits structured data outputs tab-separated value (TSV) rows through `px_tsv_row`, which rejects any field containing a tab or newline. Free-form text is sanitized with `px_tsv_clean` before output. Missing values appear as empty columns rather than omitted columns so every row keeps a fixed column count.

The field order below is part of the contract. Callers resolve columns by name rather than hardcoding numeric indices:

```sh
mem="$(px_tsv_field "$(sb_schema_index sample mem_bytes)" "$row")"
```

Each entry below lists the schema name, its ordered field names, and the contract functions that produce rows with that schema.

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

`sb_schema_fields <schema>` outputs the schema's field names in order, `sb_schema_index <schema> <field>` returns the 1-based column index for a field, and `sb_schema_count <schema>` returns the column count. All three helpers return exit code 6 for an unknown schema or field name.

In these schemas, `instance_id` is an opaque backend-owned identifier, `node` identifies the host running the instance, and `elapsed_ms` records how long the wait took rather than the instance's uptime.

## Value vocabularies

Each backend maps its runtime-specific terminology into fixed vocabularies so higher-level checks see identical states across substrates. `sb_vocabulary <kind>` lists the allowed values for a vocabulary kind and returns exit code 6 if the kind is unknown. `sb_valid_value <kind> <value>` returns exit code 0 if the value is valid, 1 if invalid, and 6 if the kind is unknown; backends use it to validate mode arguments and return exit code 2 on an invalid value.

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

`stopped` appears in the `ready` column only during a whole-scope `sb_wait_ready` call, where it marks an instance in a role group that is intentionally stopped.

## Scope records and planned actions

Two shared state records live in `$(px_state_dir)` under `$PX_OUT`. Because `contract.sh` manages both files directly, all commands and backends read and update them the same way, and commands in separate shell sessions see updates written by earlier invocations.

### The scope record and scope resolution

Every cluster name must match `SB_CLUSTER_RE` (`^[a-z0-9][a-z0-9_-]*$`), since the name is embedded in scope identifiers, container labels, and state file names.

`sb_scope_record [cluster]` prints the filesystem path to a cluster's scope record: `$(px_state_dir)/scope-<backend>-<cluster>`. The backend segment uses the bound backend, falling back to `PX_BACKEND` and then `compose`; the cluster segment uses the supplied argument, falling back to `PX_CLUSTER_ID` and then `default`. The first line of the file holds the active scope identifier. `px-cluster up` writes the file right after `sb_scope_create` succeeds, and `px-cluster down` deletes it after `sb_scope_delete` finishes. The function returns exit code 0 on success, 2 if the cluster name is invalid or the state directory path is rejected, and 1 if the state directory cannot be created.

`sb_scope_resolve` finds the target scope identifier for a command. All cluster-targeted commands (`px-cluster`, `px-run`, `px-suite`, `px-tool`, `px-collect`, and `px-pherf`) use this precedence:

1. `PX_SCOPE_ID`, if set, allowing an operator to target a scope that was never recorded locally on the host;
2. otherwise, the first line of the scope record for the bound backend and `PX_CLUSTER_ID`;
3. otherwise, exit code 6 with no message so the caller can report the missing cluster.

The function returns exit code 2 if `PX_CLUSTER_ID` is invalid or the state directory is rejected, and 1 if the state directory cannot be created. Higher-level commands never build scope identifiers themselves.

`sb_deployment_record [cluster]` outputs the path to a second per-cluster state record, `$(px_state_dir)/deployment-<backend>-<cluster>`, whose first line stores the deployment directory provisioned by `px-cluster up`. `px-cluster down` removes this file alongside the scope record. Host preflight reads this record so that the memory check performed before starting a role group sums the resource limits of the active deployment, regardless of where it was rendered. Its exit codes match those of `sb_scope_record`.

### The cluster record

Right after writing the scope record, `px-cluster up` writes a third per-cluster state file: `$PX_OUT/$PX_STATE_DIR/cluster-<cluster>.env`. Because the filename carries no backend identifier, later commands learn the active backend directly from this file, and cluster names are unique across all backends within a given `PX_OUT` directory. The record stores the bring-up configuration as flattened `NAME='VALUE'` assignments covering all settings from the command line, `--config` files, and the cluster target file, along with `PX_BACKEND` and `PX_RUN_CLASS`. Every command's configuration loader reads this file at stage 2b under the `cluster` origin (immediately after the target file and before `local.env`; see "Configuration precedence" in the README), so the scope record for the recorded backend resolves without passing `--backend`. If an explicitly supplied `PX_BACKEND` conflicts with the recorded backend, the loader aborts with exit code 2 and names the precedence stage that introduced the conflicting value. `px-cluster scale` updates the recorded replica count, `px-cluster down` deletes the record alongside the scope record, and `px-cluster down --keep` retains it.

Running `px-cluster up` when the target cluster's scope already exists fails with exit code 2 even when `PX_FORCE=1` is set. If the scope is absent, the leftover cluster record is treated as stale: `up` proceeds only when `PX_FORCE=1` is set, and `px-cluster down` removes the stale record. Both `px-cluster render` and `px-cluster push` write their render-time configuration to `render.env` inside the deployment directory as `NAME='VALUE'` assignments. When provisioning from a pre-rendered directory, `px-cluster up DIR` loads `DIR/render.env` after any `--config` files (so the backend, run class, and target do not need to be repeated, while `-e` and environment overrides still take precedence) and fails with exit code 2 if the requested target differs from the rendered target, since the rendered manifests already embed the original target's settings. Those render settings are saved in the cluster record at a lower precedence than command-line overrides. When no cluster record exists, `sb_scope_require` exits with code 6 and prints `no cluster <cluster> is recorded: run px-cluster up, or name another with --cluster`, whereas `px-cluster down` exits with code 0.

### Planned actions

Intentional lifecycle operations change instance states and restart counts. So health checks do not flag these changes as unexpected failures, every intentional action is logged before execution in `$(px_state_dir)/planned-<scope>.tsv`, replacing any filename-unsafe characters in the scope identifier with `_`. `px-cluster` logs `kill`, `signal`, `restart`, `scale`, and group-switch operations, and `px-run` logs every scheduled fault disruption. Each entry is a TSV row with fields `ts_ms action role index detail`.

* `sb_planned_record scope action [role] [index] [detail]` appends a planned-action row and writes a log entry. An empty index matches all instances of the role, while an empty role matches no instances, so a caller operating on a whole role group writes one row per role. It returns exit code 0 on success; 2 if the scope or action is empty or the state directory is rejected; and 1 if any field contains a tab or newline, the write fails, or the state directory cannot be created. The function returns a status code instead of exiting so the caller can decide how to handle errors; `px-cluster` refuses to run a disruptive action whose planned-action row cannot be recorded.
* `sb_planned_contains scope role index [since_ms]` returns exit code 0 if at least one row with `ts_ms >= since_ms` matches the role and either the exact index or an empty wildcard index, and returns 1 if no matching row exists or the file is absent. It returns exit code 2 if the scope or role is empty, the start timestamp is not an integer, or the state directory is rejected, and 1 if the state directory cannot be created. `px-run` passes the epoch millisecond timestamp taken just before its pre-run snapshot, so entries from earlier runs or earlier clusters with the same scope identifier cannot mask unplanned restarts.

**Manual actions.** Five `px-cluster` subcommands change a live cluster by hand: `kill`, `signal`, `restart`, `scale`, and `group start|stop`. `kill`, `signal`, `restart`, and `scale` write their planned-action row via `sb_planned_record` before acting and refuse to proceed if the row cannot be recorded; `group start|stop` writes one row per role after the backend responds and warns if a row cannot be recorded. In either case, a concurrent `px-run` treats the change as planned (`cluster.restart` PASS) rather than as an anomaly. A manual action opens no recovery window: it gets no recovery gate, no `recover` row, and no `mttr_seconds`, which belong only to `px-run --disrupt` entries. The log check (see "The cluster checks" in [bundle-format.md](bundle-format.md#the-cluster-checks)) keeps the log of the instance covered by the action without counting its lines, while lines logged by peer instances are still counted since only a disruption recovery window excuses them.

| Command | Planned row | Behaviour |
|---|---|---|
| `px-cluster kill ROLE INDEX [--mode hard\|delete]` | `kill`, `mode MODE` | `sb_kill`. `hard`, the default, stops the process with no graceful shutdown and keeps the instance; `delete` removes the instance object. Any role. |
| `px-cluster signal ROLE INDEX SIGNAL` | `signal`, `signal NAME` | `sb_signal`: `KILL` and `TERM` to the instance, any other signal to its daemon JVM, such as `QUIT` for a thread dump or `STOP` and `CONT` for a pause; exit 1 when a pause or resume does not take effect, 6 when the instance has no JVM. |
| `px-cluster restart ROLE INDEX [--timeout SECONDS]` | `restart`, `drain Ns` | `sb_restart_drain`: drain, stop, start, ready and rebalance phase rows. Only a role with the `regionmover` drain label, the RegionServer; any other role exits 2. An exited instance starts with the drain, stop and rebalance phases skipped. The drain is bounded by `PX_TIMEOUT_DRAIN`, readiness by `--timeout` (default `PX_TIMEOUT_READY`). |
| `px-cluster scale ROLE COUNT [--timeout SECONDS]` | `scale`, `count N`, empty index | Re-renders the deployment with the new count (1 to 9), runs the memory check on the new render first (exit 3), then `sb_scale`. |
| `px-cluster group start\|stop GROUP [--timeout SECONDS]` | `group_start` or `group_stop`, `group NAME`, one row per role, empty index | `sb_group_start` or `sb_group_stop`; a start runs the memory check again first. The planned rows are written after the start or stop, one per role the backend names, and an unrecorded row produces a warning. |

There is no command to restart a killed instance of a role without drain semantics. Running `px-cluster restart datanode 2` exits with code 2, and `px-run --disrupt` rejects a kill of any role other than RegionServer with exit code 2 before the run, because only a RegionServer kill has a recovery path (the drain-aware restart). On Compose, a killed DataNode stays exited and the cluster runs one DataNode short until `px-cluster down`; on Kubernetes, the kubelet restarts the killed container of a StatefulSet pod automatically (see "Faults: kill, signal and drain restart"). Restarting a killed RegionServer brings it back up with the drain, stop, and rebalance phases skipped:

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

The rendered deployment directory is the boundary between a manifest generator and the Compose backend, and this section defines the directory layout produced by the Compose generator. The Kubernetes backend consumes the layout produced by its own generator, defined in the "Kubernetes backend" section. `sb_provision` takes the path to this directory and saves both the directory path and the compose file path in the backend scope record so later processes can locate the active deployment. Because the backend reads only the files defined in this section (with scaling operations also reading `services.tsv`), a hand-written test deployment provisions the same way as a generated one when it follows these rules, including the memory limit requirement below. Treated as run output, the deployment directory is rendered under `$PX_OUT` by the deployment generator, which must follow the layout below.

The Compose deployment generator is `docker/compose.gen.sh`, called by `px-cluster render`. It writes only to the deployment directory, and the backend reads no files outside those specified in this section.

When plug-ins are enabled (`docs/PLUGINS.md`), the generator also runs their render hooks and aborts the render with exit code 2 if an `image-check` hook fails. It writes plug-in records to `plugins/<id>/`, merges overlay templates from `conf-overlay` hooks into `conf-overlay/` (which every service mounts read-only and exposes via `PX_CONF_OVERLAY_DIR` for `docker/image/render.sh` to merge), and appends options from `PX_<KEY>_JVM_OPTS` and `jvm-opts` hooks to `PX_JVM_OPTS_EXTRA` on each service of the target role. The backend reads neither directory.

### compose.yaml

The root of the deployment directory must contain `compose.yaml`; no other compose filenames are recognized, and a missing `compose.yaml` fails with usage exit code 2. On every Compose call, the backend passes the project name `<PX_PROJECT_PREFIX>-<cluster>` along with the compose file path and project directory while the file exists, so `compose.yaml` does not need a top-level project name. Every service must set its restart policy to `no` so failed containers stay exited and preserve failure evidence; the backend does not restart failed instances automatically and does not validate the restart policy. Because the container runtime counts only policy-driven restarts, `sb_restart_count` also tracks each container's latest start timestamp in `$(px_state_dir)/compose/starts-<scope>.tsv` and increments the count by 1 whenever that timestamp changes between calls; an external restart outside the harness (such as `docker restart`) leaves the container state as `running` and changes only its start time. `sb_scope_delete` removes this state file. Services with a container healthcheck report readiness from that probe; services without a healthcheck are ready while running; one-shot services are ready once they exit with status 0.

Every service must declare a memory limit via `mem_limit` or `deploy.resources.limits.memory`, formatted in YAML block style with one key per line. `px-cluster up` runs the host preflight check against the deployment directory first and exits with code 1 if any service has a memory limit that cannot be parsed.

### The network

The harness manages the deployment network. `compose.yaml` declares one network (the project's default network) with the `bridge` driver and the cluster label, and attaches every service to it. Compose names this network `<project>_default`, matching the name stored in the scope record so teardown removes it cleanly. No service uses host networking.

Every service, including the setup and client roles, gets a stable hostname `<role>-<index>` that matches its service name, such as `regionserver-2` or `client-0`. Because the container engine resolves these names across the network, instances address one another by hostname: the ZooKeeper quorum at `zookeeper-0`, `fs.defaultFS` on `namenode-0`, the ResourceManager on `resourcemanager-0`, the JobHistoryServer on `jobhistory-0`, the master at `hbase-master-0`, and each RegionServer, DataNode, and NodeManager under its own hostname. The container image receives the instance hostname in `PX_HOSTNAME` and the bind address `0.0.0.0` in `PX_BIND_HOST`. Every daemon binds its service ports on all interfaces inside its container through the bind-host and bind-address properties of HDFS, YARN, MapReduce, and HBase, along with ZooKeeper's `clientPortAddress`, allowing peers on the network to connect. A self-targeted health probe connects to `127.0.0.1` inside the container, whereas a probe targeting another instance (such as the setup role's bootstrap probe) uses the target instance's hostname. All health probes ignore environment proxy settings. Because commands run via `sb_exec` (such as the region mover or `px-cluster exec`) do not inherit the environment exported by the container entrypoint, the image defines `HADOOP_CONF_DIR`, `YARN_CONF_DIR`, and `HBASE_CONF_DIR` pointing to the rendered configuration so executed commands also address each peer by hostname.

Every port in the port map is published only on the host's loopback address as `"127.0.0.1:<port>:<port>"`. Keeping the container port identical to the host port makes the base-plus-step port map the single source of truth for containers, host tools, and clients. No port is published on any other host interface, keeping cluster services inaccessible from outside the host. A role's debug port is included in the port map and published only when `PX_JVM_DEBUG=1` is set at render time. The UI port of the trace server is the one port of the port map that can stay unpublished: with `PX_TRACE_UI=0` it binds the loopback address inside its container, as "The trace server" below describes.

From the host, operators reach every published port at `127.0.0.1:<port>`, matching the address returned by `sb_endpoint`: the web interfaces for HDFS, YARN, the JobHistoryServer, and HBase, the JMX servlets, and any enabled debug port. Running a JDBC or HBase client directly on the host is not supported because HBase returns the internal hostnames of the master and RegionServers, which resolve only on the harness network. Run clients inside the `client` or `tooling` container instead, where the rendered `phoenix-client.properties` file provides the JDBC URL.

### Service labels

All harness label keys start with `PX_LABEL_PREFIX` (default `px.harness`). Every service defines these entries in its `labels` block so containers inherit them.

| Label | Value | Required | What reads it |
|---|---|---|---|
| `px.harness.cluster` | The cluster id. | yes | Every selection; this label defines the scope. |
| `px.harness.role` | The logical role name. | yes | Every contract function that targets a role. |
| `px.harness.index` | The zero-based instance index. | no | Instance index resolution. |
| `px.harness.group` | The role group name. | no | `sb_group_*` calls and whole-scope waits. |
| `px.harness.start` | `on-demand` | no | `sb_provision`, which leaves matching services stopped. |
| `px.harness.drain` | `regionmover` | no | `sb_restart_drain`, which drains the target role. |

* `cluster`. If provisioning creates no containers carrying the scope's cluster label, `sb_provision` fails with exit code 2. Declared volumes and the project network also carry this label so teardown and `sb_scope_delete` can find and remove them.
* `role`. If omitted, the backend defaults to the Compose service name, mapping one service to one role.
* `index`. If omitted, the instance index is the Compose replica number minus one. Any role scaled with `sb_scale` must omit this label because all replicas of a scaled Compose service share the same service labels and would otherwise collide. A role whose services carry an explicit index label defines a separate Compose service per instance, so its instance count changes only by rendering a new deployment.
* `group`. Services sharing a group label start and stop as a unit. A group is intentionally stopped when none of its instances are running or restarting and either `sb_group_stop` stopped it or it is an on-demand group that no test step has started. A whole-scope readiness wait reports members of an intentionally stopped group as `stopped` immediately rather than blocking on them, whereas a group whose members crashed unexpectedly is never treated as intentionally stopped.
* `start`. `sb_provision` creates all services and starts every service except those labeled `on-demand`. Those stay created and stopped until `sb_group_start` activates their group, so they must also carry a `group` label.
* `drain`. Only roles labeled `regionmover` support graceful region draining; calling `sb_restart_drain` on any other role fails with exit code 2.

### The port map

The deployment generator writes all published port mappings to `ports.generated.env` at the root of the deployment directory, using the standard configuration syntax (`KEY=VALUE` lines, comments, and blank lines). Variable names use `PX_PORT_<ROLE>_<PORT>_<INDEX>` for a specific instance or `PX_PORT_<ROLE>_<PORT>` for a single-instance role, with `<ROLE>` and `<PORT>` uppercased and `.` and `-` replaced by `_`. When both exist, the indexed variable wins. Each value is both the instance's internal container port and the host port published on loopback (`127.0.0.1`). The generator handles all port allocation; the backend never computes port numbers. `compose.yaml` publishes every port listed in the port map and no others, with one exception. Under `PX_TRACE_UI=0` the `http` port of `traceserver` stays in the port map, because the probes and the tools inside the container read it there, but `compose.yaml` does not publish it, the port preflight does not probe it, and `sb_endpoint` refuses it with exit code 6. Thus not every port of the port map is published. The generator names these ports in a comment in `ports.generated.env`.

A few internal container bindings are intentionally absent from the port map. The application master of each MapReduce job runs inside a NodeManager container and binds three ephemeral sockets: the client RPC port of `MRClientService`, the task umbilical port of `TaskAttemptListenerImpl`, and the AM web application port. Hadoop has no configuration property to pin these ports. Because they bind across all interfaces of the NodeManager container, they stay on the private harness network and are never published on the host. The MapReduce shuffle handler likewise binds all container interfaces on the `shuffle` port defined in the port map. Similarly, the Distributed Pherf controller binds its agent channel on port 8790 across all interfaces of `pherf-controller-0`; because only the agents connect to `http://pherf-controller-0:8790`, it is not published on the host.

No HTTPS endpoints are bound because no configuration template sets an HTTPS policy, leaving all policies at `HTTP_ONLY`. The self-test suite verifies that every published port conforms to `127.0.0.1:<port>:<port>`, that all rendered configurations address peers by hostname and bind `0.0.0.0`, and that no template configures an HTTPS policy.

The configuration loader reads `ports.generated.env` at stage 8 (the lowest-precedence stage; see "Configuration precedence" in the README), so any port set in an earlier stage overrides it. Setting `PX_PORT_MAP_ENV` points stage 8 at an alternate file. The loader reads the port map automatically when `PX_DEPLOYMENT_DIR` or `PX_PORT_MAP_ENV` is set at load time; `px-cluster up DIR` loads it from the target directory; and the backend loads it from the deployment directory saved in its scope record. Any malformed line exits with code 2. A missing port-map file is not fatal: without it, `sb_endpoint` returns exit code 6 and `sb_preflight` emits a warning row. `sb_restart_drain` also looks up the instance's `rpc` port via `PX_PORT_<ROLE>_RPC_<INDEX>` when the region-mover command template includes `{port}`.

### The Distributed Pherf tier

Setting `PX_PHERF=1` renders the Distributed Pherf tier (1 controller and `PX_PHERF_AGENT_COUNT` agents: 1 to 9 in general, 1 to 2 in the validation class) as the on-demand `pherf` role group, defining the roles `pherf-controller` and `pherf-agent` with group label `pherf` and start label `on-demand`. Because `pherf-agent` is a scaled role, `px-cluster scale pherf-agent N` changes the agent count. Both services run the `PX_PHERF_IMAGE_TAG` image built from `docker/pherf`, read no harness environment file, and receive the `PHERF_*` variables described in `phoenix-pherf-distributed/README.md`: `command` set to `["controller", "start"]` or `["agent", "start"]`, `PHERF_JAVA_OPTS` with `-XX:MaxRAMPercentage` set to 50 for the controller and 35 for an agent, the health probe `/opt/pherf/healthcheck.sh <role>`, and the memory limits `PX_PHERF_CONTROLLER_MEM_MIB` and `PX_PHERF_AGENT_MEM_MIB` with swap limits equal to memory limits. The controller declares the `rest` port family, `PX_PORT_PHERF_CONTROLLER_REST` (8780), passed as `PHERF_REST_PORT` and published on `127.0.0.1` for operator access, and mounts the volume `pherf-controller-0-data` at `/var/lib/pherf/run`. Each agent connects to the controller at `http://pherf-controller-0:8790` and to the cluster through `PHERF_ZOOKEEPER`. On both backends, the `pherf-distributed` driver calls the REST API through `sb_exec` inside `pherf-controller` instance 0 (`lib/fleet.sh`), and `px-pherf` does the same on Compose without using a host-published port; on Kubernetes, where the tier runs as Deployments, `px-pherf` connects through a loopback tunnel instead (see "Workloads" and "Network, ports and DNS" under the Kubernetes backend). The preflight memory check includes this group alongside the other on-demand groups, and `px-cluster group start pherf` re-runs the memory check before starting it.

`PX_PHERF_TARGET` selects which cluster the agents target:

* `harness` (the default): the tier joins the main cluster deployment and its network, setting `PHERF_ZOOKEEPER` to `zookeeper-0:<PX_PORT_ZOOKEEPER_CLIENT>`. Setting `PX_PHERF_ZOOKEEPER` in this mode fails with exit code 2.
* `external`: the deployment provisions only the tier in its own scope and network against an external cluster. `PHERF_ZOOKEEPER` comes from `PX_PHERF_ZOOKEEPER`, which the operator must set; any character outside `[A-Za-z0-9._:,/-]` fails with exit code 2, and no file in the repository hardcodes a ZooKeeper quorum. In this mode, the topology record captures the run parameters, tier settings, and version set from the pherf image staging record while omitting all harness cluster roles. Because the standalone tier is still a harness deployment, provisioning is refused on any host or target that already holds another harness deployment, and agents can reach the external cluster only if its daemons register hostnames that resolve from the tier's network or namespace.

Because the tier is the load generator rather than a cluster daemon, the cluster log check keeps the logs of the `pherf` group without counting their lines, and the `all` collector target omits the group (just as it omits the setup role) across all collectors except `container`. The restart, OOM, and container checks and the continuous anomaly monitor in `px-run` still monitor the tier.

### The trace server

Setting `PX_TRACE=1` adds the trace server of `phoenix-trace-server` to the render as the eager singleton `traceserver-0`, when the image holds the trace layer. The role table row `traceserver TRACESERVER ingest:4318:0 http:8864:0 debug:15010:0` defines its ports, and the host files size it with `PX_TRACESERVER_MEM_MIB`, `PX_TRACESERVER_HEAP_MIB`, and `PX_TRACESERVER_DIRECT_MIB`. The trace server is a tool of the harness and not a part of the cluster under test. The client JVMs of a run send their spans to the `ingest` port as OTLP over HTTP, and the HBase Master and the RegionServers send their child spans there through the trace agent. A server agent samples a span only when its parent was sampled, so the servers never start a trace. The JVMs of `hbase-master`, `regionserver`, and `client` load the agent, and their container limits grow by `PX_TRACE_AGENT_MIB` (default 96) while their heap and direct memory stay the same. The preflight memory sum counts the trace server and the agent memory, and a traced deployment that does not fit names `PX_TRACE=0` as a remedy.

The trace request is skipped cleanly when the tree or the image lacks the trace parts. `px-cluster build` records `trace_skip tree` when the tree has no trace server modules, and a render whose image staging record holds no trace agent is untraced. With `PX_PHERF=1` on the harness target, the staging record of the Pherf image must also hold a trace agent of the same version as the harness image, and otherwise the cluster renders untraced with the reason `the pherf image has no staged trace agent of the same version`. `px-cluster up` then warns `PX_TRACE=1 skipped: <reason>, so cluster <id> is untraced`, the preflight writes the `trace warn` row, and the cluster renders exactly as with `PX_TRACE=0`. A scale keeps the trace decision of the bring up. `PX_TRACE=1` with `PX_PHERF_TARGET=external` fails with exit code 2, because the servers of an external cluster do not send spans to the trace server.

The trace server runs without security, because it serves only the harness. Its ingest and its UI have no authentication and use plain HTTP, and the harness owns these keys in the rendered `hbase-site.xml`. The `ingest` port is published on `127.0.0.1` like every other port. The UI has no authentication, so `PX_TRACE_UI=1` (the default) publishes the `http` port on `127.0.0.1` only, and `PX_TRACE_UI=0` keeps the UI inside its container (see "The port map"). The ready probe needs the UI to answer and the trace server log to hold its start line, because the UI starts before the trace server completes its start, and the start line marks a complete start. Before the start, the entry point runs the idempotent `init` command of the trace server as the `trace-store` gate, which creates the trace tables when they are absent. With the default store the trace server also waits for `hbase-master`.

By default the trace server keeps its spans in the `PHOENIX_TRACE` tables of the cluster under test, with a retention of one day. `PX_TRACE_STORE_URL` names an external Phoenix store instead. The recommended form is `jdbc:phoenix+rpc:HOST\:PORT,HOST\:PORT`, in which an escaped colon gives the port of each host, or `jdbc:phoenix+rpc:HOST,HOST:PORT` when all hosts share one port. The `+master` form, the `+zk` form, and the bare form `jdbc:phoenix:HOSTS[:PORT][:/ZNODE]` are accepted but deprecated, and the bare form always means ZooKeeper. The harness refuses a URL that holds `=`, a host port after a plain colon, a `+rpc` host without a port and without a port field, a port outside 1 to 65535, the host list `none`, and a bare form whose first host starts with `thin`. It stores the converted form, with `=` in place of each escaped colon, so no generated file holds a backslash. The store must accept the Phoenix client of the build, and its bootstrap servers and the host names that its servers register must be reachable from the trace server. The connection needs create and alter rights on the trace tables, because `init` creates them, sets their TTL, and grants nothing. `serve` needs read and write rights. The store serves one traced harness cluster at a time, because `init` resets the TTL of the trace tables and the export reads every trace in its window. Mutual TLS on HBase RPC needs a 2.6 profile, because the HBase 2.5 client has no RPC TLS. A Kerberos store needs a KDC that the trace server can reach. A deprecated ZooKeeper form needs a reachable ZooKeeper quorum. When the parent znode of the store is not `/hbase`, it also needs the root node in the URL or `zookeeper.znode.parent` in the operator `hbase-site.xml`. No preflight probes the store, so a wrong URL shows as a trace server that does not become ready. Only the trace server receives the URL, and the topology record never holds it.

`PX_TRACE_STORE_CONF` names a flat directory outside the working tree with the site files of a secured store. It needs `PX_TRACE_STORE_URL` and an absolute path. The directory must hold `hbase-site.xml`, every entry must be a readable regular file with a name of letters, digits, `.`, `_`, and `-`, and the total must stay within 1 MiB. No file may name a key that the harness owns or that the trace server refuses, and a store file may not set `hbase.client.registry.impl`. The checks name the file and the key and never a value. On Compose only the trace server mounts the directory, read only at `/var/lib/px/trace-store`, and no other role sees it. The entry point applies the store files last, so their connection keys take effect.

The `client` role and the Distributed Pherf fleet send spans. On a traced cluster with `PX_PHERF=1`, each `pherf-agent` container adds the trace agent flags to `PHERF_JAVA_OPTS`, so each Pherf JVM that the agent starts loads the agent and reports as the service `pherf-agent`, with the agent id as `service.instance.id`. The Pherf image stages the trace layer under `/opt/px-tools/trace`, and its entry point runs `/opt/pherf/px-trace-agent-conf`, which writes the sampler settings at ratio 0 into a memory file system at `/run/px-trace` before the agent starts. That directory is `tmpfs` on Compose and an `emptyDir` of medium `Memory` on Kubernetes, so the settings never reach a disk and a restart of the container always starts at ratio 0. The `trace` collector arms the running agents through the same wrapper, and a disarm at the end of the run sets the ratio back to 0. Before each run, `px-run` resets every running agent of a traced tier to ratio 0, whether or not the run selects `trace`, and `px-cluster down` does the same before it removes the cluster. A failed reset writes the plan row `trace_disarm fail` and adds the `trace` contamination tag with the text `the fleet can still sample at the ratio of an earlier run`.

### The topology record

The deployment generator writes `topology.env` at the root of the deployment directory. `compose.yaml` attaches it as the environment file for every service, while the backend itself does not read it. The file supplies every service with the bind address `PX_BIND_HOST` and the debug flag `PX_JVM_DEBUG`. Alongside the topology parameters, it records the deployment's version set for diagnostic bundles: `PX_PHOENIX_HBASE_PROFILE` (the Phoenix build's HBase profile), `PX_DIST_HBASE_VERSION` and `PX_DIST_HADOOP_VERSION` (the daemon release versions for HBase, HDFS, and YARN), and `PX_ZOOKEEPER_VERSION` and `PX_HBASE_HADOOP_VERSION` (the ZooKeeper and Hadoop client jar versions bundled inside the HBase distribution). The last two values are read from the image staging record, `$PX_OUT/images/<context>.staged.tsv`, and default to `unstaged` before image staging. If a staging record belongs to a different profile or release, rendering fails with exit code 2 so `topology.env` never records a version absent from the image. See "Versions and the HBase profile" in the README for details on this version set. In addition, `PX_RUN_CLASS` records the run class used during rendering, and `PX_SIZING_OVERRIDES` lists each sizing variable from that class's configuration file whose effective value differs from the class default: a role memory size (`PX_<KEY>_MEM_MIB`, `PX_<KEY>_HEAP_MIB`, `PX_<KEY>_DIRECT_MIB`) or JDK selection (`PX_<KEY>_JDK`), an instance count, the SNN or YARN switch, the replication factor, the Pherf agent count, the HBase memory fractions, or a YARN resource allocation. Both fields are informational and never mark a run as contaminated: the manifest's `sizing` member exposes them, while a measurement run receives the `sizing` contamination cause only when its own outputs show a resource shortfall or lack required resource evidence. `PX_PHERF_CONTROLLER_MEM_MIB` and `PX_PHERF_AGENT_MEM_MIB` are tracked as role sizing variables as well.

Alongside `topology.env`, both deployment generators write `sizing.tsv`, and `topology.env` records its digest under `PX_SIZING_DIGEST` as the first 16 hex digits of its SHA-512 hash. `sizing.tsv` holds sorted, tab-separated rows: `backend compose|k8s`; one `role NAME COUNT MEM HEAP DIRECT CPU_MILLI` row per rendered role (including the Distributed Pherf tier), with `-` for values derived by the generator (the heap and direct memory of a tier role) and `CPU_MILLI` set to the CPU request from the requests table on Kubernetes or `-` on Compose; `hdfs_replication` (the effective replication factor), `hbase_blockcache_size`, and `hbase_memstore_size`; `yarn NM_RESOURCE NM_VCORES MIN MAX MR_AM MR_TASK` whenever YARN is rendered; and `cluster external` for the external tier, which omits all cluster role rows and records no quorum. Runtime JDKs and component versions are excluded because a JDK or version A/B comparison is the experiment itself; telemetry collectors, the quiet-host gate, and preflight capacity floors are excluded because they govern run execution rather than cluster shape. Two renders of the same cluster shape share one digest, while `px-cluster scale` re-renders the deployment so a resized cluster gets a new digest. `px-run` copies `sizing.tsv` into the result bundle, and `px-bundle analyze` treats timing comparisons as authoritative only within one digest (`docs/bundle-format.md`).

When `PX_PHERF=1` is set, `topology.env` also records `PX_PHERF`, `PX_PHERF_TARGET`, `PX_PHERF_AGENT_COUNT`, `PX_PHERF_IMAGE_TAG`, `PX_GROUP_PHERF`, and `PX_GROUP_PHERF_MEM_MIB`, and appends `pherf` to `PX_GROUPS`, while `PX_TOPOLOGY_MEM_EAGER_MIB` excludes the on-demand tier. Rendering without `PX_PHERF=1` leaves the generated files unchanged.

A traced render adds `PX_TRACE=1`, `PX_TRACE_STORE` (`cluster` or `external`), `PX_TRACE_STORE_SITE` (1 when operator site files configure the store connection), `PX_TRACE_UI`, `PX_TRACE_STATEMENT_TEXT`, and `PX_TRACE_AGENT_VERSION` to `topology.env`. The record never holds the store URL or the store directory. `sizing.tsv` gets the role row of the trace server and the row `trace on servers cluster|external`, or `trace on servers+fleet cluster|external` when the cluster has the fleet tier, so a traced cluster has its own sizing digest and a timing comparison never mixes traced and untraced runs. An untraced render, a skipped trace request included, writes neither the lines nor the rows.

## The functions

The shelldoc on each `sb_*` function in `lib/backend/contract.sh` and `lib/backend/compose.sh` is the function reference: `## @param` lines specify the arguments, and `## @return` specifies the stdout schema and exit codes. `sb_load` rejects any backend that omits any of the 32 contract functions. Callers always record exit code 5 as a skip rather than a failure. The rules below apply across all contract functions.

Every function that operates on a cluster takes the scope identifier from `sb_scope_create` as its first argument. Missing or malformed arguments return exit code 2, as does a scope identifier that does not belong to the active backend: on Compose, any identifier without the `<PX_PROJECT_PREFIX>-` prefix; on Kubernetes, any identifier without a `<context>/` prefix or with a namespace outside `<PX_PROJECT_PREFIX>-`.

All timeout arguments are optional. When omitted or empty, a function uses its configured default below; when supplied, it must be a positive integer number of seconds or the function returns exit code 2. Defaults live in `docker/env/defaults.env`, and the Compose backend falls back to the same values if called without the configuration loader:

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

When `PX_DRY_RUN=1` is set, functions that create, remove, stop, start, signal, or copy artifacts log the intended action and return exit code 0 without emitting data rows, except that `sb_scope_create` still prints the scope identifier it would have created.

**Signals.** `sb_signal scope_id role index name` delivers `KILL` and `TERM` directly to the instance so they terminate it just as a kill or stop operation does. Every other signal goes to the daemon JVM (the oldest `java` process in the instance) because the container's initial process is `tini`: `tini` forwards catchable signals to its child, while `STOP` would halt only `tini` itself. After sending `STOP` or `TSTP`, the function polls the JVM process state for up to 5 s and returns exit code 1 unless the JVM is stopped; after sending `CONT`, it returns 1 unless the JVM is running. A pause that does not take effect is reported as a failure rather than a success, and the error message distinguishes a signal that could not be delivered from a process state that did not appear within 5 s. Targeting an instance with no JVM returns exit code 6. Because a paused JVM cannot respond, the instance's health probe (which queries its management server with a bounded wait) also reflects the paused state.

**Scaling.** `sb_scale scope_id role count [timeout_s]` reads the target role's instance definitions from `services.tsv` in the recorded deployment directory after `px-cluster scale` re-renders the deployment with the new replica count. It creates and starts only the newly added instances, or stops and removes only the excess instances along with their mounted project volumes. If the requested count does not match the rendered deployment, `sb_scale` returns exit code 2. When scaling an on-demand role whose existing instances are all stopped, `sb_scale` creates the new instances in a stopped state without starting them.

**Images.** `sb_image_build` builds a single local container image from a staged build context without pushing to any registry, rejecting any image tag that includes a registry hostname or digest. The container engine builds for the host architecture; arm64 is the primary architecture and amd64 is best effort, which the staging step notes in its output when running on an amd64 host. `sb_image_push image target_ref` pushes a single local image to `<registry>/<repository>:<tag>` and emits one image row with the target reference and registry-assigned digest. The `sha256:<64 hex>` `image` argument is either a local image ID or the configuration digest of a single local image: the containerd image store identifies an image by its manifest digest, while the `config.digest` annotation on its descriptor holds the configuration digest reported by the kubelet after `px-k3d import`. The registry must store the pushed image under its local image ID. The function returns exit code 1 on a failed push, a missing digest, a registry digest differing from the local ID, or two local images matching the configuration digest; 2 on invalid usage; and 6 when no local image matches the ID or configuration digest. After a verified push, it removes the temporary local target tag it created as long as the image keeps at least one other name; it leaves any tag that already referenced an image before the push, as well as any tag that is the image's only name. If the push or digest check fails, the tag stays in place for inspection because its `RepoDigests` records the digest stored by the registry. It does not build images or log in to a registry (relying on the operator's credential store), and is the only container runtime `push` call in the repository. Only `px-cluster push` calls it; the Kubernetes backend returns exit code 5.

## The runtime boundary

**Only the owning backend or tool wrapper may invoke a container runtime, Kubernetes CLI, or registry client, and each may invoke only its own.** The twelve restricted tool binaries are `docker`, `docker-compose`, `podman`, `nerdctl`, `kubectl`, `k3d`, `helm`, `crictl`, and the registry clients `skopeo`, `crane`, `regctl`, and `oras`; the five engine variables are `PX_DOCKER_BIN`, `_PXC_ENGINE`, `PX_KUBECTL_BIN`, `_PXK_KUBECTL`, and `_PXD_K3D`. Each file has its own token class:

| File | May name |
|---|---|
| `lib/backend/compose.sh` | The container runtimes alongside `PX_DOCKER_BIN` and `_PXC_ENGINE`. |
| `lib/backend/k8s.sh` | `kubectl` alongside `PX_KUBECTL_BIN` and `_PXK_KUBECTL`. |
| `bin/px-k3d` | `k3d` alongside `_PXD_K3D`. |

No other file in the repository may reference any of these tokens, except for the self-test suite that generates mock executables. No file may reference a standalone registry client or `helm`, since the container runtime push in `sb_image_push` is the only path that writes to a registry. The static scan also enforces three rules across executable code in the repository: only `bin/px-k3d` may contain `cluster create` (so `lib/backend/k8s.sh` never creates a cluster), the container runtime `push` command may appear only inside `sb_image_push`, and no line may log in to a registry or create a Kubernetes secret. `px-k3d` invokes `k3d` through the resolved absolute path in its private variable `_PXD_K3D` (just as each backend invokes its own CLI), while `px-cluster` and `scripts/preflight-k8s.sh` call `px-k3d` subcommands instead of calling `k3d` directly.

The Compose backend resolves the container engine binary once per process and stores its absolute path in `_PXC_ENGINE`, a shell-private variable that is never exported. Only Docker is accepted. If the operator sets `PX_DOCKER_BIN` (normally in `docker/env/local.env`), that path wins; otherwise the backend searches `PATH` followed by `~/.docker/bin`, `/usr/local/bin`, `/opt/homebrew/bin`, and `/usr/bin`. All Compose operations invoke the compose subcommand of the resolved engine binary rather than the standalone `docker-compose` executable. Because `PX_DOCKER_BIN` is marked `private` in `lib/varnames.txt`, the configuration loader keeps it unexported, and `compose.sh` scrubs it from the environment on load so child processes cannot discover the engine path through it.

Every runtime invocation inside the backend goes through one function, `px_compose_call`, which runs the resolved absolute path through the `command` builtin or `px_timeout`. Because an absolute path containing slashes never resolves to a shell function, this single call site bypasses the runtime trap below while any unqualified tool call is caught. The Kubernetes backend uses the same mechanism for `kubectl`: `PX_KUBECTL_BIN` is marked `private` and scrubbed from the environment when the backend loads, and `px_k8s_call` runs the resolved absolute path stored in `_PXK_KUBECTL`.

This boundary is what makes supporting a second backend practical. The self-test suite enforces it through three independent layers so no single bypass can evade all three:

1. **Static scan.** `test/run-tests.sh` lists every file in the harness that can be executed, sourced, or rendered into executable form, including every file with a shell shebang, every file under `bin/`, and all `*.sh`, `*.env`, `*.tmpl`, and `*.suite` files. It scans each file for the twelve prohibited tool names and five engine variables, ignoring comments and lines marked with the inline waiver `# px-allow-docker: <reason>`. Any unwaived match outside the explicit allowlist fails the test suite with the file path, line number, and line text. The allowlist in the test script carries one entry per path with its permitted token class and a required justification. A match inside an allowlisted backend passes only when the token belongs to that backend's class, and the bypass scan applies the same per-backend restriction. **Stale** entries also fail the test: if an allowlisted file no longer exists or no longer contains a token of its assigned class, its entry must be removed rather than left as a loophole. Markdown files are excluded so this document can name the tools directly.
2. **Runtime trap.** `lib/common.sh` defines shell wrapper functions for all twelve prohibited tool names that exit immediately with code 2, logging the attempted arguments and a message pointing to the substrate contract. Because every `px-*` command sources `lib/common.sh`, all workload drivers, checks, hooks, and collectors running inside those processes inherit the trap, including inside subshells and under `set -e`. External child binaries do not inherit shell functions, but they are covered by layers 1 and 3 and cannot read the unexported engine variable.
3. **Fake runtime shim.** The test suite places a mock `docker` executable in a temporary directory, prepends that directory to `PATH`, sets `PX_DOCKER_BIN` to the shim, and has the shim append its arguments to an audit log before answering from a fixture state file. Alongside it, the suite writes a stateful fake `kubectl` (which logs every invocation first, rejects any call missing `--context` or `--namespace`, and models pods, StatefulSets, claims, namespaces, the `OnDelete` strategy, container restarts after a kill, and target cluster properties), a stateful fake `k3d` tracking clusters and imported images, a simulated registry inside the fake container runtime that records pushes and rejects login attempts, and mock executables for `helm`, `crictl`, and the four registry clients that log their binary name and arguments to the same file. Any `PATH`-resolved call to these tools lands in the audit log. A negative control runs every harness entry point that must stay runtime-agnostic and asserts the audit log stays empty. A simulated hostile driver tries to read `PX_DOCKER_BIN` and run `command "$PX_DOCKER_BIN" ps`, verifying that the variable is empty and nothing reaches the shim log; on Kubernetes, a second hostile driver runs the same check against `PX_KUBECTL_BIN`, and exercising each backend reaches only that backend's tool. A positive control then runs a real backend call and asserts that the audit log is **not** empty and contains the expected scope label selector, verifying that the shim and `PATH` interception work.

Adding any new file that calls a runtime directly is an architectural decision, not a routine allowlist tweak. The image build pipeline follows this rule: `scripts/stage-artifacts.sh` stages the build context and calls `sb_image_build`, so the build pipeline never invokes a container runtime directly and the allowlist stays unchanged.

## Rules a backend author must honour

* **Perform no runtime work when sourced.** `sb_load` sources the backend file before any command runs, and the self-test suite verifies that the runtime log stays empty after a bare `sb_load`. A backend file must only define functions when sourced.
* **Invoke the underlying runtime through a single call site** using an absolute binary path stored in an unexported private variable, and register the backend file in the self-test allowlist under its assigned token class.
* **Emit TSV rows in the declared schema field order** using `px_tsv_row`, sanitize free text with `px_tsv_clean`, and emit missing values as empty columns rather than omitting columns.
* **Validate mode arguments with `sb_value_arg`**, which checks the value via `sb_valid_value` and returns exit code 2 on failure; never pass unvalidated mode strings to the underlying substrate.
* **Define every contract function, and return exit code 5 for any operation the substrate cannot support**, writing the reason to stderr. Callers record exit code 5 as a clean skip, whereas an undefined function causes a failure.
* **Return exit code 6 for an unknown scope, role, index, or port name, and exit code 1 when the runtime fails to respond.** Do not conflate missing resources with runtime failures.
* **Bound every wait operation** and return exit code 4 on timeout. Use `px_wait_until` or `px_timeout`, and fall back to the configured default when the timeout argument is empty.
* **Store all persistent backend state under `px_state_dir`** and validate every copy-out destination path through `px_out_resolve`. Never write backend state or artifacts into the repository working tree.
* **Consume the rendered deployment directory as specified above**, without reading undeclared files from it.
* **Reuse the shared helper functions** in `lib/common.sh` and `contract.sh` for logging, timeouts, retries, temporary directories, cross-platform compatibility, scope resolution, and planned-action tracking. `contract.sh` also provides helpers for parsing timeout arguments, flags, and the arguments to `sb_exec`, `sb_logs`, `sb_copy_in`, `sb_copy_out`, and `sb_signal`; for poll intervals, role selections, dry-run mode, and version floors; for backend scope records and record validation (`sb_record_*`, `sb_record_gate`, and `sb_scope_gated`); and for restart phase rows, region-mover phases, the region-mover command template, and the JVM signal delivery script. Avoid duplicating this logic in a backend.

A backend implementation is complete when `sb_verify_backend` prints no missing functions, the self-test contract suite confirms every required function is defined, and the standard verification suite passes on the new backend just as it does on Compose.

## Kubernetes backend

`lib/backend/k8s.sh` implements the same 32 contract functions, output schemas, and exit codes on a Kubernetes cluster without adding backend-specific verbs. Everything specified earlier in this document applies to Kubernetes unless this section notes a difference, and `lib/backend/k8s.sh` is the only file in the repository permitted to invoke `kubectl`. The backend operates on existing clusters and node pools: it never creates a cluster, and only `bin/px-k3d` provisions a local k3d cluster. The self-test suite validates the backend, manifest generator, cluster preflight checks, endpoint tunnels, cluster target files, image promotion, mesh overlay, and `px-k3d` against mock tooling. Live k3d runs validate the implementation on a real cluster (including multi-node checks on a local three-node k3d cluster), while verification on dedicated multi-node hardware remains a follow-up.

### Binding and selection

Passing `--backend k8s` to `px-cluster` or `px-run`, passing `-e PX_BACKEND=k8s`, or setting `PX_BACKEND=k8s` in `docker/env/local.env` selects the Kubernetes backend before the configuration loader runs. The loader reads `k8s/env/k8s.env` after the run-class configuration and before `docker/env/defaults.env`, so operator overrides and run-class settings take precedence. Right before `k8s.env`, under origin `backend:px-k3d`, the loader reads `k8s/env/k3d.env` for the local `px-k3d` cluster unless `PX_K8S_TARGET` points to another cluster, making local k3d the default target. A cluster target file (described below) is read right after `--config` files and overrides both backend default files. Once the cluster is provisioned, the cluster record saves `PX_BACKEND=k8s` so later commands do not need `--backend`. Drivers, checks, hooks, and collectors inherit `PX_BACKEND` and `PX_SCOPE_ID` from `px-run` and bind the backend via `sb_load "$PX_BACKEND"` without modification.

| Name | Default | Meaning |
|---|---|---|
| `PX_K8S_CONTEXT` | none | Target kubeconfig context; `k3d.env` sets `k3d-px`. |
| `PX_K8S_STORAGE_CLASS` | none | StorageClass for every claim; `k3d.env` sets `local-path`. |
| `PX_K8S_VOLUME_GIB` | 10 | Persistent volume claim size in GiB for each stateful role. |
| `PX_K8S_CPU_MILLI_PER_GIB` | 250 | Container CPU allocation per GiB of its memory limit. |
| `PX_K8S_MAX_PAUSE_S` | 120 | Maximum JVM pause duration that the liveness probe tolerates. |
| `PX_K8S_CLUSTER_DOMAIN` | `cluster.local` | Internal DNS domain of the Kubernetes cluster. |
| `PX_KUBECTL_BIN` | the `PATH` | Path to `kubectl`, kept private like `PX_DOCKER_BIN`. |
| `PX_KUBECTL_MIN_VERSION` | 1.28 | Minimum `kubectl` version, set in `docker/versions.env`. |
| `PX_K8S_DEDICATED_NODES`, `PX_K8S_MESH`, `PX_K8S_MESH_CORE` | 0 | See "Target files" below. |

The backend never uses the implicit current context of the local kubeconfig. Whenever a Kubernetes context is needed, an empty `PX_K8S_CONTEXT` fails with exit code 2 so a test run cannot hit whichever cluster happens to be active in the operator's shell.

### Scope, labels and the call site

A Kubernetes scope identifier has the form `<context>/<namespace>`, where the namespace is `<PX_PROJECT_PREFIX>-<cluster>`, such as `k3d-px/px-default`. Because the namespace is parsed as the substring after the final `/`, context names containing `/` parse cleanly, while any scope identifier without a `/` (such as a Compose scope identifier) is rejected with exit code 2. Because the cluster name becomes part of a Kubernetes namespace name, any cluster name containing `_` (though allowed in general by `SB_CLUSTER_RE`) is rejected with exit code 2 during both `sb_scope_create` and manifest rendering.

`sb_scope_create` fails with exit code 1 if the target cluster already has a namespace belonging to another harness cluster (enforcing one deployment per target cluster), if a namespace matching the target scope name already exists without the scope's cluster label, or if a local state record exists for another scope on the host unless `PX_FORCE=1` is set. It saves scope metadata in `$(px_state_dir)/k8s/scope-<id>.tsv` through the record helpers in `contract.sh`, storing the deployment directory path, the list of role groups started by test steps, and `namespace_owner`, while the scope's container restart table lives alongside it in `pods-<id>.tsv`. During provisioning, `sb_provision` applies the namespace manifest first. Because applying a namespace manifest would otherwise adopt an existing namespace, checking the cluster label up front prevents the harness from taking over and later deleting a namespace owned by another user or system. For the same reason, `sb_scope_exists` treats a namespace as present only when it carries the expected cluster label.

**The prepared namespace.** Because a remote image pull secret lives inside the target namespace and the harness creates no secret on a remote cluster, the operator of a remote cluster prepares the namespace in advance by creating `<PX_PROJECT_PREFIX>-<cluster>` with label `px.harness.cluster=<cluster>` and installing the pull secret inside it. A namespace that already exists with that cluster label when the scope gate runs is recorded with `namespace_owner operator`, whereas a namespace created by initial manifest application is recorded with `namespace_owner harness`. The harness deletes only resources it created: `sb_scope_delete` deletes the namespace only when the scope record has `namespace_owner harness`. For any other namespace (whether operator-prepared or missing a local scope record, since the cluster label alone does not show who created it), the function deletes the scope's ConfigMaps and Services by label, verifies none remain, and leaves the namespace and its pull secret intact. During bring-up, the backend skips `00-namespace.yaml` for an operator-prepared namespace so its existing labels stay untouched; when `PX_K8S_MESH=1` is enabled, the operator must set the mesh injection label on that namespace as well.

The Kubernetes backend reuses the same label keys as the Compose backend (`px.harness.cluster`, `.role`, `.index`, `.group`, `.start`, and `.drain`), all of which are valid Kubernetes label names. Every rendered resource, including the namespace itself, carries the cluster label.

All `kubectl` invocations go through one function, `px_k8s_call`, using the resolved absolute binary path stored in the private variable `_PXK_KUBECTL`. Every invocation passes both `--context` and `--namespace`, even for cluster-scoped queries where `kubectl` ignores the namespace flag. Every command that selects harness resources includes `-l px.harness.cluster=<cluster>`, including queries listing pods, StatefulSets, Jobs, persistent volume claims, or namespaces, label-based deletions, and `top`. Commands acting on a single named object (`exec POD`, `logs POD`, `cp`, `port-forward pod/POD`, `delete pod NAME`, or `delete namespace NAME`) are scoped by the target namespace. Only read-only queries inspecting cluster-wide or target properties omit a label selector: `version`, `auth can-i`, `get nodes`, `get storageclass NAME`, `get secret NAME` (reading only the secret name, never its data), `get resourcequota`, `get mutatingwebhookconfigurations` (reading only webhook names), and `get events` for a single pod.

### The Kubernetes deployment directory

The Kubernetes deployment directory is rendered by `k8s/manifests.gen.sh`, invoked via `px-cluster render --backend k8s`. It accepts the same command-line options and returns the same exit codes as `docker/compose.gen.sh`, sharing `lib/deploy.sh` for the role table, configuration checks, plug-in render hooks, the topology record writer, artifact staging, and the fail-closed template validator. A given configuration produces identical `services.tsv` rows across both backends, and any invalid setting rejected by one generator fails with the same message in the other. By default, manifests are rendered into `$PX_OUT/deploy-k8s/<cluster>` so Compose and Kubernetes renders for the same cluster name never overwrite each other.

```text
deploy-k8s/<cluster>/
  topology.env          the topology record of the shared writer
  sizing.tsv            the sizing record of the shared writer, CPU_MILLI from requests.tsv
  ports.generated.env   PX_PORT_<ROLE>_<FAMILY>=<base>, with no index
  services.tsv          the columns and the rows of the Compose generator
  requests.tsv          kind name replicas cpu_milli mem_mib claims claim_gib, one row per
                        workload document, which scripts/preflight-k8s.sh sums
  render.env            the settings of a px-cluster render or push, which up DIR records
  manifests/            applied by sb_provision in name order
    00-namespace.yaml   the namespace, with the cluster label
    10-env.yaml         ConfigMap px-env: topology.env and the port map
    11-conf.yaml        ConfigMap px-conf: the bytes of docker/image/conf/*.tmpl
    12-conf-overlay.yaml  ConfigMap px-conf-overlay, with a conf-overlay plug-in
    2N-<role>.yaml      the headless Service and the StatefulSet of a cluster role,
                        N its position in the role table
    30-setup.yaml       the setup Job
    40-client.yaml  41-tooling.yaml   the claims tmp-client-0 and tmp-tooling-0, and the
                                      standalone Pods
  groups/<group>/       the files of an on-demand group, applied by sb_group_start
  groups/pherf/         with PX_PHERF=1, the Distributed Pherf tier:
    50-pherf-target.yaml      ConfigMap pherf-target: PHERF_ZOOKEEPER, the one quorum
    51-pherf-controller.yaml  the claim data-pherf-controller-0, the ClusterIP Service
                              pherf-controller and the controller Deployment
    52-pherf-agent.yaml       the agent Deployment
  conf-overlay/  plugins/<id>/        the plug-in records, as on Compose
```

The generator builds every manifest by expanding the templates under `k8s/templates`. Both document skeletons and repeated list elements live in templates; the generator selects, repeats, indents, and concatenates the expanded text, rendering empty lists as `[]` and empty maps as `{}`. Target files and run-class settings change only bound variable values; the templates and the overlays under `k8s/overlays` are read-only and never modified in place. Each template can reference only the variables bound for it by the generator. `pxg_expand` rejects any unbound or empty `${PX_*}` placeholder, as well as any `${` sequence that is not a valid placeholder, with exit code 2 and prints the template path and line number. `pxg_validate` then scans the written files and fails with exit code 1 across both generators if any unexpanded `$` remains. The two ConfigMaps holding raw configuration templates are appended after validation because those templates keep `${PX_*}` placeholders for container startup: each file is embedded as an explicitly indented YAML literal block so the pod receives the exact bytes, and `render.sh` validates them fail-closed at startup.

The container image is the same image used on Compose with no modifications. At startup, each pod renders its service configuration from the `px-conf` ConfigMap mounted read-only at `/opt/px/conf` and the environment imported from `px-env`, running the same entrypoint and `render.sh` script with no backend-specific branching.

### Workloads

* Each cluster daemon role runs as a StatefulSet named after the role, with `serviceName` set to the role name, `replicas` set to the role's instance count, `podManagementPolicy: Parallel` (because the container entrypoint coordinates startup ordering, just as on Compose), `updateStrategy: OnDelete`, and persistent volume claim retention `whenDeleted: Retain`, `whenScaled: Delete`. Updating a rendered manifest never replaces a running pod automatically; pods are replaced only when deleted.
* The setup role runs as the Job `setup-0` with `restartPolicy: Never`, `backoffLimit: 0`, the persistent volume claim `data-namenode-0` mounted at `/data`, and a required pod affinity rule co-locating it on the same node as the NameNode pod because that claim binds to a single node. Its pod template always carries `sidecar.istio.io/inject: "false"` because a sidecar container that stays running would prevent the Job from completing.
* The `client` and `tooling` roles run as standalone Pods named `client-0` and `tooling-0` with `restartPolicy: Never`.
* Each StatefulSet pod derives `PX_HOSTNAME` from its pod name and `PX_INSTANCE_INDEX` from the `apps.kubernetes.io/pod-index` label via the Downward API, while the setup Job and standalone Pods set literal values. All other environment variables match the corresponding Compose service. The setup Job does not read a monitor heartbeat file: a pod cannot read a host file without a `hostPath` volume (which the `restricted` security profile forbids and a remote cluster node cannot serve), and `px-cluster up` aborts bring-up if the health monitor fails to start.
* Every pod disables service account token mounting (`automountServiceAccountToken: false`) and service environment variable injection (`enableServiceLinks: false`), sets `terminationGracePeriodSeconds` to `PX_TIMEOUT_STOP`, and enforces `runAsNonRoot` using the host UID and GID that built the container image (rejecting UID or GID 0), along with `fsGroup` and `seccompProfile: RuntimeDefault`. Inside each pod, the primary container `px` sets `allowPrivilegeEscalation: false` and drops all Linux capabilities, satisfying the Kubernetes `restricted` Pod Security Standard profile. Local images use `imagePullPolicy: Never`, while remote images are referenced by immutable digest with `IfNotPresent`.
* For node placement, DataNode and RegionServer pods prefer nodes that do not already host a pod of the same role (`preferredDuringSchedulingIgnoredDuringExecution` with weight 100 on `kubernetes.io/hostname`), which is a no-op on a single-node cluster. Every pod spec includes the target cluster's `nodeSelector`, `tolerations`, and `imagePullSecrets`, rendering `{}` or `[]` when none are configured.
* Resource requests equal resource limits so every pod gets Guaranteed QoS. Memory limits, heap sizes, and direct memory match the Compose values; because Compose does not set CPU limits, each container's CPU allocation is `ceil(memory MiB * PX_K8S_CPU_MILLI_PER_GIB / 1024)` millicores. Because these CPU limits slow CPU-bound recovery phases, `k8s/env/k8s.env` sets the Kubernetes recovery bound `PX_THRESHOLD_RECOVERY_SECONDS_MAX` to 230 s (compared to 120 s on Compose).
* Persistent volume claims for `zookeeper`, `namenode`, `secondarynamenode`, and `datanode` are provisioned via `volumeClaimTemplates` backed by `PX_K8S_STORAGE_CLASS` at `PX_K8S_VOLUME_GIB` GiB per claim; rendering without a StorageClass fails with exit code 2. `/var/lib/px/logs` is mounted as an `emptyDir` volume so a daemon's GC log survives container restarts in the same pod.
* Every harness-image pod addressed during a run mounts a ReadWriteOnce persistent volume claim `tmp` at `/tmp/px` using the same StorageClass, size, and cluster and role labels: StatefulSets provision it via a second `volumeClaimTemplates` entry (`tmp-<role>-<i>`, after `data` on stateful roles), while standalone `client` and `tooling` Pods mount `tmp-client-0` and `tmp-tooling-0` declared ahead of the Pod in their manifests. `/tmp/px` holds the driver working directory on `client` 0 (staged inputs, outputs awaiting copy-out, and catalog and restore SQL scripts) and collector files on each target instance (`/tmp/px/<run-id>/collect/<collector>/`, covering jHiccup logs, JFR recordings, profiler output, and JMX counters). Because a recovery restart replaces the pod (which an `emptyDir` volume does not survive), the persistent claim keeps these files across pod replacement just as a Compose container's writable layer does, and guides replacement pods back to the volume's node (on local-path storage) or availability zone (on zonal block storage). The setup Job and Pherf tier omit a `tmp` claim: the Job keeps no run state, and Pherf agents are Deployment replicas that cannot own per-pod claims, so collector output captured with `--targets pherf-agent` is still lost if an agent pod is replaced. `requests.tsv` counts the `tmp` claim in its `claims` column, and teardown removes it by label alongside other claims. Because each pod requests another `PX_K8S_VOLUME_GIB` of storage, any namespace ResourceQuota on claim count or storage capacity must include `tmp` claims. Once a collector copies an artifact into the bundle, it removes that file from the claim along with any parent directories up to `/tmp/px/<run-id>` that become empty, and the driver's `restore` verb removes the working directory on `client` 0 so a long-lived cluster does not accumulate output across runs. Only files that failed to copy into the bundle stay on the claim as diagnostic evidence until teardown. Compose containers follow the same `/tmp/px` cleanup rule inside their writable layer.
* When `PX_PHERF=1` is set, the Distributed Pherf tier is rendered as the on-demand `pherf` group with two Deployments under `groups/pherf/`. Both Deployments use the `Recreate` strategy so a pod template rollout starts a replacement pod only after the old pod terminates; pod deletion or eviction does not enforce that ordering (see "Lifecycle"). The controller Deployment `pherf-controller` runs one replica and mounts the persistent volume claim `data-pherf-controller-0` (`PX_K8S_STORAGE_CLASS`, `PX_K8S_VOLUME_GIB`) at `/var/lib/pherf/run` so frozen reports survive pod replacements and group stops, while the ClusterIP Service `pherf-controller` exposes `http-rest` on port 8780 and `http-agent` on port 8790. The agent Deployment `pherf-agent` runs `PX_PHERF_AGENT_COUNT` replicas; each agent takes `PHERF_AGENT_ID` from its pod name, reaches the controller through the Service at `http://pherf-controller:8790`, and reads `PHERF_ZOOKEEPER` from the `pherf-target` ConfigMap via `configMapKeyRef`. That ConfigMap is the only place in the rendered manifests holding the quorum: `zookeeper-0:<PX_PORT_ZOOKEEPER_CLIENT>` for the harness target, or `PX_PHERF_ZOOKEEPER` for the external target (whose render holds only the namespace, the two harness ConfigMaps, and `groups/pherf/`). Tier pods share the standard pod template with the `PX_PHERF_IMAGE_TAG` image, the role verb as container arguments, and a readiness-only probe; they keep the container name `px`, the security context, and Guaranteed resource requests, mount `px-env` (ignored by the pherf image), and inherit the daemon DNS search domains so bare daemon hostnames resolve. Because tier pods carry neither an explicit index label nor a pod-index label, the backend assigns replica indices for a Deployment role by sorting live pods first by pod name followed by Terminating pods, and `sb_list` reports instance `<i>` with the pod name as its identifier. During a replacement, instance 0 resolves to the live pod, and after a scale-down, removed pods occupy indices at and above the new replica count until termination finishes. A planned fault against an agent targets this positional index, which can move to a different pod after a replacement.

### Network, ports and DNS

Because every pod gets its own IP address, each role instance binds directly to the base port of each port family, and `ports.generated.env` contains only unindexed port variables. Each cluster daemon role is fronted by a headless Service (`clusterIP: None`, `publishNotReadyAddresses: true`) whose ports carry a protocol-prefixed name and matching `appProtocol` (`http-` for web, shuffle, and REST families; `tcp-` for all other families). No Service uses an external type, and no pod uses host ports or host networking. Peers still address one another by bare instance hostname (such as `zookeeper-0`, matching the existing configuration templates) because every pod receives a DNS search domain `<role>.<namespace>.svc.<PX_K8S_CLUSTER_DOMAIN>` for each headless Service. Supporting more than six DNS search domains alongside the pod-index label requires Kubernetes 1.28 or newer, which `sb_preflight` checks as the minimum cluster version.

From the host, operators and harness commands reach a pod only through a port-forward tunnel bound to `127.0.0.1`. When a caller requests an endpoint, `sb_endpoint` starts a detached `kubectl port-forward --address 127.0.0.1 pod/<pod> :<base port>` process and saves its log and state record (`tunnel-<scope>_<role>_<index>_<port>.tsv`, holding the PID, local port, pod UID, and scope) in the state directory. It waits up to 30 s for `Forwarding from 127.0.0.1:<port>` and returns `127.0.0.1` and that local port (exiting with code 4 on timeout, or code 1 if the process exits early or the pod is not running). Subsequent calls reuse an active tunnel for the same pod. When a controller replaces the pod, the old tunnel can no longer reach it: `kubectl` exits on the first failed connection attempt, and the next endpoint call stops the stale tunnel after seeing the pod UID change before opening a new one. `sb_endpoint_release` stops one tunnel, or all tunnels for the scope when passed `all` (which teardown runs first). Because the detached tunnel holds no file descriptors inherited from its caller, `px-cluster endpoint` returns immediately while the tunnel keeps running. Roles without a Service (`setup`, `client`, and `tooling`) expose no endpoints and cause `sb_endpoint` to return exit code 6.

The Distributed Pherf controller is the only workload fronted by a ClusterIP Service rather than a headless Service, giving agents a stable virtual address for the agent channel. No harness command contacts that Service from the host. `px-pherf` opens a tunnel via `sb_endpoint <scope> pherf-controller 0 rest` and passes its local port in `PF_API_PORT`, so `lib/fleet.sh` runs its curl script on the host against `127.0.0.1:<tunnel port>`; a tunnel that fails to open is reported as a cluster anomaly with exit code 3. The host `curl` binary must be version 7.76 or later for `--fail-with-body`. The `pherf-distributed` driver instead uses the driver contract primitives (`sb_exec`, `sb_copy_in`, `sb_copy_out`) to run the same curl script inside the controller pod. On Kubernetes, both callers wait for the target count of IDLE agents because pod-name agent IDs are not known in advance. `px-pherf stop` releases the tunnel after stopping the group, a failed `px-pherf start` does the same after stopping the group, and a full teardown releases every tunnel in the scope.

### Probes

Every cluster daemon container configures three probes: a startup probe running `healthcheck.sh live` with a 10 s period and failure threshold of 90 (matching the 900 s Compose `start_period`), a readiness probe running `healthcheck.sh ready` with a 5 s period, 15 s timeout, and failure threshold of 3 (matching the Compose healthcheck), and a liveness probe running `live` with a 10 s period, 15 s timeout, and failure threshold of `PX_K8S_MAX_PAUSE_S / 10 + 2`. A JVM pause up to `PX_K8S_MAX_PAUSE_S` does not trigger a container restart, whereas a longer pause causes the kubelet to restart the daemon (which does not happen on Compose). The setup Job and standalone Pods configure only the readiness probe, because a failed liveness probe on a non-restarting pod would permanently terminate it. Tier pods also configure only the readiness probe `/opt/pherf/healthcheck.sh <controller|agent>` with the Compose timings (5 s period, 6 s timeout, failure threshold 3); omitting a liveness probe keeps a controller restart from triggering kubelet restarts on agents whose channel closed.

### Lifecycle

* `sb_provision` validates every manifest in `manifests/` with `kubectl apply --dry-run=client -f` and applies the files in lexical name order only after every dry run passes; if any dry run fails, it returns exit code 1 without modifying the cluster. After applying, it waits until a pod exists for every instance in `services.tsv`. Passing a deployment directory rendered for a different cluster name than the target scope fails with exit code 2.
* `sb_teardown` deletes all StatefulSets, Jobs, and Pods matching the cluster label selector, plus Deployments when the recorded render includes the Distributed Pherf tier. When `keep_data` is 0, it also deletes persistent volume claims by label and verifies that no selected resources remain. When `keep_data` is 1, claims, ConfigMaps, Services, and the namespace stay intact for post-mortem diagnosis. `sb_scope_delete` deletes the namespace and waits for removal when the namespace carries the scope's cluster label; if it belongs to another owner, it is left untouched and the function returns exit code 1. Setting `PX_KEEP` preserves the namespace, so `px-cluster down` removes both volume claims and namespace while `px-cluster down --keep` keeps both.
* `sb_scale` validates and applies `10-env.yaml` and the target role's manifest after a client-side dry run, then waits for newly added pod ordinals to appear; on scale-down, the StatefulSet's claim retention policy deletes claims for removed ordinals automatically. Scaling an on-demand role in a stopped group updates only the rendered files on disk, taking effect when the group starts. For the tier's agent Deployment, `sb_scale` validates and applies `10-env.yaml` and then runs `kubectl scale deployment pherf-agent --replicas=<count>`; `px-pherf scale <count>` drives this through `px-cluster scale pherf-agent <count>` and then waits for the agents to become idle.
* `sb_group_start` validates and applies `groups/<group>/*.yaml` after a client-side dry run and waits for all roles in the group to become ready. `sb_group_stop` deletes the group's StatefulSets (and Deployments when the render includes the tier) while keeping their persistent volume claims so a later start reattaches the existing volume state, including the controller's claim. This keeps StatefulSet replica counts in the manifests aligned with topology counts, and every backend state transition is an `apply` of a rendered manifest, a resource `delete`, or scaling the agent Deployment.
* `sb_wait_ready` waits for every instance expected by the rendered topology, treating a pod not yet created by its controller as pending rather than absent. Any pod not expected by the current render (such as an excess ordinal terminating during a scale-down) is ignored once its controller starts deleting it so scale-down does not block on Terminating pods. The wait aborts immediately with exit code 3 on a non-zero container exit, a failed or evicted pod, an unrecoverable waiting reason (`CrashLoopBackOff`, `ErrImageNeverPull`, `ErrImagePull`, `ImagePullBackOff`, `InvalidImageName`, or `CreateContainerConfigError`), or any restart count increase during the wait. One `CreateContainerConfigError` case is treated as transient: when the container waiting message reports `failed to sync configmap cache`, the node authorizer has not yet recorded the binding between the newly scheduled pod and its node, and the kubelet retries startup automatically. The readiness barrier reads the waiting message and treats the pod as pending until the barrier timeout expires, reporting the latest message on timeout. Any other `CreateContainerConfigError` aborts the wait immediately with exit code 3. If a pod disappears or leaves that waiting state before the barrier reads its message, it is treated as pending and rechecked on the next poll.
* When a tier controller pod is deleted or evicted, termination can overlap with its replacement: the ReplicaSet creates the replacement immediately while the old pod can keep terminating for up to `PX_TIMEOUT_STOP`, and under a node-local StorageClass such as k3d's `local-path`, both pods on the same node can mount the ReadWriteOnce claim at once. The `Recreate` strategy does not prevent this because it serializes only template rollouts. A starting controller that finds `controller.lock` held retries every 500 ms for up to 150 s, logs one diagnostic line while waiting, and continues startup once the old controller releases the lock. The 150 s bound covers the default 120 s `PX_TIMEOUT_STOP` grace period (after which the kubelet forcibly kills the old pod) plus 30 s for forced termination and lock release. While waiting for the lock, the replacement stays unready and the readiness barrier waits without recording a restart. If the lock stays held for the full 150 s, the controller exits with code 2; setting `PX_TIMEOUT_STOP` above 120 s lets a terminating pod outlast that wait.

### Exec, logs and copies

`sb_exec` runs `kubectl exec -i POD -c px -- sh -c 'exec "$@"' px-exec CMD...`, passing `-t` only when standard input is a terminal. Running through the container shell yields exact exit codes 126 and 127 when a command is not executable or not found, and targeting a non-running pod returns exit code 125. `sb_logs` reads from the `px` container; `previous=1` retrieves logs from the previously terminated container directly (returning exit code 6 if none exists). `sb_copy_in` and `sb_copy_out` call `kubectl cp`, which runs `tar` inside the container and requires a running pod, unlike Compose.

### Faults and the drain-aware restart

* `sb_kill hard` and `sb_signal KILL` send SIGKILL to every child process of PID 1 inside the container. Because Linux ignores SIGKILL sent from inside a PID namespace to that namespace's init process, killing its children causes `tini` to exit with status 137, prompting the kubelet to restart the container in a StatefulSet pod. `sb_kill hard` returns only after the pod status reflects the kill (a higher restart count, a new pod, or a container that is no longer running) within `PX_TIMEOUT_STOP`. Failed pod listings are retried until that timeout expires; if the status never reflects the kill, the function exits with code 1 and reports the cause. Waiting for the status update is necessary because the kubelet reports a kill several seconds after it occurs, and an immediate drain-aware restart would otherwise see a stale ready status and drain the newly restarted container. `sb_signal TERM` sends SIGTERM to PID 1, which `tini` forwards to its child. All other signals go to the oldest `java` process through the shared signal script in `contract.sh`, with the same STOP and CONT verification as Compose.
* `sb_kill delete` first kills every child process of PID 1 (just like `sb_kill hard`) when the container is running, then runs `delete pod --wait=true` bounded by `PX_TIMEOUT_STOP` plus 30 s without `--force`. Deleting a pod directly without killing its children first would send SIGTERM to `tini` and trigger graceful JVM shutdown hooks instead of an abrupt crash. Waiting for deletion completes before the StatefulSet controller creates a replacement pod (with a new UID) so the new pod does not contend with the terminating pod for the persistent volume claim (`OnDelete` defers template updates, not pod recreation after deletion). A deleted standalone Pod is not recreated, matching Compose.
* `sb_restart_drain` runs the HBase region mover inside `tooling 0` (so the saved region list file survives target pod deletion and recreation), targeting the pod's hostname (registered in ZooKeeper) and base rpc port. When the target instance is ready, it unloads regions, runs `delete pod --wait`, waits for a replacement pod with a new UID, waits for readiness (returning exit code 4 on timeout), and reloads regions. When the instance is not ready, drain and rebalance are skipped, but the pod is still deleted so `OnDelete` picks up any updated StatefulSet template: deleting a running pod is logged as the stop phase, while deleting a pod with no running container marks stop as skip and logs deletion under start. If `tooling 0` is absent, the function fails with exit code 2.

### Evidence

`sb_restart_count` adds the container's current Kubernetes restart count to the cumulative count stored for that role and index in the local restart table; whenever a pod is recreated with a new UID, the table increments the cumulative count by one and preserves the prior total, keeping rows for deleted pods. `sb_termination_reason current` reports the active termination state (or the last termination state while waiting in backoff to restart), while `previous` inspects the prior termination state and returns exit code 6 if none exists. Kubernetes `OOMKilled` maps to `oom` and an evicted pod maps to `evicted`. `sb_oom_killed` checks both current and previous states and then inspects the pod's events (`get events --field-selector involvedObject.name=<pod>`): a reason of `OOMKilling` or `OOMKilled`, or a message containing `OOMKilled`, indicates an out-of-memory kill. `sb_sample_resources` queries `kubectl top --containers` for the `px` container; because the Kubernetes Metrics API does not report network or block I/O counters, those four columns are emitted as empty fields (unknown rather than 0), and an unavailable Metrics API returns exit code
5. While a workload runs, `px-run` aborts with exit code 3 if any instance's restart count increases or a container terminates unexpectedly. Because the kubelet restarts a terminated container immediately, the instance is often `running` again by the time `px-run` inspects it; when the restart count has increased, `px-run` records the `previous` container termination state in the run record and manifest anomaly block (such as `killed` with exit code 137 after SIGKILL, or `oom`). Cluster health checks also compare live restart counts against run snapshots and save the previous container log of every restarted or OOM-killed instance into `logs/instance/<role>-<index>.previous.log`.

### Images

`sb_image_ref` prints the image reference from the pod spec and the resolved image ID from container status. For local image references, `sb_image_present` checks that every cluster node already holds every local image required by the rendered deployment (pods using local tags never pull remotely), matching image names even when the container runtime prepends a registry hostname. An image referenced by immutable digest is treated as present with the digest itself as its image ID: the kubelet pulls it from the registry on demand, and any pull failure surfaces as `ErrImagePull`, aborting the readiness barrier with exit code 3. `sb_image_build`, `sb_image_base_digest`, and `sb_image_push` all return exit code 5 on Kubernetes: container images are built and pushed through the Compose backend, while `px-k3d import` loads local images into a local k3d cluster.

### The preflight

`scripts/preflight-k8s.sh` implements preflight checks for the Kubernetes backend, called by `px-cluster up`, `scale`, and role-group starts via `px_preflight_script`. It takes the same options and returns the same exit codes as `scripts/preflight.sh` (0 when the deployment fits, 1 when the cluster fails to respond or a required metric cannot be measured, 2 on usage error, 3 when a preflight check rejects the target, and 5 when the client is rejected), sharing common helpers in `lib/preflight.sh`. In the fast phase, it emits the check rows returned by `sb_preflight`:

| Row | Fails when |
|---|---|
| `engine_binary`, `engine_responsive`, `engine_version` | No client, no reply, or API below 1.28. |
| `client_version` | The `kubectl` client is below `PX_KUBECTL_MIN_VERSION`, naming both versions. |
| `engine_credentials` | The client lacks permission to create StatefulSets or exec into pods. |
| `deployment_absent` | Another harness namespace is on the target, or workloads are in its own. |
| `storage_class` | `PX_K8S_STORAGE_CLASS` is unset, or the named StorageClass does not exist. |
| `pull_secret` | `PX_K8S_PULL_SECRET` is set, and no such secret exists in the namespace. |
| `mesh_injector` | The render includes the mesh overlay, and the target lacks its Istio injector. |
| `trace_store` | Never. On `px-k3d` the store directory check refuses a bad directory with exit code 2. |
| `trace_secret` | Off `px-k3d`, the render mounts a store Secret, and `PX_K8S_TRACE_SECRET` is unset or no such Secret is in the namespace. |
| `engine_memory`, `engine_cpus`, `node_memory`, `node_cpus` | Never; emits selected node figures. |
| `quota:<class>` | Never; reports the hard limit and usage of each ResourceQuota and resource. |

Capacity rows report total allocatable memory and CPU millicores across nodes matching `PX_K8S_NODE_SELECTOR`, plus allocatable memory and CPU millicores of the largest single selected node (on `px-k3d`, where every node reports full engine capacity, `node_cpus` gives the engine processor count used by `cluster.resources`). Each quota row reports one ResourceQuota object and one tracked resource (memory, cpu, pods, claims, or storage).

When `px-k3d check` recognizes the target context, the fast phase appends its `k3d_binary` and `k3d_version` rows (rejecting versions below `PX_K3D_MIN_VERSION` with exit code 3 and naming both versions). Any `k3d-*` context not created by `px-k3d` fails `k3d_cluster` with exit code 3: because every k3d node reports the full container engine memory as allocatable, only the host budget in `k3d_memory_fit` stops a multi-node k3d deployment from overcommitting host memory. The memory phase sums `requests.tsv` across all workloads (including on-demand role groups) and emits `memory_fit` (total memory requests vs `engine_memory`), `pod_fit` (largest single pod vs `node_memory`), `cpu_fit` (total CPU requests vs `engine_cpus`; `PX_PREFLIGHT_MIN_CPUS` does not apply because container CPU requests are explicit), one `quota_fit:<class>` row per quota row (total demand vs hard limit minus current usage, or vs the full hard limit when rechecking a running deployment with `--phase memory`), `k3d_memory_fit` for `px-k3d` clusters (demand vs engine memory from `px-k3d check` minus 4 GiB host headroom and `PX_K3S_ALLOWANCE_MIB`, failing with exit code 2 if a local target lacks that variable), and `disk_free`. Each fit row formats its detail as `<demand> against <limit>: <what>`, and a failing `memory_fit` also lists per-workload requests.

### Target files

A cluster target file holds environment and placement settings for one external Kubernetes cluster. The operator passes its path through `PX_K8S_TARGET` (via `-e` or the environment), so every harness command accepts it without a dedicated flag. The configuration loader reads the target file in its own stage right after `--config` files and before `docker/env/local.env`: command-line overrides, environment variables, and `--config` files override the target file, while the target file overrides `local.env`, plug-in defaults, run-class settings, `k8s.env`, and baseline defaults. A path inside the repository working tree fails with exit code 2 (target files keep cluster details outside the repo), a missing target file fails with exit code 6, and setting `PX_K8S_TARGET` only in `local.env` or a lower stage fails with exit code 2 (except in the cluster record, which stores flattened settings from the bring-up target file). No target files are committed: `k8s/env` holds only `k8s.env` and `k3d.env`, where `k3d.env` is the default local target replaced by an external target file.

| Key | Required | Grammar | Reaches |
|---|---|---|---|
| `PX_K8S_TARGET` | | A path outside the working tree | The loader stage that reads this file. |
| `PX_K8S_CONTEXT` | yes | No whitespace and no `\|` | `--context` on every call and the scope ID. |
| `PX_CLUSTER_ID` | no | A valid DNS label segment | The target namespace `<prefix>-<cluster>`. |
| `PX_PROJECT_PREFIX` | no | A valid DNS label part | The target namespace `<prefix>-<cluster>`. |
| `PX_K8S_STORAGE_CLASS` | yes | A valid DNS name | `storageClassName` and `get storageclass`. |
| `PX_K8S_REGISTRY` | remote | `host[:port][/path]`, see below | Every image and the push target. |
| `PX_K8S_PULL_SECRET` | no | A valid DNS name | `imagePullSecrets` on every pod, `get secret`. |
| `PX_K8S_NODE_SELECTOR` | no | `key=value[,key=value]` | `nodeSelector` and `get nodes -l`. |
| `PX_K8S_TOLERATIONS` | no | `key[=value]:Effect[,...]` | `tolerations` on every pod. |
| `PX_K8S_DEDICATED_NODES` | no, 0 | 0 or 1 | The quiet-host state of a run, described below. |
| `PX_K8S_MESH` | no, 0 | 0 or 1 | The service mesh overlay. |
| `PX_K8S_MESH_CORE` | no, 0 | 0 or 1 | Enrolls the core pods of the overlay in the mesh. |
| `PX_K8S_TRACE_SECRET` | no | A valid DNS name | The store Secret of the trace server, see below. |

Each toleration effect must be `NoSchedule`, `PreferNoSchedule`, or `NoExecute`; `key=value` matches a taint with that exact value (`operator: Equal`), while `key` alone matches any value for that key (`operator: Exists`). Any value violating its grammar fails with exit code 2 and names the offending key. Any other `PX_*` variable in a target file is read as ordinary harness configuration. For example:

```sh
# ~/targets/perf-east.env, outside the repository
PX_K8S_CONTEXT=perf-east
PX_K8S_STORAGE_CLASS=gp3
PX_K8S_REGISTRY=registry.example.com/phoenix-harness
PX_K8S_PULL_SECRET=harness-pull
PX_K8S_NODE_SELECTOR=pool=phoenix-perf
PX_K8S_TOLERATIONS=dedicated=phoenix:NoSchedule
PX_K8S_DEDICATED_NODES=1
```

### Remote images and promotion

When `PX_K8S_REGISTRY` is set, manifest rendering rewrites every container image reference to an immutable digest `<registry>/<repository>@sha256:<digest>` with pull policy `IfNotPresent`, reading digests from `PX_K8S_IMAGE_DIGESTS` (comma-separated `<local ref>=sha256:<64 hex>` entries). A remote render without a digest for `PX_IMAGE_TAG` fails with exit code 2 and points the operator to `px-cluster push BUNDLE`:

```sh
D="$(px-cluster push <run-id> --class measurement --config dev/harness/docker/env/host-24g.env \
  -e PX_K8S_TARGET="$HOME/targets/perf-east.env")"
px-cluster up "$D"
```

Outputs in this document that need no cluster (renders and dry-run preflight rows) are from real runs; live outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology with remote target identifiers (context, namespace, StorageClass, registry, and node names) substituted for local values. Outputs align tab separated columns with spaces and wrap long rows for display. Promoting a Compose smoke validation bundle emits:

```text
The push refers to repository [registry.example.com/phoenix-harness/px-harness]
...
hbase-2.6.7-hadoop-3.4.3-profile-2.6: digest: sha256:debc4255fbb1ba3c76e5... size: 3904
... INFO  px-cluster: pushed
registry.example.com/phoenix-harness/px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6 as
sha256:debc4255fbb1ba3c76e50ac8ec7b85488e59d1c0f859abbb04c2a82751cdcda3
... INFO  manifests.gen.sh: rendered 12 instances for cluster default in namespace px-default,
class measurement: 15616 MiB of container limits, 0 MiB of them on demand, into
.../phoenix-harness/deploy-k8s/push-20261127T093947Z-i91l
engine_binary      ok  /usr/local/bin/kubectl
engine_responsive  ok  API server ... on context perf-east
...
pull_secret  ok  the pull secret harness-pull is in px-default
...
memory_fit  ok  15616 MiB (15.25 GiB) against ...: the memory requests and the allocatable
memory of the selected nodes
...
... INFO  px-cluster: provisioning cluster default in scope perf-east/px-default from
.../phoenix-harness/deploy-k8s/push-20261127T093947Z-i91l
...
role          index  ready  elapsed_ms
...
```

The source bundle always comes from a validation run, while `--class` selects the run class for the rendered target deployment, which `px-cluster up "$D"` then reads from `$D/render.env` along with the backend, target, and host sizing settings.

`px-cluster push` promotes the exact container images verified in a passing validation run. It requires a bundle passing `px-bundle validate` with `run.class` set to `validation` and a `run.result` that maps to exit code 0 (`PASS`, `SKIP`, or `ADVISORY`, meaning no check failed: timing verdicts are advisory, and checks without a source such as `query_errors` or `driver.rpc_calls` report `SKIP`), exiting 1 otherwise or 6 if the bundle does not exist, whose recorded image references are local tags each mapped to a single `sha256` digest. Each bundle digest is either a local image ID or, for a run on `px-k3d`, the configuration digest reported by the kubelet, which `sb_image_push` resolves to the unique local image whose descriptor carries that digest. For each image, it calls `sb_image_push` on the Compose backend to push that local image to `<PX_K8S_REGISTRY>/<repository>:<tag>`, checks that the registry stores the pushed image under its local ID (exiting 1 without rendering on mismatch while keeping the created local tag for inspection), removes that temporary local tag unless it is the image's only name or already referenced an image before the push, renders the target deployment manifests with `PX_K8S_IMAGE_DIGESTS` set to the resulting registry digests into `$PX_OUT/deploy-k8s/push-<run id>`, prints that path to stdout, and logs an INFO line to stderr per pushed image (noting any mapped configuration digest). In `-n` dry-run mode, `px-cluster push` does not query the container engine, so plan rows show the bundle digests directly and an INFO line notes this. Because push and its render ignore any local cluster record, an active local cluster neither affects the promoted render nor has its own deployment directory touched; `render.env` saves the digests so later scaling on the promoted cluster needs no repeated digest settings. The command never logs in to a registry, builds an image, invokes `kubectl`, or creates a Kubernetes secret. `PX_K8S_REGISTRY` must be lowercase with a hostname containing `.`, a port, or `localhost`; anything else exits with code 2 during both manifest rendering and `px-cluster push` before pushing, because the container engine treats a single-word prefix like `myname` as a Docker Hub account.

Image promotion requires the container engine to use the containerd image store, where the local image ID matches the registry manifest digest. Under the classic overlay2 store, the local image ID is the config JSON digest, which never matches a registry manifest digest and causes promotion to fail with exit code 1. Live promotion of a k3d run bundle to a loopback registry under the containerd store verified that the registry digest matches the digest in the rendered deployment.

### The mesh overlay

When `PX_K8S_MESH=1` is set, the manifest generator applies `k8s/overlays/mesh` after rendering the base manifests: the namespace gets label `istio-injection: "enabled"`, and every pod in the core group (cluster daemons plus `client` and `tooling`) gets annotation `sidecar.istio.io/inject: "false"`, or `"true"` when `PX_K8S_MESH_CORE=1` is also set. Because an injection-enabled namespace injects a sidecar into any unannotated pod, setting `"false"` keeps core cluster pods outside the mesh by default, and the setup Job always keeps its opt-out annotation. Nothing else changes, so a mesh render differs from a flat render only by those metadata lines. Both flags default to 0 in `k8s.env`, keeping renders flat unless explicitly enabled by a target. The Distributed Pherf tier is the primary mesh group: when the overlay is active, both tier Deployment pod templates receive `sidecar.istio.io/inject: "true"` automatically regardless of `PX_K8S_MESH_CORE`.

When a deployment is rendered with `PX_K8S_MESH=1`, the `mesh_injector` preflight row rejects with exit code 3 any target cluster lacking a mutating webhook named `namespace.sidecar-injector.istio.io` (the default-revision Istio sidecar injector that acts on the `istio-injection` label). This check ensures that a result bundle never claims a service mesh that was absent during the run; to proceed, the operator must either install the mesh or render without `PX_K8S_MESH=1`. When this check succeeds, every result bundle produced on that cluster records the injector webhook in `kubernetes.mesh` (`docs/bundle-format.md`), whereas bundles from flat deployments omit that field. The pinned tool and runtime versions are aligned accordingly: k3s v1.37.2 (`PX_K3S_IMAGE`), k3d 5.9.0, and Istio 1.32.0, which requires Kubernetes 1.33 or later.

### The trace server on Kubernetes

A traced render writes `manifests/2N-traceserver.yaml` like every cluster role, with the headless Service and the StatefulSet of the trace server. The store URL reaches only the trace server pod, and the topology record in `px-env` never holds it. The store directory reaches the pod as a Secret volume, mounted read only at `/var/lib/px/trace-store` with `defaultMode` 0440. The pod spec gives the pod group as `fsGroup`, so the trace server can read the files. Only the trace server pod mounts the Secret, and only when the render has the site flag. The Secret has one source on each target.

* On a `px-k3d` cluster the harness makes the Secret `px-trace-store` from `PX_TRACE_STORE_CONF` at each provision. It sends the document through a pipe to `kubectl apply --server-side`, so no argument, file, or log holds the data, and it labels the Secret with the cluster label. A dry run checks the Secret before the namespace applies. The preflight repeats the store directory checks, writes the `trace_store` row, and writes a `host_base64` row for the `base64` tool that encodes the files. A teardown that keeps the namespace removes the Secret with the ConfigMaps and the Services by label.
* On another cluster the operator imports the Secret from the same directory and names it with `PX_K8S_TRACE_SECRET`, which needs `PX_TRACE=1` and `PX_TRACE_STORE_URL`. The harness never reads the Secret data. The preflight finds the Secret by name and writes the `trace_secret` row, and a teardown never deletes it. `PX_TRACE_STORE_CONF` on such a cluster fails with exit code 2, and `PX_K8S_TRACE_SECRET` fails with exit code 2 on a `px-k3d` cluster and on Compose. To import the directory `DIR`, run this command against the prepared namespace:

```sh
kubectl --context CONTEXT -n NAMESPACE create secret generic NAME --from-file=DIR/
```

The UI is reachable from the host only through the port forward tunnel of `sb_endpoint`, and `px-cluster endpoint traceserver 0 http` exits 6 on a cluster with `PX_TRACE_UI=0`. The ingest port uses the `http-` port name, because it takes OTLP over HTTP. The trace server pod is a core pod, so the mesh overlay keeps it outside the mesh unless `PX_K8S_MESH_CORE=1`, which enrolls the trace server together with every pod that sends it spans. The harness adds no egress rule, so a target with a restrictive network policy must let the trace server pod reach an external store.

### The local cluster: px-k3d

`bin/px-k3d` creates, imports images into, checks, and deletes the local k3d cluster for the target context, defaulting to `k3d-px` (set in `k8s/env/k3d.env`, loaded after operator config files and before the cluster record); the k3d cluster name is the context with the `k3d-` prefix stripped. The command invokes `k3d` through its resolved absolute path in `_PXD_K3D`, searching `PATH` then `/opt/homebrew/bin`, `/usr/local/bin`, and `/usr/bin`.

* Every `k3d` call receives both helper image pins from `docker/versions.env` via `K3D_IMAGE_LOADBALANCER` (`PX_K3D_LOADBALANCER_IMAGE`, the service load balancer) and `K3D_IMAGE_TOOLS` (`PX_K3D_TOOLS_IMAGE`, the tools node used by `create` and `import`), so the container engine pulls each helper by its pinned digest instead of `<repository>:<k3d version>`. Each pin must match `<repository>:<tag>@sha256:<64 hex>`, where the digest is the image index for the tag; a malformed value makes `create` and `import` exit with code 2 before calling `k3d`, while `delete` starts no helper container and proceeds normally. Re-pin either helper image in `versions.local.env`.
* `create [--class validation|measurement] [--agents N]` rejects with exit code 2 any `PX_K3S_IMAGE` pin not matching `k3s(:<tag>)?@sha256:<64 hex>` (in `docker/versions.env`), and rejects with exit code 3 an existing Compose cluster record on the host, a k3d version below `PX_K3D_MIN_VERSION`, an existing k3d cluster with the target name, or another local `px-k3d` state record (unless `PX_FORCE=1` marks it stale). On creation failure or timeout, it deletes any partial cluster left by k3d (which the pre-creation gate confirmed did not exist beforehand) and removes the state record; if cleanup fails, the state record is kept so a later `px-k3d delete` can remove it. It runs `k3d cluster create px` with `--image <pin> --servers 1 --agents <N>`, `--api-port 127.0.0.1:6550`, `--k3s-arg --disable=traefik@server:* ...`, `--kubeconfig-update-default --kubeconfig-switch-context=false`, and `--wait --timeout <s>`. Measurement uses 0 agents, disables servicelb (`--k3s-arg --disable=servicelb@server:*`), and publishes no host ports; validation uses N agents (0 to 9, default 2), keeps servicelb, and maps `127.0.0.1:8081:80@loadbalancer`. Every published port binds only to `127.0.0.1`, and the active kubeconfig context stays unchanged.
* `import [IMAGE...]` runs `k3d image import -c px <image>` for each local image tag, defaulting to every image required by the active configuration: `PX_IMAGE_TAG`, plus `PX_PHERF_IMAGE_TAG` when `PX_PHERF=1`. `px-cluster build --backend k8s` runs this import automatically after building the images. No registry is created and no image is pushed.
* `check` runs before `create` without needing a state record. It emits `k3d_binary`, `k3d_version`, `k3d_helpers`, and `engine_memory` check rows, binding the Compose backend only to read the container engine memory figure. `k3d_helpers` reports `ok` when both helper pin tags match the installed k3d version, `warn` with re-pinning guidance on version mismatch (skew never fails the check), and `fail` (exit code 3) if a helper pin lacks a digest.
* `delete` exits with code 3 if an active Kubernetes scope is still recorded for the target context; otherwise it deletes the k3d cluster and removes its state record.

`$(px_state_dir)/px-k3d/scope-<context>.tsv` (storing `scope` and `created_at`) records every cluster created by `px-k3d`. Both `delete` and `import` check this record before calling `k3d`: without a record for the target context, they return exit code 6 without invoking `k3d`, so `px-k3d` never deletes a cluster it did not create. A context not using the k3d naming convention (such as a remote cluster) returns exit code 6 for every subcommand except `create`, which rejects it with exit code 2. One-cluster-per-host applies both ways: `px-k3d create` fails if a Compose scope record exists, and `px-cluster up` on Compose fails with exit code 3 if a `px-k3d` state record exists. Exit codes: 0 on success, 1 if `k3d` fails or is missing, 2 on usage error or a pin lacking a digest, 3 on pre-creation gate or version floor rejection, 4 on timeout, and 6 when no `px-k3d` cluster is recorded for the context during `delete` or `import`.

### Dedicated nodes and the end of a measurement

Because CPU load on the operator's workstation does not reflect load on Kubernetes worker nodes, `px-run` replaces the local quiet-host check with a dedicated-node check on remote Kubernetes targets. Setting `PX_K8S_DEDICATED_NODES=1` records state `dedicated` with no contamination so measurement timing verdicts stay authoritative. Without that flag, a run requiring a quiet host (`PX_REQUIRE_QUIET_HOST`, default 1 in measurement) exits with code 2 before `prepare`; when a quiet host is not required, the run records state `undeclared` with `dedicated-node` contamination, demoting timing verdicts to `ADVISORY` while keeping count verdicts authoritative. For a local cluster created by `px-k3d` (identified by a `px-k3d` state record for the context), worker nodes run as containers inside the local container engine, so `px-run` runs the local quiet-host check just as on Compose, with the same `PX_QUIET_HOST_WAIT_S` wait, exit 4 refusal when busy, and `quiet` record rows. A quiet local `px-k3d` cluster adds no `dedicated-node` contamination, so its timing verdicts stay authoritative within its own sizing digest; `PX_K8S_DEDICATED_NODES` has no effect on a local k3d cluster. Across all backends, a measurement run whose telemetry shows a resource shortfall (or lacks evidence to check one) receives the `sizing` contamination cause after the workload finishes (see `cluster.resources` in `docs/bundle-format.md`); on Kubernetes, this checks every non-RegionServer container against its CPU limit, so a Pherf agent saturating its 375m limit on `px-k3d` demotes timing verdicts to `ADVISORY`. Both the workstation sleep inhibitor and the cluster health monitor run on Kubernetes just as on Compose.

Test runs leave the cluster up on completion. On Kubernetes, `px-cluster down` deletes the harness namespace created by `px-cluster up` in either run class while leaving the k3d cluster running for reuse. To tear down the k3d cluster as well, target it by label: `px-cluster down --label k3d.cluster=px` deletes the harness namespace and then calls `px-k3d delete` for cluster `px` (returning exit code 6 and leaving other resources untouched if `px-k3d` has no record of it).

### Live cluster verification

Testing against a live k3d cluster verifies behaviors that mock `kubectl` cannot exercise: the pinned k3s image digest, `--k3s-arg` node filters and loopback bindings for `--api-port` and `-p`, actual k3s memory overhead against `PX_K3S_ALLOWANCE_MIB`, resolved image IDs after image import, live port-forward tunnel creation and teardown on pod restart, OOM kill events, DNS search domain resolution, the pod-index label, probe timing, the shared PVC mounted by the setup Job, `kubectl cp`, resource metrics sampling, and drain-aware restarts. Running against a live cluster established several runtime behaviors that mocks do not capture:

* Across a three-node validation cluster, the node containers use about 780 MiB when idle and up to 2210 MiB above pod working sets under load, so `k3d.env` sets `PX_K3S_ALLOWANCE_MIB=2304`. With that allowance reserved, the 24001 MiB reference engine admits 17601 MiB on `px-k3d` (engine memory minus 4096 MiB host headroom minus the allowance). With `docker/env/host-24g.env`, the default three DataNodes and three RegionServers (15616 MiB, either run class) fit with 1985 MiB to spare. Five RegionServers (`-e PX_RS_COUNT=5`, 19712 MiB) do not fit. The Distributed Pherf tier does not fit beside the default topology, even with one agent (18176 MiB). It needs `docker/env/host-48g.env` on a 48 GiB engine.
* After `px-k3d import`, the kubelet reports the image config digest as the container's image ID rather than the manifest digest used by containerd's local image store, so a Kubernetes run bundle records a digest that does not match any local image ID; `px-cluster push` maps it back to the local image through the `config.digest` annotation on the image descriptor.
* A cgroup out-of-memory kill sets the container termination reason to `OOMKilled` with exit code 137, while k3s emits neither an `OOMKilling` nor an `OOMKilled` pod event, leaving container termination state as the only evidence of the kill.
* At 250 millicores per GiB, the 125-millicore tooling pod takes 45 to 50 s to launch the region mover JVM, giving a total drain-aware restart time of about 130 to 170 s, which the 230 s Kubernetes recovery bound covers.

Follow-up live passes on k3d verified Compose parity, full measurement teardown, the Distributed Pherf tier and its mesh role group on Kubernetes, service mesh integration, and image promotion against a live registry. The multi-node checks also ran on a local three-node k3d cluster (see "Multi-node proof"); running those checks on dedicated hardware with resource quotas and operator-prepared namespaces remains a follow-up.

### Multi-node proof

The multi-node proof exercises the Kubernetes backend across both run classes on a multi-node cluster. Because the initial target covers Docker Compose and k3d, this proof ran on a local three-node k3d cluster, while execution on an operator-provisioned cluster of dedicated hardware nodes remains a follow-up. This section is the runbook for that dedicated-hardware pass: the commands to run, the evidence to collect, and the pass criteria for each check. Multi-node behaviors that do not need a live cluster are covered by fake-backed multi-node tests in `test/run-tests.sh`, including preflight resource summation across three nodes, node selectors, tolerations, image pull secrets, and image digests on every pod in a remote manifest render with the Distributed Pherf tier, external tier rendering for a remote target, image promotion for both images, and the three-node placement map recorded in a run bundle. The local k3d pass extends that coverage to the live Kubernetes scheduler, kubelet, and node-local storage provisioner across three k3d nodes. Dedicated hardware is still required to verify kubelet registry image pulls, network-attached dynamic storage provisioning, independent node clocks, cross-node networking, and physical node capacity and taints.

The pass checks five core properties, each with its own evidence and acceptance rule:

1. **Digest resolution.** Check `kubernetes.registry_digests` in each run bundle and `PX_K8S_IMAGE_DIGESTS` in `render.env` of the promoted deployment directory. Every pod image reference must have the form `<registry>/<repository>@sha256:<d>`, its resolved digest must equal `<d>`, and `<d>` must match the digest recorded for that repository during promotion.
2. **Storage binding.** Check the persistent volume claims carrying the cluster label. Every claim in the rendered deployment must reach `Bound` under the StorageClass named by `PX_K8S_STORAGE_CLASS`.
3. **Anti-affinity placement.** Check the node column of `px-cluster status` and `kubernetes.placement` in each run bundle. DataNodes must span `min(count, selected nodes)` distinct nodes, RegionServers must span the same number of distinct nodes, and every pod must run on a node matching the node selector.
4. **Cross-node start skew.** Check `status.json` in the controller bundle, the fleet verdicts in the run bundle, and `kubernetes.placement`. Agents participating in each workload step must span at least two distinct nodes, every step must record `skewMs` of at most 50, and `pherf.fleet.start_skew` must report PASS.
5. **Clean namespace teardown.** Check cluster-labeled resources and claims, persistent volumes linked to the namespace, and client host state. After `px-cluster down` finishes, no Kubernetes object or persistent volume claim may carry the cluster label, no persistent volume may stay bound to a claim in the namespace, no port-forward tunnel process may remain running, and no local cluster record may remain on disk.

Across the pass, the verification covers these requirements:

* Both run classes: all five checks pass in both validation and measurement.
* Placement: every pod runs on a node matching `PX_K8S_NODE_SELECTOR` and satisfies the cross-node spread in check 3.
* Remote images: check 1 passes and the readiness barrier finishes without `ErrImagePull`.
* Dedicated nodes: a measurement run bundle records `{"state":"dedicated","tags":[]}` for `quiet_host`, while repeating the same measurement run with `PX_K8S_DEDICATED_NODES=0` fails with exit code 2.
* Faults: an unscheduled pod deletion outside the harness aborts the active run with exit code 3, while a drain-aware restart of each RegionServer exits 0 and leaves the replacement pod hosting at least as many regions as before the restart.
* Distributed Pherf tier: the controller serves an identical frozen report after its pod is deleted and replaced, and `px-pherf scale` converges to the requested agent replica count with each agent identified by its pod name.
* External quorum: a controller run targeting an external ZooKeeper quorum outside the harness finishes with status `COMPLETE`, and the merged count for every histogram key equals the sum of its per-slot counts.

#### The local pass

The local pass ran on a single host with 24 GiB of container engine memory against a validation-shape `px-k3d` cluster (one server node and two agent nodes), using only harness commands while keeping `kubectl` read-only. That pass ran before the current sizing: at the time the measurement table did not fit a 24 GiB engine and the measurement shape of `px-k3d` is a single node, so the measurement runs used the same three-node cluster with a now-retired 24 GiB sizing override, two DataNodes, two RegionServers, and `PX_YARN=0`. Those bundles carried the `sizing` and `dedicated-node` contamination tags, making their timing verdicts `ADVISORY`. Today the host file sets the sizing of both run classes. With `docker/env/host-24g.env`, the default topology of three DataNodes and three RegionServers (15616 MiB) fits the 17601 MiB `px-k3d` budget of a 24 GiB engine. A sizing departure or a quiet local `px-k3d` cluster adds neither contamination tag. The local pass confirmed:

* Check 2 across all deployments: every cluster-labeled claim reached `Bound` on `local-path`, and each claim's persistent volume sat on the same node as the pod mounting it.
* Check 3 across both run classes: three DataNodes and three RegionServers spread across three distinct nodes in validation, two of each spread across two distinct nodes in measurement, two Pherf agents landed on two distinct nodes, and a restrictive node selector (`node-role.kubernetes.io/control-plane`) confined all pods to the single matching node.
* Check 4 across both run classes: agents ran on two distinct nodes, peak `skewMs` was 47 in validation and 26 in measurement, `pherf.fleet.start_skew` reported PASS, and the histogram counter merge had zero discrepancies.
* Check 5 after each deployment: teardown removed the namespace, left no labeled objects or bound persistent volumes, and left no port-forward tunnel or cluster record on disk.
* A drain-aware RegionServer restart succeeded both standalone and during an active run (`cluster.restart` and `cluster.recovery` both reported PASS within the Kubernetes recovery bound); scaling from two agents down to one and back to two converged cleanly; the counter merge succeeded against the harness ZooKeeper ensemble; and setting `PX_K8S_DEDICATED_NODES=1` on `px-k3d` left the local quiet-host record unchanged.

Check 1 did not run locally because `px-k3d` configures no container registry for its nodes. Its push path was verified in an earlier live pass that promoted a k3d bundle to a loopback registry, and its manifest-rendering path is covered by the fake-backed tests. Neither the external pod deletion during an active run nor the controller pod deletion ran locally because `kubectl` was kept read-only. Also, because all nodes in a local k3d cluster share one kernel clock, disk, and bridge network while reporting full container engine memory, the local pass cannot test independent node clocks, network-attached storage, or per-node resource limits.

#### What remains for dedicated hardware

The follow-up pass runs the commands below on dedicated multi-node hardware to verify what a local k3d cluster cannot exercise:

* Check 1 and remote image pulls: the kubelet pulls every container image from the registry by immutable digest, the resolved digest matches the digest recorded during promotion, and the readiness barrier finishes with no `ErrImagePull`.
* Check 2 on a network-attached StorageClass: every claim binds cleanly and reattaches when a replacement pod schedules onto a different worker node.
* Check 3 under physical per-node capacity limits and real node taints: pod scheduling confirms that configured tolerations and anti-affinity rules take effect.
* Check 4 across independently clocked nodes: start skew stays within bounds across multiple workload steps.
* Check 5 with an operator-prepared namespace and a `Retain` reclaim policy: the namespace and its image pull secret survive teardown while all harness resources are removed.
* Both run classes on dedicated nodes: the cluster hosts the default topology alongside the Distributed Pherf tier in each run class, producing authoritative timing verdicts in measurement and exercising the `quota_fit` preflight rows.
* Dedicated-node enforcement: a measurement run with `cluster.resources` PASS records `{"state":"dedicated","tags":[]}`, and fails with exit code 2 when `PX_K8S_DEDICATED_NODES=0` is set.
* Fault handling: an external pod deletion aborts the active run with exit code 3, and a drain-aware restart of each RegionServer completes cleanly.
* Tier resilience: a replacement controller pod can schedule onto a different worker node and serve its frozen report.
* External quorum execution: the Distributed Pherf tier completes a run against a ZooKeeper quorum deployed outside the harness.

#### What the operator provides

* A Kubernetes cluster on API version 1.28 or later, accessible through its own kubeconfig context, with at least three schedulable worker nodes matching a single node selector and carrying the taint tolerated by the cluster target file. Selected nodes must run no other workloads during the pass, matching `PX_K8S_DEDICATED_NODES=1`.
* Enough allocatable memory and CPU across the selected nodes to host both the default topology and the Distributed Pherf tier. The pass uses `docker/env/host-24g.env`. Preflight reports the exact demands: 15616 MiB of memory and 3813 millicores of CPU for the default topology in either run class, 19712 MiB and 4813 millicores with the tier of two agents, and enough capacity on every selected node to fit the largest individual pod, the 2048 MiB RegionServer.
* A StorageClass that dynamically provisions persistent volumes on demand, a container registry that worker nodes can pull from and the build host can push to with its own credentials, and an operator-prepared namespace `px-multi` carrying label `px.harness.cluster=multi` and holding the image pull secret (the harness never creates a secret).
* Client permissions in `px-multi` to create StatefulSets, Deployments, Jobs, Pods, Services, ConfigMaps, and persistent volume claims, and to exec into and port-forward to pods.
* A build host with the Compose backend using the containerd image store (see "Remote images and promotion"), `kubectl` 1.28 or later, `jq`, and `curl` 7.76 or later.
* For the external quorum check, an independently deployed Phoenix cluster outside the harness whose ZooKeeper ensemble, HBase Master, and RegionServers register hostnames resolvable and reachable from pods in `px-multi`, running a Phoenix release compatible with the client in the pherf image.

#### The commands

Run all commands below from the repository root. Setting the cluster ID to `multi` targets namespace `px-multi`; exporting `PX_CLUSTER_ID` and `PX_K8S_TARGET` upfront avoids passing `--cluster` and `-e PX_K8S_TARGET` on every command, and once a cluster is up, its cluster record supplies the backend and run class. `kubectl` is read-only everywhere except step 8, which triggers an unscheduled pod deletion outside the harness. Because this runbook has not yet run on dedicated hardware, each step states its acceptance criterion; the dedicated-hardware pass record captures the actual outputs.

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_CLUSTER_ID=multi PX_K8S_TARGET="$HOME/targets/perf-multi.env"
CTX=perf-multi                             # kubeconfig context for observation
OUT="$HOME/multi-pass"; mkdir -p "$OUT"    # session rows from the pass
```

1. Create the cluster target file outside the working tree; the repository never stores a target file.

   ```sh
   # $HOME/targets/perf-multi.env, outside the repository
   PX_K8S_CONTEXT=perf-multi
   PX_K8S_STORAGE_CLASS=gp3
   PX_K8S_REGISTRY=registry.example.com/phoenix-harness
   PX_K8S_PULL_SECRET=harness-pull
   PX_K8S_NODE_SELECTOR=pool=phoenix-perf
   PX_K8S_TOLERATIONS=dedicated=phoenix:NoSchedule
   PX_K8S_DEDICATED_NODES=1
   ```

2. Check the resolved configuration and its origins, then run the fast preflight phase against the target cluster.

   ```sh
   px-cluster config 'PX_K8S_*' --backend k8s
   dev/harness/scripts/preflight-k8s.sh --phase fast
   ```

   ```text
   PX_K8S_CLUSTER_DOMAIN     cluster.local                         backend:k8s
   PX_K8S_CONTEXT            perf-multi                            target
   PX_K8S_CPU_MILLI_PER_GIB  250                                   backend:k8s
   PX_K8S_DEDICATED_NODES    1                                     target
   PX_K8S_MAX_PAUSE_S        120                                   backend:k8s
   PX_K8S_MESH               0                                     backend:k8s
   PX_K8S_MESH_CORE          0                                     backend:k8s
   PX_K8S_NODE_SELECTOR      pool=phoenix-perf                     target
   PX_K8S_PULL_SECRET        harness-pull                          target
   PX_K8S_REGISTRY           registry.example.com/phoenix-harness  target
   PX_K8S_STORAGE_CLASS      gp3                                   target
   PX_K8S_TARGET             .../targets/perf-multi.env            environment
   PX_K8S_TOLERATIONS        dedicated=phoenix:NoSchedule          target
   PX_K8S_VOLUME_GIB         10                                    backend:k8s
   engine_binary       ok  /usr/local/bin/kubectl
   engine_responsive   ok  API server ... on context perf-multi
   engine_version      ok  ...
   client_version      ok  kubectl v1.36.1, floor 1.28
   engine_credentials  ok  the client may create the workloads
   deployment_absent   ok  the namespace px-multi holds no workload: the operator prepared it
   storage_class       ok  the StorageClass gp3 exists
   pull_secret         ok  the pull secret harness-pull is in px-multi
   engine_memory       ok  ... bytes allocatable on the selected nodes
   engine_cpus         ok  ... millicores (... processors) allocatable on the selected nodes
   node_memory         ok  ... bytes allocatable on the largest selected node
   node_cpus           ok  ... millicores allocatable on the largest selected node
   port_availability   ok  no pod publishes a port on a host
   ```

   Every setting defined in the target file must report origin `target`, and every fast preflight row must report `ok`, including `storage_class` for `gp3`, `pull_secret` for `harness-pull` in `px-multi`, and `deployment_absent` for the operator-prepared namespace.

3. Build both container images and produce a passing validation run bundle on the build host's Compose backend. Starting with `px-pherf start` brings up the Distributed Pherf tier alongside the cluster so each bundle's cluster snapshot captures both images.

   ```sh
   px-cluster build -e PX_PHERF=1
   px-pherf start --config dev/harness/docker/env/host-24g.env --class validation
   px-suite functional | tee "$OUT/compose-functional.tsv"
   px-cluster down
   B0="$(awk -F '\t' '$4 == "0" && $7 != "" { print $7; exit }' "$OUT/compose-functional.tsv")"
   tail -n +2 "$B0/cluster/images.tsv" | cut -f 3,4 | sort -u
   ```

   ```text
   ...
   ... INFO  px-pherf: the tier runs: one controller and 2 IDLE agents
   ...
   1  schema   SKIP      0  44646  the verdicts of this test reach SKIP
   .../runs/20261127T112004Z-e31t
   2  client   SKIP      0  43182  the verdicts of this test reach SKIP
   .../runs/20261127T112049Z-i71c
   3  recover  SKIP      0  64691  the verdicts of this test reach SKIP
   .../runs/20261127T112133Z-m01k
   4  pherf    ADVISORY  0  38008  the verdicts of this test reach ADVISORY  .../runs/...
   result  ADVISORY  0  .../phoenix-harness/sessions/20261127T112003Z-lq1d
   ...
   ... INFO  px-cluster: cluster multi is down
   px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6  sha256:debc4255fbb1ba3c76e5...
   px-pherf:hbase-2.6.7-profile-2.6                 sha256:c35c9f7207998f2f58de...
   ```

   With `host-24g.env`, the cluster and the tier of two agents total 19712 MiB, which fits the 19905 MiB Compose budget of a 24 GiB engine with 193 MiB to spare. On a build host with a 48 GiB engine, pass `--config dev/harness/docker/env/host-48g.env` instead. The host file of the build host affects only the cluster that generates the source bundle. `px-cluster push` reads only the image digests from that bundle, and it renders the target with the host file that it gets. `B0` selects the first bundle with exit code 0 (PASS, SKIP, or ADVISORY), which are the outcomes accepted by image promotion. Its `cluster/images.tsv` must list both the harness image and the pherf image, each with a single image ID. This example takes the source bundle from Compose, but `px-cluster push` also maps the config digest from a `px-k3d` run back to its local image, so a k3d bundle works as well.

4. Promote both images to the remote registry and render the validation deployment (three DataNodes and three RegionServers by default). The rendered directory saves the resolved digests so later commands do not need to repeat them.

   ```sh
   D="$(px-cluster push "$B0" --class validation -e PX_PHERF=1 \
     --config dev/harness/docker/env/host-24g.env)"
   grep '^PX_K8S_IMAGE_DIGESTS=' "$D/render.env"
   ```

   ```text
   ...
   ... INFO  px-cluster: pushed
   registry.example.com/phoenix-harness/px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6 as
   sha256:debc4255fbb1ba3c76e50ac8ec7b85488e59d1c0f859abbb04c2a82751cdcda3
   ...
   ... INFO  px-cluster: pushed
   registry.example.com/phoenix-harness/px-pherf:hbase-2.6.7-profile-2.6 as
   sha256:c35c9f7207998f2f58dec6285855f7db537f0409dc6f71cba72fda630f5d7f85
   ... INFO  manifests.gen.sh: rendered 15 instances for cluster multi in namespace px-multi, class
   validation: 19712 MiB of container limits, 4096 MiB of them on demand, into
   .../phoenix-harness/deploy-k8s/push-20261127T112004Z-e31t
   PX_K8S_IMAGE_DIGESTS='px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6=sha256:debc4255fbb1...,
   px-pherf:hbase-2.6.7-profile-2.6=sha256:c35c9f720799...'
   ```

   The push logs one `INFO` line per image with its target registry reference and digest, and `render.env` records one digest per repository.

5. Run the dry-run preflight against the promoted deployment directory, then bring up the cluster. `$D/render.env` supplies the backend, run class, target, and host sizing.

   ```sh
   px-cluster up "$D" -n
   px-cluster up "$D"
   ```

   ```text
   plan         image      sb_image_present
   .../phoenix-harness/deploy-k8s/push-20261127T112004Z-e31t
   plan         preflight  .../scripts/preflight-k8s.sh --deployment .../push-20261127T112004Z-e31t
   plan         scope      sb_scope_create multi
   plan         provision  sb_provision <scope> .../deploy-k8s/push-20261127T112004Z-e31t 900
   plan         ready      sb_wait_ready <scope> 600
   cluster      ok         cluster multi has no record
   one_cluster  ok         the k8s backend shares no engine with px-k3d
   image        ok         the host holds every image that .../deploy-k8s/push-20261127T112004Z-e31t
   names
   ...
   memory:regionserver  ok  3 x 2048 MiB = 6144 MiB, 1500 millicores
   ...
   memory:pherf-agent  ok  2 x 1536 MiB = 3072 MiB, 750 millicores
   memory_fit          ok  19712 MiB (19.25 GiB) against ...: the memory requests and the
   allocatable memory of the selected nodes
   pod_fit  ok  2048 MiB (2.00 GiB) against ...: the largest pod regionserver and the largest
   selected node
   cpu_fit  ok  4813 millicores against ... millicores: the CPU requests and the allocatable CPU of
   the selected nodes
   disk_free  ok  ... free under .../phoenix-harness on the host, 4096 MiB required
   result  ok  0  multi
   ...
   ... INFO  px-cluster: provisioning cluster multi in scope perf-multi/px-multi from
   .../phoenix-harness/deploy-k8s/push-20261127T112004Z-e31t
   ...
   role          index  ready  elapsed_ms
   ...
   regionserver  2      ready  81038
   ...
   ```

   Preflight must report `ok` for `memory_fit`, `pod_fit`, `cpu_fit`, and every `quota_fit:` row when a ResourceQuota exists in the namespace, ending with `result ok 0 multi`. Because preflight checks aggregate resource totals rather than per-node bin-packing, a pod that does not fit on any single node stays `Pending` until the readiness barrier times out with exit code 4.

6. Check pod placement and persistent volume claim binding on the running cluster.

   ```sh
   px-cluster status | awk 'NR > 1 { print $1, $NF }' | sort | uniq -c
   kubectl --context "$CTX" get nodes -l pool=phoenix-perf -o name
   kubectl --context "$CTX" --namespace px-multi get pvc -l px.harness.cluster=multi \
     -o custom-columns=CLAIM:.metadata.name,PHASE:.status.phase,CLASS:.spec.storageClassName
   ```

   ```text
      1 client worker-2
      1 datanode worker-1
      1 datanode worker-2
      1 datanode worker-3
      1 hbase-master worker-3
      1 namenode worker-3
      1 regionserver worker-1
      1 regionserver worker-2
      1 regionserver worker-3
      1 setup worker-3
      1 tooling worker-1
      1 zookeeper worker-1
   node/worker-1
   node/worker-2
   node/worker-3
   CLAIM                PHASE   CLASS
   data-datanode-0      Bound   gp3
   data-datanode-1      Bound   gp3
   data-datanode-2      Bound   gp3
   ...
   tmp-zookeeper-0      Bound   gp3
   ```

   Each DataNode and each RegionServer must land on a distinct selected node, and every persistent volume claim must be `Bound` under `gp3`. Because role anti-affinity is a scheduling preference rather than a hard constraint, tight capacity on one node can cause the scheduler to place two pods of the same role on one node; any co-location fails the placement check, and the pass record should document each selected node's allocatable capacity.

7. Run the validation suites, save their session rows, and check image digest resolution in a bundle from the functional session.

   ```sh
   px-suite smoke | tee "$OUT/smoke.tsv"
   px-suite functional | tee "$OUT/functional.tsv"
   B="$(awk -F '\t' '$2 == "schema" { print $7 }' "$OUT/functional.tsv")"
   jq -r '.kubernetes.registry_digests[] | .image_ref + " " + .digest' "$B/manifest.json"
   ```

   ```text
   ...
   1  sql     SKIP  0  112799  the verdicts of this test reach SKIP  .../runs/20261127T181443Z-061d
   2  client  SKIP  0  80325   the verdicts of this test reach SKIP  .../runs/20261127T181636Z-061c
   result  SKIP  0  .../phoenix-harness/sessions/20261127T181441Z-dh14
   ...
   1  schema   SKIP      0  107378  the verdicts of this test reach SKIP
   .../runs/20261127T181826Z-271g
   2  client   SKIP      0  104782  the verdicts of this test reach SKIP
   .../runs/20261127T182013Z-hu1a
   3  recover  SKIP      0  137921  the verdicts of this test reach SKIP
   .../runs/20261127T182158Z-dh1n
   4  pherf    ADVISORY  0  110762  the verdicts of this test reach ADVISORY  .../runs/...
   result  ADVISORY  0  .../phoenix-harness/sessions/20261127T181824Z-cn1b
   ...
   registry.example.com/phoenix-harness/px-harness@sha256:debc4255fbb1... sha256:debc4255fbb1...
   ```

   Every recorded image reference must have the form `<registry>/<repository>@sha256:<d>`, its resolved digest must equal `<d>`, and `<d>` must match the digest recorded for that repository in `$D/render.env` in step 4.

8. Run the fault-injection and rolling-restart checks. First perform a drain-aware restart of each RegionServer, checking its hosted region count before and after the restart over the loopback endpoint tunnel. Because JMX `regionCount` lags behind region reassignment, `settled` polls until two readings 10 s apart agree:

   ```sh
   regions() {
     curl -fsS "http://127.0.0.1:$(px-cluster endpoint regionserver "$1" http |
       cut -f2)/jmx?qry=Hadoop:service=HBase,name=RegionServer,sub=Server" |
       jq '.beans[0].regionCount'
   }
   settled() {
     a="$(regions "$1")"; sleep 10; b="$(regions "$1")"
     while [ "$a" != "$b" ]; do a=$b; sleep 10; b="$(regions "$1")"; done
     echo "$b"
   }
   for i in 0 1 2; do
     before="$(regions "$i")"
     px-cluster restart regionserver "$i"
     echo "regionserver-$i: $before -> $(settled "$i")"
   done
   ```

   ```text
   ... INFO  px-cluster: recorded planned restart regionserver/0 in
   .../phoenix-harness/state/planned-perf-multi_px-multi.tsv
   ...
   phase      status  elapsed_ms
   drain      ok      49871
   stop       ok      1702
   start      ok      81
   ready      ok      23466
   rebalance  ok      48210
   regionserver-0: 15 -> 15
   ...
   phase      status  elapsed_ms
   drain      ok      51992
   stop       ok      1777
   start      ok      77
   ready      ok      22831
   rebalance  ok      49991
   regionserver-1: 16 -> 16
   ...
   regionserver-2: 16 -> 16
   ```

   Each restart must exit 0, and each RegionServer's settled region count must be at least its pre-restart count.

   Next, run a scheduled RegionServer restart inside an active test run, then delete a pod outside the harness from a second shell while a test is in its run phase:

   ```sh
   RUN="$(px-run psql --disrupt 'phase:steady@script,restart,regionserver,1' -- \
     --prepare dev/harness/suites/sql/functional-schema.sql \
     dev/harness/suites/sql/functional-query.sql)"
   px-bundle verdicts "$RUN" 'cluster.re*'
   px-suite functional --skip recover
   # second shell, while the pherf test runs:
   kubectl --context "$CTX" --namespace px-multi delete pod regionserver-2 --wait=false
   px-cluster ready
   ```

   ```text
   ... INFO  px-run: run 20261127T183341Z-la19 in .../phoenix-harness/runs/20261127T183341Z-la19
   ...
   ... INFO  px-run: disruption 1: restart regionserver/1 (no argument)
   ...
   ... INFO  px-run: disruption 1: regionserver/1 recovered, mttr 141.700 s
   ...
   ... INFO  px-run: run 20261127T183341Z-la19 ends at SKIP (exit 0, ok)
   cluster.restart   PASS  count  0 instances changed with no planned action;
   restart.unplanned.max=0
   cluster.recovery  PASS  none   1 disruptions recovered; 1 restart regionserver/1: mttr 141.700 s;
   recovery.seconds.max=230
   ... INFO  px-suite: session 20261127T183724Z-as1l in .../phoenix-harness/sessions/...
   ...
   1  schema  SKIP   0  107014  the verdicts of this test reach SKIP  .../runs/20261127T183725Z-n31b
   2  client  SKIP   0  104251  the verdicts of this test reach SKIP  .../runs/20261127T183912Z-ok2g
   3  pherf   ERROR  3  61308   exit 3 (anomaly), messages in .../tests/pherf/stderr.log
   .../runs/...
   result  ERROR  3  .../phoenix-harness/sessions/20261127T183724Z-as1l
   ... INFO  px-suite: session 20261127T183724Z-as1l ends at ERROR: 0 pass, 2 skip, 0 advisory,
   0 fail, 1 error (exit 3, anomaly)
   pod "regionserver-2" deleted from px-multi namespace
   role          index  ready  elapsed_ms
   ...
   regionserver  2      ready  52114
   ...
   ```

   Both `cluster.restart` and `cluster.recovery` must report PASS against the 230 s Kubernetes recovery bound in `k8s/env/k8s.env`, with the measured `mttr_seconds` recorded in the pass record. The suite session interrupted by the external pod deletion must exit 3, and the interrupted pherf bundle manifest must record `anomaly.aborted` as true. Under a node-local StorageClass, the replacement pod returns to the node holding its existing persistent volume claim; under a network-attached StorageClass, it may schedule onto a different node.

9. Run the Distributed Pherf tier against the harness ZooKeeper ensemble, keep the tier running after completion, and inspect start skew, agent node placement, and fleet verdicts.

   ```sh
   px-pherf run fleet-rules --keep | tee "$OUT/rules.tsv"
   B="$(awk -F '\t' '$2 == "rules" { print $7 }' "$OUT/rules.tsv")"
   C="$B/drivers/pherf-distributed/controller"
   jq -c '.steps[] | {index, skewMs, agents: [.slots[].agent]}' "$C/status.json"
   jq -r '.kubernetes.placement[] | select(.role == "pherf-agent") | .pod + " " + .node' \
     "$B/manifest.json"
   px-bundle verdicts "$B" 'pherf.fleet.*'
   ```

   ```text
   ...
   1  rules  ADVISORY  0  254518  the verdicts of this test reach ADVISORY
   .../runs/20261127T184308Z-n63g
   result  ADVISORY  0  .../phoenix-harness/sessions/20261127T184306Z-m52d
   ... INFO  px-suite: session 20261127T184306Z-m52d ends at ADVISORY: 0 pass, 0 skip, 1 advisory,
   0 fail, 0 error (exit 0, ok)
   ... INFO  px-pherf: what run brought up stays for a diagnosis: run px-pherf stop or px-cluster
   down
   {"index":0,"skewMs":47,"agents":["pherf-agent-9d69c8c4f-dkhhf","pherf-agent-9d69c8c4f-g6pzw"]}
   pherf-agent-9d69c8c4f-dkhhf worker-1
   pherf-agent-9d69c8c4f-g6pzw worker-2
   pherf.fleet.start_skew  PASS  duration  highest start skew at most 47 ms (step 0), within the 50
   ms bound
   pherf.fleet.telemetry  PASS  count  the held counts of 2 completed slots equal the counts that
   their agents reported; the merged histograms hold the sums of the held counts
   pherf.fleet.agents  PASS  count  run COMPLETE with 2 slots done
   ```

   Agents participating in each step must run on at least two distinct nodes, every `skewMs` must be at most 50, and `pherf.fleet.start_skew`, `pherf.fleet.telemetry`, and `pherf.fleet.agents` must all report PASS. The telemetry verdict also checks the histogram counter merge: a PASS detail ends with `the merged histograms hold the sums of the held counts`, while a FAIL detail names the key whose merged count diverges from the sum of its per-slot counts. Because validation demotes a failing start-skew verdict to `ADVISORY`, check `skewMs` directly. Also, because the agent Deployment uses preferred rather than required pod anti-affinity on `kubernetes.io/hostname`, both agents can still land on the same node; if that happens, cycle the replica count on the retained tier (`px-pherf scale 1` then `px-pherf scale 2`) and repeat the step until the sample spans two nodes. Once a cross-node sample is recorded, delete the controller pod, wait for its replacement to become ready, and verify that the replacement serves a report byte-identical to the one saved in the bundle. Unlike a single-node k3d cluster, a network-attached StorageClass lets the replacement controller pod schedule onto a different worker node.

   ```sh
   row="$(awk -F '\t' '$1 == "run" && $3 != "" { r = $2 " " $3 } END { print r }' \
     "$B/drivers/pherf-distributed/tests.tsv")"
   tid=${row% *} rid=${row#* }
   px-cluster kill pherf-controller 0 --mode delete && px-cluster ready pherf-controller
   port="$(px-cluster endpoint pherf-controller 0 rest | cut -f2)"
   curl -fsS "http://127.0.0.1:$port/v1/tests/$tid/runs/$rid/report" |
     cmp - "$B/drivers/pherf-distributed/report.json" && echo 'report identical'
   ```

   ```text
   ... INFO  px-cluster: recorded planned kill pherf-controller/0 in
   .../phoenix-harness/state/planned-perf-multi_px-multi.tsv
   ...
   role              index  ready  elapsed_ms
   pherf-controller  0      ready  18342
   report identical
   ```

10. Tear down the validation cluster and verify that all harness resources and local state records are gone.

    ```sh
    px-cluster down
    kubectl --context "$CTX" --namespace px-multi get all,pvc,configmap -l px.harness.cluster=multi
    pv='{range .items[?(@.spec.claimRef.namespace=="px-multi")]}'
    kubectl --context "$CTX" get pv -o "jsonpath=$pv{.metadata.name} {.status.phase}{\"\\n\"}{end}"
    pgrep -fl 'port-forward' || echo 'no tunnel'
    px-cluster status
    ```

    ```text
    statefulset.apps "datanode" deleted from px-multi namespace
    ...
    persistentvolumeclaim "tmp-zookeeper-0" deleted from px-multi namespace
    ... INFO  px-cluster: cluster multi is down
    No resources found in px-multi namespace.
    no tunnel
    ... ERROR px-cluster: no cluster multi is recorded: run px-cluster up, or name another with
    --cluster
    ... ERROR px-cluster: status ends (exit 6, no such object)
    ```

    `px-cluster down` must exit 0, `kubectl` must report no cluster-labeled resources in `px-multi` and no persistent volumes bound to claims in that namespace, no port-forward tunnel process may remain running, and `px-cluster status` must exit 6 reporting `no cluster multi is recorded`. Because the operator created `px-multi` in advance, the namespace and its image pull secret remain intact. When the StorageClass uses a `Retain` reclaim policy, retained persistent volumes move to `Released`; because the harness never deletes persistent volumes directly, the operator cleans up released volumes out of band. Invoking `down` without `--label` removes only the harness deployment resources.

11. Promote and provision a measurement-class deployment, then run the measurement checks. Sizing and topology match the validation deployment; the run class changes only the collectors, the quiet-host check, and the authority of timing verdicts. Declaring dedicated nodes in the target file keeps timing verdicts authoritative; running without that declaration fails before the prepare phase.

    ```sh
    D="$(px-cluster push "$B0" --class measurement -e PX_PHERF=1 \
      --config dev/harness/docker/env/host-24g.env)"
    px-cluster up "$D" -n
    px-cluster up "$D"
    px-cluster status | awk 'NR > 1 { print $1, $NF }' | sort | uniq -c
    px-suite smoke | tee "$OUT/measurement-smoke.tsv"
    B="$(awk -F '\t' '$2 == "sql" { print $7 }' "$OUT/measurement-smoke.tsv")"
    jq -c '.quiet_host' "$B/manifest.json"
    px-run psql -e PX_K8S_DEDICATED_NODES=0 -- dev/harness/suites/sql/smoke-query.sql
    px-pherf run fleet | tee "$OUT/fleet.tsv"
    ```

    ```text
    ...
    ... INFO  manifests.gen.sh: rendered 15 instances for cluster multi in namespace px-multi, class
    measurement: 19712 MiB of container limits, 4096 MiB of them on demand, into
    .../phoenix-harness/deploy-k8s/push-20261127T112004Z-e31t
    ...
    memory:regionserver  ok  3 x 2048 MiB = 6144 MiB, 1500 millicores
    memory:client-0      ok  1 x 2048 MiB = 2048 MiB, 500 millicores
    ...
    result  ok  0  multi
    ...
       1 client worker-3
       1 datanode worker-1
       1 datanode worker-2
       1 datanode worker-3
       1 hbase-master worker-1
       1 namenode worker-3
       1 regionserver worker-1
       1 regionserver worker-2
       1 regionserver worker-3
       1 setup worker-3
       1 tooling worker-2
       1 zookeeper worker-2
    ...
    1  sql     SKIP  0  147744  the verdicts of this test reach SKIP  .../runs/20261127T185144Z-fk19
    2  client  SKIP  0  134353  the verdicts of this test reach SKIP  .../runs/20261127T185412Z-jy1k
    result  SKIP  0  .../phoenix-harness/sessions/20261127T185142Z-qd1y
    ...
    {"state":"dedicated","tags":[]}
    ... INFO  px-run: run 20261127T185651Z-e32t in .../phoenix-harness/runs/20261127T185651Z-e32t
    ...
    ... INFO  px-run: verb validate ended with exit 0, code 0
    ... ERROR px-run: the run requires a quiet host, and the target declares no dedicated nodes: set
    PX_K8S_DEDICATED_NODES=1 in the target file, or PX_REQUIRE_QUIET_HOST=0
    ...
    ... WARN  px-run: the workload did not run to its end: the host is not proven quiet
    ... INFO  px-run: run 20261127T185651Z-e32t ends at ERROR (exit 2, usage)
    ...
    ```

    Fleet session rows are omitted above because timing verdicts are authoritative on dedicated nodes, while the local-pass measurement bundles carried contamination tags and do not represent that output.

    The bundle's `quiet_host` record must equal `{"state":"dedicated","tags":[]}`, and running `px-run` with `PX_K8S_DEDICATED_NODES=0` must fail with exit code 2 before the prepare phase. Query the bundles from the `fleet` session as in step 9 to confirm that the two agents ran on two distinct nodes and every fleet verdict reported PASS. Because `px-pherf run` stops the tier it started, repeat the checks from steps 6, 7, and 10 for the measurement deployment.

12. Run the Distributed Pherf tier against an external ZooKeeper quorum. Because the scope gate blocks provisioning a standalone tier while another harness deployment exists on the target context, run this step after step 11 tears down the measurement cluster.

    ```sh
    Q=zk1.multi.invalid:2181,zk2.multi.invalid:2181,zk3.multi.invalid:2181
    DG="$(sed -n "s/^PX_K8S_IMAGE_DIGESTS='\(.*\)'$/\1/p" "$D/render.env")"
    px-pherf run fleet-rules --backend k8s --class validation -e PX_PHERF_TARGET=external \
      --config dev/harness/docker/env/host-24g.env -e PX_PHERF_ZOOKEEPER="$Q" \
      -e PX_K8S_IMAGE_DIGESTS="$DG" | tee "$OUT/external.tsv"
    R="${PX_OUT:-$HOME/phoenix-harness}/deploy-k8s/multi"
    grep -rl zk1.multi.invalid "$R/manifests" "$R/groups"
    ```

    ```text
    ... INFO  manifests.gen.sh: rendered 3 instances for cluster multi in namespace px-multi, class
    validation: 4096 MiB of container limits, 4096 MiB of them on demand, into
    .../phoenix-harness/deploy-k8s/multi
    ...
    1  rules  ADVISORY  0  249192  the verdicts of this test reach ADVISORY  .../runs/...
    result  ADVISORY  0  .../phoenix-harness/sessions/20261127T191339Z-mb2e
    ... INFO  px-suite: session 20261127T191339Z-mb2e ends at ADVISORY: 0 pass, 0 skip, 1 advisory,
    0 fail, 0 error (exit 0, ok)
    ... INFO  px-pherf: run ends, so the cluster that it brought up comes down
    ... INFO  px-cluster: cluster multi is down
    .../phoenix-harness/deploy-k8s/multi/groups/pherf/50-pherf-target.yaml
    ```

    `Q` is the external cluster's ZooKeeper quorum (using reserved `.invalid` hostnames here so no production quorum is checked into the repository). Because a target with a container registry references every image by digest, `DG` passes the digests saved in `$D/render.env` during step 11; omitting them fails rendering with exit code 2 and points to `px-cluster push BUNDLE`. Query the bundle as in step 9 to verify that the controller run reaches `COMPLETE`, every slot reports `DONE`, and `pherf.fleet.telemetry` reports PASS. In the rendered manifests, the quorum address appears only in `groups/pherf/50-pherf-target.yaml`, and `$R/render.env` records it as a configuration setting. Under external target mode, `pherf.tables` reports `SKIP` because the tables created by `px_rules_schema.sql` stay on the external cluster for the operator to drop after the pass. Because `px-pherf run` tears down the standalone deployment it brought up, repeat the teardown checks from step 10 once the run ends.

For each step, record the command, exit code, wall-clock duration, and supporting evidence files in the pass record.
