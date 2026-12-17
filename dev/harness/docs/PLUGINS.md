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

# Plug-ins

Plug-ins extend the harness without modifying its core scripts. Each plug-in lives in a single directory containing a `plugin.env` manifest and the files that manifest references. A plug-in can provide six types of extensions: validation suites, a workload driver, configuration overlays, JVM options and heap sizes, test datasets, and metric or diagnostic collectors. `plugins/example` is a worked example covering all six. The [Write a plug-in](#write-a-plug-in) walkthrough at the end of this document builds a minimal plug-in from scratch, checks it offline, and runs it once.

Compatibility is tracked by `PB_CONTRACT_VERSION` in `lib/bundle.sh` (currently 1, shared with the driver contract). Any change to manifest keys, hook interfaces, or exit codes bumps this version.

## Layout

```text
<plug-in>/
  plugin.env          the manifest, required
  driver.sh           a six-verb driver, when PX_PLUGIN_DRIVER names it
  hooks/<name>        one executable per registered hook
  checks/<name>       executable check scripts, run by suites/check-cluster.sh
  ...                 any file that a hook or the driver reads
```

The enclosing directory name is the plug-in id. Every path declared in the manifest resolves relative to the plug-in directory and must stay inside it.

## Discovery and enablement

Plug-in discovery checks two places in order:

1. Every subdirectory of `$PX_HOME/plugins` containing a `plugin.env` file. This default location is always scanned.
2. Every directory listed in the colon-separated `PX_PLUGIN_DIRS` variable. Each entry points directly to a plug-in directory containing `plugin.env`, allowing external plug-ins to live outside the harness tree.

Discovery alone does not enable any plug-in. Plug-ins are enabled explicitly through `PX_PLUGINS`, a space-separated list of plug-in ids that defaults to empty. Because plug-ins can change role sizes, JVM options, and thresholds, a directory sitting on disk must never affect a run unless requested. Enabled plug-ins apply in the exact order listed in `PX_PLUGINS`.

Container images include only enabled plug-ins. During staging, `scripts/stage-artifacts.sh` copies the files of each enabled plug-in into `plugins/<id>/` in the build context, and the Dockerfile copies `plugins/` to `/opt/px/plugins`. When no plug-in is enabled, `plugins/` in the build context is empty so an image carries only the plug-ins configured when it was built.

The harness exits with code 2 (naming the directory and reason) if a `plugin.env` manifest is malformed, two plug-ins declare the same id, a plug-in id matches a built-in driver name, an id in `PX_PLUGINS` was not discovered, or an entry in `PX_PLUGIN_DIRS` lacks `plugin.env`.

## plugin.env

The manifest uses the standard harness configuration syntax: `KEY=VALUE` lines, comments, and blank lines. Because the harness parses the file as plain text instead of sourcing it in a shell, a manifest cannot execute commands and every value is treated as a literal string.

| Key | Required | Value |
|---|---|---|
| `PX_PLUGIN_ID` | yes | Plug-in id (`^[a-z][a-z0-9-]{0,31}$`) equal to the directory name. |
| `PX_PLUGIN_CONTRACT` | yes | Contract version implemented by the plug-in, which must be `1`. |
| `PX_PLUGIN_DRIVER` | no | Relative path to a six-verb workload driver script. |
| `PX_PLUGIN_HOOKS` | no | Space-separated list of registered hooks from the nine hook names. |
| `PX_<KEY>_HEAP_MIB` | no | JVM heap allocation for the specified role, in MiB. |
| `PX_<KEY>_MEM_MIB` | no | Container memory limit for the specified role, in MiB. |
| `PX_<KEY>_DIRECT_MIB` | no | JVM direct memory limit for the specified role, in MiB. |
| `PX_<KEY>_JVM_OPTS` | no | Role JVM options appended after the base options of the harness. |

In the role-scoped keys above, `<KEY>` must match a role key of the host files: `ZK`, `NN`, `SNN`, `DN`, `RM`, `NM`, `JHS`, `MASTER`, `RS`, `CLIENT`, `TOOLING`, or `SETUP`. Unknown role keys are rejected. `SNN` and the YARN keys (`RM`, `NM`, `JHS`) configure optional roles not rendered in the default topology (`PX_SNN=1` enables the Secondary NameNode; `PX_YARN=1` enables YARN), so sizing entries for them have no effect when those roles are disabled.

`PX_PLUGIN_HOOKS` may appear on multiple lines, with each line appending its hook names to the list so long declarations stay readable. Repeating any other key fails with exit code 2.

A manifest missing `PX_PLUGIN_ID` or `PX_PLUGIN_CONTRACT` fails with `<dir>/plugin.env lacks <key>`. Any contract version other than 1 fails with `plug-in <id> implements contract <n>, this harness implements 1`. Listing a hook in `PX_PLUGIN_HOOKS` without an executable `hooks/<name>` is rejected; files under `hooks/` not listed in `PX_PLUGIN_HOOKS` are never run.

**Heap allocation and JVM options.** Memory sizing and JVM option keys from enabled plug-ins form a precedence stage in the configuration loader between `local.env` and run-class defaults. Explicit operator settings win over this stage: the process environment or `-e`, `--config` files, the cluster record, and `local.env`. The host file (`docker/env/host-24g.env` or `docker/env/host-48g.env`) loads at the `--config` stage or from `local.env` and sets every memory value of every role. A host file value therefore wins over a plug-in memory value. A plug-in memory value applies only to a name that the host sizing of the operator leaves unset, and it is then a sizing departure. JVM option keys have no such limit. Values from this stage record origin `plugin:<id>` in `px-cluster config`. Because they use the standard sizing variable names, host preflight sums them alongside every other role limit so a plug-in cannot push total memory past engine capacity. Role limits apply to every instance of the role, so a larger `PX_RS_MEM_MIB` on the default topology of three DataNodes and three RegionServers counts three times. With `host-24g.env`, the default limits of 15616 MiB leave 4289 MiB of headroom in the 19905 MiB budget, so raising each RegionServer by 1536 MiB fails preflight with exit code 3. Any plug-in sizing value that departs from the run class or the host file is recorded in `PX_SIZING_OVERRIDES`, and the sizing record and its digest capture the resulting cluster shape. `PX_<KEY>_JVM_OPTS` applies to every instance of that role after base image options and before the `jvm-opts` hook. Putting a heap, direct memory, or container sizing flag in `PX_<KEY>_JVM_OPTS` aborts rendering with exit code 2 because memory sizes must be set through the sizing variables. Disallowed patterns across all renderers are `-Xms*`, `-Xmx*`, `-Xmn*`, `-XX:MaxDirectMemorySize*`, `-XX:MaxRAM*` (including `-XX:MaxRAMPercentage`), `-XX:MaxHeapSize*`, `-XX:InitialHeapSize*`, `-XX:MinHeapSize*`, `-XX:InitialRAM*`, and `-XX:MinRAM*`. The same restriction applies to lines emitted by the `jvm-opts` hook.

## Hooks

A hook is an executable file at `hooks/<name>` in an enabled plug-in, registered in `PX_PLUGIN_HOOKS`. At each lifecycle call site, the harness runs the hook once per enabled plug-in that registers it, in `PX_PLUGINS` order. Each hook runs with:

* working directory set to the plug-in directory;
* `PX_PLUGIN_ID`, `PX_PLUGIN_DIR` (absolute path to the plug-in directory), and `PX_HOOK` (the active hook name);
* `PX_HOOK_OUT`, a pre-created output directory for the hook's files;
* `PX_RECORD_SOURCE=plugin:<id>`, tagging any records the hook writes;
* `PX_HOME`, `PX_OUT`, active configuration variables, and any call-site environment variables listed below;
* a timeout of `PX_TIMEOUT_VERB`, or `PX_TIMEOUT_FETCH` for `fetch-data`.

`PX_HOOK_OUT` resolves to `<base>/plugins/<id>`, where `<base>` is the output root of the call site: `$PX_RUN_DIR` during a run (or a temporary staging directory for `thresholds`), the deployment directory during render, or the session directory for `suites`. During a run, `px-run` copies the deployment's `plugins/` directory into `cluster/plugins/` inside the bundle. After each hook call, the harness appends `ts_ms hook status elapsed_ms` to `<base>/plugins/<id>/hooks.tsv` (and uses hook name `check` for each check script run by `suites/check-cluster.sh`). Like drivers, hooks must interact with the cluster only through the substrate contract: they must never call a container runtime or Kubernetes CLI directly, and the self-test scans `plugins/` for forbidden tool names. Because `sb_exec` forwards standard input to the remote command, any hook calling it inside a loop that reads from standard input must redirect the call's input from `/dev/null`.

Render hooks, `suites`, and `thresholds` write into a temporary staging directory passed as `PX_HOOK_OUT`. Afterward, the harness moves that directory to `<deployment dir>/plugins/<id>` (for render hooks) or copies its contents to `<session dir>/plugins/<id>` (for `suites`) and `<run dir>/plugins/<id>` (for `thresholds`). Hooks must not record the absolute path of `PX_HOOK_OUT` or embed it in generated files or templates; write only paths relative to `PX_HOOK_OUT`.

A hook exits 0 on success (including when it has nothing to do). Non-zero exit indicates failure: a fail-closed hook aborts the enclosing operation immediately, while a non-blocking hook records an `ADVISORY` verdict row. If a hook times out, the harness sends TERM followed by KILL and records exit code 4.

| Hook | Call site | Arguments | stdout | On failure |
|---|---|---|---|---|
| `conf-overlay` | `docker/compose.gen.sh`, each render | none | ignored | render exit 2 |
| `jvm-opts` | `docker/compose.gen.sh`, each render | none | `<KEY> <option>...` | render exit 2 |
| `image-check` | `docker/compose.gen.sh`, each render | IMAGE | ignored | render exit 2 |
| `fetch-data` | `px-run`, before `prepare` | none | ignored | `FAIL`, no prepare |
| `pre-workload` | `px-run`, after `prepare`, before `run` | none | ignored | `FAIL`, no run |
| `post-workload` | `px-run`, after `run`, before `restore` | none | ignored | `FAIL` |
| `suites` | `px-suite`, when it resolves a suite | none | suite paths | `px-suite` exit 2 |
| `thresholds` | `px-run`, before any verb (and `-n`) | none | `key=value` | `px-run` exit 2 or 1 |
| `collect` | `px-run`, after the checks | none | ignored | `ADVISORY` only |

Any `FAIL` or `ADVISORY` verdict row written for a hook uses check key `plugin.<id>.<hook>`, class `none`, and the hook's exit code in the detail field.

### conf-overlay

Provides configuration overlay templates merged by the container renderer at startup. On each render, `docker/compose.gen.sh` calls the hook with no arguments. The hook writes `*.tmpl` files into `$PX_HOOK_OUT/conf-overlay/` (typically copied from the plug-in directory). The generator merges overlay files from all enabled plug-ins into `<deployment dir>/conf-overlay/`, mounts that directory read-only into every container, and exposes it as `PX_CONF_OVERLAY_DIR`. At startup, each container renders overlays after base templates under the same fail-closed variable substitution rules. An overlay named `<name>.xml.tmpl` targeting a Hadoop, HBase, or Phoenix XML file merges into the base XML: each `<property>` overrides the base property with the same `<name>` or adds a new property, leaving other base properties intact. For any other format, an overlay replaces the matching base file, and an overlay with no matching base file adds a new file. An unresolved `${PX_*}` variable aborts container startup. If two plug-ins emit the same overlay filename, render exits with code 2.

On a cluster deployed with `PX_TRACE=1`, an `hbase-site.xml.tmpl` overlay also tunes the trace server. The trace server renders the base templates, then the trace server fragment of the harness, then the overlays, and then the store site files of the operator. An overlay can therefore change the tuning keys of the fragment, such as `phoenix.traceserver.ingest.rate.spans.per.second`, `phoenix.traceserver.ingest.rate.burst.spans`, `phoenix.traceserver.ingest.max.request.bytes`, and `phoenix.traceserver.ingest.max.attribute.value.bytes`. The other roles ignore these keys. Three rules apply to the trace keys:

* The harness owns the listener posture, the store URL, and the identity of the trace server, and the fragment marks those keys final. An overlay must not name `phoenix.traceserver.` with `ingest.authentication`, `ingest.bind.address`, `http.bind.address`, `http.authentication`, `http.ssl.enabled`, `security.allow-insecure`, `security.require-secure-listeners`, `retention.days`, `server.id`, `server.service.names`, or `jdbc.url`. An overlay must not name the ingest keys that the trace server refuses without ingest authentication either: `ingest.ssl.*`, `ingest.tokens.file`, `ingest.tokens.reload.interval.ms`, and `ingest.allowed.subjects`. The entry point of the trace server checks the names before it renders anything. A hit stops the start, and the error names the key and the file, never a value.
* Store settings never go through `conf-overlay`, because the overlay directory mounts into every container. The store URL comes only from `PX_TRACE_STORE_URL`, and the store site files come only from the directory of `PX_TRACE_STORE_CONF`, which only the trace server mounts.
* Plug-ins do not own the trace flags. The harness adds the agent and the sampler options to the traced JVMs, so a plug-in never sets `-javaagent` or `-Dotel.*` options through `jvm-opts` or a static `PX_<KEY>_JVM_OPTS` value. The `trace.opts` file of the trace collector arms the client JVMs, as `docs/driver-contract.md` shows.

`TRACE ON` and the `phoenix.trace.*` client properties keep working through `conf-overlay`, because the sampler honors the roots that they request.

### jvm-opts

Provides computed role-specific JVM options when static manifest values are not enough. On each render, `docker/compose.gen.sh` calls the hook with no arguments. Each stdout line must be `<KEY> <option>...`, giving a valid role key, a single space, and options applied to every instance of that role after static `PX_<KEY>_JVM_OPTS`. An unrecognized role key, a disallowed memory sizing flag, or a character rejected by the generator's value grammar (dollar signs, quotes, backslashes, or hash characters) aborts render with exit code 2.

### image-check

Checks container image prerequisites before deployment rendering. `docker/compose.gen.sh` invokes this hook once per render before any other render hook, passing `PX_IMAGE_TAG` as its single argument. The hook may also inspect active configuration and staging metadata under `$PX_OUT/images/`. A non-zero exit aborts render with exit code 2 so no deployment rejected by a plug-in is ever provisioned or measured.

### fetch-data

Retrieves and stages test datasets for the plug-in. `px-run` invokes it with no arguments after the pre-run snapshot and quiet-host check and before `prepare`. The hook places datasets under `$PX_HOOK_OUT/data/` (using a plug-in cache under `$PX_OUT/dist/plugins/<id>/` if desired) and copies them into `client` 0 under `/tmp/px/$PX_RUN_ID` via `sb_copy_in`, matching the remote work directory layout in `docs/driver-contract.md`. Any remote download must use HTTPS and verify against either a declared checksum or a trust-on-first-use hash recorded on first fetch, matching `scripts/fetch-dist.sh`. The plug-in driver can also read the local copy at `$PX_RUN_DIR/plugins/<id>/data`. If this hook fails, `px-run` records a `FAIL` verdict and skips `prepare` and `run`.

### pre-workload

Acts as a gate between `prepare` and `run`. `px-run` calls it with no arguments after `prepare` exits 0 and before `run` starts. Typical checks verify staged datasets, schema objects, or initial row counts. On failure, `px-run` records a `FAIL` verdict and skips `run`, while still running `restore` and `report`.

### post-workload

Validates post-workload state immediately after `run` exits (even if `run` failed) and before `restore` starts. For example, it can confirm that input datasets were not destructively altered. A non-zero exit records a `FAIL` verdict while `restore` and `report` still run.

### suites

Registers custom suites supplied by the plug-in. `px-suite` calls this hook on each enabled plug-in once while resolving its suite argument, including in dry-run mode. Each stdout line must be a relative path to a `.suite` file inside the plug-in directory. `px-suite` resolves a suite name in this order: an explicit file path, `<name>.suite` in `PX_SUITE_DIR`, and then a matching plug-in suite by base name. During a dry run, `PX_HOOK_OUT` is a temporary directory removed before `px-suite` exits so dry runs leave no output on disk.

### thresholds

Overrides existing validation thresholds or defines new ones for plug-in checks. `px-run` calls this hook once per run with no arguments before the first verb (including under `-n`), right after loading `suites/thresholds.properties`. Because the bundle directory does not exist yet, `PX_HOOK_OUT` is a temporary staging directory; once the bundle is created, `px-run` copies the staged files (including `hooks.tsv`) into `plugins/<id>/` and saves stderr to `logs/hook-thresholds.log`. For the same reason, `PX_RUN_ID` and `PX_RUN_DIR` are unset while this hook runs, and dry runs persist nothing. Each stdout line must be `key=number`, overriding an existing key or declaring a new key for a plug-in check without changing other keys. When multiple plug-ins set the same key, later entries in `PX_PLUGINS` win. Plug-in thresholds override `PX_THRESHOLD_<KEY>` from run-class or `--config` files (matching plug-in sizing precedence), while explicit operator `PX_THRESHOLD_<KEY>` values from the environment or `px-run -e` override plug-in lines. If threshold resolution fails, the run aborts before starting because validating against an invalid threshold set is unreliable. Malformed `key=number` output or an unknown `PX_THRESHOLD_<KEY>` exits `px-run` with code 2 before creating a bundle or running any verb; a non-zero hook exit terminates `px-run` with code 1. During post-run checks, `suites/check-cluster.sh` reads the merged file from `PX_THRESHOLDS_FILE` and merges thresholds itself only when invoked directly with `PX_THRESHOLDS_FILE` unset.

### collect

Runs diagnostic collectors to attach extra artifacts to the bundle. `px-run` calls this hook with no arguments after `suites/check-cluster.sh` finishes and before teardown, while the cluster is still running. The hook writes files into `$PX_HOOK_OUT` and may index them in `$PX_HOOK_OUT/manifest.tsv` with header `path description`. It may also record metrics via `pb_metric` under keys prefixed with `plugin.<id>.`, and sees any `sizing` contamination added by `cluster.resources` in `PX_CONTAMINATION`. A failure in `collect` records only an `ADVISORY` verdict so a collector problem never invalidates a measurement run.

## Check scripts

A plug-in can add post-run checks by placing executable scripts under `checks/`. During post-run validation, `suites/check-cluster.sh` runs every executable file under `checks/` for each enabled plug-in in lexicographical order, after the built-in cluster and steady-state checks. Each script gets the standard hook environment (`PX_HOOK=check`, `PX_HOOK_OUT=$PX_RUN_DIR/plugins/<id>`) plus `PX_RUN_DIR`, `PX_RUN_CLASS`, `PX_CONTAMINATION`, `PX_SCOPE_ID`, `PX_BACKEND`, and `PX_THRESHOLDS_FILE`, with a per-script timeout of `PX_TIMEOUT_VERB`. Each script run appends a `check` row to `hooks.tsv`. At the outer level, `px-run` bounds all of `suites/check-cluster.sh` to twice `PX_TIMEOUT_VERB`, covering the nine cluster subjects of the harness, the two steady state checks, and all plug-in check scripts combined (`thresholds` hooks run earlier and do not count against this budget). If that budget expires, remaining checks are skipped and `px-run` writes a `cluster.checks ERROR` row with `exit 124`.

Each check script writes its own findings to the bundle: at least one verdict row via `sx_verdict_row` keyed as `plugin.<id>.<name>` or `plugin.<id>.<name>.<detail>` with the right evidence class (so timing demotion matches built-in checks), a metric entry via `pb_metric` for post-run analysis, and threshold lookups via `sx_threshold`. A check script's exit code does not encode pass or fail: exit 0 means the check ran to completion, while any non-zero exit causes `suites/check-cluster.sh` to record an `ERROR` row under `plugin.<id>.<name>`.

## The plug-in driver

Setting `PX_PLUGIN_DRIVER` in `plugin.env` registers a six-verb workload driver conforming to `docs/driver-contract.md`. The driver is named by the plug-in id and selected in a suite with `driver: <id>`. When resolving a driver name, `px-run` checks built-in drivers at `drivers/<name>/driver.sh` first and then the enabled plug-in matching that id. A plug-in driver writes its artifacts to `drivers/<id>/` in the run bundle, its verdicts feed into the same verdict merge as built-in drivers, and it may source the shared helper library `drivers/lib/driver.sh`.

## The example plug-in

`plugins/example` registers all nine hooks and exercises every manifest key. Each hook writes a `<hook>.marker` file in `$PX_HOOK_OUT` so automated tests can confirm it ran, and performs a small representative task:

* `plugin.env`: declares id `example`, contract 1, driver path, all nine hooks, one heap allocation entry matching the default run class value, and `PX_CLIENT_JVM_OPTS=-Dpx.example=1`;
* `conf-overlay`: copies one overlay template for `hbase-site.xml` defining `px.example.instance`, merged into `hbase-site.xml` on every container;
* `jvm-opts`: prints one computed JVM option for the `CLIENT` role;
* `image-check`: checks that the image uses a local `repository:tag` format without a registry host or digest;
* `fetch-data`: stages a small local dataset from `plugins/example/data` (no network required) into the bundle and copies it into `client` 0 via `sb_copy_in`;
* `pre-workload`: verifies that the dataset arrived in both the bundle and `client` 0;
* `post-workload`: verifies that the dataset is still intact after the workload and removes the remote copy on `client` 0;
* `suites`: prints `suites/example.suite`;
* `thresholds`: emits an override for `log.warnings.max`;
* `collect`: writes a diagnostic file and its `manifest.tsv` index;
* `checks/marker`: writes one cluster verdict row and one metric record;
* `driver.sh`: implements a full six-verb workload driver.

Adding or changing a self-contained plug-in requires no edits under `bin/`, `lib/`, or `suites/`.

## The plug-in library

`lib/plugin.sh` implements plug-in discovery, configuration loading, and hook dispatch for all harness entry points; callers source it after `lib/common.sh` instead of writing custom loops.

* `pl_discover` prints one `id dir` line per discovered plug-in and exits 2 on any validation error.
* `pl_enabled` prints rows for all enabled plug-ins in `PX_PLUGINS` order and exits 2 if any requested id is unknown.
* `pl_value ID KEY` prints one manifest value for plug-in `ID`.
* `pl_driver NAME` prints the driver path for the enabled plug-in matching `NAME`, or exits 6 if none matches.
* `pl_driver_resolve SPEC` resolves a driver using the order shared by `px-run` and `px-suite` (a direct path, then `drivers/<spec>/driver.sh`, then `pl_driver`), exiting 2 if no executable driver is found.
* `pl_hook_run HOOK BASE [ARG...]` runs `HOOK` across every enabled plug-in that registers it, setting `PX_HOOK_OUT=BASE/plugins/<id>`, appending a row to `hooks.tsv`, and prefixing each stdout line with `<id>\t`. Exits 0 if all succeed, or runs remaining hooks and returns the exit status of the first failure.
* `pl_config_stage` runs the plug-in precedence stage inside the configuration loader.

## Write a plug-in

This walkthrough builds a plug-in named `probe` with four parts: a six-verb driver that runs one command in `client` 0 inside `steady@probe`, a `thresholds` hook registering `probe.lost.max`, a post-run check script that fails if any instance present before the run is missing afterward, and a suite invoking the driver. It exercises two of the nine hooks (`thresholds` and `suites`). Authoring and offline checks take a few minutes with no cluster; live execution needs the default validation cluster (three DataNodes, three RegionServers, 12 services, 15616 MiB of container limits on the 24 GiB engine with `docker/env/host-24g.env`) for about five minutes. The standard harness image works as-is because `probe` has no render-time hooks. Its driver, hooks, and check run on the host through the substrate contract. Offline command outputs below are captured directly, while live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology (48 GiB numbers remain estimates until measured on that host). The outputs align tab separated columns with spaces. Prerequisites are the shared setup in [the hub](howto/README.md) and `shellcheck` 0.11.

### Create the skeleton

```sh
export PATH="$PWD/dev/harness/bin:$PATH"
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/plugins"; P="$HOWTO/probe"
mkdir -p "$P/hooks" "$P/checks" "$P/suites"
```

External plug-ins can live anywhere when pointed to by `PX_PLUGIN_DIRS`; plug-ins shipped with the harness live under `dev/harness/plugins/<id>` and are discovered automatically. Write `plugin.env` with the id matching the directory name and executable scripts matching both declared hooks:

```sh
cat >"$P/plugin.env" <<'EOF'
# The probe plug-in: a driver, one threshold, one check and one suite.
PX_PLUGIN_ID=probe
PX_PLUGIN_CONTRACT=1
PX_PLUGIN_DRIVER=driver.sh
PX_PLUGIN_HOOKS=thresholds suites
EOF
```

Next, create the six-verb workload driver script:

```sh
cat >"$P/driver.sh" <<'EOF'
#!/usr/bin/env bash
# A six-verb driver: run runs one command in client 0 inside steady@probe.
: "${PX_HOME:?px-run exports PX_HOME}"
# shellcheck source=/dev/null
. "$PX_HOME/drivers/lib/driver.sh"
set -euo pipefail
px_trap_enable
ANCHOR=steady@probe
NONE="the probe issues no query"

verb_describe() {
  dv_describe "${PX_DRIVER_NAME:-probe}" "Runs one command in client 0." \
    "$ANCHOR|run" "query_errors" "" "" \
    "query_latency.p50_ms|$NONE
query_latency.p99_ms|$NONE
offered_rate|$NONE
achieved_qps|$NONE" \
    "oplog/|the probe has no operation log"
}

verb_validate() {
  [ $# -eq 0 ] || px_die "$PX_EXIT_USAGE" "the probe driver takes no argument, got: $*"
  sx_verdict driver.workload_valid PASS "the probe has no workload file"
}

verb_prepare() { dv_cluster; }

verb_run() {
  local status=0 window
  dv_cluster
  pb_stage begin "$ANCHOR"
  sb_exec "$PX_SCOPE_ID" client 0 "$PX_TIMEOUT_VERB" -- true </dev/null || status=$?
  pb_stage end "$ANCHOR"
  window="$(pb_stage_window "$ANCHOR")"
  pb_metric query_errors count "$((status != 0))" errors "$ANCHOR" \
    "${window%%"$PX_TAB"*}" "${window#*"$PX_TAB"}"
  if [ "$status" != 0 ]; then
    sx_verdict driver.run FAIL "the command in client 0 ended with $status"
    return "$(dv_code "$status")"
  fi
}

verb_restore() { :; }

verb_report() { :; }

dv_main "$@"
EOF
chmod +x "$P/driver.sh"
```

`dv_main` dispatches the six verbs, `dv_cluster` binds the active backend, and `dv_describe` declares the phase (`anchor|verb`), count/share/duration metric keys, and unsupported checks and artifacts (`key|reason` lines). `px-run` turns each unsupported check into a `SKIP` verdict row with that reason so gates see an explanation instead of a gap (see [driver-contract.md](driver-contract.md)). Next, create the `thresholds` hook:

```sh
cat >"$P/hooks/thresholds" <<'EOF'
#!/usr/bin/env bash
# Adds the threshold of the probe check: no instance may be lost in a run.
set -euo pipefail
printf 'probe.lost.max=0\n'
EOF
chmod +x "$P/hooks/thresholds"
```

Threshold keys must match `^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$` (no hyphens). Operators can override the hook value at runtime with `-e PX_THRESHOLD_PROBE_LOST_MAX=1`. Next, create the check script:

```sh
cat >"$P/checks/lost" <<'EOF'
#!/usr/bin/env bash
# Counts the instances that the pre-run snapshot holds and the post-run one does not.
set -euo pipefail
: "${PX_RUN_DIR:?}" "${PX_HOME:?}"
# shellcheck source=/dev/null
. "$PX_HOME/lib/bundle.sh"
max="$(sx_threshold probe.lost.max)"
rows() { awk -F '\t' -v p="$1" '$1 == "instance" && $2 == p { n++ } END { print n + 0 }' \
  "$PX_RUN_DIR/run-record.tsv"; }
lost=$(($(rows pre) - $(rows post)))
pb_metric plugin.probe.lost count "$lost" instances
sev=PASS
[ "$lost" -le "$max" ] || sev=FAIL
sx_verdict_row plugin.probe.lost "$sev" count "$lost instances lost; probe.lost.max=$max"
EOF
chmod +x "$P/checks/lost"
```

The script compares `pre` and `post` `instance` rows in `run-record.tsv` and emits one metric and one `count`-class verdict row. Its exit code reports only whether the check ran: if the threshold key were missing, `sx_threshold` would exit 6 and the harness would record `plugin.probe.lost ERROR`. Finally, create the suite and the `suites` hook:

```sh
cat >"$P/suites/probe.suite" <<'EOF'
suite: probe
description: The probe of the probe plug-in
class: validation
timeout: 300

test: probe
  name: Run one command in client 0
  driver: probe
EOF
cat >"$P/hooks/suites" <<'EOF'
#!/usr/bin/env bash
# Lists the suites of the probe plug-in, relative to the plug-in directory.
set -euo pipefail
printf 'suites/probe.suite\n'
EOF
chmod +x "$P/hooks/suites"
```

The hook prints suite paths relative to the plug-in directory so `px-suite` can resolve the suite by base name after checking `PX_SUITE_DIR`.

### Check it offline

Everything in this section runs offline without a cluster. First lint the four scripts:

```sh
shellcheck -x "$P/driver.sh" "$P/hooks/thresholds" "$P/hooks/suites" "$P/checks/lost"
```

No output means all scripts passed. Next, check suite resolution, driver metadata, and threshold merging in dry-run mode:

```sh
PLUG=(-e PX_PLUGIN_DIRS="$P" -e PX_PLUGINS=probe)
HOST=(--config dev/harness/docker/env/host-24g.env)
px-suite probe "${PLUG[@]}" --dry-run
px-run probe "${PLUG[@]}" --dry-run | grep -E 'driver_name|describe|threshold'
```

```text
... INFO  px-suite: dry run of probe, 1 of 1 tests selected
1  probe  Run one command in client 0  driver  probe  validation    300
plan  driver_name  probe
plan  describe     accepted, 1 phases
plan  verbs        describe validate prepare run restore report
plan  thresholds   14 keys
plan  threshold    probe.lost.max=0 from plugin:probe
```

Storing the flags in `PLUG` keeps options consistent across commands; `PX_PLUGINS` is required because discovery alone does not enable a plug-in. `px-suite` rejects unrecognized directives with file path and line number (exit 2) so typos are caught early. `px-run --dry-run` invokes only `describe` and the `thresholds` hook, merges the new key with the 13 baseline keys in `suites/thresholds.properties` (14 keys total), prints the origin of every overridden or added key, and creates no bundle. Next, verify cluster sizing fits the engine memory budget:

```sh
px-cluster up --class validation "${PLUG[@]}" "${HOST[@]}" --dry-run |
  grep -E '^(memory:(datanode|regionserver)|result)'
```

```text
memory:datanode      ok  3 x 1024 MiB = 3072 MiB
memory:regionserver  ok  3 x 2048 MiB = 6144 MiB
result  ok  0  default
```

This dry-run check is read-only: `result ok 0` confirms the deployment (including any plug-in memory limits) fits within the container engine budget. When a plug-in sets role sizes, `px-cluster config` prints them with origin `plugin:<id>` (see "plugin.env" above).

### Run it once

Start the default validation cluster with the plug-in enabled. Because the cluster record saves the run class and `-e` overrides, later commands do not need to repeat them:

```sh
px-cluster up --class validation "${PLUG[@]}" "${HOST[@]}"
RUN="$(px-run probe)"
px-bundle verdicts "$RUN" driver.run 'plugin.probe.*'
px-bundle metrics "$RUN" '*' query_errors 'plugin.probe.*'
cut -f 2,3 "$RUN/plugins/probe/hooks.tsv"
px-cluster down
```

```text
... INFO  px-run: run 20261129T101318Z-h71k in .../phoenix-harness/runs/20261129T101318Z-h71k
...
... INFO  px-run: run 20261129T101318Z-h71k ends at SKIP (exit 0, ok)
driver.run         PASS               none   exit 0, output in logs/run.log
plugin.probe.lost  PASS               count  0 instances lost; probe.lost.max=0
steady@probe       query_errors       0      errors
run                plugin.probe.lost  0      instances
thresholds  0
check       0
... INFO  px-cluster: cluster default is down
```

The run exits 0 with aggregate result `SKIP`: the four unsupported performance checks, `oplog/`, the two recovery checks (no disruption was injected), and `cluster.resources` under `validation` all emit `SKIP`, while no check emits `FAIL` or `ERROR`. Both `driver.run` and `plugin.probe.lost` pass, the check script's metric uses the default `run` anchor (emitted outside a named stage), and `hooks.tsv` records status 0 for `thresholds` and `check` (no `suites` entry because `px-run` ran directly). Running `px-suite probe` executes the same test through the `suites` hook and writes a session. If bring-up or execution fails, see [Diagnose a failed run](howto/harness-tools-and-bundles.md#diagnose-a-failed-run).

### Next steps

Any plug-in that registers a render-time hook (`conf-overlay`, `jvm-opts`, or `image-check`) or ships files read inside containers must be built into the container image with matching `PX_PLUGINS` under a dedicated tag. If that tag is missing, preflight aborts bring-up with exit code 6 and prints the build command:

```sh
EX=(-e PX_PLUGINS=example -e PX_IMAGE_TAG=px-harness:with-example)
px-cluster build --class validation "${EX[@]}"
px-cluster up --class validation "${EX[@]}" --config dev/harness/docker/env/host-24g.env
px-suite example
px-cluster down
```

`plugins/example` exercises all nine hooks through this flow (see [The example plug-in](#the-example-plug-in)). Building the tagged image takes roughly as long as an initial image build; remove the extra tag when done.

* Timing comparisons are valid only when both runs share the same sizing digest: enable the same plug-in set on both sides of an A/B comparison because plug-ins can alter role memory sizes, JVM options, and thresholds.
* Before code review, any plug-in committed under `dev/harness` must pass the contributor gates in [the hub](howto/README.md); external plug-ins outside the tree are linted independently as shown above.
* Pherf's Java-level extension points (custom value providers, report sections, metrics sinks, and generators) are documented in [Pherf's extension guide](../../../phoenix-pherf/docs/howto/07-extending-pherf.md).
