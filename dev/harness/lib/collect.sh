#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Collector kit library sourced by bin/px-collect. This module implements the session collectors:
# profile, jfr, jmx, and trace. It also holds their ck_start and ck_stop dispatchers and the shared
# lifecycle functions. The periodic samplers (hiccup, host, and container) and the CLI entry point
# are in bin/px-collect. The artifact layout and schemas produced by these collectors are defined in
# the "The collectors" section of docs/bundle-format.md.
#
# Five core design invariants govern this library:
#   1. Collectors interact with cluster instances only through sb_exec. Remote artifact files are
#      retrieved over the standard output of cat, avoiding the need for a dedicated file transfer
#      function in the substrate contract. Each remote file is removed only after its bundle copy
#      is in place, keeping the file on the target as evidence if retrieval fails.
#   2. Target instances and the JDK path for each target are resolved from cluster/services.tsv
#      within the bundle so that collectors always inspect the exact deployment topology used by
#      the run. Across all collectors, the target specification all expands to every service role
#      other than setup and the pherf group; for the container collector, which samples from
#      outside the instance, the expansion also includes the pherf group.
#   3. Remote collection scripts exit with status 0, 1, 5 when the required tool is absent, or 6
#      when the instance is not running a JVM, and never return an sb_exec framing code. All
#      diagnostic output from remote collection scripts is appended to logs/collect.log inside the
#      bundle.
#   4. Each target receives at most one entry in the collector index, and the collector.<name>
#      verdict is derived directly from those rows. Because telemetry loss is reported as
#      ADVISORY, a collector never fails a run.
#   5. Each collector executes at most once per bundle. Every start is recorded in
#      collect/started.tsv with the collector, targets, pid, duration_s, and start_ms columns. A
#      collector remains live from its started row until the collector itself writes the end row
#      for collector@<name> with source collector:<name>. That end row acts as the commit point of
#      the stop operation and is written only after the index rows and verdict, ensuring that a
#      second stop invocation never writes duplicate records.

# Reject direct execution as an operator error because this file is a library that must be sourced.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  printf 'px: lib/collect.sh is a library. Source it after lib/common.sh.\n' >&2
  exit 2
fi

# Guard against multiple inclusion so sourcing the library a second time does not redefine its
# symbols.
if [ -n "${CK_LOADED:-}" ]; then
  return 0
fi
CK_LOADED=1

CK_LIB_DIR="$(cd -P "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
# shellcheck source=SCRIPTDIR/bundle.sh
. "$CK_LIB_DIR/bundle.sh"
# shellcheck source=SCRIPTDIR/backend/contract.sh
. "$CK_LIB_DIR/backend/contract.sh"

# Preamble prepended to every remote script executed by ck_jvm_exec to locate the service daemon,
# which is always the oldest java process running inside the target instance.
CK_JVM_PID="pid=\"\$(pgrep -o -x java)\" || exit 6"

# Remote command script that streams a collected artifact file to standard output.
CK_FETCH_SCRIPT="cat -- \"\$1\""

# Remote command script that removes a copied artifact file (file, directory...) and then prunes
# each listed directory that is empty. Any directory that still contains other files, such as the
# driver working directory on client 0 or an artifact from another collector, is left intact.
CK_DELETE_SCRIPT="rm -f -- \"\$1\" || exit 1; shift; rmdir -- \"\$@\" 2>/dev/null || true"

# Remote scripts for the session collectors. Each script accepts the target instance's JDK name,
# the remote recording file path, the collection duration bound in seconds, and any collector-
# specific arguments. The profile collector runs async-profiler to capture cpu and alloc events in
# a single session at a 7919 us sampling interval with no skipped frames. The jfr collector uses
# the target JDK's jcmd binary to run Java Flight Recorder with settings=profile, skipping any
# target whose JDK installation does not provide jcmd.
CK_PROFILE_START="$(
  cat <<'SCRIPT_EOF'
file=$2
seconds=$3
shift 3
asprof="$PX_TOOLS_DIR/async-profiler/bin/asprof"
[ -x "$asprof" ] || exit 5
mkdir -p "${file%/*}" || exit 1
"$asprof" start "$@" --timeout "$seconds" -o jfr -f "$file" "$pid" || exit 1
SCRIPT_EOF
)"
CK_PROFILE_STOP="$(
  cat <<'SCRIPT_EOF'
asprof="$PX_TOOLS_DIR/async-profiler/bin/asprof"
[ -x "$asprof" ] || exit 5
"$asprof" stop -o jfr -f "$2" "$pid" || exit 1
SCRIPT_EOF
)"
CK_JFR_START="$(
  cat <<'SCRIPT_EOF'
jcmd="$PX_JDK_ROOT/$1/bin/jcmd"
[ -x "$jcmd" ] || exit 5
mkdir -p "${2%/*}" || exit 1
"$jcmd" -J-Xmx16m "$pid" JFR.start "name=$4" settings=profile "duration=${3}s" \
  "filename=$2" || exit 1
SCRIPT_EOF
)"
CK_JFR_STOP="$(
  cat <<'SCRIPT_EOF'
jcmd="$PX_JDK_ROOT/$1/bin/jcmd"
[ -x "$jcmd" ] || exit 5
"$jcmd" -J-Xmx16m "$pid" JFR.stop "name=$4" "filename=$2" && [ -s "$2" ] || exit 1
SCRIPT_EOF
)"

# Per-collection context variables initialized by ck_bind and ck_scope, together with the target
# list and duration bound configured for the collector being started or stopped.
CK_SCOPE=""
CK_RUN_ID=""
CK_REMOTE=""
CK_TARGETS=""
CK_DURATION=""

# Must be invoked directly in the current shell rather than inside a subshell or command
# substitution so that exported and global variables persist. The remote staging path is scoped by
# the collection directory's run ID so that concurrent or separate collections never collide on
# remote paths.
## @description  Binds a collection directory (directory) as PX_RUN_DIR and initializes its
##               required subdirectories.
## @return       Exits 0 on success, or exits 1 if any subdirectory cannot be created.
ck_bind() {
  PX_RUN_DIR=$1
  CK_RUN_ID=${1##*/}
  CK_REMOTE="/tmp/px/$CK_RUN_ID/collect"
  export PX_RUN_DIR
  mkdir -p "$PX_RUN_DIR/logs" "$PX_RUN_DIR/metrics" "$PX_RUN_DIR/collect" ||
    px_die "$PX_EXIT_FAIL" "cannot create the parts of the collection $PX_RUN_DIR"
}

## @description  Loads the active backend and binds the cluster scope identifier into CK_SCOPE.
## @return       Exits 0 on success, exits 6 if no cluster scope is recorded, or exits 2 or 1 as
##               propagated from sb_scope_require.
ck_scope() {
  sb_load "${PX_BACKEND:-}"
  CK_SCOPE="$(sb_scope_require)" || exit "$?"
}

# Selects target instances from cluster/services.tsv matching a comma-separated role list or all
# (the PX_COLLECT_TARGETS default), where all includes every service role except setup and the
# pherf group, or every role except setup alone when a second argument includes the tier.
## @description  Resolves the target instances (list, optional tier) from cluster/services.tsv.
## @return       Writes TSV rows to stdout and exits 0, or exits 6 when the bundle has no
##               services.tsv.
ck_targets() {
  local list=${1:-${PX_COLLECT_TARGETS:-all}} file="$PX_RUN_DIR/cluster/services.tsv"
  [ -f "$file" ] || px_die "$PX_EXIT_NO_OBJECT" "the bundle holds no cluster/services.tsv"
  awk -F '\t' -v list=",$list," -v tier="${2:-}" '!/^#/ && NF >= 9 &&
    ((list == ",all," && $2 != "setup" && ($4 != "pherf" || tier != "")) ||
    index(list, "," $2 ",")) {
      print $2 "\t" $3 "\t" $9 }' "$file"
}

# Executes a remote script for (role, index, script, argument...) inside the target instance via
# sb_exec, appending both the standard output and standard error of the script to logs/collect.log
# inside the bundle.
## @description  Runs a remote collection script in a target instance through sb_exec.
## @return       Returns the sb_exec exit status: the script status, a framing code from 124 to
##               127, or 6.
ck_exec() {
  local role=$1 index=$2 script=$3
  shift 3
  # Because sb_exec forwards its standard input to the remote instance while callers iterate over
  # target rows on standard input, redirect standard input from /dev/null so that the remote call
  # does not consume the remaining rows.
  sb_exec "$CK_SCOPE" "$role" "$index" "" -- bash -c "$script" px-collect "$@" </dev/null \
    >>"$PX_RUN_DIR/logs/collect.log" 2>&1
}

## @description  Runs a remote script for (role, index, script, argument...) like ck_exec after
##               resolving the daemon JVM process ID into $pid.
## @return       Returns the sb_exec exit status, or 6 when the target instance is running no JVM.
ck_jvm_exec() {
  local role=$1 index=$2 script=$3
  shift 3
  ck_exec "$role" "$index" "$CK_JVM_PID$PX_NL$script" "$@"
}

# Streams a remote file identified by (role, index, <collector>/<file> below CK_REMOTE, path in the
# bundle) over cat into a local temporary file and atomically moves it into its destination. Only
# after the local move succeeds does it delete the remote file and prune any empty parent
# directories up to /tmp/px/<run-id>. A deletion failure does not affect the return status because
# the artifact is already stored in the bundle.
## @description  Transfers a remote artifact file into the bundle and deletes the remote file.
## @return       Returns 0 on success, the non-zero status of sb_exec, or 1 when the local file
##               cannot be written.
ck_fetch() {
  local status=0 file="$PX_RUN_DIR/$4"
  mkdir -p "${file%/*}" || return "$PX_EXIT_FAIL"
  sb_exec "$CK_SCOPE" "$1" "$2" "" -- bash -c "$CK_FETCH_SCRIPT" px-fetch "$CK_REMOTE/$3" \
    </dev/null >"$file.tmp" || status=$?
  if [ "$status" = 0 ]; then
    mv -f "$file.tmp" "$file" || status=$PX_EXIT_FAIL
  fi
  rm -f "$file.tmp"
  if [ "$status" = 0 ]; then
    ck_exec "$1" "$2" "$CK_DELETE_SCRIPT" "$CK_REMOTE/$3" "$CK_REMOTE/${3%/*}" "$CK_REMOTE" \
      "${CK_REMOTE%/*}" || true
  fi
  return "$status"
}

# Maps a remote execution status for (collector, target, status, file, what) to a collector index
# row: status 0 records ok, status 6 or 125 records skip, status 5 records skip for jfr and fail
# for other collectors, and any other status records fail.
## @description  Records the collector index row for a single target based on its execution status.
## @return       Returns 0 for ok or skip rows, or 1 when a fail row is recorded.
ck_outcome() {
  local name=$1 target=$2 status=$3 file=$4 what=$5
  case "$status:$name" in
  0:*) pb_collector "$name" "$target" ok "$file" "$what" ;;
  6:*) pb_collector "$name" "$target" skip "" "no JVM or no such instance in $target" ;;
  125:*) pb_collector "$name" "$target" skip "" "the instance $target is not running" ;;
  5:jfr) pb_collector "$name" "$target" skip "" "the tool is absent in $target" ;;
  5:*)
    pb_collector "$name" "$target" fail "$file" "the tool is absent in $target"
    return "$PX_EXIT_FAIL"
    ;;
  *)
    pb_collector "$name" "$target" fail "$file" "$what in $target ended with exit $status"
    return "$PX_EXIT_FAIL"
    ;;
  esac
}

## @description  Checks whether the collector index already contains an entry for (collector,
##               target).
## @return       Returns 0 when a matching row exists, or 1 otherwise.
ck_done() {
  awk -F '\t' -v c="$1" -v t="$2" '$1 == c && $2 == t { f = 1 } END { exit !f }' \
    "$PX_RUN_DIR/metrics/index.tsv" 2>/dev/null
}

## @description  Determines whether the specified collector (bundle, collector) has a recorded start
##               entry in collect/started.tsv within the bundle.
## @return       Returns 0 if a started entry exists, or 1 otherwise.
ck_has_started() {
  awk -F '\t' -v c="$2" '$1 == c { f = 1 } END { exit !f }' "$1/collect/started.tsv" \
    2>/dev/null
}

## @description  Determines whether a collector (bundle, collector) has opened its collection window
##               by recording a begin event for collector@<name> in stages.tsv.
## @return       Returns 0 if the begin event is present, or 1 otherwise.
ck_begun() {
  awk -F '\t' -v a="collector@$2" '$2 == "begin" && $3 == a { f = 1 } END { exit !f }' \
    "$1/stages.tsv" 2>/dev/null
}

## @description  Determines whether a collector (bundle, collector) was ever initiated in the
##               bundle, as evidenced by either a started row or a stage window begin row.
## @return       Returns 0 if the collector started or opened its stage window, or 1 otherwise.
ck_ran() { ck_has_started "$1" "$2" || ck_begun "$1" "$2"; }

## @description  Determines whether a collector (bundle, collector) is currently live, meaning it
##               has a started row but has not yet written its own collector@<name> stage end row.
## @return       Returns 0 if the collector is still active, or 1 otherwise.
ck_live() {
  ck_has_started "$1" "$2" || return 1
  ! awk -F '\t' -v a="collector@$2" -v s="collector:$2" \
    '$2 == "end" && $3 == a && $4 == s { f = 1 } END { exit !f }' "$1/stages.tsv" 2>/dev/null
}

## @description  Extracts a specific column (collector, field number) from the collector's entry in
##               collect/started.tsv within the currently bound bundle.
## @return       Writes the field value to stdout (or nothing if no entry exists) and exits 0.
ck_started() {
  awk -F '\t' -v c="$1" -v f="$2" '$1 == c { v = $f } END { print v }' \
    "$PX_RUN_DIR/collect/started.tsv" 2>/dev/null || true
}

# Summarizes the index rows for a collector (name) into the collector.<name> verdict: records
# ADVISORY when any fail row exists, PASS when at least one ok row exists without failures, or SKIP
# with the first skip reason otherwise.
## @description  Computes and records the collector.<name> verdict from the collector index rows.
## @return       Returns 0 when no target failed, or 1 when at least one fail row exists.
ck_verdict() {
  local name=$1 ok skip fail first reason
  IFS="$PB_US" read -r ok skip fail first reason <<EOF
$(awk -F '\t' -v c="$name" -v us="$PB_US" '$1 == c { n[$3]++
    if ($3 == "fail" && f == "") f = $2 ": " $5
    if ($3 == "skip" && s == "") s = $2 ": " $5 }
  END { print n["ok"] + 0 us n["skip"] + 0 us n["fail"] + 0 us f us s }' \
    "$PX_RUN_DIR/metrics/index.tsv" 2>/dev/null || true)
EOF
  if [ "${fail:-0}" -gt 0 ]; then
    sx_verdict "collector.$name" ADVISORY "$fail of $((ok + skip + fail)) targets failed," \
      "the first $first"
    return "$PX_EXIT_FAIL"
  fi
  if [ "${ok:-0}" -gt 0 ]; then
    sx_verdict "collector.$name" PASS "$ok artifacts, see metrics/index.tsv"
  else
    sx_verdict "collector.$name" SKIP "nothing to collect, ${reason:-no target}"
  fi
}

# Launches a remote collection session for (collector, script, label, argument...) across all
# selected target instances, supplying each target's JDK path, remote recording path, CK_DURATION,
# and collector arguments to the remote script before recording the stage begin event.
## @description  Starts a remote collection session on each selected target and opens the stage.
## @return       Returns 0 on success, returns 1 when any target fails, or exits 6 when the bundle
##               has no services.tsv.
ck_session_start() {
  local name=$1 script=$2 label=$3 rows role index jdk status failed=0
  shift 3
  rows="$(ck_targets "$CK_TARGETS")" || exit "$?"
  while IFS="$PX_TAB" read -r role index jdk; do
    [ -n "$role" ] || continue
    status=0
    ck_jvm_exec "$role" "$index" "$script" "$jdk" "$CK_REMOTE/$name/$role-$index.jfr" \
      "$CK_DURATION" "$@" || status=$?
    [ "$status" = 0 ] || ck_outcome "$name" "$role-$index" "$status" "" "the $name start" ||
      failed=1
  done <<EOF
$rows
EOF
  pb_stage begin "collector@$name" "$label"
  return "$failed"
}

# Stops each active collection session for (collector, bundle dir, script, argument...) using the
# same target arguments as ck_session_start, fetches each recording to <dir>/<target>.jfr, writes
# the collector index rows and the overall collector verdict, and finally closes the stage window.
## @description  Stops open target sessions, retrieves the recordings, and records the verdict.
## @return       Returns 0 on success, returns 1 when any target fails, or exits 6 when the bundle
##               has no services.tsv.
ck_session_stop() {
  local name=$1 dir=$2 script=$3 rows role index jdk status fetch verdict=0
  shift 3
  rows="$(ck_targets "$CK_TARGETS")" || exit "$?"
  while IFS="$PX_TAB" read -r role index jdk; do
    [ -n "$role" ] || continue
    ck_done "$name" "$role-$index" && continue
    status=0
    ck_jvm_exec "$role" "$index" "$script" "$jdk" "$CK_REMOTE/$name/$role-$index.jfr" \
      "$CK_DURATION" "$@" || status=$?
    # A session that terminated early or whose host JVM restarted will fail the stop command yet
    # may still have produced a recording on disk; fetch any partial file while still recording the
    # target outcome as a failure.
    fetch=0
    ck_fetch "$role" "$index" "$name/$role-$index.jfr" "$dir/$role-$index.jfr" || fetch=$?
    [ "$status" != 0 ] || status=$fetch
    ck_outcome "$name" "$role-$index" "$status" "$dir/$role-$index.jfr" "the $name stop" || true
  done <<EOF
$rows
EOF
  ck_verdict "$name" || verdict=$?
  pb_stage end "collector@$name"
  return "$verdict"
}

# The jmx and trace collectors both compare a start snapshot with a stop snapshot. Each file has a
# header row, and the value follows the key columns. A key that only the stop snapshot holds, such
# as a counter of a restarted JVM, keeps an empty start and delta.
## @description  Joins two snapshot files (start file, stop file, key column count) on their key
##               columns.
## @return       Writes the keys, start, stop and delta of each stop row to stdout and exits 0.
ck_join() {
  awk -F '\t' -v OFS='\t' -v n="$3" '
    function key(   k, i) { k = $1; for (i = 2; i <= n; i++) k = k OFS $i; return k }
    FNR == 1 { next }
    NR == FNR { first[key()] = $(n + 1); next }
    { k = key()
      if (k in first) print k, first[k], $(n + 1), $(n + 1) - first[k]
      else print k, "", $(n + 1), "" }' "$1" "$2"
}

# ---------------------------------------------------------------------------
# JMX collector
# ---------------------------------------------------------------------------
# Both the start and stop phases of the jmx collector capture a cluster-wide snapshot of Phoenix
# counters across every RegionServer by executing the px-jmx-counters image reader inside the
# client 0 instance. During the stop phase, the collector joins the initial and final snapshots
# into jmx/counters.tsv to compute the delta for each counter over the run; these deltas are
# valid only for RegionServers whose JVM process persisted without restarting throughout the run.
# If client 0 lacks the px-jmx-counters binary, the collector records a skip row in the collector
# index and allows the run to proceed. Together with jfr, jmx is one of the two collectors that
# degrade gracefully to SKIP when their underlying diagnostic tool is unavailable.

## @description  Captures a Phoenix counter snapshot (which: start or stop) to jmx/<which>.tsv
##               and records its index row, or logs a cluster skip row if the reader is absent.
## @return       Returns 0 on a successful or skipped snapshot, or 1 if the snapshot command fails.
ck_jmx_snapshot() {
  local which=$1 file="jmx/$1.tsv" status=0
  mkdir -p "$PX_RUN_DIR/jmx" || return "$PX_EXIT_FAIL"
  printf 'role\tindex\tbean\tcounter\tvalue\n' >"$PX_RUN_DIR/$file.tmp"
  sb_exec "$CK_SCOPE" client 0 "" -- px-jmx-counters </dev/null \
    >>"$PX_RUN_DIR/$file.tmp" || status=$?
  if [ "$status" = 0 ]; then
    mv -f "$PX_RUN_DIR/$file.tmp" "$PX_RUN_DIR/$file"
    pb_collector jmx "$which" ok "$file" "$(($(wc -l <"$PX_RUN_DIR/$file") - 1)) counters"
    return 0
  fi
  rm -f "$PX_RUN_DIR/$file.tmp"
  case "$status" in
  127)
    pb_collector jmx cluster skip "" "client 0 has no px-jmx-counters"
    return 0
    ;;
  6 | 125)
    pb_collector jmx cluster skip "" "client 0 is absent or not running, exit $status"
    return 0
    ;;
  esac
  pb_collector jmx "$which" fail "$file" "px-jmx-counters in client 0 ended with exit $status"
  return "$PX_EXIT_FAIL"
}

## @description  Captures the baseline counter snapshot and opens the collector@jmx stage window.
## @return       Returns 0 on success, or 1 if capturing the baseline snapshot fails.
ck_jmx_start() {
  local status=0
  ck_jmx_snapshot start || status=$?
  pb_stage begin collector@jmx "Phoenix counters of every RegionServer"
  return "$status"
}

## @description  Captures the final counter snapshot, joins the start and stop snapshots into
##               jmx/counters.tsv, records the jmx verdict, and closes the stage window.
## @return       Returns 0 on success, or 1 if the snapshot or verdict check reports a failure.
ck_jmx_stop() {
  local status=0 file=jmx/counters.tsv
  if ! ck_done jmx cluster && ! ck_done jmx stop &&
    [ -f "$PX_RUN_DIR/jmx/start.tsv" ]; then
    ck_jmx_snapshot stop || status=$?
  fi
  if [ "$status" = 0 ] && ! ck_done jmx counters && [ -f "$PX_RUN_DIR/jmx/stop.tsv" ]; then
    ck_join "$PX_RUN_DIR/jmx/start.tsv" "$PX_RUN_DIR/jmx/stop.tsv" 4 >"$PX_RUN_DIR/$file.tmp"
    { printf 'role\tindex\tbean\tcounter\tstart\tstop\tdelta\n'; cat "$PX_RUN_DIR/$file.tmp"; } \
      >"$PX_RUN_DIR/$file"
    rm -f "$PX_RUN_DIR/$file.tmp"
    pb_collector jmx counters ok "$file" "the change of each counter over the run"
  fi
  ck_verdict jmx || status=$?
  pb_stage end collector@jmx
  return "$status"
}

# ---------------------------------------------------------------------------
# Trace collector
# ---------------------------------------------------------------------------
# The trace collector reads the trace server of a traced cluster through the px-trace-api image tool
# in traceserver 0. It arms the client JVMs of the run through px-trace-arm in client 0. The start
# takes a status snapshot, arms the clients and records the settings of the run. The stop disarms
# the clients and waits until the trace server drains its queue. It then joins the two status
# snapshots and exports the trace index, the slowest and the failed traces and the aggregates. Last,
# it checks the logs. The window of the export is the server time of the two snapshots, so the clock
# of the host does not matter. A loss, a partial export or a log hit gives a fail row, so the
# verdict is ADVISORY and the collector never fails a run. The stop runs its steps only after a
# start that wrote its snapshot, so a skipped start leaves no disarm call and no drain.

# The status counters that grade a loss. root_server_kind and root_server_service count traces that
# a server started, which the server sampler must prevent.
CK_TRACE_LOSS="spans_dropped spans_rate_limited spans_rejected requests_rejected writerErrors"
CK_TRACE_LOSS="$CK_TRACE_LOSS spansLost root_server_kind root_server_service"
# The largest number of pages of the trace index walk.
CK_TRACE_PAGES=100
# The trace server writes this line when it serves. Its log must hold no ERROR line after it.
CK_TRACE_READY="The trace server started with the server id"
# The bound of one px-collect step in seconds. bin/px-collect sets it from PX_TIMEOUT_VERB.
CK_VERB=300
# The epoch milliseconds at which the export steps of the stop must end.
CK_TRACE_DEADLINE=0
# The seconds that the log check reads before the start of the collection. They cover a clock skew
# between the host and the container runtime.
CK_TRACE_LOG_MARGIN=5

# The reason names the deploy setting that adds the trace server. When px-cluster up skipped a
# PX_TRACE=1 request, the cluster record holds PX_TRACE_SKIP, and the reason names the skip.
## @description  Gives the reason of the skip row for a cluster without the trace server.
## @return       Writes the reason to stdout and exits 0.
ck_trace_skip_reason() {
  if [ -n "${PX_TRACE_SKIP:-}" ]; then
    printf 'PX_TRACE=1 was skipped at up, %s\n' "$(px_trace_skip_text "$PX_TRACE_SKIP")"
    return 0
  fi
  printf '%s\n' "the cluster has no trace server, deploy with PX_TRACE=1"
}

## @description  Runs px-trace-api in traceserver 0 (timeout in seconds or empty, argument...).
##               Its stderr goes to logs/collect.log.
## @return       Writes the JSON answer to stdout and returns the sb_exec exit status.
ck_trace_api() {
  local timeout=$1
  shift
  sb_exec "$CK_SCOPE" traceserver 0 "$timeout" -- px-trace-api "$@" </dev/null \
    2>>"$PX_RUN_DIR/logs/collect.log"
}

## @description  Describes a failed px-trace-api call (command, exit status) for an index row.
## @return       Writes the text to stdout and exits 0.
ck_trace_why() {
  case "$2" in
  4) printf 'px-trace-api %s timed out: the trace server did not answer in time\n' "$1" ;;
  *) printf 'px-trace-api %s in traceserver 0 ended with exit %s\n' "$1" "$2" ;;
  esac
}

# The snapshot is the evidence of a live trace server. Exit 6, 125 and 127 mean that no trace
# server answers, so they give a skip row. Any other failure gives a fail row.
## @description  Writes the status snapshot traces/status-<which>.json (which: start or stop) and
##               records its index row.
## @return       Returns 0 for a snapshot, 6 after a skip row, or 1 after a fail row.
ck_trace_snapshot() {
  local which=$1 file="$PX_RUN_DIR/traces/status-$1.json" status=0
  mkdir -p "$PX_RUN_DIR/traces" || return "$PX_EXIT_FAIL"
  ck_trace_api "" status >"$file.tmp" || status=$?
  if [ "$status" = 0 ] && pb_json_flat "$file.tmp" >/dev/null 2>&1; then
    mv -f "$file.tmp" "$file"
    pb_collector trace "$which" ok "traces/status-$which.json" "the status of the trace server"
    return 0
  fi
  rm -f "${file:?}.tmp"
  case "$status" in
  127)
    pb_collector trace "$which" skip "" "traceserver 0 has no px-trace-api"
    return "$PX_EXIT_NO_OBJECT"
    ;;
  6 | 125)
    pb_collector trace "$which" skip "" "traceserver 0 is absent or not running, exit $status"
    return "$PX_EXIT_NO_OBJECT"
    ;;
  0) pb_collector trace "$which" fail "" "px-trace-api status gave no JSON document" ;;
  *) pb_collector trace "$which" fail "" "$(ck_trace_why status "$status")" ;;
  esac
  return "$PX_EXIT_FAIL"
}

# The server writes its counters as strings, so the reader takes a string or a number that holds
# only digits. The identity - stands for the totals of the server.
## @description  Lists the counters of a status document (file) under a header row with the
##               columns identity, counter and value.
## @return       Writes the rows to stdout and exits 0, or returns 1 for a file that is not JSON.
ck_trace_counters() {
  local rows
  rows="$(pb_json_flat "$1" 2>/dev/null)" || return "$PX_EXIT_FAIL"
  printf 'identity\tcounter\tvalue\n'
  printf '%s\n' "$rows" | awk -F '\t' -v OFS='\t' '
    $1 ~ /^\/identities\/[0-9]+\/identity$/ { split($1, p, "/"); id[p[3]] = $3; next }
    $3 !~ /^[0-9]+$/ { next }
    $1 ~ /^\/totals\/[^\/]+$/ { print "-", substr($1, 9), $3; next }
    $1 ~ /^\/(batches|spansWritten|writerErrors|spansLost)$/ { print "-", substr($1, 2), $3; next }
    $1 ~ /^\/identities\/[0-9]+\/totals\/[^\/]+$/ {
      split($1, p, "/")
      if (p[3] in id) print id[p[3]], p[5], $3
    }'
}

## @description  Gives the server time of a status snapshot (which: start or stop).
## @return       Writes the epoch milliseconds to stdout and exits 0, or returns 1 without a time.
ck_trace_time() {
  local value
  value="$(pb_json_get /timeMillis "$(pb_json_flat "$PX_RUN_DIR/traces/status-$1.json" \
    2>/dev/null)" 2>/dev/null)" || return "$PX_EXIT_FAIL"
  [[ $value =~ $PX_RE_INT ]] || return "$PX_EXIT_FAIL"
  printf '%s\n' "$value"
}

# Client 0 runs the client JVMs of a run. A traced Pherf fleet adds its running agent instances.
## @description  Lists the armed instances of the run as role and index rows.
## @return       Writes the rows to stdout and exits 0.
ck_trace_armed() {
  printf 'client\t0\n'
  ! pb_trace_tier "$PX_RUN_DIR/cluster/topology.env" || pb_trace_tier_rows "$CK_SCOPE" ||
    true
}

# Client 0 takes the ratio through px-trace-arm. A Pherf agent takes it through its own wrapper,
# which writes the file that its child JVMs read when they start.
## @description  Arms the traced instances of the run at a ratio (ratio), or disarms them
##               (--disarm).
## @return       Returns 0, or 1 after the fail row of the step.
ck_trace_arm() {
  local role index status=0 failed="" step=arm ratio=${1:-}
  [ "$1" != --disarm ] || step=disarm
  [ "$step" = arm ] || ratio=0
  while IFS="$PX_TAB" read -r role index; do
    [ -n "$role" ] || continue
    if [ "$role" = pherf-agent ]; then
      ck_exec "$role" "$index" 'exec "$@"' "$PB_TRACE_AGENT_CONF" "$CK_RUN_ID" "$ratio" ||
        status=$?
    elif [ "$step" = arm ]; then
      ck_exec "$role" "$index" 'exec px-trace-arm "$@"' "$CK_RUN_ID" "$1" phoenix-client ||
        status=$?
    else
      ck_exec "$role" "$index" 'exec px-trace-arm "$@"' --disarm "$CK_RUN_ID" || status=$?
    fi
    [ "$status" = 0 ] || failed="$failed $role-$index:exit-$status"
    status=0
  done <<ROWS_EOF
$(ck_trace_armed)
ROWS_EOF
  [ -n "$failed" ] || return 0
  pb_collector trace "$step" fail "" \
    "px-trace-arm failed in${failed}, output in logs/collect.log"
  return "$PX_EXIT_FAIL"
}

# The store kind and the site flag come from topology.env, which never holds the store URL or the
# store directory.
## @description  Writes traces/config.tsv with the settings of the run (ratio).
## @return       Returns 0, or 1 when the file cannot be written.
ck_trace_config() {
  local topo="$PX_RUN_DIR/cluster/topology.env" servers
  servers="$(pb_json_rows "$(pb_json_flat "$PX_RUN_DIR/traces/status-start.json" 2>/dev/null)" \
    /serverServiceNames | awk 'NF { s = s (s == "" ? "" : ",") $0 } END { print s }')"
  {
    printf 'key\tvalue\n'
    px_tsv_row ratio "$1"
    px_tsv_row agent_version "$(pb_env_value PX_TRACE_AGENT_VERSION "$topo")"
    px_tsv_row servers "$(px_tsv_clean "$servers")"
    px_tsv_row store "$(pb_env_value PX_TRACE_STORE "$topo")"
    px_tsv_row store_site "$(pb_env_value PX_TRACE_STORE_SITE "$topo")"
    px_tsv_row statement_text "$(pb_env_value PX_TRACE_STATEMENT_TEXT "$topo")"
    px_tsv_row ui "$(pb_env_value PX_TRACE_UI "$topo")"
  } >"$PX_RUN_DIR/traces/config.tsv" || return "$PX_EXIT_FAIL"
}

## @description  Gives one setting of traces/config.tsv (key).
## @return       Writes the value to stdout and exits 0.
ck_trace_setting() {
  awk -F '\t' -v k="$1" 'NR > 1 && $1 == k { v = $2 } END { print v }' \
    "$PX_RUN_DIR/traces/config.tsv" 2>/dev/null || true
}

# A cluster without PX_TRACE=1 gets one skip row and no call into an instance. Tracing together
# with profile or jfr is allowed. On a traced cluster the server agents run also when the trace
# server does not answer. Thus the confound row records the tracer overhead in each case.
## @description  Starts the trace collector (the names of the collectors that the call starts).
## @return       Returns 0, or 1 when a step wrote a fail row.
ck_trace_start() {
  local names=" $1 " ratio=${PX_TRACE_RATIO:-0.01} status=0 failed=0
  if [ "$(pb_env_value PX_TRACE "$PX_RUN_DIR/cluster/topology.env")" != 1 ]; then
    pb_collector trace cluster skip "" "$(ck_trace_skip_reason)"
  else
    ck_trace_snapshot start || status=$?
    case "$status" in
    0)
      ck_trace_arm "$ratio" || failed=1
      ck_trace_config "$ratio" || failed=1
      ;;
    "$PX_EXIT_NO_OBJECT") ;;
    *) failed=1 ;;
    esac
    case "$names" in
    *" profile "* | *" jfr "*)
      pb_collector trace confound fail "" "profile and jfr samples include the tracer overhead"
      failed=1
      ;;
    esac
  fi
  pb_stage begin collector@trace "Phoenix traces through the trace server"
  return "$failed"
}

# The drain ends when the accepted span count is the same in two reads and the queue is empty. The
# last read is the stop snapshot, so the counters and the window include every drained span.
## @description  Waits within PX_TRACE_DRAIN_S until the trace server holds no queued span, and
##               writes traces/status-stop.json from the last read.
## @return       Returns 0, or 1 after a fail row.
ck_trace_drain() {
  local drain deadline nap=${PX_POLL_INTERVAL_S:-2} file="$PX_RUN_DIR/traces/status-stop.json"
  local rows accepted depth last="" status
  if ! drain="$(px_int_setting PX_TRACE_DRAIN_S 30 1 2>/dev/null)"; then
    pb_collector trace drain fail "" "PX_TRACE_DRAIN_S needs a whole number of at least 1"
    return "$PX_EXIT_FAIL"
  fi
  deadline=$(($(px_epoch_ms) + drain * 1000))
  while :; do
    status=0
    ck_trace_api "" status >"$file.tmp" || status=$?
    if [ "$status" != 0 ]; then
      rm -f "${file:?}.tmp"
      pb_collector trace drain fail "" "$(ck_trace_why status "$status")"
      return "$PX_EXIT_FAIL"
    fi
    rows="$(pb_json_flat "$file.tmp" 2>/dev/null)" || rows=""
    accepted="$(pb_json_get /totals/spans_accepted "$rows" 2>/dev/null)" || accepted=""
    depth="$(pb_json_get /queueDepth "$rows" 2>/dev/null)" || depth=""
    if [ -n "$accepted" ] && [ "$accepted" = "$last" ] && [ "$depth" = 0 ]; then
      mv -f "$file.tmp" "$file"
      pb_collector trace stop ok traces/status-stop.json "the status of the trace server"
      return 0
    fi
    last=$accepted
    if [ "$(px_epoch_ms)" -ge "$deadline" ]; then
      rm -f "${file:?}.tmp"
      pb_collector trace drain fail "" "the trace server did not drain in ${drain}s:" \
        "spans_accepted ${accepted:-unread}, queueDepth ${depth:-unread}"
      return "$PX_EXIT_FAIL"
    fi
    sleep "$nap"
  done
}

## @description  Joins the two status snapshots into traces/counters.tsv and grades the losses.
## @return       Returns 0, or 1 after a fail row.
ck_trace_grade() {
  local dir="$PX_RUN_DIR/traces" file=traces/counters.tsv loss accepted ratio failed=0
  if ! ck_trace_counters "$dir/status-start.json" >"$dir/.start.tsv" ||
    ! ck_trace_counters "$dir/status-stop.json" >"$dir/.stop.tsv"; then
    rm -f "${dir:?}/.start.tsv" "${dir:?}/.stop.tsv"
    pb_collector trace counters fail "" "a status snapshot is not a JSON document"
    return "$PX_EXIT_FAIL"
  fi
  {
    printf 'identity\tcounter\tstart\tstop\tdelta\n'
    ck_join "$dir/.start.tsv" "$dir/.stop.tsv" 2
  } >"$PX_RUN_DIR/$file"
  rm -f "${dir:?}/.start.tsv" "${dir:?}/.stop.tsv"
  pb_collector trace counters ok "$file" "the change of each trace server counter over the run"
  loss="$(awk -F '\t' -v graded=" $CK_TRACE_LOSS " 'NR > 1 && $1 == "-" &&
    index(graded, " " $2 " ") && $5 + 0 > 0 { s = s (s == "" ? "" : ", ") $2 " " $5 }
    END { print s }' "$PX_RUN_DIR/$file")"
  if [ -n "$loss" ]; then
    pb_collector trace loss fail "" "$loss"
    failed=1
  fi
  accepted="$(awk -F '\t' 'NR > 1 && $1 == "-" && $2 == "spans_accepted" { v = $5 }
    END { print v + 0 }' "$PX_RUN_DIR/$file")"
  ratio="$(ck_trace_setting ratio)"
  if [ "$accepted" = 0 ] && awk -v r="$ratio" 'BEGIN { exit !(r + 0 > 0) }'; then
    pb_collector trace accepted fail "" "the trace server accepted no span at ratio $ratio"
    failed=1
  fi
  return "$failed"
}

## @description  Runs one export call of px-trace-api (output file in the bundle, argument...)
##               within the export deadline.
## @return       Returns 0, the px-trace-api exit status, or 124 when the deadline passed.
ck_trace_call() {
  local out="$PX_RUN_DIR/$1" left status=0
  shift
  left=$(((CK_TRACE_DEADLINE - $(px_epoch_ms)) / 1000))
  [ "$left" -ge 1 ] || return "$SB_EXEC_TIMEOUT"
  ck_trace_api "$left" "$@" >"$out" || status=$?
  [ "$status" = 0 ] || rm -f "${out:?}"
  return "$status"
}

## @description  Records the fail row of an export step (command, exit status).
## @return       Returns 1.
ck_trace_export_fail() {
  if [ "$2" = "$SB_EXEC_TIMEOUT" ]; then
    pb_collector trace export fail "" "export deadline reached"
  else
    pb_collector trace export fail "" "$(ck_trace_why "$1" "$2")"
  fi
  return "$PX_EXIT_FAIL"
}

## @description  Walks the trace list of the window (from, to) page by page into traces/index.tsv.
## @return       Returns 0, or 1 after a fail row.
ck_trace_index() {
  local from=$1 to=$2 cursor="" page=0 rows next status=0 file="$PX_RUN_DIR/traces/index.tsv"
  local page_file="$PX_RUN_DIR/traces/.page.json"
  printf 'trace_id\tstart_ns\tduration_ns\tservice\troot_name\terror\tuser\n' >"$file.tmp"
  while :; do
    page=$((page + 1))
    ck_trace_call traces/.page.json traces "$from" "$to" ${cursor:+"$cursor"} || status=$?
    rows=""
    [ "$status" != 0 ] || rows="$(pb_json_flat "$page_file" 2>/dev/null)" || status=1
    rm -f "${page_file:?}"
    if [ "$status" != 0 ]; then
      rm -f "${file:?}.tmp"
      ck_trace_export_fail traces "$status"
      return "$PX_EXIT_FAIL"
    fi
    pb_json_rows "$rows" /traces traceId startNs durationNs service rootName error user |
      awk 'NF' >>"$file.tmp"
    next="$(pb_json_get /nextCursor "$rows" 2>/dev/null)" || next=""
    [ -n "$next" ] || break
    if [ "$page" -ge "$CK_TRACE_PAGES" ]; then
      pb_collector trace cap fail "" "the index walk stopped at $CK_TRACE_PAGES pages"
      break
    fi
    cursor=$next
  done
  mv -f "$file.tmp" "$file"
  pb_collector trace index ok traces/index.tsv "$(($(wc -l <"$file") - 1)) traces in $page pages"
}

# The reader takes only the scalars before the services array of the document. Thus a large span
# file costs one pass and never goes through the JSON reader.
## @description  Tests whether a span file (file) holds a partial trace: orphans or unreadable
##               spans above 0, or incomplete or truncated true.
## @return       Returns 0 for a partial trace, or 1 otherwise.
ck_trace_partial() {
  awk '{ t = t $0 }
    END {
      i = index(t, "\"services\"")
      if (i) t = substr(t, 1, i)
      exit !(t ~ /"(orphans|unreadableSpans)"[ \t]*:[ \t]*[1-9]/ ||
        t ~ /"(incomplete|truncated)"[ \t]*:[ \t]*true/)
    }' "$1"
}

# The slowest list and the error list each give PX_TRACE_KEEP traces, and a trace on both lists is
# exported once. Span files stay raw. The export removes a file that goes over the byte budget, and
# then stops.
## @description  Exports the slowest and the failed traces of the window (from, to) into
##               traces/spans/ and the aggregates into traces/.
## @return       Returns 0, or 1 after a fail row.
ck_trace_export() {
  local from=$1 to=$2 keep budget used=0 size count=0 partial=0 first="" id ids="" list status=0
  local file artifact=traces/services.json name
  keep=${PX_TRACE_KEEP:-50}
  if ! px_trace_keep_valid "$keep"; then
    pb_collector trace export fail "" "PX_TRACE_KEEP needs a whole number from 1 to 500"
    return "$PX_EXIT_FAIL"
  fi
  keep=$((10#$keep))
  if ! budget="$(px_int_setting PX_TRACE_EXPORT_MIB 256 1 2>/dev/null)"; then
    pb_collector trace export fail "" "PX_TRACE_EXPORT_MIB needs a whole number of at least 1"
    return "$PX_EXIT_FAIL"
  fi
  budget=$((budget * 1048576))
  if ! mkdir -p "$PX_RUN_DIR/traces/spans"; then
    pb_collector trace export fail "" "cannot create traces/spans"
    return "$PX_EXIT_FAIL"
  fi
  for list in slowest errors; do
    file="$PX_RUN_DIR/traces/.$list.json"
    ck_trace_call "traces/.$list.json" "$list" "$from" "$to" "$keep" || status=$?
    if [ "$status" != 0 ]; then
      ck_trace_export_fail "$list" "$status"
      return "$PX_EXIT_FAIL"
    fi
    ids="$ids$(pb_json_rows "$(pb_json_flat "$file" 2>/dev/null)" /traces traceId)$PX_NL"
    rm -f "${file:?}"
  done
  for id in $(printf '%s' "$ids" | awk '/^[0-9a-f]+$/ && length($0) == 32 && !seen[$0]++'); do
    file="$PX_RUN_DIR/traces/spans/$id.json"
    ck_trace_call "traces/spans/$id.json" get "$id" || status=$?
    if [ "$status" != 0 ]; then
      ck_trace_export_fail get "$status" || true
      break
    fi
    size="$(wc -c <"$file" | tr -d ' ')"
    if [ $((used + size)) -gt "$budget" ]; then
      rm -f "${file:?}"
      pb_collector trace export fail "" "export budget reached after $count traces"
      status=1
      break
    fi
    used=$((used + size))
    count=$((count + 1))
    if ck_trace_partial "$file"; then
      partial=$((partial + 1))
      [ -n "$first" ] || first="traces/spans/$id.json"
    fi
  done
  if [ "$partial" -gt 0 ]; then
    pb_collector trace completeness fail "$first" \
      "$partial traces with orphans or incomplete spans"
  fi
  [ "$status" = 0 ] || return "$PX_EXIT_FAIL"
  for name in services ops servicemap; do
    ck_trace_call "traces/$name.json" "$name" "$from" "$to" || status=$?
    if [ "$status" != 0 ]; then
      ck_trace_export_fail "$name" "$status"
      return "$PX_EXIT_FAIL"
    fi
  done
  [ "$count" = 0 ] || artifact=traces/spans/
  pb_collector trace export ok "$artifact" "$count traces, $used bytes of span files"
  [ "$partial" = 0 ] || return "$PX_EXIT_FAIL"
}

# The OpenTelemetry exporter of a client logs "Failed to export" when it loses spans. A TLS or SASL
# failure of the store connection shows as an ERROR line in the trace server log. The container logs
# outlive the collection, so the check reads them only from the start of the collection on.
## @description  Checks the client, driver and trace server logs for export and store failures.
## @return       Returns 0, or 1 after a fail row.
ck_trace_logs() {
  local hits="" file role index text since=- start
  start="$(ck_started trace 5)"
  if [[ $start =~ $PX_RE_INT ]]; then
    since=$((($(px_epoch_ms) - start) / 1000 + CK_TRACE_LOG_MARGIN))
  fi
  while IFS="$PX_TAB" read -r role index; do
    [ -n "$role" ] || continue
    text="$(sb_logs "$CK_SCOPE" "$role" "$index" "$since" 2>/dev/null || true)"
    case "$text" in
    *"Failed to export"*) hits="$hits $role-$index" ;;
    esac
  done <<ROWS_EOF
$(ck_trace_armed)
ROWS_EOF
  for file in "$PX_RUN_DIR"/logs/*.log; do
    case "${file##*/}" in
    '*.log' | collect.log | px-collect.log) continue ;;
    esac
    ! grep -q 'Failed to export' "$file" 2>/dev/null || hits="$hits logs/${file##*/}"
  done
  if sb_logs "$CK_SCOPE" traceserver 0 "$since" 2>/dev/null | awk -v ready="$CK_TRACE_READY" '
    index($0, ready) { e = 0; next }
    { for (i = 1; i <= 4 && i <= NF; i++) if ($i == "ERROR") { e++; break } }
    END { exit !e }'; then
    hits="$hits traceserver-0"
  fi
  [ -n "$hits" ] || return 0
  pb_collector trace logs fail "" "export or store failures in the logs of${hits}"
  return "$PX_EXIT_FAIL"
}

# The export steps share one deadline: two verb timeouts from the start of the stop, less the
# drain bound. A second stop after a killed stop runs only the steps that wrote no row.
## @description  Stops the trace collector, records the verdict and closes the stage window.
## @return       Returns 0, or 1 when a step wrote a fail row.
ck_trace_stop() {
  local from to drain status=0
  if [ -f "$PX_RUN_DIR/traces/status-start.json" ] && ck_done trace start; then
    # A bad drain bound gives its fail row in the drain step. Here it only sets the deadline.
    drain="$(px_int_setting PX_TRACE_DRAIN_S 30 1 2>/dev/null)" || drain=30
    CK_TRACE_DEADLINE=$(($(px_epoch_ms) + (2 * CK_VERB - drain) * 1000))
    ck_done trace disarm || ck_trace_arm --disarm || status=1
    if ! ck_done trace stop && ! ck_done trace drain; then
      ck_trace_drain || status=1
    fi
    if ck_done trace stop; then
      ck_done trace counters || ck_trace_grade || status=1
      from="$(ck_trace_time start)" || from=""
      to="$(ck_trace_time stop)" || to=""
      if [ -n "$from" ] && [ -n "$to" ] && ! ck_done trace export; then
        [ "$to" -gt "$from" ] || to=$((from + 1))
        if ! ck_done trace index && ! ck_trace_index "$from" "$to"; then
          status=1
        elif ! ck_trace_export "$from" "$to"; then
          status=1
        fi
      fi
    fi
    ck_done trace logs || ck_trace_logs || status=1
  fi
  ck_verdict trace || status=$?
  pb_stage end collector@trace
  return "$status"
}

# ---------------------------------------------------------------------------
# Session collector dispatch
# ---------------------------------------------------------------------------

# Callers must configure CK_TARGETS and CK_DURATION before invoking the dispatcher. Every emitted
# record is tagged with the collector's PX_RECORD_SOURCE so that its stage end row serves as the
# stop commit point required by invariant 5.
## @description  Starts a session collector (name: profile, jfr, jmx, or trace) in the bound
##               bundle. For trace, the next argument names the collectors that the call starts.
## @return       Returns 0, returns 1 if any target fails, or exits 6 without services.tsv.
ck_start() {
  PX_RECORD_SOURCE="collector:$1"
  export PX_RECORD_SOURCE
  case "$1" in
  profile)
    ck_session_start profile "$CK_PROFILE_START" "async-profiler cpu and alloc" -e cpu,alloc \
      -i 7919us
    ;;
  jfr)
    ck_session_start jfr "$CK_JFR_START" "Java Flight Recorder, settings profile" "px-$CK_RUN_ID"
    ;;
  jmx) ck_jmx_start ;;
  trace) ck_trace_start "${2:-}" ;;
  esac
}

## @description  Stops a session collector (name: profile, jfr, jmx, or trace) in the bound bundle.
## @return       Returns 0 on success, returns 1 if any target fails, or exits 6 when services.tsv
##               is absent.
ck_stop() {
  PX_RECORD_SOURCE="collector:$1"
  export PX_RECORD_SOURCE
  case "$1" in
  profile) ck_session_stop profile profiles "$CK_PROFILE_STOP" ;;
  jfr) ck_session_stop jfr jfr "$CK_JFR_STOP" "px-$CK_RUN_ID" ;;
  jmx) ck_jmx_stop ;;
  trace) ck_trace_stop ;;
  esac
}
