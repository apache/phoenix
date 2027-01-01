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

# Cluster-check runner invoked by px-run after the report verb while the cluster
# is still up. Runs three steps in order:
#   1. Resolves the active threshold set. During a normal run, px-run merges the
#      thresholds before its first verb and exports PX_THRESHOLDS_FILE, which
#      this script uses as-is. When PX_THRESHOLDS_FILE is unset (such as in a
#      direct invocation), pl_thresholds_merge in lib/plugin.sh merges the
#      thresholds into thresholds.properties in the run bundle in precedence
#      order: suites/thresholds.properties, any PX_THRESHOLD_<KEY> values from a
#      run class or config file, key=value lines from each enabled plug-in's
#      thresholds hook in PX_PLUGINS order, and finally operator environment or
#      CLI overrides. Later layers override matching keys while preserving all
#      others, and PX_THRESHOLDS_FILE is exported to point to the merged file.
#   2. Runs the built-in cluster checks (suites/checks/cluster.sh) followed by
#      the steady-state checks (suites/checks/steady.sh).
#   3. Runs each executable under checks/ for every enabled plug-in in name
#      order, bounded by PX_TIMEOUT_VERB, via a hook call named check so
#      hooks.tsv records each run.
#
# Individual checks write their own verdict rows. This runner writes a verdict
# row only when a check cannot run: an ERROR under cluster.thresholds if the
# threshold set is invalid or missing, and an ERROR under cluster.checks,
# steady.checks, or plugin.<id>.<name> if a check script exits non-zero. Any
# malformed threshold line stops execution before checks run. See
# docs/bundle-format.md, section "The cluster checks", for the specification.

CC_HOME="$(cd -P "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
# shellcheck source=SCRIPTDIR/../lib/plugin.sh
. "$CC_HOME/lib/plugin.sh"

set -euo pipefail
px_trap_enable

px_cli_spec <<'EOF'
about Runs the cluster checks of the run that PX_RUN_DIR names: the built-in
+ subjects of suites/checks/cluster.sh and steady.sh, then the checks/ scripts of
+ each enabled plug-in. Each check writes verdict rows to verdicts.tsv of the run.
about Environment: PX_RUN_DIR (required), PX_SCOPE_ID (empty skips the live
+ subjects), PX_BACKEND (default compose), PX_PLUGINS (the plug-ins whose
+ thresholds and checks apply), PX_THRESHOLDS_FILE (the threshold set that
+ px-run merged; unset, this script merges it). px-run passes its configuration
+ files with --config.
exits 1 also means that a check could not run; 2 also an unset PX_RUN_DIR, a
+ threshold line that is not key=number or a PX_THRESHOLDS_FILE that names no
+ file.
EOF

## @description  Executes one plug-in check script (id, directory, script) as a check hook call
##               bounded by PX_TIMEOUT_VERB, recording an error verdict if the script cannot run.
## @return       Exits 0 when the script exits with status 0, or 1 otherwise.
cc_plugin_check() {
  local id=$1 dir=$2 script=$3 name=${3##*/} bound status=0
  bound="$(px_int_setting PX_TIMEOUT_VERB 300 1)" || exit $?
  pl_hook_call "$id" "$dir" check "$PX_RUN_DIR" "$bound" "$script" </dev/null >&2 || status=$?
  [ "$status" != 0 ] || return 0
  sx_verdict "plugin.$id.$name" ERROR "the check script $name of plug-in $id could not run:" \
    "exit $status"
  return "$PX_EXIT_FAIL"
}

px_cli_parse "$@"
# Load configuration files before validating PX_RUN_DIR so that --strict rejects any undeclared
# configuration variable name first.
px_config_load -- ${PX_CLI_FILES[@]+"${PX_CLI_FILES[@]}"}
[ -n "${PX_RUN_DIR:-}" ] ||
  px_die "$PX_EXIT_USAGE" "PX_RUN_DIR is unset: name the bundle of the run"
PX_RUN_DIR="$(px_out_resolve "$PX_RUN_DIR")" || exit $?
[ -d "$PX_RUN_DIR" ] || px_die "$PX_EXIT_USAGE" "PX_RUN_DIR names no directory: $PX_RUN_DIR"
export PX_RUN_DIR PX_RUN_CLASS="${PX_RUN_CLASS:-}" PX_CONTAMINATION="${PX_CONTAMINATION:-}"
export PX_SCOPE_ID="${PX_SCOPE_ID:-}" PX_BACKEND="${PX_BACKEND:-compose}"
export PX_RECORD_SOURCE=check:cluster
export PX_TIMEOUT_VERB

# Resolve the enabled plug-in list once up front so that threshold merging and check execution
# operate on an identical set. An invalid or refused plug-in set is treated as a run usage error.
CC_STATUS=0
CC_PLUGINS="$(pl_enabled || exit "$?")" || CC_STATUS=$?
if px_is_dry_run; then
  [ "$CC_STATUS" = 0 ] || exit "$CC_STATUS"
  px_plan thresholds "$PX_RUN_DIR/thresholds.properties"
  px_plan check suites/checks/cluster.sh
  px_plan check suites/checks/steady.sh
  while IFS="$PX_TAB" read -r CC_ID CC_DIR; do
    [ -n "$CC_ID" ] || continue
    for CC_SCRIPT in "$CC_DIR"/checks/*; do
      { [ -f "$CC_SCRIPT" ] && [ -x "$CC_SCRIPT" ]; } || continue
      px_plan check "$CC_SCRIPT"
    done
  done <<EOF
$CC_PLUGINS
EOF
  exit "$PX_EXIT_OK"
fi
if [ "$CC_STATUS" != 0 ]; then
  sx_verdict cluster.thresholds ERROR "the enabled plug-ins cannot be read: exit $CC_STATUS," \
    "so no check runs"
  exit "$PX_EXIT_USAGE"
fi

# Standard runs inherit a pre-merged threshold file path in PX_THRESHOLDS_FILE from px-run, which
# resolves thresholds before invoking its first verb; direct invocations leave the variable unset,
# requiring this runner to merge the threshold set into the run bundle itself.
if [ -n "${PX_THRESHOLDS_FILE:-}" ]; then
  if [ ! -f "$PX_THRESHOLDS_FILE" ]; then
    sx_verdict cluster.thresholds ERROR "PX_THRESHOLDS_FILE names no file:" \
      "$PX_THRESHOLDS_FILE, so no check runs"
    exit "$PX_EXIT_USAGE"
  fi
else
  PX_THRESHOLDS_FILE="$PX_RUN_DIR/thresholds.properties"
  pl_thresholds_merge "$PX_THRESHOLDS_FILE" "$PX_RUN_DIR" || CC_STATUS=$?
  if [ "$CC_STATUS" != 0 ]; then
    sx_verdict cluster.thresholds ERROR "$PL_REASON, so no check runs"
    exit "$CC_STATUS"
  fi
fi
export PX_THRESHOLDS_FILE

CC_RESULT=0
CC_STATUS=0
for CC_NAME in cluster steady; do
  CC_STATUS=0
  "${BASH:-bash}" "$CC_HOME/suites/checks/$CC_NAME.sh" </dev/null >&2 || CC_STATUS=$?
  if [ "$CC_STATUS" != 0 ]; then
    sx_verdict "$CC_NAME.checks" ERROR "suites/checks/$CC_NAME.sh could not run: exit $CC_STATUS"
    CC_RESULT=$PX_EXIT_FAIL
  fi
done

while IFS="$PX_TAB" read -r CC_ID CC_DIR; do
  [ -n "$CC_ID" ] || continue
  for CC_SCRIPT in "$CC_DIR"/checks/*; do
    { [ -f "$CC_SCRIPT" ] && [ -x "$CC_SCRIPT" ]; } || continue
    cc_plugin_check "$CC_ID" "$CC_DIR" "$CC_SCRIPT" || CC_RESULT=$PX_EXIT_FAIL
  done
done <<EOF
$CC_PLUGINS
EOF
exit "$CC_RESULT"
