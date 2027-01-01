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

# Built-in cluster health checks, invoked once per run by suites/check-cluster.sh
# after combining the active thresholds. Each of the nine check subjects writes
# one verdict row keyed as cluster.<subject> with source check:cluster:
#
#   wrapper        Evaluates driver verbs that px-run stopped at a time limit or
#                  that a signal terminated.
#   restart        Tracks cluster instances that restarted, exited, or vanished
#                  without a planned action.
#   oom            Audits out-of-memory kills and compares peak memory usage
#                  against the configured limit.
#   log            Scans instance logs of the run for ERROR, FATAL, and WARN
#                  lines.
#   trace          Verifies the trace agent settings and the agent of each
#                  HBase server on a traced cluster.
#   gc             Measures the longest garbage-collection pause recorded during
#                  the run across each JVM instance.
#   resources      Detects memory, heap, or CPU shortfalls within the timed
#                  windows of a measurement run, marking timing evidence ADVISORY.
#   recovery       Evaluates the mttr of each disruption against the two-minute
#                  recovery gate.
#   post_recovery  Verifies instance readiness and runs the bootstrap probe after
#                  a disruption.
#
# Four design rules shape these checks:
#   1. All evidence comes only from the run bundle and the substrate contract,
#      never from a container runtime directly, so the checks run unchanged on
#      every backend.
#   2. Every threshold is loaded from PX_THRESHOLDS_FILE through sx_threshold;
#      this file contains no hardcoded threshold literals.
#   3. Any subject that lacks sufficient evidence records a SKIP verdict with
#      the reason, and no subject prevents later subjects from running.
#   4. No check spawns a program inside a daemon instance, because starting an
#      auxiliary JVM next to a tightly sized daemon can push it over its memory
#      limit. Checks inspect daemon state only through sb_logs, sb_copy_out, and
#      the instance inventory, while active helper programs run in client 0.
#
# See docs/bundle-format.md, section "The cluster checks", for the specification.

CK_HOME="$(cd -P "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
# shellcheck source=SCRIPTDIR/../../lib/bundle.sh
. "$CK_HOME/lib/bundle.sh"
# shellcheck source=SCRIPTDIR/../../lib/backend/contract.sh
. "$CK_HOME/lib/backend/contract.sh"

set -euo pipefail
px_trap_enable

CK_RUN=""
CK_REC=""
CK_START_MS=""
# Holds the scope inventory as one row per instance containing role, index, state, and ready.
CK_INV=""
# Remains empty when ck_inventory reads the inventory, or records the reason why it could not.
CK_INV_GAP=""
CK_VALUE=""
# Records the highest memory peak observed by ck_oom as "percent% in role/index" for ck_resources.
CK_PEAK=""

px_cli_spec <<'EOF'
about Runs the nine cluster subjects of the harness against the run that
+ PX_RUN_DIR names, with the thresholds of PX_THRESHOLDS_FILE.
+ suites/check-cluster.sh calls it, and a direct call needs both names.
exits 2 also means an unset PX_RUN_DIR or PX_THRESHOLDS_FILE.
EOF

## @description  Resolves one threshold (subject, key) into CK_VALUE, or records an ERROR row for
##               the subject when that key is absent.
## @return       Returns exit 0 when the key is present, or exit 1 after recording the ERROR row.
ck_threshold() {
  CK_VALUE="$(sx_threshold "$2" || exit "$?")" && return 0
  sx_verdict "cluster.$1" ERROR "the threshold $2 is absent from $PX_THRESHOLDS_FILE"
  return "$PX_EXIT_FAIL"
}

## @description  Tests whether a numeric value (value, limit) is greater than the given limit.
## @return       Returns exit 0 when the value is above the limit, or exit 1 otherwise.
ck_over() { awk -v v="$1" -v m="$2" 'BEGIN { exit !(v + 0 > m + 0) }'; }

## @description  Records a SKIP row for a subject requiring a live cluster when none is available.
## @return       Returns exit 0 when the inventory is available, or exit 1 after the SKIP row.
ck_live() {
  [ -n "$CK_INV_GAP" ] || return 0
  sx_verdict "cluster.$1" SKIP "$CK_INV_GAP"
  return "$PX_EXIT_FAIL"
}

## @description  Loads the instance inventory of the active scope into CK_INV, or records the
##               reason it is unavailable in CK_INV_GAP.
## @return       Returns exit 0.
ck_inventory() {
  local rows status=0 role index state ready
  if [ -z "${PX_SCOPE_ID:-}" ]; then
    CK_INV_GAP="no cluster: the run names no scope"
    return 0
  fi
  sb_load "${PX_BACKEND:-compose}"
  rows="$(sb_list "$PX_SCOPE_ID" || exit "$?")" || status=$?
  if [ "$status" != 0 ]; then
    CK_INV_GAP="the inventory of scope $PX_SCOPE_ID cannot be read: exit $status"
    return 0
  fi
  role="$(sb_schema_index instance role)"
  index="$(sb_schema_index instance index)"
  state="$(sb_schema_index instance state)"
  ready="$(sb_schema_index instance ready)"
  CK_INV="$(printf '%s\n' "$rows" | awk -F '\t' -v r="$role" -v i="$index" -v s="$state" \
    -v y="$ready" 'NF { print $r "\t" $i "\t" $s "\t" $y }')"
  [ -n "$CK_INV" ] || CK_INV_GAP="scope $PX_SCOPE_ID holds no instance"
}

## @description  Evaluates the wrapper subject by counting verb rows terminated by a time limit or
##               a signal.
## @return       Returns exit 0.
ck_wrapper() {
  local rows result count total list
  rows="$(pb_record_rows verb "$CK_REC")"
  if [ -z "$rows" ]; then
    sx_verdict cluster.wrapper SKIP "no verb row: no driver verb ran"
    return 0
  fi
  ck_threshold wrapper wrapper.terminations.max || return 0
  # Each verb record row contains the columns verb, exit_code, elapsed_ms, and timed_out.
  result="$(printf '%s\n' "$rows" | awk -F '\t' 'NF {
      total++
      if ($4 == 1 || $2 + 0 > 128) {
        n++
        list = list " " $1 ":" $2 ($4 == 1 ? ":timed-out" : "")
      }
    } END { printf "%d\t%d\t%s\n", n, total, list }')"
  count="$(px_tsv_field 1 "$result")"
  total="$(px_tsv_field 2 "$result")"
  list="$(px_tsv_field 3 "$result")"
  if ck_over "$count" "$CK_VALUE"; then
    sx_verdict cluster.wrapper FAIL "$count of $total verbs ended by a time limit or a" \
      "signal:$list; wrapper.terminations.max=$CK_VALUE"
  else
    sx_verdict cluster.wrapper PASS "$count of $total verbs ended by a time limit or a" \
      "signal; wrapper.terminations.max=$CK_VALUE"
  fi
}

## @description  Reads the previous container log for each instance (role/index words) into
##               logs/instance/<role>-<index>.previous.log for the verdict detail.
## @return       Writes one note per instance prefixed with "; " to stdout and returns exit 0.
ck_previous_logs() {
  local key role index file status
  [ -n "${PX_SCOPE_ID:-}" ] || return 0
  mkdir -p "$CK_RUN/logs/instance" || return 0
  for key in ${1:-}; do
    role=${key%/*} index=${key#*/}
    file="logs/instance/$role-$index.previous.log"
    status=0
    sb_logs "$PX_SCOPE_ID" "$role" "$index" - 1 >"$CK_RUN/$file" 2>/dev/null || status=$?
    if [ "$status" = 0 ]; then
      printf '; the previous log of %s is %s' "$key" "$file"
    else
      rm -f "$CK_RUN/$file"
      printf '; no previous log of %s, exit %s' "$key" "$status"
    fi
  done
}

## @description  Reports each instance not named by an anomaly row (keys) whose live restart count
##               rose above its post-run or pre-run snapshot count.
## @return       Writes "role/index before after" lines to stdout and returns exit 0.
ck_restart_live() {
  local rows named=" ${1:-}" live role index count base status=0
  [ -z "$CK_INV_GAP" ] || return 0
  rows="$(pb_record_rows restart "$CK_REC")"
  [ -n "$rows" ] || return 0
  live="$(sb_restart_count "$PX_SCOPE_ID" 2>/dev/null || exit "$?")" || status=$?
  [ "$status" = 0 ] || return 0
  # Each restart record row contains phase, role, index, and count. Because the post-run snapshot
  # count already reflects every planned action executed during the run, any subsequent increase
  # represents an unplanned restart. Any instance without a pre-run snapshot row is newly created.
  while IFS="$PX_TAB" read -r role index count; do
    { [ -n "$role" ] && [[ $count =~ $PX_RE_INT ]]; } || continue
    case "$named" in
    *" $role/$index "*) continue ;;
    esac
    base="$(printf '%s\n' "$rows" | awk -F '\t' -v r="$role" -v i="$index" '
      $2 == r && $3 == i { b[$1] = $4 }
      END { if ("post" in b) print b["post"]; else if ("pre" in b) print b["pre"] }')"
    [[ $base =~ $PX_RE_INT ]] || continue
    [ "$count" -le "$base" ] || printf '%s/%s %s %s\n' "$role" "$index" "$base" "$count"
  done <<EOF
$live
EOF
}

## @description  Evaluates the restart subject from diff rows marked unplanned or vanished, abort
##               rows, and live restart counts exceeding the snapshots.
## @return       Returns exit 0.
ck_restart() {
  local diffs aborts result count list known unknown sev keys live key before after
  diffs="$(pb_record_rows diff "$CK_REC")"
  aborts="$(pb_record_rows abort "$CK_REC")"
  # Each diff row contains role, index, before, after, verdict, pre_state, and post_state. An
  # unknown verdict indicates that px-run could not read the post-run inventory, so that row does
  # not constitute evidence.
  result="$(printf '%s\n' "$diffs" | awk -F '\t' '$5 == "unknown" { u++ }
    $5 != "" && $5 != "unknown" { k++ } END { printf "%d\t%d\n", k, u }')"
  known="$(px_tsv_field 1 "$result")"
  unknown="$(px_tsv_field 2 "$result")"
  if [ -z "$aborts" ] && [ "$known" = 0 ]; then
    sx_verdict_row cluster.restart SKIP count "no abort row and no readable diff row: px-run" \
      "recorded no post-run snapshot, or $unknown instances were unreadable"
    return 0
  fi
  ck_threshold restart restart.unplanned.max || return 0
  # Each affected instance is counted only once regardless of how many rows reference it. The
  # pb_anomaly_rows helper aggregates each anomalous instance along with its state change, restart
  # counts, termination reason, and out-of-memory evidence recorded by px-run.
  # shellcheck disable=SC1004 # The backslash newline continues the awk statement.
  result="$(pb_anomaly_rows "$CK_REC" | awk -F "$PB_US" 'NR > 1 {
      n++; keys = keys $1 "/" $2 " "
      list = list " " $1 "/" $2 " (" $3 "; restarts " ($4 == "" ? "?" : $4) " to " \
        ($5 == "" ? "?" : $5) "; reason " ($6 == "" ? "unknown" : $6) \
        ($7 == "" ? "" : ", exit " $7) "; oom " ($8 == "" ? "unknown" : $8) ")"
    } END { printf "%d\t%s\t%s\n", n, list, keys }')"
  count="$(px_tsv_field 1 "$result")"
  list="$(px_tsv_field 2 "$result")"
  keys="$(px_tsv_field 3 "$result")"
  live="$(ck_restart_live "$keys")"
  while read -r key before after; do
    [ -n "$key" ] || continue
    count=$((count + 1))
    keys="$keys$key "
    list="$list $key (restart count $before to $after after the post-run snapshot)"
  done <<EOF
$live
EOF
  [ -z "$list" ] || list=":$list"
  [ "$unknown" = 0 ] || list="$list; $unknown instances unreadable after the run"
  sev=PASS
  if ck_over "$count" "$CK_VALUE"; then
    sev=ERROR
    list="$list$(ck_previous_logs "$keys")"
  fi
  sx_verdict_row cluster.restart "$sev" count "$count instances changed with no planned" \
    "action$list; restart.unplanned.max=$CK_VALUE"
}

# Evaluates the oom subject by combining recorded oom rows with the live out-of-memory status of
# each instance to count kills, and by analyzing sample rows to determine the peak memory usage of
# each role relative to its limit.
## @description  Evaluates the oom subject for out-of-memory kills and role peak memory usage.
## @return       Returns exit 0.
ck_oom() {
  local kills rows samples role index state ready out status column c_role c_index c_mem
  local c_limit peaks count kill_list peak_who peak_pct kill_max peak_max
  rows="$(pb_record_rows oom "$CK_REC")"
  # Each oom row in the run record consists of the role, index, oom, and evidence fields.
  kills="$(printf '%s\n' "$rows" | awk -F '\t' '$3 == "yes" { print $1 "/" $2 }')"
  if [ -z "$CK_INV_GAP" ]; then
    column="$(sb_schema_index oom oom)"
    while IFS="$PX_TAB" read -r role index state ready; do
      [ -n "$role" ] || continue
      status=0
      out="$(sb_oom_killed "$PX_SCOPE_ID" "$role" "$index" || exit "$?")" || status=$?
      [ "$status" = 0 ] || continue
      if [ "$(px_tsv_field "$column" "$out" || true)" = yes ]; then
        kills="$kills$PX_NL$role/$index"
      fi
    done <<EOF
$CK_INV
EOF
  fi
  samples="$(pb_record_rows sample "$CK_REC")"
  if [ -z "$rows" ] && [ -n "$CK_INV_GAP" ] && [ -z "$samples" ]; then
    sx_verdict_row cluster.oom SKIP count "no oom row, no sample row and $CK_INV_GAP"
    return 0
  fi
  ck_threshold oom oom.kills.max || return 0
  kill_max=$CK_VALUE
  ck_threshold oom oom.peak_pct.max || return 0
  peak_max=$CK_VALUE
  kills="$(printf '%s\n' "$kills" | awk 'NF && !($0 in s) { s[$0] = 1; n++; l = l " " $0 }
    END { printf "%d\t%s\n", n, l }')"
  count="$(px_tsv_field 1 "$kills")"
  kill_list="$(px_tsv_field 2 "$kills")"
  # Each sample row in the run record prepends the collection phase to the standard sample schema.
  # The peak for a role is the highest percentage of its memory limit reached by any of its
  # instances in any sample; samples without a configured limit produce no peak.
  c_role=$(($(sb_schema_index sample role) + 1))
  c_index=$(($(sb_schema_index sample index) + 1))
  c_mem=$(($(sb_schema_index sample mem_bytes) + 1))
  c_limit=$(($(sb_schema_index sample mem_limit_bytes) + 1))
  peaks="$(printf '%s\n' "$samples" | awk -F '\t' -v r="$c_role" -v i="$c_index" \
    -v m="$c_mem" -v l="$c_limit" '$l + 0 > 0 && $m != "" {
      pct = 100 * $m / $l
      if (!($r in best)) order[++n] = $r
      if (!($r in best) || pct > best[$r]) {
        best[$r] = pct; who[$r] = $r "/" $i; cap[$r] = $l / 1048576
      }
    } END {
      top = -1
      for (k = 1; k <= n; k++) {
        x = order[k]
        list = list sprintf(" %s %.1f%% of %d MiB,", who[x], best[x], cap[x])
        if (best[x] > top) { top = best[x]; name = who[x] }
      }
      sub(/,$/, "", list)
      if (n) printf "%s\t%.1f\t%s\n", name, top, list
    }')"
  peak_who="$(px_tsv_field 1 "$peaks" || true)"
  peak_pct="$(px_tsv_field 2 "$peaks" || true)"
  peaks="$(px_tsv_field 3 "$peaks" || true)"
  [ -z "$peak_pct" ] || CK_PEAK="$peak_pct% in $peak_who"
  [ -n "$peaks" ] || peaks=" no sample with a limit"
  # Continuous monitor samples collected during the run supplement the two boundary snapshots.
  case "$PX_NL$samples" in
  *"${PX_NL}monitor$PX_TAB"*) ;;
  *) peaks="$peaks, from the snapshots only" ;;
  esac
  if ck_over "$count" "$kill_max"; then
    sx_verdict_row cluster.oom ERROR count "$count out-of-memory kills:$kill_list;" \
      "peaks:$peaks; oom.kills.max=$kill_max$(ck_previous_logs "$kill_list")"
  elif [ -n "$peak_pct" ] && ck_over "$peak_pct" "$peak_max"; then
    sx_verdict_row cluster.oom FAIL count "$peak_who peaked at $peak_pct% of its limit;" \
      "peaks:$peaks; oom.peak_pct.max=$peak_max"
  else
    sx_verdict_row cluster.oom PASS count "$count out-of-memory kills; peaks:$peaks;" \
      "oom.kills.max=$kill_max oom.peak_pct.max=$peak_max"
  fi
}

# Archives the log output generated by each instance since the run began under logs/instance/, and
# tallies ERROR, FATAL, and WARN lines while excluding instances targeted by a planned action, log
# lines falling within a disruption recovery window, and lines matched by the allow list.
## @description  Evaluates the log subject by counting ERROR, FATAL, and WARN lines in
##               logs/instance/.
## @return       Returns exit 0, or exits 1 when logs/instance/ cannot be created.
ck_log() {
  local role index state ready since="-" file status counts errors=0 warnings=0 seen=0
  local error_list="" skipped="" gaps="" first="" e w x line err_max warn_max windows=""
  local excused=0 injected recovered low allow hbase hadoop allowed=0 allowed_ids="" id
  local over_ids="" tier="" loader="" tracer=""
  ck_live log || return 0
  if [[ $CK_START_MS =~ $PX_RE_INT ]]; then
    since=$((($(px_epoch_ms) - CK_START_MS) / 1000 + 2))
  fi
  mkdir -p "$CK_RUN/logs/instance" || px_die "$PX_EXIT_FAIL" "cannot create $CK_RUN/logs/instance"
  # Each disruption defines a recovery window spanning from fault injection to cluster recovery.
  # Because a planned fault intentionally causes peer instances to log errors (for example, a
  # DataNode whose write pipeline breaks when a RegionServer is killed), log lines falling within a
  # recovery window are excluded from the tally. Any line emitted after recovery completes is
  # counted normally, while the post_recovery subject verifies that no residual faults remain. Each
  # window is formatted as a pair of UTC timestamps ("YYYY-MM-DD HH:MM:SS") padded with 2 s of
  # slack at each end to account for one-second log timestamp resolution and minor clock skew
  # between the host and the instances.
  while IFS="$PX_TAB" read -r _ injected recovered _; do
    [[ $injected =~ $PX_RE_INT && $recovered =~ $PX_RE_INT ]] || continue
    px_utc_fields "$((injected / 1000 - 2))"
    low=${PX_UTC_TEXT%Z}
    px_utc_fields "$((recovered / 1000 + 2))"
    low="$low|${PX_UTC_TEXT%Z}"
    windows="$windows${windows:+|}${low//T/ }"
  done <<EOF
$(pb_record_rows recover "$CK_REC")
EOF
  # Each entry in the allow list suites/log-allow.txt applies only to the releases running in this
  # cluster, and the verdict detail names each entry that matched a log line.
  allow="$CK_HOME/suites/log-allow.txt"
  [ -f "$allow" ] || allow=/dev/null
  hbase="$(pb_env_value PX_DIST_HBASE_VERSION "$CK_RUN/cluster/topology.env")"
  hadoop="$(pb_env_value PX_DIST_HADOOP_VERSION "$CK_RUN/cluster/topology.env")"
  # Instances belonging to the pherf group form the load generator rather than the cluster under
  # test; the bundle still archives their logs, but their log lines are excluded from the tally.
  tier=" $(awk -F '\t' '!/^#/ && $4 == "pherf" { printf "%s/%s ", $2, $3 }' \
    "$CK_RUN/cluster/services.tsv" 2>/dev/null)"
  while IFS="$PX_TAB" read -r role index state ready; do
    [ -n "$role" ] || continue
    file="$CK_RUN/logs/instance/$role-$index.log"
    status=0
    sb_logs "$PX_SCOPE_ID" "$role" "$index" "$since" >"$file" || status=$?
    if [ "$status" != 0 ]; then
      gaps="$gaps $role/$index:exit-$status"
      continue
    fi
    case "$tier" in
    *" $role/$index "*)
      loader="$loader $role/$index"
      continue
      ;;
    esac
    # The trace server is a harness service and not part of the cluster under test. The trace
    # collector reads its log for store failures, so its lines are excluded from the tally.
    if [ "$role" = traceserver ]; then
      tracer="$tracer $role/$index"
      continue
    fi
    # The bundle still archives the log of an instance covered by a planned action, but its log
    # lines are excluded from the tally because a planned kill intentionally induces error output.
    if [[ $CK_START_MS =~ $PX_RE_INT ]] &&
      sb_planned_contains "$PX_SCOPE_ID" "$role" "$index" "$CK_START_MS"; then
      skipped="$skipped $role/$index"
      continue
    fi
    seen=$((seen + 1))
    # Both the log4j layouts and the container image scripts emit the severity level as a
    # standalone token within the first four whitespace-delimited fields, so stack trace frames
    # or log messages that merely quote a level name are not counted. Each log line begins with a
    # UTC timestamp formatted as "YYYY-MM-DD HH:MM:SS" (or with a T separator in image logs),
    # whose text representation sorts in chronological order. A line matches an allow-list entry
    # when it has the entry's level, places the entry's logger right after the "] " closing the
    # thread name, and its message matches the entry's regex. Each entry excuses at most its max
    # lines per log file; extra matches are counted normally since a benign message repeating
    # excessively can signal a real fault.
    counts="$(awk -v windows="$windows" -v allow="$allow" -v hbase="$hbase" \
      -v hadoop="$hadoop" '
      BEGIN {
        n = split(windows, b, "|")
        re = "^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]$"
      }
      function excused(line,   t, k) {
        t = substr(line, 1, 19)
        sub(/T/, " ", t)
        if (n == 0 || t !~ re) return 0
        for (k = 1; k < n; k += 2) if (t >= b[k] && t <= b[k + 1]) return 1
        return 0
      }
      # Compares two release versions numerically component by component, returning -1, 0, or 1.
      function vcmp(p, q,   x, y, i, m) {
        m = split(p, x, ".")
        if (split(q, y, ".") > m) m = split(q, y, ".")
        for (i = 1; i <= m; i++) {
          if (x[i] + 0 < y[i] + 0) return -1
          if (x[i] + 0 > y[i] + 0) return 1
        }
        return 0
      }
      # Reports the allow-list entry matching a log line at the given severity level, or 0 when no
      # entry matches.
      function allowed(line, level,   k, v, i, rest) {
        for (k = 1; k <= a; k++) {
          if (alevel[k] != level) continue
          v = acomp[k] == "hbase" ? hbase : (acomp[k] == "hadoop" ? hadoop : "")
          if (v == "" || vcmp(v, asince[k]) < 0 || vcmp(v, auntil[k]) > 0) continue
          i = index(line, "] " alogger[k] ": ")
          if (i == 0) continue
          rest = substr(line, i + length(alogger[k]) + 4)
          if (rest ~ amsg[k]) return k
        }
        return 0
      }
      FILENAME == allow {
        if ($0 ~ /^#/ || !index($0, "=")) next
        key = substr($0, 1, index($0, "=") - 1)
        val = substr($0, index($0, "=") + 1)
        if (key == "id") aid[++a] = val
        else if (key == "level") alevel[a] = val
        else if (key == "logger") alogger[a] = val
        else if (key == "message") amsg[a] = val
        else if (key == "max") amax[a] = val + 0
        else if (key == "release") {
          split(val, r, " ")
          acomp[a] = r[1]
          asince[a] = r[2]
          auntil[a] = r[3]
        }
        next
      }
      {
        for (i = 1; i <= 4 && i <= NF; i++) {
          if ($i != "ERROR" && $i != "FATAL" && $i != "WARN") continue
          if (excused($0)) { x++; break }
          k = allowed($0, $i)
          if (k && ++hit[k] <= amax[k]) {
            if (hit[k] == 1) ids = ids " " aid[k]
            y++
            break
          }
          if ($i == "WARN") { w++; break }
          e++; if (f == "") f = $0; break
        }
      } END {
        for (k = 1; k <= a; k++) if (hit[k] > amax[k]) over = over " " aid[k]
        printf "%d\t%d\t%d\t%s\t%d\t%s\t%s\n", e, w, x, substr(f, 1, 160), y, ids, over
      }' "$allow" "$file")"
    e="$(px_tsv_field 1 "$counts")"
    w="$(px_tsv_field 2 "$counts")"
    x="$(px_tsv_field 3 "$counts")"
    line="$(px_tsv_field 4 "$counts")"
    allowed=$((allowed + $(px_tsv_field 5 "$counts")))
    for id in $(px_tsv_field 6 "$counts"); do
      case " $allowed_ids " in
      *" $id "*) ;;
      *) allowed_ids="$allowed_ids $id" ;;
      esac
    done
    for id in $(px_tsv_field 7 "$counts"); do
      case " $over_ids " in
      *" $id "*) ;;
      *) over_ids="$over_ids $id" ;;
      esac
    done
    excused=$((excused + x))
    errors=$((errors + e))
    warnings=$((warnings + w))
    [ "$e" = 0 ] || error_list="$error_list $role/$index:$e"
    [ -n "$first" ] || first=$line
  done <<EOF
$CK_INV
EOF
  [ -z "$skipped" ] || skipped="; planned action, kept and not counted:$skipped"
  [ -z "$loader" ] || skipped="$skipped; load generator, kept and not counted:$loader"
  [ -z "$tracer" ] || skipped="$skipped; trace server, kept and not counted:$tracer"
  [ "$excused" = 0 ] || skipped="$skipped; $excused lines in a recovery window, not counted"
  [ -z "$gaps" ] || gaps="; unreadable:$gaps"
  if [ "$seen" = 0 ]; then
    sx_verdict_row cluster.log SKIP count "no instance log was counted$skipped$gaps"
    return 0
  fi
  # Instance logs are archived above regardless of whether threshold resolution succeeds, because
  # the threshold values are needed only when evaluating the final verdict.
  ck_threshold log log.errors.max || return 0
  err_max=$CK_VALUE
  ck_threshold log log.warnings.max || return 0
  warn_max=$CK_VALUE
  line="$errors ERROR or FATAL lines${error_list:+ (${error_list# })}, $warnings WARN lines"
  line="$line in $seen logs; log.errors.max=$err_max log.warnings.max=$warn_max$skipped$gaps"
  [ "$allowed" = 0 ] || line="$line; $allowed allowed:$allowed_ids"
  [ -z "$over_ids" ] || line="$line; over the max of the allow list, counted:$over_ids"
  if ck_over "$errors" "$err_max"; then
    sx_verdict_row cluster.log FAIL count "$line; first: $first"
  elif ck_over "$warnings" "$warn_max"; then
    sx_verdict_row cluster.log ADVISORY count "$line"
  else
    sx_verdict_row cluster.log PASS count "$line"
  fi
}

## @description  Resolves the timed windows of the run as every closed steady@ window, falling back
##               to the closed verb@run window when no closed steady@ window exists.
## @return       Emits "anchor start_ms end_ms" rows to stdout and returns exit 0.
ck_windows() {
  local pairs rows
  pairs="$(pb_stage_pairs "$CK_RUN/stages.tsv" | awk -F '\t' '$3 != ""')"
  rows="$(printf '%s\n' "$pairs" | awk -F '\t' '$1 ~ /^steady@/ { print $1 "\t" $2 "\t" $3 }')"
  [ -n "$rows" ] || rows="$(printf '%s\n' "$pairs" |
    awk -F '\t' '$1 == "verb@run" { print $1 "\t" $2 "\t" $3 }')"
  [ -z "$rows" ] || printf '%s\n' "$rows"
}

## @description  Converts "anchor start_ms end_ms" time window rows into the "low|high|..." UTC
##               timestamp bounds expected by ck_gc_lines, widened to whole seconds.
## @return       Emits the formatted bounds to stdout and returns exit 0.
ck_gc_bounds() {
  local start end low bounds=""
  while IFS="$PX_TAB" read -r _ start end; do
    [[ $start =~ $PX_RE_INT && $end =~ $PX_RE_INT ]] || continue
    px_utc_fields "$((start / 1000))"
    low=${PX_UTC_TEXT%Z}
    px_utc_fields "$(((end + 999) / 1000))"
    bounds="$bounds${bounds:+|}$low|${PX_UTC_TEXT%Z}"
  done <<EOF
$1
EOF
  printf '%s\n' "$bounds"
}

# The container image decorates each GC log line with time, uptime, level, and tags. Because the
# containers run in UTC and the time decoration opens each line as [YYYY-MM-DDTHH:MM:SS.mmm+0000],
# the first 19 characters of the timestamp sort chronologically. Any line lacking a time decoration
# cannot be placed in time and is therefore retained.
## @description  Filters GC log files (bounds, file...) to emit lines falling within the given
##               "low|high|..." bounds, all lines when bounds are empty, and all undated lines.
## @return       Emits the selected log lines to stdout and returns exit 0.
ck_gc_lines() {
  local bounds=$1
  shift
  awk -v bounds="$bounds" 'BEGIN {
      n = split(bounds, b, "|")
      re = "^\\[[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]"
    }
    n == 0 || $0 !~ re { print; next }
    {
      t = substr($0, 2, 19)
      for (k = 1; k < n; k += 2) if (t >= b[k] && t <= b[k + 1]) { print; next }
    }' "$@"
}

# bin/hbase falls back to the agent in its own lib/trace when the configured agent path does not
# exist. Thus the check reads both the recorded agent settings and the JVM arguments that HBase logs
# at startup. The settings file comes from the log directory through sb_copy_out, so the check
# starts no process in a daemon instance. A bad PX_TIMEOUT_VERB stops the check with exit 2.
## @description  Evaluates the trace subject from the trace-agent.env file and the daemon log of
##               each HBase server on a cluster whose topology.env holds PX_TRACE=1.
## @return       Returns 0, exits 1 when it cannot create logs/trace-agent/, or exits 2.
ck_trace() {
  local role index state ready bound logdir file status service text bad="" found=0
  local agent=/opt/px-tools/trace/opentelemetry-javaagent.jar
  if [ "$(pb_env_value PX_TRACE "$CK_RUN/cluster/topology.env")" != 1 ]; then
    sx_verdict_row cluster.trace SKIP count "the cluster is not traced, topology.env holds no" \
      "PX_TRACE=1"
    return 0
  fi
  ck_live trace || return 0
  bound="$(px_int_setting PX_TIMEOUT_VERB 300 1)" || exit $?
  status=0
  logdir="$(sb_exec "$PX_SCOPE_ID" client 0 "$bound" -- printenv PX_LOG_DIR </dev/null ||
    exit "$?")" || status=$?
  if [ "$status" != 0 ] || [ -z "$logdir" ]; then
    sx_verdict_row cluster.trace SKIP count "client/0 reports no PX_LOG_DIR: exit $status"
    return 0
  fi
  mkdir -p "$CK_RUN/logs/trace-agent" ||
    px_die "$PX_EXIT_FAIL" "cannot create $CK_RUN/logs/trace-agent"
  while IFS="$PX_TAB" read -r role index state ready; do
    case "$role" in
    hbase-master) service='hbase-master' ;;
    regionserver) service='hbase-regionserver' ;;
    *) continue ;;
    esac
    found=$((found + 1))
    file="$CK_RUN/logs/trace-agent/$role-$index.env"
    status=0
    sb_copy_out "$PX_SCOPE_ID" "$role" "$index" "$logdir/trace-agent.env" "$file" \
      2>/dev/null || status=$?
    if [ "$status" != 0 ] || [ ! -f "$file" ]; then
      rm -f "${file:?}"
      bad="$bad $role/$index:no-trace-agent.env"
    else
      grep -qx 'OTEL_TRACES_SAMPLER=parentbased_always_off' "$file" ||
        bad="$bad $role/$index:sampler"
      grep -qx 'OTEL_INSTRUMENTATION_EXECUTORS_ENABLED=true' "$file" ||
        bad="$bad $role/$index:executors"
      grep -qxF "OPENTELEMETRY_JAVAAGENT_PATH=$agent" "$file" ||
        bad="$bad $role/$index:agent-path"
      grep -qx "OTEL_SERVICE_NAME=$service" "$file" || bad="$bad $role/$index:service-name"
    fi
    text="$(sb_logs "$PX_SCOPE_ID" "$role" "$index" 2>/dev/null || true)"
    case "$text" in
    *"-javaagent:$agent"*) ;;
    *) bad="$bad $role/$index:no-javaagent-in-log" ;;
    esac
  done <<EOF
$CK_INV
EOF
  if [ "$found" = 0 ]; then
    sx_verdict_row cluster.trace SKIP count "the inventory holds no HBase server"
  elif [ -n "$bad" ]; then
    sx_verdict_row cluster.trace FAIL count "the trace agent settings are wrong:$bad"
  else
    sx_verdict_row cluster.trace PASS count "$found HBase servers load $agent with the sampler" \
      "parentbased_always_off"
  fi
}

# Copies the unified GC log written by the image for each JVM instance into logs/gc/ using
# sb_copy_out, and identifies the longest garbage-collection pause of the run across the cluster,
# spanning from the first px-run stage timestamp to the post-run snapshot so that pauses from
# cluster startup or from an earlier run on the same cluster are excluded.
## @description  Evaluates the gc subject from the unified JVM GC logs copied into logs/gc/.
## @return       Returns exit 0, or exits 1 when logs/gc/ cannot be created and 2 on a bad
##               PX_TIMEOUT_VERB.
ck_gc() {
  local role index state ready bound logdir file status pause max="" who="" list="" found=0
  local absent="" sev end bounds=""
  ck_live gc || return 0
  ck_threshold gc gc.pause_ms.max || return 0
  bound="$(px_int_setting PX_TIMEOUT_VERB 300 1)" || exit $?
  # Because every role runs from the same container image, the log directory reported by client 0
  # applies to every instance in the cluster. Extracting logs from that path avoids spawning a
  # process inside any daemon instance and still retrieves logs from instances that have exited.
  status=0
  logdir="$(sb_exec "$PX_SCOPE_ID" client 0 "$bound" -- printenv PX_LOG_DIR </dev/null ||
    exit "$?")" || status=$?
  if [ "$status" != 0 ] || [ -z "$logdir" ]; then
    sx_verdict_row cluster.gc SKIP duration "client/0 reports no PX_LOG_DIR: exit $status"
    return 0
  fi
  mkdir -p "$CK_RUN/logs/gc" || px_die "$PX_EXIT_FAIL" "cannot create $CK_RUN/logs/gc"
  end="$(pb_record_rows stage "$CK_REC" | awk -F '\t' '$1 == "snapshot_post" { e = $2 }
    END { print e }')"
  [[ $end =~ $PX_RE_INT ]] || end="$(px_epoch_ms)"
  [[ ! $CK_START_MS =~ $PX_RE_INT ]] ||
    bounds="$(ck_gc_bounds "run$PX_TAB$CK_START_MS$PX_TAB$end")"
  while IFS="$PX_TAB" read -r role index state ready; do
    [ -n "$role" ] || continue
    file="$CK_RUN/logs/gc/$role-$index.log"
    status=0
    sb_copy_out "$PX_SCOPE_ID" "$role" "$index" "$logdir/gc-$role-$index.log" "$file" \
      2>/dev/null || status=$?
    if [ "$status" != 0 ] || [ ! -f "$file" ]; then
      # Instances that do not run a JVM, such as setup, produce no GC log file.
      rm -f "$file"
      absent="$absent $role/$index"
      continue
    fi
    found=$((found + 1))
    # Each pause entry carries the gc tag, includes the word Pause, and places the duration in the
    # final field. The JDK pads the tag block on each line to match the widest tag combination it
    # has emitted so far, as in:
    # [..][info][gc       ] GC(3) Pause Young (Normal) (G1 Evacuation Pause) 51M->12M(256M) 4.567ms
    pause="$(ck_gc_lines "$bounds" "$file" | awk 'match($0, /\[gc *\]/) &&
      index($0, " Pause ") && $NF ~ /^[0-9.]+ms$/ {
        v = substr($NF, 1, length($NF) - 2) + 0; if (v > m) m = v
      } END { printf "%.3f\n", m }')"
    list="$list $role/$index:${pause}ms"
    if [ -z "$max" ] || ck_over "$pause" "$max"; then
      max=$pause
      who="$role/$index"
    fi
  done <<EOF
$CK_INV
EOF
  [ -z "$absent" ] || absent="; no GC log:$absent"
  if [ "$found" = 0 ]; then
    sx_verdict_row cluster.gc SKIP duration "no instance holds $logdir/gc-<role>-<index>.log"
    return 0
  fi
  sev=PASS
  ck_over "$max" "$CK_VALUE" && sev=FAIL
  sx_verdict_row cluster.gc "$sev" duration "the longest pause is $max ms in $who;$list$absent;" \
    "gc.pause_ms.max=$CK_VALUE"
}

# A measurement run validates its timing results only when its collected evidence demonstrates that
# no memory, heap, or CPU shortfall occurred during its timed windows. Signal S1 reuses the
# cluster.oom verdict produced earlier in this check run. Signal S2 counts G1 full garbage
# collections and evacuation failures across the GC logs archived by ck_gc. Signal S3 analyzes the
# container resource samples across every instance: S3a compares the engine-wide CPU sum of each
# sampling pass against the available engine processors when the run evaluated the local host
# (Compose and px-k3d), while S3b compares each non-RegionServer Kubernetes container against its
# configured CPU limit. Because the RegionServer is the system under test, its CPU consumption
# represents the measured outcome rather than an infrastructure shortfall. The emitted verdict row
# uses class none and never reports FAIL: px-run maps an ADVISORY verdict (a detected shortfall) to
# the sizing cause, and maps any other verdict except PASS (missing evidence) to an unmeasured
# sizing cause.
## @description  Evaluates the resources subject across the timed windows of a measurement run.
## @return       Returns exit 0.
ck_resources() {
  local class row sev windows bounds full_max cpu_max file key count total=0 list=""
  local fired="" gaps="" seen="" state cpus="" limits="" backend kind text
  class="$(pb_record_rows run "$CK_REC" | awk -F '\t' '{ c = $2 } END { print c }')"
  [ -n "$class" ] || class=${PX_RUN_CLASS:-}
  if [ "$class" != measurement ]; then
    sx_verdict cluster.resources SKIP "the run class is ${class:-unknown}, whose timing is never" \
      "authoritative"
    return 0
  fi
  ck_threshold resources gc.full.max || return 0
  full_max=$CK_VALUE
  ck_threshold resources cpu.saturation_pct.max || return 0
  cpu_max=$CK_VALUE
  row="$(awk -F '\t' '$1 == "cluster.oom" { r = $2 "\t" $5 } END { print r }' \
    "$CK_RUN/verdicts.tsv" 2>/dev/null)"
  sev=${row%%"$PX_TAB"*}
  row=${row#*"$PX_TAB"}
  case "$sev" in
  FAIL | ERROR) fired="$fired; S1 cluster.oom is $sev: ${row%%;*}" ;;
  PASS)
    if [ -n "$CK_PEAK" ]; then
      seen="$seen; peak memory $CK_PEAK"
    else
      gaps="$gaps; cluster.oom has no memory sample with a limit"
    fi
    ;;
  *) gaps="$gaps; cluster.oom is ${sev:-absent}" ;;
  esac
  windows="$(ck_windows)"
  if [ -z "$windows" ]; then
    gaps="$gaps; no timed window: no closed steady@ or verb@run stage"
  else
    bounds="$(ck_gc_bounds "$windows")"
    set --
    for file in "$CK_RUN"/logs/gc/*.log; do
      [ ! -f "$file" ] || set -- "$@" "$file"
    done
    if [ $# = 0 ]; then
      gaps="$gaps; no GC log in logs/gc"
    else
      for file in "$@"; do
        key=${file##*/}
        count="$(ck_gc_lines "$bounds" "$file" | awk 'index($0, "Pause Full") ||
          index($0, "To-space exhausted") || index($0, "Evacuation Failure") { n++ }
          END { print n + 0 }')"
        total=$((total + count))
        [ "$count" = 0 ] || list="$list ${key%.log}:$count"
      done
      if ck_over "$total" "$full_max"; then
        fired="$fired; S2 $total full collections or evacuation failures in the timed"
        fired="$fired windows:$list, gc.full.max=$full_max"
      else
        seen="$seen; $total full collections in the timed windows"
      fi
    fi
    backend="$(awk -F '\t' '$1 == "backend" { print $2; exit }' "$CK_RUN/cluster/sizing.tsv" \
      2>/dev/null || true)"
    backend=${backend:-${PX_BACKEND:-compose}}
    # A run that evaluated the nodes of a remote target rather than the local host has no local
    # container engine. Because the nodes of a local Kubernetes cluster run as containers on one
    # engine, each node reports all of its processors, and the largest node count reflects the
    # engine processor count.
    state="$(pb_record_rows quiet "$CK_REC" | awk -F '\t' '$1 == "quiet_host" { s = $2 }
      END { print s }')"
    key=engine_cpus
    [ "$backend" != k8s ] || key=node_cpus
    case "$state" in
    dedicated | undeclared | refused) ;;
    *)
      cpus="$(pb_record_rows preflight "$CK_REC" | awk -F '\t' -v k="$key" '$1 == k &&
        $2 == "ok" { if ($3 ~ /^[0-9]+ millicores/) c = ($3 + 0) / 1000
          else if ($3 ~ /^[0-9]+ processors/) c = $3 + 0 } END { if (c > 0) print c }')"
      [ -n "$cpus" ] || gaps="$gaps; no $key count in the preflight rows"
      ;;
    esac
    if [ "$backend" = k8s ]; then
      limits="$(awk -F '\t' '$1 == "role" && $7 ~ /^[0-9]+$/ { printf "%s%s=%s", s, $2, $7
        s = " " }' "$CK_RUN/cluster/sizing.tsv" 2>/dev/null || true)"
      [ -n "$limits" ] || gaps="$gaps; no CPU limit in cluster/sizing.tsv"
    fi
    set --
    for file in "$CK_RUN"/metrics/container/*.tsv; do
      [ ! -f "$file" ] || set -- "$@" "$file"
    done
    if [ $# = 0 ]; then
      gaps="$gaps; no container sample in metrics/container/"
    else
      text="$(ck_unsampled "$@")"
      [ -z "$text" ] || gaps="$gaps; no container sample of$text"
    fi
    if [ $# != 0 ] && [ -n "$cpus$limits" ]; then
      while IFS="$PX_TAB" read -r kind text; do
        case "$kind" in
        fire) fired="$fired; $text" ;;
        value) seen="$seen; $text" ;;
        gap) gaps="$gaps; $text" ;;
        esac
      done <<EOF
$(ck_cpu_shares "$windows" "$cpus" "$limits" "$cpu_max" "$@")
EOF
    fi
  fi
  if [ -n "$fired" ]; then
    sx_verdict cluster.resources ADVISORY \
      "a resource shortfall: ${fired#; }${gaps:+; not measured: ${gaps#; }}"
  elif [ -n "$gaps" ]; then
    sx_verdict cluster.resources SKIP "${gaps#; }${seen:+; measured: ${seen#; }}"
  else
    sx_verdict cluster.resources PASS "${seen#; }; gc.full.max=$full_max" \
      "cpu.saturation_pct.max=$cpu_max"
  fi
}

# Because metric collectors sample only their configured targets, a run that restricts collection
# to a subset of roles cannot produce an S3 share. An instance belonging to an on-demand group is
# required to have container samples only while its group is up.
## @description  Identifies instances listed in cluster/services.tsv that lack a matching file
##               among the container sample files (file...).
## @return       Emits " role/index" for each unsampled instance to stdout and returns exit 0.
ck_unsampled() {
  local seen=" " file group state column up=" "
  for file in "$@"; do
    file=${file##*/}
    seen="$seen${file%.tsv} "
  done
  if [ -z "$CK_INV_GAP" ]; then
    column="$(sb_schema_index group state)"
    for group in $(pb_env_value PX_GROUPS "$CK_RUN/cluster/topology.env"); do
      state="$(sb_group_status "$PX_SCOPE_ID" "$group" || exit "$?")" || state=""
      [ "$(px_tsv_field "$column" "$state" || true)" != up ] || up="$up$group "
    done
  fi
  awk -F '\t' -v seen="$seen" -v up="$up" '!/^#/ && NF >= 9 && $2 != "setup" &&
    ($5 != "on-demand" || index(up, " " $4 " ")) && !index(seen, " " $2 "-" $3 " ") {
      printf " %s/%s", $2, $3 }' "$CK_RUN/cluster/services.tsv" 2>/dev/null || true
}

# Because each container sampling pass records a common ts_ms timestamp across all sample files,
# the passes falling within a timed window are grouped by ts_ms. The engine-wide share is the mean
# per-pass sum of cpu_pct divided by the engine processor count times 100; in Kubernetes, cpu_pct
# multiplied by 10 yields millicores, measuring each container's mean usage against its limit.
## @description  Computes the S3 CPU shares (windows, engine processors or empty, role=millicores
##               limits or empty, threshold, container file...) across each timed window.
## @return       Emits "fire|value|gap text" rows to stdout and returns exit 0.
ck_cpu_shares() {
  local windows=$1 cpus=$2 limits=$3 max=$4
  shift 4
  awk -F '\t' -v windows="$(printf '%s\n' "$windows" | tr '\t\n' ',;')" -v cpus="$cpus" \
    -v limits="$limits" -v max="$max" '
    BEGIN {
      nw = split(windows, wl, ";")
      for (w = 1; w <= nw; w++) {
        if (wl[w] == "") continue
        split(wl[w], p, ",")
        n++
        wa[n] = p[1]
        ws[n] = p[2]
        we[n] = p[3]
      }
      nl = split(limits, ll, " ")
      for (i = 1; i <= nl; i++) { split(ll[i], p, "="); lim[p[1]] = p[2] }
    }
    FNR == 1 {
      tc = rc = ic = cc = 0
      for (i = 1; i <= NF; i++) {
        if ($i == "ts_ms") tc = i
        else if ($i == "role") rc = i
        else if ($i == "index") ic = i
        else if ($i == "cpu_pct") cc = i
      }
      next
    }
    tc && cc && $cc ~ /^[0-9]+(\.[0-9]+)?$/ {
      for (w = 1; w <= n; w++) {
        if ($tc + 0 < ws[w] + 0 || $tc + 0 > we[w] + 0) continue
        if (!((w, $tc) in pass)) { pass[w, $tc] = 1; np[w]++ }
        sum[w] += $cc
        id = $rc "/" $ic
        if (!((w, id) in cnt)) { m[w]++; who[w, m[w]] = id; role[w, m[w]] = $rc }
        cnt[w, id]++
        tot[w, id] += $cc
      }
    }
    END {
      for (w = 1; w <= n; w++) {
        if (!np[w]) { print "gap\tno container sample in " wa[w]; continue }
        if (cpus != "") {
          x = sum[w] / np[w] / cpus
          t = sprintf("engine CPU mean %.1f%% of %s processors in %s", x, cpus, wa[w])
          if (x >= max) print "fire\tS3a " t ", cpu.saturation_pct.max=" max
          else print "value\t" t
        }
        if (limits == "") continue
        top = -1
        for (k = 1; k <= m[w]; k++) {
          id = who[w, k]
          r = role[w, k]
          if (r == "regionserver" || !(r in lim) || lim[r] + 0 <= 0) continue
          x = tot[w, id] / cnt[w, id] * 1000 / lim[r]
          if (x >= max) {
            printf "fire\tS3b %s mean %.1f%% of its %sm limit in %s, %s\n", id, x, lim[r], wa[w],
              "cpu.saturation_pct.max=" max
          }
          if (x > top) { top = x; tid = id; tl = lim[r] }
        }
        if (top >= 0) printf "value\t%s at most %.1f%% of its %sm limit\n", tid, top, tl
        else print "gap\tno container with a CPU limit sampled in " wa[w]
      }
    }' "$@"
}

# Evaluates the recovery subject by checking each disruption mttr against recovery.seconds.max and
# flagging any recovery gate that did not pass, any failed injection, or any missed anchor. This
# check uses class none so its verdict is never demoted.
## @description  Evaluates the recovery subject across all scheduled disruptions and recovery gates.
## @return       Returns exit 0.
ck_recovery() {
  local disrupts recovers ordinal action role index argument state rec gate code
  local injected recovered mttr list="" bad=0 count=0
  disrupts="$(pb_disrupt_rows "$CK_REC")"
  recovers="$(pb_record_rows recover "$CK_REC")"
  if [ -z "$disrupts" ] && [ -z "$recovers" ]; then
    sx_verdict cluster.recovery SKIP "no disruption: the run scheduled none"
    return 0
  fi
  ck_threshold recovery recovery.seconds.max || return 0
  # Fields are delimited with the ASCII unit separator because standard IFS whitespace splitting
  # would collapse consecutive tabs and shift the column positions whenever an argument is empty.
  while IFS="$PB_US" read -r ordinal _ _ action role index argument state; do
    case "$state" in
    ok) count=$((count + 1)) ;;
    fail)
      # Each action row records ts_ms, action, role, index, argument, state, and exit_code for a
      # disruption that px-run attempted to inject.
      code="$(pb_record_rows action "$CK_REC" | awk -F '\t' -v a="$action" -v r="$role" \
        -v i="$index" -v g="$argument" '$2 == a && $3 == r && $4 == i && $5 == g &&
        $6 == "fail" { c = $7 } END { print c }')"
      count=$((count + 1))
      bad=$((bad + 1))
      list="$list; $ordinal $action $role/$index: injection failed, exit ${code:-unknown}"
      continue
      ;;
    missed)
      count=$((count + 1))
      bad=$((bad + 1))
      list="$list; $ordinal $action $role/$index: missed its anchor"
      continue
      ;;
    *) continue ;;
    esac
    # Each recover row contains the ordinal, injected_ms, recovered_ms, and state fields.
    rec="$(printf '%s\n' "$recovers" | awk -F '\t' -v o="$ordinal" '$1 == o { r = $0 }
      END { print r }')"
    gate="$(px_tsv_field 4 "$rec" || true)"
    injected="$(px_tsv_field 2 "$rec" || true)"
    recovered="$(px_tsv_field 3 "$rec" || true)"
    if [ -z "$rec" ]; then
      bad=$((bad + 1))
      list="$list; $ordinal $action $role/$index: no recover row"
    elif [ "$gate" != ok ] || ! [[ $injected =~ $PX_RE_INT ]] ||
      ! [[ $recovered =~ $PX_RE_INT ]]; then
      bad=$((bad + 1))
      list="$list; $ordinal $action $role/$index: the gate ended ${gate:-unknown}"
    else
      mttr="$(pb_ms_to_s $((recovered - injected)))"
      list="$list; $ordinal $action $role/$index: mttr $mttr s"
      if ck_over "$mttr" "$CK_VALUE"; then
        bad=$((bad + 1))
      fi
    fi
  done <<EOF
$(printf '%s\n' "$disrupts" | tr '\t' "$PB_US")
EOF
  if [ "$count" = 0 ]; then
    sx_verdict cluster.recovery SKIP "no disruption was injected"
  elif [ "$bad" != 0 ]; then
    sx_verdict cluster.recovery FAIL "$bad of $count disruptions failed, missed their" \
      "anchor or did not recover in time$list; recovery.seconds.max=$CK_VALUE"
  else
    sx_verdict cluster.recovery PASS "$count disruptions recovered$list;" \
      "recovery.seconds.max=$CK_VALUE"
  fi
}

# Evaluates the post_recovery subject after a disruption by verifying that every instance outside an
# intentionally stopped group is ready and that the bootstrap probe succeeds in client 0, passing
# --yarn whenever the YARN group is up.
## @description  Evaluates the post_recovery subject for cluster readiness and bootstrap health.
## @return       Returns exit 0.
ck_post_recovery() {
  local rows status=0 faults=0 list="" groups group state column yarn="" bound sev
  if [ -z "$(pb_record_rows recover "$CK_REC")" ]; then
    sx_verdict_row cluster.post_recovery SKIP count "no disruption was injected"
    return 0
  fi
  ck_live post_recovery || return 0
  ck_threshold post_recovery post_recovery.faults.max || return 0
  bound="$(px_int_setting PX_TIMEOUT_VERB 300 1)" || exit $?
  # Invoking the readiness barrier with a one-second timeout polls the cluster state once. The
  # backend reports any intentionally stopped group as stopped, while each unready instance counts
  # as one fault.
  rows="$(sb_wait_ready "$PX_SCOPE_ID" 1 || exit "$?")" || status=$?
  case "$status" in
  0 | "$PX_EXIT_ANOMALY" | "$PX_EXIT_TIMEOUT")
    rows="$(printf '%s\n' "$rows" | awk -F '\t' '$3 == "unready" { n++; l = l " " $1 "/" $2 }
      END { printf "%d\t%s\n", n, l }')"
    if [ "$(px_tsv_field 1 "$rows")" != 0 ]; then
      faults=$((faults + $(px_tsv_field 1 "$rows")))
      list="$list; not ready:$(px_tsv_field 2 "$rows")"
    elif [ "$status" != 0 ]; then
      faults=$((faults + 1))
      list="$list; the readiness barrier ended with exit $status"
    fi
    ;;
  *)
    faults=$((faults + 1))
    list="$list; the readiness cannot be read: exit $status"
    ;;
  esac
  groups="$(pb_env_value PX_GROUPS "$CK_RUN/cluster/topology.env")"
  column="$(sb_schema_index group state)"
  for group in $groups; do
    status=0
    state="$(sb_group_status "$PX_SCOPE_ID" "$group" || exit "$?")" || status=$?
    state="$(px_tsv_field "$column" "$state" || true)"
    if [ "$status" != 0 ] || [ "$state" = partial ]; then
      faults=$((faults + 1))
      list="$list; group $group is ${state:-unreadable}"
    elif [ "$state" = up ] && [ "$group" = yarn ]; then
      yarn=--yarn
    fi
  done
  status=0
  sb_exec "$PX_SCOPE_ID" client 0 "$bound" -- px-bootstrap-probe ${yarn:+"$yarn"} \
    </dev/null >&2 || status=$?
  if [ "$status" != 0 ]; then
    faults=$((faults + 1))
    list="$list; px-bootstrap-probe ${yarn:+$yarn }in client/0 ended with exit $status"
  else
    list="$list; px-bootstrap-probe ${yarn:+$yarn }in client/0 passed"
  fi
  sev=PASS
  ck_over "$faults" "$CK_VALUE" && sev=FAIL
  sx_verdict_row cluster.post_recovery "$sev" count "$faults faults after the recovery$list;" \
    "post_recovery.faults.max=$CK_VALUE"
}

px_cli_parse "$@"
# Because suites/check-cluster.sh exports its loaded configuration through the process environment,
# reload configuration files here only when the caller explicitly passes them on the command line.
[ "${#PX_CLI_FILES[@]}" = 0 ] || px_config_load -- "${PX_CLI_FILES[@]}"

[ -n "${PX_RUN_DIR:-}" ] ||
  px_die "$PX_EXIT_USAGE" "PX_RUN_DIR is unset: name the bundle of the run"
[ -n "${PX_THRESHOLDS_FILE:-}" ] ||
  px_die "$PX_EXIT_USAGE" "PX_THRESHOLDS_FILE is unset: suites/check-cluster.sh merges and names it"
CK_RUN="$(px_out_resolve "$PX_RUN_DIR")" || exit $?
[ -d "$CK_RUN" ] || px_die "$PX_EXIT_USAGE" "PX_RUN_DIR names no directory: $CK_RUN"
px_plan check wrapper restart oom log trace gc resources recovery post_recovery &&
  exit "$PX_EXIT_OK"
CK_REC="$CK_RUN/run-record.tsv"
export PX_RUN_DIR="$CK_RUN" PX_RECORD_SOURCE=check:cluster
# As recorded in the run manifest, the run start timestamp is the first stage timestamp emitted by
# px-run.
CK_START_MS="$(pb_record_rows stage "$CK_REC" | awk -F '\t' 'NR == 1 { print $2 }')"

ck_inventory
ck_wrapper
ck_restart
ck_oom
ck_log
ck_trace
ck_gc
ck_resources
ck_recovery
ck_post_recovery
exit 0
