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

# Workload driver that runs a Pherf scenario via the Pherf main class on client
# 0, records Pherf latency reports for the run and data load, appends Pherf
# health verdicts to the verdict stream, extracts per-query row counts from the
# XML results, and converts the aggregate CSV output into one measurement
# interval per query group. See docs/driver-contract.md, section "pherf", for
# the specification.
#
# Workload arguments take the form:
#
#   --scenario FILE [--schema FILE]... [--properties FILE]
#   [--scenario-name NAME] [--read-skew] [-- PHERF_OPTION...]
#
# Pherf locates its scenario and schema files by matching a regular expression
# against the classpath. The driver stages those files into a directory placed
# first on the classpath under scenario/<name> and datamodel/<name> (the
# resource roots Pherf expects), and generates patterns anchored to that staged
# directory so files packaged inside a Pherf JAR are never matched.
#
# Because Pherf's default result directory is the relative path RESULTS, the
# staged directory also includes a pherf.properties file loaded from the
# classpath that redirects both the result directory and summary file into the
# remote work directory. Remaining properties come from overlaying --properties
# FILE onto the working-tree default phoenix-pherf/config/pherf.properties (or
# FILE alone outside a working tree), keeping all output out of the source tree.
#
# The driver configures two Pherf verdict properties: pherf.verdict.noisyHost
# is set to true on a contaminated host, and pherf.verdict.serverJmx is set
# only when --read-skew is passed, listing the RegionServer info server URLs.
#
# The prepare verb applies the schema and loads data (-l) inside the setup@load
# stage. The run verb executes the query sets (-q) inside the steady@pherf stage
# and copies both the result directory and its sibling <results>_HDR directory
# into $PX_DRIVER_DIR. Each verb uses a fixed Pherf label (load or run) so
# their latency files do not collide. The report verb reads only from those
# local copies.

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/../lib/driver.sh
. "$SELF/../lib/driver.sh"

set -euo pipefail
px_trap_enable

PHERF_NAME=pherf
PHERF_CLASS=org.apache.phoenix.pherf.Pherf
PHERF_SCENARIO=""
PHERF_SCHEMAS=()
PHERF_PROPERTIES=""
PHERF_PROPERTY_FILES=()
PHERF_SCENARIO_NAME=""
PHERF_READ_SKEW=0
PHERF_OPTIONS=()

# Fixed Pherf labels assigned to each execution verb. The latency files and the verdict file for a
# label are written to <results>_HDR with the label embedded in their file names.
PHERF_LABEL_LOAD=load
PHERF_LABEL_RUN=run

# Expected header line at the start of a Pherf histogram log, as specified in
# phoenix-pherf/LATENCY.md. It records the histogram recorder configuration, matching the metadata
# reported in the JSON latency report.
PHERF_HLOG_HEADER="#[Pherf latency log 1: microseconds, lowest 1, highest 600000000,"
PHERF_HLOG_HEADER="$PHERF_HLOG_HEADER 3 significant digits, Tag=OPERATION|PHASE]"

# Total operation count across steady-state keys from the JSON latency report, and total run count
# from the aggregate CSV. Each variable remains empty when the report verb has not read its source
# file.
PHERF_JSON_OPS=""
PHERF_CSV_RUNS=""

# Shell script evaluated inside the environment of client 0 to construct the info server URL of
# each RegionServer as http://regionserver-<i>:<port> for each index i below PX_RS_COUNT. The port
# is resolved from PX_PORT_REGIONSERVER_HTTP_<i>, falling back to PX_PORT_REGIONSERVER_HTTP as in
# px-trace-counters. If the RegionServer count or any port is missing, the script produces no
# output.
PHERF_JMX_SCRIPT="$(
  cat <<'SCRIPT_EOF'
count=${PX_RS_COUNT:-0}
[ "$count" -ge 1 ] 2>/dev/null || exit 0
urls=""
i=0
while [ "$i" -lt "$count" ]; do
  name="PX_PORT_REGIONSERVER_HTTP_$i"
  port=${!name:-${PX_PORT_REGIONSERVER_HTTP:-}}
  [ -n "$port" ] || exit 0
  urls="$urls${urls:+,}http://regionserver-$i:$port"
  i=$((i + 1))
done
printf '%s\n' "$urls"
SCRIPT_EOF
)"

# Column names from the AGGREGATE_PERFORMANCE header defined in
# phoenix-pherf/src/main/java/org/apache/phoenix/pherf/result/file/Header.java that the report verb
# reads and processes.
PHERF_COLUMNS="START_TIME QUERY_GROUP AVG_MAX_TIME_MS AVG_TIME_MS AVG_MIN_TIME_MS RUN_COUNT"

# Column names from the AGGREGATE_DATA_LOAD header in Header.java consumed by the report verb.
PHERF_LOAD_COLUMNS="TABLE_NAME ROW_COUNT LOAD_DURATION_IN_MS"

# Shared awk function that parses one CSV record (text, array) into fields while
# honoring quoted strings and escaped double quotes, returning the field count.
# Both CSV parsers splice this helper into their awk programs.
PHERF_CSV_AWK='
    function fields(s, f,   n, i, c, v, inq, len) {
      n = 0; v = ""; inq = 0; len = length(s)
      for (i = 1; i <= len; i++) {
        c = substr(s, i, 1)
        if (inq) {
          if (c != "\"") v = v c
          else if (substr(s, i + 1, 1) == "\"") { v = v "\""; i++ }
          else inq = 0
        } else if (c == "\"") inq = 1
        else if (c == ",") { f[++n] = v; v = "" }
        else v = v c
      }
      f[++n] = v
      return n
    }'

# Parses the test arguments into the PHERF_* variables, resolving file paths to absolute paths, and
# rejects any Pherf -label option because the driver owns the label for each verb.
## @description  Parses the test arguments into the PHERF_* variables as absolute paths.
## @return       Returns 0, or exits 2 on an unknown option, a missing value, no scenario, or a
##               Pherf -label option.
pherf_args() {
  local option
  PHERF_SCENARIO=""
  PHERF_SCHEMAS=()
  PHERF_PROPERTIES=""
  PHERF_SCENARIO_NAME=""
  PHERF_READ_SKEW=0
  PHERF_OPTIONS=()
  while [ $# -gt 0 ]; do
    case "$1" in
    --read-skew)
      PHERF_READ_SKEW=1
      shift
      ;;
    --scenario | --schema | --properties | --scenario-name)
      [ $# -ge 2 ] || px_die "$PX_EXIT_USAGE" "$1 needs a value"
      case "$1" in
      --scenario) PHERF_SCENARIO="$(dv_path "$2")" ;;
      --schema) PHERF_SCHEMAS+=("$(dv_path "$2")") ;;
      --properties) PHERF_PROPERTIES="$(dv_path "$2")" ;;
      *) PHERF_SCENARIO_NAME=$2 ;;
      esac
      shift 2
      ;;
    --)
      shift
      PHERF_OPTIONS=("$@")
      break
      ;;
    *) px_die "$PX_EXIT_USAGE" "unknown argument '$1', see the head of $SELF/driver.sh" ;;
    esac
  done
  [ -n "$PHERF_SCENARIO" ] || px_die "$PX_EXIT_USAGE" "pherf needs --scenario FILE"
  for option in ${PHERF_OPTIONS[@]+"${PHERF_OPTIONS[@]}"}; do
    case "$option" in
    -label | --label | -label=* | --label=*)
      px_die "$PX_EXIT_USAGE" "the driver sets the Pherf -label of each verb, remove '$option'"
      ;;
    esac
  done
  # Stage the working-tree default first and overlay --properties FILE on top of it, staging the
  # file only once if FILE points to the working-tree default itself.
  default="$PX_TREE_ROOT/phoenix-pherf/config/pherf.properties"
  [ -z "$PX_TREE_ROOT" ] || PHERF_PROPERTY_FILES+=("$default")
  if [ -n "$PHERF_PROPERTIES" ] && ! { [ -n "$PX_TREE_ROOT" ] &&
    [ "$PHERF_PROPERTIES" -ef "$default" ]; }; then
    PHERF_PROPERTY_FILES+=("$PHERF_PROPERTIES")
  fi
}

# Constructs a Java regular expression anchored to the staged directory so that Pherf matches
# either a specific file under the given resource root or, when no file name is supplied, every
# staged .sql file under that root, without ever matching entries packaged inside a jar.
## @description  Generates a class-path pattern matching staged resource files under a root.
## @return       Writes the pattern to stdout and returns 0.
pherf_pattern() {
  if [ -n "${2:-}" ]; then
    printf '.*\\Q/stage/%s/%s\\E\n' "$1" "$2"
  else
    printf '.*\\Q/stage/%s/\\E.*\\.sql\n' "$1"
  fi
}

# Queries the environment of client 0 for the RegionServer info server endpoints and formats them
# as a single comma-separated list.
## @description  Reports the RegionServer info server URLs from client 0 as a comma-separated list.
## @return       Writes the list to stdout and returns 0, or the exec driver code (1, 2, or 3);
##               also returns 3 when client 0 names no RegionServer.
pherf_server_jmx() {
  local urls status=0
  urls="$(sb_exec "$PX_SCOPE_ID" client 0 "${PX_TIMEOUT_VERB:-300}" -- \
    bash -c "$PHERF_JMX_SCRIPT" </dev/null || exit "$?")" || status=$?
  if [ "$status" != 0 ]; then
    px_error "cannot read the RegionServer info servers in client 0 (status $status)"
    return "$(dv_code "$status")"
  fi
  urls="$(printf '%s\n' "$urls" | sed -n '1p')"
  if [ -z "$urls" ]; then
    px_error "client 0 names no RegionServer info server: PX_RS_COUNT or a" \
      "PX_PORT_REGIONSERVER_HTTP port is missing"
    return "$PX_EXIT_ANOMALY"
  fi
  printf '%s\n' "$urls"
}

## @description  Populates the staging directory under PX_DRIVER_DIR for the given remote work
##               directory and copies it to client 0 as stage.
## @return       Returns 0, or the driver code from the copy or pherf_server_jmx (1, 2, or 3).
pherf_stage() {
  local remote=$1 stage="$PX_DRIVER_DIR/stage" file noisy=false jmx=""
  if [ "${#PHERF_PROPERTY_FILES[@]}" = 0 ]; then
    px_error "no pherf.properties to stage: give --properties FILE outside a working tree"
    return "$PX_EXIT_FAIL"
  fi
  for file in "${PHERF_PROPERTY_FILES[@]}"; do
    if [ ! -f "$file" ]; then
      px_error "no pherf.properties to stage: '$file'"
      return "$PX_EXIT_FAIL"
    fi
  done
  # On a contaminated host, Pherf demotes a failed duration check to ADVISORY, matching the
  # behavior of px-report. Because the read-skew check queries the RegionServers and no host
  # condition demotes a share check, the RegionServers are resolved only when --read-skew is set.
  [ -z "${PX_CONTAMINATION:-}" ] || noisy=true
  if [ "$PHERF_READ_SKEW" = 1 ]; then
    jmx="$(pherf_server_jmx || exit "$?")" || return $?
  fi
  rm -rf "$stage"
  mkdir -p "$stage/scenario" "$stage/datamodel" || return "$PX_EXIT_FAIL"
  cp "$PHERF_SCENARIO" "$stage/scenario/" || return "$PX_EXIT_FAIL"
  for file in ${PHERF_SCHEMAS[@]+"${PHERF_SCHEMAS[@]}"}; do
    cp "$file" "$stage/datamodel/" || return "$PX_EXIT_FAIL"
  done
  # Because the final definition of a property key determines its effective value, concatenate the
  # property files in overlay order after stripping the driver-managed keys from each input, then
  # append the driver-managed values last. Leaving serverJmx empty preserves the Pherf default of
  # configuring no JMX source.
  {
    grep -h -v -E -e '^[[:space:]]*pherf\.default\.(results\.dir|summary\.file)([[:space:]:=]|$)' \
      -e '^[[:space:]]*pherf\.verdict\.(noisyHost|serverJmx)([[:space:]:=]|$)' \
      "${PHERF_PROPERTY_FILES[@]}" || true
    printf 'pherf.default.results.dir=%s/results\n' "$remote"
    printf 'pherf.default.summary.file=%s/results/summary.html\n' "$remote"
    printf 'pherf.verdict.noisyHost=%s\n' "$noisy"
    printf 'pherf.verdict.serverJmx=%s\n' "$jmx"
  } >"$stage/pherf.properties" || return "$PX_EXIT_FAIL"
  dv_put "$stage" stage
}

# Executes Pherf on client 0 using the given URL, label, and Pherf phase options alongside the
# staged scenario and test options, stripping run-override flags when the label is load.
## @description  Executes Pherf on client 0 with the given URL, label, and Pherf phase options.
## @return       Returns 0, or the driver exit code of the execution (1, 2, or 3).
pherf_exec() {
  local url=$1 label=$2 scenario option drop=0
  local options=()
  shift 2
  # Pherf rejects -runDurationMs, -threadCount, and -targetRate when invoked without -q, so these
  # options and their values are omitted during the load invocation.
  for option in ${PHERF_OPTIONS[@]+"${PHERF_OPTIONS[@]}"}; do
    if [ "$drop" = 1 ]; then
      drop=0
      continue
    fi
    if [ "$label" = "$PHERF_LABEL_LOAD" ]; then
      case "$option" in
      -runDurationMs | --runDurationMs | -threadCount | --threadCount | -targetRate | \
        --targetRate)
        drop=1
        continue
        ;;
      # Options passed in the "=" form carry their value within the same argument token.
      -runDurationMs=* | --runDurationMs=* | -threadCount=* | --threadCount=* | \
        -targetRate=* | --targetRate=*)
        continue
        ;;
      esac
    fi
    options+=("$option")
  done
  scenario="$(pherf_pattern scenario "${PHERF_SCENARIO##*/}")"
  set -- -z "${url#jdbc:phoenix:}" -scenarioFile "$scenario" "$@" -label "$label"
  if [ -n "$PHERF_SCENARIO_NAME" ]; then
    set -- "$@" -scenarioName "$PHERF_SCENARIO_NAME"
  fi
  # Bound the workload by PX_TIMEOUT_RUN, the timeout bound for prepare and run; px-run stops the
  # verb first when its shared deadline is reached.
  dv_java "${PX_TIMEOUT_RUN:-3600}" --cp stage "$PHERF_CLASS" "$@" \
    ${options[@]+"${options[@]}"}
}

# Records a FAIL verdict for a failed Pherf execution from the given verb, driver code, check name,
# and detail text. When DV_STATUS is 65, Pherf's pre-run gate refused the scenario files and the
# failure is reported under the pherf.gate check instead.
## @description  Emits the FAIL verdict row for a failed Pherf execution.
## @return       Returns 0, or the exit status of sx_verdict.
pherf_failed() {
  local verb=$1 status=$2 check=$3
  shift 3
  if [ "$DV_STATUS" = 65 ]; then
    sx_verdict pherf.gate FAIL "the Pherf pre-run gate refused the scenario files (exit 65)," \
      "the findings are in logs/$verb.log"
  else
    sx_verdict "$check" FAIL "$@" "driver code $status"
  fi
}

# Parses one or more Pherf aggregate CSV files while respecting CSV quoting rules, converts each
# GMT START_TIME timestamp to epoch milliseconds, and emits rows containing the fields
# "start_ms group avg_max avg avg_min run_count".
## @description  Extracts normalized performance rows from the given Pherf aggregate CSV files.
## @return       Writes the rows to stdout and returns 0, or returns 1 if a header lacks a column.
pherf_csv_rows() {
  awk -v want="$PHERF_COLUMNS" "$PHERF_CSV_AWK"'
    function epoch_ms(t,   y, m, d, era, yoe, mp, doe) {
      if (t !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]/)
        return -1
      y = substr(t, 1, 4) + 0; m = substr(t, 6, 2) + 0; d = substr(t, 9, 2) + 0
      if (m <= 2) y--
      era = int(y / 400); yoe = y - era * 400; mp = (m + 9) % 12
      doe = yoe * 365 + int(yoe / 4) - int(yoe / 100) + int((153 * mp + 2) / 5) + d - 1
      return ((era * 146097 + doe - 719468) * 86400 + substr(t, 12, 2) * 3600 + \
        substr(t, 15, 2) * 60 + substr(t, 18, 2)) * 1000 + substr(t, 21, 3)
    }
    BEGIN { nw = split(want, names, " ") }
    FNR == 1 { header = 0; quotes = 0; rec = "" }
    {
      sub(/\r$/, "")
      rec = (quotes % 2 == 1) ? rec "\n" $0 : $0
      quotes += gsub(/"/, "\"")
      if (quotes % 2 == 1) next
      quotes = 0
      n = fields(rec, f)
      if (!header) {
        for (i = 1; i <= n; i++) col[f[i]] = i
        for (i = 1; i <= nw; i++) if (!(names[i] in col)) {
          printf "%s: the header lacks %s\n", FILENAME, names[i] > "/dev/stderr"
          bad = 1; exit 1
        }
        header = 1
        next
      }
      g = f[col["QUERY_GROUP"]]; gsub(/[\t\n]/, " ", g)
      printf "%.0f\t%s\t%s\t%s\t%s\t%s\n", epoch_ms(f[col["START_TIME"]]), g,
        f[col["AVG_MAX_TIME_MS"]] + 0, f[col["AVG_TIME_MS"]] + 0, f[col["AVG_MIN_TIME_MS"]] + 0,
        f[col["RUN_COUNT"]] + 0
    }
    END { exit bad }
  ' "$@"
}

# Combines rows from pherf_csv_rows into one interval per query group bounded by
# the steady-state start and end timestamps, assuming each row spans at most its
# run count multiplied by its average duration.
## @description  Aggregates pherf_csv_rows rows across the steady window into per-group intervals.
## @return       Writes "group anchor start end runs avg min max" rows to stdout and exits with 0.
pherf_groups() {
  awk -F '\t' -v ws="$1" -v we="$2" "$PHERF_ANCHOR_AWK"'
    {
      g = $2
      if (!(g in runs)) { order[++n] = g; lo[g] = $5; hi[g] = $3; first[g] = -1; last[g] = -1 }
      runs[g] += $6; sum[g] += $4 * $6
      if ($5 < lo[g]) lo[g] = $5
      if ($3 > hi[g]) hi[g] = $3
      if ($1 >= 0 && (first[g] < 0 || $1 < first[g])) first[g] = $1
      if ($1 >= 0 && $1 + $6 * $4 > last[g]) last[g] = $1 + $6 * $4
    }
    END {
      for (i = 1; i <= n; i++) {
        g = order[i]
        s = (first[g] < ws) ? ws : first[g]; if (s > we) s = we
        e = (last[g] < 0 || last[g] > we) ? we : last[g]; if (e < s) e = s
        m = (runs[g] > 0) ? sum[g] / runs[g] : 0
        printf "%s\t%s\t%.0f\t%.0f\t%d\t%.3f\t%s\t%s\n", g, anchor("group", g), s, e, runs[g],
          m, lo[g], hi[g]
      }
    }'
}

# Parses Pherf XML result files (steady start, steady end, file...) and emits metric rows
# ("m anchor key class value unit start end") for each query operation "kind:scenario:id":
# pherf.rows (the sum of resultRowCount across all execution run times), pherf.rows_min, and
# pherf.rows_max. Operation names follow MultiThreadedRunner.latencyOperation, mapping SCAN to
# scan, DELETE to delete, and all other kinds to query. Splitting awk records on ">" keeps parsing
# linear in the file size, while any ">" inside a quoted attribute value is rejoined with the next
# record.
## @description  Extracts per-query pherf.rows metric rows from Pherf XML result files.
## @return       Writes the metric rows to stdout and exits 0.
pherf_xml_rows() {
  local start=$1 end=$2
  shift 2
  awk -v RS='>' -v ws="$start" -v we="$end" "$PHERF_ANCHOR_AWK"'
    # Scan tag attributes sequentially so that an attribute value can never be mistaken for an
    # attribute name, then decode predefined XML entities in the extracted value with &amp; last.
    function attr(tag, name,   rest, pair, n, v) {
      rest = tag
      sub(/^<[^[:space:]\/]*/, "", rest)
      while (match(rest, /[^[:space:]=]+[[:space:]]*=[[:space:]]*"[^"]*"/)) {
        pair = substr(rest, RSTART, RLENGTH)
        rest = substr(rest, RSTART + RLENGTH)
        n = pair; sub(/[[:space:]]*=.*/, "", n)
        if (n != name) continue
        v = pair; sub(/^[^"]*"/, "", v)
        v = substr(v, 1, length(v) - 1)
        gsub(/&lt;/, "<", v); gsub(/&gt;/, ">", v); gsub(/&quot;/, "\"", v)
        gsub(/&apos;/, "\047", v); gsub(/&amp;/, "\\&", v)
        return v
      }
      return ""
    }
    FNR == 1 { held = ""; open = 0 }
    # Because element text can contain raw quotation marks, count quotes only within the tag body.
    {
      text = open ? held ">" $0 : $0
      if (!open) sub(/^[^<]*/, "", text)
      open = 0
      if (gsub(/"/, "\"", text) % 2) { held = text; open = 1; next }
      gsub(/[\r\n\t]/, " ", text)
    }
    text ~ /^<scenarioResult[[:space:]]/ { scenario = attr(text, "name") }
    text ~ /^<queryResults[[:space:]]/ {
      kind = attr(text, "kind")
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", kind)
      kind = (kind == "SCAN") ? "scan" : (kind == "DELETE") ? "delete" : "query"
      op = kind ":" scenario ":" attr(text, "id")
      if (!(op in rows)) { order[++n] = op; rows[op] = 0 }
    }
    text ~ /^<runTimesInMs[[:space:]]/ && op != "" {
      v = attr(text, "resultRowCount") + 0
      rows[op] += v
      if (!(op in runs) || v < lo[op]) lo[op] = v
      if (!(op in runs) || v > hi[op]) hi[op] = v
      runs[op]++
    }
    END {
      for (i = 1; i <= n; i++) {
        a = anchor("op", order[i])
        printf "m\t%s\tpherf.rows\tcount\t%.0f\trows\t%s\t%s\n", a, rows[order[i]], ws, we
        if (!(order[i] in runs)) continue
        printf "m\t%s\tpherf.rows_min\tcount\t%.0f\trows\t%s\t%s\n", a, lo[order[i]], ws, we
        printf "m\t%s\tpherf.rows_max\tcount\t%.0f\trows\t%s\t%s\n", a, hi[order[i]], ws, we
      }
    }' "$@"
}

# Parses the Pherf data-load summary CSV (file) by resolving its header column
# names and emits one "rows duration_ms" row summing ROW_COUNT and
# LOAD_DURATION_IN_MS across all tables.
## @description  Aggregates total row count and load duration from a Pherf load summary CSV (file).
## @return       Writes the summary row to stdout and returns 0, or returns 1 if the file is empty
##               or its header is missing a required column.
pherf_load_rows() {
  awk -v want="$PHERF_LOAD_COLUMNS" "$PHERF_CSV_AWK"'
    BEGIN { nw = split(want, names, " ") }
    {
      sub(/\r$/, "")
      n = fields($0, f)
      if (FNR == 1) {
        for (i = 1; i <= n; i++) col[f[i]] = i
        for (i = 1; i <= nw; i++) if (!(names[i] in col)) {
          printf "%s: the header lacks %s\n", FILENAME, names[i] > "/dev/stderr"
          bad = 1; exit 1
        }
        next
      }
      rows += f[col["ROW_COUNT"]]; ms += f[col["LOAD_DURATION_IN_MS"]]
    }
    END {
      if (!bad && NR == 0) { printf "%s: the file is empty\n", ARGV[1] > "/dev/stderr"; bad = 1 }
      if (!bad) printf "%.0f\t%.0f\n", rows, ms
      exit bad
    }' "$1"
}

# Records the data-load metrics from the driver directory (directory) under the setup@load stage
# window, emitting the steady keys of the load latency report under op@load_* together with the
# total row count and load rate from the load summary CSV. If either file is absent or rejected,
# the function logs a warning and omits its metrics; no verdict evaluates the load phase.
## @description  Records the data-load latency metrics and row counts under the setup@load window.
## @return       Returns 0 on success, or 1 when a metric record cannot be written.
pherf_load() {
  local dir=$1 window start end json csv rows metrics total ms
  window="$(pb_stage_window setup@load || true)"
  [ -n "$window" ] || return 0
  start=${window%%"$PX_TAB"*}
  end=${window#*"$PX_TAB"}
  json="$dir/results_HDR/LATENCY_$PHERF_LABEL_LOAD.json"
  if [ ! -f "$json" ]; then
    px_warn "${json##*/} is absent, so the load records no latency"
  elif ! rows="$(pherf_json_rows "$json" || exit "$?")"; then
    px_warn "${json##*/}: ${rows##*"$PX_TAB"}, so the load records no latency"
  else
    # The load report contains only data-load keys; discard its steady@pherf summary rows so they
    # do not collide with the measured run.
    metrics="$(printf '%s\n' "$rows" | pherf_latency_metrics "$start" "$end" |
      awk -F '\t' '$1 == "m" && $2 ~ /^op@/')" || return "$PX_EXIT_FAIL"
    pherf_record "$metrics" || return
  fi
  csv="$dir/results/RESULT_Data_Load_Summary_$PHERF_LABEL_LOAD.csv"
  if [ ! -f "$csv" ]; then
    px_warn "${csv##*/} is absent, so the load records no rows"
    return 0
  fi
  if ! rows="$(pherf_load_rows "$csv" || exit "$?")"; then
    px_warn "${csv##*/} does not carry the AGGREGATE_DATA_LOAD header of Header.java"
    return 0
  fi
  IFS="$PX_TAB" read -r total ms <<EOF
$rows
EOF
  pb_metric pherf.load.rows count "$total" rows setup@load "$start" "$end" || return
  [ "$ms" -gt 0 ] || return 0
  pb_metric pherf.load.rows_per_s duration \
    "$(awk -v n="$total" -v ms="$ms" 'BEGIN { printf "%.3f", n * 1000 / ms }')" rows/s \
    setup@load "$start" "$end"
}

# Parses and validates a version 1 Pherf JSON latency report file via pb_json_flat, emitting window
# rows ("w start end hlog"), histogram rows ("h operation phase count min max mean p50 p90 p99
# p999"), and schedule rows ("s ...").
## @description  Extracts validated rows from a version 1 Pherf JSON latency report file.
## @return       Writes rows to stdout and returns 0, or returns 1 with one "x reason" row on a
##               refused report.
pherf_json_rows() {
  local rows
  if ! rows="$(pb_json_flat "$1" || exit "$?")"; then
    printf 'x\tthe file is not one JSON document, see the log of report\n'
    return "$PX_EXIT_FAIL"
  fi
  # Each extracted field is preserved as its raw JSON token so that microsecond measurements retain
  # full integer precision. Schedule rows follow the format "s scenario querySet start end
  # scheduled completed late dropped aborted maxQueueDepth maxDriftUs".
  printf '%s\n' "$rows" | awk -F '\t' '
    { type[$1] = $2; value[$1] = $3 }
    function refuse(why) { printf "x\t%s\n", why; exit 1 }
    function need(path, kind, pattern) {
      if (type[path] != kind || value[path] !~ pattern)
        refuse("the report has no valid " path)
      return value[path]
    }
    END {
      whole = "^[0-9]+$"
      num = "^-?[0-9]"
      if (type["/format"] != "string" || value["/format"] != "pherf-latency")
        refuse("the format is not pherf-latency")
      if (type["/version"] != "number" || value["/version"] != "1")
        refuse("the version is " value["/version"] ", not 1")
      if (value["/recorder/lowestUs"] != "1" || value["/recorder/highestUs"] != "600000000" ||
        value["/recorder/significantDigits"] != "3")
        refuse("the recorder is not 1 us to 600000000 us with 3 significant digits")
      line = "w\t" need("/startMs", "number", whole) "\t" need("/endMs", "number", whole)
      hlog = need("/hlog", "string", "^[^/]+$")
      if (hlog == "." || hlog == "..") refuse("the report names no valid hlog")
      out[++n] = line "\t" hlog
      need("/histograms", "array", whole)
      split("count minUs maxUs meanUs p50Us p90Us p99Us p999Us", hf, " ")
      for (i = 0; i < value["/histograms"]; i++) {
        p = "/histograms/" i
        line = "h\t" need(p "/operation", "string", "") "\t" need(p "/phase", "string", "")
        for (k = 1; k <= 8; k++)
          line = line "\t" need(p "/" hf[k], "number", (hf[k] == "meanUs") ? num : whole)
        out[++n] = line
      }
      if (("/schedules" in type) && type["/schedules"] != "array")
        refuse("the report has no valid /schedules")
      split("startMs endMs scheduled completed late dropped aborted maxQueueDepth maxDriftUs",
        sf, " ")
      for (i = 0; i < value["/schedules"] + 0; i++) {
        p = "/schedules/" i
        line = "s\t" need(p "/scenario", "string", "") "\t" need(p "/querySet", "number", whole)
        for (k = 1; k <= 9; k++) line = line "\t" need(p "/" sf[k], "number", whole)
        out[++n] = line
      }
      for (i = 1; i <= n; i++) print out[i]
    }'
}

# Transforms the output of pherf_json_rows for the given steady-state start and end timestamps into
# metric rows ("m anchor key class value unit start end") and a trailing summary row ("t keys
# operations p99 operation").
## @description  Converts pherf_json_rows output across the steady window into metric and summary
##               rows.
## @return       Writes the rows to stdout and exits 0.
pherf_latency_metrics() {
  awk -F '\t' -v ws="$1" -v we="$2" '
    function anchor(kind, name) {
      gsub(/[^A-Za-z0-9_.-]/, "_", name)
      if (name == "") name = "_"
      return kind "@" name
    }
    # Clamp each measurement interval to the steady-state window, matching pherf_groups.
    function window(s, e) {
      cs = (s < ws) ? ws : s
      if (cs > we) cs = we
      ce = (e > we) ? we : e
      if (ce < cs) ce = cs
    }
    function put(a, key, class, v, unit) {
      printf "m\t%s\t%s\t%s\t%s\t%s\t%.0f\t%.0f\n", a, key, class, v, unit, cs, ce
    }
    $1 == "w" { rs = $2; re = $3 }
    # Only steady-phase histograms represent measured work; warmup keys produce no metric records.
    $1 == "h" && $3 == "steady" {
      kind = $2
      sub(/:.*/, "", kind)
      window(rs, re)
      a = anchor("op", $2)
      put(a, "pherf.operations", "count", $4, "ops")
      split("min_us max_us mean_us p50_us p90_us p99_us p999_us", f, " ")
      for (k = 1; k <= 7; k++) put(a, "pherf.latency." f[k], "duration", $(k + 4), "us")
      # Response histograms duplicate the operation count of their corresponding query key, and
      # load histograms count data-load batches; neither contributes to the total operation count.
      if (kind ~ /^(query|scan|delete|operation)$/) ops += $4
      # Aggregate latency percentiles are derived from the operation kinds graded by the Pherf tail
      # check.
      if (kind ~ /^(query|scan|delete|response|operation)$/) {
        if (!keys || $8 + 0 > p50) p50 = $8 + 0
        if (!keys || $10 + 0 > p99) { p99 = $10 + 0; at = $2 }
        keys++
      }
    }
    $1 == "s" {
      window($4, $5)
      a = anchor("schedule", $2 "." $3)
      split("scheduled completed late dropped aborted max_queue_depth", f, " ")
      for (k = 1; k <= 6; k++) {
        put(a, "pherf.schedule." f[k], "count", $(k + 5), "ops")
        if (k <= 5) sum[k] += $(k + 5)
      }
      put(a, "pherf.schedule.max_drift_us", "duration", $12, "us")
      if (!schedules || $11 + 0 > depth) depth = $11 + 0
      if (!schedules || $12 + 0 > drift) drift = $12 + 0
      schedules++
    }
    END {
      cs = ws
      ce = we
      split("scheduled completed late dropped aborted", f, " ")
      put("steady@pherf", "pherf.operations", "count", sprintf("%.0f", ops), "ops")
      if (schedules) {
        for (k = 1; k <= 5; k++)
          put("steady@pherf", "pherf.schedule." f[k], "count", sprintf("%.0f", sum[k]), "ops")
        put("steady@pherf", "pherf.schedule.max_queue_depth", "count", depth, "ops")
        put("steady@pherf", "pherf.schedule.max_drift_us", "duration", drift, "us")
      }
      if (keys) {
        put("steady@pherf", "query_latency.p50_ms", "duration", sprintf("%.3f", p50 / 1000), "ms")
        put("steady@pherf", "query_latency.p99_ms", "duration", sprintf("%.3f", p99 / 1000), "ms")
      }
      printf "t\t%d\t%.0f\t%s\t%s\n", keys, ops, (keys ? p99 : ""), at
    }'
}

## @description  Emits the capability description document for the pherf driver.
## @return       Writes the document to stdout and exits 0.
verb_describe() {
  local hdr="drivers/$PHERF_NAME/results_HDR"
  dv_describe "$PHERF_NAME" \
    "Runs a Pherf scenario and records its latency report, its health verdict and one aggregate\
 interval per query group." \
    "setup@load|prepare
steady@pherf|run" \
    "pherf.run_count
pherf.rows
pherf.rows_min
pherf.rows_max
pherf.load.rows
pherf.operations
pherf.schedule.scheduled
pherf.schedule.completed
pherf.schedule.late
pherf.schedule.dropped
pherf.schedule.aborted
pherf.schedule.max_queue_depth
pherf.schedule.max_in_flight" \
    "" \
    "pherf.avg_time_ms
pherf.min_time_ms
pherf.max_time_ms
achieved_qps
pherf.load.rows_per_s
query_latency.p50_ms
query_latency.p99_ms
pherf.latency.min_us
pherf.latency.max_us
pherf.latency.mean_us
pherf.latency.p50_us
pherf.latency.p90_us
pherf.latency.p99_us
pherf.latency.p999_us
pherf.schedule.max_drift_us" \
    "offered_rate|Pherf grades its open-loop attainment in pherf.health.attainment
query_errors|the report counts no failed closed-loop operation
driver.storage_scans|request metrics are off
driver.rpc_calls|request metrics are off" \
    "oplog/|no operation log" \
    "drivers/$PHERF_NAME/results/
drivers/$PHERF_NAME/groups.tsv
$hdr/
$hdr/LATENCY_$PHERF_LABEL_RUN.json
$hdr/LATENCY_$PHERF_LABEL_RUN.hlog
$hdr/LATENCY_${PHERF_LABEL_RUN}_intervals.hlog
$hdr/VERDICT_$PHERF_LABEL_RUN.tsv"
}

# Verifies that the scenario file, every schema file, and the properties file specified by the
# test arguments exist and are readable, and ensures that no two staged file names collide.
## @description  Validates the workload files and arguments for the test definition.
## @return       Returns 0 when the definition is valid, 1 otherwise, or exits 2 on bad arguments.
verb_validate() {
  local file kind problem failed=0 names=" "
  pherf_args "$@"
  for file in "scenario:$PHERF_SCENARIO" "properties:$PHERF_PROPERTIES" \
    ${PHERF_SCHEMAS[@]+"${PHERF_SCHEMAS[@]/#/schema:}"}; do
    kind=${file%%:*}
    file=${file#*:}
    problem=""
    if [ -z "$file" ]; then
      problem="no pherf.properties: give --properties FILE outside a working tree"
    elif [ ! -f "$file" ] || [ ! -r "$file" ]; then
      problem="no readable file"
    fi
    case "$kind:$file" in
    scenario:*.xml)
      if [ -z "$problem" ] && ! grep -q '<scenario' "$file"; then
        problem="the file holds no <scenario> element"
      fi
      ;;
    scenario:*) problem="${problem:+$problem; }a scenario file name ends in .xml" ;;
    schema:*.sql)
      case "$names" in
      *" ${file##*/} "*) problem="${problem:+$problem; }a second schema file of this name" ;;
      esac
      names="$names${file##*/} "
      ;;
    schema:*) problem="${problem:+$problem; }a schema file name ends in .sql" ;;
    esac
    if [ -n "$problem" ]; then
      failed=$((failed + 1))
      sx_verdict "pherf.$kind" FAIL "${file:-pherf.properties}: $problem"
    fi
  done
  if [ "$failed" != 0 ]; then
    sx_verdict driver.workload_valid FAIL "$failed Pherf files are refused"
    return "$PX_EXIT_FAIL"
  fi
  sx_verdict driver.workload_valid PASS "scenario ${PHERF_SCENARIO##*/}," \
    "${#PHERF_SCHEMAS[@]} schema files"
}

## @description  Stages the workload files, applies the schema and loads data within setup@load,
##               and records the tables defined in the schema files.
## @return       Returns 0, or the driver code (1, 2, or 3) on failure; exits 2 on bad arguments.
verb_prepare() {
  local remote url status=0
  pherf_args "$@"
  dv_cluster
  dv_tables_parse ${PHERF_SCHEMAS[@]+"${PHERF_SCHEMAS[@]}"} >"$PX_DRIVER_DIR/tables.list" ||
    return "$PX_EXIT_FAIL"
  remote="$(dv_remote || exit "$?")" || return $?
  url="$(dv_jdbc_url || exit "$?")" || return $?
  pherf_stage "$remote" || return $?
  if [ "${#PHERF_SCHEMAS[@]}" -gt 0 ]; then
    set -- -schemaFile "$(pherf_pattern datamodel)" -l
  else
    set -- -disableSchemaApply -l
  fi
  pb_stage begin setup@load || return
  pherf_exec "$url" "$PHERF_LABEL_LOAD" "$@" || status=$?
  pb_stage end setup@load || return
  if [ "$status" != 0 ]; then
    pherf_failed prepare "$status" pherf.load "Pherf failed to apply the schema or load the data,"
    return "$status"
  fi
  dv_tables_record "$PX_DRIVER_DIR/tables.list" "${PX_TIMEOUT_DEFAULT:-300}" "$url"
}

## @description  Executes the query sets within steady@pherf, then copies the results into results/
##               and the latency and verdict files into results_HDR/.
## @return       Returns 0, or the driver code (1, 2, or 3) on failure; exits 2 on bad arguments.
verb_run() {
  local remote url status=0 start end code=0 hdr=0
  pherf_args "$@"
  dv_cluster
  remote="$(dv_remote || exit "$?")" || return $?
  url="$(dv_jdbc_url || exit "$?")" || return $?
  pherf_stage "$remote" || return $?
  # Pre-create the remote results_HDR directory so that if Pherf terminates before writing any HDR
  # artifacts, retrieving the directory produces an empty copy rather than a copy failure.
  sb_exec "$PX_SCOPE_ID" client 0 "${PX_TIMEOUT_VERB:-300}" -- mkdir -p "$remote/results_HDR" \
    >&2 || hdr=$?
  if [ "$hdr" != 0 ]; then
    px_error "cannot create $remote/results_HDR in client 0 (status $hdr)"
    return "$(dv_code "$hdr")"
  fi
  rm -f "$PX_DRIVER_DIR/run.tsv"
  pb_stage begin steady@pherf || return
  start="$(px_epoch_ms)"
  pherf_exec "$url" "$PHERF_LABEL_RUN" -disableSchemaApply -q || status=$?
  end="$(px_epoch_ms)"
  pb_stage end steady@pherf || return
  pb_header "$PX_DRIVER_DIR/run.tsv" "start_ms end_ms status" || return
  px_tsv_row "$start" "$end" "$status" >>"$PX_DRIVER_DIR/run.tsv" || return "$PX_EXIT_FAIL"
  dv_get results "$PX_DRIVER_DIR/results" || code=$?
  dv_get results_HDR "$PX_DRIVER_DIR/results_HDR" || hdr=$?
  [ "$code" != 0 ] || code=$hdr
  if [ "$status" != 0 ]; then
    pherf_failed run "$status" pherf.execution "Pherf failed to run the query sets,"
    return "$status"
  fi
  return "$code"
}

## @description  Drops the tables from the schema files and removes the remote work directory;
##               repeated invocations find nothing to do.
## @return       Returns 0, or the driver code (1, 2, or 3) on failure; exits 2 on bad arguments.
verb_restore() {
  pherf_args "$@"
  dv_cluster
  dv_tables_restore
}

# Validates that the Pherf verdict file from the run contains five pherf.health rows with a known
# severity, a known class, and source pherf, and appends those rows unchanged to verdicts.tsv.
## @description  Validates and appends the Pherf health verdict rows from the run to verdicts.tsv.
## @return       Returns 0, or 1 or 2 when the verdict stream cannot be written.
pherf_verdict_copy() {
  local file="$PX_DRIVER_DIR/results_HDR/VERDICT_$PHERF_LABEL_RUN.tsv" bad stream
  if [ ! -f "$file" ]; then
    sx_verdict pherf.verdict SKIP "Pherf wrote no verdict file, a Pherf before P12"
    return 0
  fi
  # Because px-report escalates a malformed verdict row to ERROR and px-bundle validate rejects the
  # bundle, a verdict file containing any invalid row is not appended at all; instead, the driver
  # records a FAIL verdict attributing the fault to Pherf.
  bad="$(awk -F '\t' -v severities="$SX_SEVERITIES" -v classes="$SX_CLASSES" '
    BEGIN {
      n = split(severities, s, " "); for (i = 1; i <= n; i++) sev[s[i]] = 1
      n = split(classes, c, " "); for (i = 1; i <= n; i++) cls[c[i]] = 1
    }
    {
      why = ""
      if (NF != 5) why = NF " fields, not 5"
      else if ($1 !~ /^pherf\.health\.[a-z_]+$/) why = "check \"" $1 "\""
      else if (!($2 in sev)) why = "severity \"" $2 "\""
      else if (!($3 in cls)) why = "class \"" $3 "\""
      else if ($4 != "pherf") why = "source \"" $4 "\""
      if (why != "") { first = "line " NR ": " why; exit }
    }
    END {
      if (first != "") print first
      else if (NR != 5) print NR " rows, not 5"
    }' "$file")"
  if [ -n "$bad" ]; then
    sx_verdict pherf.verdict FAIL "${file##*/}: $bad"
    return 0
  fi
  stream="$(sx_verdict_file)" || return $?
  # Copy each row verbatim through awk so that a trailing newline (LF) is guaranteed even if the
  # last row of the input file lacks one.
  awk '{ print }' "$file" >>"$stream" || return "$PX_EXIT_FAIL"
  sx_verdict pherf.verdict PASS "appended the $(awk 'END { print NR }' "$file") rows of" \
    "${file##*/}, with the source pherf"
}

# Validates the JSON latency report and companion histogram log for the run across the given
# steady-state start and end window, records the derived metrics, emits the pherf.latency verdict,
# and populates PHERF_JSON_OPS when the report is valid.
## @description  Records metrics from the run latency report and emits the pherf.latency verdict.
## @return       Returns 0, or 1 when a record cannot be written.
pherf_latency() {
  local dir="$PX_DRIVER_DIR/results_HDR" json rows metrics hlog first
  local kind anchor key class value unit s e keys ops p99 at
  PHERF_JSON_OPS=""
  json="$dir/LATENCY_$PHERF_LABEL_RUN.json"
  if [ ! -f "$json" ]; then
    sx_verdict pherf.latency SKIP "run left no ${json##*/}, a Pherf before P4"
    return 0
  fi
  if ! rows="$(pherf_json_rows "$json" || exit "$?")"; then
    sx_verdict pherf.latency FAIL "${json##*/}: ${rows##*"$PX_TAB"}"
    return 0
  fi
  # The driver reads summary values directly from the JSON latency report rather than decoding the
  # raw histogram log. Because the same histogram recorders write both files, the run histogram log
  # is verified to carry the expected recorder configuration header matching the report.
  hlog="$(printf '%s\n' "$rows" | awk -F '\t' '$1 == "w" { print $4 }')"
  first=""
  [ ! -f "$dir/$hlog" ] || IFS= read -r first <"$dir/$hlog" || true
  if [ "$first" != "$PHERF_HLOG_HEADER" ]; then
    sx_verdict pherf.latency FAIL "${json##*/} names the run log $hlog, which is absent or" \
      "does not start with the header of LATENCY.md"
    return 0
  fi
  metrics="$(printf '%s\n' "$rows" | pherf_latency_metrics "$1" "$2")" || return "$PX_EXIT_FAIL"
  while IFS="$PX_TAB" read -r kind anchor key class value unit s e; do
    [ "$kind" != m ] || pb_metric "$key" "$class" "$value" "$unit" "$anchor" "$s" "$e" || return
  done <<EOF
$metrics
EOF
  # Extract the summary row containing the steady key count, total operation count, worst p99
  # latency, and the key at which that p99 occurred.
  IFS="$PX_TAB" read -r kind keys ops p99 at <<EOF
$(printf '%s\n' "$metrics" | awk -F '\t' '$1 == "t"')
EOF
  PHERF_JSON_OPS=$ops
  if [ "$keys" = 0 ]; then
    sx_verdict pherf.latency PASS "${json##*/} holds no steady key"
  else
    sx_verdict pherf.latency PASS "$keys steady keys, $ops operations, worst p99 $p99 us at $at"
  fi
}

# Processes Pherf aggregate CSV files for the given steady-state start and end timestamps (and a
# flag fixed to "yes" when the JSON latency report is valid), writing groups.tsv, metric records,
# and the pherf.results verdict while setting PHERF_CSV_RUNS.
## @description  Converts the aggregate CSV output into groups.tsv, metric records, and
##               pherf.results.
## @return       Returns 0, or 1 when a record cannot be written.
pherf_csv() {
  local start=$1 end=$2 json=$3 file rows groups group anchor gs ge runs result avg min max
  local total=0 count=0 table="$PX_DRIVER_DIR/groups.tsv"
  local csv=()
  PHERF_CSV_RUNS=""
  while IFS= read -r file; do
    [ -z "$file" ] || csv+=("$file")
  done <<EOF
$(find "$PX_DRIVER_DIR/results" -type f -name 'RESULT_*_aggregate.csv' 2>/dev/null | LC_ALL=C sort)
EOF
  if [ "${#csv[@]}" = 0 ] && [ "$json" = yes ]; then
    sx_verdict pherf.results SKIP "run left no RESULT_*_aggregate.csv, and the latency report" \
      "holds the operations"
    return 0
  fi
  if [ "${#csv[@]}" = 0 ]; then
    sx_verdict pherf.results FAIL "run left no RESULT_*_aggregate.csv in $PX_DRIVER_DIR/results"
    return 0
  fi
  if ! rows="$(pherf_csv_rows "${csv[@]}" || exit "$?")"; then
    sx_verdict pherf.results FAIL "an aggregate CSV does not carry the AGGREGATE_PERFORMANCE" \
      "header of Header.java"
    return 0
  fi
  groups="$(printf '%s\n' "$rows" | awk 'NF' | pherf_groups "$start" "$end" || exit "$?")" ||
    return "$PX_EXIT_FAIL"
  rm -f "$table"
  pb_header "$table" "group anchor start_ms end_ms run_count avg_time_ms min_time_ms max_time_ms" ||
    return
  while IFS="$PX_TAB" read -r group anchor gs ge runs avg min max; do
    [ -n "$anchor" ] || continue
    px_tsv_row "$group" "$anchor" "$gs" "$ge" "$runs" "$avg" "$min" "$max" >>"$table" ||
      return "$PX_EXIT_FAIL"
    pb_metric pherf.run_count count "$runs" runs "$anchor" "$gs" "$ge" || return
    pb_metric pherf.avg_time_ms duration "$avg" ms "$anchor" "$gs" "$ge" || return
    pb_metric pherf.min_time_ms duration "$min" ms "$anchor" "$gs" "$ge" || return
    pb_metric pherf.max_time_ms duration "$max" ms "$anchor" "$gs" "$ge" || return
    total=$((total + runs))
    count=$((count + 1))
  done <<EOF
$groups
EOF
  pb_metric pherf.run_count count "$total" runs steady@pherf "$start" "$end" || return
  if [ "$count" = 0 ]; then
    sx_verdict pherf.results FAIL "the aggregate CSV holds no query group"
  else
    sx_verdict pherf.results PASS "$count query groups, $total query runs"
  fi
}

## @description  Lists the Pherf result files whose names match the given glob pattern (pattern).
## @return       Writes the matching paths in lexicographical order to stdout, one per line, and
##               exits 0.
pherf_results() {
  find "$PX_DRIVER_DIR/results" -type f -name "$1" 2>/dev/null | LC_ALL=C sort
}

## @description  Appends the Pherf verdict rows and records the latency, row-count, and load data.
## @return       Returns 0 when the report is written or run left nothing, 1 or 2 when it cannot be
##               written, or exits 2 on bad arguments.
verb_report() {
  local start end json=no file rows
  local xml=()
  pherf_args "$@"
  dv_window pherf.results steady@pherf "no query set ran" || return 0
  start=$DV_START end=$DV_END
  # Pherf emits its health verdict file even when the query run itself fails.
  pherf_verdict_copy || return
  pherf_latency "$start" "$end" || return
  [ -z "$PHERF_JSON_OPS" ] || json=yes
  # The XML result files record each execution duration and its result row count; a -mt workload
  # generates no XML result files.
  while IFS= read -r file; do
    [ -z "$file" ] || xml+=("$file")
  done <<EOF
$(pherf_results 'RESULT_*_run.xml')
EOF
  if [ "${#xml[@]}" != 0 ]; then
    rows="$(pherf_xml_rows "$start" "$end" "${xml[@]}")" || return "$PX_EXIT_FAIL"
    pherf_record "$rows" || return
  fi
  pherf_load "$PX_DRIVER_DIR" || return
  pherf_csv "$start" "$end" "$json" || return
  # Compute achieved QPS from the operation count recorded in a valid JSON latency report.
  if [ -n "$PHERF_JSON_OPS" ] && [ "$end" -gt "$start" ]; then
    pb_metric achieved_qps duration \
      "$(awk -v n="$PHERF_JSON_OPS" -v ms="$((end - start))" \
        'BEGIN { printf "%.3f", n * 1000 / ms }')" ops/s steady@pherf "$start" "$end" || return
  fi
}

dv_main "$@"
