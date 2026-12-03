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
# 0 and converts the resulting aggregate CSV output into one measurement
# interval per query group. See docs/driver-contract.md, section "pherf", for
# the specification.
#
# Workload arguments take the form:
#
#   --scenario FILE [--schema FILE]... [--properties FILE]
#   [--scenario-name NAME] [-- PHERF_OPTION...]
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
# The prepare verb applies the schema and loads data (-l) inside the setup@load
# stage. The run verb executes the query sets (-q) inside the steady@pherf stage
# and copies the remote result directory into $PX_DRIVER_DIR/results. The report
# verb reads only from that local copy.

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
PHERF_OPTIONS=()

# These are the column names from the AGGREGATE_PERFORMANCE header defined in
# phoenix-pherf/src/main/java/org/apache/phoenix/pherf/result/file/Header.java that the report
# phase extracts and processes.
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

## @description  Parses the test arguments into the PHERF_* variables, resolving file paths as
##               absolute paths.
## @return       Returns 0, or exits 2 on an unknown option, a missing value, or no scenario.
pherf_args() {
  PHERF_SCENARIO=""
  PHERF_SCHEMAS=()
  PHERF_PROPERTIES=""
  PHERF_SCENARIO_NAME=""
  PHERF_OPTIONS=()
  while [ $# -gt 0 ]; do
    case "$1" in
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

## @description  Populates the local staging directory under PX_DRIVER_DIR for the given remote
##               work directory and uploads it to client 0 as stage.
## @return       Returns 0 on success, or the driver exit code of the copy (1, 2, or 3).
pherf_stage() {
  local remote=$1 stage="$PX_DRIVER_DIR/stage" file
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
  rm -rf "$stage"
  mkdir -p "$stage/scenario" "$stage/datamodel" || return "$PX_EXIT_FAIL"
  cp "$PHERF_SCENARIO" "$stage/scenario/" || return "$PX_EXIT_FAIL"
  for file in ${PHERF_SCHEMAS[@]+"${PHERF_SCHEMAS[@]}"}; do
    cp "$file" "$stage/datamodel/" || return "$PX_EXIT_FAIL"
  done
  {
    grep -v -e '^pherf\.default\.results\.dir=' -e '^pherf\.default\.summary\.file=' \
      "$PHERF_PROPERTIES" || true
    printf 'pherf.default.results.dir=%s/results\n' "$remote"
    printf 'pherf.default.summary.file=%s/results/summary.html\n' "$remote"
  } >"$stage/pherf.properties" || return "$PX_EXIT_FAIL"
  dv_put "$stage" stage
}

## @description  Executes Pherf on client 0 using the given URL and Pherf phase options along with
##               the staged scenario and configured test options.
## @return       Returns 0 on success, or the driver exit code of the execution (1, 2, or 3).
pherf_exec() {
  local url=$1 scenario
  shift
  scenario="$(pherf_pattern scenario "${PHERF_SCENARIO##*/}")"
  set -- -z "${url#jdbc:phoenix:}" -scenarioFile "$scenario" "$@"
  if [ -n "$PHERF_SCENARIO_NAME" ]; then
    set -- "$@" -scenarioName "$PHERF_SCENARIO_NAME"
  fi
  # Bound the workload by PX_TIMEOUT_RUN, the timeout bound for prepare and run; px-run stops the
  # verb first when its shared deadline is reached.
  dv_java "${PX_TIMEOUT_RUN:-3600}" --cp stage "$PHERF_CLASS" "$@" \
    ${PHERF_OPTIONS[@]+"${PHERF_OPTIONS[@]}"}
}

# Parses one or more Pherf aggregate CSV files while respecting CSV quoting rules, converts each
# GMT START_TIME timestamp to epoch milliseconds, and emits rows containing the fields
# "start_ms group avg_max avg avg_min run_count".
## @description  Extracts normalized performance rows from the given Pherf aggregate CSV files.
## @return       Writes the rows to stdout and returns 0, or returns 1 if a header lacks a column.
pherf_csv_rows() {
  # shellcheck disable=SC1004 # The backslash newline continues the awk statement.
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

## @description  Emits the driver capability description document for the pherf driver.
## @return       Writes the description document to stdout and returns 0.
verb_describe() {
  dv_describe "$PHERF_NAME" \
    "Runs a Pherf scenario and records one aggregate interval per query group." \
    "setup@load|prepare
steady@pherf|run" \
    "pherf.run_count
pherf.result_rows" \
    "" \
    "pherf.avg_time_ms
pherf.min_time_ms
pherf.max_time_ms
achieved_qps" \
    "query_latency.p50_ms|the aggregate CSV holds averages only
query_latency.p99_ms|the aggregate CSV holds averages only
offered_rate|Pherf has no schedule
query_errors|the aggregate CSV records no failed query
driver.storage_scans|request metrics are off
driver.rpc_calls|request metrics are off" \
    "oplog/|no operation log" \
    "drivers/$PHERF_NAME/results/
drivers/$PHERF_NAME/groups.tsv"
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
  pherf_exec "$url" "$@" || status=$?
  pb_stage end setup@load || return
  if [ "$status" != 0 ]; then
    sx_verdict pherf.load FAIL "Pherf failed to apply the schema or load the data," \
      "driver code $status"
    return "$status"
  fi
  dv_tables_record "$PX_DRIVER_DIR/tables.list" "${PX_TIMEOUT_DEFAULT:-300}" "$url"
}

## @description  Executes the query sets within the steady@pherf stage and copies the generated
##               results into results/.
## @return       Returns 0, or the driver code (1, 2, or 3) on failure; exits 2 on bad arguments.
verb_run() {
  local remote url status=0 start end code=0
  pherf_args "$@"
  dv_cluster
  remote="$(dv_remote || exit "$?")" || return $?
  url="$(dv_jdbc_url || exit "$?")" || return $?
  pherf_stage "$remote" || return $?
  rm -f "$PX_DRIVER_DIR/run.tsv"
  pb_stage begin steady@pherf || return
  start="$(px_epoch_ms)"
  pherf_exec "$url" -disableSchemaApply -q || status=$?
  end="$(px_epoch_ms)"
  pb_stage end steady@pherf || return
  pb_header "$PX_DRIVER_DIR/run.tsv" "start_ms end_ms status" || return
  px_tsv_row "$start" "$end" "$status" >>"$PX_DRIVER_DIR/run.tsv" || return "$PX_EXIT_FAIL"
  dv_get results "$PX_DRIVER_DIR/results" || code=$?
  if [ "$status" != 0 ]; then
    sx_verdict pherf.execution FAIL "Pherf failed to run the query sets, driver code $status"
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

## @description  Converts the aggregate CSV into groups.tsv, metric records, and pherf.results.
## @return       Returns 0 when the report is written or run left nothing, 1 when it cannot be
##               written, or exits 2 on bad arguments.
verb_report() {
  local start end file rows groups group anchor gs ge runs result avg min max
  local total=0 count=0 table="$PX_DRIVER_DIR/groups.tsv"
  local csv=()
  pherf_args "$@"
  dv_window pherf.results steady@pherf "no query set ran" || return 0
  start=$DV_START end=$DV_END
  while IFS= read -r file; do
    [ -z "$file" ] || csv+=("$file")
  done <<EOF
$(find "$PX_DRIVER_DIR/results" -type f -name 'RESULT_*_aggregate.csv' 2>/dev/null | LC_ALL=C sort)
EOF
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
  if [ "$end" -gt "$start" ]; then
    pb_metric achieved_qps duration \
      "$(awk -v n="$total" -v ms="$((end - start))" 'BEGIN { printf "%.3f", n * 1000 / ms }')" \
      ops/s steady@pherf "$start" "$end" || return
  fi
  if [ "$count" = 0 ]; then
    sx_verdict pherf.results FAIL "the aggregate CSV holds no query group"
  else
    sx_verdict pherf.results PASS "$count query groups, $total query runs"
  fi
}

dv_main "$@"
