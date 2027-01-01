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

# Shared deployment generator toolkit sourced by both backend generators: docker/compose.gen.sh for
# the Compose backend and k8s/manifests.gen.sh for the Kubernetes backend. Centralizing these
# facilities ensures that one role table, one suite of value checks, one set of plug-in render
# hooks, one topology record format, and one fail-closed validator govern both rendering pipelines,
# so that adding or modifying a role or validation rule requires changes in only one place.
#
# This library encapsulates the backend-neutral components of a deployment render:
#   - command-line parsing, configuration loading, and target directory resolution,
#   - the master role table, the set of scalable roles, the on-demand role groups, and the service
#     table rows together with their aggregated memory totals,
#   - validation checks for every configuration parameter, which abort the render with exit code 2
#     and identify the offending variable by name,
#   - execution of the render hooks for all enabled plug-ins,
#   - generation of the deployment topology record (topology.env) alongside the cluster sizing
#     record (sizing.tsv) and its cryptographic digest,
#   - management of the temporary staging directory, which preserves any prior render at the target
#     path until the new render finishes,
#   - fail-closed validation: pxg_require rejects any unset variable name, pxg_expand rejects any
#     template placeholder lacking a value, and pxg_validate rejects any rendered file in which an
#     unexpanded placeholder survived. Because the Compose generator emits its output directly
#     without templates, only the Kubernetes manifest generator invokes pxg_expand.
# The backend-specific emitters remain in each individual generator script. Before starting a
# render, the calling generator sets PXG_MARKER, which is written as the first line of its topology
# record.
#
# Sourcing this library writes no files by itself and invokes no external runtime.

# This file is a shell library and must be sourced rather than executed directly; direct execution
# is rejected as an operator error.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  printf 'px: lib/deploy.sh is a library. Source it from a generator.\n' >&2
  exit 2
fi

if [ -n "${PXG_KIT_LOADED:-}" ]; then
  return 0
fi
PXG_KIT_LOADED=1

PXG_KIT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/common.sh
. "$PXG_KIT_DIR/common.sh"
# The backend contract defines the validation grammars for cluster names and local image tags, and
# sourcing it does not bind the process to a specific backend implementation.
# shellcheck source=SCRIPTDIR/backend/contract.sh
. "$PXG_KIT_DIR/backend/contract.sh"
# shellcheck source=SCRIPTDIR/plugin.sh
. "$PXG_KIT_DIR/plugin.sh"

# Master role table listed in the exact order in which roles appear in the rendered output files.
# Each row defines a role name, the uppercase key used in its sizing variables (such as RS in
# PX_RS_HEAP_MIB), and its space-separated port families. Because row ordering is preserved in the
# generated artifacts, reordering this table changes every rendered file. Each port family is
# specified as name:base:step, where instance i receives port base + step * i. The base ports keep
# the upstream default values at instance 0 except for two families shifted so that a step of 10
# cannot collide with a neighboring port: the RegionServer web UI moves to 16025 because 16030 is
# the RPC port of instance 1, and the NodeManager family starts at 8140 because 8040 + 40 would
# collide with 8080. The debug ports for singleton roles occupy 15001-15010.
PXG_TABLE="zookeeper ZK client:2181:0 debug:15006:0
namenode NN rpc:8020:0 http:9870:0 debug:15002:0
secondarynamenode SNN http:9868:0 debug:15003:0
datanode DN data:9866:10 ipc:9867:10 http:9864:10 debug:15021:1
resourcemanager RM scheduler:8030:0 tracker:8031:0 rpc:8032:0 admin:8033:0 http:8088:0 \
debug:15004:0
nodemanager NM localizer:8140:10 rpc:8141:10 http:8142:10 shuffle:13562:10 debug:15031:1
jobhistory JHS rpc:10020:0 http:19888:0 admin:10033:0 debug:15005:0
hbase-master MASTER rpc:16000:0 http:16010:0 debug:15001:0
regionserver RS rpc:16020:10 http:16025:10 debug:15011:1
traceserver TRACESERVER ingest:4318:0 http:8864:0 debug:15010:0
client CLIENT debug:15007:0
tooling TOOLING debug:15008:0
setup SETUP debug:15009:0
pherf-controller PHERF_CONTROLLER rest:8780:0
pherf-agent PHERF_AGENT"
PXG_ROLES="$(printf '%s\n' "$PXG_TABLE" | cut -d' ' -f1)"

# Roles that support horizontal scaling across multiple instances. Every scalable role is capped at
# nine instances because the debug ports for each scaled role occupy a single decade above its base
# port (15011-15019, 15021-15029, and 15031-15039); a tenth instance would claim the decade's guard
# port, and an eleventh would collide with the base port of the adjacent role. A Distributed Pherf
# tier agent exposes no port of its own, but it enforces the same nine-instance ceiling.
PXG_SCALED="datanode nodemanager regionserver pherf-agent"

# Every daemon binds to all network interfaces within its own container instance, and the topology
# record exports this wildcard address to every service as PX_BIND_HOST.
PXG_BIND_HOST=0.0.0.0

# Regular-expression grammars governing all configuration values emitted by the generator. Because
# rendered values are written inside double quotes in YAML manifests and unquoted in environment
# files, and because Compose interpolates dollar signs in both contexts, no grammar permits a
# dollar sign, a quote, a backslash, or a hash character. Every value written during a render must
# either satisfy one of these grammars or be a numeric value computed by the generator itself.
PXG_MIB_RE='^[1-9][0-9]*$'
PXG_FRACTION_RE='^0\.[0-9][0-9]?$'
PXG_VERSION_RE='^[A-Za-z0-9][A-Za-z0-9._-]*$'
PXG_LABEL_RE='^[a-z0-9][a-z0-9.-]*$'
PXG_PATH_RE='^/[A-Za-z0-9 ._/+@-]*$'
# Regular-expression grammar that validates the ZooKeeper quorum string when the tier targets an
# external cluster.
PXG_QUORUM_RE='^[A-Za-z0-9._:,/-]+$'

# Constants for the Distributed Pherf tier defined by the docker/pherf image and shared across both
# backend generators. Because agents connect to the controller's agent channel port only over the
# internal deployment network, the external port map omits that port just as it omits internal
# MapReduce task ports. Each JVM sizes its heap as a fixed percentage of its container memory
# limit: the controller allocates 50 percent, while each agent allocates 35 percent because the
# resident agent daemon and a concurrent Pherf child process share the same container budget.
PXG_PHERF_AGENT_PORT=8790
PXG_PHERF_CONTROLLER_PCT=50
PXG_PHERF_AGENT_PCT=35
# Upper bound on the number of Distributed Pherf agents allowed under the validation run class.
PXG_PHERF_VALIDATION_AGENTS=2

# Memory totals recorded in topology.env are summed from the memory limits of rendered services:
# PX_TOPOLOGY_MEM_MIB aggregates every rendered service, PX_TOPOLOGY_MEM_EAGER_MIB aggregates the
# services started eagerly by sb_provision, and PX_GROUP_<GROUP>_MEM_MIB aggregates each on-demand
# role group (YARN and the Distributed Pherf tier). Each host file in docker/env lists these sums
# for common scenarios and compares them with the budget of its host. The total includes the setup
# service in full, because it can still run while the other roles start.

# Per-render state accumulators populated and read by the generator toolkit during a render pass.
PXG_RENDERED=""
PXG_YARN_ROLES=""
PXG_PHERF_ROLES=""
PXG_HOOK_OPTS=""
PXG_OVERLAY_HOST=""
PXG_STAGING=""
PXG_SERVICES=0
PXG_MEM_TOTAL=0
PXG_MEM_EAGER=0
PXG_MEM_YARN=0
PXG_MEM_PHERF=0
PXG_REPLICATION=0
PXG_ZOOKEEPER=""
PXG_HBASE_HADOOP=""
PXG_TSV=""
PXG_QUORUM=""
PXG_SIZING_DIGEST=""
# The trace decision of the render. PXG_TRACE is 1 only for a traced render, and PXG_TRACE_AGENT
# then holds the version of the staged trace agent. PXG_TRACE_TIER is 1 when the traced render also
# holds the Distributed Pherf tier, so that the pherf agents load the trace agent.
PXG_TRACE=0
PXG_TRACE_AGENT=""
PXG_TRACE_TIER=0
# The trace layer of the pherf image, and the memory file system of a traced pherf agent. The
# memory file system holds the ratio file and the client configuration that the wrapper of the
# image writes. Its size is a small bound in MiB, and every user of the container can write to it.
PXG_PHERF_TRACE_LAYER=/opt/px-tools/trace
PXG_PHERF_TRACE_RUN=/run/px-trace
# shellcheck disable=SC2034 # The generator of each backend reads the size.
PXG_PHERF_TRACE_SIZE_MIB=8
# The trace store of the render. PXG_TRACE_STORE is cluster or external, and PXG_TRACE_URL then
# holds the converted store URL. PXG_TRACE_STORE_CONF holds the resolved store directory, and
# PXG_TRACE_SITE is 1 when operator site files configure the store connection.
PXG_TRACE_STORE=cluster
PXG_TRACE_URL=""
PXG_TRACE_STORE_CONF=""
PXG_TRACE_SITE=0
# Column header line for services.tsv, which --check also emits above the rendered service table.
PXG_SERVICES_HEADER='# service role index group start mem_limit_mib heap_mib direct_mib jdk'

# Command-line option state populated by pxg_cli, together with the resolved target deployment
# directory populated by pxg_prepare.
PXG_CHECK=0
PXG_NO_RECORD=0
PXG_OUT=""
PXG_SCALES=()
PXG_TARGET=""

## @description  Extracts a requested column from a role's table row: either key (the sizing
##               variable key) or ports (the space-separated port family definitions).
## @return       Writes the selected column to stdout. Exits 0 on match, or 1 for an unknown role.
pxg_role() {
  local role key ports
  while read -r role key ports; do
    [ "$role" = "${1:-}" ] || continue
    case "${2:-}" in
    key) printf '%s\n' "$key" ;;
    *) printf '%s\n' "$ports" ;;
    esac
    return 0
  done <<EOF
$PXG_TABLE
EOF
  return 1
}

## @description  Lists the active port families (name:base:step) for a role, including the debug
##               family only when PX_JVM_DEBUG=1.
## @return       Writes one port family per line to stdout and exits 0.
pxg_role_families() {
  local family
  for family in $(pxg_role "${1:-}" ports); do
    if [ "${family%%:*}" = debug ] && [ "$PX_JVM_DEBUG" != 1 ]; then
      continue
    fi
    printf '%s\n' "$family"
  done
}

## @description  Determines the configured instance count for a role, returning PX_<KEY>_COUNT for
##               a scalable role and 1 for a singleton role.
## @return       Writes the instance count to stdout and exits 0.
pxg_role_count() {
  local var
  if pxg_is_scaled "${1:-}"; then
    var="PX_$(pxg_role "$1" key)_COUNT"
    printf '%s\n' "${!var}"
    return 0
  fi
  printf '1\n'
}

# A traced JVM loads the trace agent, which needs memory outside the heap. The agent memory adds to
# the container limit, and the heap and the direct memory stay the same. Thus the garbage collector
# of a traced JVM behaves as on an untraced cluster. A pherf agent container holds the resident
# agent and one child JVM, so it gets the memory of two agents.
## @description  Gives the memory that the trace agent adds to the container limit of a role.
## @return       Writes the MiB value to stdout, 0 for a role without the agent, and exits 0.
pxg_trace_agent_mib() {
  if [ "$PXG_TRACE" = 1 ]; then
    case "${1:-}" in
    hbase-master | regionserver | client)
      printf '%s\n' "$PX_TRACE_AGENT_MIB"
      return 0
      ;;
    pherf-agent)
      if [ "$PXG_TRACE_TIER" = 1 ]; then
        printf '%s\n' "$((2 * PX_TRACE_AGENT_MIB))"
        return 0
      fi
      ;;
    esac
  fi
  printf '0\n'
}

# Every place that writes or sums a container limit uses this value, so the service table, the
# sizing record and the manifests agree.
## @description  Gives the container memory limit of a role: PX_<KEY>_MEM_MIB plus the memory of
##               the trace agent on a traced render.
## @return       Writes the MiB value to stdout and exits 0.
pxg_mem_of() {
  local var mem
  var="PX_$(pxg_role "${1:-}" key)_MEM_MIB"
  mem=${!var}
  if [ "$PXG_TRACE" = 1 ]; then
    mem=$((mem + $(pxg_trace_agent_mib "$1")))
  fi
  printf '%s\n' "$mem"
}

# Both deployment generators emit an identical row for the same role instance.
## @description  Appends a service table row for one instance (role, index) to PXG_TSV and adds its
##               container memory limit to the deployment memory accumulators.
## @return       Exits 0.
pxg_service_row() {
  local role=$1 index=$2 key var mem heap direct jdk group start=""
  key="$(pxg_role "$role" key)"
  mem="$(pxg_mem_of "$role")"
  var="PX_${key}_HEAP_MIB" && heap=${!var}
  var="PX_${key}_DIRECT_MIB" && direct=${!var}
  var="PX_${key}_JDK" && jdk=${!var}
  group="$(pxg_role_group "$role")"
  [ -z "$group" ] || start=on-demand
  PXG_TSV="$PXG_TSV$(px_tsv_row "$role-$index" "$role" "$index" "$group" "$start" \
    "$mem" "$heap" "$direct" "$jdk")$PX_NL"
  PXG_SERVICES=$((PXG_SERVICES + 1))
  PXG_MEM_TOTAL=$((PXG_MEM_TOTAL + mem))
  if [ -n "$group" ]; then
    PXG_MEM_YARN=$((PXG_MEM_YARN + mem))
  else
    PXG_MEM_EAGER=$((PXG_MEM_EAGER + mem))
  fi
}

# Because the Distributed Pherf tier image configures JVM memory as a percentage of the container
# limit, the service table row records that percentage share as the heap size and reports zero
# direct memory. A traced pherf agent has a larger limit, and the row still records the heap of the
# untraced limit. The environment of the agent carries the lower percentage that gives that heap.
## @description  Appends a service table row for a Distributed Pherf tier instance (role, index) to
##               PXG_TSV and adds its container memory limit to the tier memory accumulators.
## @return       Exits with 0.
pxg_tier_row() {
  local role=$1 index=$2 var base mem pct=$PXG_PHERF_AGENT_PCT
  var="PX_$(pxg_role "$role" key)_MEM_MIB" && base=${!var}
  mem="$(pxg_mem_of "$role")"
  [ "$role" != pherf-controller ] || pct=$PXG_PHERF_CONTROLLER_PCT
  PXG_TSV="$PXG_TSV$(px_tsv_row "$role-$index" "$role" "$index" pherf on-demand "$mem" \
    "$((base * pct / 100))" 0 17)$PX_NL"
  PXG_SERVICES=$((PXG_SERVICES + 1))
  PXG_MEM_TOTAL=$((PXG_MEM_TOTAL + mem))
  PXG_MEM_PHERF=$((PXG_MEM_PHERF + mem))
}

# The percentage has two decimal places on a traced agent, because the traced limit is not a round
# multiple of the untraced limit. The heap of the untraced limit stays the same to within one MiB.
## @description  Gives the MaxRAMPercentage of a pherf agent, which keeps the untraced heap.
## @return       Writes the percentage to stdout and exits 0.
pxg_tier_agent_pct() {
  local heap hundredths
  if [ "$PXG_TRACE_TIER" != 1 ]; then
    printf '%s\n' "$PXG_PHERF_AGENT_PCT"
    return 0
  fi
  heap=$((PX_PHERF_AGENT_MEM_MIB * PXG_PHERF_AGENT_PCT / 100))
  hundredths=$((heap * 10000 / $(pxg_mem_of pherf-agent)))
  printf '%d.%02d\n' "$((hundredths / 100))" "$((hundredths % 100))"
}

# The agent flags are static, so a restart needs no new value. The flags leave out the sampler
# ratio, the run id and the instance id. The wrapper of the image writes those three into the
# configuration file, which the agent of each JVM reads when the JVM starts. A system property
# would override the file, so the flags never set them. The export settings match those of the
# server agents.
## @description  Emits the JVM flags of a traced pherf agent on one line.
## @return       Writes the flags to stdout and exits 0.
pxg_tier_trace_opts() {
  local layer=$PXG_PHERF_TRACE_LAYER port
  port="$(pxg_port traceserver ingest 0)"
  set -- "-javaagent:$layer/opentelemetry-javaagent.jar" \
    "-Dotel.javaagent.extensions=$layer/phoenix-tracing-sampler.jar" \
    "-Dotel.javaagent.configuration-file=$PXG_PHERF_TRACE_RUN/current/agent.properties" \
    -Dotel.traces.sampler=phoenix -Dotel.service.name=pherf-agent \
    -Dotel.traces.exporter=otlp -Dotel.metrics.exporter=none -Dotel.logs.exporter=none \
    -Dotel.exporter.otlp.protocol=http/protobuf \
    "-Dotel.exporter.otlp.traces.endpoint=http://traceserver-0:$port/v1/traces" \
    -Dotel.instrumentation.common.default-enabled=false \
    -Dotel.instrumentation.opentelemetry-api.enabled=true \
    -Dotel.instrumentation.executors.enabled=true -Dotel.bsp.max.queue.size=65536 \
    -Dotel.bsp.schedule.delay=1000 -Djava.net.preferIPv4Stack=true
  printf '%s\n' "$*"
}

# Both backend generators assign each tier instance the same PHERF_* environment variables in an
# identical order, except that the Kubernetes generator supplies the ZooKeeper quorum via the
# pherf-target ConfigMap rather than an inline value.
## @description  Emits the environment variables for a tier role (role, controller host name) as
##               NAME=VALUE lines.
## @return       Writes the environment lines to stdout and exits with 0.
pxg_tier_env() {
  if [ "$1" = pherf-controller ]; then
    printf 'PHERF_JAVA_OPTS=-XX:MaxRAMPercentage=%s\n' "$PXG_PHERF_CONTROLLER_PCT"
    printf 'PHERF_REST_PORT=%s\n' "$(pxg_port pherf-controller rest 0)"
    return 0
  fi
  printf 'PHERF_CONTROLLER=http://%s:%s\n' "$2" "$PXG_PHERF_AGENT_PORT"
  if [ "$PXG_TRACE_TIER" = 1 ]; then
    printf 'PHERF_JAVA_OPTS=-XX:MaxRAMPercentage=%s %s\n' "$(pxg_tier_agent_pct)" \
      "$(pxg_tier_trace_opts)"
  else
    printf 'PHERF_JAVA_OPTS=-XX:MaxRAMPercentage=%s\n' "$PXG_PHERF_AGENT_PCT"
  fi
  printf 'PHERF_ZOOKEEPER=%s\n' "$PXG_QUORUM"
  # The trace lines come last. The classpath puts the memory file system first, so its
  # hbase-site.xml, which holds the statement text switch, comes before any other.
  if [ "$PXG_TRACE_TIER" = 1 ]; then
    printf 'PHERF_CLASSPATH=%s/conf:/opt/pherf/lib/*\n' "$PXG_PHERF_TRACE_RUN"
    printf 'PX_TRACE_STATEMENT_TEXT=%s\n' "$PX_TRACE_STATEMENT_TEXT"
  fi
}

## @description  Determines whether the given role supports scaling across multiple instances.
## @return       Exits 0 if the role is scalable, or 1 otherwise.
pxg_is_scaled() {
  case " $PXG_SCALED " in
  *" ${1:-} "*) return 0 ;;
  esac
  return 1
}

## @description  Translates a --scale ROLE=COUNT argument into the corresponding count variable
##               assignment for that role.
## @return       Writes PX_<KEY>_COUNT=COUNT to stdout and exits 0; exits 2 for an unscaled role.
pxg_scale_set() {
  local role=${1%%=*}
  if [ "$role" = "$1" ] || ! pxg_is_scaled "$role"; then
    px_die "$PX_EXIT_USAGE" "--scale needs ROLE=COUNT with a scaled role of: $PXG_SCALED," \
      "got '$1'"
  fi
  printf 'PX_%s_COUNT=%s\n' "$(pxg_role "$role" key)" "${1#*=}"
}

# Role groups (the YARN tier and the Distributed Pherf tier) can be started and stopped on demand
# while the rest of the cluster remains running.
## @description  Identifies the on-demand role group to which a role belongs, if any.
## @return       Writes the group name to stdout (or nothing if ungrouped) and exits 0.
pxg_role_group() {
  case "${1:-}" in
  resourcemanager | nodemanager | jobhistory) printf 'yarn\n' ;;
  pherf-controller | pherf-agent) printf 'pherf\n' ;;
  esac
}

## @description  Computes the port number for a specific role instance (role, family, index) from
##               the master role table.
## @return       Writes the port to stdout and exits 0, or exits 1 if the role lacks that family.
pxg_port() {
  local family
  for family in $(pxg_role "$1" ports); do
    [ "${family%%:*}" = "$2" ] || continue
    family=${family#*:}
    printf '%s\n' "$((${family%%:*} + ${family#*:} * $3))"
    return 0
  done
  return 1
}

# The one-shot setup role mounts the NameNode data volume so that it can format the HDFS metadata.
## @description  Returns the persistent volume name mounted at the data directory for a given role
##               instance (role, index).
## @return       Writes the volume name to stdout (or nothing if stateless) and exits 0.
pxg_volume_of() {
  case "${1:-}" in
  zookeeper | namenode | secondarynamenode | datanode) printf '%s\n' "$1-$2-data" ;;
  setup) printf '%s\n' namenode-0-data ;;
  esac
}

## @description  Aborts the render if any required configuration variable is unset or empty,
##               reporting all missing variable names in a single diagnostic message.
## @return       Exits 0 when every variable has a value, or exits 2 if any variable is missing.
pxg_require() {
  local name missing=""
  for name in "$@"; do
    if [ -z "${!name:-}" ]; then
      missing="$missing $name"
    fi
  done
  if [ -n "$missing" ]; then
    px_die "$PX_EXIT_USAGE" "the deployment cannot render, these names are unset:$missing." \
      "Set them in the run class, in env/local.env or with --set"
  fi
}

## @description  Validates that the named variable holds a positive integer value in MiB, aborting
##               the render otherwise.
## @return       Exits 0 when valid, or exits 2 on an invalid value.
pxg_check_mib() {
  local name=$1
  if ! [[ ${!name:-} =~ $PXG_MIB_RE ]]; then
    px_die "$PX_EXIT_USAGE" "$name='${!name:-}' must be a whole number above zero"
  fi
}

## @description  Validates that the named boolean switch variable is set to either 0 or 1, aborting
##               the render otherwise.
## @return       Exits 0 when valid, or exits 2 on any other value.
pxg_check_switch() {
  local name=$1
  case "${!name:-}" in
  0 | 1) ;;
  *) px_die "$PX_EXIT_USAGE" "$name='${!name:-}' must be 0 or 1" ;;
  esac
}

# If a staging record exists for the image, each key:variable pair passed by the caller must match
# the value recorded when the image was staged.
## @description  Populates PXG_ZOOKEEPER and PXG_HBASE_HADOOP from the staging record of an image
##               (tag variable name, record key:variable...).
## @return       Exits 0 (even when no record exists), or exits 2 on a mismatched version set.
pxg_staged() {
  local var=$1 tag=${!1} root record text key name value
  shift
  PXG_ZOOKEEPER=unstaged
  PXG_HBASE_HADOOP=unstaged
  root="$(px_out_root 2>/dev/null)" || return 0
  record="$root/images/$(px_image_stage_name "$tag").staged.tsv"
  [ -f "$record" ] || return 0
  text="$(cat "$record")"
  for key in "$@"; do
    name=${key#*:}
    value="$(px_tsv_get "${key%%:*}" "$text")" || value=""
    if [ "$value" != "${!name}" ]; then
      px_die "$PX_EXIT_USAGE" "the image $tag was staged with ${key%%:*} '$value'," \
        "and $name is '${!name}': stage the image again, or select another $var"
    fi
  done
  PXG_ZOOKEEPER="$(px_tsv_get zookeeper_version "$text")" || PXG_ZOOKEEPER=""
  PXG_HBASE_HADOOP="$(px_tsv_get hbase_hadoop_version "$text")" || PXG_HBASE_HADOOP=""
  for name in PXG_ZOOKEEPER PXG_HBASE_HADOOP; do
    if ! [[ ${!name} =~ $PXG_VERSION_RE ]]; then
      px_die "$PX_EXIT_USAGE" "the staging record $record holds no release for $name"
    fi
  done
}

# A scale of a recorded cluster keeps the trace decision of its bring-up. Only the cluster record
# tells a scale from a fresh render with --scale, because px-cluster passes its own settings to the
# generator in the environment.
## @description  Reads the trace decision of the bring-up from the cluster record for --scale.
## @return       Writes skip for a skipped PX_TRACE=1, traced for a traced cluster, or nothing for
##               a fresh decision. Exits 0.
pxg_trace_kept() {
  local line
  local -a values=()
  [ -n "${PXG_SCALES[*]:-}" ] && [ "$PXG_NO_RECORD" = 0 ] || return 0
  [ -n "${PX_CONFIG_RECORD:-}" ] && [ -f "$PX_CONFIG_RECORD" ] || return 0
  while IFS= read -r line; do
    values+=("$line")
  done <<EOF
$(px_config_peek "$PX_CONFIG_RECORD" PX_TRACE PX_TRACE_SKIP)
EOF
  [ "${values[0]:-}" = 1 ] || return 0
  if [ -n "${values[1]:-}" ]; then
    printf 'skip\n'
  else
    printf 'traced\n'
  fi
}

# A traced render needs the version of the staged trace agent. An absent record proves nothing
# about the image, so the render is then untraced. A record without an agent version, or with the
# version none, also gives an untraced render. A cluster with the tier needs the same agent version
# in the pherf image, and a pherf image without it also gives an untraced render. An untraced
# decision renders the PX_TRACE=0 cluster. A scale of a skipped cluster stays untraced and does not
# read the staging record again. A traced cluster cannot scale to an untraced render, because its
# running roles have the agent.
## @description  Decides whether a PX_TRACE=1 render is traced, from the trace_agent row of the
##               staging record of PX_IMAGE_TAG, and sets PXG_TRACE and PXG_TRACE_AGENT.
## @return       Exits 0, or exits 2 for an agent version outside the grammar or a lost trace agent.
pxg_staged_trace() {
  local kept record value where
  PXG_TRACE=0 PXG_TRACE_AGENT="" PXG_TRACE_TIER=0
  kept="$(pxg_trace_kept)"
  [ "$kept" != skip ] || return 0
  record="$(px_image_stage_record "$PX_IMAGE_TAG" 2>/dev/null)" || record=""
  value="$(px_image_stage_value "$PX_IMAGE_TAG" trace_agent)"
  case "$value" in
  '' | none)
    if [ "$kept" = traced ]; then
      where="the image $PX_IMAGE_TAG has no staging record"
      [ -z "$record" ] || [ ! -f "$record" ] ||
        where="the staging record $record holds no trace agent"
      px_die "$PX_EXIT_USAGE" "cluster ${PX_CLUSTER_ID:-default} is traced, and $where: stage" \
        "$PX_IMAGE_TAG again with PX_TRACE=1, or bring the cluster up again"
    fi
    return 0
    ;;
  esac
  if ! [[ $value =~ $PXG_VERSION_RE ]]; then
    px_die "$PX_EXIT_USAGE" "the staging record $record holds the trace agent '$value'," \
      "which is not a version: stage the image again"
  fi
  if [ "$PX_PHERF" = 1 ] && ! px_trace_pherf_ok "$value"; then
    [ "$kept" != traced ] || px_die "$PX_EXIT_USAGE" "cluster ${PX_CLUSTER_ID:-default} is" \
      "traced, and the pherf image ${PX_PHERF_IMAGE_TAG:-} holds no trace agent $value: stage" \
      "it again with PX_TRACE=1, or bring the cluster up again"
    return 0
  fi
  PXG_TRACE=1 PXG_TRACE_AGENT=$value
  [ "$PX_PHERF" != 1 ] || PXG_TRACE_TIER=1
}

## @description  Validates that a scaled role's instance count lies between 1 and 9 inclusive and
##               normalizes the variable in place by stripping any leading zeros.
## @return       Exits 0 when valid, or exits 2 if the count lies outside the 1 to 9 range.
pxg_check_count() {
  local name count
  name="PX_$(pxg_role "$1" key)_COUNT"
  count=${!name:-}
  [[ $count =~ ^0*[1-9]$ ]] ||
    px_die "$PX_EXIT_USAGE" "$name='$count' is outside the range 1 to 9 for $1. Nine" \
      "instances is the ceiling of every scaled role on both backends, because the debug" \
      "ports of a role fill one decade"
  printf -v "$name" '%s' "$((10#$count))"
}

# Every rendered role requires positive integer MiB values for container memory limit, JVM heap,
# and direct memory, a supported JDK version, valid JVM options, and a total of heap plus direct
# memory (plus YARN container memory for a NodeManager) below the container memory limit.
## @description  Validates the memory sizing, JDK selection, and JVM options for a role, aborting
##               the render on any violation.
## @return       Exits 0 when valid, or exits 2 on any invalid sizing or configuration value.
pxg_check_role() {
  local role=$1 key mem heap direct jdk need detail name
  key="$(pxg_role "$role" key)"
  mem="PX_${key}_MEM_MIB" heap="PX_${key}_HEAP_MIB" direct="PX_${key}_DIRECT_MIB"
  jdk="PX_${key}_JDK"
  for name in "$mem" "$heap" "$direct"; do
    pxg_check_mib "$name"
  done
  case " $PX_JDKS " in
  *" ${!jdk} "*) ;;
  *) px_die "$PX_EXIT_USAGE" "$jdk='${!jdk}': role $role runs on JDK 11, 17 or 21" ;;
  esac
  need=$((${!heap} + ${!direct}))
  detail="heap ${!heap} + direct ${!direct}"
  if [ "$role" = nodemanager ]; then
    need=$((need + PX_NM_RESOURCE_MIB))
    detail="$detail + YARN memory $PX_NM_RESOURCE_MIB"
  fi
  [ "$need" -lt "${!mem}" ] || px_die "$PX_EXIT_USAGE" "role $role: $detail = $need MiB" \
    "must stay below the container limit $mem=${!mem} MiB"
  name="PX_${key}_JVM_OPTS"
  pxg_check_jvm_opts "$name" "${!name:-}"
}

## @description  Aborts the render if a JVM option string (name, value) contains characters outside
##               the value grammar or memory size flags reserved for the sizing variables.
## @return       Exits 0 when valid, or exits 2 on a rejected option string.
pxg_check_jvm_opts() {
  local name=$1 value=${2:-} word
  if [[ $value == *[\$\"\'\\#]* ]] || [[ $value == *$'\t'* ]]; then
    px_die "$PX_EXIT_USAGE" "$name holds a dollar sign, a quote, a backslash, a hash or a" \
      "tab, which the value grammar refuses: $value"
  fi
  for word in $value; do
    case "$word" in
    -Xms* | -Xmx* | -Xmn* | -XX:MaxDirectMemorySize* | -XX:MaxRAM* | -XX:MaxHeapSize* | \
      -XX:InitialHeapSize* | -XX:MinHeapSize* | -XX:InitialRAM* | -XX:MinRAM*)
      px_die "$PX_EXIT_USAGE" "$name sets the size option $word. Only the sizing names" \
        "PX_<KEY>_HEAP_MIB, PX_<KEY>_DIRECT_MIB and PX_<KEY>_MEM_MIB set a size"
      ;;
    esac
  done
}

## @description  Assembles the effective JVM options for a role key by combining PX_<KEY>_JVM_OPTS
##               with any options contributed for that key by the plug-in jvm-opts hook.
## @return       Writes the combined options (or an empty line if none) to stdout and exits 0.
pxg_jvm_opts_of() {
  local key=$1 var="PX_${1}_JVM_OPTS" opts row_key row
  opts=${!var:-}
  while IFS="$PX_TAB" read -r row_key row; do
    [ "$row_key" = "$key" ] || continue
    opts="${opts:+$opts }$row"
  done <<EOF
$PXG_HOOK_OPTS
EOF
  printf '%s\n' "$opts"
}

# Runs the image-check hook, collects per-role JVM options from the jvm-opts hook, and copies any
# conf-overlay templates emitted by the conf-overlay hook into conf-overlay/.
## @description  Executes the render hooks of all enabled plug-ins (staging directory, target).
## @return       Exits 0, or 2 on a failed hook, rejected line, or name collision, or 1 on copy
##               failure.
pxg_plugins() {
  local staging=$1 target=$2 rows out line id key opts dir file name keys
  PXG_HOOK_OPTS="" PXG_OVERLAY_HOST=""
  [ -n "${PX_PLUGINS:-}" ] || return 0
  rows="$(pl_enabled || exit "$?")" || px_die "$PX_EXIT_USAGE" "the plug-ins do not load"
  # If any enabled plug-in is incompatible with the configured image, abort the render immediately
  # so that the backend never provisions a deployment that the plug-in rejects.
  pl_hook_run image-check "$staging" "$PX_IMAGE_TAG" >/dev/null ||
    px_die "$PX_EXIT_USAGE" "the image-check hook of a plug-in refused the image" \
      "$PX_IMAGE_TAG, so the render stops"
  out="$(pl_hook_run jvm-opts "$staging" || exit "$?")" ||
    px_die "$PX_EXIT_USAGE" "the jvm-opts hook of a plug-in failed, so the render stops"
  keys=" $(printf '%s\n' "$PXG_TABLE" | awk '{ printf "%s ", $2 }') "
  while IFS= read -r line; do
    [ -n "$line" ] || continue
    id=${line%%"$PX_TAB"*}
    line=${line#*"$PX_TAB"}
    key=${line%% *}
    opts=${line#"$key"}
    px_trim_var opts
    case "$key" in
    PHERF_*)
      px_die "$PX_EXIT_USAGE" "the jvm-opts hook of plug-in $id names $key, a key of the" \
        "Distributed Pherf tier, which takes no JVM option of a plug-in: $line"
      ;;
    esac
    case "$keys" in
    *" $key "*) ;;
    *) px_die "$PX_EXIT_USAGE" "the jvm-opts hook of plug-in $id names no role key: $line" ;;
    esac
    pxg_check_jvm_opts "the jvm-opts hook of plug-in $id for $key" "$opts"
    [ -z "$opts" ] || PXG_HOOK_OPTS="$PXG_HOOK_OPTS$key$PX_TAB$opts$PX_NL"
  done <<EOF
$out
EOF
  pl_hook_run conf-overlay "$staging" >/dev/null ||
    px_die "$PX_EXIT_USAGE" "the conf-overlay hook of a plug-in failed, so the render stops"
  while IFS="$PX_TAB" read -r id dir; do
    [ -n "$id" ] || continue
    for file in "$staging/plugins/$id/conf-overlay"/*.tmpl; do
      [ -f "$file" ] || continue
      name=${file##*/}
      if [ -e "$staging/conf-overlay/$name" ]; then
        px_die "$PX_EXIT_USAGE" "two plug-ins write the overlay template $name; plug-in $id" \
          "in $dir is the second"
      fi
      { mkdir -p "$staging/conf-overlay" && cp "$file" "$staging/conf-overlay/$name"; } ||
        px_die "$PX_EXIT_FAIL" "cannot copy the overlay template $file"
      PXG_OVERLAY_HOST="$target/conf-overlay"
    done
  done <<EOF
$rows
EOF
  if [ -n "$PXG_OVERLAY_HOST" ] && ! [[ $PXG_OVERLAY_HOST =~ $PXG_PATH_RE ]]; then
    px_die "$PX_EXIT_USAGE" "the deployment directory '$target' must hold letters, digits," \
      "spaces and . _ / + @ - only, because every instance mounts its conf-overlay/"
  fi
}

## @description  Converts a named decimal fraction with up to two decimal places into an integer
##               number of hundredths.
## @return       Writes the hundredths value to stdout and exits 0, or exits 2 if not 0.d or 0.dd.
pxg_hundredths() {
  local name=$1 digits
  if ! [[ ${!name:-} =~ $PXG_FRACTION_RE ]]; then
    px_die "$PX_EXIT_USAGE" "$name='${!name:-}' must be a fraction 0.d or 0.dd"
  fi
  digits=${!name#0.}
  if [ "${#digits}" = 1 ]; then
    digits="${digits}0"
  fi
  printf '%s\n' "$((10#$digits))"
}

# The harness has no default host sizing, so each render needs one host file from the operator.
# The check covers the roles that the render needs. A trace request also needs the sizing of the
# trace server, even when the render is untraced. A partial sizing fails in the same way and names
# the values that it does not set.
## @description  Stops the render unless a stage sets the host sizing of every rendered role.
## @return       Exits 0 when the sizing is complete, or exits 2 when it is absent or partial.
pxg_check_host_sizing() {
  local key name keys="" names="" missing="" set=0 dir hint
  if [ "${PX_PHERF_TARGET:-harness}" = harness ]; then
    keys="ZK NN DN MASTER RS CLIENT TOOLING SETUP"
    [ "${PX_SNN:-0}" != 1 ] || keys="$keys SNN"
    [ "${PX_TRACE:-0}" != 1 ] || keys="$keys TRACESERVER"
    if [ "${PX_YARN:-0}" = 1 ]; then
      keys="$keys RM NM JHS"
      names="PX_NM_RESOURCE_MIB PX_YARN_MAX_ALLOC_MIB PX_MR_TASK_MIB"
    fi
  fi
  [ "${PX_PHERF:-0}" != 1 ] || names="$names PX_PHERF_CONTROLLER_MEM_MIB PX_PHERF_AGENT_MEM_MIB"
  for key in $keys; do
    names="$names PX_${key}_MEM_MIB PX_${key}_HEAP_MIB PX_${key}_DIRECT_MIB"
  done
  for name in $PX_SIZING_HOST_NAMES; do
    [ -z "${!name:-}" ] || set=1
  done
  for name in $names; do
    [ -n "${!name:-}" ] || missing="$missing $name"
  done
  [ -n "$missing" ] || return 0
  # Name the host files as the operator types them from the root of the working tree.
  dir="$PX_HOME/$PX_DEPLOY_SUBDIR/env"
  case "$dir" in
  "${PX_TREE_ROOT:-/nonexistent}"/*) dir=${dir#"$PX_TREE_ROOT"/} ;;
  esac
  hint="pass --config $dir/host-24g.env or --config $dir/host-48g.env"
  if [ "$set" = 0 ]; then
    px_die "$PX_EXIT_USAGE" "no host sizing: $hint"
  fi
  px_die "$PX_EXIT_USAGE" "no complete host sizing, these values are unset:$missing: $hint"
}

## @description  Validates all configuration parameters consumed by the render and populates the
##               derived PXG_* state variables used by the emitters.
## @return       Exits 0, or 2 on any invalid value, or 1 if the state directory fails to resolve.
pxg_configure() {
  local name
  case "${PX_RUN_CLASS:-}" in
  validation | measurement) ;;
  '')
    px_die "$PX_EXIT_USAGE" "name the run class: --class validation|measurement," \
      "or PX_RUN_CLASS in the environment or in env/local.env"
    ;;
  *)
    px_die "$PX_EXIT_USAGE" "unknown run class '$PX_RUN_CLASS'." \
      "The run classes are validation and measurement"
    ;;
  esac
  if [ -z "${PX_CLUSTER_ID:-}" ]; then
    px_config_set PX_CLUSTER_ID default derived
  fi
  if ! [[ $PX_CLUSTER_ID =~ $SB_CLUSTER_RE ]]; then
    px_die "$PX_EXIT_USAGE" "invalid cluster name '$PX_CLUSTER_ID': lower case" \
      "letters, digits, underscore and hyphen, starting with a letter or a digit"
  fi
  pxg_check_host_sizing
  pxg_require PX_PHERF PX_PHERF_TARGET PX_TRACE PX_JVM_DEBUG PX_PHOENIX_HBASE_PROFILE \
    PX_DIST_HBASE_VERSION PX_LABEL_PREFIX
  pxg_check_switch PX_PHERF
  pxg_check_switch PX_TRACE
  pxg_check_switch PX_JVM_DEBUG
  PXG_RENDERED="" PXG_TRACE=0 PXG_TRACE_AGENT="" PXG_TRACE_TIER=0
  PXG_TRACE_STORE=cluster PXG_TRACE_URL="" PXG_TRACE_STORE_CONF="" PXG_TRACE_SITE=0
  if [ "${PX_TRACE:-}" = 1 ]; then
    pxg_configure_trace
  else
    for name in PX_TRACE_STORE_URL PX_TRACE_STORE_CONF; do
      [ -z "${!name:-}" ] || px_die "$PX_EXIT_USAGE" "$(px_setting_label "$name") has no" \
        "effect with PX_TRACE=0: set PX_TRACE=1, or drop it"
    done
  fi
  case "$PX_PHERF_TARGET" in
  harness) pxg_configure_harness ;;
  external)
    [ "$PX_PHERF" = 1 ] || px_die "$PX_EXIT_USAGE" "PX_PHERF_TARGET=external renders the" \
      "Distributed Pherf tier alone, so it needs PX_PHERF=1"
    ;;
  *) px_die "$PX_EXIT_USAGE" "PX_PHERF_TARGET='$PX_PHERF_TARGET' must be harness or external" ;;
  esac
  for name in PX_PHOENIX_HBASE_PROFILE PX_DIST_HBASE_VERSION; do
    if ! [[ ${!name} =~ $PXG_VERSION_RE ]]; then
      px_die "$PX_EXIT_USAGE" "$name='${!name}' must be a version: letters, digits, . _ -"
    fi
  done
  if ! [[ $PX_LABEL_PREFIX =~ $PXG_LABEL_RE ]]; then
    px_die "$PX_EXIT_USAGE" "PX_LABEL_PREFIX='$PX_LABEL_PREFIX' must hold lower case" \
      "letters, digits, dots and hyphens"
  fi
  if [ "$PX_PHERF" = 1 ]; then
    pxg_configure_tier
  fi
}

# The trace switches take effect only on a trace request, so a PX_TRACE=0 render reads none of them.
# The servers of an external cluster do not export to the trace server of the harness, so a trace
# request refuses the external target. The store checks come before the trace decision, so a bad
# store setting fails also on a tree without the trace server. The generator cannot tell the origin
# of the store URL, so it admits either separator and converts each escaped colon that remains.
## @description  Validates the cluster switches of a PX_TRACE=1 request and sets the store state.
## @return       Exits 0 when valid, or exits 2 on an unset or invalid value.
pxg_configure_trace() {
  pxg_require PX_TRACE_UI PX_TRACE_STATEMENT_TEXT PX_TRACE_AGENT_MIB
  pxg_check_switch PX_TRACE_UI
  pxg_check_switch PX_TRACE_STATEMENT_TEXT
  pxg_check_mib PX_TRACE_AGENT_MIB
  if [ "$PX_PHERF_TARGET" = external ]; then
    px_die "$PX_EXIT_USAGE" "PX_TRACE=1 needs the harness target: the servers of an external" \
      "cluster do not send spans to the trace server. Set PX_TRACE=0 for PX_PHERF_TARGET=external"
  fi
  if [ -n "${PX_TRACE_STORE_URL:-}" ]; then
    PXG_TRACE_URL="$(px_trace_store_url "$PX_TRACE_STORE_URL" any)" || exit $?
    PXG_TRACE_STORE=external
  fi
  pxg_trace_store_dir
  PXG_TRACE_SITE="$(pxg_trace_store_site)"
}

# A Kubernetes Secret holds at most 1 MiB. The store directory obeys that limit on every backend.
PXG_TRACE_STORE_MAX_BYTES=1048576
# The store directory appears read only at this path of the trace server container on every
# backend. The site files of the operator name their key files under it.
# shellcheck disable=SC2034 # The generator of each backend reads the mount path.
PXG_TRACE_STORE_MOUNT=/var/lib/px/trace-store

# The store directory holds the site files of a secured store, and only the trace server mounts it.
# The checks keep the store material outside the working tree, and they keep the directory valid as
# one Kubernetes Secret. A link or a subdirectory does not resolve inside the container. No message
# holds the path or a value of a file.
## @description  Checks the store directory of PX_TRACE_STORE_CONF and sets PXG_TRACE_STORE_CONF to
##               its resolved path, or leaves it empty when the switch is unset.
## @return       Exits 0, or exits 2 at the first failed check.
pxg_trace_store_dir() {
  local label dir entry name size total=0 hits hit
  label="$(px_setting_label PX_TRACE_STORE_CONF)"
  [ -n "${PX_TRACE_STORE_CONF:-}" ] || return 0
  [ -n "${PX_TRACE_STORE_URL:-}" ] ||
    px_die "$PX_EXIT_USAGE" "$label needs PX_TRACE_STORE_URL, the URL of the external store"
  [[ $PX_TRACE_STORE_CONF =~ $PXG_PATH_RE ]] || px_die "$PX_EXIT_USAGE" "$label must be an" \
    "absolute path of letters, digits, spaces and . _ / + @ - only"
  [ -d "$PX_TRACE_STORE_CONF" ] || px_die "$PX_EXIT_USAGE" "$label names no directory"
  dir="$(px_realpath "$PX_TRACE_STORE_CONF")" ||
    px_die "$PX_EXIT_USAGE" "$label names a directory that does not resolve"
  [[ $dir =~ $PXG_PATH_RE ]] || px_die "$PX_EXIT_USAGE" "$label resolves to a path with a" \
    "character outside letters, digits, spaces and . _ / + @ -"
  if [ -n "$PX_TREE_ROOT" ] && px_path_within "$dir" "$PX_TREE_ROOT"; then
    px_die "$PX_EXIT_USAGE" "$label names a directory inside the working tree: store material" \
      "stays outside the repository"
  fi
  [ -e "$dir/hbase-site.xml" ] || [ -L "$dir/hbase-site.xml" ] ||
    px_die "$PX_EXIT_USAGE" "$label holds no hbase-site.xml"
  for entry in "$dir"/* "$dir"/.[!.]* "$dir"/..?*; do
    [ -e "$entry" ] || [ -L "$entry" ] || continue
    name=${entry##*/}
    [[ $name =~ ^[A-Za-z0-9._-]+$ ]] || px_die "$PX_EXIT_USAGE" "$label holds a file name with" \
      "a character outside letters, digits and . _ -, which a Secret key cannot hold"
    if [ -L "$entry" ] || [ ! -f "$entry" ] || [ ! -r "$entry" ]; then
      px_die "$PX_EXIT_USAGE" "$label holds $name, which is not a readable regular file: a link" \
        "or a subdirectory does not resolve inside the container"
    fi
    size="$(wc -c <"$entry")" || px_die "$PX_EXIT_USAGE" "$label holds $name, which is unreadable"
    total=$((total + size))
  done
  [ "$total" -le "$PXG_TRACE_STORE_MAX_BYTES" ] || px_die "$PX_EXIT_USAGE" "$label holds more" \
    "than 1 MiB, which one Kubernetes Secret cannot hold"
  for name in hbase-site.xml core-site.xml; do
    [ -f "$dir/$name" ] || continue
    hits="$(pxg_trace_store_refused "$dir/$name")" ||
      px_die "$PX_EXIT_USAGE" "$label: the name check of $name fails"
    [ -n "$hits" ] || continue
    while IFS= read -r hit; do
      px_error "$label: $name names $hit, which the harness owns or a store file must not set"
    done <<EOF
$hits
EOF
    px_die "$PX_EXIT_USAGE" "$label: $name names keys that a store file must not set"
  done
  PXG_TRACE_STORE_CONF=$dir
}

# The image library holds the one list of the keys that the harness owns. The entry point runs the
# same check on the store mount. A subshell keeps the image functions out of the generator.
## @description  Lists the property names of a store site file (path) that the name check refuses.
## @return       Writes one name per line to stdout and exits 0, or exits 1 when the image library
##               does not load.
pxg_trace_store_refused() {
  (
    # shellcheck source=SCRIPTDIR/../docker/image/lib/image.sh
    . "$PX_HOME/docker/image/lib/image.sh" && img_trace_store_refused "$1"
  )
}

# The site flag is 1 when operator site files configure the store connection. On Compose and on
# k3d a store directory gives them.
## @description  Tells whether operator site files configure the store connection of the render.
## @return       Writes 1 or 0 to stdout and exits 0.
pxg_trace_store_site() {
  if [ -n "$PXG_TRACE_STORE_CONF" ]; then
    printf '1\n'
  else
    printf '0\n'
  fi
}

# Only the trace server reads the store URL, so no other role gets it. Both generators write these
# lines into the environment of the role.
## @description  Emits the store environment of a role (role) as NAME=VALUE lines.
## @return       Writes the lines to stdout and exits 0.
pxg_trace_env() {
  [ "$1" = traceserver ] && [ "$PXG_TRACE_STORE" = external ] || return 0
  printf 'PX_TRACE_STORE_URL=%s\n' "$PXG_TRACE_URL"
}

## @description  Validates the Distributed Pherf tier configuration, resolves PXG_QUORUM, and
##               appends both tier roles to PXG_RENDERED.
## @return       Exits with 0 when valid, or 2 if any configuration value is rejected.
pxg_configure_tier() {
  local name ver_zk=$PXG_ZOOKEEPER ver_hadoop=$PXG_HBASE_HADOOP
  pxg_require PX_PHERF_AGENT_COUNT PX_PHERF_CONTROLLER_MEM_MIB PX_PHERF_AGENT_MEM_MIB \
    PX_PHERF_IMAGE_TAG
  pxg_check_count pherf-agent
  if [ "$PX_RUN_CLASS" = validation ] &&
    [ "$PX_PHERF_AGENT_COUNT" -gt "$PXG_PHERF_VALIDATION_AGENTS" ]; then
    px_die "$PX_EXIT_USAGE" "PX_PHERF_AGENT_COUNT=$PX_PHERF_AGENT_COUNT: the validation class" \
      "runs 1 to $PXG_PHERF_VALIDATION_AGENTS agents"
  fi
  for name in PX_PHERF_CONTROLLER_MEM_MIB PX_PHERF_AGENT_MEM_MIB; do
    pxg_check_mib "$name"
  done
  if ! sb_image_tag_local "$PX_PHERF_IMAGE_TAG"; then
    px_die "$PX_EXIT_USAGE" "PX_PHERF_IMAGE_TAG='$PX_PHERF_IMAGE_TAG' must be a local image" \
      "reference repository:tag, with no registry host and no digest"
  fi
  # Targeting an external cluster requires an explicit operator-supplied ZooKeeper quorum, whereas
  # targeting the harness cluster derives the quorum directly from the deployment's own ZooKeeper
  # service and client port.
  if [ "$PX_PHERF_TARGET" = external ]; then
    [ -n "${PX_PHERF_ZOOKEEPER:-}" ] || px_die "$PX_EXIT_USAGE" "the external target needs" \
      "PX_PHERF_ZOOKEEPER, the ZooKeeper quorum of the target cluster: host:port,..."
    [[ $PX_PHERF_ZOOKEEPER =~ $PXG_QUORUM_RE ]] || px_die "$PX_EXIT_USAGE" \
      "PX_PHERF_ZOOKEEPER='$PX_PHERF_ZOOKEEPER' must hold letters, digits and . _ : , / - only"
    PXG_QUORUM=$PX_PHERF_ZOOKEEPER
  else
    [ -z "${PX_PHERF_ZOOKEEPER:-}" ] || px_die "$PX_EXIT_USAGE" "PX_PHERF_ZOOKEEPER is for" \
      "PX_PHERF_TARGET=external. The harness target reads the ZooKeeper of the deployment"
    PXG_QUORUM="zookeeper-0:$(pxg_port zookeeper client 0)"
  fi
  # For an external deployment, the ZooKeeper version is drawn from the staging record of the Pherf
  # image, whereas a harness deployment retains the version recorded in the staging record of the
  # harness image.
  pxg_staged PX_PHERF_IMAGE_TAG hbase_profile:PX_PHOENIX_HBASE_PROFILE \
    hbase_version:PX_DIST_HBASE_VERSION
  if [ "$PX_PHERF_TARGET" = harness ]; then
    PXG_ZOOKEEPER=$ver_zk
    PXG_HBASE_HADOOP=$ver_hadoop
  fi
  PXG_RENDERED="$PXG_RENDERED pherf-controller pherf-agent"
}

## @description  Validates configuration parameters for the harness cluster roles and appends each
##               enabled role to PXG_RENDERED.
## @return       Exits 0, or 2 on any invalid value, or 1 if the state directory fails to resolve.
pxg_configure_harness() {
  local role key cache store name
  local required=()
  pxg_require PX_YARN PX_SNN PX_DN_COUNT PX_NM_COUNT PX_RS_COUNT \
    PX_HDFS_REPLICATION PX_HBASE_BLOCKCACHE_SIZE PX_HBASE_MEMSTORE_SIZE \
    PX_IMAGE_TAG PX_DIST_HADOOP_VERSION
  pxg_check_switch PX_YARN
  pxg_check_switch PX_SNN
  for role in $PXG_SCALED; do
    [ "$role" = pherf-agent ] || pxg_check_count "$role"
  done
  if [ "$PX_TRACE" = 1 ]; then
    pxg_staged_trace
  fi

  # Each role is included in the render unless its feature switch is disabled. Enabling the YARN
  # switch includes the YARN tier in the rendered deployment artifacts but does not start it at
  # provisioning time. The trace server renders only when the trace decision is traced.
  for role in $PXG_ROLES; do
    case "$role" in
    secondarynamenode) [ "$PX_SNN" = 1 ] || continue ;;
    traceserver) [ "$PXG_TRACE" = 1 ] || continue ;;
    resourcemanager | nodemanager | jobhistory) [ "$PX_YARN" = 1 ] || continue ;;
    pherf-*) continue ;;
    esac
    PXG_RENDERED="$PXG_RENDERED $role"
    key="$(pxg_role "$role" key)"
    required+=("PX_${key}_MEM_MIB" "PX_${key}_HEAP_MIB" "PX_${key}_DIRECT_MIB")
    required+=("PX_${key}_JDK")
  done
  if [ "$PX_YARN" = 1 ]; then
    required+=(PX_NM_RESOURCE_MIB PX_NM_VCORES PX_YARN_MIN_ALLOC_MIB PX_YARN_MAX_ALLOC_MIB)
    required+=(PX_MR_AM_MIB PX_MR_TASK_MIB)
  fi
  pxg_require ${required[@]+"${required[@]}"}

  if [ "$PX_YARN" = 1 ]; then
    for name in PX_NM_RESOURCE_MIB PX_NM_VCORES PX_YARN_MIN_ALLOC_MIB \
      PX_YARN_MAX_ALLOC_MIB PX_MR_AM_MIB PX_MR_TASK_MIB; do
      pxg_check_mib "$name"
    done
    if [ "$PX_YARN_MIN_ALLOC_MIB" -gt "$PX_YARN_MAX_ALLOC_MIB" ] ||
      [ "$PX_YARN_MAX_ALLOC_MIB" -gt "$PX_NM_RESOURCE_MIB" ]; then
      px_die "$PX_EXIT_USAGE" "YARN allocations must satisfy PX_YARN_MIN_ALLOC_MIB" \
        "<= PX_YARN_MAX_ALLOC_MIB <= PX_NM_RESOURCE_MIB, got" \
        "$PX_YARN_MIN_ALLOC_MIB, $PX_YARN_MAX_ALLOC_MIB, $PX_NM_RESOURCE_MIB"
    fi
    for name in PX_MR_AM_MIB PX_MR_TASK_MIB; do
      if [ "${!name}" -gt "$PX_YARN_MAX_ALLOC_MIB" ]; then
        px_die "$PX_EXIT_USAGE" "$name=${!name} exceeds the largest YARN" \
          "allocation PX_YARN_MAX_ALLOC_MIB=$PX_YARN_MAX_ALLOC_MIB"
      fi
    done
  fi
  for role in $PXG_RENDERED; do
    pxg_check_role "$role"
  done

  # HBase refuses to start if the block cache and global memstore fractions together exceed 0.8 of
  # the JVM heap, so the generator rejects that configuration during rendering.
  cache="$(pxg_hundredths PX_HBASE_BLOCKCACHE_SIZE)" || exit $?
  store="$(pxg_hundredths PX_HBASE_MEMSTORE_SIZE)" || exit $?
  if [ $((cache + store)) -gt 80 ]; then
    px_die "$PX_EXIT_USAGE" "PX_HBASE_BLOCKCACHE_SIZE + PX_HBASE_MEMSTORE_SIZE =" \
      "$PX_HBASE_BLOCKCACHE_SIZE + $PX_HBASE_MEMSTORE_SIZE exceeds 0.8 of the heap"
  fi

  pxg_check_mib PX_HDFS_REPLICATION
  PXG_REPLICATION=$PX_HDFS_REPLICATION
  if [ "$PXG_REPLICATION" -gt "$PX_DN_COUNT" ]; then
    px_warn "PX_HDFS_REPLICATION=$PX_HDFS_REPLICATION exceeds the $PX_DN_COUNT" \
      "DataNode(s): the deployment uses replication $PX_DN_COUNT"
    PXG_REPLICATION=$PX_DN_COUNT
  fi

  if ! sb_image_tag_local "$PX_IMAGE_TAG"; then
    px_die "$PX_EXIT_USAGE" "PX_IMAGE_TAG='$PX_IMAGE_TAG' must be a local image" \
      "reference repository:tag, with no registry host and no digest"
  fi
  if ! [[ $PX_DIST_HADOOP_VERSION =~ $PXG_VERSION_RE ]]; then
    px_die "$PX_EXIT_USAGE" "PX_DIST_HADOOP_VERSION='$PX_DIST_HADOOP_VERSION' must be a" \
      "version: letters, digits, . _ -"
  fi
  pxg_staged PX_IMAGE_TAG hbase_profile:PX_PHOENIX_HBASE_PROFILE \
    hbase_version:PX_DIST_HBASE_VERSION hadoop_version:PX_DIST_HADOOP_VERSION
}

## @description  Emits the topology record entries for the Distributed Pherf tier, or outputs
##               nothing when PX_PHERF is 0.
## @return       Writes the key-value lines to stdout and exits 0.
pxg_tier_lines() {
  [ "$PX_PHERF" = 1 ] || return 0
  cat <<EOF
PX_PHERF=1
PX_PHERF_TARGET=$PX_PHERF_TARGET
PX_PHERF_AGENT_COUNT=$PX_PHERF_AGENT_COUNT
PX_PHERF_IMAGE_TAG=$PX_PHERF_IMAGE_TAG
PX_GROUP_PHERF=$PXG_PHERF_ROLES
PX_GROUP_PHERF_MEM_MIB=$PXG_MEM_PHERF
EOF
}

# The store kind and the site flag tell the reader where the trace tables live, and the record never
# holds a store address. The statement text mode and the UI mode take effect only on a traced
# render, so the record holds them only there.
## @description  Emits the topology record entries of a traced render, or outputs nothing when the
##               render is untraced.
## @return       Writes the lines of the record to stdout and exits 0.
pxg_trace_lines() {
  [ "$PXG_TRACE" = 1 ] || return 0
  cat <<EOF
PX_TRACE=1
PX_TRACE_STORE=$PXG_TRACE_STORE
PX_TRACE_STORE_SITE=$PXG_TRACE_SITE
PX_TRACE_UI=$PX_TRACE_UI
PX_TRACE_STATEMENT_TEXT=$PX_TRACE_STATEMENT_TEXT
PX_TRACE_AGENT_VERSION=$PXG_TRACE_AGENT
EOF
}

## @description  Generates the topology record for a standalone Distributed Pherf tier deployment,
##               recording the run metadata, the Pherf image version set, and the tier parameters.
## @return       Writes the complete topology.env text to stdout and exits 0.
pxg_topology_external_text() {
  cat <<EOF
$PXG_MARKER
# The topology record of a deployment that holds the Distributed Pherf tier
# alone, for an external cluster. Memory figures are MiB. The version set is
# that of the pherf image: the Phoenix HBase profile, the HBase release and
# the ZooKeeper client that the staging record of the image names. The
# ZooKeeper quorum of the cluster is not recorded here: only the agents read
# it, from PX_PHERF_ZOOKEEPER of the operator.
PX_CLUSTER_ID=$PX_CLUSTER_ID
PX_RUN_CLASS=$PX_RUN_CLASS
PX_SIZING_OVERRIDES=$(px_sizing_overrides)
PX_SIZING_DIGEST=$PXG_SIZING_DIGEST
PX_PHOENIX_HBASE_PROFILE=$PX_PHOENIX_HBASE_PROFILE
PX_DIST_HBASE_VERSION=$PX_DIST_HBASE_VERSION
PX_ZOOKEEPER_VERSION=$PXG_ZOOKEEPER
PX_HBASE_HADOOP_VERSION=$PXG_HBASE_HADOOP
$(pxg_tier_lines)
PX_GROUPS=pherf
PX_TOPOLOGY_SERVICE_COUNT=$PXG_SERVICES
PX_TOPOLOGY_MEM_MIB=$PXG_MEM_TOTAL
PX_TOPOLOGY_MEM_EAGER_MIB=$PXG_MEM_EAGER
EOF
}

## @description  Generates the topology.env record, which is loaded as an environment file by every
##               service and archived with the run bundle.
## @return       Writes the complete topology.env text to stdout and exits 0.
pxg_topology_text() {
  local groups="" yarn_lines="" tier_lines trace_lines keys=""
  if [ "$PX_PHERF_TARGET" = external ]; then
    pxg_topology_external_text
    return 0
  fi
  if [ "$PX_YARN" = 1 ]; then
    groups=yarn
    yarn_lines="PX_NM_RESOURCE_MIB=$PX_NM_RESOURCE_MIB
PX_NM_VCORES=$PX_NM_VCORES
PX_YARN_MIN_ALLOC_MIB=$PX_YARN_MIN_ALLOC_MIB
PX_YARN_MAX_ALLOC_MIB=$PX_YARN_MAX_ALLOC_MIB
PX_MR_AM_MIB=$PX_MR_AM_MIB
PX_MR_TASK_MIB=$PX_MR_TASK_MIB
PX_GROUP_YARN=$PXG_YARN_ROLES
PX_GROUP_YARN_MEM_MIB=$PXG_MEM_YARN
"
  fi
  # When the Distributed Pherf tier is disabled, omit its lines entirely so the rendered output
  # remains byte-for-byte identical to a render produced before the tier was introduced.
  tier_lines="$(pxg_tier_lines)"
  if [ -n "$tier_lines" ]; then
    tier_lines="$tier_lines$PX_NL"
    groups="${groups:+$groups }pherf"
  fi
  # An untraced render omits the trace lines and the sizing of the trace server, so its record
  # stays the same as before tracing existed.
  trace_lines="$(pxg_trace_lines)"
  if [ -n "$trace_lines" ]; then
    trace_lines="$trace_lines$PX_NL"
    keys=TRACESERVER
  fi
  cat <<EOF
$PXG_MARKER
# The topology record of one deployment. The bundle keeps it, and every
# service reads it as an environment file. Memory figures are MiB:
# PX_TOPOLOGY_MEM_MIB sums the limits of every service, and
# PX_TOPOLOGY_MEM_EAGER_MIB those that sb_provision starts. A group is a set of
# roles that start and stop together; PX_GROUP_<GROUP> lists its roles.
# PX_HDFS_REPLICATION is the replication the deployment uses, and
# PX_HDFS_REPLICATION_REQUESTED the value the configuration asked for.
# The version set: Phoenix is built with the HBase profile
# PX_PHOENIX_HBASE_PROFILE, the HBase daemons run PX_DIST_HBASE_VERSION, and
# the HDFS and YARN daemons run PX_DIST_HADOOP_VERSION. The ZooKeeper server
# and the HBase daemons run the jars of HBase lib/: ZooKeeper
# PX_ZOOKEEPER_VERSION and the Hadoop client PX_HBASE_HADOOP_VERSION, which
# the staging record of the image names. Before the image is staged, the two
# read unstaged. Every daemon binds PX_BIND_HOST, every interface of its own
# container. PX_JVM_DEBUG=1 adds the debug agent and publishes its port.
# PX_SIZING_OVERRIDES names each sizing value that departs from the file of
# PX_RUN_CLASS or from the host file, a record for the reader that never tags
# a run. A timing comparison holds only within one PX_SIZING_DIGEST, the
# digest of sizing.tsv, the sizing record.
PX_CLUSTER_ID=$PX_CLUSTER_ID
PX_RUN_CLASS=$PX_RUN_CLASS
PX_SIZING_OVERRIDES=$(px_sizing_overrides ${keys:+"$keys"})
PX_SIZING_DIGEST=$PXG_SIZING_DIGEST
PX_IMAGE_TAG=$PX_IMAGE_TAG
PX_BIND_HOST=$PXG_BIND_HOST
PX_JVM_DEBUG=$PX_JVM_DEBUG
PX_PHOENIX_HBASE_PROFILE=$PX_PHOENIX_HBASE_PROFILE
PX_DIST_HBASE_VERSION=$PX_DIST_HBASE_VERSION
PX_DIST_HADOOP_VERSION=$PX_DIST_HADOOP_VERSION
PX_ZOOKEEPER_VERSION=$PXG_ZOOKEEPER
PX_HBASE_HADOOP_VERSION=$PXG_HBASE_HADOOP
PX_YARN=$PX_YARN
PX_SNN=$PX_SNN
PX_DN_COUNT=$PX_DN_COUNT
PX_NM_COUNT=$PX_NM_COUNT
PX_RS_COUNT=$PX_RS_COUNT
PX_HDFS_REPLICATION=$PXG_REPLICATION
PX_HDFS_REPLICATION_REQUESTED=$PX_HDFS_REPLICATION
PX_HBASE_BLOCKCACHE_SIZE=$PX_HBASE_BLOCKCACHE_SIZE
PX_HBASE_MEMSTORE_SIZE=$PX_HBASE_MEMSTORE_SIZE
${trace_lines}${yarn_lines}${tier_lines}PX_GROUPS=$groups
PX_TOPOLOGY_SERVICE_COUNT=$PXG_SERVICES
PX_TOPOLOGY_MEM_MIB=$PXG_MEM_TOTAL
PX_TOPOLOGY_MEM_EAGER_MIB=$PXG_MEM_EAGER
EOF
}

# The sizing record captures the rendered cluster shape that governs timing comparability: the
# backend, each rendered role with its instance count, memory sizes, and Kubernetes CPU allocation,
# and either the HDFS replication factor, HBase heap fractions, and YARN allocations or the external
# target (omitting its ZooKeeper quorum, just as in topology.env). Any parameter derived by the
# generator is recorded as -. JDK selections and component versions are excluded because JDK and
# version A/B comparisons are the experiment itself, while telemetry collectors, the quiet-host
# gate, and preflight resource floors are excluded because they govern run execution rather than
# cluster topology.
## @description  Renders the sorted rows of sizing.tsv (backend, optional CPU-from-memory function
##               or empty when no CPU limit applies).
## @return       Writes the sorted TSV lines to stdout and exits 0.
pxg_sizing_text() {
  local cpu=${2:-} role key var mem heap direct milli=- host
  {
    px_tsv_row backend "$1"
    # The host row names the selected host file, so the two host files never share a digest.
    host=${PX_SIZING_BASELINE:-none} && px_tsv_row host "${host%% *}"
    for role in $PXG_RENDERED; do
      key="$(pxg_role "$role" key)"
      mem="$(pxg_mem_of "$role")"
      heap=- direct=-
      if [ "$(pxg_role_group "$role")" != pherf ]; then
        var="PX_${key}_HEAP_MIB" && heap=${!var}
        var="PX_${key}_DIRECT_MIB" && direct=${!var}
      fi
      [ -z "$cpu" ] || milli="$("$cpu" "$mem")"
      px_tsv_row role "$role" "$(pxg_role_count "$role")" "$mem" "$heap" "$direct" "$milli"
    done
    if [ "$PX_PHERF_TARGET" = external ]; then
      px_tsv_row cluster external
    else
      px_tsv_row hdfs_replication "$PXG_REPLICATION"
      px_tsv_row hbase_blockcache_size "$PX_HBASE_BLOCKCACHE_SIZE"
      px_tsv_row hbase_memstore_size "$PX_HBASE_MEMSTORE_SIZE"
      [ "$PX_YARN" != 1 ] || px_tsv_row yarn "$PX_NM_RESOURCE_MIB" "$PX_NM_VCORES" \
        "$PX_YARN_MIN_ALLOC_MIB" "$PX_YARN_MAX_ALLOC_MIB" "$PX_MR_AM_MIB" "$PX_MR_TASK_MIB"
      # The trace row names the traced JVMs and the store kind, so each placement of the store has
      # its own digest. It holds no version, as the rest of the sizing record holds none.
      if [ "$PXG_TRACE_TIER" = 1 ]; then
        px_tsv_row trace on servers+fleet "$PXG_TRACE_STORE"
      elif [ "$PXG_TRACE" = 1 ]; then
        px_tsv_row trace on servers "$PXG_TRACE_STORE"
      fi
    fi
  } | LC_ALL=C sort
}

## @description  Writes sizing.tsv and topology.env (including the sizing digest) into the staging
##               directory (staging, backend, optional CPU function or empty).
## @return       Exits 0 on success, or exits 1 if a file cannot be written or hashed.
pxg_write_topology() {
  pxg_write_file "$1/sizing.tsv" "$(pxg_sizing_text "$2" "${3:-}")$PX_NL"
  PXG_SIZING_DIGEST="$(px_sizing_digest "$1/sizing.tsv")" ||
    px_die "$PX_EXIT_FAIL" "cannot compute the digest of $1/sizing.tsv"
  pxg_write_file "$1/topology.env" "$(pxg_topology_text)$PX_NL"
}

## @description  Parses generator arguments (argument...) against its specification and the shared
##               generator options, recording each --scale override at the cli origin.
## @return       Exits 0 on success, or exits 2 on a usage error or an unscalable --scale target.
pxg_cli() {
  local pair scale
  px_cli_spec <<'EOF'
shared --cluster --class
opt --out DIR PXG_OUT | the deployment directory under $PX_OUT
opt --scale ROLE=COUNT PXG_SCALES+ | set the count of one scaled role (repeatable);
+ px-cluster scale uses it
opt --check - PXG_CHECK=1 | validate and write the service table to stdout, and
+ write no file
opt --no-record - PXG_NO_RECORD=1 | read no cluster record, for px-cluster push
output the path of the deployment directory, or under --check the service
+ table of services.tsv, under its header.
EOF
  px_cli_parse "$@"
  for pair in ${PXG_SCALES[@]+"${PXG_SCALES[@]}"}; do
    scale="$(pxg_scale_set "$pair")" || exit "$?"
    px_config_set "${scale%%=*}" "${scale#*=}" cli
  done
}

## @description  Validates that the run class is one of the two supported classes and loads the run
##               class and extra configuration files after command-line parsing.
## @return       Exits 0, or 2 on an unknown run class or rejected value, or 6 on a missing file.
pxg_load() {
  local record=()
  # Because the run class selects an environment file path, reject any value outside the two known
  # classes before the configuration loader constructs a file path from it.
  case "${PX_RUN_CLASS:-}" in
  '' | validation | measurement) ;;
  *)
    px_die "$PX_EXIT_USAGE" "unknown run class '$PX_RUN_CLASS'." \
      "The run classes are validation and measurement"
    ;;
  esac
  [ "$PXG_NO_RECORD" = 0 ] || record=(--no-record)
  px_config_load ${record[@]+"${record[@]}"} -- ${PX_CLI_FILES[@]+"${PX_CLI_FILES[@]}"}
}

# Otherwise resolves PXG_TARGET in the generator's shell to either --out or SUBDIR/<cluster> under
# PX_OUT, without running BUILD.
## @description  On --check or a dry run, runs BUILD (BUILD SUBDIR NOUN) and exits 0; otherwise
##               resolves the target output directory PXG_TARGET.
## @return       Exits 0 (terminating on --check or dry-run), or 2 for PX_OUT or a rejected path.
pxg_prepare() {
  if [ "$PXG_CHECK" = 1 ]; then
    "$1"
    printf '%s\n%s' "$PXG_SERVICES_HEADER" "$PXG_TSV"
    exit 0
  fi
  px_out_root >/dev/null
  PXG_TARGET="$(px_out_resolve "${PXG_OUT:-$2/$PX_CLUSTER_ID}")" || exit $?
  if [ "$PXG_TARGET" = "$PX_OUT" ]; then
    px_die "$PX_EXIT_USAGE" "the deployment directory must be below PX_OUT, not PX_OUT itself"
  fi
  if px_is_dry_run; then
    "$1"
    px_plan write "$PXG_TARGET" "$PXG_SERVICES $3, $PXG_MEM_TOTAL MiB"
    exit 0
  fi
}

## @description  Writes the rendered text content to a target file path (path, text) inside the
##               staging directory.
## @return       Exits 0 on success, or exits 1 if the file cannot be written.
pxg_write_file() {
  printf '%s' "$2" >"$1" || px_die "$PX_EXIT_FAIL" "cannot write $1"
}

# If the target path already exists, it must be either an empty directory or a previous deployment
# directory marked with PXG_MARKER.
## @description  Creates the temporary PXG_STAGING directory alongside the target directory where
##               the generator and its plug-in hooks stage their output before promotion.
## @return       Exits 0, or 1 if staging creation fails, or 2 if the existing target is invalid.
pxg_stage() {
  local target=$1 parent name first=""
  parent=${target%/*}
  name=${target##*/}
  if [ -e "$target" ]; then
    if [ -f "$target/topology.env" ]; then
      IFS= read -r first <"$target/topology.env" || true
    fi
    if [ ! -d "$target" ] ||
      { [ "$first" != "$PXG_MARKER" ] && [ -n "$(ls -A "$target")" ]; }; then
      px_die "$PX_EXIT_USAGE" "$target exists and is not a rendered deployment" \
        "directory. Remove it or name another directory with --out"
    fi
  fi
  mkdir -p "$parent" || px_die "$PX_EXIT_FAIL" "cannot create $parent"
  PXG_STAGING="$parent/.$name.render.$$"
  rm -rf "$PXG_STAGING"
  mkdir "$PXG_STAGING" || px_die "$PX_EXIT_FAIL" "cannot create $PXG_STAGING"
  px_on_exit "rm -rf $(printf '%q' "$PXG_STAGING")"
}

## @description  Scans rendered files (directory, file name...) and aborts the render if an
##               unexpanded placeholder, indicated by a dollar sign on any line, survived.
## @return       Exits 0, or exits 1 on the first file with a dollar sign and reports the line.
pxg_validate() {
  local dir=$1 file hit
  shift
  for file in "$@"; do
    hit="$(grep -n '\$' "$dir/$file" | head -n 1)" || true
    if [ -n "$hit" ]; then
      px_die "$PX_EXIT_FAIL" "a placeholder survived the render in $file: $hit"
    fi
  done
}

# Strips the leading comment block and expands each ${PX_NAME} placeholder in a single pass using
# only the explicitly supplied NAME=VALUE pairs.
## @description  Renders a template file (path, NAME=VALUE...) with strict placeholder expansion.
## @return       Writes the expanded text to stdout and exits 0. Exits 2 on an unset or empty
##               variable name or a malformed ${ sequence, or 1 when the template file is missing.
pxg_expand() {
  local file=$1 line rest name value lineno=0 head=1 out i pair
  local -a names=() values=()
  shift
  for pair in "$@"; do
    names+=("${pair%%=*}")
    values+=("${pair#*=}")
  done
  [ -f "$file" ] || px_die "$PX_EXIT_FAIL" "no such template: $file"
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    if [ "$head" = 1 ]; then
      case "$line" in
      '#'* | '') continue ;;
      esac
      head=0
    fi
    out=""
    rest=$line
    while [[ $rest == *"\${"* ]]; do
      out="$out${rest%%\$\{*}"
      rest=${rest#*\$\{}
      name=${rest%%\}*}
      if [ "$name" = "$rest" ] || ! [[ $name =~ ^PX_[A-Z0-9_]+$ ]]; then
        px_die "$PX_EXIT_USAGE" "the template ${file##*/} line $lineno holds \${$name, which" \
          "is not a \${PX_NAME} placeholder"
      fi
      value=""
      i=0
      while [ "$i" -lt "${#names[@]}" ]; do
        if [ "${names[$i]}" = "$name" ]; then
          value=${values[$i]}
          break
        fi
        i=$((i + 1))
      done
      if [ -z "$value" ]; then
        px_die "$PX_EXIT_USAGE" "the template ${file##*/} line $lineno needs $name, which is" \
          "unbound or empty"
      fi
      out="$out$value"
      rest=${rest#*\}}
    done
    printf '%s\n' "$out$rest"
  done <"$file"
}
