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

# Deployment generator for the Compose backend. Renders the deployment directory consumed by
# sb_provision, as documented in docs/backends.md ("The deployment directory").
#
# Generator invariants:
#   1. File-only emission: writes files only and never invokes a container runtime, staying outside
#      the runtime boundary checked by the self-test.
#   2. Fail-closed validation: aborts before writing any file when encountering an unset variable,
#      an out-of-range value, an unknown role or run class, or a value that violates its grammar,
#      naming the offending variable in the error.
#   3. Deterministic rendering: identical configuration and image staging records produce identical
#      bytes because role order is fixed and no timestamps, PIDs, or local hostnames are embedded.
#   4. Centralized port allocation: ports.generated.env defines every port number as the family
#      base plus a fixed step multiplied by the zero-based instance index. The backend and every
#      service read their ports from this file, and compose.yaml publishes those ports only on
#      127.0.0.1.
#   5. Atomic output under $PX_OUT: writes under $PX_OUT (default $PX_OUT/deploy/<cluster>) via a
#      sibling staging directory so a failure leaves any existing deployment intact.
#
# Each rendered deployment directory holds compose.yaml, ports.generated.env, topology.env,
# sizing.tsv, and services.tsv. Every service equates its swap and memory limits so out-of-memory
# kills remain immediately visible rather than being masked by swap activity.
#
# Setting PX_PHERF=1 adds the Distributed Pherf tier as the on-demand role group pherf, comprising
# one controller and PX_PHERF_AGENT_COUNT agents running on the PX_PHERF_IMAGE_TAG image. When
# PX_PHERF_TARGET=harness, the tier joins the harness deployment and shares its network and its
# ZooKeeper service. When PX_PHERF_TARGET=external, the rendered deployment contains the tier
# alone, and the agents read the target ZooKeeper quorum only from PX_PHERF_ZOOKEEPER; no
# other source supplies a quorum.

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/../lib/common.sh
. "$SELF/../lib/common.sh"
# The backend contract defines the cluster name grammar; sourcing it neither binds a backend nor
# contacts a container runtime.
# shellcheck source=SCRIPTDIR/../lib/backend/contract.sh
. "$SELF/../lib/backend/contract.sh"
# The plug-in loader executes the render hooks, including conf-overlay and jvm-opts, without
# contacting any container runtime.
# shellcheck source=SCRIPTDIR/../lib/plugin.sh
. "$SELF/../lib/plugin.sh"

set -euo pipefail

# Role catalog ordered as emitted in the generated files, with one row per role specifying the
# role name, its sizing variable key (for example, RS in PX_RS_HEAP_MIB), and its port families.
# Because this sequence is part of the rendered output, reordering rows alters every generated
# file. Each port family is encoded as name:base:step, assigning port base + step * i to instance
# i. Base ports retain upstream defaults at instance 0 except for two families shifted to prevent
# a step of 10 from colliding with adjacent allocations: the RegionServer web UI starts at 16025
# because 16030 is the RPC port of instance 1, and the NodeManager family starts at 8140 because
# 8040 + 40 would reach 8080. Singleton role debug ports occupy 15001-15009.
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
client CLIENT debug:15007:0
tooling TOOLING debug:15008:0
setup SETUP debug:15009:0
pherf-controller PHERF_CONTROLLER rest:8780:0
pherf-agent PHERF_AGENT"
PXG_ROLES="$(printf '%s\n' "$PXG_TABLE" | cut -d' ' -f1)"

# Horizontally scalable roles. Scaling is capped at nine instances per role because the debug ports
# of each scaled role fill a single decade from its base (15011-15019, 15021-15029, and
# 15031-15039); a tenth instance would occupy the decade guard port, and an eleventh would collide
# with the base port of the next role. Although a Distributed Pherf tier agent publishes no ports,
# it retains the same nine-instance ceiling.
PXG_SCALED="datanode nodemanager regionserver pherf-agent"

# Constants shared between the container image and the deployment generator. Every service attaches
# to the harness bridge network with <role>-<index> as both its hostname and service name. Daemons
# bind to all interfaces within their container, while the deployment publishes each mapped port
# only on the host loopback address using matching host and container port numbers. The image
# invokes its healthcheck script at PXG_HEALTHCHECK, and stateful roles persist data at
# PXG_DATA_DIR.
PXG_BIND_HOST=0.0.0.0
PXG_PUBLISH_HOST=127.0.0.1
PXG_HEALTHCHECK=/opt/px/healthcheck.sh
PXG_DATA_DIR=/data
# Read-only container mount point where the setup role mounts the host state directory so the
# bootstrap probe can inspect the health monitor heartbeat.
PXG_STATE_MOUNT=/var/lib/px/state
# Every service instance mounts the merged plug-in overlay templates at this read-only container
# path.
PXG_OVERLAY_MOUNT=/opt/px/conf-overlay

# Constants for the Distributed Pherf tier defined by the docker/pherf image, covering the health
# probe script, the controller run directory, and the agent communication channel port. Because
# agents reach the channel only over the internal bridge network, the port map omits it just
# as it omits internal MapReduce task ports. Each JVM claims a fixed percentage of its container
# memory limit: the controller takes half (50 percent), and each agent takes 35 percent because the
# agent daemon and one Pherf child process share the container memory limit.
PXG_PHERF_HEALTHCHECK=/opt/pherf/healthcheck.sh
PXG_PHERF_RUN_DIR=/var/lib/pherf/run
PXG_PHERF_AGENT_PORT=8790
PXG_PHERF_CONTROLLER_PCT=50
PXG_PHERF_AGENT_PCT=35
# Maximum number of Distributed Pherf agents permitted in the validation run class.
PXG_PHERF_VALIDATION_AGENTS=2

# Header marker written as the first line of topology.env. A target directory whose topology.env
# begins with this marker is recognized as a rendered deployment that the generator may safely
# replace.
PXG_MARKER="# Rendered by compose.gen.sh. Render again instead of editing."

# Validation grammars governing values emitted by the generator. Rendered values appear inside
# double quotes in YAML and unquoted in environment files, and Compose interpolates dollar signs in
# both contexts. No grammar permits dollar signs, quotes, backslashes, or hashes, and every emitted
# value either matches one of these patterns or is computed numerically during rendering.
PXG_MIB_RE='^[1-9][0-9]*$'
PXG_FRACTION_RE='^0\.[0-9][0-9]?$'
PXG_VERSION_RE='^[A-Za-z0-9][A-Za-z0-9._-]*$'
PXG_LABEL_RE='^[a-z0-9][a-z0-9.-]*$'
PXG_PATH_RE='^/[A-Za-z0-9 ._/+@-]*$'
PXG_QUORUM_RE='^[A-Za-z0-9._:,/-]+$'

# Memory totals recorded in topology.env, aggregated from the limits of the rendered services:
# PX_TOPOLOGY_MEM_MIB covers every service, PX_TOPOLOGY_MEM_EAGER_MIB covers the services started
# by sb_provision, and PX_GROUP_<GROUP>_MEM_MIB covers each on-demand group (YARN and the
# Distributed Pherf tier). These figures are reconciled with the design budget in
# docker/env/class-measurement.env. The setup service is counted in full because it can remain
# resident while the other roles start.

# Per-render output and accounting accumulators.
PXG_YAML=""
PXG_VOLUMES=""
PXG_PORTS=""
PXG_PUBLISHED=""
PXG_TSV=""
PXG_RENDERED=""
PXG_YARN_ROLES=""
PXG_PHERF_ROLES=""
PXG_QUORUM=""
PXG_STATE_HOST=""
PXG_HEARTBEAT=""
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

px_cli_spec <<'EOF'
about Renders the Compose deployment directory of one cluster under $PX_OUT, by
+ default $PX_OUT/deploy/<cluster>.
about It writes files only and never calls a container runtime.
about The run class is required: --class, PX_RUN_CLASS in the environment, or
+ PX_RUN_CLASS in env/local.env beside this command. PX_PHERF=1 adds the
+ Distributed Pherf tier; PX_PHERF_TARGET=external renders the tier alone, for the
+ ZooKeeper quorum of PX_PHERF_ZOOKEEPER. A host file sets the memory of every
+ role. From the root of the working tree, pass --config
+ dev/harness/docker/env/host-24g.env for a 24 GiB engine, or --config
+ dev/harness/docker/env/host-48g.env for a 48 GiB engine. With no host file the
+ render exits 2. The scaled roles are datanode, nodemanager, regionserver and
+ pherf-agent.
exits 1 also means that the directory cannot be written, 2 an unset or invalid value
+ or a target directory that is not a rendered deployment, 6 a --config file is
+ absent.
example compose.gen.sh --class measurement \
+ --config dev/harness/docker/env/host-48g.env
EOF

## @description  Looks up a role in the catalog and prints either its sizing variable key (key) or
##               its port family definitions (ports).
## @return       Writes the requested column to stdout and exits 0, or exits 1 for an unknown role.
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

## @description  Determines whether the specified role supports scaling to multiple instances.
## @return       Exits 0 if the role is scalable, or 1 otherwise.
pxg_is_scaled() {
  case " $PXG_SCALED " in
  *" ${1:-} "*) return 0 ;;
  esac
  return 1
}

## @description  Translates a --scale ROLE=COUNT argument into the role's NAME=VALUE count setting.
## @return       Writes PX_<KEY>_COUNT=COUNT to stdout and exits 0, or exits 2 for a role that does
##               not scale.
pxg_scale_set() {
  local role=${1%%=*}
  if [ "$role" = "$1" ] || ! pxg_is_scaled "$role"; then
    px_die "$PX_EXIT_USAGE" "--scale needs ROLE=COUNT with a scaled role of: $PXG_SCALED," \
      "got '$1'"
  fi
  printf 'PX_%s_COUNT=%s\n' "$(pxg_role "$role" key)" "${1#*=}"
}

# A role group starts and stops on demand while a cluster is running, covering the YARN tier and
# the Distributed Pherf tier.
## @description  Reports the role group associated with a given role.
## @return       Writes the group name to stdout (or nothing if ungrouped) and exits 0.
pxg_role_group() {
  case "${1:-}" in
  resourcemanager | nodemanager | jobhistory) printf 'yarn\n' ;;
  pherf-controller | pherf-agent) printf 'pherf\n' ;;
  esac
}

## @description  Computes the port for an instance family (role, family, index) from the role
##               catalog.
## @return       Writes the port to stdout and exits 0, or exits 1 if the role has no such family.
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

# The setup role mounts the NameNode data volume so that it can format the HDFS metadata.
## @description  Resolves the persistent volume name that a service instance (role, index) mounts
##               at the data directory.
## @return       Writes the volume name to stdout (or nothing for stateless roles) and exits 0.
pxg_volume_of() {
  case "${1:-}" in
  zookeeper | namenode | secondarynamenode | datanode) printf '%s\n' "$1-$2-data" ;;
  setup) printf '%s\n' namenode-0-data ;;
  esac
}

## @description  Verifies that all specified configuration variables are non-empty, reporting every
##               missing variable name in a single diagnostic message if any are unset.
## @return       Exits 0 when every variable has a value, or aborts with exit code 2 otherwise.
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

## @description  Validates that the named configuration variable holds a positive integer.
## @return       Exits 0 if the value is a whole number greater than zero, or exits 2 otherwise.
pxg_check_mib() {
  local name=$1
  if ! [[ ${!name:-} =~ $PXG_MIB_RE ]]; then
    px_die "$PX_EXIT_USAGE" "$name='${!name:-}' must be a whole number above zero"
  fi
}

## @description  Validates that the named boolean switch variable is set to either 0 or 1.
## @return       Exits 0 for a valid switch value, or exits 2 on any other value.
pxg_check_switch() {
  local name=$1
  case "${!name:-}" in
  0 | 1) ;;
  *) px_die "$PX_EXIT_USAGE" "$name='${!name:-}' must be 0 or 1" ;;
  esac
}

# When an image staging record is present, its recorded values must match each requested key:name
# configuration variable pair.
## @description  Populates PXG_ZOOKEEPER and PXG_HBASE_HADOOP from the staging record of an image
##               (tag variable name, record key:name...).
## @return       Exits 0 if the record matches or is absent, or exits 2 on a version set mismatch.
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

## @description  Validates that the instance count of a scalable role falls between 1 and 9
##               inclusive, normalizing the variable in place to strip any leading zeros.
## @return       Exits 0 when the count is within range, or exits 2 otherwise.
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

# A role's sizing is valid only when its container memory limit, JVM heap, and direct memory are
# positive integers in MiB, its selected JDK is supported, and the sum of heap and direct memory
# (plus YARN container memory for a NodeManager) stays below the container memory limit.
## @description  Validates the memory sizing parameters and JDK selection for a role.
## @return       Exits 0 when all sizing constraints hold, or exits 2 on an invalid value.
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

# Memory sizing flags are rejected here because only the dedicated sizing variable names may set
# memory sizes.
## @description  Aborts rendering if a JVM option string (name, value) contains characters outside
##               the value grammar or sets a size option.
## @return       Exits 0 when valid, or exits 2 if the option string is rejected.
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
##               with each line emitted for that key by the jvm-opts hook.
## @return       Writes the combined options to stdout (or an empty line if none) and exits 0.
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

# Executes image-check against the configured image, collects jvm-opts hook lines, and copies
# conf-overlay templates into conf-overlay/.
## @description  Runs the render hooks for all enabled plug-ins (staging dir, target).
## @return       Exits 0 on success, or exits 2 on a failed hook, a rejected option line, or a
##               template name collision.
pxg_plugins() {
  local staging=$1 target=$2 rows out line id key opts dir file name keys
  PXG_HOOK_OPTS="" PXG_OVERLAY_HOST=""
  [ -n "${PX_PLUGINS:-}" ] || return 0
  rows="$(pl_enabled || exit "$?")" || px_die "$PX_EXIT_USAGE" "the plug-ins do not load"
  # Abort rendering immediately if any enabled plug-in rejects the target image so that the backend
  # never provisions an incompatible deployment instance.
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

## @description  Converts a two-decimal-place fraction variable (0.d or 0.dd) into hundredths.
## @return       Writes the integer hundredths to stdout and exits 0, or exits 2 if the value is not
##               formatted as 0.d or 0.dd.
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

## @description  Validates all inputs read during rendering and populates the derived PXG_* values.
## @return       Exits 0 when valid, 2 on any rejected value, or 1 when the state directory cannot
##               be resolved.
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
  pxg_require PX_PHERF PX_PHERF_TARGET PX_JVM_DEBUG PX_PHOENIX_HBASE_PROFILE \
    PX_DIST_HBASE_VERSION PX_LABEL_PREFIX
  pxg_check_switch PX_PHERF
  pxg_check_switch PX_JVM_DEBUG
  PXG_RENDERED=""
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

## @description  Validates the harness role configuration and appends each role to PXG_RENDERED.
## @return       Exits 0 when valid, 2 on any rejected value, or 1 when the state directory cannot
##               be resolved.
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

  # Every role is rendered into the deployment unless disabled by its feature switch. Enabling the
  # YARN switch includes the YARN tier in the deployment definition without starting it
  # automatically.
  for role in $PXG_ROLES; do
    case "$role" in
    secondarynamenode) [ "$PX_SNN" = 1 ] || continue ;;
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

  # HBase refuses to start if the combined block cache and global memstore fractions exceed 0.8 of
  # the JVM heap, so the generator rejects such configurations upfront.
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

  # The bootstrap probe verifies the health monitor heartbeat. Because the monitor refreshes its
  # heartbeat after every sampling pass, a live heartbeat is at most one interval plus the duration
  # of one sample old, and the probe accepts a maximum heartbeat age of three intervals.
  pxg_require PX_MONITOR_INTERVAL_S PX_PROJECT_PREFIX
  pxg_check_mib PX_MONITOR_INTERVAL_S
  PXG_STATE_HOST="$(px_out_resolve "${PX_STATE_DIR:-state}")" || exit $?
  if ! [[ $PXG_STATE_HOST =~ $PXG_PATH_RE ]]; then
    px_die "$PX_EXIT_USAGE" "the state directory '$PXG_STATE_HOST' must hold letters," \
      "digits, spaces and . _ / + @ - only, because the setup role mounts it"
  fi
  name="$(px_guard_name monitor "$PX_PROJECT_PREFIX-$PX_CLUSTER_ID")"
  PXG_HEARTBEAT="$PXG_STATE_MOUNT/$name.heartbeat"
}

## @description  Validates the Distributed Pherf tier configuration, sets PXG_QUORUM, and appends
##               the two tier roles to PXG_RENDERED.
## @return       Exits 0 when valid, or exits 2 on any rejected value.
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
  # The ZooKeeper quorum for an external target cluster must be supplied explicitly by the
  # operator, whereas the harness target resolves the deployment's own ZooKeeper instance and
  # client port.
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
  # The staging record of the Pherf image supplies the ZooKeeper version for an external
  # deployment, whereas the staging record of the harness image supplies it for a harness
  # deployment.
  pxg_staged PX_PHERF_IMAGE_TAG hbase_profile:PX_PHOENIX_HBASE_PROFILE \
    hbase_version:PX_DIST_HBASE_VERSION
  if [ "$PX_PHERF_TARGET" = harness ]; then
    PXG_ZOOKEEPER=$ver_zk
    PXG_HBASE_HADOOP=$ver_hadoop
  fi
  PXG_RENDERED="$PXG_RENDERED pherf-controller pherf-agent"
}

## @description  Appends a single line to the accumulated Compose YAML buffer.
## @return       Exits 0.
pxg_y() {
  PXG_YAML="$PXG_YAML$1$PX_NL"
}

# Debug ports are emitted into the port map only when PX_JVM_DEBUG=1.
## @description  Appends the port assignments for a service instance (role, index) to the port map
##               and records the resulting port list in PXG_PUBLISHED.
## @return       Exits 0.
pxg_render_ports() {
  local role=$1 index=$2 suffix="" family base step var port
  PXG_PUBLISHED=""
  if pxg_is_scaled "$role"; then suffix=$index; fi
  for family in $(pxg_role "$role" ports); do
    if [ "${family%%:*}" = debug ] && [ "$PX_JVM_DEBUG" != 1 ]; then
      continue
    fi
    base=${family#*:}
    step=${base#*:}
    var="$(sb_port_var "$role" "${family%%:*}" "$suffix")"
    port=$((${base%%:*} + step * index))
    PXG_PORTS="$PXG_PORTS$var=$port$PX_NL"
    PXG_PUBLISHED="$PXG_PUBLISHED $port"
  done
}

## @description  Renders the Compose definition for one service instance (role, index), appends its
##               entry to the service table, and updates the topology memory totals.
## @return       Exits 0.
pxg_render_service() {
  local role=$1 index=$2 key service mem heap direct jdk group start
  local prefix=$PX_LABEL_PREFIX var volume port opts
  key="$(pxg_role "$role" key)"
  service="$role-$index"
  var="PX_${key}_MEM_MIB" && mem=${!var}
  var="PX_${key}_HEAP_MIB" && heap=${!var}
  var="PX_${key}_DIRECT_MIB" && direct=${!var}
  var="PX_${key}_JDK" && jdk=${!var}
  group="$(pxg_role_group "$role")"
  volume="$(pxg_volume_of "$role" "$index")"
  opts="$(pxg_jvm_opts_of "$key")"
  start=""
  if [ -n "$group" ]; then
    start=on-demand
  fi

  # A single container image serves every role and bundles all supported JDKs, with PX_JDK selecting
  # the active runtime when the instance starts. The image entrypoint translates the memory sizing
  # variables into JVM flags using G1GC across all roles. Setting the container hostname to the
  # service name allows peers to resolve the instance directly on the harness network.
  pxg_y "  $service:"
  pxg_y "    image: \"$PX_IMAGE_TAG\""
  pxg_y "    pull_policy: never"
  pxg_y "    hostname: \"$service\""
  pxg_y "    networks:"
  pxg_y "      - default"
  pxg_y "    restart: \"no\""
  pxg_y "    mem_limit: ${mem}m"
  pxg_y "    memswap_limit: ${mem}m"
  pxg_y "    labels:"
  pxg_y "      $prefix.cluster: \"$PX_CLUSTER_ID\""
  if [ "$role" = regionserver ]; then
    pxg_y "      $prefix.drain: \"regionmover\""
  fi
  if [ -n "$group" ]; then
    pxg_y "      $prefix.group: \"$group\""
  fi
  pxg_y "      $prefix.index: \"$index\""
  pxg_y "      $prefix.role: \"$role\""
  if [ -n "$start" ]; then
    pxg_y "      $prefix.start: \"$start\""
  fi
  pxg_y "    env_file:"
  pxg_y "      - ports.generated.env"
  pxg_y "      - topology.env"
  pxg_y "    environment:"
  if [ -n "$PXG_OVERLAY_HOST" ]; then
    pxg_y "      PX_CONF_OVERLAY_DIR: \"$PXG_OVERLAY_MOUNT\""
  fi
  if [ -n "$volume" ]; then
    pxg_y "      PX_DATA_DIR: \"$PXG_DATA_DIR\""
  fi
  pxg_y "      PX_DIRECT_MIB: \"$direct\""
  pxg_y "      PX_HEAP_MIB: \"$heap\""
  pxg_y "      PX_HOSTNAME: \"$service\""
  pxg_y "      PX_INSTANCE_INDEX: \"$index\""
  pxg_y "      PX_JDK: \"$jdk\""
  # Role-specific JVM options and jvm-opts hook flags are appended last so that they follow the
  # baseline flags derived from the memory sizing parameters by the container image.
  if [ -n "$opts" ]; then
    pxg_y "      PX_JVM_OPTS_EXTRA: \"$opts\""
  fi
  pxg_y "      PX_MEM_MIB: \"$mem\""
  if [ "$role" = setup ]; then
    pxg_y "      PX_MONITOR_HEARTBEATS: \"$PXG_HEARTBEAT\""
    pxg_y "      PX_MONITOR_STALE_S: \"$((3 * PX_MONITOR_INTERVAL_S))\""
  fi
  pxg_y "      PX_ROLE: \"$role\""
  # The one-shot setup service also defines a healthcheck so that it remains unready until the
  # bootstrap probe succeeds, ensuring the cluster readiness barrier waits for completion while any
  # probe failure surfaces as a non-zero exit status.
  pxg_y "    healthcheck:"
  pxg_y "      test: [\"CMD\", \"$PXG_HEALTHCHECK\"]"
  pxg_y "      interval: 5s"
  pxg_y "      timeout: 15s"
  pxg_y "      retries: 3"
  pxg_y "      start_period: 900s"
  # Every port assigned in the port map is published only on the host loopback address and mapped
  # to the same port number inside the container.
  pxg_render_ports "$role" "$index"
  if [ -n "$PXG_PUBLISHED" ]; then
    pxg_y "    ports:"
    for port in $PXG_PUBLISHED; do
      pxg_y "      - \"$PXG_PUBLISH_HOST:$port:$port\""
    done
  fi
  if [ -n "$volume" ] || [ -n "$PXG_OVERLAY_HOST" ]; then
    pxg_y "    volumes:"
  fi
  if [ -n "$volume" ]; then
    pxg_y "      - $volume:$PXG_DATA_DIR"
    if [ "$role" = setup ]; then
      pxg_y "      - \"$PXG_STATE_HOST:$PXG_STATE_MOUNT:ro\""
    fi
  fi
  if [ -n "$PXG_OVERLAY_HOST" ]; then
    pxg_y "      - \"$PXG_OVERLAY_HOST:$PXG_OVERLAY_MOUNT:ro\""
  fi
  # Each persistent volume is declared only once, by the service instance that owns it.
  if [ "$volume" = "$service-data" ]; then
    PXG_VOLUMES="$PXG_VOLUMES  $volume:$PX_NL"
    PXG_VOLUMES="$PXG_VOLUMES    labels:$PX_NL"
    PXG_VOLUMES="$PXG_VOLUMES      $prefix.cluster: \"$PX_CLUSTER_ID\"$PX_NL"
  fi

  PXG_TSV="$PXG_TSV$(px_tsv_row "$service" "$role" "$index" "$group" "$start" \
    "$mem" "$heap" "$direct" "$jdk")$PX_NL"
  PXG_SERVICES=$((PXG_SERVICES + 1))
  PXG_MEM_TOTAL=$((PXG_MEM_TOTAL + mem))
  if [ -n "$group" ]; then
    PXG_MEM_YARN=$((PXG_MEM_YARN + mem))
  else
    PXG_MEM_EAGER=$((PXG_MEM_EAGER + mem))
  fi
}

# The Distributed Pherf container image consumes only PHERF_* environment variables.
## @description  Renders the Compose definition for one Distributed Pherf tier instance (role,
##               index), appends its service table row, and records its memory allocation.
## @return       Exits 0.
pxg_render_tier_service() {
  local role=$1 index=$2 service="$1-$2" prefix=$PX_LABEL_PREFIX var mem pct verb port
  var="PX_$(pxg_role "$role" key)_MEM_MIB" && mem=${!var}
  if [ "$role" = pherf-controller ]; then
    verb=controller pct=$PXG_PHERF_CONTROLLER_PCT
  else
    verb=agent pct=$PXG_PHERF_AGENT_PCT
  fi
  pxg_y "  $service:"
  pxg_y "    image: \"$PX_PHERF_IMAGE_TAG\""
  pxg_y "    pull_policy: never"
  pxg_y "    hostname: \"$service\""
  pxg_y "    networks:"
  pxg_y "      - default"
  pxg_y "    restart: \"no\""
  pxg_y "    mem_limit: ${mem}m"
  pxg_y "    memswap_limit: ${mem}m"
  pxg_y "    labels:"
  pxg_y "      $prefix.cluster: \"$PX_CLUSTER_ID\""
  pxg_y "      $prefix.group: \"pherf\""
  pxg_y "      $prefix.index: \"$index\""
  pxg_y "      $prefix.role: \"$role\""
  pxg_y "      $prefix.start: \"on-demand\""
  pxg_y "    command: [\"$verb\", \"start\"]"
  pxg_y "    environment:"
  pxg_render_ports "$role" "$index"
  if [ "$verb" = controller ]; then
    pxg_y "      PHERF_JAVA_OPTS: \"-XX:MaxRAMPercentage=$pct\""
    pxg_y "      PHERF_REST_PORT: \"${PXG_PUBLISHED# }\""
  else
    pxg_y "      PHERF_CONTROLLER: \"http://pherf-controller-0:$PXG_PHERF_AGENT_PORT\""
    pxg_y "      PHERF_JAVA_OPTS: \"-XX:MaxRAMPercentage=$pct\""
    pxg_y "      PHERF_ZOOKEEPER: \"$PXG_QUORUM\""
  fi
  # Use the same healthcheck probe command and timing thresholds defined in
  # docker/pherf/compose.yaml.
  pxg_y "    healthcheck:"
  pxg_y "      test: [\"CMD\", \"$PXG_PHERF_HEALTHCHECK\", \"$verb\"]"
  pxg_y "      interval: 5s"
  pxg_y "      timeout: 6s"
  pxg_y "      retries: 3"
  pxg_y "      start_period: 60s"
  if [ -n "$PXG_PUBLISHED" ]; then
    pxg_y "    ports:"
    for port in $PXG_PUBLISHED; do
      pxg_y "      - \"$PXG_PUBLISH_HOST:$port:$port\""
    done
  fi
  # The controller persists its test definitions and run bundles on a dedicated volume.
  if [ "$verb" = controller ]; then
    pxg_y "    volumes:"
    pxg_y "      - $service-data:$PXG_PHERF_RUN_DIR"
    PXG_VOLUMES="$PXG_VOLUMES  $service-data:$PX_NL"
    PXG_VOLUMES="$PXG_VOLUMES    labels:$PX_NL"
    PXG_VOLUMES="$PXG_VOLUMES      $prefix.cluster: \"$PX_CLUSTER_ID\"$PX_NL"
  fi
  PXG_TSV="$PXG_TSV$(px_tsv_row "$service" "$role" "$index" pherf on-demand "$mem" \
    "$((mem * pct / 100))" 0 17)$PX_NL"
  PXG_SERVICES=$((PXG_SERVICES + 1))
  PXG_MEM_TOTAL=$((PXG_MEM_TOTAL + mem))
  PXG_MEM_PHERF=$((PXG_MEM_PHERF + mem))
}

# The self-test verifies that the maximum port map (nine instances of every scalable role) produces
# no port collisions.
## @description  Iterates over all active roles and renders every configured service instance.
## @return       Populates the render accumulators and exits 0.
pxg_build() {
  local role count index var group
  PXG_YAML="" PXG_VOLUMES="" PXG_PORTS="" PXG_TSV="" PXG_YARN_ROLES="" PXG_PHERF_ROLES=""
  PXG_SERVICES=0 PXG_MEM_TOTAL=0 PXG_MEM_EAGER=0 PXG_MEM_YARN=0 PXG_MEM_PHERF=0
  for role in $PXG_RENDERED; do
    count=1
    if pxg_is_scaled "$role"; then
      var="PX_$(pxg_role "$role" key)_COUNT"
      count=${!var}
    fi
    group="$(pxg_role_group "$role")"
    case "$group" in
    yarn) PXG_YARN_ROLES="${PXG_YARN_ROLES:+$PXG_YARN_ROLES }$role" ;;
    pherf) PXG_PHERF_ROLES="${PXG_PHERF_ROLES:+$PXG_PHERF_ROLES }$role" ;;
    esac
    index=0
    while [ "$index" -lt "$count" ]; do
      if [ "$group" = pherf ]; then
        pxg_render_tier_service "$role" "$index"
      else
        pxg_render_service "$role" "$index"
      fi
      index=$((index + 1))
    done
  done
}

## @description  Emits the Distributed Pherf tier entries for the topology record, or nothing when
##               PX_PHERF is 0.
## @return       Writes the tier lines to stdout and exits 0.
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

## @description  Formats the topology record for a standalone Distributed Pherf tier deployment,
##               recording the run metadata, the Pherf image version set, and the tier parameters.
## @return       Writes the rendered topology file text to stdout and exits 0.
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

## @description  Formats the topology.env content consumed as an environment file by every service
##               and archived in the results bundle.
## @return       Writes the rendered topology file text to stdout and exits 0.
pxg_topology_text() {
  local groups="" yarn_lines="" tier_lines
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
  # Omitting the Distributed Pherf tier preserves byte-for-byte output compatibility with
  # deployments rendered without the tier.
  tier_lines="$(pxg_tier_lines)"
  if [ -n "$tier_lines" ]; then
    tier_lines="$tier_lines$PX_NL"
    groups="${groups:+$groups }pherf"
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
# PX_SIZING_OVERRIDES names each sizing value that differs from the file of
# PX_RUN_CLASS, so a measurement run on this cluster is tagged contaminated.
PX_CLUSTER_ID=$PX_CLUSTER_ID
PX_RUN_CLASS=$PX_RUN_CLASS
PX_SIZING_OVERRIDES=$(px_sizing_overrides)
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
${yarn_lines}${tier_lines}PX_GROUPS=$groups
PX_TOPOLOGY_SERVICE_COUNT=$PXG_SERVICES
PX_TOPOLOGY_MEM_MIB=$PXG_MEM_TOTAL
PX_TOPOLOGY_MEM_EAGER_MIB=$PXG_MEM_EAGER
EOF
}

## @description  Assembles the complete compose.yaml document for the deployment.
## @return       Writes the Compose file text to stdout and exits 0.
pxg_compose_text() {
  printf '%s\n' "$PXG_MARKER"
  printf '%s\n' "# Cluster $PX_CLUSTER_ID, run class $PX_RUN_CLASS. The backend names the"
  printf '%s\n' "# project, so this file names none. Every port is from ports.generated.env."
  printf 'services:\n%s' "$PXG_YAML"
  # The cluster uses the Compose project's default bridge network so the backend can locate it as
  # <project>_default, and tags the network with the cluster label.
  printf 'networks:\n  default:\n    driver: bridge\n    labels:\n'
  printf '      %s.cluster: "%s"\n' "$PX_LABEL_PREFIX" "$PX_CLUSTER_ID"
  if [ -n "$PXG_VOLUMES" ]; then
    printf 'volumes:\n%s' "$PXG_VOLUMES"
  fi
}

## @description  Assembles the complete ports.generated.env port mapping document.
## @return       Writes the port map file text to stdout and exits 0.
pxg_ports_text() {
  printf '%s\n' "$PXG_MARKER"
  printf '%s\n' "# The port map, stage 8 of the configuration loader. A port is the base of"
  printf '%s\n' "# its family plus a fixed step times the zero-based instance index. The"
  printf '%s\n' "# deployment publishes every port of this file on $PXG_PUBLISH_HOST of the host,"
  printf '%s\n' "# with the same number inside the container, and no other port."
  printf '%s' "$PXG_PORTS"
}

## @description  Writes the given text content to a file path inside the staging directory.
## @return       Exits 0 on success, or exits 1 if the file cannot be written.
pxg_write_file() {
  printf '%s' "$2" >"$1" || px_die "$PX_EXIT_FAIL" "cannot write $1"
}

# Rendered files and plug-in hook outputs are written to this staging directory first so that the
# target deployment directory is updated atomically.
## @description  Creates the PXG_STAGING directory beside the target deployment directory.
## @return       Exits 0 on success, 1 if the staging directory cannot be created, or 2 if the
##               target exists and is neither empty nor a rendered deployment.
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

## @description  Populates the staging directory with the rendered deployment files and atomically
##               moves it into place at the target deployment directory path.
## @return       Exits 0 on success, or exits 1 if a file write fails or a dollar sign survives.
pxg_write() {
  local target=$1 staging=$PXG_STAGING file hit
  pxg_write_file "$staging/compose.yaml" "$(pxg_compose_text)$PX_NL"
  pxg_write_file "$staging/ports.generated.env" "$(pxg_ports_text)$PX_NL"
  pxg_write_file "$staging/topology.env" "$(pxg_topology_text)$PX_NL"
  pxg_write_file "$staging/services.tsv" "$PXG_SERVICES_HEADER$PX_NL$PXG_TSV"
  # Because Compose interpolates dollar signs, any unexpanded placeholder would silently evaluate to
  # an empty string at provision time. This post-write check inspects the rendered files on disk
  # after all values have passed grammar validation.
  for file in compose.yaml ports.generated.env topology.env services.tsv; do
    hit="$(grep -n '\$' "$staging/$file" | head -n 1)" || true
    if [ -n "$hit" ]; then
      px_die "$PX_EXIT_FAIL" "a placeholder survived the render in $file: $hit"
    fi
  done
  rm -rf "$target"
  mv "$staging" "$target" || px_die "$PX_EXIT_FAIL" "cannot move the render into $target"
}

## @description  Parses command-line flags, loads staged configuration, and renders the deployment.
## @return       Writes the deployment directory path (or the service table under --check) to stdout
##               and exits 0, or exits 1, 2, or 6 as documented in the usage text.
pxg_main() {
  local strict="" check=0 out="" scale target files=() sets=()
  while [ $# -gt 0 ]; do
    px_cli_common "$1" || case "$1" in
    --strict) strict=--strict ;;
    --class) px_cli_need_value "$@" && sets+=("PX_RUN_CLASS=$2") && shift ;;
    --cluster) px_cli_need_value "$@" && sets+=("PX_CLUSTER_ID=$2") && shift ;;
    --out) px_cli_need_value "$@" && out=$2 && shift ;;
    --config) px_cli_need_value "$@" && files+=("$2") && shift ;;
    -e | --set) px_cli_need_value "$@" && sets+=("$2") && shift ;;
    --scale)
      px_cli_need_value "$@"
      scale="$(pxg_scale_set "$2")" || exit "$?"
      sets+=("$scale")
      shift
      ;;
    --check) check=1 ;;
    *) px_usage_error "unknown argument $1" ;;
    esac
    shift
  done
  # Command-line overrides occupy the highest-precedence configuration stage and are applied before
  # the file loader runs.
  px_config_set_cli ${strict:+"$strict"} -- ${sets[@]+"${sets[@]}"}
  # Because the run class selects a configuration file path, any value outside the two supported
  # classes is rejected before the loader constructs a path from it.
  case "${PX_RUN_CLASS:-}" in
  '' | validation | measurement) ;;
  *)
    px_die "$PX_EXIT_USAGE" "unknown run class '$PX_RUN_CLASS'." \
      "The run classes are validation and measurement"
    ;;
  esac
  px_config_load ${strict:+"$strict"} -- ${files[@]+"${files[@]}"}
  pxg_configure

  if [ "$check" = 1 ]; then
    pxg_build
    printf '%s' "$PXG_TSV"
    return 0
  fi
  px_out_root >/dev/null
  target="$(px_out_resolve "${out:-deploy/$PX_CLUSTER_ID}")" || exit $?
  if [ "$target" = "$PX_OUT" ]; then
    px_die "$PX_EXIT_USAGE" "the deployment directory must be below PX_OUT, not PX_OUT itself"
  fi
  if px_is_dry_run; then
    pxg_build
    px_info "dry run: $PXG_SERVICES services, $PXG_MEM_TOTAL MiB, not written to $target"
    printf '%s\n' "$target"
    return 0
  fi
  # Plug-in render hooks write their outputs directly into the staging directory so that their
  # generated records move atomically into the final deployment directory alongside the render.
  pxg_stage "$target"
  pxg_plugins "$PXG_STAGING" "$target"
  pxg_build
  pxg_write "$target"
  px_info "rendered $PXG_SERVICES services for cluster $PX_CLUSTER_ID, class" \
    "$PX_RUN_CLASS: $PXG_MEM_TOTAL MiB of container limits, $((PXG_MEM_YARN + PXG_MEM_PHERF))" \
    "MiB of them on demand, into $target"
  printf '%s\n' "$target"
}

pxg_main "$@"
