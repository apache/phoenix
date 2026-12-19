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

# Find hot code with flamegraphs

When queries consume excessive RegionServer CPU and a server-side execution path (such as a scanner, filter, or expression) is being investigated or modified, CPU profiling identifies where on-CPU time is spent and what share of that time the target path accounts for before and after a change. This guide covers profiling every RegionServer, rendering CPU and allocation flamegraphs, and converting a stack frame into both a percentage share and an absolute on-CPU duration. To investigate thread wait times instead, see [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md); to run statistical replicates, see [A/B test a code or configuration change](ab-test-a-change.md). To follow single requests across the client and the servers, see [Trace a workload](trace-a-workload.md). Profile and trace in separate runs, because the samples of a traced run include the tracer overhead.

## What you need

- **Shape:** Use the default 3 DataNodes and 3 RegionServers with `--config dev/harness/docker/env/host-24g.env`. To route the entire execution path through one RegionServer, also pass `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1`. Use this one node shape only to isolate one code path, and not for stability or SLA claims. For 64 GiB hosts, see [running on the large host](harness-tools-and-bundles.md#running-on-the-large-host).
- **Run class:** Use `validation`, because CPU sampling does not require timing authority. Pass `--collect` explicitly.
- **Time:** Allow about 10 minutes per run including cluster bring-up and teardown (estimated), plus one image build per side for a before-and-after comparison.
- **Setup:** Follow the [hub](README.md) to configure `PATH` and `PX_OUT`, build an image, and confirm that only one cluster runs on the host.

Offline command outputs in this guide are captured from real runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until run on a host of that size.

## Run it

1. **Bring up the cluster and write the workload.** The open-loop Pherf scenario below runs a server-side aggregate query at 10 queries per second for 120 seconds (1200 operations total); replace the example query with the workload to profile:

   ```sh
   HOWTO="$PX_OUT/howto/flamegraphs"; mkdir -p "$HOWTO"
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env
   cat >"$HOWTO/flame.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.FLAME (
     K BIGINT NOT NULL PRIMARY KEY,
     AMOUNT INTEGER
   ) SALT_BUCKETS=6
   EOF
   cat >"$HOWTO/flame.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
   <datamodel name="howto_flame">
     <datamapping>
       <column><name>K</name><type>BIGINT</type><userDefined>true</userDefined>
         <dataSequence>SEQUENTIAL</dataSequence>
           <minValue>0</minValue><maxValue>1000000000</maxValue></column>
       <column><name>AMOUNT</name><type>INTEGER</type><userDefined>true</userDefined>
         <dataSequence>RANDOM</dataSequence>
           <minValue>1</minValue><maxValue>1000000</maxValue></column>
     </datamapping>
     <scenarios>
       <scenario tableName="PX_HOWTO.FLAME" rowCount="100000" name="howtoFlame">
         <coGeneration seed="11" blockSize="1000"/>
         <querySet concurrency="4" warmupExecutions="5">
           <openLoop arrival="POISSON" seed="11" lagPolicy="LATE">
             <stage durationMs="120000" rate="10"/>
           </openLoop>
           <query id="sum" statement="SELECT COUNT(*), SUM(AMOUNT) FROM PX_HOWTO.FLAME
             WHERE AMOUNT &gt; 500000"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   ```

   The two long `<column>` definitions are wrapped across lines between XML elements without changing the parsed data model. To use the one node shape, add `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1` to `px-cluster up`.

2. **Capture the profiles.** Run the workload with both the CPU/allocation profiler and JDK Flight Recorder (JFR) enabled across every RegionServer:

   ```sh
   RUN_A="$(px-run pherf --collect profile,jfr --targets regionserver -- \
     --scenario "$HOWTO/flame.xml" --schema "$HOWTO/flame.sql")"
   px-bundle verdicts "$RUN_A" collector.profile
   ```

   ```text
   ... INFO  px-run: run 20261129T101512Z-a71k ends at SKIP (exit 0, ok)
   collector.profile  PASS  none  3 artifacts, see metrics/index.tsv
   ```

   Each RegionServer writes a `profiles/regionserver-<index>.jfr` recording covering steady workload execution (`run` verb) rather than schema and data loading (`prepare`; see [The collectors](../bundle-format.md#the-collectors)). The `client` target is omitted because the Pherf JVM launches inside `run` after the collectors have already attached (see "Profile the Pherf client JVM" below).

3. **Render the flamegraphs.** There is no `px-bundle` subcommand for rendering flamegraphs. Instead, unpack `jfrconv` from the cached async-profiler 4.1 archive (matching `/opt/px-tools/async-profiler` inside the container) and run it directly on the host, including macOS, using the build JDK:

   ```sh
   B="$PX_OUT/build/phoenix/build.tsv"
   JH="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")"
   AP="$PX_OUT/tools/async-profiler"; mkdir -p "$AP"
   tar -xzf "$PX_OUT"/dist/async-profiler-4.1-linux-*.tar.gz -C "$AP" --strip-components=1
   flames() {
     for p in "$1"/profiles/regionserver-*.jfr; do
       i="${1##*/}-$(basename "$p" .jfr)"
       JAVA_HOME="$JH" "$AP/bin/jfrconv" --cpu --title "$i cpu" "$p" "$HOWTO/$i-cpu.html"
       JAVA_HOME="$JH" "$AP/bin/jfrconv" --alloc --total --title "$i alloc" "$p" \
         "$HOWTO/$i-alloc.html"
     done
   }
   share() {
     for p in "$1"/profiles/regionserver-*.jfr; do
       c="$HOWTO/${1##*/}-$(basename "$p" .jfr).collapsed"
       JAVA_HOME="$JH" "$AP/bin/jfrconv" --cpu -o collapsed "$p" "$c" >/dev/null
       awk -v i="$(basename "$p" .jfr)" -v re="$2" '{ n += $NF } $0 ~ re { m += $NF }
         END { printf "%s\t%d\t%d\t%.1f%%\t%.1f s\n", i, m, n, n ? 100 * m / n : 0,
           m * 0.007919 }' "$c"
     done | awk -F '\t' '{ print; m += $2; n += $3 }
       END { printf "total\t%d\t%d\t%.1f%%\t%.1f s\n", m, n, n ? 100 * m / n : 0, m * 0.007919 }'
   }
   flames "$RUN_A"
   ```

   ```text
   Converting regionserver-0.jfr -> 20261129T101512Z-a71k-regionserver-0-cpu.html # 0.071 s
   Converting regionserver-0.jfr -> 20261129T101512Z-a71k-regionserver-0-alloc.html # 0.052 s
   ...
   ```

   The long command lines inside `flames` and `share` are wrapped for display, and the block can be pasted and run as shown. Open each RegionServer's `-cpu.html` and `-alloc.html` file in a web browser (`--total` weights the allocation flamegraph by total allocated bytes). In a new shell session, redefine `HOWTO`, this helper block, and `RUN_A`.

4. **Put a number on one frame.** The `share` function counts all CPU samples whose full stack traces match a regular expression:

   ```sh
   share "$RUN_A" UngroupedAggregateRegionScanner
   ```

   ```text
   regionserver-0  1012  2398  42.2%  8.0 s
   regionserver-1  987   2310  42.7%  7.8 s
   regionserver-2  1046  2455  42.6%  8.3 s
   total           3045  7163  42.5%  24.1 s
   ```

   The columns report the RegionServer instance, matching samples, total samples, percentage share, and matching on-CPU duration (samples multiplied by the 7.919 ms sampling interval). In this workload, `UngroupedAggregateRegionScanner` is the Phoenix coprocessor scanner executing the server-side aggregate. Match unqualified class or method names rather than dotted package names, because collapsed stack traces separate packages with forward slashes (`org/apache/phoenix/coprocessor/...`) and append frame-type suffixes such as `_[j]`.

5. **Compare before and after a change.** Build a separate container image for each version of the code (see [A/B test a code or configuration change](ab-test-a-change.md)), capture profiles for both runs, and compare their per-operation CPU cost:

   ```sh
   px-cluster build --tree "$HOME/phoenix-before" -e PX_IMAGE_TAG=px-harness:flame-before
   px-cluster build -e PX_IMAGE_TAG=px-harness:flame-after
   SHAPE=()
   side() {
     px-cluster up --class validation --config dev/harness/docker/env/host-24g.env "${SHAPE[@]}" \
       -e PX_IMAGE_TAG="$1" >&2 || return
     px-run pherf --collect profile,jfr --targets regionserver -- \
       --scenario "$HOWTO/flame.xml" --schema "$HOWTO/flame.sql"; rc=$?
     px-cluster down >&2
     return "$rc"
   }
   px-cluster down
   RUN_A="$(side px-harness:flame-before)"; RUN_B="$(side px-harness:flame-after)"
   for r in "$RUN_A" "$RUN_B"; do
     ops="$(px-bundle metrics "$r" steady@pherf pherf.operations | cut -f 3)"
     share "$r" UngroupedAggregateRegionScanner |
       awk -F '\t' -v r="${r##*/}" -v ops="$ops" '$1 == "total" {
         printf "%s\t%s\t%s\t%.2f ms per operation\n", r, $4, $5, $2 * 7.919 / ops }'
   done
   flames "$RUN_B"
   ```

   ```text
   20261129T103420Z-k31p  42.5%  24.1 s  20.09 ms per operation
   20261129T105102Z-9w1d  32.4%  15.7 s  13.11 ms per operation
   ```

   To use the one node shape, set `SHAPE=(-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1)` before the two calls, so both runs share the same sizing digest. The initial `px-cluster down` stops the cluster from step 1, and each call to `side` tears down its own cluster upon completion. For a configuration or schema change rather than a code change, reuse a single image and vary only the setting or schema file.

## Read the answer

- **Reading a flamegraph:** The horizontal x-axis is sorted alphabetically rather than chronologically. Each frame's width represents its share of total on-CPU samples passing through that call path, with stack roots at the bottom and active on-CPU execution at the top edge. Hovering over a frame displays `N samples, P%`, clicking zooms into that subtree, and searching (or passing `--highlight REGEX`) reports `Matched: N%` (matching the calculation in `share`). Frame colors indicate the execution layer: green for Java (aqua for inlined methods), yellow for JVM internals (GC and JIT), red for native code, and orange for kernel frames (available with perf events only).
- **Across RegionServers:** Comparable frame widths and sample totals across RegionServers indicate balanced load, while a single server with disproportionately high sample counts points to a hotspot.
- **Server and allocation views:** These RegionServer flamegraphs capture server-side Phoenix execution (coprocessor scanners, filters, and index maintenance) alongside HBase internals; client-side Phoenix work (query compilation and result merging) runs inside the Pherf JVM (see "Profile the Pherf client JVM"). In `-alloc.html`, frame width represents the volume of sampled allocated bytes beneath a frame and leaf frames identify allocated classes; heavy allocation also shows up as G1 garbage collection frames in the CPU flamegraphs.
- **Decision rule:**
  - If both the percentage share and milliseconds per operation fall, CPU work along that path has decreased; confirm the end-to-end latency effect with [A/B test a code or configuration change](ab-test-a-change.md).
  - If the share falls while milliseconds per operation stay flat, another code path grew; compare the before and after flamegraphs to locate the frames that widened.
  - If the difference is smaller than roughly 2 percentage points of share or 10% of milliseconds per operation, treat the change as sampling noise and run additional [replicates](measurement-protocol.md#replicates).
  - If the target path accounts for only a few percent of samples, CPU work on that path is not the bottleneck; investigate waits or RPC and write costs with [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md) or [Quantify what a change costs and where the cost goes](quantify-the-cost-of-a-change.md).

## What the profiler sees

```sh
"$JH/bin/jfr" print --events jdk.ActiveSetting "$RUN_A/profiles/regionserver-0.jfr" |
  grep -A1 'name = "engine"'
```

```text
  name = "engine"
  value = "ctimer"
```

The profile collector requests `cpu` sampling mode, which uses perf events when permitted and falls back to `ctimer` otherwise. Because containers run without elevated kernel privileges, expect `ctimer` on both Docker Desktop and native Linux hosts (including the large host) unless the container engine is configured to allow perf events. Because `ctimer` omits kernel frames (`writev`, libc, `[vdso]`), compare only runs that used the same sampling `engine`. CPU profiles record on-CPU execution time only (off-CPU waits take no samples, and `jfrconv --wall` produces empty output). To inspect blocking, run `jfrconv --lock --total` on `"$RUN_A/jfr/regionserver-0.jfr"` to plot cumulative time threads spent parked or blocked for longer than 10 ms, ignoring idle pool threads.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `collector.profile ADVISORY ... the tool is absent in regionserver-0` | The container image was built without async-profiler. | Rebuild the image with `px-cluster build`; `PX_DIST_ARTIFACTS` includes async-profiler by default. |
| `collector.profile SKIP ... no JVM or no such instance in client-0` | Collection targeted only the client container, whose JVM starts after collection attaches. | Target `regionserver` for standard runs, or use the client Variant below to profile the client JVM. |
| `tar` finds no `async-profiler-4.1-linux-*.tar.gz` | The distribution archive cache under `$PX_OUT/dist` is missing. | Run `px-cluster build` to fetch the archive again; any async-profiler 4.1 `jfrconv` binary works identically. |
| `No JDK found. Set JAVA_HOME ...` | The `JH` variable is empty because no build record is present. | Run `px-cluster build` to create the build record, or set `JH` to a local JDK 17 home directory. |
| one RegionServer shows almost no samples of the path | That RegionServer serves very few of the queried table's regions. | Read the aggregated `total` row, or run the one node shape to consolidate regions onto one server. |
| the frame you expect never matches | The search pattern uses a dotted package name, while collapsed stacks use forward slashes. | Match the unqualified class or method name instead. |

To troubleshoot non-zero exit codes, see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run). When free host memory falls below 1024 MiB, the host monitor tears down the cluster (exit code 3, recorded in `breach.tsv`), so close memory-heavy applications before running.

## Automate it

- Verify that `px-run` exits 0 (see [exit codes](harness-tools-and-bundles.md#exit-codes)), that `px-bundle verdicts "$RUN" collector.profile` reports `PASS` with one artifact per RegionServer (an `ADVISORY` verdict means a target failed even though the run exited 0), and that both compared runs used the same sampling `engine`.
- Column 4 of the `total` row from `share` reports the percentage share, column 5 reports total on-CPU seconds, and step 5 prints milliseconds per operation for comparison. Use flamegraphs to attribute a CPU change while relying on `px-bundle analyze` to gate end-to-end latency (see [Let an agent validate its own change](agent-driven-performance-validation.md)).

## Variants

### Profile any workload by hand

To profile across several consecutive runs or capture a workload executed outside `px-run`, bracket the execution with `px-collect` (using `--duration` to bound the collection window):

```sh
MAN="$(px-collect start --collect profile,jfr --targets regionserver --duration 600)"
px-run pherf -- --scenario "$HOWTO/flame.xml" --schema "$HOWTO/flame.sql" >/dev/null
px-collect stop
flames "$MAN"
```

Run these commands against an active validation cluster (as after step 1); the resulting `$MAN/profiles/` directory feeds directly into `flames` and `share`.

### Profile the Pherf client JVM

When started with the profiler agent, each `client-0` JVM writes its own profile file on exit, and the largest file corresponds to the Pherf workload JVM:

```sh
px-cluster down
lib=/opt/px-tools/async-profiler/lib/libasyncProfiler.so
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env \
  -e PX_CLIENT_JVM_OPTS="-agentpath:$lib=start,event=cpu,interval=7919us,file=/tmp/px-client-%p.jfr"
px-run pherf -- --scenario "$HOWTO/flame.xml" --schema "$HOWTO/flame.sql" >/dev/null
f="$(px-cluster exec client 0 -- sh -c 'ls -S /tmp/px-client-*.jfr | head -1' </dev/null)"
px-cluster exec client 0 -- cat "$f" </dev/null >"$HOWTO/client-0.jfr"
JAVA_HOME="$JH" "$AP/bin/jfrconv" --cpu --title "client-0 cpu" "$HOWTO/client-0.jfr" \
  "$HOWTO/client-0-cpu.html"
```

Redirecting standard input from `</dev/null` prevents Docker Compose from allocating a TTY that would corrupt the binary file. When finished, stop the cluster and remove the temporary image tags:

```sh
px-cluster down
docker image rm px-harness:flame-before px-harness:flame-after
```
