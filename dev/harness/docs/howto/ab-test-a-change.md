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

# A/B test a code or configuration change

A code patch, refactor, or configuration change can shift query or mutation latency. The harness runs the same deterministic workload against both baseline and candidate builds across interleaved replicates on fresh clusters, and `px-bundle analyze` determines whether any latency difference is statistically significant, how large it is, and in which direction it moves. To verify basic functionality first, see [Smoke test a change](smoke-test-a-change.md); once an A/B test confirms a latency shift, see [Quantify the cost of a change](quantify-the-cost-of-a-change.md) or [Root-cause a latency miss](root-cause-a-latency-miss.md) to isolate where time is spent.

## What you need

- **Topology:** Default 3 DataNodes and 3 RegionServers with either host file. Run both sides with the same shape and the same host file so all replicates share one sizing digest.
- **Run class:** Use `validation` to rehearse and check direction, and `measurement` on a quiet host to produce an authoritative result.
- **Time and disk (estimates):** About 8 minutes per image build and 4 minutes per replicate with `host-24g.env`. Three sets of `N` replicates (baseline, candidate, and an A/A baseline) take roughly 40 minutes (`N=3`) or 60 minutes (`N=5`), and each custom image uses 2 to 3 GB for its own layers.
- **Setup:** `git`, `jq`, and the shared setup from the [hub](README.md). From the checkout root:

```sh
export HOWTO="$PX_OUT/howto/ab" E="$PWD/dev/harness/docker/env"; mkdir -p "$HOWTO"
```

Offline command outputs in this guide are captured from real runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until run on a host of that size.

## Run it

**1. State the question.** Fix one primary metric, one baseline (the commit before the change, or the same build without the configuration override), and evaluate against the analyzer's fixed 10% threshold across multiple replicates (a single run per side cannot separate signal from run-to-run variance; see [replicates](measurement-protocol.md#replicates)). The primary metric is usually the response-time p99 (`response:<scenario>:<query>`, `p99Us`) for the operation affected by the change. Response time includes client-side queueing and reflects end-to-end latency, while `query:` keys measure service time alone (see [service time and response time](load-and-latency-concepts.md#service-time-and-response-time)).

**2. Pick the workload.** Reuse an existing scenario if it exercises the modified code path; it should use [co-generation](../../../../phoenix-pherf/docs/howto/04-co-generation.md) for exact row counts, open-loop `lagPolicy="LATE"` with no lag limit, and a warmup phase. Otherwise, use the 10,000-row table below with point lookups at 100/s for 30 s on 4 workers after 50 warmup executions (well within the default client heap). Confirm that the chosen queries exercise the changed code path; see [scenario authoring](../../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md):

```sh
cat >"$HOWTO/ab_schema.sql" <<'EOF'
CREATE TABLE IF NOT EXISTS PX_HOWTO.AB (
  K1 BIGINT NOT NULL PRIMARY KEY,
  V VARCHAR
)
EOF
cat >"$HOWTO/ab.xml" <<'EOF'
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<datamodel name="howto_ab">
  <datamapping>
    <column>
      <type>BIGINT</type>
      <userDefined>true</userDefined>
      <dataSequence>SEQUENTIAL</dataSequence>
      <minValue>0</minValue>
      <maxValue>1000000000000</maxValue>
      <name>K1</name>
    </column>
    <column>
      <type>VARCHAR</type>
      <userDefined>true</userDefined>
      <dataSequence>RANDOM</dataSequence>
      <length>32</length>
      <name>V</name>
    </column>
  </datamapping>
  <scenarios>
    <scenario tableName="PX_HOWTO.AB" rowCount="10000" name="ab">
      <coGeneration seed="12"/>
      <querySet concurrency="4" warmupExecutions="50">
        <openLoop arrival="UNIFORM" lagPolicy="LATE">
          <stage durationMs="30000" rate="100"/>
        </openLoop>
        <query id="get" statement="SELECT V FROM PX_HOWTO.AB WHERE K1 = [K1]"/>
      </querySet>
    </scenario>
  </scenarios>
</datamodel>
EOF
```

**3. Build both sides.** Check out the baseline commit, branch, or tag (replacing `BASELINE`) in a second git worktree and build each tree into its own image tag. Build the baseline first so that `$PX_OUT/build/phoenix/build.tsv` leaves `px-bundle analyze` using the candidate's JDK and class path:

```sh
git worktree add "$HOME/phoenix-baseline" BASELINE
px-cluster build -e PX_IMAGE_TAG=px-harness:ab-baseline --tree "$HOME/phoenix-baseline"
px-cluster build -e PX_IMAGE_TAG=px-harness:ab-candidate
```

```text
... INFO  px-cluster: built the image px-harness:ab-baseline
... INFO  px-cluster: built the image px-harness:ab-candidate
```

Invoke the current checkout's harness for both builds and vary only `--tree`, so the two images differ only in their Phoenix JARs. Distinct tags are required because the default `PX_IMAGE_TAG` (`px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6`) depends only on the version set, so a second build without `-e PX_IMAGE_TAG=...` overwrites the first.

For a configuration A/B test, build once, use the same image on both sides, and pass the setting only to the candidate cluster in step 4 after checking how it resolves:

```sh
px-cluster config PX_RS_JDK -e PX_RS_JDK=21
```

```text
PX_RS_JDK  21  cli
```

Changing a role JDK or `-e PX_RS_JVM_OPTS=...` preserves sizing digest `a0e42d703242fa51`. Changing `-e PX_HBASE_BLOCKCACHE_SIZE=0.40` (digest `588e8be31881380d`), any memory, heap, or node count setting, or the host file on one side caps the result at `ADVISORY` (`the replicates ran different sizings`). Put table properties in a candidate schema file (as `fleet-ab.suite` does for `UPDATE_CACHE_FREQUENCY`), and use a [conf-overlay](../PLUGINS.md#conf-overlay) plug-in for HBase properties that have no `PX_*` variable.

**4. Write the side helper.** Store the shared cluster shape in one file so changes to the run class, replicate count, or host file apply identically to both sides and can be reused by `git bisect`:

```sh
cat >"$HOWTO/side.sh" <<'EOF'
# The shape that both sides share: edit it here, never for one side only.
CLASS=validation N=3
UP=(--class "$CLASS" --config "$E/host-24g.env")
WORKLOAD=(--scenario "$HOWTO/ab.xml" --schema "$HOWTO/ab_schema.sql")
SETS="$HOWTO/$CLASS"
# side SET IMAGE [-e NAME=VALUE...]: one replicate on a fresh cluster, kept in $SETS/SET.
side() {
  local set=$1 image=$2 run rc=0
  shift 2
  px-cluster up "${UP[@]}" -e PX_IMAGE_TAG="$image" "$@" || return
  run="$(px-run pherf -- "${WORKLOAD[@]}")" || rc=$?
  [ "$rc" != 0 ] || { mkdir -p "$SETS/$set" && cp -R "$run" "$SETS/$set/"; }
  px-cluster down
  [ "$rc" = 0 ] || echo "side $set: run not kept (exit $rc)" >&2
  return "$rc"
}
EOF
. "$HOWTO/side.sh"
```

Starting a fresh cluster per replicate captures bring-up variance, region placement across the three RegionServers, and cold JVM startup inside the confidence interval, while each run reloads and drops its table. Only runs exiting 0 are copied into the set, because the analyzer refuses bundles whose result is `ERROR`. Sets are kept under `$HOWTO/<class>/` because the analyzer refuses mixed classes (exit 2). Add shared settings to `UP`, such as `-e PX_RS_COUNT=5`, so that both sides get them.

**5. Run interleaved replicates, with an A/A set.** Each iteration runs baseline, candidate, and a second baseline to spread host drift across sides and measure the noise floor (`N=3` to rehearse, `N=5` for a gate):

```sh
for i in $(seq 1 "$N"); do
  side baseline px-harness:ab-baseline
  side candidate px-harness:ab-candidate
  side baseline2 px-harness:ab-baseline
done
for d in baseline candidate baseline2; do echo "$d $(ls "$SETS/$d" | wc -l)"; done
```

```text
... INFO  px-run: run 20261129T091204Z-3a19 ends at SKIP (exit 0, ok)
...
baseline 3
candidate 3
baseline2 3
```

Each set needs `N` replicates; re-run `side <set> <image>` if a set is short. In a configuration A/B test, image IDs match by design, so verify the configuration difference via the JDK column of `cluster/services.tsv` (expecting `9 21`) in place of step 6's image check:

```sh
side cfg-base px-harness:ab-candidate       # in the loop, with cfg-base2 as the A/A
side cfg-cand px-harness:ab-candidate -e PX_RS_JDK=21
awk -F '\t' '$2 == "regionserver" { print $9 }' "$SETS"/cfg-cand/*/cluster/services.tsv |
  sort | uniq -c
```

**6. Check that only your change differs.** Inspect `cluster/images.tsv` (`role index image_ref image_id`) and the sizing digest in `cluster/topology.env` (see [the bundle format](../bundle-format.md)):

```sh
for d in baseline candidate baseline2; do
  echo "$d $(awk -F '\t' 'FNR > 1 { print $3, $4 }' "$SETS/$d"/*/cluster/images.tsv | sort -u)"
done
grep -h '^PX_SIZING_DIGEST=' "$SETS"/{baseline,candidate,baseline2}/*/cluster/topology.env |
  sort | uniq -c
```

```text
baseline px-harness:ab-baseline sha256:5d0c41e98a7f...
candidate px-harness:ab-candidate sha256:b37e2a9c06d4...
baseline2 px-harness:ab-baseline sha256:5d0c41e98a7f...
   9 PX_SIZING_DIGEST=a0e42d703242fa51
```

Each set should show a single tag and `image_id` (with `candidate` differing from `baseline`), and all 9 replicates should share one digest.

**7. Compare.** Inspect the A/A comparison first to establish the noise floor, then inspect the A/B comparison:

```sh
report() { awk -F '\t' '$1 == "result" { print $4 }' "$1"; }
p99() { jq -r '.comparisons[] | select(.metric == "p99Us") |
  [.operation, .metric, .deltaPct, .ciLowPct, .ciHighPct, .outcome] | @tsv' "$(report "$1")"; }
px-bundle analyze "$SETS/baseline" "$SETS/baseline2" | tee "$SETS/aa.tsv"; p99 "$SETS/aa.tsv"
px-bundle analyze "$SETS/baseline" "$SETS/candidate" | tee "$SETS/ab.tsv"; p99 "$SETS/ab.tsv"
```

```text
pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    PASS  duration  pherf  9 metric(s) compared, no regression, 0
improvement(s)
result  PASS  0  .../analysis/20261129T095102Z-2a16/RESULTS/ANALYSIS_20261129T095102Z-2a16.json
query:ab:get     p99Us  2.4875621890547266  -10.506292069066433  13.169446883230904  unchanged
response:ab:get  p99Us  2.0937188434695915  -8.898305084745763   12.73678963110668   unchanged
pherf.analysis.count_parity  PASS      count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    ADVISORY  duration  pherf  2 regression(s) of 9 metric(s); worst:
  response:ab:get steady p99Us +18.6% [+13.4%, +27.4%];
  timing is not authoritative: run class validation
result  ADVISORY  0  .../analysis/20261129T095120Z-kd1i/RESULTS/ANALYSIS_20261129T095120Z-kd1i.json
query:ab:get     p99Us  16.93548387096774  10.32258064516129   24.838709677419356  regression
response:ab:get  p99Us  18.6046511627907   13.395348837209303  27.441860465116278  regression
```

The `pherf.analysis.regression` rows are single lines wrapped here for display.

The output rows report `count_parity` (confirming that replicates within each set performed identical work), `regression` (the timing verdict), and `result SEVERITY CODE REPORT` (including the JSON report path). In this example, the A/A comparison shows no regression, and its p99 confidence interval (response -8.9% to +12.7%) defines the noise floor. In the A/B comparison, both p99 metrics regressed by 17% to 19%, and the response p99 lower bound (+13.4%) clears the A/A upper bound (+12.7%). The row is `ADVISORY` (exit 0) because `validation` timing is not authoritative, so this result is a lead to proceed to step 8. Under an open-loop schedule, `run opsPerSec` remains at the offered rate as long as the cluster keeps up, so a slowdown appears in latency first (see [Find the throughput limit](find-the-throughput-limit.md)).

Because `count_parity` checks consistency within each set rather than across sets, confirm that both sides completed the same steady-state operations and row counts (a mismatch indicates a behavioral change):

```sh
jq -r '.sets[] | .role as $r | .counts[] | select(.phase == "steady") |
  [$r, .operation, .metric, .values[0]] | @tsv' "$(report "$SETS/ab.tsv")"
```

```text
baseline   query:ab:get     count  3000
baseline   query:ab:get     rows   3000
baseline   response:ab:get  count  3000
candidate  query:ab:get     count  3000
candidate  query:ab:get     rows   3000
candidate  response:ab:get  count  3000
```

**8. Make it authoritative.** Set `CLASS=measurement N=5` in `side.sh`, source it again, and repeat steps 5 through 7 (storing sets under `$HOWTO/measurement/`):

```sh
px-bundle analyze "$SETS/baseline" "$SETS/candidate" | tee "$SETS/ab.tsv"
jq -c '{timingAuthoritative, result}' "$(report "$SETS/ab.tsv")"
```

```text
pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    FAIL  duration  pherf  2 regression(s) of 9 metric(s); worst:
  response:ab:get steady p99Us +17.1% [+13.8%, +21.0%]
result  FAIL  1  .../analysis/20261129T143355Z-p41c/RESULTS/ANALYSIS_20261129T143355Z-p41c.json
... ERROR px-bundle: the analyzer exited 67, its log is
  .../analysis/20261129T143355Z-p41c/analyze.log
... ERROR px-bundle: analyze ends (exit 1, failure)
{"timingAuthoritative":true,"result":"FAIL"}
```

The `pherf.analysis.regression` row and the analyzer `ERROR` line are single lines wrapped here for display.

The `measurement` class starts the six collectors of `all` and enforces a quiet-host gate that waits up to 300 s before exiting 4 (see [the authority rule](measurement-protocol.md#the-authority-rule)). Close applications that use much memory before starting. With `host-24g.env`, preflight (`px-cluster up --class measurement --config "$E/host-24g.env" --dry-run`) leaves 4289 MiB spare, and the host monitor tears down the cluster if free host memory drops below 1024 MiB (exit 3, `breach.tsv`). Include the cluster shape and run parameters when reporting a result (for example, "+17% response p99, host-24g 3/3 measurement, N=5, A/A clean"). For the large host (`--config "$E/host-48g.env"`, with 4352 MiB RegionServer heaps, estimated until run on that host), execute both sides on the large host and copy the bundles back (see [running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)).

## Read the answer

| You see | It means | Next |
|---|---|---|
| `count_parity` FAIL (exit 1) | Replicates within one set performed different work (a lost row, dropped arrival, or stopped worker). | Investigate the mismatch; latency comparisons are invalid until counts match. |
| Steady counts differ between the sets (step 7) | The candidate changed what the workload does. | Investigate as a functional change; see [Smoke test a change](smoke-test-a-change.md). |
| `regression` FAIL (exit 1, measurement) | A statistically significant regression larger than 10% on the named metric. | [Find the commit](#find-the-commit-that-caused-it), then [Quantify the cost of a change](quantify-the-cost-of-a-change.md) or [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md). |
| `regression` ADVISORY (exit 0) | Directional evidence of a regression without timing authority; the detail text names the reason. | Address the reason: `measurement` class, quiet host, one sizing digest, and at least 3 replicates. |
| PASS, with the chosen metric `unchanged` and `ciHighPct` below +10 | No regression larger than 10% (within the equivalence band). | Proceed; effects smaller than 10% are below the analyzer's threshold. |
| PASS, but `ciHighPct` at or above +10 | Inconclusive because variance masks potential regressions. | Increase to `N=5`, lengthen the stage, or run on a quieter host. |
| Improvements, no regression | The candidate is faster by more than 10%. | Confirm with sides swapped (pass candidate first to `analyze`). |
| `result ERROR 2` | The analyzer rejected the input sets. | See [If it goes wrong](#if-it-goes-wrong). |

## Find the commit that caused it

When a candidate branch contains multiple commits and the `measurement` A/B test fails, use `git bisect run` to locate the first regressing commit via the `px-bundle analyze` exit code (0 for good, 1 for bad, 125 to skip):

```sh
cat >"$HOWTO/bisect.sh" <<'EOF'
#!/usr/bin/env bash
# git bisect run predicate: exit 0 good, 1 bad, 125 skip this commit.
tree=$1
. "$HOWTO/side.sh"
step="step-$(git -C "$tree" rev-parse --short HEAD)"
px-cluster build -e PX_IMAGE_TAG=px-harness:ab-bisect --tree "$tree" || exit 125
for i in $(seq 1 "$N"); do side "$step" px-harness:ab-bisect || exit 125; done
px-bundle analyze "$SETS/baseline" "$SETS/$step" | tee "$SETS/$step.tsv"
case ${PIPESTATUS[0]} in 0) exit 0 ;; 1) exit 1 ;; *) exit 125 ;; esac
EOF
chmod +x "$HOWTO/bisect.sh"
git -C "$HOME/phoenix-baseline" bisect start CANDIDATE BASELINE
git -C "$HOME/phoenix-baseline" bisect run "$HOWTO/bisect.sh" "$HOME/phoenix-baseline"
git -C "$HOME/phoenix-baseline" bisect reset
```

```text
Bisecting: 3 revisions left to test after this (roughly 2 steps)
pherf.analysis.regression  PASS  duration  pherf  9 metric(s) compared, no regression, 0
improvement(s)
pherf.analysis.regression  FAIL  duration  pherf  2 regression(s) of 9 metric(s); worst:
  response:ab:get steady p99Us +16.8% [+12.9%, +20.7%]
<commit> is the first bad commit
```

The two `pherf.analysis.regression` rows are single lines wrapped here for display.

Use `CLASS=measurement` in `side.sh` with the `baseline` set from step 8 (`validation` exits 0 on timing regressions, and mixed classes exit 2). `CANDIDATE` and `BASELINE` must be committed revisions; `git bisect` checks out commits in the baseline worktree while `PATH` keeps using the current checkout's harness. Each step's `px-cluster build` rewrites the build record, so the analyzer runs with the Pherf version of the commit under test. Commits that fail to build or fail to produce valid replicates exit 125 and are skipped. Afterwards, rebuild the candidate (`px-cluster build -e PX_IMAGE_TAG=px-harness:ab-candidate`) before running further analysis, since the build record now points to the last bisect step. Each step takes roughly 25 minutes (one build plus `N` measurement replicates), and a range of `C` commits requires about `log2(C)` steps. Check the `.tsv` output for the first bad commit, because exit 1 can also reflect an analyzer failure.

## Variants

### A version matrix

Compare HBase release lines or JDK versions across a suite of three replicates of the step 2 workload (see [the version matrix](../../README.md#the-version-matrix)):

```sh
{ printf 'suite: ab\ndescription: Three replicates of the A/B workload\n'
  printf 'class: validation\ntimeout: 900\n'
  for r in 1 2 3; do
    printf '\ntest: r%s\n  name: Co-generated point lookups, replicate %s\n' "$r" "$r"
    printf '  driver: pherf\n  args: --scenario ab.xml --schema ab_schema.sql\n'
  done; } >"$HOWTO/ab.suite"
printf 'PX_PHOENIX_HBASE_PROFILE=2.6\n' >"$HOWTO/set-2.6.env"
printf 'PX_PHOENIX_HBASE_PROFILE=2.5\n' >"$HOWTO/set-2.5.env"
px-suite "$HOWTO/ab.suite" --dry-run
px-cluster matrix "$HOWTO/ab.suite" "$HOWTO/set-2.6.env" "$HOWTO/set-2.5.env" \
  --class validation --config "$E/host-24g.env" | tee "$HOWTO/matrix.tsv"
for n in 1 2; do
  s="$(awk -F '\t' -v n="$n" '$1 == n { print $7 }' "$HOWTO/matrix.tsv")"
  mkdir -p "$HOWTO/set$n"
  awk -F '\t' '$7 != "" && $3 != "ERROR" { print $7 }' "$PX_OUT/sessions/$s/results.tsv" |
    while read -r b; do ln -s "$b" "$HOWTO/set$n/${b##*/}"; done
done
px-bundle analyze "$HOWTO/set1" "$HOWTO/set2"
```

```text
... INFO  px-suite: dry run of ab, 3 of 3 tests selected
1  r1  Co-generated point lookups, replicate 1  driver  pherf  validation    900
2  r2  Co-generated point lookups, replicate 2  driver  pherf  validation    900
3  r3  Co-generated point lookups, replicate 3  driver  pherf  validation    900
1  .../howto/ab/set-2.6.env  2.6  2.6.7   3.4.3  PX_BUILD_JDK=17  20261129T160410Z-4m1n-1  down  0
2  .../howto/ab/set-2.5.env  2.5  2.5.16  3.4.3  PX_BUILD_JDK=17  20261129T160410Z-4m1n-2  down  0
result  SKIP  0  .../phoenix-harness/matrix/20261129T160410Z-4m1n
pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    PASS  duration  pherf  9 metric(s) compared, no regression, 0
improvement(s)
result  PASS  0  .../analysis/20261129T165802Z-e819/RESULTS/ANALYSIS_20261129T165802Z-e819.json
```

The `pherf.analysis.regression` row is a single line wrapped here for display. `px-cluster matrix` reads each version-set file before `--config`, rebuilds Phoenix per set (about 8 minutes, overwriting `target/`), runs on one kept cluster per set (so confirm any `FAIL` on fresh clusters), and exits 0 or with the first failing code. Because the set directories contain symlinks, archive copies of the bundles if retaining results for a report.

### A fleet A/B

When one client cannot drive enough load, `fleet-ab.suite` compares `UPDATE_CACHE_FREQUENCY` 60000 against 0 on merged fleet histograms (`a1 b1 a2 b2 a3 b3`, where plans differ only in schema; see [the fleet tier](harness-tools-and-bundles.md#the-fleet-tier)). Build the fleet image with `px-cluster build -e PX_PHERF=1`. Both sides run in the same session, so they share one sizing. With `host-24g.env`, the cluster and the tier of two agents total 19712 MiB, and preflight admits them on Compose with 193 MiB spare. On the large host, pass `--config "$E/host-48g.env"` instead, and up to four agents with `-e PX_PHERF_AGENT_COUNT=4` (42752 MiB, estimated):

```sh
px-pherf run fleet-ab --class measurement --config "$E/host-24g.env" |
  tee "$HOWTO/fleet-ab.tsv"
for s in a b; do
  mkdir -p "$HOWTO/fleet-$s"
  awk -F '\t' -v s="$s" '$2 ~ "^" s "[0-9]$" { print $7 }' "$HOWTO/fleet-ab.tsv" |
    while read -r b; do cp -R "$b" "$HOWTO/fleet-$s/"; done
done
px-bundle analyze "$HOWTO/fleet-a" "$HOWTO/fleet-b"
```

```text
1  a1  SKIP  0  131042  the verdicts of this test reach SKIP  .../runs/20261129T170212Z-eu13
2  b1  SKIP  0  130871  the verdicts of this test reach SKIP  .../runs/20261129T170423Z-l11b
...
result  SKIP  0  .../phoenix-harness/sessions/20261129T170150Z-q7x1
pherf.analysis.count_parity  PASS  count     pherf  6 count key(s) equal in 2 set(s)
pherf.analysis.regression    FAIL  duration  pherf  3 regression(s) of 9 metric(s); worst:
  query:px_fleet:lookup steady p50Us +33.8% [+24.9%, +37.6%]
result  FAIL  1  .../analysis/20261129T172015Z-nx19/RESULTS/ANALYSIS_20261129T172015Z-nx19.json
```

The `pherf.analysis.regression` row is a single line wrapped here for display.

`px-pherf run` tears down the cluster it started. For an A/A baseline, run the suite a second time, analyze `fleet-a` against `fleet-a2`, and compare each A/B confidence interval with the A/A interval for the same key. Because `PX_PHERF_IMAGE_TAG` (`px-pherf:hbase-2.6.7-profile-2.6`) is independent of `PX_IMAGE_TAG`, a two-build fleet A/B test also requires a distinct `-e PX_PHERF_IMAGE_TAG=...` per build.

### A noisy neighbour

Starting from the `light` scenario and `$ZK` under "Run a tenant load profile" in [Generate Phoenix types, documents and tenant workloads](../../../../phoenix-pherf/docs/howto/05-types-and-multi-tenant.md), add its `heavy` scenario to `mt.xml` and run the commands below from the directory where Pherf writes `RESULTS_HDR`:

```sh
MT=(-z "$ZK" -mt -schemaFile "$HOWTO/mt.sql" -scenarioFile "$HOWTO/mt.xml")
pherf "${MT[@]}" -scenarioName light -label mt-warm 2>"$HOWTO/mt-warm.log"
for r in 1 2 3; do
  pherf "${MT[@]}" -scenarioName light -label "mtA$r" 2>"$HOWTO/mtA$r.log" || break
  pherf "${MT[@]}" -label "mtB$r" 2>"$HOWTO/mtB$r.log" || break
  mkdir -p "$HOWTO/sets/A/r$r" "$HOWTO/sets/B/r$r"
  cp RESULTS_HDR/*_mtA"$r"[._]* "$HOWTO/sets/A/r$r/"
  cp RESULTS_HDR/*_mtB"$r"[._]* "$HOWTO/sets/B/r$r/"
done
pherf -analyze "$HOWTO/sets/A" "$HOWTO/sets/B" -label mtAB >mtAB.out 2>/dev/null
grep -E '^(pherf|Analysis)' mtAB.out
```

```text
pherf.analysis.count_parity  ADVISORY  count  pherf  8 rule-based key(s) differ, which is advisory;
  first: baseline operation:light:count steady count: r1=2951 r2=2939 r3=2960
pherf.analysis.regression  ADVISORY  duration  pherf  10 regression(s) of 13 metric(s); worst:
  operation:light:page steady p99Us +44.7% [+38.9%, +51.2%];
  timing is not authoritative: run class undeclared
Analysis: ADVISORY. Report: RESULTS/ANALYSIS_mtAB.json
```

The two `pherf.analysis` rows are single lines wrapped here for display.

The `mt-warm` run creates the 200 tenant views ahead of time so view creation does not skew side A's first replicate. Inspect `operation:light:*` and ignore `run opsPerSec` (side B includes `heavy` operations too). Expect `ADVISORY` at best, because bare Pherf directories carry run class `undeclared` and `-mt` tenant selection is randomized.

### One code path on the one node shape

To isolate a change to a single code path or setting, both sides may set `UP=(--class "$CLASS" --config "$E/host-24g.env" -e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1)` in `side.sh`. This runs 1 DataNode and 1 RegionServer at replication factor 1 (9472 MiB of limits, digest `cabf196e353fd390`). The WAL then writes to a pipeline of one DataNode, so it does not roll for a missing replica. Do not use the one node shape for stability, SLA, or scale claims.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `px-cluster up` prints `image fail ... run px-cluster build ... -e PX_IMAGE_TAG=...` (exit 6) | The image tag was not built. | Run the printed build command. |
| Baseline `px-cluster build` exits 1 with `the pom maps the HBase profile ... to the compatibility module ...` | The baseline POM maps the active HBase profile to a different compatibility module than the harness table. | Choose a baseline commit whose POM matches, or select a profile both trees map identically with `--config` and a version-set file. |
| The `image_id` values of the two sides are equal | The second build reused the same tag. | Rebuild with distinct tags. |
| `side ...: run not kept (exit 4)` | The `measurement` quiet-host gate found the host busy. | Quiet the host and retry. |
| `side ...: run not kept (exit 3)` with `breach.tsv` in the bundle | Free host memory dropped below 1024 MiB. | Close memory-heavy applications. |
| `px-bundle analyze` prints `no build record: run px-cluster build` (exit 6) | No build record exists under this `PX_OUT`. | Run `px-cluster build` first. |
| `result ERROR 2` and `Refused: the analysis uses replicates of one run class only` | A set mixes run classes, or one side is `validation` and the other is `measurement`. | Keep each run class in its own directory (`$HOWTO/<class>/`). |
| Regression row says `the replicates ran different sizings` | The two sides used different host files or sizing settings. | Share one `UP` configuration for both sides; see step 3. |
| The A/A shows a regression | The noise floor exceeds 10%. | Collect more replicates, lengthen the stage, or run on a quieter host. |

For other failures, see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

In automated workflows, the `px-bundle analyze` exit code acts as the gate (see [the exit codes](harness-tools-and-bundles.md#exit-codes)): `0` passes (`PASS`, `ADVISORY`, or `SKIP`), `1` indicates `FAIL` (a `measurement` regression, count-parity failure, or analyzer error), `2` indicates refused input, and `6` indicates a missing build record. An automated gate should run in `measurement` class with `N=5` and a clean A/A set, because `validation` never fails on timing. When checking direction in `validation`, read the severity of `pherf.analysis.regression` (`ADVISORY` means a non-authoritative regression) along with `.timingAuthoritative` and `.comparisons[]` in the JSON report (see [Let an agent validate its own change](agent-driven-performance-validation.md)).

Every cluster is already stopped because the `side` helper tears each one down after its replicate. The commands below reclaim 2 to 3 GB per custom image (omit `px-harness:ab-bisect` if no bisect was run); the sets under `$HOWTO` and bundles under `$PX_OUT` remain on disk so results supporting a claim can be archived first:

```sh
git worktree remove "$HOME/phoenix-baseline"
docker image rm px-harness:ab-baseline px-harness:ab-candidate px-harness:ab-bisect
```
