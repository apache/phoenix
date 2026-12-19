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

# Let an agent validate its own change

Before an agent-authored change is handed over for human review, it should be verified on a real cluster to confirm correctness and check for performance regressions against representative queries and writes. This guide defines the validation contract: the staged gate ladder (from offline checks that take seconds to a measurement A/B comparison), exit code handling, the gate script, and the evidence bundle to return. For running these workflows manually, see [Smoke test a fix or feature](smoke-test-a-change.md) and [A/B test a code or configuration change](ab-test-a-change.md).

## What you need

- **Shape:** 3 DataNodes and 3 RegionServers on the small host with `docker/env/host-24g.env`. In `validation`, one cluster is reused across iterations (15616 MiB of the 19905 MiB budget, leaving 4289 MiB spare, so close other applications that use much memory). In `measurement`, each replicate runs on a fresh cluster on a quiet host. See [A faster loop](#a-faster-loop) and [On the large host](#on-the-large-host) for alternatives.
- **Time (estimates):** About 18 minutes for an iteration that includes a build, 7 minutes when reusing a kept cluster without rebuilding, and about 75 minutes for the A/B performance gate.
- **Setup:** Complete the shared setup in [the hub](README.md) and ensure `git` is installed. For the A/B gate, complete steps 2 and 4 of the A/B guide once (`ab.xml`, plus `side.sh` with `CLASS=measurement N=5`) and build `px-harness:ab-baseline` (step 3).

Offline command outputs in this guide are captured from real runs; live cluster outputs are synthesized from earlier runs on the 24 GiB reference host and rescaled to the three-node topology, and 48 GiB figures remain estimates until run on a host of that size.

## State the task first

Specify the change scope, target metric, budget, and stop conditions before starting an automated validation loop. Stop conditions take precedence over completing remaining iterations:

```text
Change:     <what the change does>, in this checkout, on top of <merge base commit>
Question:   is it correct, and does point-lookup response p99 stay within 10% of the merge base?
Workload:   gate.sh with expected.tsv as below; for performance, ab.xml of the A/B guide
Metric:     exact counts; response:ab:get p99Us against the analyzer's fixed 10% threshold
Budget:     2 hours, at most 4 iterations, one cluster, this workstation (host-24g)
Stop when:  any exit 3; the same gate fails twice; the budget is spent; or a pass would need a
            change to a threshold, a suite, a sizing file or expected.tsv
```

When an SLA applies to the workload, name it in the task description and run its gate in step 4 ([Design an SLA and validate it at scale](design-and-validate-an-sla.md)). Changes outside request paths (documentation, tests, or tooling) can specify "no performance gate". Because the analyzer uses a fixed 10% threshold, the A/B gate cannot distinguish effects smaller than 10% ([replicates](measurement-protocol.md#replicates)).

## Run it

| Gate | What it proves | Cost (estimate) | Where |
|---|---|---|---|
| offline | Suites, driver, overrides and thresholds resolve; the scenario is valid | seconds | `gate.sh` |
| build | The tree compiles into a cluster image | about 10 min, only after a code change | `gate.sh` |
| smoke | The build deploys on 3/3; SQL, an index and a client class work | about 2 min | `gate.sh` |
| functional | A salted, indexed table; a RegionServer kill and recovery; a Pherf load | about 3.5 min | `gate.sh` |
| exact counts | Every operation returns exactly the rows the scenario fixes | about 1.5 min | `gate.sh` |
| A/B or SLA | No regression above 10% against the merge base, or the SLA holds | about 75 min | step 4 |
| profile | Where a regression's time goes | minutes per bundle | step 5 |

Correctness gates run in `validation`, where row counts and functional checks are authoritative while timing checks are advisory. Only step 4 produces authoritative timing evidence ([the authority rule](measurement-protocol.md#the-authority-rule)).

**1. Write the expected counts.** The shipped co-generated scenario `relational_scenario.xml` under `phoenix-pherf/config/reference/` (1000 rows, 100 arrivals) fixes every operation's expected row count in advance:

```sh
AGENT="$PX_OUT/agent"; mkdir -p "$AGENT"
printf 'op@%s\tpherf.rows_%s\t%s\trows\n' \
  query_referenceRelational_lookup min 1 query_referenceRelational_lookup max 1 \
  scan_referenceRelational_rangeScan min 50 scan_referenceRelational_rangeScan max 50 \
  delete_referenceRelational_rangeDelete min 50 delete_referenceRelational_rangeDelete max 50 \
  >"$AGENT/expected.tsv"
```

To test a different feature, copy the scenario and profile and update `expected.tsv` and `SC` ([Prove exact counts with co-generation](smoke-test-a-change.md#prove-exact-counts-with-co-generation)). Scenarios with a separate schema file need `--schema FILE` on `px-run` and `-schemaFile FILE` in place of `-disableSchemaApply`.

**2. Write the gate script.** Each invocation of `gate.sh` runs one iteration of the correctness gate ladder:

```sh
cat >"$AGENT/gate.sh" <<'EOF'
#!/usr/bin/env bash
# One iteration of the agent's gate ladder; run it from the checkout root. Usage: gate.sh
# EVIDENCE_DIR [--keep]. Exit: the code of the first gate that failed, else 0. HOST_ENV names
# the host file, and the small host file is the default.
set -u
HOST_ENV=${HOST_ENV:-dev/harness/docker/env/host-24g.env}
export PATH="$PWD/dev/harness/bin:$PATH" PX_STRICT_CONFIG=1
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
EV=${1:?name an evidence directory under PX_OUT}; KEEP=${2:-}; mkdir -p "$EV"
AGENT="$(cd "$(dirname "$0")" && pwd)" B="$PX_OUT/build/phoenix/build.tsv"
SC="$PWD/phoenix-pherf/config/reference/relational_scenario.xml"
gate_exit() {
  printf 'gate\t%s\t%s\n' "$1" "$2" >>"$EV/gates.tsv"
  awk -F '\t' '$NF != "" && (FILENAME ~ /bundle$/ || $1 ~ /^[0-9]+$/) { print $NF }' \
    "$EV/smoke.tsv" "$EV/functional.tsv" "$EV/counts.bundle" 2>/dev/null | while read -r b; do
    jq -r '[.run.id, .run.class, .run.result, .sizing.digest, (.quiet_host.tags | join(","))] |
      @tsv' "$b/manifest.json"
  done >"$EV/bundles.tsv"
  cut -f1 "$EV/bundles.tsv" | sed 's#^#runs/#' |
    tar -C "$PX_OUT" -czf "$EV.tgz" -T - "${EV#"$PX_OUT"/}"
  exit "$2"
}
teardown() { [ ! -f "$AGENT/cluster" ] || { px-cluster down && rm -f "$AGENT/cluster"; }; }
trap teardown EXIT
{ px-suite smoke --dry-run && px-suite functional --dry-run &&
  px-run pherf --dry-run -- --scenario "$SC"; } >/dev/null || gate_exit offline $?
if [ "$(awk -F '\t' '$1 == "tree" { print $2 }' "$B" 2>/dev/null)" != "$PWD" ] ||
  [ -n "$(find . \( -name target -o -name .git \) -prune -o \
    \( -path '*/src/main/*' -o -name pom.xml \) -newer "$B" -print -quit)" ]; then
  teardown || gate_exit down $?
  px-cluster build || gate_exit build $?
fi
J="$(awk -F '\t' '$1 == "java_home" { print $2 }' "$B")/bin/java"
CP="$(awk -F '\t' '$1 == "pherf_classpath" { print $2 }' "$B")"
(cd "$EV" && "$J" -cp "$CP" org.apache.phoenix.pherf.Pherf -validate -disableSchemaApply \
  -label gate -scenarioFile "$SC" >validate.out 2>validate.log) || gate_exit validate $?
if [ ! -f "$AGENT/cluster" ]; then
  px-cluster up --class validation --config "$HOST_ENV" || gate_exit up $?
  : >"$AGENT/cluster"
fi
px-suite smoke >"$EV/smoke.tsv" || gate_exit smoke $?
px-suite functional >"$EV/functional.tsv" || gate_exit functional $?
rc=0; RUN="$(px-run pherf -- --scenario "$SC")" || rc=$?
echo "$RUN" >"$EV/counts.bundle"; [ "$rc" = 0 ] || gate_exit counts "$rc"
px-bundle metrics "$RUN" 'op@*' 'pherf.rows_m*' >"$EV/counts.tsv" || gate_exit counts $?
diff <(sort "$AGENT/expected.tsv") <(sort "$EV/counts.tsv") >"$EV/counts.diff" || gate_exit counts 1
[ "$KEEP" != --keep ] || trap - EXIT
gate_exit pass 0
EOF
chmod +x "$AGENT/gate.sh"
```

- `PX_STRICT_CONFIG=1` and the dry-run checks turn a misspelled `PX_*` variable or invalid threshold key into exit 2 in seconds. Because `px-run --dry-run` does not parse scenario XML, Pherf's offline validator checks it separately (exit 65, writing findings to `validate.out`).
- The script rebuilds only when `build.tsv` points to another checkout or when a file under `src/main` or a `pom.xml` is newer than `build.tsv`. It tears down its kept cluster before rebuilding because a running cluster retains the image it started with.
- A passing run with `--keep` leaves the cluster running; any failure, interrupt, or run without `--keep` tears it down.
- Ownership is tracked via `$AGENT/cluster` so the script tears down only a cluster it started; if another cluster is already running, `px-cluster up` exits 2 and leaves it untouched.
- Every passing or failing run writes `gates.tsv` (gate name and exit code), `bundles.tsv`, and the compressed archive `EVIDENCE_DIR.tgz`.

**3. Run one iteration per change.** The automation checks the last row of `gates.tsv` to decide the next action:

```sh
"$AGENT/gate.sh" "$AGENT/ev-1" --keep
cat "$AGENT/ev-1/gates.tsv"
```

```text
gate  pass  0
```

Subsequent iterations (`ev-2`, `ev-3`, and so on) skip the build and bring-up when only test inputs changed (taking about 7 minutes). `SKIP` and `ADVISORY` are normal in `validation` (`psql` records no latency, and a cold first query can breach a tail bound). A failing iteration names the gate, such as `gate counts 1`; `counts.diff` then shows discrepancies such as an expected `pherf.rows_min 1` against `0` returned by a lookup (pointing to a lost write, stale region location, or key-encoding bug), which the agent fixes before running the next iteration.

**4. Check performance when the human asked for it.** Finish the correctness loop without `--keep` so the validation cluster is stopped, rebuild the candidate image, and run five measurement replicates with an A/A set ([A/B test a code or configuration change](ab-test-a-change.md)):

```sh
px-cluster build -e PX_IMAGE_TAG=px-harness:ab-candidate
HOWTO="$PX_OUT/howto/ab"; . "$HOWTO/side.sh"
EV="$AGENT/perf-1"; mkdir -p "$EV"
for i in $(seq 1 "$N"); do
  side baseline px-harness:ab-baseline && side candidate px-harness:ab-candidate &&
    side baseline2 px-harness:ab-baseline || break
done
rc=0; px-bundle analyze "$SETS/baseline" "$SETS/baseline2" >"$EV/aa.tsv" || rc=$?
printf 'gate\taa\t%s\n' "$rc" >>"$EV/gates.tsv"
rc=0; px-bundle analyze "$SETS/baseline" "$SETS/candidate" >"$EV/ab.tsv" || rc=$?
printf 'gate\tab\t%s\n' "$rc" >>"$EV/gates.tsv"
R="$(awk -F '\t' '$1 == "result" { print $4 }' "$EV/ab.tsv")"
jq -r '.timingAuthoritative, (.comparisons[] | select(.metric == "p99Us") |
  [.operation, .deltaPct, .ciLowPct, .ciHighPct, .outcome] | @tsv)' "$R"
```

```text
pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
pherf.analysis.regression    PASS  duration  pherf  9 metric(s) compared, no regression, 0
improvement(s)
result  PASS  0  .../analysis/20261129T151802Z-q2c4/RESULTS/ANALYSIS_20261129T151802Z-q2c4.json
true
response:ab:get  1.6129032258064515  -4.112903225806452  7.258064516129032  unchanged
```

The `pherf.analysis.regression` row is a single line wrapped here for display. The performance gate passes only when both `aa` and `ab` rows exit 0, `count_parity` is `PASS`, `timingAuthoritative` is `true`, and the response p99 row is `unchanged` with `ciHighPct` (column
4) below 10. Exit 1 on `ab` indicates a regression; the output row names the metric, shift, and confidence interval (for example `response:ab:get steady p99Us +17.1% [+13.8%, +21.0%]`). Exit 1 on `aa` means the noise floor is too high to judge the change, requiring more replicates or a quieter host. For an SLA gate, run `"$PX_OUT/sla/gate.sh"` instead ([Design an SLA and validate it at scale](design-and-validate-an-sla.md)); the agent must not overwrite the accepted baseline set.

**5. On a regression, find where the time goes.** Bundles from step 4 include a CPU profile for each RegionServer (`profiles/regionserver-<index>.jfr`). Compare a baseline bundle against a candidate bundle using [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md), or inspect thread waits, queueing, and GC pauses using [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md). For branches with multiple commits, `bisect.sh` from [Find the commit that caused it](ab-test-a-change.md#find-the-commit-that-caused-it) locates the first regressing commit (about 25 minutes per step).

**6. Hand back the evidence.** Every iteration leaves a summary and compressed archive:

```sh
cat "$AGENT/ev-5/gates.tsv" "$AGENT/ev-5/bundles.tsv"
```

```text
gate  pass  0
20261129T112601Z-b31c  validation  SKIP  a0e42d703242fa51  quiet-host
...
20261129T113320Z-k61d  validation  SKIP  a0e42d703242fa51  quiet-host
```

The columns of `bundles.tsv` are run ID, run class, result, the 3/3 sizing digest (`a0e42d703242fa51`), and quiet-host tags (`quiet-host` appears on `validation` runs and is empty on clean `measurement` runs; see [manifest.json](../bundle-format.md#manifestjson)). The final report should include the last `gates.tsv` row and archive path from each iteration, `bundles.tsv`, the three `px-bundle analyze` rows from step 4 along with the report path and `timingAuthoritative` value, and what remains untested (effects below 10% and other hardware tiers).

## Read the answer

Every harness command uses [the exit codes](harness-tools-and-bundles.md#exit-codes); branch directly on the exit status:

| Code | Name | Typical cause in the loop | Next action |
|---|---|---|---|
| 0 | ok | `PASS`, `SKIP`, or `ADVISORY`; `analyze` wrote no `FAIL` row; the validator found no errors | Proceed to the next gate |
| 1 | failure | A `FAIL` or `INCONCLUSIVE` verdict, invalid bundle, or count mismatch; for `analyze`, a regression or count mismatch | Inspect the `FAIL` rows and fix the change rather than the test |
| 2 | usage | Invalid option, undeclared variable name, threshold typo, or a cluster already running; for `analyze`, refused sets (such as mixed run classes) | Fix the invocation; if a cluster is already running, stop and ask |
| 3 | anomaly | Preflight refused memory, another cluster holds the host, an unplanned restart or OOM, failed recovery, or the host monitor tore down the cluster | Stop and ask; do not retry |
| 4 | timeout | A timeout expired; in `measurement`, the host remained busy | Report the timeout; do not fall back to `validation` for timing claims |
| 6 | no such object | Missing image, suite, test, bundle, or build record | Build the missing image or fix the name |
| 65 | (Pherf `-validate`) | Scenario validation finding, one per line in `validate.out` | Fix the first finding |

## Guardrails

- On any exit 3 (memory refusal, another cluster holding the host, an unplanned restart, or a host memory breach in `breach.tsv`), stop and ask. Do not retry automatically, and do not remove a cluster that the agent did not start.
- Do not lower thresholds or edit a suite, sizing file, or `expected.tsv` to make a check pass; changes to the test contract require human approval.
- Do not treat `validation` timing as performance evidence. Performance claims require `measurement` runs on a quiet host (`timingAuthoritative` true and a clean A/A set). If the quiet-host gate exits 4, wait or report rather than falling back to `validation`.
- Interact only through the public CLI commands (`px-cluster`, `px-run`, `px-suite`, `px-bundle`, `px-report`), bundle files, and the validator run by `gate.sh`. Do not invoke `docker` directly; changes to the harness itself follow the contributor rules in [the hub](README.md).
- Keep all bundles and leave no cluster running on exit. To stop early, run `px-cluster down && rm -f "$AGENT/cluster"`.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `gate offline 2` with `undeclared name 'PX_...'` or `names no threshold key` | A typo in the environment or an `-e` value | Fix the name; see `lib/varnames.txt` and `suites/thresholds.properties` |
| `gate validate 65` | The scenario violates a Pherf validation rule | Fix the first finding in `validate.out` ([scenario validation](../../../../phoenix-pherf/docs/howto/02-scenario-authoring-and-validation.md)) |
| `gate up 3` with `memory_fit fail` | The engine cannot fit the 3/3 topology | Close applications that use much memory. For a single code path, use the one node shape |
| `px-bundle` exits 2, `lies outside PX_OUT` | A bundle was copied or extracted outside `$PX_OUT` | Extract archives under `$PX_OUT` |

For other failures, see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

In CI, run `gate.sh EVIDENCE_DIR` (without `--keep`) on `validation`, archive `EVIDENCE_DIR.tgz`, and branch on `gates.tsv` and [exit codes](harness-tools-and-bundles.md#exit-codes) ([Smoke test a fix or feature](smoke-test-a-change.md#automate-it)). Run performance gates on a quiet `measurement` host using `N=5` with a clean A/A set or an SLA suite ([A/B test a code or configuration change](ab-test-a-change.md#automate-it)).

## Variants

### A faster loop

- For a single code path, add `-e PX_DN_COUNT=1 -e PX_RS_COUNT=1 -e PX_HDFS_REPLICATION=1` to the `up` command in `gate.sh`. This one node shape has 1 DataNode, 1 RegionServer, replication factor 1, and a WAL pipeline of one node. With `host-24g.env` it has 9472 MiB of limits and 10433 MiB spare. Do not use the one node shape for stability, SLA, scale, or 3/3 comparison claims.
- Run the offline checks while editing to catch configuration errors in seconds before a 10-minute build. For region, RPC, WAL, or recovery changes, `px-suite functional --only schema,recover` checks cluster stability in about 2 minutes.
- Start from shipped scenarios under `phoenix-pherf/config/reference/` and `dev/harness/suites/pherf/`.

### On the large host

On a 64 GiB host (48 GiB engine; 4352 MiB RegionServer heaps in 6400 MiB containers; 33536 MiB of limits and roughly 10369 MiB spare, estimated), run the harness directly on that host rather than pointing a local harness at it via `DOCKER_HOST=ssh://...` ([running on the large host](harness-tools-and-bundles.md#running-on-the-large-host)). Below, `bighost` is the SSH alias and `phoenix` is its checkout directory. `HOST_ENV` selects the large host file, so `gate.sh` runs there without modification. Do not copy the host file into `local.env`, because the copied values are sizing departures:

```sh
ssh bighost 'mkdir -p phoenix-harness/agent'
scp "$AGENT/gate.sh" "$AGENT/expected.tsv" bighost:phoenix-harness/agent/
git push -q bighost:phoenix HEAD:refs/heads/agent-gate
ssh bighost 'cd phoenix && git checkout -q --detach agent-gate &&
  HOST_ENV=dev/harness/docker/env/host-48g.env nohup "$HOME/phoenix-harness/agent/gate.sh" \
    "$HOME/phoenix-harness/agent/big-1" >"$HOME/phoenix-harness/agent/big-1.log" 2>&1 </dev/null &'
rsync -a bighost:phoenix-harness/agent/big-1.tgz "$AGENT/" && \
  tar -C "$PX_OUT" -xzf "$AGENT/big-1.tgz"
```

Commit changes before pushing because `git push` transfers `HEAD` only. Running under `nohup` keeps the gate running if the SSH connection drops while preserving its teardown trap; monitor progress by polling `big-1/gates.tsv`. The archive extracts under the local `$PX_OUT` as `agent/big-1` and `runs/<id>`. Because bundles from the large host carry their own sizing digest, compare them only against other bundles from the large host and run both sides of any A/B test on the large host.
