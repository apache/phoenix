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

# Trace a missed p99 to its slow span

A Pherf scenario misses its p99 objective, or its p99 jumps between two runs. The latency report says that the tail is slow and by how much, but it does not say where one slow request spends its time. This guide follows one miss from the symptom to a proven fix. It reproduces the miss on an untraced cluster, repeats the run on a traced cluster, reads the slowest traces to find the span that holds the time, confirms the cause with the existing tools, and proves the fix with an untraced A/B comparison. [Trace a workload](trace-a-workload.md) is the reference for the deployment, the choice of a ratio, the checks that come before any trace is trusted, the UI and an external store, and this guide links there instead of repeating them. For the objective itself, see [Design an SLA and validate it at scale](design-and-validate-an-sla.md). For the diagnosis of a miss without traces, see [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md).

## What you need

- **Shape:** Use the default 3 DataNodes and 3 RegionServers with `--config dev/harness/docker/env/host-24g.env`. The traced cluster adds `-e PX_TRACE=1` to the same options, and [Trace a workload](trace-a-workload.md) gives its memory figures.
- **Run class:** Use `validation` for every run in this guide. Traced timing is never authoritative, and the untraced `validation` timings are advisory too. The last step shows how to make the proof authoritative with the `measurement` class.
- **Time:** Allow about 30 minutes to find the cause, plus one image build with the trace layer. Each run takes about 8 minutes, and a cluster comes up in about 1 minute. The A/B rehearsal with 3 replicates per side makes 9 runs, so allow about 90 minutes more for it.
- **Setup:** Follow the [hub](README.md) to configure `PATH` and `PX_OUT`. Build from the integration branch that carries PHOENIX-8070 and PHOENIX-8071, because the trace server and its sampler come from PHOENIX-8071. Make sure that only one cluster runs on the host. From the checkout root:

```sh
export HOWTO="$PX_OUT/howto/miss" E="$PWD/dev/harness/docker/env"; mkdir -p "$HOWTO"
```

The outputs in this guide come from one live run on the integration branch on a 24 GiB host. Your timings differ with the host, but the shape of the traces stays the same.

## Run it

The example is a lookup of orders by customer. The `CUSTOMER` column is outside the primary key and has no index, so every lookup scans the table. The objective is a p99 of 50 ms. Replace the table and the query with your own workload. Every other step stays the same.

1. **Write the workload and the objective.** The table is salted into 6 buckets, so each RegionServer holds two regions. The query binds `[CUSTOMER]` to the value of the row that a worker draws, so every lookup finds rows that exist. The Pherf validator accepts a filter on a column outside the key when the placeholder comes from the drawn row. A Pherf schema file has no trailing semicolon. The file names `a-miss.sql` and `b-miss-index.sql` sort in order, which matters in step 8:

   ```sh
   cat >"$HOWTO/a-miss.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.MISS (
     ID BIGINT NOT NULL PRIMARY KEY,
     CUSTOMER INTEGER,
     AMOUNT INTEGER
   ) SALT_BUCKETS=6
   EOF
   cat >"$HOWTO/miss.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
   <datamodel name="howto_miss">
     <datamapping>
       <column><name>ID</name><type>BIGINT</type><userDefined>true</userDefined>
         <dataSequence>SEQUENTIAL</dataSequence>
           <minValue>0</minValue><maxValue>1000000000</maxValue></column>
       <column><name>CUSTOMER</name><type>INTEGER</type><userDefined>true</userDefined>
         <dataSequence>RANDOM</dataSequence>
           <minValue>1</minValue><maxValue>5000</maxValue></column>
       <column><name>AMOUNT</name><type>INTEGER</type><userDefined>true</userDefined>
         <dataSequence>RANDOM</dataSequence>
           <minValue>1</minValue><maxValue>1000000</maxValue></column>
     </datamapping>
     <scenarios>
       <scenario tableName="PX_HOWTO.MISS" rowCount="200000" name="howtoMiss">
         <coGeneration seed="13" blockSize="1000"/>
         <querySet concurrency="8" warmupExecutions="20">
           <openLoop arrival="POISSON" seed="13" lagPolicy="LATE">
             <stage durationMs="300000" rate="5"/>
           </openLoop>
           <query id="lookup"
                  statement="SELECT ID, AMOUNT FROM PX_HOWTO.MISS WHERE CUSTOMER = [CUSTOMER]"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   printf '%s\n' pherf.verdict.tail.p99MaxMs=50 >"$HOWTO/sla.properties"
   printf '%s\n' PX_THRESHOLD_STEADY_P99_MS_MAX=50 >"$HOWTO/sla.env"
   cat >"$HOWTO/balancer-off" <<'EOF'
   #!/bin/sh
   # Switch off the HBase balancer of the running cluster. The shell runs in the tooling container,
   # with a small heap, because a server container has no memory to spare for a second JVM.
   exec px-cluster exec tooling 0 -- bash -c \
     'echo "balance_switch false" | HBASE_HEAPSIZE=256m hbase shell -n' </dev/null
   EOF
   chmod +x "$HOWTO/balancer-off"
   ```

   The scenario offers 5 queries per second for 300 seconds, which is 1500 operations. The rate is low on purpose. Each lookup scans the whole table, and a higher rate fills the worker queue, so the response time then measures the wait in the queue and not the query. The `balancer-off` script runs after each bring up. The HBase balancer runs every 5 minutes, and a region move during the run adds slow requests and errors of its own to the tail. A move of `SYSTEM.CATALOG` also fails the `cluster.log` check. Never start the HBase shell in a server container, because its JVM can push the container over its memory limit. The two objective files hold the same bound for the two graders. `sla.properties` sets the Pherf tail bound `pherf.health.tail_latency`, and `sla.env` sets the harness check `steady.query_latency.p99_ms`. Pass `sla.env` with `--config` at `up`, and pass `sla.properties` to the driver. See [Design an SLA and validate it at scale](design-and-validate-an-sla.md) for the design of both files.

2. **Reproduce the miss on an untraced cluster.** The untraced run is the reference of this guide. Read the two validity rows before the latency rows, because a run that did not deliver its load says nothing about the tail:

   ```sh
   px-cluster up --class validation --config "$E/host-24g.env" --config "$HOWTO/sla.env"
   "$HOWTO/balancer-off" >/dev/null
   RUN_A="$(px-run pherf -- --scenario "$HOWTO/miss.xml" --schema "$HOWTO/a-miss.sql" \
     --properties "$HOWTO/sla.properties")"
   px-bundle verdicts "$RUN_A" pherf.health.attainment pherf.health.saturation \
     pherf.health.tail_latency steady.query_latency.p99_ms cluster.log
   px-bundle metrics "$RUN_A" 'op@*_howtoMiss_lookup' pherf.latency.p50_us pherf.latency.p99_us
   px-cluster down
   ```

   ```text
   ... INFO  px-run: run 20261218T014043Z-001v ends at ADVISORY (exit 0, ok)
   pherf.health.attainment  PASS  duration  lowest attainment 100.0% (scenario howtoMiss query set
     1: 1427 of 1427 completed, taken in 299733 ms of a 300000 ms window); minimum 90%
   pherf.health.saturation  PASS  duration  peak lag 6.538 ms (scenario howtoMiss query set 1),
     within 1000 ms; queue peak 2 of 8, below its bound; in-flight peak 6 of 8; late 0, dropped 0
   pherf.health.tail_latency  ADVISORY  duration  noisy host (pherf.verdict.noisyHost): FAIL reads
     as ADVISORY; 2 of 2 keys over the bounds p99 50 ms, p99.9 5000 ms; worst
     query:howtoMiss:lookup p99 302.335 ms, p99.9 336.383 ms
   steady.query_latency.p99_ms  ADVISORY  duration  steady@pherf has a p99 of 302.335 ms;
     steady.p99_ms.max=50
   cluster.log  PASS  count  0 ERROR or FATAL lines, 5 WARN lines in 12 logs; log.errors.max=0
     log.warnings.max=100
   op@query_howtoMiss_lookup     pherf.latency.p50_us  159615  us
   op@query_howtoMiss_lookup     pherf.latency.p99_us  302335  us
   op@response_howtoMiss_lookup  pherf.latency.p50_us  160511  us
   op@response_howtoMiss_lookup  pherf.latency.p99_us  302335  us
   ```

   Each verdict row is a single line wrapped here for display. The load was delivered (attainment and saturation pass), so the miss is real. The Poisson arrivals of the seed give 1427 operations, not exactly 1500. The `query` and `response` keys have the same p99, so the requests do not wait in a client queue. The time goes to the work of the query itself. The `cluster.log` row is clean, so no region move or server error touched the run. On a `validation` run a timing failure shows as ADVISORY, as [the authority rule](measurement-protocol.md#the-authority-rule) explains, and a laptop host also gets the `noisyHost` note. The metrics tell how slow the tail is. They do not tell where the time goes, which is the question of the next steps.

3. **Bring up a traced cluster.** A traced cluster needs an image with the trace layer, and a cluster that you deploy with `-e PX_TRACE=1`. Build the image, and bring up the cluster with the same host file and the same `sla.env`, so that the shape differs from step 2 only by the tracer:

   ```sh
   px-cluster build --dry-run -e PX_TRACE=1 | grep trace_skip
   px-cluster build -e PX_TRACE=1
   px-cluster up --class validation --config "$E/host-24g.env" --config "$HOWTO/sla.env" \
     -e PX_TRACE=1
   "$HOWTO/balancer-off" >/dev/null
   ```

   ```text
   ... INFO  px-cluster: built the image px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6
   ... INFO  compose.gen.sh: rendered 13 services for cluster default, class validation: 17120 MiB
   of container limits, 0 MiB of them on demand, into .../deploy/default
   ... INFO  px-cluster: provisioning cluster default in scope px-default from .../deploy/default
   ...
   traceserver   0      ready  72000
   ```

   No `trace_skip` row from the dry run means that the tree has the trace server modules. The `rendered` entry is a single line wrapped here for display. The traced cluster renders 13 services, one more than in step 2, and the extra one is the trace server. The servers load the agent with the sampler `parentbased_always_off`, so a server traces only the requests that a sampled client sends. [Trace a workload](trace-a-workload.md) explains the switches and the memory limits.

4. **Run the same workload with the trace collector.** The collector is never on by default, so name it. The ratio decides how many requests the client samples. The run makes 1500 operations, so a ratio of 0.4 gives about 600 traces. About 60 of them lie above the p90 of the run, and about 6 lie above its p99. That is enough to read the tail, and it stays far below the limits of the trace server and of the index:

   ```sh
   RUN="$(px-run pherf --collect trace -e PX_TRACE_RATIO=0.4 -- \
     --scenario "$HOWTO/miss.xml" --schema "$HOWTO/a-miss.sql" \
     --properties "$HOWTO/sla.properties")"
   px-bundle verdicts "$RUN" collector.trace pherf.health.tail_latency
   ```

   ```text
   ... INFO  px-run: run 20261218T014947Z-001y ends at ADVISORY (exit 0, ok)
   collector.trace  PASS  none  5 artifacts, see metrics/index.tsv
   pherf.health.tail_latency  ADVISORY  duration  noisy host (pherf.verdict.noisyHost): FAIL reads
     as ADVISORY; 2 of 2 keys over the bounds p99 50 ms, p99.9 5000 ms; worst
     response:howtoMiss:lookup p99 292.607 ms, p99.9 315.903 ms
   ```

   The tail row is a single line wrapped here for display. Two checks come first. The miss must survive tracing, and here the p99 is within about 3% of the untraced run, so the traced run still shows the problem. Then `collector.trace` must be PASS, which means that no span was dropped or lost, that the drain settled and that no exported trace has orphans or incomplete spans. A trace with lost spans looks faster than the request was, so fix any loss before you read a trace. Step 5 of [Trace a workload](trace-a-workload.md) shows the index rows and the counters behind the verdict. The traced timing grades nothing. The agent and the trace server add work to the cluster, and the bundle carries the `trace` contamination tag.

5. **Read the traces.** Pherf runs the `warmupExecutions` of each worker before it measures, 20 times 8 workers here, and it keeps them out of its histogram. The client traces them too. They run on a cold cache, so they hold the slowest traces of the run. Compare the durations of all traces with those after the warmup. The trace index holds the start of each trace, and `stages.tsv` holds the start of the measured stage. The `dist` function prints the count, the p50, the p99 and the maximum of the traces that start after a given time, and the id of the slowest of them:

   ```sh
   t0="$(awk -F '\t' '$2 == "begin" && $3 == "steady@pherf" { print $1 }' "$RUN/stages.tsv")"
   dist() {
     awk -F '\t' -v from="$1" '$5 == "phoenix.statement.query" && $2 / 1e6 >= from {
       print $3 / 1e6, $1 }' "$RUN/traces/index.tsv" | sort -n |
       awk '{ v[NR] = $1; id = $2 } END { printf "traces %d, p50 %.1f ms, p99 %.1f ms, max %.1f ms, %s\n",
         NR, v[int(NR * 0.5) + 1], v[int(NR * 0.99)], v[NR], id }'
   }
   dist 0
   dist "$((t0 + 30000))"
   ```

   ```text
   traces 641, p50 158.7 ms, p99 482.9 ms, max 1395.8 ms, ce3d6089d321ad1f1c239a428daa422a
   traces 533, p50 153.9 ms, p99 280.6 ms, max 308.8 ms, 5f21ff985dbc4365057955497727e137
   ```

   The traces of the whole run reach 1.4 s, but all the slow ones start in the first seconds, which is the warmup. The traces after the first 30 seconds have the shape of the Pherf histogram, with a p50 of 153.9 ms against 153.6 ms and a p99 of 280.6 ms against 292.1 ms of the query key. Always look at the start of a slow trace before you read it. The median trace is already three times the bound, and the tail is only about twice the median. A systematic cost is the likely cause, such as the plan of the query or the shape of the data. A stall would give a fast median and a few very slow traces. The span file of the slowest trace after the warmup lists every span with its start, its duration and the `critical` flag of the critical path. List the scan RPCs that the RegionServers served, in the order of their start:

   ```sh
   ID="$(dist "$((t0 + 30000))" | awk '{ print $NF }')"
   jq -r '.spans | (map(.startNs | tonumber) | min) as $t0 | sort_by(.startNs | tonumber)[] |
     select(.service == "hbase-regionserver" and .name == "hbase.pb.ClientService/Scan") |
     [.resource["service.instance.id"], (((.startNs | tonumber) - $t0) / 1e6 | floor),
       ((.durationNs | tonumber) / 1e6 | floor), .critical] | @tsv' "$RUN/traces/spans/$ID.json"
   ```

   ```text
   regionserver-1  1    5   false
   regionserver-0  1    4   false
   regionserver-1  1    5   false
   regionserver-0  1    5   true
   regionserver-2  1    5   false
   regionserver-2  1    5   false
   regionserver-1  7    56  false
   regionserver-2  64   48  false
   regionserver-0  113  47  true
   regionserver-2  161  52  false
   regionserver-1  214  48  false
   regionserver-0  262  45  false
   ```

   The columns are the server, the start and the duration in milliseconds, and the critical flag. The query makes two scan RPCs for each of the 6 salt buckets, and each RegionServer holds two buckets. The first six RPCs open the scanners in parallel, and each returns in about 5 ms. The second RPC of each bucket does the work. It filters a whole region on the server for about 50 ms, and it returns the few rows that match. In this trace the six reads run one after another, and each starts when the one before it ends, so the trace takes six times 50 ms. In a median trace four reads overlap and two follow, which gives about 160 ms. No server stalls, because every bucket does the same amount of work. The query reads far more rows than it returns, and an index on `CUSTOMER` would read only the matching rows of each bucket. The key `service.instance.id` in the `resource` of a span names the container that served it.

   Do not rank the services or the spans of a scan by their times. The `services` array of the span file ranks each service by the time that its spans own on the critical path. The six client `SCAN` spans start together and last until the end of the trace, so the trace shows them as parallel work. The critical path therefore goes through the `SCAN` span that ends last, and only through the two RPCs of its own bucket, which are the rows with the `true` flag above. The client owns the rest of that span, which is about 255 ms of the 309 ms of the trace. That time is the wait for the reads of the other buckets, not client work. Self time misleads in the same way. A `SCAN` span or a `Scanner opened on server` span lasts as long as its scanner and has few child spans, so its self time counts the wait as work. The trace server clips the self time of a span to the interval of its parent, but six concurrent `SCAN` spans still give the client 1.5 s of self time in a trace of 309 ms. For a scan, read the scan RPCs in the order of their start, as above.

6. **Look at the same traces in the UI.** The trace server UI shows the whole window, not only the exported traces, and it draws the waterfall:

   ```sh
   px-cluster endpoint traceserver 0 http
   ```

   ```text
   127.0.0.1  8864
   ```

   Open `http://127.0.0.1:8864/#/traces?range=1h&op=phoenix.statement.query&sort=duration` in a browser on the host. The list shows the slowest statements of the last hour first, with their start, duration, status and trace id. The first rows start within a second of each other, at the start of the run, and they are the warmup of step 5. Open `#/trace/<trace id>` with the id that `dist` printed after the warmup. The waterfall draws the staircase of step 5. Six `SCAN default:PX_HOWTO.MISS` bars span the whole trace. Under each one, a short scan RPC opens the scanner at the start, and a second scan RPC of about 50 ms reads the bucket later. Each read starts where the read before it ends. A dot and a thick outline mark the critical path. It runs through the last `SCAN` bar and the RPCs under it, and not along the staircase, as step 5 explains. The side panel of a span shows its attributes and, in its Resource section, its `service.instance.id`. Open a trace near the p50 too, for example the first row of the list with a **Max duration** of 160 ms, and compare the two waterfalls. In the median trace four reads overlap and two follow them. The services table below the waterfall ranks the services by their time on the critical path and also shows their self time, and its column headers explain each time. Step 5 explains why it puts the client first for this scan. The **Operations** view at `#/ops` lists each operation with its count, its error rate and its approximate p50, p95 and p99. In this run the RegionServer scan RPC has a p50 of 42.5 ms over 7682 calls, so a single read is close to the 50 ms bound already. The p99 of `phoenix.statement.query` there includes the warmup. The UI has no authentication, and the harness publishes it only on the loopback address of the host.

   The view `#/traces?range=1h&error=true` lists a few `phoenix.statement.execute` traces with `ERROR 1013 (42M04): Table already exists`. The client creates its system tables when it opens its first connection, and these errors come from that check. They are not part of the workload.

7. **Confirm the cause with the existing tools on an untraced cluster.** A trace names a span, but it does not prove why the span is long. Bring the traced cluster down and confirm the hypothesis of step 5, which is that the query scans the whole table, without the tracer. Two independent checks answer it. The `jmx` collector counts the scan RPCs of all RegionServers, and the plan of the statement shows the scan type. A script for the `psql` driver ends each statement with a semicolon, unlike a Pherf schema file:

   ```sh
   px-cluster down
   px-cluster up --class validation --config "$E/host-24g.env" --config "$HOWTO/sla.env"
   "$HOWTO/balancer-off" >/dev/null
   RUN_J="$(px-run pherf --collect jmx -- --scenario "$HOWTO/miss.xml" \
     --schema "$HOWTO/a-miss.sql" --properties "$HOWTO/sla.properties")"
   ops="$(px-bundle metrics "$RUN_J" steady@pherf pherf.operations | cut -f 3)"
   awk -F '\t' -v ops="$ops" 'NR > 1 && $4 == "rpcScanRequestCount" { s += $7 }
     END { printf "rpcScanRequestCount %.2f per operation\n", s / ops }' "$RUN_J/jmx/counters.tsv"
   cat >"$HOWTO/plan-schema.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.MISS (
     ID BIGINT NOT NULL PRIMARY KEY,
     CUSTOMER INTEGER,
     AMOUNT INTEGER
   ) SALT_BUCKETS=6;
   EOF
   echo 'EXPLAIN SELECT ID, AMOUNT FROM PX_HOWTO.MISS WHERE CUSTOMER = 4242;' >"$HOWTO/plan.sql"
   RUN_P="$(px-run psql -- --prepare "$HOWTO/plan-schema.sql" "$HOWTO/plan.sql")"
   awk '/^-+ / { on = 1; next } /^Time:/ { on = 0 } on { sub(/ {2,}<null>.*/, ""); print }' \
     "$RUN_P/drivers/psql/out/run-1.out"
   ```

   ```text
   rpcScanRequestCount 13.35 per operation
   CLIENT 6-CHUNK PARALLEL 6-WAY ROUND ROBIN FULL SCAN OVER PX_HOWTO.MISS
       INDEX PX_HOWTO.MISS GLOBAL
       SALT BUCKETS 6
       REGIONS PLANNED 6
       SERVER FILTER BY CUSTOMER = 4242
   ```

   The counters agree with the trace. A lookup makes 12 scan RPCs, an open and a read for each salt bucket. The counter also counts the 160 warmup executions, which Pherf leaves out of its operation count, and 12 times 1587 divided by 1427 gives 13.35. The plan shows the reason, which is a `FULL SCAN` of all 6 regions with a server filter on `CUSTOMER`. The awk prints only the plan column of the output. The two checks and the trace give the same answer, so the cause is established. If you also need the code that burns the CPU of the RegionServers, profile them in a separate untraced run, as [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md) shows. Do not collect `profile` or `jfr` together with `trace`, because the samples would include the overhead of the tracer.

8. **Fix it and prove the fix with an untraced A/B comparison.** The fix is a covering index on `CUSTOMER`. It lives in a second schema file, which Pherf applies after the table file, so the baseline and the candidate differ only by that file. Both sides use the same image, the same host file and the same `sla.env`, so they share one sizing digest. A trace says where the time goes, and it never says how much a change saves, so the proof comes from untraced runs:

   ```sh
   echo 'CREATE INDEX IF NOT EXISTS MISS_CUSTOMER ON PX_HOWTO.MISS (CUSTOMER) INCLUDE (AMOUNT)' \
     >"$HOWTO/b-miss-index.sql"
   cat >"$HOWTO/side.sh" <<'EOF'
   # The shape that both sides share: edit it here, never for one side only.
   CLASS=validation N=3
   UP=(--class "$CLASS" --config "$E/host-24g.env" --config "$HOWTO/sla.env")
   WORKLOAD=(--scenario "$HOWTO/miss.xml" --properties "$HOWTO/sla.properties")
   SETS="$HOWTO/$CLASS"
   # side SET [SCHEMA...]: one replicate on a fresh untraced cluster, kept in $SETS/SET.
   side() {
     local set=$1 run rc=0 args=() f
     shift
     for f in "$HOWTO/a-miss.sql" "$@"; do args+=(--schema "$f"); done
     px-cluster up "${UP[@]}" || return
     "$HOWTO/balancer-off" >/dev/null || { px-cluster down; return 1; }
     run="$(px-run pherf -- "${WORKLOAD[@]}" "${args[@]}")" || rc=$?
     [ "$rc" != 0 ] || { mkdir -p "$SETS/$set" && cp -R "$run" "$SETS/$set/"; }
     px-cluster down
     [ "$rc" = 0 ] || echo "side $set: run not kept (exit $rc)" >&2
     return "$rc"
   }
   EOF
   . "$HOWTO/side.sh"
   px-cluster down
   for i in $(seq 1 "$N"); do
     side baseline
     side candidate "$HOWTO/b-miss-index.sql"
     side baseline2
   done
   ```

   ```text
   ... INFO  px-cluster: cluster default is down
   ... INFO  px-run: run 20261218T022238Z-001p ends at ADVISORY (exit 0, ok)
   ...
   ```

   The first `px-cluster down` clears the cluster of step 7. Each replicate starts a fresh cluster, so the variance of bring up and the region placement stay inside the confidence interval. The third set repeats the baseline, and it measures the noise floor. Compare the A/A pair first, then the A/B pair:

   ```sh
   report() { awk -F '\t' '$1 == "result" { print $4 }' "$1"; }
   p99() { jq -r '.comparisons[] | select(.metric == "p99Us" and (.operation | endswith(":lookup")))
     | [.operation, .metric] + ([.deltaPct, .ciLowPct, .ciHighPct] | map(. * 10 | round / 10))
     + [.outcome] | @tsv' "$(report "$1")"; }
   px-bundle analyze "$SETS/baseline" "$SETS/baseline2" | tee "$SETS/aa.tsv"; p99 "$SETS/aa.tsv"
   px-bundle analyze "$SETS/baseline" "$SETS/candidate" | tee "$SETS/ab.tsv"; p99 "$SETS/ab.tsv"
   ```

   ```text
   pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
   pherf.analysis.regression    PASS  duration  pherf  9 metric(s) compared, no regression, 0
   improvement(s)
   result  PASS  0  .../analysis/20261218T033547Z-0019/RESULTS/ANALYSIS_20261218T033547Z-0019.json
   query:howtoMiss:lookup     p99Us  4      1.9    5      unchanged
   response:howtoMiss:lookup  p99Us  4      2.1    4.8    unchanged
   pherf.analysis.count_parity  PASS  count     pherf  8 count key(s) equal in 2 set(s)
   pherf.analysis.regression    PASS  duration  pherf  9 metric(s) compared, no regression, 8
   improvement(s)
   ...
   query:howtoMiss:lookup     p99Us  -94.2  -94.5  -93.2  improvement
   response:howtoMiss:lookup  p99Us  -92    -92.5  -90.9  improvement
   ```

   Each `pherf.analysis.regression` row is a single line wrapped here for display. The columns are the key, the metric, the change of the median in percent, the bounds of its confidence interval, and the outcome. The A/A pair is `unchanged`. Its p99 moved by 4%, and the interval stays below 5%, so this is the noise floor of the host. The analyzer reports a change only when the interval excludes zero and the change exceeds 10%. In the A/B pair, the response p99 falls by 92% with an interval that stays far from zero, so the index fixed the miss. All 8 latency metrics of the lookup improved, and the throughput is `unchanged`, because the open loop holds the rate. Read the other verdict rows of the A/B analysis too, as [A/B test a code or configuration change](ab-test-a-change.md) describes. This scenario measures reads only, and the index adds work to every write. Measure that price with [Quantify what a change costs and where the cost goes](quantify-the-cost-of-a-change.md). A `validation` result is a direction. To claim the improvement, set `CLASS=measurement N=5` in `side.sh`, source it again, repeat the loop and the analysis, and read `timingAuthoritative` in the report, as step 8 of that guide shows.

## Read the answer

| You see | It means | Next |
|---|---|---|
| Attainment or saturation `FAIL` in step 2 | The run did not deliver its load, so the tail says nothing about the cluster. | Fix the load first, as [Find the throughput limit and what runs out first](find-the-throughput-limit.md) shows. |
| The traced run meets the objective in step 4 | The miss depends on something that the traced cluster changed, or on the noise of the host. | Repeat the untraced run, and compare an A/A pair with step 8 before you chase the cause. |
| `collector.trace` is `ADVISORY` or `SKIP` | The trace evidence is incomplete or absent. | Fix the cause that the row names, as the "If it goes wrong" table of [Trace a workload](trace-a-workload.md) shows. |
| The median trace is as slow as the slowest | The cost is systematic, such as a plan, the shape of the data or a missing index. | Check the plan and the counters per operation, as in step 7. |
| The median trace is fast and a few traces are very slow | The cluster stalls now and then, for example on a GC pause, a compaction or a restart. | Compare the hiccup and `jmx` data of an untraced `measurement` run, as [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md) shows. |
| The slowest traces all start in the first seconds of the run | They are the warmup executions, which run on a cold cache and stay out of the Pherf histogram. | Cut the warmup with the start of the measured stage, as in step 5. |
| Scan RPCs of similar length that run one after another | Every bucket does the same large amount of work, and the reads queue up, so the query reads far more than it returns. | Look at the plan, and add or fix an index, as steps 7 and 8 show. |
| One RegionServer scan RPC is much longer than its siblings | One server is slow, or one region is hot. | Read its `service.instance.id`, and collect `jmx`, `hiccup` and `profile` for that server in an untraced run. |
| Long client spans with short RegionServer RPCs below them, outside a scan, or slow traces with no RegionServer spans | The time goes to compilation, metadata lookups or result merging in the client. | Look at the client spans of the critical path, and see the read example of [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md). |
| A `phoenix.mutation.batch.retry` span in a slow trace | A metadata cache miss made the client retry the writes. | Check the `UPDATE_CACHE_FREQUENCY` of the table. |
| A long chain of short spans on the critical path | The request makes many round trips. | Check the plan, the salting and the batch size, and compare the counts per operation in an untraced run. |
| The A/A pair is not `unchanged` | The noise is larger than the effect that you want to see. | Use a quieter host, lengthen the stage, or raise `N` to 5. |
| The response p99 is an `improvement` | The fix works for reads, and an index costs write time that a read scenario does not measure. | Decide whether the write cost is acceptable, and measure it with [Quantify what a change costs and where the cost goes](quantify-the-cost-of-a-change.md). |
| The response p99 is `unchanged` after the fix | The trace named the wrong cause, or the new plan is not in use. | Run the `EXPLAIN` of step 7 on the candidate, and trace the candidate once, as "Trace the fix" shows. |

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `px-cluster up` exits 2 with "is up already" | A cluster from an earlier step still runs. | Run `px-cluster down`, then bring the cluster up again. |
| `PX_TRACE=1 skipped: ...` at `up`, or `collector.trace SKIP` | The tree has no trace server modules, or the image has no trace layer. | Follow the "If it goes wrong" table of [Trace a workload](trace-a-workload.md), and build with `px-cluster build -e PX_TRACE=1`. |
| `collector.trace ADVISORY` with a `trace loss` row | A burst overflowed a queue or the rate limit of the trace server. | Lower `PX_TRACE_RATIO` for the run, and read the same table. |
| The services column of the slowest trace in `report/traces.tsv` shows `-` | The trace has no span file, because the export ran out of budget or time. | Read the `trace export` row of `metrics/index.tsv`, and raise `PX_TRACE_EXPORT_MIB`. |
| `jq` fails with "No such file" on the span file of step 5 | The bundle keeps span files only for the slowest traces and the error traces, 50 by default, and the warmup fills the top ranks. | Open the trace in the UI, or repeat step 4 with `-e PX_TRACE_KEEP=200`. |
| `jq` prints `-` in place of the `service.instance.id` of a RegionServer span | The span carries no such resource attribute, or the store policy removed it. | Open the span in the UI, and read its Resource section, or tell the servers apart by the order of the spans. |
| The EXPLAIN row of step 7 shows a `RANGE SCAN` | The query already uses an index, so the scan is not the cause. | Go back to the spans, and follow the other rows of "Read the answer". |
| `px-bundle analyze` exits 2 | The sets mix run classes, or a set holds a bundle whose result is `ERROR`. | Keep one class under `$SETS`, copy only runs that exit 0, and see "If it goes wrong" in [A/B test a code or configuration change](ab-test-a-change.md). |
| `px-bundle analyze` reports a count parity failure | The two sides did different work. | Treat the candidate as a functional change, and see [Smoke test a fix or feature](smoke-test-a-change.md). |

For any other failure, see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

The `px-run` command [exits](harness-tools-and-bundles.md#exit-codes) with code 0 when the verdicts are `PASS`, `SKIP` or `ADVISORY`, so an automated agent reads verdict rows and not exit codes on a `validation` run. The agent follows the same order as this guide. It checks that the attainment and the saturation rows pass, and that `collector.trace` is `PASS`, before it reads any trace. It drops the traces that start before the end of the warmup, takes the slowest of the rest with the `dist` function of step 5, and lists the scan RPCs of its span file in the order of their start. Reads of similar length for every bucket, which run one after another, point at the plan. The agent does not rank the spans or the services of a scan by self time or by critical path time, because the concurrent lifetime spans of a scan distort both. The agent then confirms the finding with the counters per operation and the `EXPLAIN` row, and it never takes a timing claim from a traced run. It proves the fix with the untraced A/B comparison of step 8, as [Let an agent validate its own change](agent-driven-performance-validation.md) shows.

## Variants

### A p99 that jumps between two runs

When the same scenario gave a good p99 yesterday and a bad one today, trace both on the same cluster shape with the same ratio, and compare the RegionServer spans of their slowest traces after the warmup. Both runs need a trace collector, so the good run must be a traced run too. The `rollup` function counts the RegionServer spans of each name, and it prints the longest of them in milliseconds. The `join` puts the two runs side by side:

```sh
rollup() {
  local t0 id
  t0="$(awk -F '\t' '$2 == "begin" && $3 == "steady@pherf" { print $1 }' "$1/stages.tsv")"
  id="$(awk -F '\t' -v from="$((t0 + 30000))" '$5 == "phoenix.statement.query" && $2 / 1e6 >= from {
    print $3, $1 }' "$1/traces/index.tsv" | sort -n | awk 'END { print $2 }')"
  jq -r '.spans | map(select(.service == "hbase-regionserver")) | group_by(.name)[] |
    [.[0].name, length, (map(.durationNs | tonumber) | max / 1e6 | floor)] | @tsv' \
    "$1/traces/spans/$id.json" | sort -t "$(printf '\t')" -k1,1
}
join -t "$(printf '\t')" <(rollup "$GOOD") <(rollup "$BAD")
```

```text
Region.getRowLock                   4   0  1   0
Region.getScanner                   6   0  6   0
RegionScanner.close                 6   0  6   0
RpcServer.process                   10  1  13  56
Scanner opened on server            12  0  6   306
hbase.pb.ClientService/ExecService  4   0  1   0
hbase.pb.ClientService/Scan         6   0  12  56
```

The columns are the span name, then the span count and the longest span of the good run, then the same two values of the bad run. Here the good run is the traced run of the fix in the next variant, and the bad run is the traced run of step 4. The bad run makes twice as many scan RPCs, and the longest one grows from under 1 ms to 56 ms. The good run makes more `ExecService` calls, which are the metadata lookups of the table and of its index. The requests took a different path, so compare the plans of the two runs, because a dropped index gives this shape. If the counts match and only the durations grow, the requests took the same path and each one did more work, for example on a larger table. The table of "Read the answer" tells where to go next.

### Trace the fix

Trace the candidate once on a traced cluster to see the effect on the spans. Bring the traced cluster up as in step 3, and switch off the balancer. Run step 4 with `--schema "$HOWTO/a-miss.sql" --schema "$HOWTO/b-miss-index.sql"`, and read step 5 again:

```text
pherf.health.tail_latency  PASS  duration  all 2 keys within the bounds p99 50 ms, p99.9 5000 ms;
  highest response:howtoMiss:lookup p99 18.623 ms, p99.9 27.023 ms
traces 628, p50 5.6 ms, p99 55.3 ms, max 125.0 ms, 5a97a05b1ba330d3e0ec3b7532571946
traces 513, p50 4.9 ms, p99 14.4 ms, max 28.0 ms, 503fc1fa843b1075218b6a81f8edce6a
regionserver-2  5   0  false
regionserver-2  13  0  false
regionserver-0  16  0  true
regionserver-1  21  0  false
regionserver-0  24  0  false
regionserver-1  27  0  false
```

The tail row is a single line wrapped here for display. The traced run meets the objective, and the median trace falls from 154 ms to 5 ms. The query still makes one scan for each salt bucket, because the index is salted too, but each bucket needs a single scan RPC, and each RPC returns in under 1 ms. The client `SCAN` spans now read `PX_HOWTO.MISS_CUSTOMER`, which is the index. The **Operations** view agrees, with a p50 of about 0.4 ms for the RegionServer scan RPC, against 42.5 ms before the fix.

The slowest trace after the warmup shows the next cost. The six scan RPCs start one after another, between 5 ms and 27 ms, and no span covers the gaps between them. That time goes to the client, which waits before it starts each scan. The trace also spends its first 4 ms on four metadata RPCs. Neither cost threatens the objective of this guide. This run confirms the mechanism. It does not prove the saving, because only the untraced A/B comparison of step 8 proves it.
