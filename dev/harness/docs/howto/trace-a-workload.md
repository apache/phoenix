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

# Trace a workload

A latency histogram tells how slow the requests are, but not where one request spends its time. Tracing answers that question. With `PX_TRACE=1` the harness deploys the Phoenix trace server as the `traceserver` role, loads the OpenTelemetry agent into the HBase Master and every RegionServer, and samples the client JVMs of a run at a ratio that you choose. The trace collector then exports the slowest and the failed traces of the run into the bundle, with the share of time that each service and each span takes. This guide covers the deployment, the choice of a ratio, the checks that come before any trace is trusted, the critical path of the slowest traces, the trace server UI, and an external or secured trace store. To find the code that burns CPU on a RegionServer, see [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md). For the full diagnosis of a missed objective, see [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md). For a worked example that goes from a missed p99 to a proven fix, see [Trace a missed p99 to its slow span](trace-a-missed-p99.md).

## What you need

- **Shape:** Use the default 3 DataNodes and 3 RegionServers with `--config dev/harness/docker/env/host-24g.env` and `-e PX_TRACE=1`. The trace server adds one container, and the agent adds `PX_TRACE_AGENT_MIB` (96 MiB) to the limit of the Master, of each RegionServer and of the client. On a cluster with the fleet tier, each Pherf agent also gets twice that amount, because the container holds the resident agent JVM and one Pherf JVM that it starts. The traced small host renders 17120 MiB of container limits, with 2785 MiB spare on Compose and 481 MiB on px-k3d. The traced large host renders 36064 MiB.
- **Run class:** Use `validation`. Traced timing is never authoritative, because every measurement run on a traced cluster carries the `trace` contamination tag. No class starts the trace collector by default, so pass `--collect trace` explicitly.
- **Time:** Allow about 15 minutes for bring up, one traced run and teardown (estimated), plus one image build with the trace layer.
- **Setup:** Follow the [hub](README.md) to configure `PATH` and `PX_OUT`, and confirm that only one cluster runs on the host. The trace server and its sampler come from PHOENIX-8071, so build from the integration branch that carries both PHOENIX-8070 and PHOENIX-8071. A tree without the `phoenix-tracing-sampler` and `phoenix-trace-server` modules builds an image without the trace layer, and a traced request then gives an untraced cluster (see "If it goes wrong").

Offline command outputs in this guide follow the formats of the tools. Live cluster outputs are illustrative until a live run on the integration branch confirms them, and 48 GiB figures remain estimates until run on a host of that size.

## Run it

1. **Build the image with the trace layer.** A dry run first tells whether the tree has the trace server modules. Then build:

   ```sh
   px-cluster build --dry-run -e PX_TRACE=1 | grep trace_skip
   px-cluster build -e PX_TRACE=1
   ```

   ```text
   ... INFO  px-cluster: built the image px-harness:hbase-2.6.7-hadoop-3.4.3-profile-2.6
   ```

   No `trace_skip` row means that the tree has both modules. The build adds the sampler, the trace server and the assembly to the usual modules, and it stages the trace agent into the image.

2. **Bring up a traced cluster and write the workload.** The open loop Pherf scenario below runs a point lookup at 50 queries per second for 300 seconds (15000 operations). Replace it with the workload to trace:

   ```sh
   HOWTO="$PX_OUT/howto/trace"; mkdir -p "$HOWTO"
   px-cluster up --class validation --config dev/harness/docker/env/host-24g.env -e PX_TRACE=1
   cat >"$HOWTO/trace.sql" <<'EOF'
   CREATE TABLE IF NOT EXISTS PX_HOWTO.TRACE (
     K BIGINT NOT NULL PRIMARY KEY,
     AMOUNT INTEGER
   ) SALT_BUCKETS=6
   EOF
   cat >"$HOWTO/trace.xml" <<'EOF'
   <?xml version="1.0" encoding="UTF-8" standalone="yes"?>
   <datamodel name="howto_trace">
     <datamapping>
       <column><name>K</name><type>BIGINT</type><userDefined>true</userDefined>
         <dataSequence>SEQUENTIAL</dataSequence>
           <minValue>0</minValue><maxValue>1000000000</maxValue></column>
       <column><name>AMOUNT</name><type>INTEGER</type><userDefined>true</userDefined>
         <dataSequence>RANDOM</dataSequence>
           <minValue>1</minValue><maxValue>1000000</maxValue></column>
     </datamapping>
     <scenarios>
       <scenario tableName="PX_HOWTO.TRACE" rowCount="100000" name="howtoTrace">
         <coGeneration seed="13" blockSize="1000"/>
         <querySet concurrency="4" warmupExecutions="5">
           <openLoop arrival="POISSON" seed="13" lagPolicy="LATE">
             <stage durationMs="300000" rate="50"/>
           </openLoop>
           <query id="get" statement="SELECT AMOUNT FROM PX_HOWTO.TRACE WHERE K = 4242"/>
         </querySet>
       </scenario>
     </scenarios>
   </datamodel>
   EOF
   ```

   ```text
   ... INFO  compose.gen.sh: rendered 13 services for cluster default, class validation: 17120 MiB
   of container limits, 0 MiB of them on demand, into .../phoenix-harness/deploy/default
   ...
   ... INFO  px-cluster: cluster default is up
   ```

   The `rendered` entry is one line, wrapped here for display. The servers load the agent with the sampler `parentbased_always_off`, so a server traces only the requests that a sampled client sends. The trace server keeps its spans in the `PHOENIX_TRACE` tables of the cluster under test. The rows expire after one day, and the tables go away with the cluster. The trace server UI is published on the loopback address of the host only. The spans of each statement hold its SQL text by default, so the bundles of this cluster hold SQL text too. To trace real queries, add `-e PX_TRACE_STATEMENT_TEXT=0` at `up`.

3. **Pick a ratio.** The client sampler keeps each statement with the probability `PX_TRACE_RATIO`, which is 0.01 by default. The expected number of traces is the query rate times the run length times the ratio. Keep two bounds in mind:

   - The trace index of the bundle holds at most 100 pages of 500 traces, so keep a run below 50000 traces. A larger run hits the cap, and `collector.trace` becomes ADVISORY.
   - The trace server admits 50000 spans per second, with a burst of 200000 spans. The span rate is the query rate times the ratio times the spans of one trace. A point lookup makes a few spans, and a scan over many regions makes many more.

   The scenario above gives 15000 operations, so a ratio of 0.05 gives about 750 traces, which is enough for the slowest list and far below both bounds. A short `psql` script with a few statements can use a ratio of 1.

4. **Run the workload with the trace collector.** The ratio is an option of the run, so it goes on `px-run` and not on `up`:

   ```sh
   RUN="$(px-run pherf --collect trace -e PX_TRACE_RATIO=0.05 -- \
     --scenario "$HOWTO/trace.xml" --schema "$HOWTO/trace.sql")"
   px-bundle verdicts "$RUN" collector.trace
   ```

   ```text
   ... INFO  px-run: run 20261216T101512Z-t41k ends at SKIP (exit 0, ok)
   collector.trace  PASS  none  5 artifacts, see metrics/index.tsv
   ```

   The collector starts first and stops last. It arms client 0 right before the run verb, so the Pherf data load in the prepare verb is never traced. At stop it disarms the client, waits up to `PX_TRACE_DRAIN_S` (30 s) for the trace server to drain its queue, and exports the traces of the run window. The `pherf`, `psql` and `java-main` drivers all trace this way, with no driver change.

5. **Check the collector before you trust the traces.** A trace with lost spans looks faster than the request was. Read the index rows and the counters of the trace server:

   ```sh
   awk -F '\t' '$1 == "trace"' "$RUN/metrics/index.tsv"
   awk -F '\t' 'NR == 1 || ($1 == "-" && $5 != 0)' "$RUN/traces/counters.tsv"
   ```

   ```text
   trace  start     ok  traces/status-start.json  the status of the trace server
   trace  stop      ok  traces/status-stop.json  the status of the trace server
   trace  counters  ok  traces/counters.tsv  the change of each trace server counter over the run
   trace  index     ok  traces/index.tsv  748 traces in 2 pages
   trace  export    ok  traces/spans  100 traces, 3911680 bytes of span files
   identity  counter         start  stop   delta
   -         spans_accepted  12     21308  21296
   ```

   `PASS` means that no span was dropped, rate limited, rejected or lost, that the drain settled, that the export finished within its budget, that no exported trace has orphans or incomplete spans, and that the logs show no export failure. Any `fail` row makes `collector.trace` ADVISORY, and "If it goes wrong" names the fix for each one. Fix any loss before you read a trace. `traces/config.tsv` records the ratio, the agent version, the servers, the store kind, the site flag, the statement text mode and the UI mode of the run.

6. **Read the slowest traces and their critical path.** `px-report` writes `report/traces.tsv` and prints the ten slowest traces on standard error. Each span file holds one trace, with a flag on the spans of the critical path and the self time of each span. For each service it holds the time that its spans own on the critical path and their self time. The times on the critical path of all services add up to the duration of the trace. Self time is the time of a span that no child span covers, inside the interval of its parent, so concurrent spans can give a service more self time than the trace lasts:

   ```sh
   px-report "$RUN" >/dev/null
   ID="$(awk -F '\t' '$1 == 1 { print $2 }' "$RUN/report/traces.tsv")"
   jq -r '.services[] | [.service, (.criticalNs | tonumber) / 1e6, (.selfNs | tonumber) / 1e6,
     .spans, .errors] | @tsv' \
     "$RUN/traces/spans/$ID.json"
   jq -r '.spans[] | select(.critical) | [.service, .name, (.selfNs | tonumber) / 1e6] | @tsv' \
     "$RUN/traces/spans/$ID.json"
   ```

   ```text
   ... INFO  px-report: slowest trace 1: 4bf92f3577b34da6a3ce929d0e0e4736, 41.207 ms,
   phoenix.statement.query, services phoenix-client,hbase-regionserver, RegionServer spans yes
   ...
   hbase-regionserver  34.105  34.105  4   0
   phoenix-client      7.102   6.912   9   0
   phoenix-client      phoenix.statement.query      2.118
   phoenix-client      phoenix.query.execute        4.794
   hbase-regionserver  hbase.pb.ClientService/Scan  33.871
   ```

   The `slowest trace` entry is one line, wrapped here for display. The `services` array lists the service with the most time on the critical path first. In this sample the RegionServer owns 34 ms of the 41 ms, nearly all of it in one scan RPC. The root names are `phoenix.statement.query` for a query and `phoenix.statement.execute` for a mutation or a DDL statement. An explicit commit is a root of its own, `phoenix.connection.commit`, and an explicit rollback is `phoenix.connection.rollback`. A root with any other name is an HBase client call outside a Phoenix statement. A trace without RegionServer spans spent its time in the client.

7. **Open the UI.** The trace server UI shows the same traces, and the whole window, not only the exported ones:

   ```sh
   px-cluster endpoint traceserver 0 http
   ```

   ```text
   127.0.0.1  49231
   ```

   Open `http://127.0.0.1:49231/` in a browser on the host. The **Traces** view lists the recent traces with filters, **Trace** shows one trace as a waterfall, **Search** and **Session** show the traces of one `TRACE ON` session, **Operations** gives the count, the errors and the latency of each operation, **Service Map** shows the calls between services, and **Status** shows the ingest counters and the state of the queue and the writer. The UI has no authentication, which is why the harness publishes it only on the loopback address.

8. **Confirm each finding with an untraced A/B run.** The agent and the trace server add work to the cluster, so traced timing is ADVISORY. A trace tells where the time goes, and only an untraced comparison tells how much a change saves. Fix the cause, then bring the cluster down, bring it up again without `-e PX_TRACE=1`, and follow [A/B test a code or configuration change](ab-test-a-change.md). Keep profiling and tracing in separate runs too, because the profile and jfr samples of a traced run include the overhead of the tracer:

   ```sh
   px-cluster down
   ```

   ```text
   ... INFO  px-cluster: cluster default is down
   ```

## Read the answer

| What you found | What it means | What to do next |
|---|---|---|
| `collector.trace ADVISORY` | The trace evidence is incomplete. | Fix the cause that the first fail row names, as "If it goes wrong" shows, and run again. |
| The RegionServer owns most of the critical path of the slowest traces | The time goes to server work, such as a scan, a filter or a coprocessor. | Profile the RegionServers in a separate untraced run with [Find hot code with flamegraphs](find-hot-code-with-flamegraphs.md). |
| The client owns most of the critical path, outside a scan, or a trace has no RegionServer spans | The time goes to compilation, metadata lookups or result merging in the client. | Look for `SYSTEM.CATALOG` calls and metadata spans in the critical path, and see the read example of [Root-cause a missed SLA or a latency regression](root-cause-a-latency-miss.md). |
| Many short RPC spans in the critical path, one after another | The request makes many round trips. | Look at the plan of the statement, the salting and the batch size, and compare the counts per operation with the `jmx` collector in an untraced run. |
| A `phoenix.mutation.batch.retry` span in a slow trace | A metadata cache miss made the client retry the writes. | Check the `UPDATE_CACHE_FREQUENCY` of the table. |
| The slowest traces have different root names | Several kinds of statement compete for the tail. | Filter `traces/index.tsv` by `root_name` and read each kind on its own. |
| Error traces in the span files | Some requests failed, and the export keeps the slowest of them. | Read the `status` and `statusMessage` of the failed spans. |

To **confirm the fix**, run replicates for both sides on untraced clusters with [A/B test a code or configuration change](ab-test-a-change.md), using the measurement class, the same host file and `--config` files, and the same collector set on both sides.

## If it goes wrong

| Symptom | Cause | Action |
|---|---|---|
| `PX_TRACE=1 skipped: the tree has no trace server modules` at build, or a `trace_skip tree` row | The tree lacks `phoenix-tracing-sampler` or `phoenix-trace-server`. | Build from the integration branch that carries PHOENIX-8070 and PHOENIX-8071. |
| `PX_TRACE=1 skipped: ..., so cluster default is untraced` at `up`, and a `trace warn` preflight row | The image has no staged trace agent, or the tree has no trace server modules. | Run `px-cluster build -e PX_TRACE=1` from a tree with the modules, then bring the cluster up again. |
| `PX_TRACE=1 skipped: the pherf image has no staged trace agent of the same version, ...` at `up` | The cluster has the fleet tier, and the Pherf image has no trace agent, or one of another version. | Run `px-cluster build -e PX_TRACE=1` again, so that both images stage the same agent. |
| `collector.trace SKIP ... PX_TRACE=1 was skipped at up, ...` | The cluster came up untraced for the reason given. | Fix that reason as in the row above. |
| `collector.trace SKIP ... the cluster has no trace server, deploy with PX_TRACE=1` | The cluster came up without `PX_TRACE=1`. | Bring it down and up again with `-e PX_TRACE=1`. |
| `collector.trace SKIP ... traceserver 0 has no px-trace-api` | The image is older than the trace collector. | Rebuild with `px-cluster build -e PX_TRACE=1`. |
| `the trace server traceserver 0 did not become ready` at `up` | The store does not answer, or the store settings are wrong. | Read `px-cluster logs traceserver 0`, fix the cause, such as the store URL or the store settings, or deploy again with `PX_TRACE=0`. |
| A `trace loss` fail row, for example `spans_dropped 120` or `spans_rate_limited 4000` | A burst overflowed a queue or the rate limit of the trace server. | Lower `PX_TRACE_RATIO`, or raise the ingest limits through the `conf-overlay` hook, as docs/PLUGINS.md shows. |
| A `trace loss` fail row that names `root_server_kind` or `root_server_service` | A server started a trace of its own, which the server sampler must prevent. | Read the `cluster.trace` verdict, which checks the agent settings of each HBase server. |
| `the trace server accepted no span at ratio 0.05` | The client sent no span, or the spans never reached the trace server. | Look for `Failed to export` in the driver logs of the run, and check that client 0 runs the driver. |
| `the trace server did not drain in 30s` | The writer is slower than the ingest. | Raise `PX_TRACE_DRAIN_S` for the run, or lower the ratio. |
| `the index walk stopped at 100 pages` | The run made more than 50000 traces. | Lower the ratio, as step 3 shows. |
| `export budget reached after N traces`, or `export deadline reached` | The span files ran out of the byte budget or of time. | Raise `PX_TRACE_EXPORT_MIB`, or lower `PX_TRACE_KEEP`. |
| `N traces with orphans or incomplete spans` | Spans of the exported traces are missing. | Treat as loss: lower the ratio, and check the counters. |
| `export or store failures in the logs of ...` | An agent failed to export, or the trace server logged an ERROR after it started. | Read the logs that the row names. A TLS or SASL failure of a secured store shows in the trace server log. |
| A `trace_disarm fail` plan row, and the `trace` tag text `the fleet can still sample at the ratio of an earlier run` | The reset of the Pherf agents to ratio 0 failed before the run. | Read `logs/collect.log` of the run, fix the agent that it names, and run again. |
| `profile and jfr samples include the tracer overhead` | The run collected `trace` together with `profile` or `jfr`. | Profile in a separate run on an untraced cluster. |
| `px-cluster endpoint traceserver 0 http` exits 6 | The cluster came up with `PX_TRACE_UI=0`. | Bring it up again without `-e PX_TRACE_UI=0`. |
| A run aborts with exit 3 while the trace server is down | The trace server stopped during the run, and a stopped role is an anomaly. | Read `px-cluster logs traceserver 0`, fix the cause, and bring the cluster up again. |
| `up DIR` exits 2: `the deployment DIR was rendered without PX_TRACE=1, and the image ... has the staged trace agent` | An untraced render meets a traced image. | Render it again with `PX_TRACE=1`, or bring it up with `PX_TRACE=0`. |
| `PX_TRACE=1 needs the harness target` (exit 2) | The servers of an external cluster do not send spans to the harness trace server. | Use `PX_TRACE=0` with `PX_PHERF_TARGET=external`. |

To **return to an untraced cluster**, run `px-cluster down` and bring the cluster up again without `-e PX_TRACE=1`. A plain `px-cluster up` of a traced image gives an untraced cluster. For any other failure, see [Diagnose a failed run](harness-tools-and-bundles.md#diagnose-a-failed-run).

## Automate it

The `px-run` command [exits](harness-tools-and-bundles.md#exit-codes) with code 0 when the verdicts are `PASS`, `SKIP` or `ADVISORY`. An automated agent therefore checks `px-bundle verdicts "$RUN" collector.trace` and reads any trace only when it reports `PASS`. A `SKIP` means that no trace exists, and an `ADVISORY` means that the traces may lack spans. The first row of `report/traces.tsv` after the header names the slowest trace, and its span file gives the critical path with `jq`. An agent never takes a timing claim from a traced run. It confirms each finding with an untraced A/B run, as [Let an agent validate its own change](agent-driven-performance-validation.md) shows.

## Variants

### Trace a psql script or a suite

`px-run psql` and `px-run java-main` trace the same way as Pherf. For a suite, run `px-suite -e PX_COLLECTORS=trace SUITE`, and the suite passes the setting to each run. A window by hand with `px-collect start --collect trace` arms only the client JVMs and the running Pherf agents of that collection, so the `px-run` calls inside the window run untraced.

`TRACE ON` in a psql script and the `phoenix.trace.*` client properties keep working. The sampler honors the roots that they request at their own ratio.

### The trace switches

| Switch | Default | Effect |
|---|---|---|
| `PX_TRACE` | `0` | `1` deploys the trace server and loads the agent in the Master and the RegionServers. |
| `PX_TRACE_UI` | `1` | `0` keeps the UI inside its container. The port is neither published nor probed, and `px-cluster endpoint` refuses it. |
| `PX_TRACE_STATEMENT_TEXT` | `1` | `0` leaves the SQL text out of the spans and the bundles. |
| `PX_TRACE_STORE_URL` | empty | The JDBC URL of an external trace store. |
| `PX_TRACE_STORE_CONF` | empty | The host directory of the site files of a secured external store. |
| `PX_TRACE_RATIO` | `0.01` | Run option: the sampling ratio of the client JVMs, from 0 to 1. |
| `PX_TRACE_KEEP` | `50` | Run option: the number of slowest traces and of error traces to export, from 1 to 500. |
| `PX_TRACE_DRAIN_S` | `30` | Run option: the bound of the drain at collector stop, in seconds. |
| `PX_TRACE_EXPORT_MIB` | `256` | Run option: the byte budget of the span files. |

Give the cluster switches at `up` and the run options on `px-run`, `px-collect start` or `px-suite`.

### Use an external store

By default the trace tables live on the cluster under test. The writes of the trace server then go to the same RegionServers as the workload, and the tables add to the region count. Use an external store when that load must stay off the cluster, or when traces must outlive the cluster. The store must meet these requirements:

- It runs a Phoenix server that accepts the client of `PX_PHOENIX_HBASE_PROFILE`.
- The trace server identity has the rights to create and alter the trace tables and to read and write them.
- Only one traced harness cluster uses the store at a time.
- The bootstrap servers of the URL are reachable from the trace server container, and so are the host names that the store servers register, because the client connects to those names after the bootstrap.
- No preflight probes the store. A wrong URL shows as a trace server that does not become ready.

The `+rpc` form is the default and recommended form. Each host takes its own port after an escaped colon, so hosts with different ports work:

```text
jdbc:phoenix+rpc:rs1\:16020,rs2\:16020,rs3\:16021
```

When all hosts share one port, a port field after the host list also works, as in `jdbc:phoenix+rpc:rs1,rs2,rs3:16020`. The shell drops the backslash of an unquoted value, so put the whole setting in single quotes on the command line:

```sh
px-cluster up --class validation --config dev/harness/docker/env/host-24g.env -e PX_TRACE=1 \
  -e 'PX_TRACE_STORE_URL=jdbc:phoenix+rpc:rs1\:16020,rs2\:16021'
```

An env file keeps the backslash too, because the harness reads its values raw. Write `PX_TRACE_STORE_URL=jdbc:phoenix+rpc:rs1\:16020,rs2\:16021` in a file and pass it with `--config`. The harness refuses a URL that holds `=`, and it refuses the unescaped form `rs1:16020,rs2:16021` with a message that names the escaped colon and the quoting. It also refuses the host list `none`, a `+rpc` host without a port and without a port field, and a URL with `PX_TRACE=0`. No message holds the value.

The `+master` form, the `+zk` form and the bare form `jdbc:phoenix:...` also work, but they are deprecated: HBase deprecates the MasterRegistry since 2.5.0 and the ZooKeeper registry since 2.6.0. The bare form always means ZooKeeper. A ZooKeeper form needs the root node in the URL, or `zookeeper.znode.parent` in the store site files, when the store does not use `/hbase`.

The trace server creates its tables in the `PHOENIX_TRACE` schema of the store on its first start. The rows expire after one day, but the tables stay on the store. To remove them, run these statements against the store with a Phoenix client:

```sql
DROP TABLE IF EXISTS PHOENIX_TRACE.SPANS;
DROP TABLE IF EXISTS PHOENIX_TRACE.TRACES;
DROP TABLE IF EXISTS PHOENIX_TRACE.DELETED;
DROP TABLE IF EXISTS PHOENIX_TRACE.OPS;
DROP SCHEMA IF EXISTS PHOENIX_TRACE;
```

The indexes of `TRACES` drop with it. Run `DROP SCHEMA` only when the store maps the schema to a namespace.

### Use a secured store

A secured store needs site files, and the operator keeps them in one flat directory outside the repository, for example `$HOME/px-trace-store`. Name it with `PX_TRACE_STORE_CONF` together with the URL. The harness checks the directory at `up`. It must hold `hbase-site.xml`, every entry must be a readable regular file whose name has only letters, digits and `. _ -`, and the total must stay within 1 MiB. Only the trace server mounts the directory, read only at `/var/lib/px/trace-store`, so the site files name every other file by its absolute path under that mount. The directory can hold these files:

| File | Content |
|---|---|
| `hbase-site.xml` | The store connection, the TLS keys and the Kerberos keys. Required. |
| `core-site.xml` | `hadoop.security.authentication=kerberos` for a Kerberos store, and the credential provider path. |
| `krb5.conf` | The Kerberos realm and its KDC. The trace server reads it only when it exists. |
| `jaas.conf` | The JAAS `Client` section for SASL to ZooKeeper, only for a deprecated ZooKeeper form. |
| `tracer.keytab`, `truststore.jks`, `keystore.jks` and similar | The key material that the site files name. |

For mutual TLS on the HBase RPC, set `hbase.client.netty.tls.enabled=true`, the `hbase.rpc.tls.truststore.*` keys and the `hbase.rpc.tls.keystore.*` keys in `hbase-site.xml`. RPC TLS needs an HBase 2.6 profile. The TLS passwords can stay out of the site file through a credential provider, with `hadoop.security.credential.provider.path` pointing to a store under the mount. For ZooKeeper TLS on a deprecated ZooKeeper form, set `hbase.zookeeper.property.client.secure=true`, `hbase.zookeeper.property.clientCnxnSocket=ClientCnxnSocketNetty` and the `hbase.zookeeper.property.ssl.*` keys, and prefer the `ssl.keyStore.passwordPath` and `ssl.trustStore.passwordPath` keys, which name password files under the mount. The socket takes its short name, because the client jar relocates ZooKeeper.

For Kerberos, the trace server logs in from a keytab. `core-site.xml` sets `hadoop.security.authentication=kerberos`, because the login reads only that file. `hbase-site.xml` sets `hbase.security.authentication=kerberos`, the principals of the store servers, and `phoenix.traceserver.kerberos.principal` and `phoenix.traceserver.kerberos.keytab`, with the same values in `hbase.myclient.principal` and `hbase.myclient.keytab`. Use a fully qualified principal, not `_HOST`, with the rights to create the trace tables. Leave out `hbase.client.keytab.file` and `hbase.client.keytab.principal`. The HBase client reads them on each connection. When their principal differs from the trace server principal, it logs in again and replaces the login of the trace server. That login never resolves `_HOST`. The client renews the ticket from the keytab by itself. For a deprecated ZooKeeper form with SASL, `jaas.conf` holds a `Client` section with `useKeyTab=true`, `useTicketCache=false`, the principal and the keytab path under the mount. The trace server uses no ticket cache, no `kinit` and no password.

The KDC and the store servers must be reachable from the trace server container, and the user of the image must be able to read every file in the directory. A Kerberos store marks the cluster as secure. The harness keeps the plain ingest and UI listeners of the trace server on the cluster network with the listener security key `phoenix.traceserver.security.require-secure-listeners` set to `false`, and the trace server logs a warning about it at startup. The harness and the bundles never hold the store material: the name check refuses the keys that the harness owns, and `px-bundle validate` fails a bundle that holds a private key or a site file password.

### Trace on Kubernetes

On px-k3d the same switches work, and the harness renders the store directory as the Secret `px-trace-store` of the cluster namespace. On another Kubernetes cluster the operator imports the Secret from the same directory and names it with `PX_K8S_TRACE_SECRET`. The UI is reachable only through the port forward of `px-cluster endpoint`. docs/backends.md, The trace server on Kubernetes, gives the import command, the preflight rows and the mesh behavior.

### The Distributed Pherf fleet

On a cluster with the fleet tier, client 0 and the Pherf agents of the fleet trace. The agents report as the service `pherf-agent`, and the `service.instance.id` of each span names the agent. The `trace` collector arms every running agent at the sampling ratio of the run, and it sets each agent back to ratio 0 at the end. Before each run, `px-run` also resets the running agents to ratio 0, so an earlier traced run never leaves the fleet sampling. The fleet traces the requests of the Pherf JVMs that the agents start, and it still adds load, so measure the fleet load on an untraced cluster.
