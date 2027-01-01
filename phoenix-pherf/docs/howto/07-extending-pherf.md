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

# How to extend Pherf with providers, report sections, metrics sinks and generators

Pherf discovers extensions on its class path, so a single jar can add a connection provider, report entries, a metrics sink, or a column generator without modifying Pherf. This guide shows how to pick an extension hook and follow its contract, builds and tests a metrics sink end to end, and summarizes the checks required when contributing changes to Pherf. For performance evaluation workflows, see the [harness HOWTOs](../../../dev/harness/docs/howto/README.md); for writing test harness plug-ins, see [PLUGINS.md](../../../dev/harness/docs/PLUGINS.md).

## What you need

- Complete the Pherf build and create `pherf-env.sh` from [How to run your first Pherf workload on a cluster](01-first-pherf-run.md), using `javac` and `jar` from the same JDK 17 installation. The launcher sets `PHERF_CP` for compiling against Pherf and appends `PHERF_EXT` (a `:`-separated list of extension jars) to the `pherf` class path.
- Steps 1 to 3 run offline and take about 5 minutes. Step 4 takes about a minute and needs `nc`, `jq`, and the cluster and loaded table from the first-run guide (after its load step and before its clean-up step).
- Run extensions with standalone Pherf rather than a harness cluster: the harness Pherf driver does not stage extension jars into the client container, and a sink targeting `127.0.0.1` would send traffic only inside that container.
- Run the setup block below in every new shell session, and run all Pherf commands from `$HOWTO/work`, where Pherf writes `RESULTS` and `RESULTS_HDR`.

```sh
export PX_OUT="${PX_OUT:-$HOME/phoenix-harness}"
HOWTO="$PX_OUT/howto/p07"; mkdir -p "$HOWTO/work"
. "$PX_OUT/howto/pherf-env.sh"
mkdir -p "$HOWTO/ext/src/howto/pherf" "$HOWTO/ext/classes/META-INF/services" "$HOWTO/ext/probe"
cd "$HOWTO/work"
ZK="zk1.example.invalid,zk2.example.invalid,zk3.example.invalid:2181"
EXT="$HOWTO/ext/howto-pherf-ext.jar"
```

Outputs for offline steps are deterministic and come from direct runs of these commands; the cluster run output is synthesized from an earlier run on the 24 GiB reference host.

## Pick an extension point

The three service provider interfaces live in `org.apache.phoenix.pherf.spi` and are loaded through `java.util.ServiceLoader`. A custom column generator is named directly in the scenario XML instead.

| You want to | Implement | Register with | How many | Pherf calls it |
|---|---|---|---|---|
| Wrap or pool connections, add authentication or tracing | `spi.ConnectionProvider` | `META-INF/services` | at most one | on every connection open, with the JDBC URL and the resolved properties |
| Add your own entries to the XML report | `spi.ReportSection` | `META-INF/services` | any | each time the XML report of a data model is written |
| Send per-operation metrics to a monitoring system | `spi.MetricsSink` | `META-INF/services` | any | once per metric of each measured operation, on the operation thread |
| Generate column values the rules cannot | `rules.RuleBasedDataGenerator` (and `rules.IndexedDataGenerator` for co-generation) | `<generatorClass>` in the column rule | one per column | for each value of that column |

- **Connection provider.** Returns a `Connection` for a JDBC URL and properties. Implementations can delegate to `ConnectionProvider.DEFAULT` (which uses `DriverManager`) and wrap the returned connection. When `-connectionCache` sits in front of the provider, the provider sees only physical connection opens, so counting its calls measures cache effectiveness.
- **Report section.** `getName()` sets the section prefix, and `getEntries(DataModelResult)` returns key-value entries serialized as `NAME.KEY` under the `sections` element of the XML report. The `sections` element is omitted when no report section is registered. Implementations must not mutate the result object.
- **Metrics sink.** For every measured operation, Pherf calls `record(name, tags, value)` twice: once with `<kind>.elapsed_ms` (elapsed time in ms) and once with `<kind>.rows` (row count). Empty tags are omitted, warmup executions emit nothing, and sinks must be thread-safe:
  - `query`, `scan`, or `delete`: one query execution, where the duration is service time in ms rounded half-up and tags are `scenario`, `query`, `tenant`, and `outcome` (`ok`, `timeout`, or `error`). The metric kind matches the query type and the operation label in the latency report.
  - `load`: one row of the data load summary for a table load or scenario DDL execution, tagged with `table`.
  - `operation`: one `-mt` multi-tenant operation, tagged with `scenario`, `operation`, `type`, `tenant`, `tenant_group`, and `status` (see [How to generate Phoenix types, documents and tenant workloads](05-types-and-multi-tenant.md)).
- **Column generator.** `<generatorClass>` names a `RuleBasedDataGenerator` implementation with a public `(Column)` constructor packaged in a jar on `PHERF_EXT`. Under co-generation, `IndexedDataGenerator.valueAt(index, seed)` computes each value as a pure function of the row index so readers produce the same values as writers; without that interface, the generator maintains its own sequence (see [How to generate verifiable data with co-generation](04-co-generation.md) and [the Pherf README, Co-generation](../../README.md#co-generation)).

```java
public interface RuleBasedDataGenerator {
  DataValue getDataValue();
}

public interface IndexedDataGenerator {
  DataValue valueAt(long index, long seed);
}
```

```xml
<column>
  <type>VARCHAR</type>
  <userDefined>true</userDefined>
  <name>CODE</name>
  <generatorClass>howto.pherf.OrderCodeGenerator</generatorClass>
</column>
```

- **StartGate.** `org.apache.phoenix.pherf.workload.StartGate` is an internal coordination hook rather than a user extension point; Distributed Pherf uses it to release a fleet of agents at the same epoch (see [the Distributed Pherf README, Start synchronization](../../../phoenix-pherf-distributed/README.md#start-synchronization)).

## Rules for every extension

### Registration

An extension jar registers an implementation by including a file under `META-INF/services/` named after the full interface name, with one implementation class name per line. No Pherf flag or system property is needed to enable it. Pherf loads each service interface once per JVM using the thread context class loader and calls report sections and metrics sinks in class path order (`PHERF_EXT="$EXT" pherf ...`). Because the `pherf` launcher passes all of its arguments directly to Pherf, supply extension `-D` properties through `JAVA_TOOL_OPTIONS`, for example `JAVA_TOOL_OPTIONS=-Dhowto.statsd.port=9125 pherf ...`.

### Keep sinks and sections cheap

A metrics sink runs directly on the operation thread right after the operation finishes. In closed-loop mode it runs inside the lock that serializes query executions, so a slow sink lowers throughput for the whole run. In open-loop mode a slow sink ties up a worker thread and adds scheduling lag, raising measured response time (see [service time and response time][svc]). A sink must never block: send non-blocking UDP datagrams or enqueue measurements for a background thread to drain. A report section likewise runs on every report write (about once per second in a closed loop while holding the same lock) and should stay lightweight.

### When an extension fails

| Failure | What Pherf does | What you see |
|---|---|---|
| More than one `ConnectionProvider` registered | fails the first connection open | `More than one org.apache.phoenix.pherf.spi.ConnectionProvider is registered: [...]` with every class; keep one |
| The provider throws | the exception reaches the caller; that operation fails | the operation's error |
| A section or sink throws a `RuntimeException` | logs a WARN and goes on; a sink's first failure only is logged, and later records still reach it so it can recover | one WARN per failing sink |
| A registration cannot load (missing class, no public no-argument constructor, constructor throws) | latches the failure; every later use of that interface throws `IllegalStateException` | the run fails at first use with `Cannot load the registered <interface> implementations`, cause in the stack trace |

## Build, check and run a metrics sink

1. Write the metrics sink implementation. It sends each metric as a single StatsD UDP datagram (non-blocking, so dropped packets never stop the run) to the endpoint given by `howto.statsd.host` and `howto.statsd.port` (default `127.0.0.1:8125`).

```sh
cat > "$HOWTO/ext/src/howto/pherf/StatsdSink.java" <<'EOF'
package howto.pherf;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.phoenix.pherf.spi.MetricsSink;

/**
 * Sends each Pherf metric as one StatsD line over UDP: name,tag=value,...:value|ms for
 * elapsed_ms, |c for rows. UDP does not block the worker that records the metric.
 */
public class StatsdSink implements MetricsSink {
  private final InetSocketAddress target = new InetSocketAddress(
    System.getProperty("howto.statsd.host", "127.0.0.1"),
    Integer.getInteger("howto.statsd.port", 8125));
  private final DatagramSocket socket;

  public StatsdSink() throws SocketException {
    socket = new DatagramSocket();
  }

  @Override
  public void record(String name, Map<String, String> tags, long value) {
    StringBuilder line = new StringBuilder("pherf.").append(name);
    for (Map.Entry<String, String> tag : tags.entrySet()) {
      line.append(',').append(tag.getKey()).append('=').append(tag.getValue());
    }
    line.append(':').append(value).append(name.endsWith(".rows") ? "|c\n" : "|ms\n");
    byte[] bytes = line.toString().getBytes(StandardCharsets.UTF_8);
    try {
      socket.send(new DatagramPacket(bytes, bytes.length, target));
    } catch (IOException e) {
      // A lost metric must not stop the run.
    }
  }
}
EOF
```

<!-- The steps keep one number sequence through the whole guide. -->
<!-- markdownlint-disable MD029 -->

2. Write the service descriptor, compile the source against the Pherf class path, and package the jar.

```sh
echo howto.pherf.StatsdSink \
  > "$HOWTO/ext/classes/META-INF/services/org.apache.phoenix.pherf.spi.MetricsSink"
"$JAVA_HOME/bin/javac" --release 11 -cp "$PHERF_CP" -d "$HOWTO/ext/classes" \
  "$HOWTO"/ext/src/howto/pherf/*.java
"$JAVA_HOME/bin/jar" --create --file "$EXT" -C "$HOWTO/ext/classes" .
"$JAVA_HOME/bin/jar" --list --file "$EXT" | grep -v '/$'
```

```text
META-INF/MANIFEST.MF
META-INF/services/org.apache.phoenix.pherf.spi.MetricsSink
howto/pherf/StatsdSink.class
```

Confirm that the jar contains both the `META-INF/services/` descriptor and the compiled class file. `--release 11` targets JDK 11 and newer; pick the release matching your oldest runtime JDK. Code contributed to Pherf itself must remain compatible with Java 8 source level (see Contributing to Pherf below).

3. Check service discovery offline with `ListExtensions`, which queries `ServiceLoader` the same way Pherf does. Compile it outside the jar so the packaged archive holds only the extension classes.

```sh
cat > "$HOWTO/ext/probe/ListExtensions.java" <<'EOF'
import java.util.ServiceLoader;
import org.apache.phoenix.pherf.spi.ConnectionProvider;
import org.apache.phoenix.pherf.spi.MetricsSink;
import org.apache.phoenix.pherf.spi.ReportSection;

/** Prints the extensions that ServiceLoader finds on the class path, as Pherf finds them. */
public class ListExtensions {
  public static void main(String[] args) {
    for (Class<?> type : new Class<?>[] { ConnectionProvider.class, ReportSection.class,
      MetricsSink.class }) {
      for (Object found : ServiceLoader.load(type)) {
        System.out.println(type.getSimpleName() + " " + found.getClass().getName());
      }
    }
  }
}
EOF
"$JAVA_HOME/bin/javac" -cp "$PHERF_CP" -d "$HOWTO/ext/probe" \
  "$HOWTO/ext/probe/ListExtensions.java"
"$JAVA_HOME/bin/java" -cp "$PHERF_CP:$EXT:$HOWTO/ext/probe" ListExtensions 2>/dev/null
```

```text
MetricsSink howto.pherf.StatsdSink
```

The output lists one line per discovered service (custom column generators do not appear because they are not loaded through `ServiceLoader`). If a line is missing, check that the descriptor file name matches the full interface name and that the jar is on the class path.

4. Start a local UDP listener, run the scenario from the first-run guide with the extension jar on the class path, and compare the captured query counts.

```sh
SCENARIO="$PX_OUT/howto/p01/conf/scenario/howto_events_scenario.xml"
nc -lu 8125 >"$HOWTO/statsd.txt" & NC=$!
PHERF_EXT="$EXT" pherf -z "$ZK" -q -disableSchemaApply -label sink -scenarioFile "$SCENARIO" \
  2>"$HOWTO/sink.log"
kill "$NC"
grep -c '^pherf\.query\.elapsed_ms' "$HOWTO/statsd.txt"
jq '[.histograms[] | select(.phase == "steady" and (.operation | startswith("query:")))
  | .count] | add' RESULTS_HDR/LATENCY_sink.json
```

```text
3000
3000
```

Both commands print 3000 (3 queries x 1,000 executions each; warmup executions emit nothing). Dropped UDP packets make the StatsD count slightly lower, while a much lower count usually means the listener started late or bound a different port. On the other hand, a failed execution (outcome `error`) is sent to the metrics sink but omitted from the latency report, so errors make the StatsD count higher than the latency report count. Each query line looks like `pherf.query.elapsed_ms,scenario=events,query=count,outcome=ok:16|ms` (service time in ms). For microsecond distributions and open-loop response times, use the latency report as described in [How to read Pherf results, grade a run and compare replicates](06-results-verdict-and-analysis.md). When done, use the clean-up step in [How to run your first Pherf workload on a cluster](01-first-pherf-run.md) to drop its table.

<!-- markdownlint-enable MD029 -->

## Contributing to Pherf

Before submitting changes to Pherf, run these checks from the repository root. CI also runs `spotless:check`, which passes after `spotless:apply` formats the code:

```sh
mvn -pl phoenix-pherf -Dskip.code-coverage -DPhoenixPatchProcess test
mvn -pl phoenix-pherf -DskipTests clean verify
mvn -pl phoenix-pherf spotless:apply && mvn -N spotless:apply
mvn -pl phoenix-pherf apache-rat:check
```

Each integration test class starts an embedded HBase mini-cluster and takes about 4 minutes, so run a single IT class and narrow to a single test method when possible:

```sh
mvn -pl phoenix-pherf verify -DPhoenixPatchProcess -Dskip.code-coverage \
  -DskipParallelStatsEnabledTests=true -DskipParallelStatsDisabledTests=true \
  -Dit.test=NativeTypesIT -Dtest=NoSuchUnitTest
```

Contribution guidelines:

- **Unit tests first.** Add a unit test for every new behavior that fails before the change and passes after it. Do not run the unit test suite in offline mode (`-o`).
- **Child JVM tests.** End-to-end tests use the harness in `src/test/java/org/apache/phoenix/pherf/run` (`ChildJvm`, `FakePhoenixDriver`, and `Records`) to run Pherf in an isolated child JVM against a mock Phoenix JDBC driver that records every connection and statement without starting a cluster.
- **Integration tests sparingly.** Cover logic with unit tests and child JVM tests first. Add an integration test (IT) only when a live cluster is required (such as a type round-trip) and run that IT class on its own.
- **Compatibility.** Keep existing scenarios, CLI flags, and outputs backward-compatible, and do not alter the golden files under `src/test/resources/golden`, which lock the CLI options and default CSV/XML formats.
- **Java 8 source level.** Keep code compatible with Java 8 (no `var`, `List.of`, `Map.of`, switch expressions, or text blocks).
- **Banned imports.** The build enforcer rejects direct imports from `com.google.common`, `org.apache.commons.cli`, `commons-logging`, `commons.lang`, and `commons.collections`; use the shaded packages under `org.apache.phoenix.thirdparty` instead.
- **No new dependencies.** Do not add dependencies without prior agreement; dependency analysis fails the build on unapproved warnings.
- **ASF header and line width.** Start every new file with the ASF license header and wrap lines at 100 columns or fewer.

## See also

- SPI interface definitions in `phoenix-pherf/src/main/java/org/apache/phoenix/pherf/spi`.
- [The Pherf README](../../README.md) for scenarios, co-generation, and CLI options.
- [LATENCY.md](../../LATENCY.md) for the latency report format used in step 4.
- [PLUGINS.md](../../../dev/harness/docs/PLUGINS.md) for extending the performance test harness.

[svc]: ../../../dev/harness/docs/howto/load-and-latency-concepts.md#service-time-and-response-time
