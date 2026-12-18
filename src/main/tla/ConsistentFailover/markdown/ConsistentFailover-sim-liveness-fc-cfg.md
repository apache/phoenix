<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ConsistentFailover-sim-liveness-fc.cfg -- FailoverCompletion Liveness Configuration

**Source:** [`ConsistentFailover-sim-liveness-fc.cfg`](../ConsistentFailover-sim-liveness-fc.cfg)

## Overview

This is the per-property simulation liveness configuration for the `FailoverCompletion` property. It uses `FairnessFC` (8 temporal clauses per cluster, 15 total with `Tick`) to verify that standby-side and abort transient states eventually resolve to a stable state.

### FailoverCompletion Critical Path

The `FailoverCompletion` property states:

```
FailoverCompletion == \A c \in Cluster :
    clusterState[c] \in {"STA", "AbTAIS", "AbTANIS", "AbTS"}
    ~> clusterState[c] \in {"AIS", "ANIS", "S"}
```

This is the most complex liveness property, requiring the most fairness clauses. The critical paths are:

**STA resolution:**
1. Replay machine completes (`ReplayAdvance`, `ReplayRewind`, `ReplayBeginProcessing`, `ReplayFinishProcessing` -- all WF)
2. HDFS becomes available (`HDFSUp` -- SF, needed for `shouldTriggerFailover()` HDFS reads)
3. `TriggerFailover` fires (SF, grouped with `AutoComplete` by `clusterState` exclusivity)

**Abort state resolution:**
1. `AutoComplete` fires (SF, requires `zkLocalConnected`)
2. `ZKLocalReconnect` re-enables `zkLocalConnected` (WF, ZLA)

**Timer:**
1. `Tick` advances anti-flapping timer (WF)

The `AutoComplete` and `TriggerFailover` are grouped under a single SF because they guard on mutually exclusive `clusterState` values (AbTS/AbTAIS/AbTANIS vs STA).

### Run Command

```bash
java -XX:+UseParallelGC \
  -Dtlc2.TLC.stopAfter=28800 \
  -cp tla2tools.jar:CommunityModules-deps.jar \
  tlc2.TLC ConsistentFailover.tla \
  -config ConsistentFailover-sim-liveness-fc.cfg \
  -simulate -depth 10000 -workers auto
```

## Configuration

```
SPECIFICATION SpecFC
```

Uses `SpecFC` = `Init /\ [][Next]_vars /\ FairnessFC`.

### Constants

```
CONSTANTS
    Cluster = {c1, c2}
    RS = {rs1, rs2}
    WaitTimeForSync = 2
    UseOfflinePeerDetection = FALSE
```

Same as the exhaustive safety model.

### Liveness Property

```
PROPERTY
    FailoverCompletion
```

### Invariants and Action Constraints

Same 6 invariants and 9 action constraints as the safety models.
