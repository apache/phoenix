(*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *)
---------------------------- MODULE Clock ----------------------------------------
(*
 * Countdown timer.
 *
 * Provides a single Tick action that advances all per-cluster
 * anti-flapping countdown timers by one tick toward 0. This follows
 * the explicit-time pattern from Lamport, "Real Time is Really
 * Simple" (CHARME 2005, Section 2). Time is modeled as an ordinary
 * variable, and lower-bound timing constraints (action cannot fire
 * until enough time passes) are expressed as enabling conditions on
 * the guarded action using a countdown timer that ticks to 0.
 *
 * The Tick action is guarded so it only fires when at least one
 * timer is still counting down (AntiFlapGateClosed). This prevents
 * useless stuttering ticks when all timers have already expired.
 *
 * Implementation traceability:
 *
 *   TLA+ action  | Java source
 *   -------------+--------------------------------------------------
 *   Tick         | Passage of wall-clock time.
 *)
EXTENDS SpecState, Types

---------------------------------------------------------------------------

(*
 * Advance all countdown timers by one tick toward 0.
 *
 * Each cluster's anti-flapping timer is decremented via
 * DecrementTimer (floor at 0). The action is enabled only when
 * at least one cluster has a timer still counting down
 * (AntiFlapGateClosed), preventing infinite stuttering at zero.
 *)
Tick ==
    /\ \E c \in Cluster : AntiFlapGateClosed(antiFlapTimer[c])
    /\ antiFlapTimer' = [c \in Cluster |-> DecrementTimer(antiFlapTimer[c])]
    /\ UNCHANGED <<writerVars, replayVars, envVars,
                   clusterState, outDirEmpty,
                   failoverPending, inProgressDirEmpty>>

============================================================================
