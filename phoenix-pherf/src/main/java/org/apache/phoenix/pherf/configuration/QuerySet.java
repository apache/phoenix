/*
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
 */
package org.apache.phoenix.pherf.configuration;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.xml.bind.annotation.XmlAttribute;
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlElementWrapper;
import org.apache.phoenix.pherf.PherfConstants;

public class QuerySet {
  private List<Query> query = new ArrayList<Query>();
  private String concurrency = PherfConstants.DEFAULT_CONCURRENCY;
  private long numberOfExecutions = PherfConstants.DEFAULT_NUMBER_OF_EXECUTIONS;
  private long executionDurationInMs = PherfConstants.DEFAULT_THREAD_DURATION_IN_MS;
  private ExecutionType executionType = ExecutionType.SERIAL;
  private Map<String, String> phoenixProperties;
  private Long warmupExecutions;
  private OpenLoop openLoop;
  private String profile;
  private List<OperationMix> mix;

  /**
   * List of queries in each query set
   */
  public List<Query> getQuery() {
    return query;
  }

  @SuppressWarnings("unused")
  public void setQuery(List<Query> query) {
    this.query = query;
  }

  /**
   * Target concurrency. This can be set as a range. Example: 3 1-4
   */
  @XmlAttribute
  public String getConcurrency() {
    return concurrency;
  }

  public void setConcurrency(String concurrency) {
    this.concurrency = concurrency;
  }

  /**
   * Number of execution of query per thread. Minimum of either number of executions or execution
   * duration is taken for each thread run
   */
  @XmlAttribute
  public long getNumberOfExecutions() {
    return numberOfExecutions;
  }

  public void setNumberOfExecutions(long numberOfExecutions) {
    this.numberOfExecutions = numberOfExecutions;
  }

  /**
   * Minimum concurrency level for a query set
   */
  public int getMinConcurrency() {
    return getConcurrencyMinMax(0);
  }

  /**
   * Maximum concurrency for a query set
   */
  public int getMaxConcurrency() {
    return getConcurrencyMinMax(1);
  }

  private int getConcurrencyMinMax(int idx) {
    if (null == getConcurrency()) {
      return 1;
    }
    String[] concurrencySplit = getConcurrency().split("-");
    if (concurrencySplit.length == 2) {
      return Integer.parseInt(concurrencySplit[idx]);
    }
    return Integer.parseInt(getConcurrency());
  }

  /**
   * This can be either SERIAL or PARALLEL
   */
  @XmlAttribute
  public ExecutionType getExecutionType() {
    return executionType;
  }

  public void setExecutionType(ExecutionType executionType) {
    this.executionType = executionType;
  }

  /**
   * Execution duration of query per thread. Minimum of either number of executions or execution
   * duration is taken for each thread run
   */
  @XmlAttribute
  public long getExecutionDurationInMs() {
    return executionDurationInMs;
  }

  public void setExecutionDurationInMs(long executionDurationInMs) {
    this.executionDurationInMs = executionDurationInMs;
  }

  /**
   * Returns the number of warmup executions to run for each query per thread prior to the measured
   * executions. Warmup samples are recorded only under the "warmup" latency phase. A null
   * (absent) or 0 value disables warmup.
   */
  @XmlAttribute
  public Long getWarmupExecutions() {
    return warmupExecutions;
  }

  public void setWarmupExecutions(Long warmupExecutions) {
    this.warmupExecutions = warmupExecutions;
  }

  /**
   * Returns the open-loop schedule configured for this query set, or null (when absent) to execute
   * in closed-loop mode. Only standard performance runs apply this schedule, whereas -diff and
   * -export runs ignore it.
   */
  public OpenLoop getOpenLoop() {
    return openLoop;
  }

  public void setOpenLoop(OpenLoop openLoop) {
    this.openLoop = openLoop;
  }

  /**
   * Returns the path to the workload profile file for this query set, specified either relative to
   * the scenario file or as an absolute path, or null (when absent) if no profile is configured.
   * During parsing, the open-loop schedule and operation mix defined in the profile are copied into
   * this query set.
   */
  @XmlAttribute
  public String getProfile() {
    return profile;
  }

  public void setProfile(String profile) {
    this.profile = profile;
  }

  /**
   * Returns the operation mix configured for an open-loop query set, where each scheduled arrival
   * executes a query of the kind selected by the mix, or null (when absent) to execute the queries
   * in turn.
   */
  @XmlElementWrapper(name = "mix")
  @XmlElement(name = "operation")
  public List<OperationMix> getMix() {
    return mix;
  }

  public void setMix(List<OperationMix> mix) {
    this.mix = mix;
  }

  @Override
  public String toString() {
    StringBuilder stringBuilder = new StringBuilder();
    for (Query q : query) {
      stringBuilder.append(q.getStatement() + ",");
    }
    return stringBuilder.toString();
  }

  /**
   * Returns the connection properties configured for this query set, which apply only to its
   * query connections. These properties override any scenario-level properties that share the same
   * key. They are only applied during performance runs executed by MultiThreadedRunner using the
   * thick driver, whereas -diff runs and the thin driver ignore them.
   */
  public Map<String, String> getPhoenixProperties() {
    return phoenixProperties;
  }

  public void setPhoenixProperties(Map<String, String> phoenixProperties) {
    this.phoenixProperties = phoenixProperties;
  }
}
