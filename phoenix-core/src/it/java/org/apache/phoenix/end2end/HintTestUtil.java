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
package org.apache.phoenix.end2end;

import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.util.VersionInfo;
import org.apache.phoenix.monitoring.MetricType;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.QueryUtil;

/**
 * Shared fixture for the filter seek-hint ITs: 53 tenants, three of them targets. The other tenants
 * sit between the targets, so a scan that cannot skip walks all of their rows.
 */
final class HintTestUtil {

  static final int[] TARGETS = { 5, 27, 49 };
  static final int ROWS_PER_TARGET = 5;
  static final int ROWS_PER_OTHER = 20;
  static final int TARGET_ROWS = TARGETS.length * ROWS_PER_TARGET;
  /** Non-target rows between the first and last target: tenants 6..48 except 27. */
  static final int OTHER_ROWS_IN_RANGE = 840;
  /** About 4x the rows a skipping scan reads, 14x below a crawling one. */
  static final int MAX_ROWS_SCANNED = 60;

  private static final int TENANTS = 53;

  private HintTestUtil() {
  }

  static String tenant(int i) {
    return String.format("TNT%012d", i);
  }

  static String id(int i) {
    return String.format("R%03d", i);
  }

  static int[] nonTargets() {
    int[] others = new int[TENANTS - TARGETS.length];
    int n = 0;
    for (int t = 0; t < TENANTS; t++) {
      if (!isTarget(t)) {
        others[n++] = t;
      }
    }
    return others;
  }

  /** Row keys of all target rows, in key order. */
  static List<String> targetRows() {
    List<String> rows = new ArrayList<>();
    for (int t : TARGETS) {
      for (int r = 0; r < ROWS_PER_TARGET; r++) {
        rows.add(tenant(t) + id(r));
      }
    }
    return rows;
  }

  static String inList(int[] tenants) {
    StringBuilder sb = new StringBuilder();
    for (int t : tenants) {
      sb.append(sb.length() == 0 ? "" : ", ").append('\'').append(tenant(t)).append('\'');
    }
    return sb.toString();
  }

  static void createTable(String url, String table, boolean twoFamilies) throws SQLException {
    String cols = twoFamilies ? "A.V VARCHAR, B.V VARCHAR" : "V VARCHAR";
    try (Connection conn = DriverManager.getConnection(url);
      Statement stmt = conn.createStatement()) {
      stmt.execute("CREATE TABLE " + table + " (TENANT_ID CHAR(15) NOT NULL, ID VARCHAR NOT NULL, "
        + cols + ", CONSTRAINT PK PRIMARY KEY (TENANT_ID, ID))");
    }
  }

  static void upsert(String url, String table, int[] tenants, int rowsPerTenant)
    throws SQLException {
    upsert(url, table, "V", tenants, rowsPerTenant);
  }

  static void upsert(String url, String table, String column, int[] tenants, int rowsPerTenant)
    throws SQLException {
    try (Connection conn = DriverManager.getConnection(url);
      PreparedStatement ps = conn.prepareStatement(
        "UPSERT INTO " + table + " (TENANT_ID, ID, " + column + ") VALUES (?, ?, 'x')")) {
      for (int t : tenants) {
        for (int r = 0; r < rowsPerTenant; r++) {
          ps.setString(1, tenant(t));
          ps.setString(2, id(r));
          ps.executeUpdate();
        }
      }
      conn.commit();
    }
  }

  static String explain(Connection conn, String sql) throws SQLException {
    try (Statement stmt = conn.createStatement();
      ResultSet rs = stmt.executeQuery("EXPLAIN " + sql)) {
      return QueryUtil.getExplainPlan(rs);
    }
  }

  /** Read metrics summed over tables. Read them after the result set is consumed. */
  static Map<MetricType, Long> readMetrics(ResultSet rs) throws SQLException {
    Map<MetricType, Long> total = new EnumMap<>(MetricType.class);
    for (Map<MetricType, Long> metrics : PhoenixRuntime.getRequestReadMetricInfo(rs).values()) {
      metrics.forEach((type, value) -> total.merge(type, value, Long::sum));
    }
    return total;
  }

  /** Every target row is visited, so a count below that means the metric is missing. */
  static void assertRowsScanned(long scanned) {
    assertTrue("rows scanned " + scanned + " < " + TARGET_ROWS + ": metric missing?",
      scanned >= TARGET_ROWS);
    assertTrue(
      "HBase " + VersionInfo.getVersion() + ": rows scanned " + scanned + " > " + MAX_ROWS_SCANNED,
      scanned <= MAX_ROWS_SCANNED);
  }

  /**
   * SCN query over the targets. Non-targets sit above the SCN, so the time range drops them.
   * Returns the query's read metrics.
   */
  static Map<MetricType, Long> assertScnQuerySkips(String url, String table) throws Exception {
    createTable(url, table, false);
    upsert(url, table, TARGETS, ROWS_PER_TARGET);
    long scn = tick();
    upsert(url, table, nonTargets(), ROWS_PER_OTHER);
    flush(table);
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    props.setProperty(PhoenixRuntime.CURRENT_SCN_ATTRIB, Long.toString(scn));
    props.setProperty(PhoenixRuntime.REQUEST_METRIC_ATTRIB, "true");
    String sql =
      "SELECT TENANT_ID, ID FROM " + table + " WHERE TENANT_ID IN (" + inList(TARGETS) + ")";
    try (Connection conn = DriverManager.getConnection(url, props)) {
      String plan = explain(conn, sql);
      assertTrue(plan, plan.contains("SKIP SCAN ON " + TARGETS.length + " KEYS"));
      List<String> rows = new ArrayList<>();
      Map<MetricType, Long> metrics;
      try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
        while (rs.next()) {
          rows.add(rs.getString(1) + rs.getString(2));
        }
        metrics = readMetrics(rs);
      }
      assertEquals(targetRows(), rows);
      assertRowsScanned(metrics.getOrDefault(MetricType.COUNT_ROWS_SCANNED, 0L));
      return metrics;
    }
  }

  /** A clock reading 5 ms clear of every write before it and after it. */
  static long tick() throws InterruptedException {
    Thread.sleep(5);
    long now = EnvironmentEdgeManager.currentTimeMillis();
    Thread.sleep(5);
    return now;
  }

  /** One flush, so a single HFile holds old and new cells and the time window cannot prune it. */
  static void flush(String table) throws Exception {
    BaseTest.getUtility().getAdmin().flush(TableName.valueOf(table));
  }

  /** Whether this HBase has the HBASE-29974 hooks. Reflection keeps old profiles compiling. */
  static boolean hooksSupported() {
    return hasHook(Filter.class, "getSkipHint") && hasHook(Filter.class, "getHintForRejectedRow")
      && hasHook(FilterList.class, "getHintForRejectedRow");
  }

  private static boolean hasHook(Class<?> c, String method) {
    try {
      c.getDeclaredMethod(method, Cell.class);
      return true;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }

  private static boolean isTarget(int t) {
    for (int target : TARGETS) {
      if (t == target) {
        return true;
      }
    }
    return false;
  }
}
