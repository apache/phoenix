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

import static org.apache.phoenix.end2end.HintTestUtil.OTHER_ROWS_IN_RANGE;
import static org.apache.phoenix.end2end.HintTestUtil.ROWS_PER_OTHER;
import static org.apache.phoenix.end2end.HintTestUtil.ROWS_PER_TARGET;
import static org.apache.phoenix.end2end.HintTestUtil.TARGETS;
import static org.apache.phoenix.end2end.HintTestUtil.TARGET_ROWS;
import static org.apache.phoenix.end2end.HintTestUtil.assertRowsScanned;
import static org.apache.phoenix.end2end.HintTestUtil.assertScnQuerySkips;
import static org.apache.phoenix.end2end.HintTestUtil.createTable;
import static org.apache.phoenix.end2end.HintTestUtil.explain;
import static org.apache.phoenix.end2end.HintTestUtil.flush;
import static org.apache.phoenix.end2end.HintTestUtil.hooksSupported;
import static org.apache.phoenix.end2end.HintTestUtil.id;
import static org.apache.phoenix.end2end.HintTestUtil.inList;
import static org.apache.phoenix.end2end.HintTestUtil.nonTargets;
import static org.apache.phoenix.end2end.HintTestUtil.targetRows;
import static org.apache.phoenix.end2end.HintTestUtil.tenant;
import static org.apache.phoenix.end2end.HintTestUtil.tick;
import static org.apache.phoenix.end2end.HintTestUtil.upsert;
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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.compile.ScanRanges;
import org.apache.phoenix.filter.RowKeyComparisonFilter;
import org.apache.phoenix.filter.SkipScanFilter;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.TestUtil;
import org.junit.Assume;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Raw time-ranged scans with a SkipScanFilter must seek past the tenants in between, not step
 * through every one of their rows.
 */
@Category(ParallelStatsDisabledTest.class)
public class FilterHintsIT extends ParallelStatsDisabledIT {

  private static final Logger LOGGER = LoggerFactory.getLogger(FilterHintsIT.class);

  private final String url = getUrl();

  @Test
  public void testRawScanSkipsOtherTenants() throws Exception {
    Assume.assumeTrue(hooksSupported());
    String table = generateUniqueName();
    createTable(url, table, false);
    upsert(url, table, nonTargets(), ROWS_PER_OTHER);
    long windowStart = tick();
    upsert(url, table, TARGETS, ROWS_PER_TARGET);
    long windowEnd = tick();
    flush(table);
    assertScanSkips(table, windowStart, windowEnd);
  }

  @Test
  public void testLaggingFamilySkips() throws Exception {
    Assume.assumeTrue(hooksSupported());
    String table = generateUniqueName();
    createTable(url, table, true);
    // Family B stays old, so the window prunes its store file: the empty column lives in family A,
    // the first family, so the in-window A.V writes never touch B.
    upsert(url, table, "A.V", nonTargets(), ROWS_PER_OTHER);
    upsert(url, table, "B.V", nonTargets(), ROWS_PER_OTHER);
    upsert(url, table, "B.V", TARGETS, ROWS_PER_TARGET);
    long windowStart = tick();
    upsert(url, table, "A.V", TARGETS, ROWS_PER_TARGET);
    long windowEnd = tick();
    flush(table);
    assertScanSkips(table, windowStart, windowEnd);
  }

  @Test
  public void testScnQuerySkips() throws Exception {
    Assume.assumeTrue(hooksSupported());
    assertScnQuerySkips(url, generateUniqueName());
  }

  @Test
  public void testDistinctWithDeletes() throws Exception {
    String table = generateUniqueName();
    execute("CREATE TABLE " + table + " (K1 VARCHAR NOT NULL, K2 INTEGER NOT NULL, V VARCHAR, "
      + "CONSTRAINT PK PRIMARY KEY (K1, K2))");
    upsertKeys(table, 1, 3, "a", "b", "c", "d");
    long scnA = tick();
    // Deleting only d's first rows leaves d visible through its last one.
    execute("DELETE FROM " + table + " WHERE K1 = 'b'",
      "DELETE FROM " + table + " WHERE K1 = 'd' AND K2 <= 2");
    upsertKeys(table, 1, 3, "e");
    upsertKeys(table, 4, 4, "a");
    long scnB = tick();
    flush(table);
    assertDistinctKeys(table, scnA, Arrays.asList("a", "b", "c", "d"));
    assertDistinctKeys(table, scnB, Arrays.asList("a", "c", "d", "e"));
    assertDistinctKeys(table, null, Arrays.asList("a", "c", "d", "e"));
  }

  /** The key after 0xFFFFFFFF overflows, so the filter has no next prefix to seek to. */
  @Test
  public void testDistinctAtMaxKey() throws Exception {
    String table = generateUniqueName();
    execute("CREATE TABLE " + table + " (K1 INTEGER NOT NULL, K2 INTEGER NOT NULL, "
      + "CONSTRAINT PK PRIMARY KEY (K1, K2))");
    upsertKeys(table, 1, 3, 1, Integer.MAX_VALUE);
    flush(table);
    assertDistinctKeys(table, null, Arrays.asList("1", Integer.toString(Integer.MAX_VALUE)));
  }

  /** LIKE '%2' has no key prefix, so the row key filter runs under the skip scan. */
  @Test
  public void testRowKeyPredicate() throws Exception {
    String table = generateUniqueName();
    createTable(url, table, false);
    upsert(url, table, TARGETS, ROWS_PER_TARGET);
    long scn = tick();
    upsert(url, table, nonTargets(), ROWS_PER_OTHER);
    flush(table);
    List<String> expected = new ArrayList<>();
    for (int t : TARGETS) {
      expected.add(tenant(t) + id(2));
    }
    for (boolean desc : new boolean[] { false, true }) {
      String order = desc ? " DESC" : "";
      String sql = "SELECT TENANT_ID, ID FROM " + table + " WHERE TENANT_ID IN (" + inList(TARGETS)
        + ") AND ID LIKE '%2' ORDER BY TENANT_ID" + order + ", ID" + order;
      try (Connection conn = connectAt(scn)) {
        String plan = explain(conn, sql);
        assertTrue(plan, plan.contains("SKIP SCAN ON " + TARGETS.length + " KEYS"));
        assertTrue(plan, plan.contains("SERVER FILTER BY"));
        assertEquals(sql, ordered(expected, desc), query(conn, sql));
      }
    }
  }

  /**
   * The row key filter also sees rows HBase hides later, so a division by zero on one of them must
   * not fail the query.
   */
  @Test
  public void testHiddenRowsDoNotThrow() throws Exception {
    String deleted = generateUniqueName();
    long scn = createWithDeletedZero(deleted);
    String sql = "SELECT K FROM " + deleted + " WHERE 100 / K > 3";
    for (Long at : new Long[] { null, scn }) {
      try (Connection conn = connectAt(at)) {
        assertEquals("SCN " + at, Arrays.asList("5"), query(conn, sql));
      }
    }
    assertGapRowHidden(generateUniqueName());
  }

  /** Rows -5 and 5 at the returned SCN, then row 0 written and deleted, all in one HFile. */
  private long createWithDeletedZero(String table) throws Exception {
    execute("CREATE TABLE " + table + " (K INTEGER NOT NULL PRIMARY KEY, V VARCHAR)");
    execute("UPSERT INTO " + table + " (K) VALUES (-5)",
      "UPSERT INTO " + table + " (K) VALUES (5)");
    long scn = tick();
    execute("UPSERT INTO " + table + " (K) VALUES (0)");
    execute("DELETE FROM " + table + " WHERE K = 0");
    flush(table);
    return scn;
  }

  /** Row 0 is visible but sits in the gap of the skip scan over -5 and 5. */
  private void assertGapRowHidden(String table) throws Exception {
    execute("CREATE TABLE " + table + " (K INTEGER NOT NULL PRIMARY KEY, V VARCHAR)");
    execute("UPSERT INTO " + table + " (K) VALUES (-5)", "UPSERT INTO " + table + " (K) VALUES (0)",
      "UPSERT INTO " + table + " (K) VALUES (5)");
    flush(table);
    String sql = "SELECT K FROM " + table + " WHERE K IN (-5, 5) AND 100 / K > 3";
    try (Connection conn = connectAt(null)) {
      Filter filter =
        TestUtil.getOptimizeQueryPlanNoIterator(conn, sql).getContext().getScan().getFilter();
      assertTrue(String.valueOf(filter), filter instanceof FilterList);
      List<Filter> filters = ((FilterList) filter).getFilters();
      assertTrue(String.valueOf(filters), filters.get(0) instanceof SkipScanFilter);
      assertTrue(String.valueOf(filters), filters.get(1) instanceof RowKeyComparisonFilter);
      assertEquals(sql, Arrays.asList("5"), query(conn, sql));
    }
  }

  /**
   * SELECT DISTINCT K1 in both directions, with the filter and with the RANGE_SCAN control that
   * plans none.
   */
  private void assertDistinctKeys(String table, Long scn, List<String> expected)
    throws SQLException {
    for (boolean desc : new boolean[] { false, true }) {
      for (boolean control : new boolean[] { false, true }) {
        String sql = "SELECT " + (control ? "/*+ RANGE_SCAN */ " : "") + "DISTINCT K1 FROM " + table
          + " ORDER BY K1" + (desc ? " DESC" : "");
        try (Connection conn = connectAt(scn)) {
          String plan = explain(conn, sql);
          assertEquals(plan, !control, plan.contains("SERVER DISTINCT PREFIX"));
          assertEquals(sql + ", SCN " + scn, ordered(expected, desc), query(conn, sql));
        }
      }
    }
  }

  private Connection connectAt(Long scn) throws SQLException {
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    if (scn != null) {
      props.setProperty(PhoenixRuntime.CURRENT_SCN_ATTRIB, Long.toString(scn));
    }
    return DriverManager.getConnection(url, props);
  }

  private void execute(String... statements) throws SQLException {
    try (Connection conn = DriverManager.getConnection(url);
      Statement stmt = conn.createStatement()) {
      for (String statement : statements) {
        stmt.execute(statement);
      }
      conn.commit();
    }
  }

  /** Upserts (K1, firstK2..lastK2) for each K1. */
  private void upsertKeys(String table, int firstK2, int lastK2, Object... k1s)
    throws SQLException {
    try (Connection conn = DriverManager.getConnection(url); PreparedStatement ps =
      conn.prepareStatement("UPSERT INTO " + table + " (K1, K2) VALUES (?, ?)")) {
      for (Object k1 : k1s) {
        for (int k2 = firstK2; k2 <= lastK2; k2++) {
          ps.setObject(1, k1);
          ps.setInt(2, k2);
          ps.executeUpdate();
        }
      }
      conn.commit();
    }
  }

  /** Each row as its columns joined together. */
  private static List<String> query(Connection conn, String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
      int columns = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        StringBuilder row = new StringBuilder();
        for (int c = 1; c <= columns; c++) {
          row.append(rs.getString(c));
        }
        rows.add(row.toString());
      }
    }
    return rows;
  }

  private static List<String> ordered(List<String> ascending, boolean desc) {
    List<String> rows = new ArrayList<>(ascending);
    if (desc) {
      Collections.reverse(rows);
    }
    return rows;
  }

  /** The scan hgrate builds per tenant batch: raw, time-ranged, skip scan over the tenants. */
  private void assertScanSkips(String table, long windowStart, long windowEnd) throws Exception {
    Scan scan = tenantScan(table, windowStart, windowEnd);
    List<String> rows = new ArrayList<>();
    long scanned;
    try (Table t = getUtility().getConnection().getTable(TableName.valueOf(table));
      ResultScanner rs = t.getScanner(scan)) {
      for (Result r : rs) {
        rows.add(Bytes.toString(r.getRow()));
      }
      scanned = rs.getScanMetrics().countOfRowsScanned.get();
    }
    assertEquals(targetRows(), rows);
    LOGGER.info("Rows scanned {} of {}", scanned, TARGET_ROWS + OTHER_ROWS_IN_RANGE);
    assertRowsScanned(scanned);
  }

  private Scan tenantScan(String table, long windowStart, long windowEnd) throws Exception {
    RowKeySchema schema;
    try (Connection conn = DriverManager.getConnection(url)) {
      schema = PhoenixRuntime.getTable(conn, table).getRowKeySchema();
    }
    List<KeyRange> keys = new ArrayList<>();
    for (int t : TARGETS) {
      keys.add(PChar.INSTANCE.getKeyRange(Bytes.toBytes(tenant(t)), SortOrder.ASC));
    }
    Scan scan = new Scan();
    scan.setRaw(true);
    scan.setCacheBlocks(false);
    scan.setCaching(1000);
    scan.setScanMetricsEnabled(true);
    scan.setTimeRange(windowStart, windowEnd);
    scan.withStartRow(Bytes.toBytes(tenant(TARGETS[0])));
    scan.withStopRow(ByteUtil.nextKey(Bytes.toBytes(tenant(TARGETS[TARGETS.length - 1]))));
    scan.setFilter(new SkipScanFilter(ScanRanges.createPointLookup(keys).getRanges(), schema));
    return scan;
  }
}
