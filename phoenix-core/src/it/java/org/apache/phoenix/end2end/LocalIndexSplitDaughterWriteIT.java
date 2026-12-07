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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.MultiRowRangeFilter;
import org.apache.hadoop.hbase.filter.MultiRowRangeFilter.RowRange;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.QueryUtil;
import org.apache.phoenix.util.ReadOnlyProps;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

/**
 * Writes and reads on the daughter regions of a split, while the daughters still read their store
 * files through reference files to the parent region. The daughters read the local index family
 * with LocalIndexStoreFileScanner. Seeking that scanner with a data row key used to loop forever
 * in KeyValueHeap.generalizedSeek, which kept the RPC handlers busy until the RegionServer was
 * restarted. The tables with only a global index have no local index family, and are here to show
 * that they are not affected.
 */
@Category(NeedsOwnMiniClusterTest.class)
public class LocalIndexSplitDaughterWriteIT extends BaseTest {

  private static final long TIMEOUT_SECONDS = 120;
  private static final String SPLIT_ROW = "m";
  private static final byte[] LOCAL_INDEX_FAMILY =
    QueryConstants.DEFAULT_LOCAL_INDEX_COLUMN_FAMILY_BYTES;
  private static final byte[] DATA_FAMILY = QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES;
  private static final String[] ROWS = { "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k",
    "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z" };
  // In the bottom daughter, which is the first region of the table
  private static final String BOTTOM_ROW = "c";
  // In the top daughter. It does not start with the split row.
  private static final String TOP_ROW = "p";
  private static final String NO_BLOOM_FILTER = "BLOOMFILTER='NONE'";
  private static final String ROW_BLOOM_FILTER = "BLOOMFILTER='ROW'";

  /**
   * The indexes of the test table. The local index is on V1, the global index is on V2.
   */
  private enum Indexes {
    LOCAL(true, false),
    GLOBAL(false, true),
    LOCAL_AND_GLOBAL(true, true);

    private final boolean local;
    private final boolean global;

    Indexes(boolean local, boolean global) {
      this.local = local;
      this.global = global;
    }
  }

  private ExecutorService executor;

  @BeforeClass
  public static synchronized void doSetup() throws Exception {
    Map<String, String> clientProps = Maps.newHashMapWithExpectedSize(2);
    // Fail fast instead of waiting for the default timeouts if the handlers get stuck
    clientProps.put("hbase.rpc.timeout", "60000");
    clientProps.put("hbase.client.retries.number", "2");
    setUpTestDriver(ReadOnlyProps.EMPTY_PROPS,
      new ReadOnlyProps(clientProps.entrySet().iterator()));
  }

  @Before
  public void setUpExecutor() {
    executor = Executors.newSingleThreadExecutor(r -> {
      Thread t = new Thread(r, "LocalIndexSplitDaughterWriteIT");
      t.setDaemon(true);
      return t;
    });
  }

  @After
  public void tearDown() throws Exception {
    executor.shutdownNow();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      getAdmin(conn).compactionSwitch(true, Collections.emptyList());
    }
  }

  /**
   * The global index makes IndexRegionObserver read the current state of the rows before the
   * write. Without a row bloom filter, it reads them with a skip scan.
   */
  @Test
  public void testUpsertWithLocalAndGlobalIndex() throws Exception {
    testUpsert(Indexes.LOCAL_AND_GLOBAL, NO_BLOOM_FILTER);
  }

  /**
   * Same as above, but with a row bloom filter, so the current row states are read with gets.
   */
  @Test
  public void testUpsertWithLocalAndGlobalIndexAndRowBloomFilter() throws Exception {
    testUpsert(Indexes.LOCAL_AND_GLOBAL, ROW_BLOOM_FILTER);
  }

  @Test
  public void testUpsertWithGlobalIndex() throws Exception {
    testUpsert(Indexes.GLOBAL, NO_BLOOM_FILTER);
  }

  /**
   * ON DUPLICATE KEY UPDATE makes IndexRegionObserver read the current state of the rows before
   * the write, even when the table has only a local index.
   */
  @Test
  public void testOnDuplicateKeyUpdateWithLocalIndex() throws Exception {
    testOnDuplicateKeyUpdate(Indexes.LOCAL);
  }

  @Test
  public void testOnDuplicateKeyUpdateWithLocalAndGlobalIndex() throws Exception {
    testOnDuplicateKeyUpdate(Indexes.LOCAL_AND_GLOBAL);
  }

  @Test
  public void testOnDuplicateKeyUpdateWithGlobalIndex() throws Exception {
    testOnDuplicateKeyUpdate(Indexes.GLOBAL);
  }

  @Test
  public void testOnDuplicateKeyIgnoreWithLocalIndex() throws Exception {
    testOnDuplicateKeyIgnore(Indexes.LOCAL);
  }

  @Test
  public void testOnDuplicateKeyIgnoreWithGlobalIndex() throws Exception {
    testOnDuplicateKeyIgnore(Indexes.GLOBAL);
  }

  private void testUpsert(Indexes indexes, String tableOptions) throws Exception {
    String tableName = generateUniqueName();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createSplitTable(conn, tableName, tableOptions, indexes);

      runWithTimeout("Upsert into the split daughters", () -> {
        conn.createStatement()
          .execute("UPSERT INTO " + tableName + " VALUES ('" + BOTTOM_ROW + "', 'new_c', 100)");
        conn.createStatement()
          .execute("UPSERT INTO " + tableName + " VALUES ('" + TOP_ROW + "', 'new_p', 200)");
        conn.commit();
        return null;
      });

      assertRowCount(conn, tableName, ROWS.length);
      assertRow(conn, tableName, indexes, BOTTOM_ROW, "new_c", 100);
      assertRow(conn, tableName, indexes, TOP_ROW, "new_p", 200);
      assertOldIndexRowsDeleted(conn, tableName, indexes, BOTTOM_ROW);
      assertOldIndexRowsDeleted(conn, tableName, indexes, TOP_ROW);
    }
  }

  private void testOnDuplicateKeyUpdate(Indexes indexes) throws Exception {
    String tableName = generateUniqueName();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createSplitTable(conn, tableName, NO_BLOOM_FILTER, indexes);

      runWithTimeout("ON DUPLICATE KEY UPDATE upsert into the split daughters", () -> {
        for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
          conn.createStatement().execute("UPSERT INTO " + tableName + " (ID, V2) VALUES ('" + row
            + "', 0) ON DUPLICATE KEY UPDATE V1 = 'dup_" + row + "', V2 = V2 + 1000");
        }
        conn.commit();
        return null;
      });

      assertRowCount(conn, tableName, ROWS.length);
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
        assertRow(conn, tableName, indexes, row, "dup_" + row, indexOf(row) + 1000);
        assertOldIndexRowsDeleted(conn, tableName, indexes, row);
      }
    }
  }

  /**
   * Upserts existing rows, which are ignored, and new rows, in both daughters.
   */
  private void testOnDuplicateKeyIgnore(Indexes indexes) throws Exception {
    String tableName = generateUniqueName();
    String[] newRows = { BOTTOM_ROW + BOTTOM_ROW, TOP_ROW + TOP_ROW };
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createSplitTable(conn, tableName, NO_BLOOM_FILTER, indexes);

      runWithTimeout("ON DUPLICATE KEY IGNORE upsert into the split daughters", () -> {
        int v2 = 1000;
        for (String row : new String[] { BOTTOM_ROW, TOP_ROW, newRows[0], newRows[1] }) {
          conn.createStatement().execute("UPSERT INTO " + tableName + " VALUES ('" + row
            + "', 'ign_" + row + "', " + v2++ + ") ON DUPLICATE KEY IGNORE");
          conn.commit();
        }
        return null;
      });

      assertRowCount(conn, tableName, ROWS.length + newRows.length);
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
        assertRow(conn, tableName, indexes, row, "v1_" + row, indexOf(row));
        if (indexes.local) {
          assertLocalIndexLookup(conn, tableName, "ign_" + row, null);
        }
      }
      assertRow(conn, tableName, indexes, newRows[0], "ign_" + newRows[0], 1002);
      assertRow(conn, tableName, indexes, newRows[1], "ign_" + newRows[1], 1003);
    }
  }

  /**
   * A scan of the data rows that reads every family, and gets seek hints from its filter, seeks the
   * local index store of the daughters with data row keys. This tests LocalIndexStoreFileScanner
   * directly, without IndexRegionObserver.
   */
  @Test
  public void testScanWithSeekHintsOnAllFamiliesOfSplitDaughters() throws Exception {
    String tableName = generateUniqueName();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createSplitTable(conn, tableName, NO_BLOOM_FILTER, Indexes.LOCAL);

      // Scan twice, then use the local index. Closing the local index store file scanner of a
      // daughter must not break the later reads of the same reference files.
      assertScanWithSeekHints(conn, tableName);
      assertScanWithSeekHints(conn, tableName);
      assertRowCount(conn, tableName, ROWS.length);
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW, "a", "z" }) {
        assertLocalIndexLookup(conn, tableName, "v1_" + row, row);
      }
    }
  }

  private void assertScanWithSeekHints(Connection conn, String tableName) throws Exception {
    List<String> rows = new ArrayList<>();
    runWithTimeout("Scan with seek hints", () -> {
      Scan scan = new Scan();
      List<RowRange> ranges = new ArrayList<>();
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
        ranges.add(new RowRange(Bytes.toBytes(row), true, Bytes.toBytes(row), true));
      }
      scan.setFilter(new MultiRowRangeFilter(ranges));
      try (
        Table table = conn.unwrap(PhoenixConnection.class).getQueryServices()
          .getTable(Bytes.toBytes(tableName));
        ResultScanner scanner = table.getScanner(scan)) {
        for (Result result : scanner) {
          rows.add(Bytes.toString(result.getRow()));
          for (Cell cell : result.rawCells()) {
            assertTrue("Unexpected cell " + cell,
              Bytes.equals(DATA_FAMILY, CellUtil.cloneFamily(cell)));
          }
        }
      }
      return null;
    });
    assertEquals(Arrays.asList(BOTTOM_ROW, TOP_ROW), rows);
  }

  /**
   * Creates the table with its indexes, and splits its single region at {@link #SPLIT_ROW} with
   * compactions switched off, so that the daughters keep reading the store files of the parent
   * through reference files.
   */
  private static void createSplitTable(Connection conn, String tableName, String tableOptions,
    Indexes indexes) throws Exception {
    conn.createStatement().execute("CREATE TABLE " + tableName
      + " (ID VARCHAR NOT NULL PRIMARY KEY, V1 VARCHAR, V2 INTEGER) " + tableOptions);
    for (int i = 0; i < ROWS.length; i++) {
      conn.createStatement().execute("UPSERT INTO " + tableName + " VALUES ('" + ROWS[i]
        + "', 'v1_" + ROWS[i] + "', " + i + ")");
    }
    conn.commit();
    if (indexes.local) {
      conn.createStatement()
        .execute("CREATE LOCAL INDEX " + localIndexName(tableName) + " ON " + tableName + " (V1)");
    }
    if (indexes.global) {
      conn.createStatement()
        .execute("CREATE INDEX " + globalIndexName(tableName) + " ON " + tableName + " (V2)");
    }

    TableName physicalTableName = TableName.valueOf(tableName);
    Admin admin = getAdmin(conn);
    admin.flush(physicalTableName);
    admin.compactionSwitch(false, Collections.emptyList());
    admin.split(physicalTableName, Bytes.toBytes(SPLIT_ROW));

    long deadline = EnvironmentEdgeManager.currentTimeMillis() + TIMEOUT_SECONDS * 1000;
    List<HRegion> regions = getUtility().getHBaseCluster().getRegions(physicalTableName);
    while (!isSplit(regions)) {
      assertTrue("The split of " + tableName + " did not finish",
        EnvironmentEdgeManager.currentTimeMillis() < deadline);
      Thread.sleep(100);
      regions = getUtility().getHBaseCluster().getRegions(physicalTableName);
    }
    byte[] family = indexes.local ? LOCAL_INDEX_FAMILY : DATA_FAMILY;
    for (HRegion region : regions) {
      assertTrue(
        "The family " + Bytes.toString(family) + " of "
          + region.getRegionInfo().getRegionNameAsString() + " has no reference files",
        region.getStore(family).hasReferences());
    }
  }

  private static boolean isSplit(List<HRegion> regions) {
    if (regions.size() != 2) {
      return false;
    }
    for (HRegion region : regions) {
      byte[] boundary = region.getRegionInfo().getStartKey().length == 0
        ? region.getRegionInfo().getEndKey()
        : region.getRegionInfo().getStartKey();
      if (!Bytes.equals(Bytes.toBytes(SPLIT_ROW), boundary)) {
        return false;
      }
    }
    return true;
  }

  private static String localIndexName(String tableName) {
    return "L_" + tableName;
  }

  private static String globalIndexName(String tableName) {
    return "G_" + tableName;
  }

  private static int indexOf(String row) {
    return Arrays.asList(ROWS).indexOf(row);
  }

  private static Admin getAdmin(Connection conn) throws Exception {
    return conn.unwrap(PhoenixConnection.class).getQueryServices().getAdmin();
  }

  private void runWithTimeout(String operation, Callable<Void> callable) throws Exception {
    Future<Void> future = executor.submit(callable);
    try {
      future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      future.cancel(true);
      fail(operation + " did not finish in " + TIMEOUT_SECONDS
        + " seconds. The RPC handlers are probably stuck reseeking the local index store of a"
        + " split daughter region.");
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception) {
        throw (Exception) e.getCause();
      }
      throw e;
    }
  }

  private static void assertRowCount(Connection conn, String tableName, int expected)
    throws Exception {
    ResultSet rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM " + tableName);
    assertTrue(rs.next());
    assertEquals(expected, rs.getInt(1));
  }

  /**
   * Checks the row in the data table, and that the indexes of the table find it by its values.
   */
  private static void assertRow(Connection conn, String tableName, Indexes indexes, String id,
    String v1, int v2) throws Exception {
    ResultSet rs = conn.createStatement()
      .executeQuery("SELECT V1, V2 FROM " + tableName + " WHERE ID = '" + id + "'");
    assertTrue("No row " + id, rs.next());
    assertEquals(v1, rs.getString(1));
    assertEquals(v2, rs.getInt(2));
    assertFalse(rs.next());
    if (indexes.local) {
      assertLocalIndexLookup(conn, tableName, v1, id);
    }
    if (indexes.global) {
      assertGlobalIndexLookup(conn, tableName, v2, id);
    }
  }

  /**
   * Checks that the indexes no longer find the row by the values it was loaded with.
   */
  private static void assertOldIndexRowsDeleted(Connection conn, String tableName,
    Indexes indexes, String id) throws Exception {
    if (indexes.local) {
      assertLocalIndexLookup(conn, tableName, "v1_" + id, null);
    }
    if (indexes.global) {
      assertGlobalIndexLookup(conn, tableName, indexOf(id), null);
    }
  }

  private static void assertLocalIndexLookup(Connection conn, String tableName, String v1,
    String expectedId) throws Exception {
    String query = "SELECT ID FROM " + tableName + " WHERE V1 = '" + v1 + "'";
    assertPlanUsesIndex(conn, query, localIndexName(tableName));
    assertSingleRow(conn, query, expectedId);
  }

  private static void assertGlobalIndexLookup(Connection conn, String tableName, int v2,
    String expectedId) throws Exception {
    String query = "SELECT ID FROM " + tableName + " WHERE V2 = " + v2;
    assertPlanUsesIndex(conn, query, globalIndexName(tableName));
    assertSingleRow(conn, query, expectedId);
  }

  private static void assertPlanUsesIndex(Connection conn, String query, String indexName)
    throws Exception {
    String plan =
      QueryUtil.getExplainPlan(conn.createStatement().executeQuery("EXPLAIN " + query));
    assertTrue("Query does not use " + indexName + ": " + plan, plan.contains(indexName));
  }

  /**
   * @param expectedId the ID of the only row of the result, or null if the result is empty
   */
  private static void assertSingleRow(Connection conn, String query, String expectedId)
    throws Exception {
    ResultSet rs = conn.createStatement().executeQuery(query);
    if (expectedId != null) {
      assertTrue("No result for " + query, rs.next());
      assertEquals(expectedId, rs.getString(1));
    }
    assertFalse("Unexpected result for " + query, rs.next());
  }
}
