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
 * Writes and reads on the daughter regions of a split, while the local index family of the
 * daughters is still served from reference files. The daughters read those reference files with
 * LocalIndexStoreFileScanner. Seeking that scanner with a data row key used to loop forever in
 * KeyValueHeap.generalizedSeek, which kept the RPC handlers busy until the RegionServer was
 * restarted.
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
   * The table has a global index too, so IndexRegionObserver reads the current state of the rows
   * with a skip scan before the write. The rows are read with a skip scan when the table has no
   * row bloom filter.
   */
  @Test
  public void testUpsertIntoSplitDaughtersWithLocalAndGlobalIndex() throws Exception {
    testUpsertIntoSplitDaughters("BLOOMFILTER='NONE'");
  }

  /**
   * Same as above, but with a row bloom filter, so the current row states are read with gets.
   */
  @Test
  public void testUpsertIntoSplitDaughtersWithLocalAndGlobalIndexAndRowBloomFilter()
    throws Exception {
    testUpsertIntoSplitDaughters("BLOOMFILTER='ROW'");
  }

  private void testUpsertIntoSplitDaughters(String tableOptions) throws Exception {
    String tableName = generateUniqueName();
    String localIndexName = "L_" + tableName;
    String globalIndexName = "G_" + tableName;
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createTable(conn, tableName, tableOptions);
      conn.createStatement()
        .execute("CREATE LOCAL INDEX " + localIndexName + " ON " + tableName + " (V1)");
      conn.createStatement()
        .execute("CREATE INDEX " + globalIndexName + " ON " + tableName + " (V2)");
      splitWithoutCompactingDaughters(conn, tableName);

      runWithTimeout("Upsert into the split daughters", () -> {
        conn.createStatement()
          .execute("UPSERT INTO " + tableName + " VALUES ('" + BOTTOM_ROW + "', 'new_c', 100)");
        conn.createStatement()
          .execute("UPSERT INTO " + tableName + " VALUES ('" + TOP_ROW + "', 'new_p', 200)");
        conn.commit();
        return null;
      });

      assertRowCount(conn, tableName, ROWS.length);
      assertLocalIndexLookup(conn, tableName, localIndexName, "new_c", BOTTOM_ROW);
      assertLocalIndexLookup(conn, tableName, localIndexName, "new_p", TOP_ROW);
      // The old local index rows are deleted
      assertLocalIndexLookup(conn, tableName, localIndexName, "v1_" + BOTTOM_ROW, null);
      assertLocalIndexLookup(conn, tableName, localIndexName, "v1_" + TOP_ROW, null);

      String query = "SELECT ID FROM " + tableName + " WHERE V2 = 200";
      assertPlanUsesIndex(conn, query, globalIndexName);
      assertSingleRow(conn, query, TOP_ROW);
      // The old global index row is deleted
      query = "SELECT ID FROM " + tableName + " WHERE V2 = " + Arrays.asList(ROWS).indexOf(TOP_ROW);
      assertPlanUsesIndex(conn, query, globalIndexName);
      assertSingleRow(conn, query, null);
    }
  }

  /**
   * The table has only a local index. ON DUPLICATE KEY UPDATE makes IndexRegionObserver read the
   * current state of the rows before the write.
   */
  @Test
  public void testOnDuplicateKeyUpsertIntoSplitDaughtersWithLocalIndex() throws Exception {
    String tableName = generateUniqueName();
    String localIndexName = "L_" + tableName;
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createTable(conn, tableName, "BLOOMFILTER='NONE'");
      conn.createStatement()
        .execute("CREATE LOCAL INDEX " + localIndexName + " ON " + tableName + " (V1)");
      splitWithoutCompactingDaughters(conn, tableName);

      runWithTimeout("ON DUPLICATE KEY upsert into the split daughters", () -> {
        for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
          conn.createStatement().execute("UPSERT INTO " + tableName + " (ID, V2) VALUES ('" + row
            + "', 0) ON DUPLICATE KEY UPDATE V1 = 'dup_" + row + "', V2 = V2 + 1000");
        }
        conn.commit();
        return null;
      });

      assertRowCount(conn, tableName, ROWS.length);
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW }) {
        ResultSet rs = conn.createStatement()
          .executeQuery("SELECT V2 FROM " + tableName + " WHERE ID = '" + row + "'");
        assertTrue(rs.next());
        assertEquals(Arrays.asList(ROWS).indexOf(row) + 1000, rs.getInt(1));
        assertFalse(rs.next());
        assertLocalIndexLookup(conn, tableName, localIndexName, "dup_" + row, row);
        assertLocalIndexLookup(conn, tableName, localIndexName, "v1_" + row, null);
      }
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
    String localIndexName = "L_" + tableName;
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      createTable(conn, tableName, "BLOOMFILTER='NONE'");
      conn.createStatement()
        .execute("CREATE LOCAL INDEX " + localIndexName + " ON " + tableName + " (V1)");
      splitWithoutCompactingDaughters(conn, tableName);

      // Scan twice, then use the local index. Closing the local index store file scanner of a
      // daughter must not break the later reads of the same reference files.
      assertScanWithSeekHints(conn, tableName);
      assertScanWithSeekHints(conn, tableName);
      assertRowCount(conn, tableName, ROWS.length);
      for (String row : new String[] { BOTTOM_ROW, TOP_ROW, "a", "z" }) {
        assertLocalIndexLookup(conn, tableName, localIndexName, "v1_" + row, row);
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

  private static void createTable(Connection conn, String tableName, String tableOptions)
    throws Exception {
    conn.createStatement().execute("CREATE TABLE " + tableName
      + " (ID VARCHAR NOT NULL PRIMARY KEY, V1 VARCHAR, V2 INTEGER) " + tableOptions);
    for (int i = 0; i < ROWS.length; i++) {
      conn.createStatement().execute("UPSERT INTO " + tableName + " VALUES ('" + ROWS[i]
        + "', 'v1_" + ROWS[i] + "', " + i + ")");
    }
    conn.commit();
  }

  /**
   * Splits the single region of the table at {@link #SPLIT_ROW} with compactions switched off, so
   * that the local index family of both daughters stays on reference files.
   */
  private static void splitWithoutCompactingDaughters(Connection conn, String tableName)
    throws Exception {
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
    for (HRegion region : regions) {
      assertTrue(
        "The local index family of " + region.getRegionInfo().getRegionNameAsString()
          + " has no reference files",
        region.getStore(LOCAL_INDEX_FAMILY).hasReferences());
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

  private static void assertLocalIndexLookup(Connection conn, String tableName, String indexName,
    String v1, String expectedId) throws Exception {
    String query = "SELECT ID FROM " + tableName + " WHERE V1 = '" + v1 + "'";
    assertPlanUsesIndex(conn, query, indexName);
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
