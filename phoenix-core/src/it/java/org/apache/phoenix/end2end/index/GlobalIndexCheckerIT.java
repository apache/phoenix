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
package org.apache.phoenix.end2end.index;

import static org.apache.phoenix.mapreduce.PhoenixJobCounters.INPUT_RECORDS;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_BEYOND_MAXLOOKBACK_MISSING_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_EXPIRED_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_INVALID_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_OLD_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_UNKNOWN_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_UNVERIFIED_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_VALID_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.REBUILT_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.SCANNED_DATA_ROW_COUNT;
import static org.apache.phoenix.query.explain.ExplainPlanTestUtil.assertPlan;
import static org.apache.phoenix.query.explain.ExplainPlanTestUtil.getExplainAttributes;
import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.phoenix.compile.ExplainPlanAttributes;
import org.apache.phoenix.end2end.IndexToolIT;
import org.apache.phoenix.end2end.NeedsOwnMiniClusterTest;
import org.apache.phoenix.hbase.index.IndexRegionObserver;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.index.IndexTool;
import org.apache.phoenix.optimize.OptimizerReasons;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.query.QueryServicesOptions;
import org.apache.phoenix.schema.PTableImpl;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.ReadOnlyProps;
import org.apache.phoenix.util.SchemaUtil;
import org.apache.phoenix.util.TestUtil;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import org.apache.phoenix.thirdparty.com.google.common.base.Strings;
import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;
import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

@Category(NeedsOwnMiniClusterTest.class)
@RunWith(Parameterized.class)
public class GlobalIndexCheckerIT extends BaseTest {

  private final boolean async;
  protected String indexDDLOptions;
  protected String tableDDLOptions;
  private StringBuilder optionBuilder;
  private StringBuilder indexOptionBuilder;
  private final boolean encoded;

  public GlobalIndexCheckerIT(boolean async, boolean encoded) {
    this.async = async;
    this.encoded = encoded;
  }

  @BeforeClass
  public static synchronized void doSetup() throws Exception {
    Map<String, String> props = Maps.newHashMapWithExpectedSize(1);
    props.put(QueryServices.GLOBAL_INDEX_ROW_AGE_THRESHOLD_TO_DELETE_MS_ATTRIB, Long.toString(0));
    setUpTestDriver(new ReadOnlyProps(props.entrySet().iterator()));
  }

  @Before
  public void beforeTest() {
    optionBuilder = new StringBuilder();
    indexOptionBuilder = new StringBuilder();
    if (!encoded) {
      optionBuilder.append(" COLUMN_ENCODED_BYTES=0");
    } else {
      indexOptionBuilder
        .append(" IMMUTABLE_STORAGE_SCHEME=SINGLE_CELL_ARRAY_WITH_OFFSETS, COLUMN_ENCODED_BYTES=2");
    }
    this.tableDDLOptions = optionBuilder.toString();
    this.indexDDLOptions = indexOptionBuilder.toString();
  }

  @Parameters(name = "async={0},encoded={1}")
  public static synchronized Collection<Object[]> data() {
    List<Object[]> list = Lists.newArrayListWithExpectedSize(4);
    boolean[] Booleans = new boolean[] { true, false };
    for (boolean async : Booleans) {
      for (boolean encoded : Booleans) {
        list.add(new Object[] { async, encoded });
      }
    }
    return list;
  }

  @After
  public void unsetFailForTesting() throws Exception {
    boolean refCountLeaked = isAnyStoreRefCountLeaked();
    IndexRegionObserver.setFailPreIndexUpdatesForTesting(false);
    IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
    IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
    assertFalse("refCount leaked", refCountLeaked);
  }

  public static void assertExplainPlan(Connection conn, String selectSql, String dataTableFullName,
    String indexTableFullName) throws SQLException {
    assertExplainPlan(conn, selectSql, dataTableFullName, indexTableFullName,
      OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS);
  }

  public static void assertExplainPlan(Connection conn, String selectSql, String dataTableFullName,
    String indexTableFullName, String expectedRule) throws SQLException {
    // Verify the query is served by a RANGE SCAN over the index table not the data table.
    ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
    assertPlan(attributes).scanType("RANGE SCAN").indexRule(expectedRule);
    assertScannedTableIsIndex(attributes, indexTableFullName);
  }

  /**
   * Asserts the selection {@code expectedRule} and the separate
   * {@code "matches <expectedFunctionalMatchExpr>"} functional index match.
   */
  public static void assertExplainPlan(Connection conn, String selectSql, String dataTableFullName,
    String indexTableFullName, String expectedRule, String expectedFunctionalMatchExpr)
    throws SQLException {
    ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
    assertPlan(attributes).scanType("RANGE SCAN").indexRule(expectedRule)
      .functionalMatch(expectedFunctionalMatchExpr);
    assertScannedTableIsIndex(attributes, indexTableFullName);
  }

  private static void assertScannedTableIsIndex(ExplainPlanAttributes attributes,
    String indexTableFullName) {
    String actualTable =
      attributes.getTableName() == null ? null : attributes.getTableName().replaceAll(":", ".");
    String expectedTable = SchemaUtil.normalizeIdentifier(indexTableFullName);
    assertTrue("expected scanned table <" + actualTable + "> to use index <" + expectedTable + ">",
      actualTable != null && actualTable.contains(expectedTable));
  }

  public static void assertExplainPlanWithLimit(Connection conn, String selectSql,
    String dataTableFullName, String indexTableFullName, int limit) throws SQLException {
    ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
    assertPlan(attributes).scanType("RANGE SCAN").serverRowLimit((long) limit);
    String actualTable =
      attributes.getTableName() == null ? null : attributes.getTableName().replaceAll(":", ".");
    String expectedTable = SchemaUtil.normalizeIdentifier(indexTableFullName);
    assertTrue("expected scanned table <" + actualTable + "> to use index <" + expectedTable + ">",
      actualTable != null && actualTable.contains(expectedTable));
  }

  private void populateTable(String tableName) throws Exception {
    Connection conn = DriverManager.getConnection(getUrl());
    conn.createStatement().execute("create table " + tableName
      + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), val3 varchar(10))"
      + tableDDLOptions);
    conn.createStatement()
      .execute("upsert into " + tableName + " values ('a', 'ab', 'abc', 'abcd')");
    conn.commit();
    conn.createStatement()
      .execute("upsert into " + tableName + " values ('b', 'bc', 'bcd', 'bcde')");
    conn.commit();
    conn.close();
  }

  @Test
  public void testDelete() throws Exception {
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      String dml = "DELETE from " + dataTableName + " WHERE id  = 'a'";
      assertEquals(1, conn.createStatement().executeUpdate(dml));
      conn.commit();
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
      }
      // Count the number of index rows
      String query = "SELECT COUNT(*) from " + indexTableName;
      // There should be one row in the index table
      ResultSet rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals(1, rs.getInt(1));
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testPhoenixRowTimestamp() throws Exception {
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexTableName = generateUniqueName();
      Timestamp initial = new Timestamp(EnvironmentEdgeManager.currentTimeMillis() - 1);
      conn.createStatement().execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), val3 varchar(10))"
        + tableDDLOptions);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ab', 'abc', 'abcd')");
      conn.commit();
      Timestamp before = new Timestamp(EnvironmentEdgeManager.currentTimeMillis());
      // Sleep 1ms to get a different row timestamps
      Thread.sleep(1);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('b', 'bc', 'bcd', 'bcde')");
      conn.commit();
      Timestamp after = new Timestamp(EnvironmentEdgeManager.currentTimeMillis() + 1);
      conn.createStatement()
        .execute("CREATE INDEX " + indexTableName + " on " + dataTableName
          + " (val1, PHOENIX_ROW_TIMESTAMP()) " + "include (val2, val3) " + (async ? "ASYNC" : "")
          + this.indexDDLOptions);
      if (async) {
        // Run the index MR job to rebuild the index and verify that index is built correctly
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName, null, 0,
          IndexTool.IndexVerifyType.AFTER);
      }

      String timeZoneID = Calendar.getInstance().getTimeZone().getID();
      // Write a query to get the val2 = 'bc' with a time range query
      String query = "SELECT  val1, val2, PHOENIX_ROW_TIMESTAMP() from " + dataTableName
        + " WHERE val1 = 'bc' AND " + "PHOENIX_ROW_TIMESTAMP() > TO_DATE('" + before.toString()
        + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "') AND "
        + "PHOENIX_ROW_TIMESTAMP() < TO_DATE('" + after.toString()
        + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "')";
      // Verify that we will read from the index table
      assertExplainPlan(conn, query, dataTableName, indexTableName,
        OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS, "PHOENIX_ROW_TIMESTAMP()");
      ResultSet rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("bcd", rs.getString(2));
      assertTrue(rs.getTimestamp(3).after(before));
      assertTrue(rs.getTimestamp(3).before(after));
      assertFalse(rs.next());
      // Count the number of index rows
      rs = conn.createStatement().executeQuery("SELECT COUNT(*) from " + indexTableName);
      assertTrue(rs.next());
      assertEquals(2, rs.getInt(1));
      // Add one more row with val2 ='bc' and check this does not change the result of the previous
      // query
      // Sleep 1ms to get a different row timestamps
      Thread.sleep(1);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('c', 'bc', 'ccc', 'cccc')");
      conn.commit();
      assertExplainPlan(conn, query, dataTableName, indexTableName,
        OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS, "PHOENIX_ROW_TIMESTAMP()");
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("bcd", rs.getString(2));
      assertTrue(rs.getTimestamp(3).after(before));
      assertTrue(rs.getTimestamp(3).before(after));
      assertFalse(rs.next());
      // Write a time range query to get the last row with val2 ='bc'
      query = "SELECT  val1, val2, PHOENIX_ROW_TIMESTAMP() from " + dataTableName
        + " WHERE val1 = 'bc' AND " + "PHOENIX_ROW_TIMESTAMP() > TO_DATE('" + after.toString()
        + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "')";
      // Verify that we will read from the index table
      assertExplainPlan(conn, query, dataTableName, indexTableName,
        OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS, "PHOENIX_ROW_TIMESTAMP()");
      waitForEventualConsistency();
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("ccc", rs.getString(2));
      assertTrue(rs.getTimestamp(3).after(after));
      assertFalse(rs.next());
      // Verify that we can execute the same query without using the index
      String noIndexQuery = "SELECT /*+ NO_INDEX */ val1, val2, PHOENIX_ROW_TIMESTAMP() from "
        + dataTableName + " WHERE val1 = 'bc' AND " + "PHOENIX_ROW_TIMESTAMP() > TO_DATE('"
        + after.toString() + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "')";
      // Verify that we will read from the data table. The NO_INDEX hint rejects every
      // secondary index candidate. Under STRONG consistency only the user index exists.
      // Under EVENTUAL consistency the user index is paired with an auto-created CDC index,
      // so two candidates are rejected. Match the user index by name rather than position
      // since the rejection order is not guaranteed.
      int expectedRejected = isEventualConsistency() ? 2 : 1;
      assertPlan(conn, noIndexQuery).scanType("FULL SCAN").table(dataTableName)
        .indexRule(OptimizerReasons.RULE_DATA_TABLE).indexRejectedCount(expectedRejected)
        .indexRejectedContains(indexTableName, OptimizerReasons.REASON_EXCLUDED_BY_NO_INDEX_HINT);
      rs = conn.createStatement().executeQuery(noIndexQuery);
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("ccc", rs.getString(2));
      assertTrue(rs.getTimestamp(3).after(after));
      after = rs.getTimestamp(3);
      assertFalse(rs.next());
      // Add an unverified index row
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      // Sleep 1ms to get a different row timestamps
      Thread.sleep(1);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('d', 'de', 'def', 'defg')");
      conn.commit();
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      // Make sure that we can repair the unverified row
      query =
        "SELECT  val1, val2, PHOENIX_ROW_TIMESTAMP()  from " + dataTableName + " WHERE val1 = 'de'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, query, dataTableName, indexTableName,
        OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS, "PHOENIX_ROW_TIMESTAMP()");
      waitForEventualConsistency();
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("de", rs.getString(1));
      assertEquals("def", rs.getString(2));
      assertTrue(rs.getTimestamp(3).after(after));
      assertFalse(rs.next());
      // Add a new index where the index row key starts with PHOENIX_ROW_TIMESTAMP()
      indexTableName = generateUniqueName();
      conn.createStatement().execute(
        "CREATE INDEX " + indexTableName + " on " + dataTableName + " (PHOENIX_ROW_TIMESTAMP()) "
          + "include (val1, val2, val3) " + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // Run the index MR job to rebuild the index and verify that index is built correctly
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName, null, 0,
          IndexTool.IndexVerifyType.AFTER);
      }
      // Add one more row
      // Sleep 1ms to get a different row timestamps
      Thread.sleep(1);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('e', 'ae', 'efg', 'efgh')");
      conn.commit();
      waitForEventualConsistency();
      // Write a query to get all the rows in the order of their timestamps
      query = "SELECT  val1, val2, PHOENIX_ROW_TIMESTAMP() from " + dataTableName + " WHERE "
        + "PHOENIX_ROW_TIMESTAMP() > TO_DATE('" + initial.toString()
        + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "')";
      // Verify that we will read from the index table
      assertExplainPlan(conn, query, dataTableName, indexTableName,
        OptimizerReasons.RULE_MORE_BOUND_PK_COLUMNS, "PHOENIX_ROW_TIMESTAMP()");
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("abc", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("bcd", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("ccc", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("de", rs.getString(1));
      assertEquals("def", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("ae", rs.getString(1));
      assertEquals("efg", rs.getString(2));
      assertFalse(rs.next());
      conn.createStatement().execute("DROP INDEX " + indexTableName + " on " + dataTableName);
      // Run the previous test on an uncovered global index
      indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (PHOENIX_ROW_TIMESTAMP())" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // Run the index MR job to rebuild the index and verify that index is built correctly
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName, null, 0,
          IndexTool.IndexVerifyType.AFTER);
      }
      // Verify that without hint, the index table is not selected
      assertIndexTableNotSelected(conn, dataTableName, indexTableName, query);

      // Verify that we will read from the index table with the index hint
      query = "SELECT /*+ INDEX(" + dataTableName + " " + indexTableName + ")*/ "
        + "val1, val2, PHOENIX_ROW_TIMESTAMP() from " + dataTableName + " WHERE "
        + "PHOENIX_ROW_TIMESTAMP() > TO_DATE('" + initial.toString()
        + "','yyyy-MM-dd HH:mm:ss.SSS', '" + timeZoneID + "')";

      // This query carries an explicit INDEX hint, so the selection rule is "hint". The functional
      // index match over PHOENIX_ROW_TIMESTAMP() is disclosed separately.
      assertExplainPlan(conn, query, dataTableName, indexTableName, OptimizerReasons.RULE_HINT,
        "PHOENIX_ROW_TIMESTAMP()");
      waitForEventualConsistency();
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("abc", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("bcd", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("bc", rs.getString(1));
      assertEquals("ccc", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("de", rs.getString(1));
      assertEquals("def", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("ae", rs.getString(1));
      assertEquals("efg", rs.getString(2));
      assertFalse(rs.next());
    }
  }

  @Test
  public void testDeleteNonExistingRow() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);

      String dml = "DELETE from " + dataTableName + " WHERE id  = 'a'";
      conn.createStatement().executeUpdate(dml);
      conn.commit();
      // Attempt to delete a row that does not exist
      conn.createStatement().executeUpdate(dml);
      conn.commit();
      // Make sure this delete attempt did not make the index and data table inconsistent
      IndexToolIT.runIndexTool(false, "", dataTableName, indexTableName, null, 0,
        IndexTool.IndexVerifyType.ONLY);
    }
  }

  @Test
  public void testIndexRowWithoutEmptyColumn() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    long scn;
    String dataTableName = generateUniqueName();
    String indexTableName = generateUniqueName();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);
      scn = EnvironmentEdgeManager.currentTimeMillis();
      // Configure IndexRegionObserver to fail the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'abc','abcc', 'abccd')");
      commitWithException(conn);
      // The above upsert will create an unverified index row with row key {'abc', 'a'} and will
      // make the existing
      // index row with row key {'ab', 'a'} unverified
      // Configure IndexRegionObserver to allow the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // Do major compaction which will remove the empty column cell from the index row with row key
      // {'ab', 'a'}
      TestUtil.doMajorCompaction(conn, indexTableName);
    }
    Properties props = new Properties();
    props.setProperty("CurrentSCN", Long.toString(scn));
    try (Connection connWithSCN = DriverManager.getConnection(getUrl(), props)) {
      String selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(connWithSCN, selectSql, dataTableName, indexTableName);
      ResultSet rs = connWithSCN.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("a", rs.getString(1));
      assertEquals("ab", rs.getString(2));
      assertEquals("abc", rs.getString(3));
      assertEquals("abcd", rs.getString(4));
      assertFalse(rs.next());
    }
  }

  @Test
  public void testLimitWithUnverifiedRows() throws Exception {
    if (async) {
      return;
    }
    String dataTableName = generateUniqueName();
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);
      conn.commit();
      // Read all index rows and rewrite them back directly. This will overwrite existing rows with
      // newer
      // timestamps and set the empty column to value "x". This will make them unverified
      conn.createStatement()
        .execute("UPSERT INTO " + indexTableName + " SELECT * FROM " + indexTableName);
      conn.commit();
      // Verified that read repair will not reduce the number of rows returned for LIMIT queries
      String selectSql = "SELECT * from " + indexTableName + " LIMIT 1";
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("a", rs.getString(2));
      assertEquals("abc", rs.getString(3));
      assertEquals("abcd", rs.getString(4));
      assertFalse(rs.next());
      selectSql = "SELECT val3 from " + dataTableName + " WHERE val1 = 'bc' LIMIT 1";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("bcde", rs.getString(1));
      assertFalse(rs.next());
      // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
      // phase) where the verify flag is set
      // to true and/or index rows are deleted and check that this does not impact the correctness
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // This is to cover the case where there is no data table row for an unverified index row
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('c', 'aa','cde')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // Verified that read repair will not reduce the number of rows returned for LIMIT queries
      selectSql = "SELECT * from " + indexTableName + " LIMIT 1";
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("a", rs.getString(2));
      assertEquals("abc", rs.getString(3));
      assertEquals("abcd", rs.getString(4));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);

    }
  }

  @Test
  public void testLimitWithServerPagingAfterReadRepair() throws Exception {
    if (async || isEventualConsistency()) {
      return;
    }
    // A server page of 1 ms makes the paging filter stop each scanner at its second row. The
    // scanner that read repair opens then returns a dummy row when the filter rejects the
    // repaired row. A dummy row is not a result row, so it must not count against the limit.
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    props.setProperty(QueryServices.PHOENIX_SERVER_PAGE_SIZE_MS, Long.toString(1));
    try (Connection conn = DriverManager.getConnection(getUrl(), props)) {
      String dataTableName = generateUniqueName();
      String indexTableName = generateUniqueName();
      int rowCount = 20;
      int limit = 9;
      conn.createStatement().execute("CREATE TABLE " + dataTableName
        + " (id INTEGER NOT NULL PRIMARY KEY, val1 VARCHAR, val2 VARCHAR)" + tableDDLOptions);
      for (int id = 0; id < rowCount; id++) {
        conn.createStatement().execute("UPSERT INTO " + dataTableName + " VALUES (" + id + ", 'v"
          + String.format("%02d", id) + "', 'x')");
      }
      conn.commit();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " ON " + dataTableName
        + " (val1) INCLUDE (val2)" + this.indexDDLOptions);
      for (boolean reverse : new boolean[] { false, true }) {
        // A failed post index update leaves an unverified index row. The data table row has the
        // new value, so read repair rebuilds an index row that the filter rejects.
        IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
        try {
          for (int id = 1; id < rowCount; id += 4) {
            conn.createStatement()
              .execute("UPSERT INTO " + dataTableName + " (id, val2) VALUES (" + id + ", 'y')");
          }
          conn.commit();
        } finally {
          IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
        }
        String selectSql = "SELECT /*+ INDEX(" + dataTableName + " " + indexTableName
          + ") */ id FROM " + dataTableName + " WHERE val1 >= 'v' AND val2 = 'x' ORDER BY val1"
          + (reverse ? " DESC NULLS LAST" : "") + " LIMIT " + limit;
        assertExplainPlanWithLimit(conn, selectSql, dataTableName, indexTableName, limit);
        List<Integer> expected = new ArrayList<>();
        for (int i = 0; i < rowCount && expected.size() < limit; i++) {
          int id = reverse ? rowCount - 1 - i : i;
          if (id % 4 != 1) {
            expected.add(id);
          }
        }
        List<Integer> actual = new ArrayList<>();
        try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
          while (rs.next()) {
            actual.add(rs.getInt(1));
          }
        }
        assertEquals(expected, actual);
      }
    }
  }

  private void assertIndexTableNotSelected(Connection conn, String dataTableName,
    String indexTableName, String sql) throws Exception {
    try {
      assertExplainPlan(conn, sql, dataTableName, indexTableName);
      throw new AssertionError("The index table should not be selected without an index hint");
    } catch (AssertionError error) {
      // expected
    }
  }

  @Test
  public void testSimulateConcurrentUpdates() throws Exception {
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
      }
      // For the concurrent updates on the same row, the last write phase is ignored.
      // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
      // phase) where the
      // verify flag is set to true and/or index rows are deleted and check that this does not
      // impact the
      // correctness.
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      // Do multiple updates on the same data row
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcc')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1) values ('a', 'aa')");
      conn.commit();
      // The expected state of the index table is {('aa', 'a', 'abcc', 'abcd'), ('bc', 'b', 'bcd',
      // 'bcde')}
      // Do more multiple updates on the same data row
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val3) values ('a', null, null)");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1) values ('a', 'ab')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1) values ('b', 'ab')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('b', 'ab', null)");
      conn.commit();
      // Now the expected state of the index table is {('ab', 'a', 'abcc' , null), ('ab', 'b', null,
      // 'bcde')}
      waitForEventualConsistency();
      ResultSet rs = conn.createStatement().executeQuery("SELECT * from " + indexTableName);
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("a", rs.getString(2));
      assertEquals("abcc", rs.getString(3));
      assertEquals(null, rs.getString(4));
      assertTrue(rs.next());
      assertEquals("ab", rs.getString(1));
      assertEquals("b", rs.getString(2));
      assertEquals(null, rs.getString(3));
      assertEquals("bcde", rs.getString(4));
      assertFalse(rs.next());
    }
  }

  @Test
  public void testFailPostIndexDeleteUpdate() throws Exception {
    String dataTableName = generateUniqueName();
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
      }
      String selectSql = "SELECT id from " + dataTableName + " WHERE val1  = 'ab'";
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("a", rs.getString(1));
      assertFalse(rs.next());

      // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
      // phase) where the verify flag is set
      // to true and/or index rows are deleted and check that this does not impact the correctness
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      String dml = "DELETE from " + dataTableName + " WHERE id  = 'a'";
      assertEquals(1, conn.createStatement().executeUpdate(dml));
      conn.commit();
      waitForEventualConsistency();

      // The index rows are actually not deleted yet because IndexRegionObserver failed delete
      // operation. However, they are
      // made unverified in the pre index update phase (i.e., the first write phase)
      dml = "DELETE from " + dataTableName + " WHERE val1  = 'ab'";
      // This DML will scan the Index table and detect unverified index rows. This will trigger read
      // repair which
      // result in deleting these rows since the corresponding data table rows are deleted already.
      // So, the number of
      // rows to be deleted by the "DELETE" DML will be zero since the rows deleted by read repair
      // will not be visible
      // to the DML
      assertEquals(0, conn.createStatement().executeUpdate(dml));

      // Count the number of index rows
      String query = "SELECT COUNT(*) from " + indexTableName;
      // There should be one row in the index table
      rs = conn.createStatement().executeQuery(query);
      assertTrue(rs.next());
      assertEquals(1, rs.getInt(1));
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testPartialRowUpdateForMutable() throws Exception {
    String dataTableName = generateUniqueName();
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    Connection conn = DriverManager.getConnection(getUrl());
    String indexTableName = generateUniqueName();
    conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
      + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
    if (async) {
      // run the index MR job.
      IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
    }
    conn.createStatement()
      .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcc')");
    conn.commit();
    conn.createStatement()
      .execute("upsert into " + dataTableName + " (id, val2) values ('c', 'cde')");
    conn.commit();
    String selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'ab'";
    // Verify that we will read from the index table
    assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
    waitForEventualConsistency();
    ResultSet rs = conn.createStatement().executeQuery(selectSql);
    assertTrue(rs.next());
    assertEquals("a", rs.getString(1));
    assertEquals("ab", rs.getString(2));
    assertEquals("abcc", rs.getString(3));
    assertEquals("abcd", rs.getString(4));
    assertFalse(rs.next());

    conn.createStatement()
      .execute("upsert into " + dataTableName + " (id, val1, val3) values ('a', 'ab', 'abcdd')");
    conn.commit();
    // Verify that we will read from the index table
    assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
    waitForEventualConsistency();
    rs = conn.createStatement().executeQuery(selectSql);
    assertTrue(rs.next());
    assertEquals("a", rs.getString(1));
    assertEquals("ab", rs.getString(2));
    assertEquals("abcc", rs.getString(3));
    assertEquals("abcdd", rs.getString(4));
    assertFalse(rs.next());
    conn.close();
  }

  /**
   * Phoenix allows immutable tables with indexes to be overwritten partially as long as the indexed
   * columns are not updated during partial overwrites. However, there is no check/enforcement for
   * this. The immutable index mutations are prepared at the client side without reading existing
   * data table rows. This means the index mutations prepared by the client will be partial when the
   * data table row mutations are partial. The new indexing design assumes index rows are always
   * full and all cells within an index row have the same timestamp. On the read path,
   * GlobalIndexChecker returns only the cells with the most recent timestamp of the row. This means
   * that if the client updates the same row multiple times, the client will read back only the most
   * recent update which could be partial. To support the partial updates for immutable indexes,
   * GlobalIndexChecker allows cells with different timestamps to be be returned to the client for
   * immutable tables even though this breaks the design assumption. This test is to verify the
   * partial row update support for immutable tables. Allowing partial overwrites on immutable
   * indexes is a broken model in the first place. Assuring correctness in the presence of failures
   * does not seem possible without using something similar to the solution for mutable indexes.
   * Immutable indexes should be used only for really immutable tables and for these tables,
   * overwrites should be due to failures and should be idempotent. For everything else, mutable
   * tables should be used
   */
  @Test
  public void testPartialRowUpdateForImmutable() throws Exception {
    if (async || encoded) {
      // No need to run this test more than once
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), val3 varchar(10))"
        + " IMMUTABLE_ROWS=true, IMMUTABLE_STORAGE_SCHEME="
        + PTableImpl.ImmutableStorageScheme.ONE_CELL_PER_COLUMN);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ab', 'abc', 'abcd')");
      conn.commit();
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);
      // For immutable tables updating columns to null is ignored
      conn.createStatement().execute("upsert into " + dataTableName + " (id, val1, val2, val3) "
        + "values ('a', 'ab', 'abcc', null)");
      conn.commit();
      waitForEventualConsistency();
      String selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals("a", rs.getString(1));
        assertEquals("ab", rs.getString(2));
        assertEquals("abcc", rs.getString(3));
        assertEquals("abcd", rs.getString(4));
        assertFalse(rs.next());
      }

      // now read the same row from data table
      selectSql = "SELECT * from " + dataTableName + " WHERE id  = 'a'";
      assertPlan(conn, selectSql).table(dataTableName).indexRule(OptimizerReasons.RULE_POINT_LOOKUP)
        .indexRejectedNone();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals("a", rs.getString(1));
        assertEquals("ab", rs.getString(2));
        assertEquals("abcc", rs.getString(3));
        assertEquals("abcd", rs.getString(4));
        assertFalse(rs.next());
      }
    }
  }

  /**
   * Same partial-upsert scenario as testPartialRowUpdateForImmutable but for an UNCOVERED global
   * index. A partial upsert that omits the indexed column (val1) must not create a spurious
   * NULL-keyed index entry: for an immutable table val1 keeps its earlier value, so the index must
   * still resolve the row under its original key and never under IS NULL. Verified via the index
   * path (explain plan asserts the index table is used).
   */
  @Test
  public void testPartialRowUpdateForImmutableUncovered() throws Exception {
    if (async || encoded) {
      // No need to run this test more than once
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10))"
          + " IMMUTABLE_ROWS=true, IMMUTABLE_STORAGE_SCHEME="
          + PTableImpl.ImmutableStorageScheme.ONE_CELL_PER_COLUMN);
      // full upsert that sets the indexed column
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('a', 'ab', 'abc')");
      conn.commit();
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE UNCOVERED INDEX " + indexTableName + " on "
        + dataTableName + " (val1)" + this.indexDDLOptions);
      // PARTIAL upsert that omits the indexed column val1. For immutable rows val1 stays 'ab'.
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'xyz')");
      conn.commit();
      waitForEventualConsistency();

      // (a) index path must still resolve the row under its original key 'ab'
      String selectAb = "SELECT id from " + dataTableName + " WHERE val1 = 'ab'";
      assertExplainPlan(conn, selectAb, dataTableName, indexTableName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectAb)) {
        assertTrue(rs.next());
        assertEquals("a", rs.getString(1));
        assertFalse(rs.next());
      }

      // (b) count via the index must be exactly 1. The scan path (a)/(c) self-heals unverified
      // index rows at read time, but the COUNT aggregate does not: only server-side maintenance
      // reads the current row back and rewrites a verified entry for the retained key, so the
      // COUNT path agrees only when server-side immutable-index maintenance is enabled.
      boolean serverSideImmutableIndexes = conn.unwrap(PhoenixConnection.class).getQueryServices()
        .getConfiguration().getBoolean(QueryServices.SERVER_SIDE_IMMUTABLE_INDEXES_ENABLED_ATTRIB,
          QueryServicesOptions.DEFAULT_SERVER_SIDE_IMMUTABLE_INDEXES_ENABLED);
      if (serverSideImmutableIndexes) {
        String countAb = "SELECT COUNT(*) from " + dataTableName + " WHERE val1 = 'ab'";
        assertExplainPlan(conn, countAb, dataTableName, indexTableName);
        try (ResultSet rs = conn.createStatement().executeQuery(countAb)) {
          assertTrue(rs.next());
          assertEquals(1, rs.getInt(1));
        }
      }

      // (c) a partial build lacking the read-back would emit a spurious NULL-keyed index entry
      // pointing at id='a'; the index path for IS NULL must therefore return nothing
      String selectNull = "SELECT id from " + dataTableName + " WHERE val1 IS NULL";
      assertExplainPlan(conn, selectNull, dataTableName, indexTableName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectNull)) {
        assertFalse(rs.next());
      }
    }
  }

  @Test
  public void testFailPreIndexRowUpdate() throws Exception {
    String dataTableName = generateUniqueName();
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
      }
      // Configure IndexRegionObserver to fail the first write phase (i.e., the pre index update
      // phase). This should not
      // lead to any change on index or data table rows
      IndexRegionObserver.setFailPreIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcc')");
      commitWithException(conn);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('c', 'cd','cde')");
      commitWithException(conn);
      IndexRegionObserver.setFailPreIndexUpdatesForTesting(false);
      String selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abc", rs.getString(1));
      assertEquals("abcd", rs.getString(2));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testFailPostIndexRowUpdate() throws Exception {
    String dataTableName = generateUniqueName();
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName);
      }
      waitForEventualConsistency();
      // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
      // phase) where the verify flag is set
      // to true and/or index rows are deleted and check that this does not impact the correctness
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcc')");
      conn.commit();
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('c', 'cd','cde')");
      conn.commit();
      waitForEventualConsistency();
      IndexTool indexTool = IndexToolIT.runIndexTool(false, "", dataTableName, indexTableName, null,
        0, IndexTool.IndexVerifyType.ONLY);
      assertEquals(3, indexTool.getJob().getCounters().findCounter(INPUT_RECORDS).getValue());
      assertEquals(3,
        indexTool.getJob().getCounters().findCounter(SCANNED_DATA_ROW_COUNT).getValue());
      assertEquals(0,
        indexTool.getJob().getCounters().findCounter(REBUILT_INDEX_ROW_COUNT).getValue());
      assertEquals(3, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_VALID_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_EXPIRED_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_INVALID_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_BEYOND_MAXLOOKBACK_MISSING_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT).getValue());
      if (!indexDDLOptions.contains("CONSISTENCY=EVENTUAL")) {
        assertEquals(2, indexTool.getJob().getCounters()
          .findCounter(BEFORE_REBUILD_UNVERIFIED_INDEX_ROW_COUNT).getValue());
      }
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_OLD_INDEX_ROW_COUNT).getValue());
      assertEquals(0, indexTool.getJob().getCounters()
        .findCounter(BEFORE_REBUILD_UNKNOWN_INDEX_ROW_COUNT).getValue());
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      String selectSql =
        "SELECT val2, val3 from " + dataTableName + " WHERE val1  = 'ab' and val2 = 'abcc'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abcc", rs.getString(1));
      assertEquals("abcd", rs.getString(2));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testUnverifiedValuesAreNotVisible() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), val3 varchar(10))"
        + tableDDLOptions);
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);

      // Configure IndexRegionObserver to fail the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ab','abc', 'abcd')");
      commitWithException(conn);
      // The above upsert will create an unverified index row
      // Configure IndexRegionObserver to allow the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // Insert the same row with missing value for val3
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('a', 'ab','abc')");
      conn.commit();
      waitForEventualConsistency();
      // At this moment val3 in the data table row has null value
      String selectSql = "SELECT val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      // Verify that we do not read from the unverified row
      assertTrue(rs.next());
      assertEquals(null, rs.getString(1));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testRowSizeFunctionsOnIndexWithUnverifiedRows() throws Exception {
    if (async) {
      // No need to run the same test twice for async = true and async = false.
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), val3 varchar(10))"
        + tableDDLOptions);
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);

      // Fail the data-table write after the index write, leaving an unverified index row.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ab','abc', 'abcd')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);

      // Write a separate authoritative row so the unverified index row remains in the index.
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('b', 'ab','abc')");
      conn.commit();
      waitForEventualConsistency();

      String rowSizeSql = "SELECT SUM(ROW_SIZE()) FROM " + dataTableName + " WHERE val1 = 'ab'";
      assertExplainPlan(conn, rowSizeSql, dataTableName, indexTableName);
      try (ResultSet rs = conn.createStatement().executeQuery(rowSizeSql)) {
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) > 0);
        assertFalse(rs.next());
      }

      String rawRowSizeSql =
        "SELECT SUM(RAW_ROW_SIZE()) FROM " + dataTableName + " WHERE val1 = 'ab'";
      assertExplainPlan(conn, rawRowSizeSql, dataTableName, indexTableName);
      try (ResultSet rs = conn.createStatement().executeQuery(rawRowSizeSql)) {
        assertTrue(rs.next());
        assertTrue(rs.getLong(1) > 0);
        assertFalse(rs.next());
      }
    }
  }

  @Test
  public void testUnverifiedRowRepair() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, a.val1 varchar(10), b.val2 varchar(10), c.val3 varchar(10))"
        + tableDDLOptions);
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);
      // Configure IndexRegionObserver to fail the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val3) values ('a', 'ab','abcde')");
      commitWithException(conn);
      // The above upsert will create an unverified index row
      // Configure IndexRegionObserver to allow the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // Verify that this row is not visible
      String selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      // Verify that we do not read from the unverified row
      assertFalse(rs.next());
      // Insert the same row with a value for val3
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ab','abc', 'abcd')");
      conn.commit();
      waitForEventualConsistency();
      // At this moment val3 in the data table row should not have null value
      selectSql = "SELECT val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abcd", rs.getString(1));
      assertFalse(rs.next());
      // Configure IndexRegionObserver to fail the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val3) values ('a', 'ab','abcde')");
      commitWithException(conn);
      waitForEventualConsistency();
      // The above upsert will create an unverified index row
      // Configure IndexRegionObserver to allow the data write phase
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // Verify that this row is still read back correctly
      for (int i = 0; i < 2; i++) {
        selectSql = "SELECT val3 from " + dataTableName + " WHERE val1  = 'ab'";
        // Verify that we will read from the index table
        assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
        rs = conn.createStatement().executeQuery(selectSql);
        // Verify that the repair of the unverified row did not affect the valid index row
        assertTrue(rs.next());
        assertEquals("abcd", rs.getString(1));
        assertFalse(rs.next());
      }
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testOnePhaseOverwiteFollowingTwoPhaseWrite() throws Exception {
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      String indexTableName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexTableName + "1 on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      conn.createStatement().execute("CREATE INDEX " + indexTableName + "2 on " + dataTableName
        + " (val2) include (val1, val3)" + (async ? "ASYNC" : "") + this.indexDDLOptions);
      if (async) {
        // run the index MR job.
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName + "1");
        IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName + "2");
      }
      // Two Phase write. This write is recoverable
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('c', 'cd', 'cde', 'cdef')");
      conn.commit();
      // One Phase write. This write is not recoverable
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('c', 'cd', 'cdee', 'cdfg')");
      commitWithException(conn);
      // Let three phase writes happen as in the normal case
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      String selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val1  = 'cd'";
      // Verify that we will read from the first index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "1");
      waitForEventualConsistency();
      // Verify the first write is visible but the second one is not
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("cde", rs.getString(1));
      assertEquals("cdef", rs.getString(2));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  @Test
  public void testOnePhaseOverwrite() throws Exception {
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexTableName = generateUniqueName();
      createTableAndIndexes(conn, dataTableName, indexTableName);
      // Configure IndexRegionObserver to skip the last two write phase (i.e., the data table update
      // and post index
      // update phase) and check that this does not impact the correctness (one overwrite)
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement().execute(
        "upsert into " + dataTableName + " (id, val2, val3) values ('a', 'abcc', 'abccc')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      // Read only one column and verify that this is sufficient for the read repair to fix
      // all the columns of the unverified index row that was generated due to doing only one phase
      // write above
      String selectSql = "SELECT val2 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the first index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "1");
      // Verify that one phase write has no effect
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abc", rs.getString(1));
      assertFalse(rs.next());
      // Now read the other column and verify that it is also fixed
      selectSql = "SELECT val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the first index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "1");
      // Verify that one phase write has no effect
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abcd", rs.getString(1));
      assertFalse(rs.next());
      selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val2  = 'abcc'";
      // Verify that we will read from the second index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "2");
      rs = conn.createStatement().executeQuery(selectSql);
      // Verify that one phase writes have no effect
      assertFalse(rs.next());
      // Configure IndexRegionObserver to skip the last two write phase (i.e., the data table update
      // and post index
      // update phase) and check that this does not impact the correctness (two overwrites)
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abccc')");
      commitWithException(conn);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcccc')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the first index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "1");
      // Verify that one phase writes have no effect
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abc", rs.getString(1));
      assertEquals("abcd", rs.getString(2));
      assertFalse(rs.next());
      selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val2  = 'abccc'";
      // Verify that we will read from the second index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "2");
      rs = conn.createStatement().executeQuery(selectSql);
      // Verify that one phase writes have no effect
      assertFalse(rs.next());
      selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val2  = 'abcccc'";
      // Verify that we will read from the second index table
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName + "2");
      rs = conn.createStatement().executeQuery(selectSql);
      // Verify that one phase writes have no effect
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexTableName);
    }
  }

  private void createTableAndIndexes(Connection conn, String dataTableName, String indexTableName)
    throws Exception {
    createTableAndIndexes(conn, dataTableName, indexTableName, 1);
  }

  private void createTableAndIndexes(Connection conn, String dataTableName, String indexTableName,
    int indexVersions) throws Exception {
    populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd',
                                  // 'bcde')
    conn.createStatement()
      .execute("CREATE INDEX " + indexTableName + "1 on " + dataTableName
        + " (val1) include (val2, val3)" + (async ? "ASYNC" : "") + " VERSIONS=" + indexVersions
        + (Strings.isNullOrEmpty(this.indexDDLOptions) ? "" : "," + this.indexDDLOptions));
    conn.createStatement()
      .execute("CREATE INDEX " + indexTableName + "2 on " + dataTableName
        + " (val2) include (val1, val3)" + (async ? "ASYNC" : "") + " VERSIONS=" + indexVersions
        + (Strings.isNullOrEmpty(this.indexDDLOptions) ? "" : "," + this.indexDDLOptions));
    conn.commit();
    if (async) {
      // run the index MR job.
      IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName + "1");
      IndexToolIT.runIndexTool(false, null, dataTableName, indexTableName + "2");
    }
  }

  @Test
  public void testFailDataTableAndPostIndexRowUpdate() throws Exception {

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      createTableAndIndexes(conn, dataTableName, indexName);
      // Configure IndexRegionObserver to fail the last two write phase (i.e., the data table update
      // and post index update phase)
      // and check that this does not impact the correctness
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val2) values ('a', 'abcc')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val3) values ('a', 'abcdd')");
      conn.commit();
      waitForEventualConsistency();
      String selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val1  = 'ab'";
      // Verify that we will read from the first index table
      assertExplainPlan(conn, selectSql, dataTableName, indexName + "1");
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abc", rs.getString(1));
      assertEquals("abcdd", rs.getString(2));
      assertFalse(rs.next());
      selectSql = "SELECT val2, val3 from " + dataTableName + " WHERE val2  = 'abc'";
      // Verify that we will read from the second index table
      assertExplainPlan(conn, selectSql, dataTableName, indexName + "2");
      rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("abc", rs.getString(1));
      assertEquals("abcdd", rs.getString(2));
      assertFalse(rs.next());
      // Add rows and check everything is still okay
      verifyTableHealth(conn, dataTableName, indexName);
    }
  }

  @Test
  public void testUnverifiedIndexRowWithFilter() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    // running this test with PagingFilter disabled
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    props.setProperty(QueryServices.PHOENIX_SERVER_PAGING_ENABLED_ATTRIB, String.valueOf(false));
    try (Connection conn = DriverManager.getConnection(getUrl(), props)) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id integer primary key, name varchar, status integer, val varchar)" + tableDDLOptions);
      conn.commit();
      conn.createStatement().execute(
        "create index " + indexName + " ON " + dataTableName + "(name) include (status, val)");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values (1, 'tom', 1, 'blah')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values (2, 'jerry', 2, 'jee')");
      conn.commit();

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // update row (1, 'tom', 1) -> (1, 'tom', 2)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, status) values (1, 2)");
      commitWithException(conn);

      // unverified row doesn't match the filter status = 1 but the previous verified
      // version of the same row matches the filter
      String selectSql = "SELECT * from " + dataTableName + " WHERE name = 'tom' AND status = 1";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals(1, rs.getInt(1));
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // update row (1, 'tom', 1) -> (1, 'tom', 2)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, status) values (1, 2)");
      commitWithException(conn);
      // unverified row matches the filter status = 2 but the previous verified
      // version of the same row does not match the filter
      selectSql = "SELECT * from " + dataTableName + " WHERE name = 'tom' AND status = 2";
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertFalse(rs.next());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // new row (3, 'tom', 1)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, name, status) values (3, 'tom', 1)");
      commitWithException(conn);

      // Test aggregate query
      selectSql = "SELECT count(*) from " + dataTableName + " WHERE name = 'tom' and  id > 1";
      // Verify that we will read from the index table
      assertExplainPlan(conn, selectSql, dataTableName, indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals(0, rs.getInt(1));
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testUnverifiedIndexRowWithSkipScanFilter() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + " (val1, val2) include (val3)" + this.indexDDLOptions);
      conn.commit();

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // update row ('b', 'bc', 'bcd', 'bcde') -> ('b', 'bc', 'bcdd', 'bcde')
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1) values ('b', 'bcc')");
      commitWithException(conn);

      String selectSql =
        "SELECT id, val1, val3 from " + dataTableName + " WHERE val1 IN ('ab', 'bcc') ";
      // Verify that we will read from the index table
      assertPlan(conn, selectSql).scanType("SKIP SCAN ON 2 KEYS").table(indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals("a", rs.getString("id"));
        assertEquals("ab", rs.getString("val1"));
        assertEquals("abcd", rs.getString("val3"));
        assertFalse(rs.next());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // update row ('b', 'bc', 'bcd', 'bcde') -> ('b', 'bc', 'bcd', 'bcdf')
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val3) values ('b', 'bcdf')");
      commitWithException(conn);

      selectSql = "SELECT id, val3 from " + dataTableName
        + " WHERE val1 IN ('bc') AND val2 IN ('bcd', 'xcdf') AND val3 = 'bcde' ";
      // Verify that we will read from the index table with a server filter
      ExplainPlanAttributes skipScanAttributes = getExplainAttributes(conn, selectSql);
      assertPlan(skipScanAttributes).scanType("SKIP SCAN ON 2 KEYS").table(indexName);
      assertNotNull("expected a server filter, plan=" + skipScanAttributes,
        skipScanAttributes.getServerWhereFilter());
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals("b", rs.getString("id"));
        assertEquals("bcde", rs.getString("val3"));
        assertFalse(rs.next());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testUnverifiedIndexRowRepairWithSkipScanHint() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    assumeStrongConsistency();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10))"
          + tableDDLOptions);
      // The index covers no column, so each index row holds only the empty column. The scanner
      // sees the empty column first, so UnverifiedRowFilter decides on a row before the skip scan
      // filter sees the row.
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " on " + dataTableName + " (val1)" + this.indexDDLOptions);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k1', 'a', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('v', 'c', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k2', 'd', 'x')");
      conn.commit();
      // Fail phase 2. The index row of 'u' keeps its key and gets a newer unverified version
      // over the older verified version.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'y')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);

      // The index rows of 'u' and 'v' sort between the two skip scan keys. The read repair of
      // 'u' must not change the skip scan state of the main scanner.
      String selectSql = "SELECT id, val1 from " + dataTableName + " WHERE val1 IN ('a', 'd')";
      assertPlan(conn, selectSql).scanType("SKIP SCAN ON 2 KEYS").table(indexName);
      List<String> actualIDs = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        while (rs.next()) {
          actualIDs.add(rs.getString("id"));
        }
      }
      assertEquals(Lists.newArrayList("k1", "k2"), actualIDs);
    }
  }

  @Test
  public void testUnverifiedIndexRowRepairWithDistinctPrefixLimit() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    assumeStrongConsistency();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10))"
          + tableDDLOptions);
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " on " + dataTableName + " (val1)" + this.indexDDLOptions);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k1', 'a', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('w', 'b', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k2', 'c', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k3', 'd', 'x')");
      conn.commit();
      // Fail phase 2. The index row of 'u' keeps its key and gets a newer unverified version
      // over the older verified version.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'y')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);

      // Read repair returns the older version of 'u'. The shared distinct prefix filter then
      // makes the main scanner skip 'w'. The server row limit counts each returned row. Thus a
      // returned 'w' uses a place in the limit, and the query returns too few rows. The client
      // merges duplicate values, so the test needs the server row limit.
      String selectSql = "SELECT DISTINCT val1 from " + dataTableName + " LIMIT 3";
      ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
      assertPlan(attributes).table(indexName).serverRowLimit(3L);
      assertNotNull(attributes.getServerDistinctFilter());
      List<String> actualValues = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        while (rs.next()) {
          actualValues.add(rs.getString(1));
        }
      }
      assertEquals(Lists.newArrayList("a", "b", "c"), actualValues);
    }
  }

  @Test
  public void testUnverifiedIndexRowRepairWithSkipScanAndDistinctPrefix() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    assumeStrongConsistency();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10))"
          + tableDDLOptions);
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " on " + dataTableName + " (val1)" + this.indexDDLOptions);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k1', 'a', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('v', 'c', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('d1', 'd', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('d2', 'd', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k2', 'e', 'x')");
      conn.commit();
      // Fail phase 2. The index rows of 'u' and 'd1' keep their keys and get a newer unverified
      // version over the older verified version.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'b', 'y')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('d1', 'd', 'y')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);

      // The repair scans get a new skip scan filter and share the distinct prefix filter. The
      // skip scan of the repair rejects the repaired row of 'u'. This repair must not change the
      // skip scan state of the main scanner. The repaired row of 'd1' matches a skip scan key.
      // The shared distinct prefix filter then records 'd', so the main scanner skips 'd2'. The
      // server row limit counts each returned row. Without the shared filter, 'd2' uses the last
      // place in the limit, and the query does not return 'e'.
      String selectSql =
        "SELECT DISTINCT val1 from " + dataTableName + " WHERE val1 IN ('a', 'd', 'e') LIMIT 3";
      ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
      assertPlan(attributes).scanType("SKIP SCAN ON 3 KEYS").table(indexName).serverRowLimit(3L);
      assertNotNull(attributes.getServerDistinctFilter());
      List<String> actualValues = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        while (rs.next()) {
          actualValues.add(rs.getString(1));
        }
      }
      assertEquals(Lists.newArrayList("a", "d", "e"), actualValues);
    }
  }

  @Test
  public void testUnverifiedIndexRowRepairWithReverseDistinctPrefix() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    assumeStrongConsistency();
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10))"
          + tableDDLOptions);
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " on " + dataTableName + " (val1)" + this.indexDDLOptions);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k1', 'a', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k2', 'b', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('u', 'c', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('w', 'c', 'x')");
      conn.createStatement().execute("upsert into " + dataTableName + " values ('k3', 'd', 'x')");
      conn.commit();
      // Fail phase 2. The index row of 'w' keeps its key and gets a newer unverified version
      // over the older verified version.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " values ('w', 'c', 'y')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);

      // The reverse scan reads the index row of 'w' before the index row of 'u'. The repair scan
      // of 'w' uses a copy of the client filter list. All filters in the copy must have the
      // direction of the main scan, because the copy holds the shared distinct prefix filter.
      // After the repair, the shared distinct prefix filter makes the main scanner skip 'u'.
      // A reverse scan returns null values last. The query must ask for NULLS LAST, because
      // otherwise the plan sorts on the client and does not use a reverse scan.
      String selectSql =
        "SELECT DISTINCT val1 from " + dataTableName + " ORDER BY val1 DESC NULLS LAST LIMIT 3";
      ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
      assertPlan(attributes).clientSortedBy("REVERSE").scanType("FULL SCAN").table(indexName)
        .serverRowLimit(3L);
      assertNotNull(attributes.getServerDistinctFilter());
      List<String> actualValues = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        while (rs.next()) {
          actualValues.add(rs.getString(1));
        }
      }
      assertEquals(Lists.newArrayList("d", "c", "b"), actualValues);
    }
  }

  @Test
  public void testUnverifiedIndexRowWithSkipScanFilter2() throws Exception {
    if (async) {
      // ignoring running this test with async = true
      return;
    }

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), "
          + "val3 varchar(10))" + tableDDLOptions);
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + " (val1, val2) include (val3)" + this.indexDDLOptions);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('a', 'val1', 'val2a', 'val3')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('b', 'val1', 'val2a', 'val31')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('c', 'val1', 'val2c', 'val3')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('d', 'val1', 'val2d', 'val3')");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('e', 'val1', 'val2e', null)");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('f', 'val1', 'val2f', null)");
      conn.createStatement()
        .execute("upsert into " + dataTableName + " " + "values ('g', 'val1', 'val2g', null)");
      conn.commit();
      waitForEventualConsistency();
      // Fail phase 3
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      String selectSql = "SELECT id from " + dataTableName
        + " WHERE val1 = 'val1' AND val2 IN ('val2a', 'val2d') AND val3 = 'val3'";
      List<String> expectedIDs = Lists.newArrayList("a", "d");
      List<String> actualIDs = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertPlan(conn, selectSql).table(indexName);
        while (rs.next()) {
          actualIDs.add(rs.getString("id"));
        }
        assertEquals(expectedIDs, actualIDs);
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
      selectSql = "SELECT id from " + dataTableName
        + " WHERE val1 = 'val1' AND val2 IN ('val2e', 'val2g') AND val3 is null";
      expectedIDs = Lists.newArrayList("e", "g");
      actualIDs = Lists.newArrayList();
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertPlan(conn, selectSql).table(indexName);
        while (rs.next()) {
          actualIDs.add(rs.getString("id"));
        }
        assertEquals(expectedIDs, actualIDs);
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testReadRepairWithDistinctPrefixFilter() throws Exception {
    Assume.assumeTrue(async == false);

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id1 varchar(10) not null, id2 varchar(10) not null, val1 varchar(10), val2 varchar(10), "
        + "val3 varchar(10), val4 varchar(10) constraint pk primary key(id1, id2))"
        + tableDDLOptions);
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + " (val1, val2) include (val3, val4)" + this.indexDDLOptions);

      // create orphan unverified index row
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a2', 'val1', 'val2a', 'val3', 'val4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a3', 'a2', 'val1', 'val2a', 'val3', 'val4')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a3', 'val1', 'val2a', 'val31', 'val4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a2', 'a1', 'val1', 'val2a', 'val31', 'val4')");
      conn.commit();
      waitForEventualConsistency();

      // create an unverified update to the index row pointing to an existing data row
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a2', 'a1', 'val1', 'val1b', 'val3', 'val4')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a2', 'a2', 'val1', 'val1b', 'val3', 'val4')");
      conn.commit();
      waitForEventualConsistency();

      ArrayList<String> expectedValues = Lists.newArrayList("a1", "a2");
      String selectSql =
        "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1' AND val2 = 'val2a'";
      verifyDistinctQueryOnIndex(conn, indexName, selectSql, expectedValues);

      expectedValues = Lists.newArrayList("a2");
      selectSql =
        "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1' AND val2 = 'val1b'";
      verifyDistinctQueryOnIndex(conn, indexName, selectSql, expectedValues);

      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a3', 'a2', 'val1', 'val2a', 'val3', 'val4')");
      conn.commit();
      waitForEventualConsistency();
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      expectedValues = Lists.newArrayList("a1", "a2", "a3");
      selectSql =
        "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1' AND val2 = 'val2a'";
      verifyDistinctQueryOnIndex(conn, indexName, selectSql, expectedValues);

      // first verified and then verified
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a4', 'a1', 'val1_4', 'val1_4', 'val1_4', 'val1_4')");
      conn.commit();
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a4', 'a2', 'val1_4', 'val1_4', 'val1_4', 'val1_4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a5', 'a1', 'val1_4', 'val1_4', 'val1_4', 'val1_4')");
      conn.commit();
      waitForEventualConsistency();
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      expectedValues = Lists.newArrayList("a4", "a5");
      selectSql =
        "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1_4' AND val2 = 'val1_4'";
      verifyDistinctQueryOnIndex(conn, indexName, selectSql, expectedValues);
    }
  }

  @Test
  public void testUncoveredIndexWithDistinctPrefixFilter() throws Exception {
    Assume.assumeTrue(async == false);

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String uncoveredIndex1 = generateUniqueName();
      conn.createStatement().execute("create table " + dataTableName
        + " (id1 varchar(10) not null, id2 varchar(10) not null, val1 varchar(10), val2 varchar(10), "
        + "val3 varchar(10), val4 varchar(10) constraint pk primary key(id1, id2))"
        + tableDDLOptions);
      conn.createStatement().execute("CREATE UNCOVERED INDEX " + uncoveredIndex1 + " on "
        + dataTableName + " (val1)" + this.indexDDLOptions);

      // create orphan unverified index row
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a1', 'val1a', 'val2a', 'val3', 'val4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a2', 'val1a', 'val2a', 'val3', 'val4')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // add a valid row with same value for id1 column as the unverified row above to test that
      // the DistinctPrefix filter is reset correctly
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a3', 'val1a', 'val2a', 'val31', 'val4')");
      // add more valid rows with same value for id1 column so that the DistinctPrefix filter
      // can skip those rows
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a4', 'val1a', 'val2b', 'val31', 'val4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a1', 'a5', 'val1a', 'val2b', 'val31', 'val4')");
      // add another valid row with a different value for id1 column
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a2', 'a1', 'val1a', 'val2a', 'val31', 'val4')");
      conn.commit();
      waitForEventualConsistency();

      ArrayList<String> expectedValues = Lists.newArrayList("a1", "a2");
      // condition on val1 in WHERE clause so that query will use the uncovered index
      String selectSql = "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1a'";
      verifyDistinctQueryOnIndex(conn, uncoveredIndex1, selectSql, expectedValues);
      expectedValues = Lists.newArrayList("a1");
      // add extra where conditions to the query
      selectSql =
        "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1a' AND val2 = 'val2b'";
      verifyDistinctQueryOnIndex(conn, uncoveredIndex1, selectSql, expectedValues);

      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a3', 'a1', 'val1b', 'val2a', 'val31', 'val4')");
      conn.commit();
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a3', 'a2', 'val1b', 'val2a', 'val3', 'val4')");
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a3', 'a3', 'val1b', 'val2a', 'val3', 'val4')");
      commitWithException(conn);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      conn.createStatement().execute("upsert into " + dataTableName + " "
        + "values ('a4', 'a1', 'val1b', 'val2a', 'val31', 'val4')");
      conn.commit();
      waitForEventualConsistency();
      expectedValues = Lists.newArrayList("a3", "a4");
      selectSql = "SELECT distinct(id1) from " + dataTableName + " WHERE val1 = 'val1b'";
      verifyDistinctQueryOnIndex(conn, uncoveredIndex1, selectSql, expectedValues);
    }
  }

  private void verifyDistinctQueryOnIndex(Connection conn, String indexName, String query,
    List<String> expectedValues) throws SQLException, IOException {
    try (ResultSet rs = conn.createStatement().executeQuery(query)) {
      ExplainPlanAttributes attributes = getExplainAttributes(conn, query);
      assertPlan(attributes).table(indexName);
      assertNotNull("expected a server distinct prefix filter, plan=" + attributes,
        attributes.getServerDistinctFilter());
      List<String> actualValues = Lists.newArrayList();
      while (rs.next()) {
        actualValues.add(rs.getString(1));
      }
      assertEquals(expectedValues, actualValues);
    } catch (AssertionError e) {
      TestUtil.dumpTable(conn, TableName.valueOf(indexName));
      throw e;
    }
  }

  @Test
  public void testUnverifiedIndexRowWithFirstKeyOnlyFilter() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + " (val1, id, val2, val3) " + this.indexDDLOptions);
      conn.commit();

      // fail phase 2
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      // update row ('b', 'bc', 'bcd', 'bcde') -> ('b', 'bc', 'bcdd', 'bcde')
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val3) values ('b', 'bcdf')");
      commitWithException(conn);

      String selectSql =
        "SELECT id, val3 from " + dataTableName + " WHERE val1 = 'bc' and val2 = 'bcd' ";
      // Verify that we will read from the index table with a first-key-only/empty-column filter
      ExplainPlanAttributes attributes = getExplainAttributes(conn, selectSql);
      assertPlan(attributes).scanType("RANGE SCAN").table(indexName)
        .serverProjectionFilter(encoded);
      assertNotNull("serverWhereFilter=" + attributes.getServerWhereFilter(),
        attributes.getServerWhereFilter());
      try (ResultSet rs = conn.createStatement().executeQuery(selectSql)) {
        assertTrue(rs.next());
        assertEquals("b", rs.getString("id"));
        assertEquals("bcde", rs.getString("val3"));
        assertFalse(rs.next());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testIndexRowWithNullIncludedColumnAndFilter() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd', 'bcde')
      populateTable(dataTableName);
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + "  (val1) include (val2, val3)" + indexDDLOptions);
      conn.commit();
      // update row ('a', 'ab', 'abc', 'abcd') -> ('a', 'ab', 'abc', null)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val3) values ('a', null)");
      conn.commit();
      waitForEventualConsistency();

      String dql =
        String.format("select id, val2 from %s where val1='ab' and val3='abcd'", dataTableName);
      assertPlan(conn, dql).table(indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(dql)) {
        assertFalse(rs.next());
      }

      dql =
        String.format("select id, val2 from %s where val1='ab' and val3 is null", dataTableName);
      assertPlan(conn, dql).table(indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(dql)) {
        assertTrue(rs.next());
        assertEquals("abc", rs.getString("val2"));
      }

      // update row ('a', 'ab', 'abc', null) -> ('a', 'ac', null, null)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('a', 'ac', null, null)");
      conn.commit();
      waitForEventualConsistency();

      dql =
        String.format("select id, val2 from %s where val1='ac' and val3 is null", dataTableName);
      assertPlan(conn, dql).table(indexName);
      try (ResultSet rs = conn.createStatement().executeQuery(dql)) {
        assertTrue(rs.next());
        assertNull(rs.getString("val2"));
      }
      TestUtil.dumpTable(conn, TableName.valueOf(dataTableName));
      TestUtil.dumpTable(conn, TableName.valueOf(indexName));
    }
  }

  @Test
  public void testIndexToolWithNullIncludedColumn() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd', 'bcde')
      populateTable(dataTableName);
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + "  (val1) include (val2, val3)" + indexDDLOptions);
      conn.commit();
      IndexRegionObserver.setIgnoreWritingDeleteColumnsToIndex(true);
      // update row ('a', 'ab', 'abc', 'abcd') -> ('a', 'ab', 'abc', null)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val3) values ('a', null)");
      conn.commit();
      // insert a new partial row
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('c', 'cd', 'cde')");
      conn.commit();
      waitForEventualConsistency();
      IndexRegionObserver.setIgnoreWritingDeleteColumnsToIndex(false);
      IndexTool it = IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
        IndexTool.IndexVerifyType.BEFORE);
      CounterGroup mrJobCounters = IndexToolIT.getMRJobCounters(it);
      IndexToolIT.dumpMRJobCounters(mrJobCounters);
      try {
        // single cell index doesn't have an issue with null values
        assertEquals(encoded ? 0 : 2,
          mrJobCounters
            .findCounter(BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT.name())
            .getValue());
        assertEquals(encoded ? 0 : 2,
          mrJobCounters.findCounter(REBUILT_INDEX_ROW_COUNT.name()).getValue());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(dataTableName));
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testIndexToolWithNullIncludedColumnOnImmutableTable() throws Exception {
    verifyNullIncludedColumnOnImmutableTable(false, false);
  }

  @Test
  public void testIndexToolWithNullIncludedColumnOnImmutableTableAfterIndexCompaction()
    throws Exception {
    verifyNullIncludedColumnOnImmutableTable(true, false);
  }

  @Test
  public void testIndexToolWithStaleIncludedColumnOnImmutableTable() throws Exception {
    verifyNullIncludedColumnOnImmutableTable(false, true);
  }

  @Test
  public void testIndexToolWithDeletedRowOnImmutableTable() throws Exception {
    if (async || encoded || isEventualConsistency()) {
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      createImmutableTableWithIndex(conn, dataTableName, indexName);
      // Deleted and written again without val3: the old val3 must not be expected
      conn.createStatement()
        .execute("upsert into " + dataTableName + " values ('c', 'ab', 'cd', 'cde')");
      conn.commit();
      Thread.sleep(2);
      conn.createStatement().execute("delete from " + dataTableName + " where id = 'c'");
      conn.commit();
      Thread.sleep(2);
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('c', 'ab', 'cdf')");
      conn.commit();
      // Deleted from the data table only, so the index row has no DeleteFamily
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val2) values ('d', 'ab', 'de')");
      conn.commit();
      try (Table table = getUtility().getConnection().getTable(TableName.valueOf(dataTableName))) {
        table.delete(new Delete(Bytes.toBytes("d")));
      }
      for (boolean fromIndex : new boolean[] { false, true }) {
        IndexTool it = fromIndex
          ? IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
            IndexTool.IndexVerifyType.ONLY, "-fi")
          : IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
            IndexTool.IndexVerifyType.ONLY);
        CounterGroup mrJobCounters = IndexToolIT.getMRJobCounters(it);
        IndexToolIT.dumpMRJobCounters(mrJobCounters);
        assertEquals(1,
          mrJobCounters.findCounter(BEFORE_REBUILD_VALID_INDEX_ROW_COUNT.name()).getValue());
        assertEquals(1, getInvalidIndexRowCount(mrJobCounters));
      }
    }
  }

  /**
   * Index rows of immutable tables are built on the client by default, which writes no DeleteColumn
   * markers for null included columns. Verifies, with and without -fi, one row written once with
   * val2 and val3 never set and one rewritten several times with val3 never set. With compactIndex,
   * only the index is major compacted so it keeps fewer versions than the data table. With
   * staleIncludedColumn, the latest index versions also get a val3 cell, which must be reported
   * invalid.
   */
  private void verifyNullIncludedColumnOnImmutableTable(boolean compactIndex,
    boolean staleIncludedColumn) throws Exception {
    if (async || encoded || isEventualConsistency()) {
      // Run once; the raw-cell helpers assume unencoded qualifiers.
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      createImmutableTableWithIndex(conn, dataTableName, indexName);
      PreparedStatement upsert = conn
        .prepareStatement("upsert into " + dataTableName + " (id, val1, val2) values (?, 'ab', ?)");
      upsert.setString(1, "a");
      upsert.setString(2, null);
      upsert.executeUpdate();
      conn.commit();
      for (int i = 0; i < 4; i++) {
        Thread.sleep(2);
        upsert.setString(1, "b");
        upsert.setString(2, "bcd" + i);
        upsert.executeUpdate();
        conn.commit();
      }
      TableName indexTable = TableName.valueOf(indexName);
      assertEquals(0, countDeleteMarkers(indexTable));
      if (compactIndex) {
        getUtility().getAdmin().flush(indexTable);
        TestUtil.majorCompact(getUtility(), indexTable);
        assertEquals(2, countEmptyColumnVersions(indexTable));
        assertEquals(5, countEmptyColumnVersions(TableName.valueOf(dataTableName)));
      }
      if (staleIncludedColumn) {
        addCellToLatestVersions(indexTable, Bytes.toBytes("0:VAL3"));
      }
      for (boolean fromIndex : new boolean[] { false, true }) {
        IndexTool it = fromIndex
          ? IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
            IndexTool.IndexVerifyType.ONLY, "-fi")
          : IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
            IndexTool.IndexVerifyType.ONLY);
        CounterGroup mrJobCounters = IndexToolIT.getMRJobCounters(it);
        IndexToolIT.dumpMRJobCounters(mrJobCounters);
        assertEquals(staleIncludedColumn ? 0 : 2,
          mrJobCounters.findCounter(BEFORE_REBUILD_VALID_INDEX_ROW_COUNT.name()).getValue());
        assertEquals(staleIncludedColumn ? 2 : 0, getInvalidIndexRowCount(mrJobCounters));
        assertEquals(0,
          mrJobCounters.findCounter(BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT.name()).getValue());
      }
    }
  }

  private void createImmutableTableWithIndex(Connection conn, String dataTableName,
    String indexName) throws SQLException {
    conn.createStatement()
      .execute("create table " + dataTableName
        + " (id varchar(10) not null primary key, val1 varchar(10), val2 varchar(10), "
        + "val3 varchar(10)) IMMUTABLE_ROWS=true, IMMUTABLE_STORAGE_SCHEME=ONE_CELL_PER_COLUMN, "
        + "VERSIONS=1," + tableDDLOptions);
    conn.createStatement().execute(
      "CREATE INDEX " + indexName + " on " + dataTableName + " (val1) include (val2, val3)");
  }

  private long getInvalidIndexRowCount(CounterGroup mrJobCounters) {
    return mrJobCounters.findCounter(BEFORE_REBUILD_INVALID_INDEX_ROW_COUNT.name()).getValue()
      + mrJobCounters.findCounter(BEFORE_REBUILD_BEYOND_MAXLOOKBACK_INVALID_INDEX_ROW_COUNT.name())
        .getValue();
  }

  private int countDeleteMarkers(TableName tableName) throws IOException {
    int count = 0;
    try (Table table = getUtility().getConnection().getTable(tableName);
      ResultScanner scanner = table.getScanner(new Scan().setRaw(true).readAllVersions())) {
      for (Result result : scanner) {
        for (Cell cell : result.rawCells()) {
          if (cell.getType() != Cell.Type.Put) {
            count++;
          }
        }
      }
    }
    return count;
  }

  private int countEmptyColumnVersions(TableName tableName) throws IOException {
    byte[] emptyColumn = Bytes.toBytes("_0");
    int count = 0;
    try (Table table = getUtility().getConnection().getTable(tableName);
      ResultScanner scanner = table.getScanner(new Scan().setRaw(true).readAllVersions())) {
      for (Result result : scanner) {
        for (Cell cell : result.rawCells()) {
          if (Bytes.equals(CellUtil.cloneQualifier(cell), emptyColumn)) {
            count++;
          }
        }
      }
    }
    return count;
  }

  /** Adds a cell in family 0 to the latest version of every row of the table. */
  private void addCellToLatestVersions(TableName tableName, byte[] qualifier) throws IOException {
    byte[] family = Bytes.toBytes("0");
    try (Table table = getUtility().getConnection().getTable(tableName);
      ResultScanner scanner = table.getScanner(new Scan())) {
      for (Result result : scanner) {
        long ts = result.getColumnLatestCell(family, Bytes.toBytes("_0")).getTimestamp();
        table.put(new Put(result.getRow()).addColumn(family, qualifier, ts, Bytes.toBytes(1L)));
      }
    }
  }

  @Test
  public void testIndexToolWithMultipleDeleteFamilyMarkers() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexName = generateUniqueName();
      // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc', 'bcd', 'bcde')
      populateTable(dataTableName);
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + dataTableName
        + "  (val1) include (val2, val3)" + indexDDLOptions);
      conn.commit();
      String delete = String.format("DELETE FROM %s where id = 'a'", dataTableName);
      conn.createStatement().execute(delete);
      conn.commit();
      waitForEventualConsistency();
      // skip phase2, inserts an unverified row in index
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      String dml = "upsert into " + dataTableName + " (id, val1, val3) values ('a', 'ab', ?)";
      try (PreparedStatement ps = conn.prepareStatement(dml)) {
        for (int i = 0; i < 5; ++i) {
          ps.setString(1, "val3_ " + i);
          ps.executeUpdate();
          commitWithException(conn);
          // trigger a read repair of the unverified row
          // since the data table row has been deleted the read repair will insert a
          // delete family marker on the unverified index row
          String dql =
            String.format("select id, val2, val3 from %s where val1='ab'", dataTableName);
          assertPlan(conn, dql).table(indexName);
          try (ResultSet rs = conn.createStatement().executeQuery(dql)) {
            assertFalse(rs.next());
          }
        }
      }
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      // update row ('a', 'ab', 'abc', 'abcd') -> ('a', 'ab', 'abc', null)
      conn.createStatement()
        .execute("upsert into " + dataTableName + " (id, val1, val3) values ('a', 'ab', null)");
      conn.commit();
      waitForEventualConsistency();
      IndexTool it = IndexToolIT.runIndexTool(false, null, dataTableName, indexName, null, 0,
        IndexTool.IndexVerifyType.ONLY);
      CounterGroup mrJobCounters = IndexToolIT.getMRJobCounters(it);
      IndexToolIT.dumpMRJobCounters(mrJobCounters);
      try {
        assertEquals(2,
          mrJobCounters.findCounter(BEFORE_REBUILD_VALID_INDEX_ROW_COUNT.name()).getValue());
        assertEquals(0, mrJobCounters.findCounter(REBUILT_INDEX_ROW_COUNT.name()).getValue());
      } catch (AssertionError e) {
        TestUtil.dumpTable(conn, TableName.valueOf(dataTableName));
        TestUtil.dumpTable(conn, TableName.valueOf(indexName));
        throw e;
      }
    }
  }

  @Test
  public void testViewIndexRowUpdate() throws Exception {
    if (async) {
      // No need to run the same test twice one for async = true and the other for async = false
      return;
    }
    Assume.assumeFalse("View indexes do not support CONSISTENCY=EVENTUAL",
      indexDDLOptions.contains("CONSISTENCY=EVENTUAL"));
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      // Create a base table
      String dataTableName = generateUniqueName();
      conn.createStatement()
        .execute("create table " + dataTableName
          + " (oid varchar(10) not null, kp char(3) not null, val1 varchar(10)"
          + "CONSTRAINT pk PRIMARY KEY (oid, kp)) COLUMN_ENCODED_BYTES=0, MULTI_TENANT=true");
      // Create a view on the base table
      String viewName = generateUniqueName();
      conn.createStatement()
        .execute("CREATE VIEW " + viewName + " (id char(10) not null, "
          + "val2 varchar, val3 varchar, CONSTRAINT pk PRIMARY KEY (id)) AS SELECT * FROM "
          + dataTableName + " WHERE kp = '0EC'");
      // Create an index on the view
      String indexName = generateUniqueName();
      conn.createStatement().execute("CREATE INDEX " + indexName + " on " + viewName
        + " (val2) include (val3)" + this.indexDDLOptions);
      Properties props = new Properties();
      props.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, "o1");
      try (Connection tenantConn = DriverManager.getConnection(getUrl(), props)) {
        // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
        // phase)
        // This will leave index rows unverified
        // Create a view of the view
        String childViewName = generateUniqueName();
        tenantConn.createStatement().execute(
          "CREATE VIEW " + childViewName + " (zid CHAR(15)) " + "AS SELECT * FROM " + viewName);
        // Create another view of the child view
        String grandChildViewName = generateUniqueName();
        tenantConn.createStatement().execute("CREATE VIEW " + grandChildViewName
          + " (val4 CHAR(15)) " + "AS SELECT * FROM " + childViewName);
        IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
        tenantConn.createStatement().execute("upsert into " + childViewName
          + " (zid, id, val1, val2, val3) VALUES('z1','1', 'a1','b1','c1')");
        tenantConn.commit();
        IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
        // Activate read repair
        String selectSql = "select val3 from  " + childViewName + " WHERE val2  = 'b1'";
        ResultSet rs = tenantConn.createStatement().executeQuery(selectSql);
        assertTrue(rs.next());
        assertEquals("c1", rs.getString("val3"));
        // Configure IndexRegionObserver to fail the last write phase (i.e., the post index update
        // phase)
        // This will leave index rows unverified
        IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
        tenantConn.createStatement().execute("upsert into " + grandChildViewName
          + " (zid, id, val2, val3, val4) VALUES('z1', '2', 'b2', 'c2', 'd1')");
        tenantConn.commit();
        IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
        // Activate read repair
        selectSql = "select id, val3 from  " + grandChildViewName + " WHERE val2  = 'b2'";
        rs = tenantConn.createStatement().executeQuery(selectSql);
        assertTrue(rs.next());
        assertEquals("2", rs.getString("id"));
        assertEquals("c2", rs.getString("val3"));
      }
    }
  }

  @Test
  public void testOnDuplicateKeyWithIndex() throws Exception {
    if (async || encoded) { // run only once with single cell encoding enabled
      return;
    }
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexTableName = generateUniqueName();
      populateTable(dataTableName); // with two rows ('a', 'ab', 'abc', 'abcd') and ('b', 'bc',
                                    // 'bcd', 'bcde')
      conn.createStatement().execute("CREATE INDEX " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions);
      conn.commit();
      String upsertSql = "UPSERT INTO " + dataTableName + " VALUES ('a') ON DUPLICATE KEY UPDATE "
        + "val1 = val1 || val1, val2 = val2 || val2";
      conn.createStatement().execute(upsertSql);
      conn.commit();
      waitForEventualConsistency();
      String selectSql = "SELECT * from " + dataTableName + " WHERE val1 = 'abab'";
      assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
      ResultSet rs = conn.createStatement().executeQuery(selectSql);
      assertTrue(rs.next());
      assertEquals("a", rs.getString(1));
      assertEquals("abab", rs.getString(2));
      assertEquals("abcabc", rs.getString(3));
      assertEquals("abcd", rs.getString(4));
      assertFalse(rs.next());
    }
  }

  @Test
  public void testWithDistinctPrefixFilter() throws Exception {
    Assume.assumeTrue(async == false);
    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String dataTableName = generateUniqueName();
      String indexTableName = generateUniqueName();
      String ddl = "create table " + dataTableName + " (id varchar(10) not null primary key, "
        + "val1 varchar(10), val2 varchar(10), val3 varchar(10))" + tableDDLOptions;
      conn.createStatement().execute(ddl);
      ddl = "create index " + indexTableName + " on " + dataTableName
        + " (val1) include (val2, val3)" + this.indexDDLOptions;
      conn.createStatement().execute(ddl);
      String[] expectedValues = { "val1_1", "val1_2", "val1_3", "val1_4" };
      int rowCount = 20;
      String dml = "UPSERT INTO " + dataTableName + " VALUES(?, ?, ?, ?)";
      PreparedStatement ps = conn.prepareStatement(dml);
      for (int id = 0; id < rowCount; ++id) {
        ps.setString(1, "id_" + id);
        ps.setString(2, expectedValues[id % expectedValues.length]);
        ps.setString(3, "val2_" + id % 2);
        ps.setString(4, "val3");
        ps.executeUpdate();
      }
      conn.commit();
      waitForEventualConsistency();
      String distinctQuery = "SELECT DISTINCT val1 FROM " + dataTableName;
      try (ResultSet rs = conn.createStatement().executeQuery(distinctQuery)) {
        ExplainPlanAttributes attributes = getExplainAttributes(conn, distinctQuery);
        assertPlan(attributes).table(indexTableName);
        assertNotNull("expected a server distinct prefix filter, plan=" + attributes,
          attributes.getServerDistinctFilter());
        List<String> actualValues = Lists.newArrayList();
        while (rs.next()) {
          actualValues.add(rs.getString(1));
        }
        assertEquals(Arrays.asList(expectedValues), actualValues);
      }
    }
  }

  public static void commitWithException(Connection conn) {
    try {
      conn.commit();
      IndexRegionObserver.setFailPreIndexUpdatesForTesting(false);
      IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      fail();
    } catch (Exception e) {
      // this is expected
    }
  }

  protected void waitForEventualConsistency() throws Exception {
  }

  protected boolean isEventualConsistency() {
    return false;
  }

  /**
   * Skips a read repair test for an eventual index. Read repair runs the same code for all index
   * consistency levels. A background consumer writes the rows of an eventual index. Thus the test
   * needs long waits. The test also gives no new coverage.
   */
  private void assumeStrongConsistency() {
    Assume.assumeFalse("Read repair does not depend on index consistency", isEventualConsistency());
  }

  protected void verifyTableHealth(Connection conn, String dataTableName, String indexTableName)
    throws Exception {
    // Add two rows and check everything is still okay
    conn.createStatement()
      .execute("upsert into " + dataTableName + " values ('a', 'ab', 'abc', 'abcd')");
    conn.createStatement()
      .execute("upsert into " + dataTableName + " values ('z', 'za', 'zab', 'zabc')");
    conn.commit();
    waitForEventualConsistency();
    String selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'ab'";
    /// Verify that we will read from the index table
    assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
    ResultSet rs = conn.createStatement().executeQuery(selectSql);
    assertTrue(rs.next());
    assertEquals("a", rs.getString(1));
    assertEquals("ab", rs.getString(2));
    assertEquals("abc", rs.getString(3));
    assertEquals("abcd", rs.getString(4));
    assertFalse(rs.next());
    selectSql = "SELECT * from " + dataTableName + " WHERE val1  = 'za'";
    /// Verify that we will read from the index table
    assertExplainPlan(conn, selectSql, dataTableName, indexTableName);
    rs = conn.createStatement().executeQuery(selectSql);
    conn.commit();
    assertTrue(rs.next());
    assertEquals("z", rs.getString(1));
    assertEquals("za", rs.getString(2));
    assertEquals("zab", rs.getString(3));
    assertEquals("zabc", rs.getString(4));
    assertFalse(rs.next());
  }
}
