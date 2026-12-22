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

import static java.util.Collections.singletonMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.end2end.NeedsOwnMiniClusterTest;
import org.apache.phoenix.hbase.index.IndexRegionObserver;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.util.EncodedColumnsUtil;
import org.apache.phoenix.util.QueryUtil;
import org.apache.phoenix.util.ReadOnlyProps;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Global index reads must still repair unverified rows and hide orphans when the scan skips rows by
 * key.
 */
@Category(NeedsOwnMiniClusterTest.class)
@RunWith(Parameterized.class)
public class FilterHintsIndexIT extends BaseTest {

  private final boolean encoded;

  public FilterHintsIndexIT(boolean encoded) {
    this.encoded = encoded;
  }

  @Parameters(name = "encoded={0}")
  public static Collection<Object[]> data() {
    return Arrays.asList(new Object[][] { { true }, { false } });
  }

  @BeforeClass
  public static synchronized void setUp() throws Exception {
    // Age 0: read repair acts on unverified rows at once.
    setUpTestDriver(new ReadOnlyProps(
      singletonMap(QueryServices.GLOBAL_INDEX_ROW_AGE_THRESHOLD_TO_DELETE_MS_ATTRIB, "0")));
  }

  // The switches are static and JVM-wide: clear them so a failed test cannot leak into the next.
  @After
  public void resetSwitches() {
    IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
    IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
  }

  @Test
  public void testUnverifiedRowsRepaired() throws Exception {
    String data = generateUniqueName();
    String index = generateUniqueName();
    createTables(data, index);
    try (Connection conn = DriverManager.getConnection(getUrl());
      Statement stmt = conn.createStatement()) {
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(true);
      stmt.execute("UPSERT INTO " + data + " VALUES ('k1', 'ab', 'v1')");
      stmt.execute("UPSERT INTO " + data + " VALUES ('k2', 'zz', 'v2')");
      stmt.execute("UPSERT INTO " + data + " VALUES ('k3', 'cd', 'v3')");
      conn.commit();
      IndexRegionObserver.setFailPostIndexUpdatesForTesting(false);
      assertEquals(setOf("ab|k1", "zz|k2", "cd|k3"), unverifiedRows(index));

      String inRange = "SELECT ID, VAL2 FROM " + data + " WHERE VAL1 IN ('ab', 'cd', 'qq')";
      String plan = plan(conn, inRange);
      assertTrue(plan, plan.contains(index) && plan.contains("SKIP SCAN ON 3 KEYS"));
      assertEquals(Arrays.asList("k1:v1", "k3:v3"), query(conn, inRange));
      Set<String> left = unverifiedRows(index);
      left.retainAll(setOf("ab|k1", "cd|k3"));
      assertTrue("in-range rows still unverified: " + left, left.isEmpty());

      assertEquals(Arrays.asList("k2:v2"),
        query(conn, "SELECT ID, VAL2 FROM " + data + " WHERE VAL1 = 'zz'"));
      assertEquals(setOf(), unverifiedRows(index));
    }
  }

  @Test
  public void testOrphanIndexRowHidden() throws Exception {
    String data = generateUniqueName();
    String index = generateUniqueName();
    createTables(data, index);
    try (Connection conn = DriverManager.getConnection(getUrl());
      Statement stmt = conn.createStatement()) {
      stmt.execute("UPSERT INTO " + data + " VALUES ('k1', 'ab', 'v1')");
      conn.commit();
      // The index row lands but the data row does not: an orphan.
      IndexRegionObserver.setFailDataTableUpdatesForTesting(true);
      stmt.execute("UPSERT INTO " + data + " VALUES ('k4', 'ab', 'v4')");
      try {
        conn.commit();
        fail("commit should fail while the data table write is down");
      } catch (SQLException expected) {
        // the data-table write is forced to fail, leaving the orphan index row
      } finally {
        IndexRegionObserver.setFailDataTableUpdatesForTesting(false);
      }
      assertEquals(setOf("ab|k4"), unverifiedRows(index));

      String sql = "SELECT ID, VAL2 FROM " + data + " WHERE VAL1 IN ('ab', 'cd')";
      assertEquals(Arrays.asList("k1:v1"), query(conn, sql));
      assertEquals(setOf(), unverifiedRows(index));
    }
  }

  private void createTables(String data, String index) throws SQLException {
    try (Connection conn = DriverManager.getConnection(getUrl());
      Statement stmt = conn.createStatement()) {
      stmt.execute("CREATE TABLE " + data + " (ID VARCHAR(10) PRIMARY KEY, VAL1 VARCHAR(10), "
        + "VAL2 VARCHAR(10))" + (encoded ? "" : " COLUMN_ENCODED_BYTES=0"));
      stmt.execute("CREATE INDEX " + index + " ON " + data + " (VAL1) INCLUDE (VAL2)"
        + (encoded
          ? " IMMUTABLE_STORAGE_SCHEME=SINGLE_CELL_ARRAY_WITH_OFFSETS, COLUMN_ENCODED_BYTES=2"
          : ""));
    }
  }

  /** Index rows whose empty column still says unverified, as "VAL1|ID". Plain scan: no repair. */
  private Set<String> unverifiedRows(String index) throws Exception {
    byte[] emptyColumn = EncodedColumnsUtil.getEmptyKeyValueInfo(encoded).getFirst();
    Set<String> unverified = new TreeSet<>();
    try (Table table = getUtility().getConnection().getTable(TableName.valueOf(index));
      ResultScanner scanner = table.getScanner(new Scan())) {
      for (Result result : scanner) {
        for (Cell cell : result.rawCells()) {
          if (
            CellUtil.matchingQualifier(cell, emptyColumn)
              && CellUtil.matchingValue(cell, QueryConstants.UNVERIFIED_BYTES)
          ) {
            unverified.add(Bytes.toString(result.getRow()).replace('\0', '|'));
          }
        }
      }
    }
    return unverified;
  }

  private static Set<String> setOf(String... keys) {
    return new TreeSet<>(Arrays.asList(keys));
  }

  private static String plan(Connection conn, String sql) throws SQLException {
    try (Statement stmt = conn.createStatement();
      ResultSet rs = stmt.executeQuery("EXPLAIN " + sql)) {
      return QueryUtil.getExplainPlan(rs);
    }
  }

  /** Rows as "ID:VAL2". */
  private static List<String> query(Connection conn, String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
      while (rs.next()) {
        rows.add(rs.getString(1) + ":" + rs.getString(2));
      }
    }
    return rows;
  }
}
