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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.phoenix.coprocessor.MetaDataEndpointImpl;
import org.apache.phoenix.exception.SQLExceptionCode;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.schema.PColumn;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableKey;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.TableViewFinderResult;
import org.apache.phoenix.util.ViewUtil;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.phoenix.thirdparty.com.google.common.base.Joiner;
import org.apache.phoenix.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;
import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

/**
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable
 * law or agreed to in writing, software distributed under the License is distributed on an "AS IS"
 * BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License
 * for the specific language governing permissions and limitations under the License.
 */
@Category(ParallelStatsDisabledTest.class)
public class MetaDataEndpointImplIT extends ParallelStatsDisabledIT {
  private final TableName catalogTable =
    TableName.valueOf(PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME_BYTES);
  private final TableName linkTable =
    TableName.valueOf(PhoenixDatabaseMetaData.SYSTEM_CHILD_LINK_NAME_BYTES);

  /*
   * The tree structure is as follows: Where ParentTable is the Base Table and all children are
   * views and child views respectively. ParentTable / \ leftChild rightChild / leftGrandChild
   */

  @Test
  public void testGettingChildrenAndParentViews() throws Exception {
    String baseTable = generateUniqueName();
    String leftChild = generateUniqueName();
    String rightChild = generateUniqueName();
    String leftGrandChild = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat = "CREATE TABLE IF NOT EXISTS " + baseTable + "  ("
      + " PK2 VARCHAR NOT NULL, V1 VARCHAR, V2 VARCHAR " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)"
      + " )";
    conn.createStatement().execute(ddlFormat);

    conn.createStatement().execute("CREATE VIEW " + rightChild + " AS SELECT * FROM " + baseTable);
    conn.createStatement()
      .execute("CREATE VIEW " + leftChild + " (carrier VARCHAR) AS SELECT * FROM " + baseTable);
    conn.createStatement().execute(
      "CREATE VIEW " + leftGrandChild + " (dropped_calls BIGINT) AS SELECT * FROM " + leftChild);

    PTable table = conn.getTable(baseTable.toUpperCase());
    PTable rightChildTable = conn.getTable(rightChild.toUpperCase());
    System.err.println(rightChildTable);

    TableViewFinderResult childViews = new TableViewFinderResult();
    ViewUtil.findAllRelatives(getUtility().getConnection().getTable(linkTable),
      HConstants.EMPTY_BYTE_ARRAY, table.getSchemaName().getBytes(),
      table.getTableName().getBytes(), PTable.LinkType.CHILD_TABLE, childViews);
    assertEquals(3, childViews.getLinks().size());

    PTable childMostView = conn.getTable(leftGrandChild.toUpperCase());
    TableViewFinderResult parentViews = new TableViewFinderResult();
    ViewUtil.findAllRelatives(getUtility().getConnection().getTable(catalogTable),
      HConstants.EMPTY_BYTE_ARRAY, childMostView.getSchemaName().getBytes(),
      childMostView.getTableName().getBytes(), PTable.LinkType.PARENT_TABLE, parentViews);
    // returns back everything but the parent table - should only return back the left_child and not
    // the right child
    assertEquals(1, parentViews.getLinks().size());
    // now lets check and make sure the columns are correct
    assertColumnNamesEqual(conn.getTable(childMostView.getName().getString()), "PK2", "V1", "V2",
      "CARRIER", "DROPPED_CALLS");

  }

  @Test
  public void testUpsertIntoChildViewWithPK() throws Exception {
    String baseTable = generateUniqueName();
    String view = generateUniqueName();
    String childView = generateUniqueName();

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String baseTableDDL = "CREATE TABLE IF NOT EXISTS " + baseTable
        + " (TENANT_ID VARCHAR NOT NULL, KEY_PREFIX CHAR(3) NOT NULL, "
        + "V1 VARCHAR CONSTRAINT PK PRIMARY KEY(TENANT_ID, KEY_PREFIX)) "
        + "VERSIONS=1, IMMUTABLE_ROWS=TRUE";
      conn.createStatement().execute(baseTableDDL);
      String view1DDL =
        "CREATE VIEW IF NOT EXISTS " + view + "(V2 VARCHAR NOT NULL,V3 BIGINT NOT NULL, "
          + "V4 VARCHAR CONSTRAINT PKVIEW PRIMARY KEY(V2, V3)) AS SELECT * FROM " + baseTable
          + " WHERE KEY_PREFIX = '0CY'";
      conn.createStatement().execute(view1DDL);

      // Create a child view with primary key constraint
      String childViewDDL = "CREATE VIEW IF NOT EXISTS " + childView
        + " (V5 VARCHAR NOT NULL, V6 VARCHAR NOT NULL CONSTRAINT PK PRIMARY KEY "
        + "(V5, V6)) AS SELECT * FROM " + view;
      conn.createStatement().execute(childViewDDL);

      String upsert = "UPSERT INTO " + childView + " (TENANT_ID, V2, V3, V5, V6) "
        + "VALUES ('00D005000000000',  'zzzzz', 10, 'zzzzz', 'zzzzz')";
      conn.createStatement().executeUpdate(upsert);
      conn.commit();
    }
  }

  @Test
  public void testUpsertIntoTenantChildViewWithPK() throws Exception {
    String baseTable = generateUniqueName();
    String view = generateUniqueName();
    String childView = generateUniqueName();
    String tenantId = "TENANT";

    try (Connection conn = DriverManager.getConnection(getUrl())) {
      String baseTableDDL = "CREATE TABLE IF NOT EXISTS " + baseTable
        + " (TENANT_ID VARCHAR NOT NULL, KEY_PREFIX CHAR(3) NOT NULL, "
        + "V1 VARCHAR CONSTRAINT PK PRIMARY KEY(TENANT_ID, KEY_PREFIX)) "
        + "MULTI_TENANT=TRUE, VERSIONS=1, IMMUTABLE_ROWS=TRUE";
      conn.createStatement().execute(baseTableDDL);
      String view1DDL =
        "CREATE VIEW IF NOT EXISTS " + view + "(V2 VARCHAR NOT NULL,V3 BIGINT NOT NULL, "
          + "V4 VARCHAR CONSTRAINT PKVIEW PRIMARY KEY(V2, V3)) AS SELECT * FROM " + baseTable
          + " WHERE KEY_PREFIX = '0CY'";
      conn.createStatement().execute(view1DDL);

      // Create a child view with primary key constraint owned by tenant
      Properties tenantProps = new Properties();
      tenantProps.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, tenantId);
      try (Connection tenantConn = DriverManager.getConnection(getUrl(), tenantProps)) {
        String childViewDDL = "CREATE VIEW IF NOT EXISTS " + childView
          + " (V5 VARCHAR NOT NULL, V6 VARCHAR NOT NULL CONSTRAINT PK PRIMARY KEY "
          + "(V5, V6)) AS SELECT * FROM " + view;
        tenantConn.createStatement().execute(childViewDDL);
        String upsert = "UPSERT INTO " + childView + " (TENANT_ID, V2, V3, V5, V6) "
          + "VALUES ('00D005000000000',  'zzzzz', 10, 'zzzzz', 'zzzzz')";
        tenantConn.createStatement().executeUpdate(upsert);
        tenantConn.commit();
      }
      conn.commit();
    }
  }

  @Test
  public void testGettingOneChild() throws Exception {
    String baseTable = generateUniqueName();
    String leftChild = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat = "CREATE TABLE IF NOT EXISTS " + baseTable + "  ("
      + " PK2 VARCHAR NOT NULL, V1 VARCHAR, V2 VARCHAR " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)"
      + " )";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + leftChild + " (carrier VARCHAR) AS SELECT * FROM " + baseTable);

    // now lets check and make sure the columns are correct
    assertColumnNamesEqual(conn.getTable(leftChild.toUpperCase()), "PK2", "V1", "V2", "CARRIER");
  }

  @Test
  public void testDroppingADerivedColumn() throws Exception {
    String baseTable = generateUniqueName();
    String childView = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat =
      "CREATE TABLE " + baseTable + " (A VARCHAR PRIMARY KEY, B VARCHAR, C VARCHAR)";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + childView + " (D VARCHAR) AS SELECT * FROM " + baseTable);
    assertColumnNamesEqual(conn.getTable(childView.toUpperCase()), "A", "B", "C", "D");
    conn.createStatement().execute("ALTER VIEW " + childView + " DROP COLUMN C");

    // now lets check and make sure the columns are correct
    assertColumnNamesEqual(conn.getTableNoCache(childView.toUpperCase()), "A", "B", "D");

  }

  @Test
  public void testUpdateCacheWithAlteringColumns() throws Exception {
    String tableName = generateUniqueName();
    try (PhoenixConnection conn =
      DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class)) {
      String ddlFormat =
        "CREATE TABLE IF NOT EXISTS " + tableName + "  (" + " PK2 INTEGER NOT NULL, "
          + "V1 INTEGER, V2 INTEGER " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)" + " )";
      conn.createStatement().execute(ddlFormat);
      conn.createStatement().execute("ALTER TABLE " + tableName + " ADD V3 integer");
      PTable table = conn.getTable(tableName.toUpperCase());
      assertColumnNamesEqual(table, "PK2", "V1", "V2", "V3");

      // Set the SCN to the timestamp when V3 column is added
      Properties props = PropertiesUtil.deepCopy(conn.getClientInfo());
      props.setProperty(PhoenixRuntime.CURRENT_SCN_ATTRIB, Long.toString(table.getTimeStamp()));

      try (PhoenixConnection metaConnection =
        new PhoenixConnection(conn, conn.getQueryServices(), props)) {
        // Force update the cache and check if V3 is present in the returned table result
        table = metaConnection.getTableNoCache(tableName.toUpperCase());
        assertColumnNamesEqual(table, "PK2", "V1", "V2", "V3");
      }
    }
  }

  @Test
  public void testDroppingAColumn() throws Exception {
    String baseTable = generateUniqueName();
    String childView = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat =
      "CREATE TABLE " + baseTable + " (A VARCHAR PRIMARY KEY, B VARCHAR, C VARCHAR)";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + childView + " (D VARCHAR) AS SELECT * FROM " + baseTable);
    assertColumnNamesEqual(conn.getTable(childView.toUpperCase()), "A", "B", "C", "D");
    conn.createStatement().execute("ALTER TABLE " + baseTable + " DROP COLUMN C");

    // now lets check and make sure the columns are correct
    assertColumnNamesEqual(conn.getTableNoCache(childView.toUpperCase()), "A", "B", "D");
  }

  @Test
  public void testAlteringBaseColumns() throws Exception {
    String baseTable = generateUniqueName();
    String leftChild = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat = "CREATE TABLE IF NOT EXISTS " + baseTable + "  ("
      + " PK2 VARCHAR NOT NULL, V1 VARCHAR, V2 VARCHAR " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)"
      + " )";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + leftChild + " (carrier VARCHAR) AS SELECT * FROM " + baseTable);

    // now lets check and make sure the columns are correct
    PTable childPTable = conn.getTable(leftChild.toUpperCase());
    assertColumnNamesEqual(childPTable, "PK2", "V1", "V2", "CARRIER");

    // now lets alter the base table by adding a column
    conn.createStatement().execute("ALTER TABLE " + baseTable + " ADD V3 integer");

    // make sure that column was added to the base table
    PTable table = conn.getTableNoCache(baseTable.toUpperCase());
    assertColumnNamesEqual(table, "PK2", "V1", "V2", "V3");

    childPTable = conn.getTableNoCache(leftChild.toUpperCase());
    assertColumnNamesEqual(childPTable, "PK2", "V1", "V2", "V3", "CARRIER");
  }

  @Test
  public void testAddingAColumnWithADifferentDefinition() throws Exception {
    String baseTable = generateUniqueName();
    String view = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat = "CREATE TABLE IF NOT EXISTS " + baseTable + "  ("
      + " PK2 VARCHAR NOT NULL, V1 VARCHAR, V2 VARCHAR " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)"
      + " )";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + view + " (carrier BIGINT) AS SELECT * FROM " + baseTable);
    Map<String, String> expected = new ImmutableMap.Builder<String, String>().put("PK2", "VARCHAR")
      .put("V1", "VARCHAR").put("V2", "VARCHAR").put("CARRIER", "BIGINT").build();

    assertColumnNamesAndDefinitionsEqual(conn.getTable(view.toUpperCase()), expected);
    try {
      conn.createStatement().execute("ALTER TABLE " + baseTable + " ADD carrier VARCHAR");
    } catch (SQLException e) {
      assertEquals(SQLExceptionCode.CANNOT_MUTATE_TABLE.getErrorCode(), e.getErrorCode());
    }

    Map<String, String> expectedBaseTableColumns = new ImmutableMap.Builder<String, String>()
      .put("PK2", "VARCHAR").put("V1", "VARCHAR").put("V2", "VARCHAR").build();

    assertColumnNamesAndDefinitionsEqual(conn.getTable(baseTable.toUpperCase()),
      expectedBaseTableColumns);

    // the view column "CARRIER" should still be unchanged
    Map<String, String> expectedViewColumnDefinition =
      new ImmutableMap.Builder<String, String>().put("PK2", "VARCHAR").put("V1", "VARCHAR")
        .put("V2", "VARCHAR").put("CARRIER", "BIGINT").build();

    assertColumnNamesAndDefinitionsEqual(conn.getTable(view.toUpperCase()),
      expectedViewColumnDefinition);
  }

  public void testDropCascade() throws Exception {
    String baseTable = generateUniqueName();
    String child = generateUniqueName();
    String grandChild = generateUniqueName();
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String ddlFormat = "CREATE TABLE IF NOT EXISTS " + baseTable + "  ("
      + " PK2 VARCHAR NOT NULL, V1 VARCHAR, V2 VARCHAR " + " CONSTRAINT NAME_PK PRIMARY KEY (PK2)"
      + " )";
    conn.createStatement().execute(ddlFormat);
    conn.createStatement()
      .execute("CREATE VIEW " + child + " (A VARCHAR) AS SELECT * FROM " + baseTable);
    conn.createStatement()
      .execute("CREATE VIEW " + grandChild + " (B VARCHAR) AS SELECT * FROM " + child);

    PTable childMostView = conn.getTable(child.toUpperCase());
    // now lets check and make sure the columns are correct
    PTable grandChildPTable = conn.getTable(childMostView.getName().getString());
    assertColumnNamesEqual(grandChildPTable, "PK2", "V1", "V2", "A");

    // now lets drop the parent table
    conn.createStatement().execute("DROP TABLE " + baseTable + " CASCADE");

    // the tables should no longer exist
    try {
      conn.getTableNoCache(baseTable);
      fail();
    } catch (TableNotFoundException e) {
    }
    try {
      conn.getTableNoCache(child);
      fail();
    } catch (TableNotFoundException e) {
    }
    try {
      conn.getTableNoCache(grandChild);
      fail();
    } catch (TableNotFoundException e) {
    }
  }

  @Test
  public void testWhereClause() throws Exception {
    PhoenixConnection conn = (PhoenixConnection) DriverManager.getConnection(getUrl());
    String baseTableName = generateUniqueName();
    String childViewName = generateUniqueName();
    String grandChildViewName = generateUniqueName();
    String baseTableDdl = "CREATE TABLE " + baseTableName + " ("
      + "A0 CHAR(1) NOT NULL PRIMARY KEY," + "A1 CHAR(1), A2 CHAR (1))";
    conn.createStatement().execute(baseTableDdl);
    conn.createStatement().execute(
      "CREATE VIEW " + childViewName + " AS SELECT * FROM " + baseTableName + " WHERE A1 = 'X'");
    conn.createStatement().execute("CREATE VIEW " + grandChildViewName + " AS SELECT * FROM "
      + childViewName + " WHERE A2 = 'Y'");

    PTable childViewTable = conn.getTableNoCache(childViewName);
    PTable grandChildViewTable = conn.getTableNoCache(grandChildViewName);

    assertNotNull(childViewTable.getColumnForColumnName("A1").getViewConstant());
    assertNotNull(grandChildViewTable.getColumnForColumnName("A1").getViewConstant());
    assertNotNull(grandChildViewTable.getColumnForColumnName("A2").getViewConstant());
  }

  @Test
  public void testCreateTableAfterFailedReadReturnsTableFromMutations() throws Exception {
    assertCreateTableAfterFailedRead(false);
  }

  @Test
  public void testCreateTableAfterFailedReadAndBuildReturnsSuccess() throws Exception {
    assertCreateTableAfterFailedRead(true);
  }

  /**
   * Makes the server read after a create fail, and optionally the build from mutations too. The
   * create must succeed in both cases. The client keeps the server DDL timestamp only when the
   * response carries the table.
   */
  private void assertCreateTableAfterFailedRead(boolean failBuild) throws Exception {
    String tableName = generateUniqueName();
    try (PhoenixConnection conn =
      DriverManager.getConnection(getUrl()).unwrap(PhoenixConnection.class)) {
      MetaDataEndpointImpl.setFailReadAfterCreateTableForTesting(tableName, failBuild);
      try {
        conn.createStatement()
          .execute("CREATE TABLE " + tableName + " (K VARCHAR PRIMARY KEY, V VARCHAR)");
      } finally {
        MetaDataEndpointImpl.setFailReadAfterCreateTableForTesting(null, false);
      }
      PTable cached = conn.getTableRef(new PTableKey(null, tableName)).getTable();
      // Read the stored value from the catalog. A metadata refresh keeps the cached table
      // because the table did not change on the server.
      ResultSet catalog = conn.createStatement()
        .executeQuery("SELECT LAST_DDL_TIMESTAMP FROM SYSTEM.CATALOG WHERE TENANT_ID IS NULL"
          + " AND TABLE_SCHEM IS NULL AND TABLE_NAME = '" + tableName + "'"
          + " AND COLUMN_NAME IS NULL AND COLUMN_FAMILY IS NULL");
      assertTrue(catalog.next());
      long stored = catalog.getLong(1);
      assertTrue(stored > 0);
      if (failBuild) {
        assertNull(cached.getLastDDLTimestamp());
      } else {
        assertEquals(Long.valueOf(stored), cached.getLastDDLTimestamp());
      }
      conn.createStatement().execute("UPSERT INTO " + tableName + " VALUES ('a', 'b')");
      conn.commit();
      ResultSet rs = conn.createStatement().executeQuery("SELECT V FROM " + tableName);
      assertTrue(rs.next());
      assertEquals("b", rs.getString(1));
    }
  }

  private void assertColumnNamesEqual(PTable table, String... cols) {
    List<String> actual = Lists.newArrayList();
    for (PColumn column : table.getColumns()) {
      actual.add(column.getName().getString().trim());
    }
    List<String> expected = Arrays.asList(cols);
    assertEquals(Joiner.on(", ").join(expected), Joiner.on(", ").join(actual));
  }

  private void assertColumnNamesAndDefinitionsEqual(PTable table, Map<String, String> expected) {
    Map<String, String> actual = Maps.newHashMap();
    for (PColumn column : table.getColumns()) {
      actual.put(column.getName().getString().trim(), column.getDataType().getSqlTypeName());
    }
    assertEquals(expected, actual);
  }

}
