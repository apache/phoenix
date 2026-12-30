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
package org.apache.phoenix.replication;

import static org.apache.phoenix.hbase.index.IndexRegionObserver.PHOENIX_INDEX_CDC_CONSUMER_ENABLED;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.SYSTEM_CHILD_LINK_NAME;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.SYSTEM_SEQUENCE_NAME;
import static org.apache.phoenix.monitoring.GlobalClientMetrics.GLOBAL_HA_REPLICATION_FAILOVER_IN_PROGRESS_COUNT;
import static org.apache.phoenix.query.BaseTest.generateUniqueName;
import static org.apache.phoenix.replication.CrossClusterReplicationTestUtil.findLogFiles;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MiniHBaseCluster;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RegionObserver;
import org.apache.hadoop.hbase.ipc.RpcClient;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.regionserver.MiniBatchOperationInProgress;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.JVMClusterUtil;
import org.apache.hadoop.hbase.util.Threads;
import org.apache.hadoop.hbase.wal.WALEdit;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.test.GenericTestUtils;
import org.apache.phoenix.end2end.NeedsOwnMiniClusterTest;
import org.apache.phoenix.exception.MutationBlockedIOException;
import org.apache.phoenix.exception.ReplicationFailoverInProgressException;
import org.apache.phoenix.hbase.index.IndexRegionObserver;
import org.apache.phoenix.hbase.index.metrics.MetricsHaBypassSourceFactory;
import org.apache.phoenix.hbase.index.metrics.MetricsHaBypassSourceImpl;
import org.apache.phoenix.hbase.index.metrics.MetricsIndexerSource;
import org.apache.phoenix.hbase.index.metrics.MetricsIndexerSourceFactory;
import org.apache.phoenix.hbase.index.metrics.MetricsIndexerSourceImpl;
import org.apache.phoenix.jdbc.ClusterRoleRecord;
import org.apache.phoenix.jdbc.FailoverPhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixResultSet;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.replication.reader.ReplicationLogProcessor;
import org.apache.phoenix.replication.tool.LogFileAnalyzer;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.util.CDCUtil;
import org.apache.phoenix.util.MetaDataUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.QueryUtil;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

@Category(NeedsOwnMiniClusterTest.class)
public class ReplicationLogGroupIT extends ReplicationLogGroupBaseIT {

  @BeforeClass
  public static void doSetup() throws Exception {
    // Disable the IndexCDCConsumer on both clusters: CDC-index regeneration is verified directly,
    // and the consumer's downstream secondary-index convergence is out of scope for these tests.
    conf1.setBoolean(PHOENIX_INDEX_CDC_CONSUMER_ENABLED, false);
    conf2.setBoolean(PHOENIX_INDEX_CDC_CONSUMER_ENABLED, false);
    setupClusters();
  }

  @Test
  public void testUpsertSelectReplicatesViaCloneConnection() throws Exception {
    final String sourceTable = "T_" + generateUniqueName();
    final String targetTable = "T_" + generateUniqueName();
    final String createSourceDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", sourceTable);
    final String createTargetDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", targetTable);

    // Must exceed the default MUTATE_BATCH_SIZE (100) so the in-loop flush at
    // UpsertCompiler.upsertSelect line ~288 fires. That flush calls send() on the cloned
    // connection's MutationState — the only path where the missing haGroup field is observable.
    // For smaller row counts the chunk's mutations are joined back to the parent and the parent's
    // commit does the annotation with its (non-null) haGroup, so the bug stays hidden.
    final int rowCount = 250;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createSourceDdl);
      conn.createStatement().execute(createTargetDdl);
      PreparedStatement insert =
        conn.prepareStatement("upsert into " + sourceTable + " values (?, ?)");
      for (int i = 0; i < rowCount; i++) {
        insert.setInt(1, i);
        insert.setString(2, "v" + i);
        insert.executeUpdate();
      }
      conn.commit();

      conn.setAutoCommit(true);
      conn.createStatement()
        .execute("upsert into " + targetTable + " select id, val from " + sourceTable);
    }

    Map<String, Integer> expected = Maps.newHashMap();
    expected.put(sourceTable, rowCount); // direct upserts on the parent connection
    expected.put(targetTable, rowCount); // upsert-select rows
    expected.put(SYSTEM_CATALOG_NAME, 0);
    expected.put(SYSTEM_CHILD_LINK_NAME, 0);
    verifyReplication(expected);
  }

  /**
   * A server-side DELETE generates its row deletes in the region scanner, which copies
   * {@code _HAGroupName} from the scan onto each mutation. The client must stamp the scan, else the
   * deletes reach IndexRegionObserver as CLIENT_NON_HA and are never replicated to the standby.
   */
  @Test
  public void testServerSideDeleteReplicates() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);
    final String deleteSql = "delete from " + tableName + " where id >= 0";
    final int rowCount = 20;
    long bypassBefore;
    long bypassAfter;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      upsertRows(conn, tableName, rowCount);

      conn.setAutoCommit(true);
      String plan = explain(conn, deleteSql);
      assertTrue("Expected a server-side delete, plan was: " + plan,
        plan.contains("DELETE ROWS SERVER SELECT"));
      bypassBefore = bypassedMutationBlockCount();
      assertEquals(rowCount, conn.createStatement().executeUpdate(deleteSql));
      bypassAfter = bypassedMutationBlockCount();
    }

    Map<String, Integer> expected = Maps.newHashMap();
    // rowCount Puts from the client upserts plus one DeleteFamily per row from the server delete
    assertEquals("Server-side delete batches must carry _HAGroupName", bypassBefore, bypassAfter);
    expected.put(tableName, rowCount * 2);
    verifyReplication(expected);
    replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
  }

  /**
   * Same-table UPSERT SELECT with auto-commit runs in the region scanner (UPSERT ROWS). Like the
   * server-side DELETE, its mutations carry {@code _HAGroupName} only if the client stamped the
   * scan.
   */
  @Test
  public void testServerSideUpsertSelectReplicates() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);
    final String upsertSelectSql =
      "upsert into " + tableName + " (id, val) select id, 'u_' || val from " + tableName;
    final int rowCount = 20;
    long bypassBefore;
    long bypassAfter;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      upsertRows(conn, tableName, rowCount);

      conn.setAutoCommit(true);
      String plan = explain(conn, upsertSelectSql);
      assertTrue("Expected a server-side upsert select, plan was: " + plan,
        plan.contains("UPSERT ROWS"));
      bypassBefore = bypassedMutationBlockCount();
      assertEquals(rowCount, conn.createStatement().executeUpdate(upsertSelectSql));
      bypassAfter = bypassedMutationBlockCount();
    }

    Map<String, Integer> expected = Maps.newHashMap();
    // rowCount Puts from the client upserts plus rowCount Puts from the server upsert select
    assertEquals("Server-side upsert select batches must carry _HAGroupName", bypassBefore,
      bypassAfter);
    expected.put(tableName, rowCount * 2);
    verifyReplication(expected);
    replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
  }

  /**
   * A single-row {@code DELETE ... RETURNING *} with a non-PK filter runs as an atomic server-side
   * delete that opens its own scanner on a copy of the statement scan, bypassing the parallel
   * iterators, so it needs the same scan stamp.
   */
  @Test
  public void testServerSideSingleRowDeleteReturningReplicates() throws Exception {
    Assume.assumeTrue("Atomic delete RETURNING needs HBase 2.4.18+, 2.5.9+, or 2.6.0+",
      isSetCorrectResultEnabledOnHBase());
    final String tableName = "T_" + generateUniqueName();
    final String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);
    // The non-PK filter forces a server scan; a bare PK point delete is sent from the client.
    final String deleteSql = "delete from " + tableName + " where id = 3 and val = 'v3'";
    final int rowCount = 5;
    long bypassBefore;
    long bypassAfter;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      upsertRows(conn, tableName, rowCount);

      conn.setAutoCommit(true);
      // EXPLAIN compiles without RETURNING, so it shows the server-side plan but not the
      // single-row flag; the returned row below proves the atomic path ran.
      String plan = explain(conn, deleteSql);
      assertTrue("Expected a server-side delete, plan was: " + plan,
        plan.contains("DELETE ROWS SERVER SELECT"));
      bypassBefore = bypassedMutationBlockCount();
      try (Statement stmt = conn.createStatement()) {
        stmt.executeUpdate(deleteSql + " RETURNING *");
        ResultSet rs = stmt.getResultSet();
        assertNotNull("Atomic delete should return the deleted row", rs);
        assertTrue(rs.next());
        assertEquals(3, rs.getInt(1));
      }
      bypassAfter = bypassedMutationBlockCount();
      try (
        ResultSet rs = conn.createStatement().executeQuery("select count(*) from " + tableName)) {
        assertTrue(rs.next());
        assertEquals(rowCount - 1, rs.getInt(1));
      }
    }

    Map<String, Integer> expected = Maps.newHashMap();
    assertEquals("Atomic server-side delete batches must carry _HAGroupName", bypassBefore,
      bypassAfter);
    expected.put(tableName, rowCount + 1);
    verifyReplication(expected);
    replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
  }

  /**
   * With {@code ENABLE_SERVER_UPSERT_SELECT}, a cross-table UPSERT SELECT also runs in the region
   * scanner, which writes the target rows through a remote table. Those writes need the same scan
   * stamp.
   */
  @Test
  public void testServerSideCrossTableUpsertSelectReplicates() throws Exception {
    final String sourceTable = "T_" + generateUniqueName();
    final String targetTable = "T_" + generateUniqueName();
    final String createSourceDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", sourceTable);
    final String createTargetDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", targetTable);
    final String upsertSelectSql =
      "upsert into " + targetTable + " (id, val) select id, val from " + sourceTable;
    final int rowCount = 20;
    Properties props = new Properties();
    props.putAll(clientProps);
    props.setProperty(QueryServices.ENABLE_SERVER_UPSERT_SELECT, "true");
    long bypassBefore;
    long bypassAfter;
    try (FailoverPhoenixConnection conn =
      (FailoverPhoenixConnection) DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), props)) {
      conn.createStatement().execute(createSourceDdl);
      conn.createStatement().execute(createTargetDdl);
      upsertRows(conn, sourceTable, rowCount);

      conn.setAutoCommit(true);
      String plan = explain(conn, upsertSelectSql);
      assertTrue("Expected a server-side upsert select, plan was: " + plan,
        plan.contains("UPSERT ROWS"));
      bypassBefore = bypassedMutationBlockCount();
      assertEquals(rowCount, conn.createStatement().executeUpdate(upsertSelectSql));
      bypassAfter = bypassedMutationBlockCount();
    }

    Map<String, Integer> expected = Maps.newHashMap();
    assertEquals("Server-side cross-table upsert select batches must carry _HAGroupName",
      bypassBefore, bypassAfter);
    expected.put(sourceTable, rowCount);
    expected.put(targetTable, rowCount);
    verifyReplication(expected);
    replayAndVerifyAcrossClusters(Arrays.asList(createSourceDdl, createTargetDdl), sourceTable,
      targetTable);
  }

  private static void upsertRows(Connection conn, String tableName, int rowCount) throws Exception {
    PreparedStatement insert = conn.prepareStatement("upsert into " + tableName + " values (?, ?)");
    for (int i = 0; i < rowCount; i++) {
      insert.setInt(1, i);
      insert.setString(2, "v" + i);
      insert.executeUpdate();
    }
    conn.commit();
  }

  private static String explain(Connection conn, String sql) throws Exception {
    try (ResultSet rs = conn.createStatement().executeQuery("EXPLAIN " + sql)) {
      return QueryUtil.getExplainPlan(rs);
    }
  }

  private static long bypassedMutationBlockCount() {
    return ((MetricsHaBypassSourceImpl) MetricsHaBypassSourceFactory.getInstance())
      .getBypassedMutationBlockCountForTesting();
  }

  @Test
  public void testAppendAndSync() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName1 = "I_" + generateUniqueName();
    final String indexName2 = "I_" + generateUniqueName();
    final String indexName3 = "L_" + generateUniqueName();
    final String indexName4 = "U_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s (id1 integer not null, "
      + "id2 integer not null, val1 varchar, val2 varchar "
      + "constraint pk primary key (id1, id2))", tableName);
    String createIndex1Ddl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName1, tableName);
    String createIndex2Ddl = String
      .format("create index if not exists %s on %s (val2) include (val1)", indexName2, tableName);
    String createLocalIndexDdl = String.format(
      "create local index if not exists %s on %s (id2,val1) include (val2)", indexName3, tableName);
    // Uncovered index (no INCLUDE): rows are written UNVERIFIED in PRE and never marked VERIFIED in
    // POST (IRO:2248), so the reader joins back to the data table. Both clusters write only
    // UNVERIFIED rows, so cross-cluster cell equality still holds.
    String createUncoveredIndexDdl =
      String.format("create uncovered index if not exists %s on %s (val1)", indexName4, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndex1Ddl);
      conn.createStatement().execute(createIndex2Ddl);
      conn.createStatement().execute(createLocalIndexDdl);
      conn.createStatement().execute(createUncoveredIndexDdl);
      conn.commit();
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?)");
      // upsert 50 rows
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "abcdefghijklmnopqrstuvwxyz");
          stmt.setString(4, null);
          stmt.executeUpdate();
        }
        conn.commit();
      }

      // Update existing rows changing only the covered column val2 (val1 unchanged). With cell
      // coalescing each phase's index cells share one record, so this exercises:
      // index1 (on val1, includes val2): index row key UNCHANGED -> PRE unverified Put and POST
      // verified Put target the SAME index row, i.e. two writes to the same empty-column
      // qualifier (UNVERIFIED then VERIFIED) split across the PRE and POST records.
      // index2 (on val2): index row key CHANGES (null -> value) -> Delete(oldKey)+Put(newKey).
      PreparedStatement updateVal2 =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val2) VALUES(?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          updateVal2.setInt(1, i);
          updateVal2.setInt(2, j);
          updateVal2.setString(3, "val2_" + i + "_" + j);
          updateVal2.executeUpdate();
        }
      }
      conn.commit();

      // Update existing rows changing the indexed column val1 (val2 unchanged). This flips the
      // roles relative to the previous pass:
      // index1 (on val1): index row key CHANGES -> the PRE record makes the old index row
      // unverified (Put) and the new index row unverified (Put), while the POST record holds a
      // verified Put on the new key and a Delete on the old key -- a Put and a Delete on
      // DIFFERENT rows within one coalesced record, which the grouper must split on the
      // row+type boundary.
      // index2 (on val2): index row key UNCHANGED -> PRE unverified + POST verified on same row.
      PreparedStatement updateVal1 =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val1) VALUES(?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          updateVal1.setInt(1, i);
          updateVal1.setInt(2, j);
          updateVal1.setString(3, "newval1_" + i + "_" + j);
          updateVal1.executeUpdate();
        }
      }
      conn.commit();

      // do some atomic upserts which will be ignored and therefore not replicated
      stmt = conn.prepareStatement(
        "upsert into " + tableName + " VALUES(?, ?, ?) " + "ON DUPLICATE KEY IGNORE");
      conn.setAutoCommit(true);
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 2; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, null);
          assertEquals(0, stmt.executeUpdate());
        }
      }

      // Assert the headline invariant of this feature: the index physical tables receive ZERO
      // replication records (the standby regenerates index entries from the data record). System
      // tables likewise never replicate. We deliberately do NOT assert exact data mutation totals
      // here: the multi-pass update workload's per-table counts are dominated by index-maintenance
      // internals (local-index key churn, verified/unverified empty-column writes) rather than by
      // the coalescing under test, and coalescing is mutation-count invariant by construction. The
      // authoritative correctness check for this workload is the cross-cluster cell-level equality
      // below; the record-count contract of coalescing is pinned separately in
      // testSingleBatchRecordCount.
      Map<String, Integer> expected = Maps.newHashMap();
      expected.put(SYSTEM_CATALOG_NAME, 0);
      expected.put(SYSTEM_CHILD_LINK_NAME, 0);
      expected.put(indexName1, 0);
      expected.put(indexName2, 0);
      expected.put(indexName4, 0);
      verifyReplication(expected);

      // Replay on cluster 2 and verify cross-cluster cell-level equality
      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndex1Ddl, createIndex2Ddl,
        createLocalIndexDdl, createUncoveredIndexDdl), tableName, indexName1, indexName2,
        indexName4);
    }
  }

  /**
   * Uncovered-index-only variant exercising the path where the active NEVER calls
   * {@code getCurrentRowStates}. The skip at {@code IndexRegionObserver:2513-2519} fires when the
   * only index is uncovered and every mutation already carries the indexed column
   * ({@code isPartialUncoveredIndexMutation == false}). With nothing read into
   * {@code dataRowStates}, the active ships NO pre-image cell; the standby receives a
   * self-contained full mutation, takes the same skip, and regenerates the uncovered index purely
   * from the data cells. {@link #testAppendAndSync}'s uncovered index cannot reach this path: that
   * table has a global index (forcing the read) and does val2-only updates (partial w.r.t. the val1
   * index).
   */
  @Test
  public void testUncoveredIndexNoCurrentRowState() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "U_" + generateUniqueName();
    String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val1 varchar, val2 varchar)",
      tableName);
    String createIndexDdl =
      String.format("create uncovered index if not exists %s on %s (val1)", indexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();

      // Full upserts (all columns present), so the indexed column val1 is always supplied and the
      // batch stays non-partial, keeping the active on the skip path.
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?)");
      int rowCount = 10;
      for (int i = 0; i < rowCount; ++i) {
        stmt.setInt(1, i);
        stmt.setString(2, "val1_" + i);
        stmt.setString(3, "val2_" + i);
        stmt.executeUpdate();
      }
      conn.commit();

      // Re-upsert the same rows as full mutations (val1 unchanged, val2 changed) so the index key
      // is stable and the batch remains non-partial.
      for (int i = 0; i < rowCount; ++i) {
        stmt.setInt(1, i);
        stmt.setString(2, "val1_" + i);
        stmt.setString(3, "val2_updated_" + i);
        stmt.executeUpdate();
      }
      conn.commit();

      // The uncovered index physical table must receive zero replication records.
      Map<String, Integer> expected = Maps.newHashMap();
      expected.put(SYSTEM_CATALOG_NAME, 0);
      expected.put(SYSTEM_CHILD_LINK_NAME, 0);
      expected.put(indexName, 0);
      verifyReplication(expected);

      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName,
        indexName);
    }
  }

  /**
   * Negative counter case for PHOENIX-8011: standby replay batches (origin {@code PHX_REPLAY})
   * carry no {@code _HAGroupName} and previously inflated {@code bypassedMutationBlockCount}, which
   * is meant to flag only live client writes that forgot the attribute. This drives an HA write on
   * cluster 1, then replays its log onto cluster 2 and asserts the counter does not move across the
   * replay -- snapshotting tightly around the replay loop only, since the cluster-2 schema DDL runs
   * on a non-HA connection ({@code CLIENT_NON_HA}) and would itself tick the counter. Cross-cluster
   * equality proves the replay actually pushed batches through the standby IRO, so the assertion is
   * not vacuous. Complements {@code BypassedMutationBlockMetricsIT}, which covers the positive
   * ({@code CLIENT_NON_HA} increments) case.
   */
  @Test
  public void testReplayBatchDoesNotIncrementBypassCounter() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    final String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val1 varchar, val2 varchar)",
      tableName);
    final String createIndexDdl =
      String.format("create index if not exists %s on %s (val1)", indexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?)");
      for (int i = 0; i < 10; ++i) {
        stmt.setInt(1, i);
        stmt.setString(2, "val1_" + i);
        stmt.setString(3, "val2_" + i);
        stmt.executeUpdate();
      }
      conn.commit();
    }

    // Quiesce the group so every log file has a durable trailer before the reader recovers its
    // lease (see replayAndVerifyAcrossClusters).
    Path standByLogDir = logGroup.getOrCreatePeerShardManager().getRootDirectoryPath();
    logGroup.close();

    // Create the same schema on cluster 2 before replay. This uses a non-HA connection, so its
    // catalog writes are CLIENT_NON_HA and may tick the counter -- hence the snapshot is taken
    // after this step, not before.
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup)) {
      conn2.createStatement().execute(createTableDdl);
      conn2.createStatement().execute(createIndexDdl);
      conn2.commit();
    }

    FileSystem fs = standByLogDir.getFileSystem(conf2);
    List<Path> logFiles = findLogFiles(standByLogDir, fs);
    assertFalse("Should have at least one log file", logFiles.isEmpty());

    MetricsHaBypassSourceImpl source =
      (MetricsHaBypassSourceImpl) MetricsHaBypassSourceFactory.getInstance();
    long before = source.getBypassedMutationBlockCountForTesting();

    ReplicationLogProcessor processor = ReplicationLogProcessor.get(conf2, haGroupName);
    try {
      for (Path logFile : logFiles) {
        processor.processLogFile(fs, logFile);
      }
    } finally {
      processor.close();
    }

    long after = source.getBypassedMutationBlockCountForTesting();
    assertEquals(
      "standby replay (PHX_REPLAY) batches must not increment bypassedMutationBlockCount", before,
      after);

    // Prove the replay actually drove batches through the standby IRO, so the counter assertion is
    // meaningful and not passing on a no-op replay.
    assertTablesEqualAcrossClusters(tableName);
    assertTablesEqualAcrossClusters(indexName);
  }

  /**
   * Local-index-only variant of {@link #testAppendAndSync}: the table has a local index but no
   * global/uncovered/transform index. Such a table never enters the global-index branch that
   * captures and ships the per-row PRE_IMAGE, so the active must capture it from the local-index
   * prior-row scan instead (see {@code IndexRegionObserver.captureLocalIndexPreImageCells});
   * without that the standby's {@code PreImageLocalTable} would have no prior state and would miss
   * covered columns and old-key tombstones. {@code testAppendAndSync} has both index types and so
   * would not exercise this path. Local-index cells live in the data table's own {@code L#0}
   * family, so verifying the data table cross-cluster also verifies the regenerated local index.
   */
  @Test
  public void testLocalIndexOnly() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String localIndexName = "L_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s (id1 integer not null, "
      + "id2 integer not null, val1 varchar, val2 varchar "
      + "constraint pk primary key (id1, id2))", tableName);
    String createLocalIndexDdl =
      String.format("create local index if not exists %s on %s (id2,val1) include (val2)",
        localIndexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createLocalIndexDdl);
      conn.commit();

      // Insert 50 rows (val2 null) across 5 commits.
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "abcdefghijklmnopqrstuvwxyz");
          stmt.setString(4, null);
          stmt.executeUpdate();
        }
        conn.commit();
      }

      // Update the covered column val2 only (local index row key unchanged): exercises carrying a
      // covered cell forward from the pre-image.
      PreparedStatement updateVal2 =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val2) VALUES(?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          updateVal2.setInt(1, i);
          updateVal2.setInt(2, j);
          updateVal2.setString(3, "val2_" + i + "_" + j);
          updateVal2.executeUpdate();
        }
      }
      conn.commit();

      // Update the indexed column val1 (local index row key CHANGES): exercises the old-key
      // DeleteFamily tombstone, which requires the prior row state from the pre-image.
      PreparedStatement updateVal1 =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val1) VALUES(?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          updateVal1.setInt(1, i);
          updateVal1.setInt(2, j);
          updateVal1.setString(3, "newval1_" + i + "_" + j);
          updateVal1.executeUpdate();
        }
      }
      conn.commit();

      // Delete some rows: exercises full-row DeleteFamily on both data and local index.
      PreparedStatement deleteStmt =
        conn.prepareStatement("delete from " + tableName + " where id1 = ? and id2 = ?");
      for (int j = 0; j < 10; ++j) {
        deleteStmt.setInt(1, 0);
        deleteStmt.setInt(2, j);
        deleteStmt.executeUpdate();
      }
      conn.commit();

      // Replay on cluster 2 and verify cross-cluster cell-level equality. The data table scan
      // covers the L#0 local-index family, so this verifies the regenerated local index too. A
      // local index shares the data region, so there is no separate index physical table to assert
      // zero replication records on -- cross-cluster equality is the whole check.
      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createLocalIndexDdl), tableName);
    }
  }

  /**
   * Pins the per-batch coalescing contract: one server-side batch on a table with one global index
   * and one local index emits exactly one log record -- the coalesced data-table cell stream
   * carrying the per-row pre-image -- regardless of how many rows the batch contains. Neither index
   * is replicated; the standby regenerates both from the data record plus its pre-image, so the
   * global index table has no replication records of its own and the captured data-table cell
   * stream carries no local-index ({@code L#}) cells. This is the explicit must-have check for the
   * global + local scenario: local-index updates run after pre-image capture, so they are never in
   * the shipped stream and the standby cannot double-write them. Cross-cluster cell equality then
   * confirms the single collapsed record still reconstructs the correct data, global index, and (in
   * the data table's own {@code L#0} family) local index on the standby.
   */
  @Test
  public void testSingleBatchRecordCount() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    final String localIndexName = "L_" + generateUniqueName();
    String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val1 varchar, val2 varchar)",
      tableName);
    String createIndexDdl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName);
    String createLocalIndexDdl = String.format(
      "create local index if not exists %s on %s (val2) include (val1)", localIndexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.createStatement().execute(createLocalIndexDdl);
      conn.commit();

      // Insert several rows and commit them as a SINGLE batch (autocommit off, one commit()). All
      // rows in this batch coalesce into one data-table record; index entries are regenerated on
      // the standby, so the index table contributes no replication records.
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?)");
      int rowCount = 5;
      for (int i = 0; i < rowCount; ++i) {
        stmt.setInt(1, i);
        stmt.setString(2, "v1_" + i);
        stmt.setString(3, "v2_" + i);
        stmt.executeUpdate();
      }
      conn.commit();

      // Flush the log group so the standby files are complete, then count records per table.
      logGroup.close();
      Map<String, Integer> recordsByTable = countRecordsByTable();
      LOG.info("Records by table: {}", recordsByTable);
      assertEquals("Data table should have exactly one coalesced record for the batch",
        Integer.valueOf(1), recordsByTable.get(tableName));
      assertNull("Global index table should have no replication records; entries are regenerated"
        + " standby", recordsByTable.get(indexName));

      // The captured data-table cell stream must carry no local-index (L#) cells: local-index
      // updates run after pre-image capture and so are never shipped. The standby regenerates them.
      Map<String, List<Mutation>> logsByTable = groupLogsByTable();
      for (Mutation m : logsByTable.get(tableName)) {
        for (Cell cell : m.getFamilyCellMap().values().stream().flatMap(List::stream)
          .collect(Collectors.toList())) {
          String family = Bytes.toString(CellUtil.cloneFamily(cell));
          assertFalse(
            "Captured data record must not contain local-index (L#) cells, found family " + family,
            family.startsWith(QueryConstants.LOCAL_INDEX_COLUMN_FAMILY_PREFIX));
        }
      }

      // Replay on cluster 2 and verify cross-cluster cell-level equality. Verifying the data table
      // also verifies the regenerated local index, whose cells live in the data table's L#0 family.
      replayAndVerifyAcrossClusters(
        Arrays.asList(createTableDdl, createIndexDdl, createLocalIndexDdl), tableName, indexName);
    }
  }

  @Test
  public void testAppendAndSyncNoIndex() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    // Multiple column families: cf1 and cf2
    String createTableDdl = String.format(
      "create table if not exists %s (id1 integer not null, "
        + "id2 integer not null, cf1.val1 varchar, cf1.val2 varchar, "
        + "cf2.val3 varchar, cf2.val4 integer " + "constraint pk primary key (id1, id2))",
      tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();

      // upsert 50 rows across multiple column families
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?, ?, ?)");
      int rowCount = 50;
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "abcdefghijklmnopqrstuvwxyz");
          stmt.setString(4, null);
          stmt.setString(5, "val3_" + i + "_" + j);
          stmt.setInt(6, i * 10 + j);
          stmt.executeUpdate();
        }
        conn.commit();
      }

      // Delete some rows
      PreparedStatement deleteStmt =
        conn.prepareStatement("delete from " + tableName + " where id1 = ? and id2 = ?");
      int deleteCount = 10;
      for (int j = 0; j < 10; ++j) {
        deleteStmt.setInt(1, 0);
        deleteStmt.setInt(2, j);
        deleteStmt.executeUpdate();
      }
      conn.commit();

      // verify replication mutation counts
      Map<String, Integer> expected = Maps.newHashMap();
      // Each upsert produces Put + Delete (for null columns), row deletes produce DeleteFamily
      expected.put(tableName, rowCount * 2 + deleteCount);
      verifyReplication(expected);

      // Replay on cluster 2 and verify cross-cluster cell-level equality
      replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
    }
  }

  /**
   * Verifies cross-cluster cell-level equality after replay when ON DUPLICATE KEY UPDATE rewrites a
   * row. The atomic upsert path produces a Put (and optionally a Delete with DeleteColumn cells)
   * that flow through the coprocessor merge path the codec must round-trip correctly.
   */
  @Test
  public void testOnDuplicateKeyUpdate() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s "
      + "(pk varchar primary key, counter1 bigint, counter2 varchar)", tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();

      // Initial inserts for 5 distinct rows
      PreparedStatement insert =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, 0, 'init')");
      for (int i = 0; i < 5; ++i) {
        insert.setString(1, "row_" + i);
        insert.executeUpdate();
      }
      conn.commit();

      // ON DUPLICATE KEY UPDATE — increment counter1 and update counter2 a few times per row.
      // Each invocation against an existing row triggers the atomic upsert path which generates
      // Put (and possibly Delete) mutations on the server side and merges CP cells.
      String dml = "UPSERT INTO " + tableName + " VALUES(?, 0, ?) "
        + "ON DUPLICATE KEY UPDATE counter1 = counter1 + 1, counter2 = ?";
      PreparedStatement update = conn.prepareStatement(dml);
      conn.setAutoCommit(true);
      for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 5; ++i) {
          update.setString(1, "row_" + i);
          update.setString(2, "v" + round);
          update.setString(3, "v" + round);
          update.executeUpdate();
        }
      }

      // Set some columns to null via ON DUPLICATE KEY UPDATE — generates DeleteColumn cells
      String dmlNullify =
        "UPSERT INTO " + tableName + " VALUES(?, 0, '') ON DUPLICATE KEY UPDATE counter2 = NULL";
      PreparedStatement nullify = conn.prepareStatement(dmlNullify);
      for (int i = 0; i < 5; ++i) {
        nullify.setString(1, "row_" + i);
        nullify.executeUpdate();
      }

      // Replay on cluster 2 and verify cross-cluster cell-level equality
      replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
    }
  }

  /**
   * Atomic + global index: ON DUPLICATE KEY UPDATE on a table that also has a global index covering
   * the mutated column. The active resolves the on-dup before pre-image capture, so the
   * post-resolution data cells (including any DeleteColumn cells the on-dup generates) are captured
   * into the row's {@code (row, ts)} group with their pre-image; the global index is not
   * replicated. On the standby the reconstructed mutations carry no {@code ATOMIC_OP_ATTRIB} (it is
   * not a replication attribute), so {@code identifyMutationTypes} leaves {@code hasAtomic} false:
   * the standby does not re-resolve the on-dup and the {@code Preconditions.checkState} guard
   * against active-side resolution flags does not fire. Indexing the on-dup-mutated column makes
   * its index key churn (Delete old key + Put new key) across rounds. Cross-cluster cell equality
   * on the data and index tables confirms the standby regenerates the index consistently with the
   * active.
   * <p>
   * Also covers returnResult + global index: a single-row atomic upsert with {@code RETURNING *}
   * sets {@code RETURN_RESULT} on the active mutation, driving {@code context.returnResult} true on
   * the active. {@code RETURN_RESULT} is likewise not a replication attribute, so the standby
   * leaves {@code returnResult} false and {@code checkState} does not fire; the resolved cells
   * (including the index-key change) replicate and regenerate.
   */
  @Test
  public void testOnDuplicateKeyUpdateWithIndex() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s "
      + "(pk varchar primary key, counter1 bigint, counter2 varchar)", tableName);
    String createIndexDdl = String.format(
      "create index if not exists %s on %s (counter2) include (counter1)", indexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();

      // Initial inserts for 5 distinct rows
      PreparedStatement insert =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, 0, 'init')");
      for (int i = 0; i < 5; ++i) {
        insert.setString(1, "row_" + i);
        insert.executeUpdate();
      }
      conn.commit();

      // ON DUPLICATE KEY UPDATE — increment counter1 and rewrite the indexed counter2 a few times
      // per row. Each round changes the index key, so the atomic path emits Delete(oldKey) +
      // Put(newKey) index work that the standby must regenerate from the captured data cells.
      String dml = "UPSERT INTO " + tableName + " VALUES(?, 0, ?) "
        + "ON DUPLICATE KEY UPDATE counter1 = counter1 + 1, counter2 = ?";
      PreparedStatement update = conn.prepareStatement(dml);
      conn.setAutoCommit(true);
      for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < 5; ++i) {
          update.setString(1, "row_" + i);
          update.setString(2, "v" + round);
          update.setString(3, "v" + round);
          update.executeUpdate();
        }
      }

      // Set the indexed column to null via ON DUPLICATE KEY UPDATE — generates DeleteColumn cells
      // on the data row and deletes the index entry for the prior key.
      String dmlNullify =
        "UPSERT INTO " + tableName + " VALUES(?, 0, '') ON DUPLICATE KEY UPDATE counter2 = NULL";
      PreparedStatement nullify = conn.prepareStatement(dmlNullify);
      for (int i = 0; i < 5; ++i) {
        nullify.setString(1, "row_" + i);
        nullify.executeUpdate();
      }

      // Single-row atomic upsert with RETURNING *. RETURN_RESULT is not a replication
      // attribute, so the standby regenerates the index without re-resolving.
      String dmlReturning = "UPSERT INTO " + tableName + " VALUES('row_0', 0, 'init') "
        + "ON DUPLICATE KEY UPDATE counter1 = counter1 + 1, counter2 = 'returned' RETURNING *";
      if (isSetCorrectResultEnabledOnHBase()) {
        Statement returning = conn.createStatement();
        ResultSet rs = returning.execute(dmlReturning) ? returning.getResultSet() : null;
        assertNotNull("RETURNING * should produce a result set", rs);
        assertTrue("RETURNING * should project the atomically updated row", rs.next());
        assertFalse("Single-row atomic upsert returns exactly one row", rs.next());
      } else {
        conn.createStatement().executeUpdate(dmlReturning);
      }

      // Replay on cluster 2 and verify cross-cluster cell-level equality on data and index.
      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName,
        indexName);
    }
  }

  /**
   * Verifies cross-cluster cell-level equality after replay for a table with a Conditional TTL
   * expression. Conditional TTL adds coprocessor cells that get merged into the data mutation,
   * exercising the split-merged-mutation path.
   */
  @Test
  public void testConditionalTTL() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s (id1 integer not null, "
      + "id2 integer not null, val1 varchar, val2 varchar, expired boolean "
      + "constraint pk primary key (id1, id2)) TTL = 'expired = TRUE'", tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();

      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "val1_" + i + "_" + j);
          stmt.setString(4, j % 2 == 0 ? "val2_" + i + "_" + j : null);
          stmt.setBoolean(5, false);
          stmt.executeUpdate();
        }
        conn.commit();
      }

      // Mark some rows expired
      PreparedStatement expireStmt = conn
        .prepareStatement("upsert into " + tableName + " (id1, id2, expired) VALUES(?, ?, true)");
      for (int j = 0; j < 5; ++j) {
        expireStmt.setInt(1, 0);
        expireStmt.setInt(2, j);
        expireStmt.executeUpdate();
      }
      conn.commit();

      // Update rows expired — conditional TTL triggers extra CP cells on update path
      PreparedStatement updateStmt =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val1) VALUES(?, ?, ?)");
      for (int j = 0; j < 5; ++j) {
        updateStmt.setInt(1, 0);
        updateStmt.setInt(2, j);
        updateStmt.setString(3, "val11_" + 0 + "_" + j);
        updateStmt.executeUpdate();
      }
      conn.commit();

      // Replay on cluster 2 and verify cross-cluster cell-level equality
      replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl), tableName);
    }
  }

  /**
   * Conditional TTL + global index: a table with a Conditional TTL expression and a global index
   * covering the columns the TTL evaluation touches. The active evaluates the TTL before pre-image
   * capture, so the pre-image reflects post-conditional-TTL state and the captured data cells
   * (including the masking Deletes the TTL path generates) carry their {@code (row, ts)} group's
   * pre-image; the global index is not replicated. On the standby the reconstructed mutations carry
   * no {@code TTL} attribute (it is not a replication attribute), so {@code identifyMutationTypes}
   * leaves {@code hasConditionalTTL} false: the standby does not re-evaluate the TTL and the
   * {@code Preconditions.checkState} guard against active-side resolution flags does not fire.
   * Cross-cluster cell equality on data and index confirms the standby regenerates the index
   * consistently with the active's post-TTL state.
   */
  @Test
  public void testConditionalTTLWithIndex() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    String createTableDdl = String.format("create table if not exists %s (id1 integer not null, "
      + "id2 integer not null, val1 varchar, val2 varchar, expired boolean "
      + "constraint pk primary key (id1, id2)) TTL = 'expired = TRUE'", tableName);
    // Conditional TTL requires every column the TTL expression references (here: expired) to be
    // present in the index, so it is covered alongside the indexed val1 / included val2.
    String createIndexDdl = String.format(
      "create index if not exists %s on %s (val1) include (val2, expired)", indexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();

      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?, ?)");
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "val1_" + i + "_" + j);
          stmt.setString(4, j % 2 == 0 ? "val2_" + i + "_" + j : null);
          stmt.setBoolean(5, false);
          stmt.executeUpdate();
        }
        conn.commit();
      }

      // Mark some rows expired
      PreparedStatement expireStmt = conn
        .prepareStatement("upsert into " + tableName + " (id1, id2, expired) VALUES(?, ?, true)");
      for (int j = 0; j < 5; ++j) {
        expireStmt.setInt(1, 0);
        expireStmt.setInt(2, j);
        expireStmt.executeUpdate();
      }
      conn.commit();

      // Update the indexed column on expired rows — conditional TTL triggers extra CP cells on the
      // update path and the index key churns (Delete old val1 + Put new val1).
      PreparedStatement updateStmt =
        conn.prepareStatement("upsert into " + tableName + " (id1, id2, val1) VALUES(?, ?, ?)");
      for (int j = 0; j < 5; ++j) {
        updateStmt.setInt(1, 0);
        updateStmt.setInt(2, j);
        updateStmt.setString(3, "val11_" + 0 + "_" + j);
        updateStmt.executeUpdate();
      }
      conn.commit();

      // Replay on cluster 2 and verify cross-cluster cell-level equality on data and index.
      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName,
        indexName);
    }
  }

  /**
   * Plain CDC index (no downstream EVENTUAL secondary index). A CDC index is a STRONG-consistency
   * uncovered index written inline on the data write path; its rowkey leads with
   * {@code PARTITION_ID()} = the encoded data-table region name. The active ships only data cells +
   * per-(row,ts) pre-image (no index records); the standby regenerates the CDC index rowkey with
   * its OWN partition_id. With no EVENTUAL index, {@code IndexCDCConsumer} stays dormant on both
   * clusters, so replay is deterministic. The data table is verified byte-equal; the CDC index is
   * verified equal modulo its leading partition_id (which differs across clusters by design).
   */
  @Test
  public void testCDCIndex() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String cdcName = "CDC_" + generateUniqueName();
    final String cdcIndexName = CDCUtil.getCDCIndexName(cdcName);
    String createTableDdl = String.format(
      "create table if not exists %s (pk integer not null " + "primary key, a varchar, b varchar)",
      tableName);
    String createCdcDdl = String.format("create cdc if not exists %s on %s", cdcName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createCdcDdl);
      conn.commit();

      // Inserts across several commits so the active produces multiple batches.
      PreparedStatement upsert =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?)");
      for (int i = 0; i < 10; ++i) {
        upsert.setInt(1, i);
        upsert.setString(2, "a_" + i);
        upsert.setString(3, "b_" + i);
        upsert.executeUpdate();
        conn.commit();
      }

      // Update a column on some rows (new CDC change events for those rows).
      PreparedStatement update =
        conn.prepareStatement("upsert into " + tableName + " (pk, a) VALUES(?, ?)");
      for (int i = 0; i < 5; ++i) {
        update.setInt(1, i);
        update.setString(2, "a2_" + i);
        update.executeUpdate();
      }
      conn.commit();

      // Delete a few rows (CDC delete events).
      PreparedStatement delete =
        conn.prepareStatement("delete from " + tableName + " where pk = ?");
      for (int i = 5; i < 8; ++i) {
        delete.setInt(1, i);
        delete.executeUpdate();
      }
      conn.commit();

      // Replay on cluster 2 and verify the data table byte-equal; verify the CDC index modulo
      // its leading partition_id.
      replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createCdcDdl), tableName);
      assertCDCIndexEqualAcrossClusters(cdcIndexName);
      // The cross-cluster compare above is symmetric, so it passes whether or not the serialized
      // downstream-index payload is present. Assert it positively against the live config so a
      // serialize=true run that failed to propagate would fail loudly rather than pass
      // degenerately.
      assertCDCIndexPayloadMatchesConfig(cdcIndexName);
    }
  }

  /**
   * This test simulates RS crashes in the middle of write transactions after the edits have been
   * written to the WAL but before they have been replicated to the standby cluster. Those edits
   * will be replicated when the WAL is replayed.
   */
  @Test
  public void testWALRestore() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    MiniHBaseCluster cluster = util.getHBaseCluster();
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    final String createTableDdl =
      String.format("create table if not exists %s (id1 integer not null, "
        + "id2 integer not null, val1 varchar, val2 varchar "
        + "constraint pk primary key (id1, id2))", tableName);
    final String createIndexDdl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();
    }
    // Mini cluster by default comes with only 1 RS. Starting a second RS so that
    // we can kill the RS
    JVMClusterUtil.RegionServerThread rs2 = cluster.startRegionServer();
    ServerName sn2 = rs2.getRegionServer().getServerName();
    // Assign some table regions to the new RS we started above
    moveRegionToServer(table, sn2);
    moveRegionToServer(TableName.valueOf(SYSTEM_CATALOG_NAME), sn2);
    moveRegionToServer(TableName.valueOf(SYSTEM_CHILD_LINK_NAME), sn2);
    int rowCount = 50;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      PreparedStatement stmt =
        conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?)");
      // upsert 50 rows
      for (int i = 0; i < 5; ++i) {
        for (int j = 0; j < 10; ++j) {
          stmt.setInt(1, i);
          stmt.setInt(2, j);
          stmt.setString(3, "abcdefghijklmnopqrstuvwxyz");
          stmt.setString(4, null); // Generate a DeleteColumn cell
          stmt.executeUpdate();
        }
        // we want to simulate RS crash after updating memstore and WAL
        IndexRegionObserver.setIgnoreSyncReplicationForTesting(true);
        conn.commit();
      }
      // Create tenant views for syscat and child link replication
      // Mutations on SYSTEM.CATALOG and SYSTEM.CHILD_LINK are generated on the server side
      // and don't have the HAGroup attribute set
      // createViewHierarchy();
    } finally {
      IndexRegionObserver.setIgnoreSyncReplicationForTesting(false);
    }
    // Kill the RS
    cluster.killRegionServer(rs2.getRegionServer().getServerName());
    // A kill skips the region close, so no postClose closes the killed RS's groups. In a real kill
    // the process is gone; here the group lives on in the test JVM with an open writer, so close
    // it.
    ReplicationLogGroup.closeAll(sn2);
    Threads.sleep(20000); // just to be sure that the kill has fully started.
    // Regions will be re-opened and the WAL will be replayed
    util.waitUntilAllRegionsAssigned(table);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      Map<String, Integer> expected = Maps.newHashMap();
      // For each row 1 Put + 1 Delete (DeleteColumn).
      // Index mutations are not replicated; the standby regenerates them.
      expected.put(tableName, rowCount * 2);
      // 1 tenant view was created
      // expected.put(SYSTEM_CHILD_LINK_NAME, 1);
      // atleast 1 log entry for syscat
      // expected.put(SYSTEM_CATALOG_NAME, 1);
      verifyReplication(expected);
    }
    // Beyond the log-entry count, replay the re-shipped log onto cluster 2 and assert the data
    // table and the standby-regenerated index are byte-for-byte equal across clusters. This
    // exercises index regeneration from the pre-images the WAL-restore re-ship carries -- which
    // ignoreSyncReplicationForTesting must leave intact (it suppresses only the synchronous ship).
    replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName,
      indexName);
  }

  /**
   * Like {@link #testWALRestore}, but the first mutation of each batch is one IndexRegionObserver
   * completes itself, so HBase writes neither it nor the WAL edit set for it: a point DELETE of a
   * missing row in one batch, an ON DUPLICATE KEY IGNORE of an existing row in the other. The
   * upserts after it must reach the WAL with their pre-images, so the WAL-restore re-ship carries
   * what the standby needs to regenerate the index. The index row of the row the ON DUPLICATE KEY
   * IGNORE found is compared by value: see {@link #assertIndexEqualAcrossClustersExceptIgnoredRow}.
   */
  @Test
  public void testWALRestoreWhenFirstMutationSkipped() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    MiniHBaseCluster cluster = util.getHBaseCluster();
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    final String createTableDdl =
      String.format("create table if not exists %s (id1 integer not null, "
        + "id2 integer not null, val1 varchar, val2 varchar "
        + "constraint pk primary key (id1, id2))", tableName);
    final String createIndexDdl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      // The existing row the ON DUPLICATE KEY IGNORE finds
      conn.createStatement().execute("upsert into " + tableName + " values (2, 0, 'e', 'e')");
      conn.commit();
    }
    try (Admin admin = util.getConnection().getAdmin()) {
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setCoprocessor(RecordFirstMutationObserver.class.getName()).build());
    }
    JVMClusterUtil.RegionServerThread rs2 = cluster.startRegionServer();
    ServerName sn2 = rs2.getRegionServer().getServerName();
    moveRegionToServer(table, sn2);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      // we want to simulate RS crash after updating memstore and WAL
      IndexRegionObserver.setIgnoreSyncReplicationForTesting(true);
      // The region server sorts a batch by row, so the mutation on (id1, 0) comes first
      conn.createStatement().execute("delete from " + tableName + " where id1 = 1 and id2 = 0");
      upsertRowsAfterFirst(conn, tableName, 1);
      commitAndAssertFirstMutationSkipped(conn, "Delete", 1);
      conn.createStatement()
        .execute("upsert into " + tableName + " values (2, 0, 'x', 'x') on duplicate key ignore");
      upsertRowsAfterFirst(conn, tableName, 2);
      commitAndAssertFirstMutationSkipped(conn, "Put", 2);
    } finally {
      IndexRegionObserver.setIgnoreSyncReplicationForTesting(false);
    }
    cluster.killRegionServer(sn2);
    // As in testWALRestore: a kill skips the region close, so close the killed RS's groups here
    ReplicationLogGroup.closeAll(sn2);
    Threads.sleep(20000); // just to be sure that the kill has fully started.
    // Regions will be re-opened and the WAL will be replayed
    util.waitUntilAllRegionsAssigned(table);
    replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName);
    assertIndexEqualAcrossClustersExceptIgnoredRow(indexName,
      Bytes.add(Bytes.toBytes("e"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        Bytes.add(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(0))));
  }

  /**
   * Like {@link #testWALRestore}, but the first mutation of the batch skips the WAL, so HBase
   * writes neither it nor the WAL edit set for it to the WAL. The upserts after it must reach the
   * WAL with their pre-images, so the WAL-restore re-ship carries what the standby needs to update
   * the index. The killed region server takes the first mutation with it, and the active keeps only
   * its index row: see {@link #assertIndexEqualAcrossClustersExceptLostRow}.
   */
  @Test
  public void testWALRestoreWhenFirstMutationSkipsWal() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    MiniHBaseCluster cluster = util.getHBaseCluster();
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    final String createTableDdl =
      String.format("create table if not exists %s (id1 integer not null, "
        + "id2 integer not null, val1 varchar, val2 varchar "
        + "constraint pk primary key (id1, id2))", tableName);
    final String createIndexDdl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      // Existing rows, so the upserts after the first mutation ship non-empty pre-images
      for (int id2 = 1; id2 <= 3; id2++) {
        conn.createStatement()
          .execute("upsert into " + tableName + " values (1, " + id2 + ", 'e', 'e')");
      }
      conn.commit();
    }
    try (Admin admin = util.getConnection().getAdmin()) {
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setCoprocessor(RecordFirstMutationObserver.class.getName())
        .setCoprocessor(SkipWalObserver.class.getName()).build());
    }
    JVMClusterUtil.RegionServerThread rs2 = cluster.startRegionServer();
    ServerName sn2 = rs2.getRegionServer().getServerName();
    moveRegionToServer(table, sn2);
    byte[] skipWalRow = Bytes.add(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(0));
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      // we want to simulate RS crash after updating memstore and WAL
      IndexRegionObserver.setIgnoreSyncReplicationForTesting(true);
      SkipWalObserver.skipWalRow = skipWalRow;
      // The region server sorts a batch by row, so the upsert of (1, 0) comes first
      conn.createStatement().execute("upsert into " + tableName + " values (1, 0, 'z', 'z')");
      upsertRowsAfterFirst(conn, tableName, 1);
      RecordFirstMutationObserver.firstMutations.clear();
      conn.commit();
      // One batch of four, all written by HBase, the first to the memstore only
      assertEquals(
        Collections
          .singletonList(RecordFirstMutationObserver.describe("Put", skipWalRow, "NOT_RUN", 4, 4)),
        new ArrayList<>(RecordFirstMutationObserver.firstMutations));
    } finally {
      IndexRegionObserver.setIgnoreSyncReplicationForTesting(false);
      SkipWalObserver.skipWalRow = null;
    }
    cluster.killRegionServer(sn2);
    // As in testWALRestore: a kill skips the region close, so close the killed RS's groups here
    ReplicationLogGroup.closeAll(sn2);
    Threads.sleep(20000); // just to be sure that the kill has fully started.
    // Regions will be re-opened and the WAL will be replayed
    util.waitUntilAllRegionsAssigned(table);
    replayAndVerifyAcrossClusters(Arrays.asList(createTableDdl, createIndexDdl), tableName);
    assertIndexEqualAcrossClustersExceptLostRow(indexName,
      Bytes.add(Bytes.toBytes("z"), QueryConstants.SEPARATOR_BYTE_ARRAY, skipWalRow));
  }

  /**
   * A point DELETE of a missing row committed with upserts: IndexRegionObserver completes the
   * Delete itself, so HBase does not write it, and the synchronous ship carries only the upserts.
   */
  @Test
  public void testSyncReplicationOfBatchWithDeleteOfMissingRow() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement()
        .execute(String.format("create table if not exists %s (id1 integer not null, "
          + "id2 integer not null, val1 varchar, val2 varchar "
          + "constraint pk primary key (id1, id2))", tableName));
      conn.createStatement().execute(String
        .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName));
      conn.commit();
    }
    try (Admin admin = util.getConnection().getAdmin()) {
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setCoprocessor(RecordFirstMutationObserver.class.getName()).build());
    }
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      // The region server sorts a batch by row, so the Delete on (1, 0) comes first
      conn.createStatement().execute("delete from " + tableName + " where id1 = 1 and id2 = 0");
      upsertRowsAfterFirst(conn, tableName, 1);
      commitAndAssertFirstMutationSkipped(conn, "Delete", 1);
    }
    Map<String, Integer> expected = Maps.newHashMap();
    // One Put per upserted row; HBase did not write the Delete, so it is not shipped
    expected.put(tableName, 3);
    verifyReplication(expected);
  }

  /** Upserts rows (id1, 1), (id1, 2) and (id1, 3) of a table keyed (id1, id2), values set. */
  private static void upsertRowsAfterFirst(Connection conn, String tableName, int id1)
    throws SQLException {
    try (PreparedStatement stmt =
      conn.prepareStatement("upsert into " + tableName + " values (?, ?, ?, ?)")) {
      for (int id2 = 1; id2 <= 3; id2++) {
        stmt.setInt(1, id1);
        stmt.setInt(2, id2);
        stmt.setString(3, "a" + id2);
        stmt.setString(4, "b" + id2);
        stmt.executeUpdate();
      }
    }
  }

  /**
   * Commits the four mutations of {@link #upsertRowsAfterFirst} plus one on row (id1, 0) and
   * asserts they reached the region as one batch whose first mutation, the one on (id1, 0),
   * IndexRegionObserver completed itself and whose other three HBase wrote.
   */
  private static void commitAndAssertFirstMutationSkipped(Connection conn, String type, int id1)
    throws SQLException {
    RecordFirstMutationObserver.firstMutations.clear();
    conn.commit();
    byte[] row = Bytes.add(PInteger.INSTANCE.toBytes(id1), PInteger.INSTANCE.toBytes(0));
    assertEquals(
      Collections.singletonList(RecordFirstMutationObserver.describe(type, row, "SUCCESS", 3, 4)),
      new ArrayList<>(RecordFirstMutationObserver.firstMutations));
  }

  /**
   * Asserts an index matches across clusters cell for cell, all versions, except the index row of
   * the row an ON DUPLICATE KEY IGNORE found, which is compared by its latest values. This is a
   * known divergence: the active builds an index row for every row of the batch, the ignored one
   * included, so that index row gets a redundant version at the batch timestamp with the same
   * values, while the ignored upsert is not replicated and the standby keeps only the earlier
   * version. Once the active stops rewriting the index row of a row whose only mutation it ignored,
   * this index can be compared cell for cell like the data table.
   */
  private static void assertIndexEqualAcrossClustersExceptIgnoredRow(String indexName,
    byte[] ignoredIndexRow) throws Exception {
    TableName tn = TableName.valueOf(indexName);
    try (
      org.apache.hadoop.hbase.client.Connection hconn1 = ConnectionFactory.createConnection(conf1);
      org.apache.hadoop.hbase.client.Connection hconn2 = ConnectionFactory.createConnection(conf2);
      Table table1 = hconn1.getTable(tn); Table table2 = hconn2.getTable(tn);
      ResultScanner scanner1 = table1.getScanner(new Scan().readAllVersions());
      ResultScanner scanner2 = table2.getScanner(new Scan().readAllVersions())) {
      boolean sawIgnoredRow = false;
      for (int row = 0;; row++) {
        Result r1 = scanner1.next();
        Result r2 = scanner2.next();
        if (r1 == null && r2 == null) {
          break;
        }
        String where = String.format("Index %s row %d", indexName, row);
        assertNotNull(where + ": cluster 2 has fewer rows", r2);
        assertNotNull(where + ": cluster 1 has fewer rows", r1);
        if (Bytes.equals(r1.getRow(), ignoredIndexRow)) {
          sawIgnoredRow = true;
          assertArrayEquals(where + ": row key", r1.getRow(), r2.getRow());
          assertEquals(where + ": latest values", latestValues(r1), latestValues(r2));
        } else {
          try {
            Result.compareResults(r1, r2, true);
          } catch (Exception e) {
            fail(where + " mismatch: " + e.getMessage());
          }
        }
      }
      assertTrue("Index " + indexName + " has no row " + Bytes.toStringBinary(ignoredIndexRow),
        sawIgnoredRow);
    }
  }

  /**
   * Asserts an index matches across clusters cell for cell, all versions, except one index row only
   * cluster 1 has. The active wrote that index row on another region server for a data row HBase
   * did not write to the WAL, so the killed region server took the data row and the standby never
   * had it.
   */
  private static void assertIndexEqualAcrossClustersExceptLostRow(String indexName,
    byte[] lostIndexRow) throws Exception {
    TableName tn = TableName.valueOf(indexName);
    try (
      org.apache.hadoop.hbase.client.Connection hconn1 = ConnectionFactory.createConnection(conf1);
      org.apache.hadoop.hbase.client.Connection hconn2 = ConnectionFactory.createConnection(conf2);
      Table table1 = hconn1.getTable(tn); Table table2 = hconn2.getTable(tn);
      ResultScanner scanner1 = table1.getScanner(new Scan().readAllVersions());
      ResultScanner scanner2 = table2.getScanner(new Scan().readAllVersions())) {
      List<Result> rows1 = new ArrayList<>();
      scanner1.forEach(rows1::add);
      List<Result> rows2 = new ArrayList<>();
      scanner2.forEach(rows2::add);
      assertTrue("Index " + indexName + " has no row " + Bytes.toStringBinary(lostIndexRow),
        rows1.removeIf(r -> Bytes.equals(r.getRow(), lostIndexRow)));
      assertEquals("Index " + indexName + " row count", rows1.size(), rows2.size());
      for (int row = 0; row < rows1.size(); row++) {
        try {
          Result.compareResults(rows1.get(row), rows2.get(row), true);
        } catch (Exception e) {
          fail(String.format("Index %s row %d mismatch: %s", indexName, row, e.getMessage()));
        }
      }
    }
  }

  /** The latest value of each column of a row, keyed family:qualifier. */
  private static Map<String, String> latestValues(Result result) {
    Map<String, String> values = new TreeMap<>();
    // A Result's cells are sorted by column, the newest version of each first
    for (Cell cell : result.rawCells()) {
      values.putIfAbsent(
        Bytes.toStringBinary(CellUtil.cloneFamily(cell)) + ":"
          + Bytes.toStringBinary(CellUtil.cloneQualifier(cell)),
        Bytes.toStringBinary(CellUtil.cloneValue(cell)));
    }
    return values;
  }

  /**
   * Records the first mutation of each batch on the table it is attached to. It runs after
   * IndexRegionObserver's preBatchMutate and before HBase marks the mutations it wrote SUCCESS, so
   * a mutation HBase wrote reads NOT_RUN here and one IndexRegionObserver completed reads SUCCESS.
   */
  public static class RecordFirstMutationObserver implements RegionCoprocessor, RegionObserver {
    static final List<String> firstMutations = new CopyOnWriteArrayList<>();

    static String describe(String type, byte[] row, String status, int written, int size) {
      return String.format("%s %s %s, %d of %d mutations written", type, Bytes.toStringBinary(row),
        status, written, size);
    }

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void postBatchMutate(ObserverContext<RegionCoprocessorEnvironment> c,
      MiniBatchOperationInProgress<Mutation> miniBatchOp) {
      int written = 0;
      for (int i = 0; i < miniBatchOp.size(); i++) {
        if (
          miniBatchOp.getOperationStatus(i).getOperationStatusCode()
              == HConstants.OperationStatusCode.NOT_RUN
        ) {
          written++;
        }
      }
      Mutation first = miniBatchOp.getOperation(0);
      firstMutations.add(describe(first.getClass().getSimpleName(), first.getRow(),
        miniBatchOp.getOperationStatus(0).getOperationStatusCode().name(), written,
        miniBatchOp.size()));
    }
  }

  /**
   * Makes the Put of one row skip the WAL. HBase runs prePut for each mutation of a batch before
   * preBatchMutate, so IndexRegionObserver sees the batch with that Put's durability already set.
   */
  public static class SkipWalObserver implements RegionCoprocessor, RegionObserver {
    static volatile byte[] skipWalRow;

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void prePut(ObserverContext<RegionCoprocessorEnvironment> c, Put put, WALEdit edit) {
      if (Bytes.equals(skipWalRow, put.getRow())) {
        put.setDurability(Durability.SKIP_WAL);
      }
    }
  }

  /**
   * Holds one write after its WAL commit (in postBatchMutate, before Phoenix replicates it in
   * postBatchMutateIndispensably) until the test releases it.
   */
  public static class HoldAfterWalCommitObserver implements RegionCoprocessor, RegionObserver {
    static volatile byte[] holdRow;
    static volatile CountDownLatch held = new CountDownLatch(1);
    static volatile CountDownLatch release = new CountDownLatch(1);

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void postBatchMutate(ObserverContext<RegionCoprocessorEnvironment> c,
      MiniBatchOperationInProgress<Mutation> miniBatchOp) {
      byte[] row = holdRow;
      if (row == null) {
        return;
      }
      for (int i = 0; i < miniBatchOp.size(); i++) {
        if (Bytes.equals(row, miniBatchOp.getOperation(i).getRow())) {
          LOG.info("Holding write after WAL commit on {} region {}",
            c.getEnvironment().getServerName(),
            c.getEnvironment().getRegionInfo().getEncodedName());
          held.countDown();
          try {
            release.await(120, TimeUnit.SECONDS);
            LOG.info("Released held write on {}", c.getEnvironment().getServerName());
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return;
        }
      }
    }
  }

  /**
   * A graceful RegionServer stop with a write already committed to the WAL but not yet replicated.
   * The write must still be shipped: if the log groups were closed in preStop (before the regions),
   * it would fail replication with the closed-group error and never be shipped. Closing rs2's
   * groups after its last region closes also writes their log trailers, so the log check passes
   * without closing them by hand.
   */
  @Test
  public void testGracefulRegionServerStopClosesLogGroups() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    MiniHBaseCluster cluster = util.getHBaseCluster();
    final String tableName = "T_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(String.format("create table if not exists %s (id1 integer "
        + "not null, val1 varchar constraint pk primary key (id1))", tableName));
      conn.commit();
    }
    try (Admin admin = util.getConnection().getAdmin()) {
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setCoprocessor(HoldAfterWalCommitObserver.class.getName()).build());
    }
    JVMClusterUtil.RegionServerThread rs2 = cluster.startRegionServer();
    ServerName sn2 = rs2.getRegionServer().getServerName();
    moveRegionToServer(table, sn2);

    final int heldId = 1000;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      PreparedStatement stmt = conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?)");
      for (int i = 0; i < 10; ++i) {
        stmt.setInt(1, i);
        stmt.setString(2, "v");
        stmt.executeUpdate();
        conn.commit();
      }
    }
    assertTrue("rs2 should have a replication log group before the stop",
      ReplicationLogGroup.INSTANCES.values().stream().anyMatch(g -> g.getServerName().equals(sn2)));

    HoldAfterWalCommitObserver.held = new CountDownLatch(1);
    HoldAfterWalCommitObserver.release = new CountDownLatch(1);
    HoldAfterWalCommitObserver.holdRow = PInteger.INSTANCE.toBytes(heldId);
    Thread writer = new Thread(() -> {
      try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
        .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
        conn.createStatement()
          .execute("upsert into " + tableName + " VALUES(" + heldId + ", 'held')");
        conn.commit();
      } catch (Exception e) {
        LOG.info("Held upsert failed: {}", e.toString());
      }
    }, "held-writer");
    writer.start();
    try {
      assertTrue("The write should be held after its WAL commit",
        HoldAfterWalCommitObserver.held.await(60, TimeUnit.SECONDS));
      // stop() runs the RS coprocessors' stop in preStop, then marks the server stopped; the held
      // write keeps its region open, so the region close waits for it.
      cluster.stopRegionServer(sn2);
      GenericTestUtils.waitFor(() -> rs2.getRegionServer().isStopped(), 100, 60000);
    } finally {
      HoldAfterWalCommitObserver.holdRow = null;
      HoldAfterWalCommitObserver.release.countDown();
    }
    writer.join(120000);
    rs2.join(120000);
    assertFalse("rs2 should have stopped", rs2.isAlive());
    assertFalse("rs2's replication log groups should be closed on a graceful stop",
      ReplicationLogGroup.INSTANCES.values().stream().anyMatch(g -> g.getServerName().equals(sn2)));
    util.waitUntilAllRegionsAssigned(table);

    // Every row committed on cluster-a, acknowledged or not, must be in the shipped logs.
    Set<String> committed = new HashSet<>();
    try (Connection conn = DriverManager.getConnection(CLUSTERS.getJdbcUrl1(haGroup));
      ResultSet rs = conn.createStatement().executeQuery("select id1 from " + tableName)) {
      while (rs.next()) {
        committed.add(Bytes.toStringBinary(PInteger.INSTANCE.toBytes(rs.getInt(1))));
      }
    }
    assertTrue("The held write was committed on cluster-a",
      committed.contains(Bytes.toStringBinary(PInteger.INSTANCE.toBytes(heldId))));
    logGroup.close();
    List<Mutation> shippedMutations = groupLogsByTable().get(tableName);
    Set<String> shipped = new HashSet<>();
    if (shippedMutations != null) {
      for (Mutation m : shippedMutations) {
        shipped.add(Bytes.toStringBinary(m.getRow()));
      }
    }
    Set<String> missing = new HashSet<>(committed);
    missing.removeAll(shipped);
    assertTrue("Rows committed on the active but never shipped: " + missing, missing.isEmpty());

    // rs2 committed the held write, so rs2's own log must carry it. A client retry through the
    // reopened region would also ship the row, but from another server's log, hiding a lost first
    // attempt.
    Path root = logGroup.getOrCreatePeerShardManager().getRootDirectoryPath();
    FileSystem fs = root.getFileSystem(conf2);
    LogFileAnalyzer analyzer = new LogFileAnalyzer();
    analyzer.setConf(conf2);
    Set<String> shippedByRs2 = new HashSet<>();
    RemoteIterator<LocatedFileStatus> files = fs.listFiles(root, true);
    while (files.hasNext()) {
      Path file = files.next().getPath();
      if (!file.getName().contains(sn2.getServerName())) {
        continue;
      }
      List<Mutation> mutations = analyzer.groupLogsByTable(file.toString()).get(tableName);
      if (mutations != null) {
        for (Mutation m : mutations) {
          shippedByRs2.add(Bytes.toStringBinary(m.getRow()));
        }
      }
    }
    assertTrue("rs2 committed the held write but its log does not carry it",
      shippedByRs2.contains(Bytes.toStringBinary(PInteger.INSTANCE.toBytes(heldId))));
  }

  /**
   * A stop after the server's regions were moved away, as a graceful_stop.sh-style unload does. No
   * IndexRegionObserver region close happens during the stop, so the stop itself must close the
   * server's groups.
   */
  @Test
  public void testRegionServerStopAfterUnloadClosesLogGroups() throws Exception {
    HBaseTestingUtility util = CLUSTERS.getHBaseCluster1();
    MiniHBaseCluster cluster = util.getHBaseCluster();
    final String tableName = "T_" + generateUniqueName();
    TableName table = TableName.valueOf(tableName);
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(String.format("create table if not exists %s (id1 integer "
        + "not null, val1 varchar constraint pk primary key (id1))", tableName));
      conn.commit();
    }
    ServerName sn1 = cluster.getRegionServer(0).getServerName();
    // Keep the balancer from moving another IndexRegionObserver region (e.g. SYSTEM.CATALOG) onto
    // rs2, which would make its stop close the groups through regionClosed instead.
    boolean balancerWasOn = util.getAdmin().balancerSwitch(false, true);
    try {
      JVMClusterUtil.RegionServerThread rs2 = cluster.startRegionServer();
      ServerName sn2 = rs2.getRegionServer().getServerName();
      moveRegionToServer(table, sn2);
      try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
        .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
        conn.createStatement().execute("upsert into " + tableName + " VALUES(1, 'v')");
        conn.commit();
      }
      assertTrue("rs2 should have a replication log group before the unload",
        ReplicationLogGroup.INSTANCES.values().stream()
          .anyMatch(g -> g.getServerName().equals(sn2)));

      moveRegionToServer(table, sn1);
      assertTrue("rs2 must host no IndexRegionObserver region before the stop",
        rs2.getRegionServer().getRegions().stream().noneMatch(
          r -> r.getCoprocessorHost().findCoprocessor(IndexRegionObserver.class) != null));
      assertTrue("Regions moving away while running must leave rs2's groups open",
        ReplicationLogGroup.INSTANCES.values().stream()
          .anyMatch(g -> g.getServerName().equals(sn2)));

      cluster.stopRegionServer(sn2);
      rs2.join(120000);
      assertFalse("rs2 should have stopped", rs2.isAlive());
      assertFalse("rs2's replication log groups should be closed by the stop",
        ReplicationLogGroup.INSTANCES.values().stream()
          .anyMatch(g -> g.getServerName().equals(sn2)));
    } finally {
      util.getAdmin().balancerSwitch(balancerWasOn, true);
    }
  }

  /**
   * End-to-end replication of the tenant-owned SYSTEM.CATALOG and SYSTEM.CHILD_LINK rows that back
   * a tenant view. Models the intended HA topology: the base table and the global view are global
   * objects created independently on both clusters (their catalog/child-link rows are non-tenant
   * and never replicate), while the tenant view is created only on the active over an HA connection
   * so its tenant-owned metadata and data replicate to the standby. After replaying the log onto
   * cluster 2, the tenant view must materialize there purely from the replicated metadata, and the
   * base physical table must match cluster 1 cell-for-cell.
   * <p>
   * This exercises the production path in {@code IndexRegionObserver} that ships tenant-owned
   * SYSTEM.CATALOG / SYSTEM.CHILD_LINK rows -- the DDL mutations carry {@code _HAGroupName} because
   * they are built through the client {@code MutationState} of a FailoverPhoenix (HA) connection.
   */
  @Test
  public void testSystemTables() throws Exception {
    final String baseTable = "T_" + generateUniqueName();
    final String globalView = "GV_" + generateUniqueName();
    final String tenantView = "TV_" + generateUniqueName();
    final String tenantIndex = "TVI_" + generateUniqueName();
    final String tenantId = "TENANT_" + name.getMethodName();
    final int rowCount = 5;

    final String baseTableDdl = "CREATE TABLE IF NOT EXISTS " + baseTable
      + " (TENANT_ID VARCHAR NOT NULL, KP CHAR(3) NOT NULL, ID CHAR(10) NOT NULL, NUM BIGINT "
      + "CONSTRAINT PK PRIMARY KEY (TENANT_ID, KP, ID)) MULTI_TENANT=true";
    // Equality predicate keeps the view (and the tenant view derived from it) updatable.
    final String globalViewDdl = "CREATE VIEW IF NOT EXISTS " + globalView
      + " (COL1 VARCHAR) AS SELECT * FROM " + baseTable + " WHERE KP = 'abc'";
    final String tenantViewDdl = "CREATE VIEW " + tenantView + " AS SELECT * FROM " + globalView;

    // Global objects on the active: base table + global view. Created over the HA connection, but
    // their catalog / child-link rows are non-tenant and are filtered out of replication.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(baseTableDdl);
      conn.createStatement().execute(globalViewDdl);
      conn.commit();
    }

    // Tenant view + tenant data on the active over a tenant-scoped HA connection: these carry
    // _HAGroupName and are the only rows that replicate.
    Properties tenantProps = (Properties) clientProps.clone();
    tenantProps.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, tenantId);
    try (
      Connection tenantConn = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), tenantProps)) {
      tenantConn.createStatement().execute(tenantViewDdl);
      tenantConn.createStatement()
        .execute("CREATE INDEX " + tenantIndex + " ON " + tenantView + " (COL1)");
      tenantConn.commit();
      PreparedStatement stmt = tenantConn
        .prepareStatement("UPSERT INTO " + tenantView + " (ID, NUM, COL1) VALUES (?, ?, ?)");
      for (int i = 0; i < rowCount; i++) {
        stmt.setString(1, "row" + i);
        stmt.setLong(2, i + 1);
        stmt.setString(3, "val_" + i);
        stmt.executeUpdate();
      }
      tenantConn.commit();
    }

    // The only SYSTEM.* rows shipped are the tenant view's catalog rows and its single child link.
    logGroup.close();
    Map<String, List<Mutation>> logsByTable = groupLogsByTable();
    dumpTableLogCount(logsByTable);
    Map<String,
      List<Mutation>> systemTables = logsByTable.entrySet().stream()
        .filter(entry -> entry.getKey().startsWith(QueryConstants.SYSTEM_SCHEMA_NAME))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    assertEquals("Only SYSTEM.CATALOG and SYSTEM.CHILD_LINK should replicate", 2,
      systemTables.size());
    assertEquals("One tenant view => one tenant-owned child link", 1,
      getCountForTable(systemTables, SYSTEM_CHILD_LINK_NAME));
    assertTrue("Tenant view catalog rows should replicate",
      getCountForTable(systemTables, SYSTEM_CATALOG_NAME) > 0);
    assertTrue("Tenant data written through the base physical table should replicate",
      getCountForTable(logsByTable, baseTable) > 0);

    // Recreate the global objects on the standby and replay. The MULTI_TENANT base table auto-
    // creates the shared view-index physical table, so the standby IRO regenerates the tenant view
    // index entries from the replayed base data; both the base table and that index physical table
    // must match cluster 1 cell-for-cell.
    String viewIndexPhysicalName = MetaDataUtil.getViewIndexPhysicalName(baseTable);
    replayAndVerifyAcrossClusters(Arrays.asList(baseTableDdl, globalViewDdl), baseTable,
      viewIndexPhysicalName);

    // The tenant view materializes on the standby from the replayed metadata alone, and the
    // COUNT(*) is served by the (regenerated) tenant view index -- the optimizer prefers it over a
    // full base-table scan.
    Properties tenantProps2 = new Properties();
    tenantProps2.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, tenantId);
    try (
      Connection tenantConn2 =
        DriverManager.getConnection(CLUSTERS.getJdbcUrl2(haGroup), tenantProps2);
      Statement stmt = tenantConn2.createStatement();
      ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tenantView)) {
      String explainPlan =
        QueryUtil.getExplainPlan(rs.unwrap(PhoenixResultSet.class).getUnderlyingIterator());
      assertTrue("COUNT(*) on the tenant view should be served by the tenant view index, plan was: "
        + explainPlan, explainPlan.contains(viewIndexPhysicalName));
      assertTrue(rs.next());
      assertEquals("Tenant view should be queryable on the standby after replay", rowCount,
        rs.getInt(1));
    }
  }

  /**
   * Production variant of {@link #testSystemTables()} where the index lives on the GLOBAL view and
   * there is no tenant view index: base table, global view, and a global view index are global
   * objects created independently on both clusters (none of their metadata replicates), while only
   * the tenant view and its upserts are created on the active over an HA connection. Tenant upserts
   * still populate the shared view-index physical table with tenant-scoped entries, so on the
   * standby the IRO regenerates those global-view-index entries from the replayed base data even
   * though no index metadata was replicated. Both the base table and the shared index physical
   * table must match cluster 1, and the tenant view COUNT(*) on the standby must be served by the
   * global view index.
   */
  @Test
  public void testSystemTablesWithGlobalViewIndex() throws Exception {
    final String baseTable = "T_" + generateUniqueName();
    final String globalView = "GV_" + generateUniqueName();
    final String globalIndex = "GVI_" + generateUniqueName();
    final String tenantView = "TV_" + generateUniqueName();
    final String tenantId = "TENANT_" + name.getMethodName();
    final int rowCount = 5;

    final String baseTableDdl = "CREATE TABLE IF NOT EXISTS " + baseTable
      + " (TENANT_ID VARCHAR NOT NULL, KP CHAR(3) NOT NULL, ID CHAR(10) NOT NULL, NUM BIGINT "
      + "CONSTRAINT PK PRIMARY KEY (TENANT_ID, KP, ID)) MULTI_TENANT=true";
    // Equality predicate keeps the view (and the tenant view derived from it) updatable.
    final String globalViewDdl = "CREATE VIEW IF NOT EXISTS " + globalView
      + " (COL1 VARCHAR) AS SELECT * FROM " + baseTable + " WHERE KP = 'abc'";
    final String globalIndexDdl =
      "CREATE INDEX IF NOT EXISTS " + globalIndex + " ON " + globalView + " (COL1)";
    final String tenantViewDdl = "CREATE VIEW " + tenantView + " AS SELECT * FROM " + globalView;

    // Global objects on the active: base table + global view + global view index. All are
    // non-tenant
    // and their catalog / child-link rows are filtered out of replication.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(baseTableDdl);
      conn.createStatement().execute(globalViewDdl);
      conn.createStatement().execute(globalIndexDdl);
      conn.commit();
    }

    // Tenant view + tenant data on the active over a tenant-scoped HA connection: these carry
    // _HAGroupName and are the only rows that replicate. No tenant view index here.
    Properties tenantProps = (Properties) clientProps.clone();
    tenantProps.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, tenantId);
    try (
      Connection tenantConn = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), tenantProps)) {
      tenantConn.createStatement().execute(tenantViewDdl);
      tenantConn.commit();
      PreparedStatement stmt = tenantConn
        .prepareStatement("UPSERT INTO " + tenantView + " (ID, NUM, COL1) VALUES (?, ?, ?)");
      for (int i = 0; i < rowCount; i++) {
        stmt.setString(1, "row" + i);
        stmt.setLong(2, i + 1);
        stmt.setString(3, "val_" + i);
        stmt.executeUpdate();
      }
      tenantConn.commit();
    }

    // The only SYSTEM.* rows shipped are the tenant view's catalog rows and its single child link;
    // the global view index contributes no replicated metadata.
    logGroup.close();
    Map<String, List<Mutation>> logsByTable = groupLogsByTable();
    dumpTableLogCount(logsByTable);
    Map<String,
      List<Mutation>> systemTables = logsByTable.entrySet().stream()
        .filter(entry -> entry.getKey().startsWith(QueryConstants.SYSTEM_SCHEMA_NAME))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    assertEquals("Only SYSTEM.CATALOG and SYSTEM.CHILD_LINK should replicate", 2,
      systemTables.size());
    assertEquals("One tenant view => one tenant-owned child link", 1,
      getCountForTable(systemTables, SYSTEM_CHILD_LINK_NAME));
    assertTrue("Tenant view catalog rows should replicate",
      getCountForTable(systemTables, SYSTEM_CATALOG_NAME) > 0);
    assertTrue("Tenant data written through the base physical table should replicate",
      getCountForTable(logsByTable, baseTable) > 0);

    // Recreate the global objects (including the global view index) on the standby and replay. The
    // standby IRO regenerates the global-view-index entries for the tenant rows from the replayed
    // base data; both the base table and the shared index physical table must match cluster 1.
    String viewIndexPhysicalName = MetaDataUtil.getViewIndexPhysicalName(baseTable);
    replayAndVerifyAcrossClusters(Arrays.asList(baseTableDdl, globalViewDdl, globalIndexDdl),
      baseTable, viewIndexPhysicalName);

    // The tenant view materializes on the standby from the replayed metadata alone, and the
    // COUNT(*) is served by the (regenerated) global view index.
    Properties tenantProps2 = new Properties();
    tenantProps2.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, tenantId);
    try (
      Connection tenantConn2 =
        DriverManager.getConnection(CLUSTERS.getJdbcUrl2(haGroup), tenantProps2);
      Statement stmt = tenantConn2.createStatement();
      ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tenantView)) {
      String explainPlan =
        QueryUtil.getExplainPlan(rs.unwrap(PhoenixResultSet.class).getUnderlyingIterator());
      assertTrue("COUNT(*) on the tenant view should be served by the global view index, plan was: "
        + explainPlan, explainPlan.contains(viewIndexPhysicalName));
      assertTrue(rs.next());
      assertEquals("Tenant view should be queryable on the standby after replay", rowCount,
        rs.getInt(1));
    }
  }

  /**
   * End-to-end replication of SYSTEM.SEQUENCE. A sequence created and advanced on the active over
   * an HA connection replicates its CREATE and INCREMENT writes; the standby never runs CREATE
   * SEQUENCE, so its SYSTEM.SEQUENCE row must materialize purely from replay. After replaying the
   * log onto cluster 2, NEXT VALUE FOR on the standby must resume from the replicated value rather
   * than restart from START -- i.e. no duplicate sequence values after failover.
   * <p>
   * This is the bare-minimum verbatim path (see {@code SchemaUtil.shouldReplicateTable}), which
   * assumes ordered replay: because every sequence cell shares one constant timestamp, the
   * last-applied CURRENT_VALUE Put wins, and sequential replay applies them in log order.
   */
  @Test
  public void testSystemSequence() throws Exception {
    final String sequenceName = "SEQ_" + generateUniqueName();
    final int nextCount = 5;
    final String createSeqDdl =
      "CREATE SEQUENCE " + sequenceName + " START WITH 1 INCREMENT BY 1 CACHE 1";

    long lastActiveValue = -1;
    // Create + advance the sequence on the active over an HA connection so the CREATE Append and
    // the INCREMENT mutations carry _HAGroupName and replicate. The sequence is NOT created on
    // cluster 2; its SYSTEM.SEQUENCE row must materialize purely from replay.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createSeqDdl);
      conn.commit();
      for (int i = 0; i < nextCount; i++) {
        try (ResultSet rs =
          conn.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
          assertTrue(rs.next());
          lastActiveValue = rs.getLong(1);
        }
      }
    }

    // The CREATE and INCREMENT writes to SYSTEM.SEQUENCE must have been shipped.
    logGroup.close();
    Map<String, List<Mutation>> logsByTable = groupLogsByTable();
    dumpTableLogCount(logsByTable);
    assertTrue("SYSTEM.SEQUENCE writes should replicate",
      getCountForTable(logsByTable, SYSTEM_SEQUENCE_NAME) > 0);

    // Replay onto cluster 2 without creating the sequence there; the row is built from replay.
    replayAndVerifyAcrossClusters(Collections.emptyList());

    // On the standby, NEXT VALUE FOR resumes from the replicated value: the next value is one past
    // the last value handed out on the active, not START (which would collide with 1..lastActive).
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup); ResultSet rs =
      conn2.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
      assertTrue(rs.next());
      assertEquals("Standby must resume from the replicated sequence value, not restart from START",
        lastActiveValue + 1, rs.getLong(1));
    }
  }

  /**
   * Same as {@link #testSystemSequence} but with CACHE &gt; 1, the realistic production path. The
   * server reserves a whole block per round trip, so the replicated CURRENT_VALUE jumps ahead of
   * the last value handed out on the active. The standby therefore resumes strictly past
   * lastActiveValue (a benign gap), never duplicating a value -- so the invariant is {@code
   * standbyNext > lastActiveValue}, not the exact {@code lastActiveValue + 1} that only holds for
   * CACHE 1.
   */
  @Test
  public void testSystemSequenceWithCache() throws Exception {
    final String sequenceName = "SEQ_" + generateUniqueName();
    final int nextCount = 5;
    final String createSeqDdl =
      "CREATE SEQUENCE " + sequenceName + " START WITH 1 INCREMENT BY 1 CACHE 100";

    long lastActiveValue = -1;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createSeqDdl);
      conn.commit();
      for (int i = 0; i < nextCount; i++) {
        try (ResultSet rs =
          conn.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
          assertTrue(rs.next());
          lastActiveValue = rs.getLong(1);
        }
      }
    }

    logGroup.close();
    Map<String, List<Mutation>> logsByTable = groupLogsByTable();
    dumpTableLogCount(logsByTable);
    assertTrue("SYSTEM.SEQUENCE writes should replicate",
      getCountForTable(logsByTable, SYSTEM_SEQUENCE_NAME) > 0);

    replayAndVerifyAcrossClusters(Collections.emptyList());

    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup); ResultSet rs =
      conn2.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
      assertTrue(rs.next());
      assertTrue("Standby must resume past the last active value (gap allowed, never a duplicate)",
        rs.getLong(1) > lastActiveValue);
    }
  }

  /**
   * DROP SEQUENCE must NOT replicate: the drop's Delete is left untagged (see
   * SequenceRegionObserver.preAppend), so only the CREATE and INCREMENT writes ship. After dropping
   * on the active and replaying onto cluster 2, the standby's SYSTEM.SEQUENCE row must survive --
   * NEXT VALUE FOR there still resumes from the replicated value. A regression that shipped the
   * drop would wipe the standby row and this NEXT VALUE FOR would fail.
   */
  @Test
  public void testSystemSequenceDropNotReplicated() throws Exception {
    final String sequenceName = "SEQ_" + generateUniqueName();
    final int nextCount = 5;
    final String createSeqDdl =
      "CREATE SEQUENCE " + sequenceName + " START WITH 1 INCREMENT BY 1 CACHE 1";

    long lastActiveValue = -1;
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createSeqDdl);
      conn.commit();
      for (int i = 0; i < nextCount; i++) {
        try (ResultSet rs =
          conn.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
          assertTrue(rs.next());
          lastActiveValue = rs.getLong(1);
        }
      }
      // Drop on the active. The Delete is untagged, so it must not ship.
      conn.createStatement().execute("DROP SEQUENCE " + sequenceName);
      conn.commit();
    }

    logGroup.close();
    replayAndVerifyAcrossClusters(Collections.emptyList());

    // The standby row survived replay: NEXT VALUE FOR resumes from the replicated value rather than
    // failing (which it would if the drop's Delete had been shipped and wiped the row).
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup); ResultSet rs =
      conn2.createStatement().executeQuery("SELECT NEXT VALUE FOR " + sequenceName)) {
      assertTrue(rs.next());
      assertEquals(
        "Standby row must survive a non-replicated DROP and resume from replicated value",
        lastActiveValue + 1, rs.getLong(1));
    }
  }

  /**
   * Verifies that when data mutations are replayed on the standby via ReplicationLogProcessor,
   * IndexRegionObserver on the standby generates index mutations from the data mutations. The
   * replication log contains only data table mutations (no index mutations).
   */
  @Test
  public void testIndexRegenerationOnStandby() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    int rowCount = 10;

    // Create table and index on cluster 1 and insert data
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement()
        .execute(String.format("CREATE TABLE %s (ID1 INTEGER NOT NULL, ID2 INTEGER NOT NULL, "
          + "VAL1 VARCHAR CONSTRAINT PK PRIMARY KEY (ID1, ID2))", tableName));
      conn.createStatement()
        .execute(String.format("CREATE INDEX %s ON %s (VAL1)", indexName, tableName));
      conn.commit();
      PreparedStatement stmt =
        conn.prepareStatement("UPSERT INTO " + tableName + " VALUES(?, ?, ?)");
      for (int i = 0; i < rowCount; i++) {
        stmt.setInt(1, i);
        stmt.setInt(2, i);
        stmt.setString(3, "val_" + i);
        stmt.executeUpdate();
      }
      conn.commit();
    }

    // Get the standby log dir path before closing the logGroup
    Path standByLogDir = logGroup.getOrCreatePeerShardManager().getRootDirectoryPath();

    // Verify replication log has only data table mutations (no index mutations)
    logGroup.close();
    Map<String, List<Mutation>> logsByTable = groupLogsByTable();
    dumpTableLogCount(logsByTable);
    assertTrue("Replication log should contain data table mutations",
      logsByTable.containsKey(tableName));
    assertFalse("Replication log should NOT contain index table mutations",
      logsByTable.containsKey(indexName));

    // Debug: dump cell timestamps from first deserialized mutation
    List<Mutation> dataMutations = logsByTable.get(tableName);
    if (dataMutations != null && !dataMutations.isEmpty()) {
      Mutation firstMut = dataMutations.get(0);
      LOG.info("First mutation type={} ts={}", firstMut.getClass().getSimpleName(),
        firstMut.getTimestamp());
      for (Map.Entry<byte[], List<Cell>> entry : firstMut.getFamilyCellMap().entrySet()) {
        for (Cell cell : entry.getValue()) {
          LOG.info("  Cell: cf={} qual={} ts={} type={}",
            Bytes.toStringBinary(CellUtil.cloneFamily(cell)),
            Bytes.toStringBinary(CellUtil.cloneQualifier(cell)), cell.getTimestamp(),
            cell.getType());
        }
      }
    }

    // Create the same table and index on cluster 2
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup)) {
      conn2.createStatement().execute(
        String.format("CREATE TABLE IF NOT EXISTS %s (ID1 INTEGER NOT NULL, ID2 INTEGER NOT NULL, "
          + "VAL1 VARCHAR CONSTRAINT PK PRIMARY KEY (ID1, ID2))", tableName));
      conn2.createStatement()
        .execute(String.format("CREATE INDEX IF NOT EXISTS %s ON %s (VAL1)", indexName, tableName));
      conn2.commit();
    }

    // Replay the replication log on cluster 2
    FileSystem fs = standByLogDir.getFileSystem(conf2);
    List<Path> logFiles = findLogFiles(standByLogDir, fs);
    LOG.info("Found {} log files to replay", logFiles.size());
    assertTrue("Should have at least one log file", logFiles.size() > 0);

    ReplicationLogProcessor processor = ReplicationLogProcessor.get(conf2, haGroupName);
    try {
      for (Path logFile : logFiles) {
        LOG.info("Replaying log file: {}", logFile);
        processor.processLogFile(fs, logFile);
      }
    } finally {
      processor.close();
    }

    try (Connection conn1 = CLUSTERS.getCluster1Connection(haGroup);
      Statement stmt = conn1.createStatement()) {
      // Query the data table
      try (ResultSet rs = stmt.executeQuery("SELECT /*+ NO_INDEX */ COUNT(*) FROM " + tableName)) {
        assertTrue(rs.next());
        assertEquals("Data table on cluster 1 should have all rows", rowCount, rs.getInt(1));
      }

      try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
        PhoenixResultSet prs = rs.unwrap(PhoenixResultSet.class);
        String explainPlan = QueryUtil.getExplainPlan(prs.getUnderlyingIterator());
        assertTrue(explainPlan.contains(indexName));
        assertTrue(rs.next());
        assertEquals("Index table on cluster 1 should have all rows", rowCount, rs.getInt(1));
      }
    }

    // Verify the index table on cluster 2 has data (generated by IRO during replay)
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup);
      Statement stmt = conn2.createStatement()) {
      // Query the data table
      try (ResultSet rs = stmt.executeQuery("SELECT /*+ NO_INDEX */ COUNT(*) FROM " + tableName)) {
        assertTrue(rs.next());
        assertEquals("Data table on cluster 2 should have all rows", rowCount, rs.getInt(1));
      }

      try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
        PhoenixResultSet prs = rs.unwrap(PhoenixResultSet.class);
        String explainPlan = QueryUtil.getExplainPlan(prs.getUnderlyingIterator());
        assertTrue(explainPlan.contains(indexName));
        assertTrue(rs.next());
        assertEquals("Index table on cluster 2 should have all rows", rowCount, rs.getInt(1));
      }
    }

    // Deep cell-level comparison of data and index tables across clusters
    assertTablesEqualAcrossClusters(tableName);
    assertTablesEqualAcrossClusters(indexName);
  }

  /**
   * Concurrent same-row writes on the active (modeled on
   * {@code ConditionalTTLExpressionIT#testConcurrentUpserts}): many threads hammer a small row set
   * with randomized null/value columns, so the active produces a large, interleaved stream of
   * overlapping batches -- the same data row updated at many timestamps, often within a single
   * coalesced standby mini-batch. Replaying that stream on the standby exercises the
   * per-{@code (row,
   * ts)} grouping under contention: each group must fold only its own pre-image and cells, with no
   * leak across rows or timestamps. The active's outcome is nondeterministic, so the invariant is
   * cross-cluster cell equality -- the standby must reproduce exactly whatever the active
   * committed, for both the data table and the global index.
   */
  @Test
  public void testConcurrentUpserts() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String indexName = "I_" + generateUniqueName();
    String createTableDdl =
      String.format("create table if not exists %s (id1 integer not null, id2 integer not null, "
        + "val1 varchar, val2 varchar constraint pk primary key (id1, id2))", tableName);
    String createIndexDdl = String
      .format("create index if not exists %s on %s (val1) include (val2)", indexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createIndexDdl);
      conn.commit();
    }

    runConcurrentUpsertWorkload(tableName);

    // The global index physical table must receive zero replication records.
    Map<String, Integer> expected = Maps.newHashMap();
    expected.put(SYSTEM_CATALOG_NAME, 0);
    expected.put(SYSTEM_CHILD_LINK_NAME, 0);
    expected.put(indexName, 0);
    verifyReplication(expected);

    // Replay the per-round log files concurrently to simulate multiple region servers draining
    // shard files in parallel within the same round.
    replayAndVerifyAcrossClusters(4, Arrays.asList(createTableDdl, createIndexDdl), tableName,
      indexName);
  }

  /**
   * Local-index counterpart to {@link #testConcurrentUpserts}: the same concurrent same-row
   * workload, but the table carries only a local index. This drives the {@code PreImageLocalTable}
   * replay path under contention -- overlapping batches for one row spread across several round log
   * files, then replayed in parallel. Each thread randomizes the indexed column {@code val1}, so a
   * large fraction of updates move the local-index row key and must emit an old-key
   * {@code DeleteFamily} tombstone built from that group's own pre-image; getting the
   * per-{@code (row, ts)} grouping wrong would either leak a stale index row or drop a tombstone.
   * The active's outcome is nondeterministic, so the invariant is cross-cluster cell equality: the
   * standby must reproduce exactly what the active committed. Local-index cells live in the data
   * table's own {@code L#0} family, so verifying the data table cross-cluster also verifies the
   * regenerated local index.
   */
  @Test
  public void testConcurrentUpsertsLocalIndex() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    final String localIndexName = "L_" + generateUniqueName();
    String createTableDdl =
      String.format("create table if not exists %s (id1 integer not null, id2 integer not null, "
        + "val1 varchar, val2 varchar constraint pk primary key (id1, id2))", tableName);
    String createLocalIndexDdl = String.format(
      "create local index if not exists %s on %s (val1) include (val2)", localIndexName, tableName);

    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.createStatement().execute(createLocalIndexDdl);
      conn.commit();
    }

    runConcurrentUpsertWorkload(tableName);

    // Replay the per-round log files concurrently to simulate multiple region servers draining
    // shard files in parallel within the same round. The data table scan covers the L#0 local-index
    // family, so this verifies the regenerated local index too. A local index shares the data
    // region, so there is no separate index physical table to assert zero replication records on --
    // cross-cluster equality is the whole check.
    replayAndVerifyAcrossClusters(4, Arrays.asList(createTableDdl, createLocalIndexDdl), tableName);
  }

  /**
   * Drives the concurrent same-row upsert workload shared by {@link #testConcurrentUpserts} and
   * {@link #testConcurrentUpsertsLocalIndex} against a table with columns {@code (id1, id2, val1,
   * val2)}. Eight threads hammer a 20-row set with randomized null/value columns (the indexed
   * column {@code val1} included, so index-key-moving updates and old-key tombstones both occur).
   * The workload runs by wall clock rather than a fixed iteration count: a short burst would land
   * in one 5s replication round, leaving a single populated log file and no concurrent same-row
   * replay; committing continuously for several rounds spreads the same rows across several files,
   * which is what makes the caller's parallel replay do real overlapping work. Fails the calling
   * test if any thread errors or the workload does not finish within the timeout.
   */
  private void runConcurrentUpsertWorkload(String tableName) throws InterruptedException {
    final int nThreads = 8;
    final int batchSize = 50;
    final int nRows = 20;
    final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(25);
    final CountDownLatch doneSignal = new CountDownLatch(nThreads);
    final AtomicReference<Throwable> firstError = new AtomicReference<>();
    for (int t = 0; t < nThreads; t++) {
      final int seed = t;
      Thread thread = new Thread(() -> {
        Random rand = new Random(seed);
        try (
          FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
            .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps);
          PreparedStatement ps =
            conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?, ?, ?)")) {
          int i = 0;
          while (System.currentTimeMillis() < deadline) {
            ps.setInt(1, i % nRows);
            ps.setInt(2, 0);
            ps.setString(3, rand.nextBoolean() ? null : "v1_" + rand.nextInt(nRows));
            ps.setString(4, rand.nextBoolean() ? null : "v2_" + rand.nextInt());
            ps.executeUpdate();
            if ((i % batchSize) == 0) {
              conn.commit();
            }
            i++;
          }
          conn.commit();
        } catch (Throwable e) {
          firstError.compareAndSet(null, e);
        } finally {
          doneSignal.countDown();
        }
      });
      thread.start();
    }
    assertTrue("Ran out of time waiting for concurrent upserts",
      doneSignal.await(120, TimeUnit.SECONDS));
    if (firstError.get() != null) {
      throw new AssertionError("A concurrent upsert thread failed", firstError.get());
    }
  }

  /**
   * A replication log group is a writer and must not outlive the active role. This drives a real
   * LOCAL demotion (cluster 1 ACTIVE -> STANDBY, cluster 2 STANDBY -> ACTIVE) through the actual
   * HAGroupStoreClient/ZooKeeper path -- the delivery that the unit tests mock out -- and asserts
   * the writer created for the active role is torn down. A subsequent get() must fail fast against
   * the now-STANDBY role rather than re-create a writer.
   */
  @Test
  public void testWriterClosesOnDemotionToStandby() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);

    // Write on the active so the lazily-created writer is real and running.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();
      PreparedStatement stmt = conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?)");
      for (int i = 0; i < 10; i++) {
        stmt.setInt(1, i);
        stmt.setString(2, "v" + i);
        stmt.executeUpdate();
      }
      conn.commit();
    }
    assertFalse("Writer should be open while the local cluster is active", logGroup.isClosed());

    // Demote cluster 1 to STANDBY (cluster 2 becomes ACTIVE). The RS's HAGroupStoreClient observes
    // the ZK role change and fires the LOCAL demotion listener registered by the log group.
    ServerName sn =
      CLUSTERS.getHBaseCluster1().getHBaseCluster().getRegionServer(0).getServerName();
    CLUSTERS.transitClusterRole(haGroup, ClusterRoleRecord.ClusterRole.STANDBY,
      ClusterRoleRecord.ClusterRole.ACTIVE);

    // close() is handed to a daemon thread by the listener, so poll for completion.
    long deadline = System.currentTimeMillis() + 30000;
    while (!logGroup.isClosed() && System.currentTimeMillis() < deadline) {
      Threads.sleep(200);
    }
    assertTrue("Writer must be closed after demotion to STANDBY", logGroup.isClosed());

    // The role gate must now refuse to re-create a writer on the demoted (STANDBY) cluster: get()
    // returns NOT_ACTIVE rather than caching a writer for a non-active role.
    assertEquals("get() should return NOT_ACTIVE on a STANDBY cluster",
      ReplicationLogGroup.Status.NOT_ACTIVE,
      ReplicationLogGroup.get(conf1, sn, haGroupName).getStatus());
  }

  /**
   * The graceful-failover deadlock fix: while the local cluster sits in the in-sync failover gate
   * (ACTIVE_IN_SYNC_TO_STANDBY), time-based log rotation must be suspended so no new .plog files
   * are dropped into the peer's shard directory — otherwise the standby's failover-completion check
   * (getNewFiles(...).isEmpty()) never holds and both clusters spin forever. This drives the real
   * ZK role change through the RS's HAGroupStoreClient (the delivery the unit tests mock) and
   * asserts: (1) entering the failover gate suspends rotation — the peer .plog count is unchanged
   * across several rounds while the writer stays open; (2) cancelling back to ACTIVE_IN_SYNC keeps
   * the healthy group, which takes writes and rotates again — new files appear.
   */
  @Test
  public void testFailoverSuspendsAndResumesRotation() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);

    // Write on the active so a real SYNC-mode writer is open and dropping files into the peer dir.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();
      PreparedStatement stmt = conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?)");
      for (int i = 0; i < 10; i++) {
        stmt.setInt(1, i);
        stmt.setString(2, "v" + i);
        stmt.executeUpdate();
      }
      conn.commit();
    }
    assertFalse("Writer should be open while the local cluster is active", logGroup.isClosed());

    Path peerDir = logGroup.getOrCreatePeerShardManager().getRootDirectoryPath();
    FileSystem peerFs = peerDir.getFileSystem(conf2);
    long roundMs = TimeUnit.SECONDS.toMillis(5); // PHOENIX_REPLICATION_ROUND_DURATION_SECONDS_KEY

    // Enter the in-sync failover gate (cluster 1 ACTIVE_TO_STANDBY -> ACTIVE_IN_SYNC_TO_STANDBY).
    CLUSTERS.transitClusterRole(haGroup, ClusterRoleRecord.ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRoleRecord.ClusterRole.STANDBY_TO_ACTIVE);

    // The RS's HAGroupStoreClient observes the ZK role change and fires the LOCAL listener.
    long deadline = System.currentTimeMillis() + 30000;
    while (!logGroup.isFailoverPending() && System.currentTimeMillis() < deadline) {
      Threads.sleep(200);
    }
    assertTrue("Failover must set failover-pending", logGroup.isFailoverPending());
    assertFalse("Group must stay open during failover", logGroup.isClosed());

    // Snapshot after suspension is active, then wait several rounds; the count must not grow. The
    // base class disables the replay reader on both clusters (PHOENIX_REPLICATION_REPLAY_ENABLED =
    // false); replay only runs via the explicit replayAndVerifyAcrossClusters helper, which this
    // test never calls. So nothing consumes or deletes files from the peer dir — the count only
    // ever grows via the active's rotation, making both assertions below deterministic.
    int filesAtFailover = findLogFiles(peerDir, peerFs).size();
    Threads.sleep(3 * roundMs);
    assertEquals("Rotation must be suspended during failover: no new peer .plog files",
      filesAtFailover, findLogFiles(peerDir, peerFs).size());
    assertFalse("Writer must stay open through the suspended window", logGroup.isClosed());

    // Cancel the failover back to ACTIVE_IN_SYNC. No write failed, so the group is healthy and is
    // kept: rotation resumes once the cached state leaves the gate.
    CLUSTERS.transitClusterRole(haGroup, ClusterRoleRecord.ClusterRole.ACTIVE,
      ClusterRoleRecord.ClusterRole.STANDBY);
    deadline = System.currentTimeMillis() + 30000;
    while (logGroup.isFailoverPending() && System.currentTimeMillis() < deadline) {
      Threads.sleep(200);
    }
    assertFalse("The cancel must clear failover-pending", logGroup.isFailoverPending());
    ServerName sn =
      CLUSTERS.getHBaseCluster1().getHBaseCluster().getRegionServer(0).getServerName();
    assertSame("A healthy group must be kept across the cancel", logGroup,
      ReplicationLogGroup.get(conf1, sn, haGroupName));
    assertFalse("The kept group must stay open", logGroup.isClosed());

    // Writes succeed after the cancel.
    try (FailoverPhoenixConnection conn = (FailoverPhoenixConnection) DriverManager
      .getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      PreparedStatement stmt = conn.prepareStatement("upsert into " + tableName + " VALUES(?, ?)");
      for (int i = 10; i < 20; i++) {
        stmt.setInt(1, i);
        stmt.setString(2, "v" + i);
        stmt.executeUpdate();
      }
      conn.commit();
    }

    // The group rotates normally again, so new files appear.
    deadline = System.currentTimeMillis() + 3 * roundMs + 10000;
    while (
      findLogFiles(peerDir, peerFs).size() <= filesAtFailover
        && System.currentTimeMillis() < deadline
    ) {
      Threads.sleep(200);
    }
    assertTrue("The group must rotate after the cancel",
      findLogFiles(peerDir, peerFs).size() > filesAtFailover);
  }

  /**
   * scenario: cancel a failover under sustained load after the standby recovered the lease on the
   * active's open log file, which fences its writer (the standby does this when it processes
   * R_last). A straggler, a write that passed the ACTIVE_TO_STANDBY block before the failover and
   * ships after the fence, fails back to the client without aborting the RS; later writes are
   * refused before they commit. After the cancel the next write replaces the fatal group with a
   * fresh one, and every acknowledged write reaches the standby. Writes that failed may exist only
   * on the active, so the clusters are compared on acknowledged rows only.
   */
  @Test
  public void testFailoverCancelUnderLoadAfterWriterFenced() throws Exception {
    final String tableName = "T_" + generateUniqueName();
    String createTableDdl = String.format(
      "create table if not exists %s (id integer not null primary key, val varchar)", tableName);
    try (Connection conn = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
      conn.createStatement().execute(createTableDdl);
      conn.commit();
    }
    // Keep the table on the region server whose group the test inspects; only that server writes
    // through the fenced group, so it is the one that must not abort.
    HRegionServer rs0 = CLUSTERS.getHBaseCluster1().getHBaseCluster().getRegionServer(0);
    ServerName sn = rs0.getServerName();
    try (Admin admin = CLUSTERS.getHBaseCluster1().getConnection().getAdmin()) {
      TableName table = TableName.valueOf(tableName);
      admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(table))
        .setCoprocessor(HoldAfterWalCommitObserver.class.getName()).build());
    }
    moveRegionToServer(TableName.valueOf(tableName), sn);
    // The base class built this group with no Abortable, so it could never abort rs0. Close it so
    // the region server's own write path recreates it with rs0 as its Abortable.
    logGroup.close();

    Set<Integer> acked = ConcurrentHashMap.newKeySet();
    AtomicInteger nextId = new AtomicInteger();
    AtomicBoolean stop = new AtomicBoolean();
    Thread writer = new Thread(() -> {
      Connection conn = null;
      while (!stop.get()) {
        int id = nextId.getAndIncrement();
        try {
          if (conn == null) {
            conn = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProps);
          }
          conn.createStatement()
            .execute("upsert into " + tableName + " VALUES(" + id + ", 'v" + id + "')");
          conn.commit();
          acked.add(id);
        } catch (Exception e) {
          LOG.info("Background write {} failed", id, e);
          closeQuietly(conn);
          conn = null;
        }
        Threads.sleep(20);
      }
      closeQuietly(conn);
    }, "s34-writer");
    writer.setDaemon(true);
    writer.start();
    try {
      waitForAcked(acked, 10);
      logGroup = ReplicationLogGroup.get(conf1, sn, haGroupName);
      assertNotNull("The group must be the region server's, so an abort would abort rs0",
        logGroup.abortable);

      // The straggler: commits locally before the failover, then is held before its ship.
      HoldAfterWalCommitObserver.held = new CountDownLatch(1);
      HoldAfterWalCommitObserver.release = new CountDownLatch(1);
      HoldAfterWalCommitObserver.holdRow = PInteger.INSTANCE.toBytes(-1);
      // A principal of its own in the URL gives it its own CQSI, so the RPC timeout outlasts the
      // hold (clientProps' 2 s would make the client retry into the ACTIVE_TO_STANDBY block).
      Properties stragglerProps = new Properties();
      stragglerProps.putAll(clientProps);
      stragglerProps.setProperty(HConstants.HBASE_RPC_TIMEOUT_KEY, "120000");
      stragglerProps.setProperty(RpcClient.SOCKET_TIMEOUT_READ, "120000");
      stragglerProps.setProperty(RpcClient.SOCKET_TIMEOUT_WRITE, "120000");
      AtomicReference<Throwable> stragglerError = new AtomicReference<>();
      Thread straggler = new Thread(() -> {
        try (Connection conn =
          DriverManager.getConnection(CLUSTERS.getJdbcHAUrl("s34-straggler"), stragglerProps)) {
          conn.createStatement().execute("upsert into " + tableName + " VALUES(-1, 'fenced')");
          conn.commit();
        } catch (Throwable t) {
          stragglerError.set(t);
        }
      }, "s34-straggler");
      straggler.start();
      assertTrue("The straggler should be held after its WAL commit",
        HoldAfterWalCommitObserver.held.await(60, TimeUnit.SECONDS));

      // Enter the in-sync failover gate; rotation is suspended from here on.
      CLUSTERS.transitClusterRole(haGroup, ClusterRoleRecord.ClusterRole.ACTIVE_TO_STANDBY,
        ClusterRoleRecord.ClusterRole.STANDBY_TO_ACTIVE);
      long deadline = System.currentTimeMillis() + 30000;
      while (!logGroup.isFailoverPending() && System.currentTimeMillis() < deadline) {
        Threads.sleep(200);
      }
      assertTrue("Failover must set failover-pending", logGroup.isFailoverPending());

      // Fence the active's writers the way the standby does when it processes R_last. The role
      // blocks the background writes before they commit; the straggler ships into the fence.
      long divergenceBefore = divergenceCount(tableName);
      long failoverFailuresBefore =
        GLOBAL_HA_REPLICATION_FAILOVER_IN_PROGRESS_COUNT.getMetric().getValue();
      Path peerDir = logGroup.getOrCreatePeerShardManager().getRootDirectoryPath();
      DistributedFileSystem peerFs = (DistributedFileSystem) peerDir.getFileSystem(conf2);
      for (Path file : findLogFiles(peerDir, peerFs)) {
        long fenceDeadline = System.currentTimeMillis() + 30000;
        while (!peerFs.recoverLease(file) && System.currentTimeMillis() < fenceDeadline) {
          Threads.sleep(200);
        }
      }

      // The straggler fails back to the client and is recorded; the RS stays up.
      HoldAfterWalCommitObserver.holdRow = null;
      HoldAfterWalCommitObserver.release.countDown();
      straggler.join(60000);
      assertTrue("Expected the failover failure, got " + stragglerError.get(),
        hasCause(stragglerError.get(), ReplicationFailoverInProgressException.class));
      assertTrue("The write that hit the fenced writer must be recorded as a divergence",
        divergenceCount(tableName) > divergenceBefore);
      assertTrue("The HA connection must count the write that diverged",
        GLOBAL_HA_REPLICATION_FAILOVER_IN_PROGRESS_COUNT.getMetric().getValue()
            > failoverFailuresBefore);
      assertFalse("The region server hosting the table must not abort", rs0.isAborted());

      // The role, and the group the failover left fatal, refuse a later write before it commits.
      try (Connection conn = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProps)) {
        conn.createStatement().execute("upsert into " + tableName + " VALUES(-2, 'refused')");
        conn.commit();
        fail("A write on a group a failover left fatal must fail");
      } catch (SQLException e) {
        assertTrue("Expected a blocked write, got " + e,
          hasCause(e, MutationBlockedIOException.class));
      }
      try (Connection conn1 = CLUSTERS.getCluster1Connection(haGroup); ResultSet rs =
        conn1.createStatement().executeQuery("SELECT id FROM " + tableName + " WHERE id = -2")) {
        assertFalse("A refused write must not be committed locally", rs.next());
      }

      // Cancel the failover: the next write after it replaces the fatal group with a fresh one.
      CLUSTERS.transitClusterRole(haGroup, ClusterRoleRecord.ClusterRole.ACTIVE,
        ClusterRoleRecord.ClusterRole.STANDBY);
      long cancelledAt = System.currentTimeMillis();
      int ackedAtCancel = acked.size();
      // Wait for an acknowledged write first, so the region server (not this test) creates the
      // fresh group.
      waitForAcked(acked, ackedAtCancel + 1);
      LOG.info("Writes resumed {} ms after the failover cancel",
        System.currentTimeMillis() - cancelledAt);
      ReplicationLogGroup fresh = ReplicationLogGroup.get(conf1, sn, haGroupName);
      assertTrue("The fatal group must be closed after the cancel", logGroup.isClosed());
      assertNotSame("The next write must get a fresh group", logGroup, fresh);
      assertNotNull("The fresh group must be the region server's", fresh.abortable);
      logGroup = fresh; // replay and afterTest() close the live group

      waitForAcked(acked, ackedAtCancel + 20);
      assertFalse("The region server hosting the table must not abort", rs0.isAborted());
    } finally {
      HoldAfterWalCommitObserver.holdRow = null;
      HoldAfterWalCommitObserver.release.countDown();
      stop.set(true);
      writer.join(30000);
    }

    // Replay everything the active wrote to the standby, then check every acknowledged row.
    replayAndVerifyAcrossClusters(Collections.singletonList(createTableDdl));
    Set<Integer> onStandby = new HashSet<>();
    try (Connection conn2 = CLUSTERS.getCluster2Connection(haGroup);
      ResultSet rs = conn2.createStatement().executeQuery("SELECT id FROM " + tableName)) {
      while (rs.next()) {
        onStandby.add(rs.getInt(1));
      }
    }
    Set<Integer> missing = new HashSet<>(acked);
    missing.removeAll(onStandby);
    assertTrue("Acknowledged rows missing on the standby: " + missing, missing.isEmpty());
  }

  private static void waitForAcked(Set<Integer> acked, int count) {
    long deadline = System.currentTimeMillis() + 60000;
    while (acked.size() < count && System.currentTimeMillis() < deadline) {
      Threads.sleep(100);
    }
    assertTrue("Expected at least " + count + " acknowledged writes, got " + acked.size(),
      acked.size() >= count);
  }

  private static long divergenceCount(String table) {
    MetricsIndexerSource source = MetricsIndexerSourceFactory.getInstance().getIndexerSource();
    return ((MetricsIndexerSourceImpl) source).getMetricsRegistry()
      .getCounter(MetricsIndexerSource.REPLICATION_DIVERGENCE + "." + table, 0).value();
  }

  private static boolean hasCause(Throwable t, Class<? extends Throwable> type) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (type.isInstance(c)) {
        return true;
      }
      // A multi-put reports each failed action's exception separately, outside the cause chain.
      if (c instanceof RetriesExhaustedWithDetailsException) {
        for (Throwable action : ((RetriesExhaustedWithDetailsException) c).getCauses()) {
          if (hasCause(action, type)) {
            return true;
          }
        }
      }
    }
    return false;
  }

  private static void closeQuietly(Connection conn) {
    if (conn != null) {
      try {
        conn.close();
      } catch (SQLException e) {
        LOG.info("Ignoring close failure", e);
      }
    }
  }
}
