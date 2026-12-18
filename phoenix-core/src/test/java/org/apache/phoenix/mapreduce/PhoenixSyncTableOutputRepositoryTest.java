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
package org.apache.phoenix.mapreduce;

import static org.junit.Assert.*;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.PhoenixSyncTableCheckpointOutputRow.Status;
import org.apache.phoenix.mapreduce.PhoenixSyncTableCheckpointOutputRow.Type;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTable.QualifierEncodingScheme;
import org.apache.phoenix.util.ReadOnlyProps;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

/**
 * Unit tests for PhoenixSyncTableOutputRepository and PhoenixSyncTableCheckpointOutputRow. Tests
 * checkpoint table operations and data model functionality.
 */
public class PhoenixSyncTableOutputRepositoryTest extends BaseTest {

  private Connection connection;
  private PhoenixSyncTableOutputRepository repository;
  private String targetCluster;

  @BeforeClass
  public static synchronized void doSetup() throws Exception {
    Map<String, String> props = Maps.newHashMapWithExpectedSize(1);
    setUpTestDriver(new ReadOnlyProps(props.entrySet().iterator()));
  }

  @AfterClass
  public static synchronized void freeResources() throws Exception {
    BaseTest.freeResourcesIfBeyondThreshold();
  }

  @Before
  public void setup() throws Exception {
    Properties props = new Properties();
    connection = DriverManager.getConnection(getUrl(), props);
    repository = new PhoenixSyncTableOutputRepository(connection);
    repository.createSyncCheckpointTableIfNotExists();
    targetCluster = "target-zk1,target-zk2:2181:/hbase";
  }

  @After
  public void tearDown() throws Exception {
    if (connection != null) {
      try {
        connection.createStatement().execute("DROP TABLE IF EXISTS "
          + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME);
        connection.commit();
        connection.close();
      } catch (SQLException e) {
        // Ignore cleanup errors
      }
    }
  }

  @Test
  public void testCreateSyncCheckpointTableIfNotExists() throws Exception {
    // Table was already created in @Before, verify it exists
    String query =
      "SELECT COUNT(*) FROM " + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME;
    try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(query)) {
      assertTrue("Table should exist and be queryable", rs.next());
    }
  }

  @Test
  public void testCheckpointTableUsesColumnEncoding() throws Exception {
    PhoenixConnection pconn = connection.unwrap(PhoenixConnection.class);
    PTable table =
      pconn.getTable(PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME);
    assertEquals(QualifierEncodingScheme.TWO_BYTE_QUALIFIERS, table.getEncodingScheme());
  }

  @Test
  public void testCheckpointTableUsesSnappyCompression() throws Exception {
    PhoenixConnection pconn = connection.unwrap(PhoenixConnection.class);
    PTable table =
      pconn.getTable(PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME);
    TableDescriptor td =
      pconn.getQueryServices().getTableDescriptor(table.getPhysicalName().getBytes());
    for (ColumnFamilyDescriptor cfd : td.getColumnFamilies()) {
      assertEquals(Compression.Algorithm.SNAPPY, cfd.getCompressionType());
    }
  }

  @Test
  public void testCreateSyncCheckpointTableIdempotent() throws Exception {
    // Create again - should not throw exception
    repository.createSyncCheckpointTableIfNotExists();

    // Verify table still exists
    String query =
      "SELECT COUNT(*) FROM " + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME;
    try (Statement stmt = connection.createStatement(); ResultSet rs = stmt.executeQuery(query)) {
      assertTrue("Table should still exist after second create", rs.next());
    }
  }

  @Test
  public void testCheckpointMapperRegionVerified() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .setCounters("SOURCE_ROWS_PROCESSED=10,TARGET_ROWS_PROCESSED=10").build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals(1, results.size());
    assertArrayEquals(startKey, results.get(0).getStartRowKey());
    assertArrayEquals(endKey, results.get(0).getEndRowKey());
  }

  @Test
  public void testCheckpointChunkVerified() throws Exception {
    String tableName = generateUniqueName();
    byte[] chunkStart = Bytes.toBytes("row10");
    byte[] chunkEnd = Bytes.toBytes("row20");
    byte[] mapperStart = Bytes.toBytes("row1");
    byte[] mapperEnd = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunkStart).setEndRowKey(chunkEnd)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    assertFalse("Should find chunk within mapper region", results.isEmpty());
  }

  @Test
  public void testCheckpointWithEmptyStartKey() throws Exception {
    String tableName = generateUniqueName();
    byte[] emptyStartKey = new byte[0];
    byte[] endKey1 = Bytes.toBytes("row50");
    byte[] startKey2 = Bytes.toBytes("row50");
    byte[] endKey2 = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert second region first, then first region (empty start key)
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey2).setEndRowKey(endKey2)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(emptyStartKey).setEndRowKey(endKey1)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals(2, results.size());
    // Phoenix returns null for empty byte arrays in primary key columns
    // Verify ORDER BY: empty/null key should come first
    byte[] retrievedStartKey = results.get(0).getStartRowKey();
    assertTrue("First result should have empty/null start key for first region",
      retrievedStartKey == null || retrievedStartKey.length == 0);
    assertArrayEquals("Second result should be row50", startKey2, results.get(1).getStartRowKey());
  }

  @Test
  public void testCheckpointWithNullEndKey() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setStatus(Status.VERIFIED)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals(1, results.size());
  }

  @Test
  public void testCheckpointWithCounters() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    String counters = "SOURCE_ROWS_PROCESSED=100,TARGET_ROWS_PROCESSED=95";

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.MISMATCHED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .setCounters(counters).build());

    // Verify by querying directly
    String query = "SELECT COUNTERS FROM "
      + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME + " WHERE TABLE_NAME = ?";
    try (java.sql.PreparedStatement ps = connection.prepareStatement(query)) {
      ps.setString(1, tableName);
      try (ResultSet rs = ps.executeQuery()) {
        assertTrue(rs.next());
        assertEquals(counters, rs.getString("COUNTERS"));
      }
    }
  }

  @Test
  public void testCheckpointValidationNullTableName() throws Exception {
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(null).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
        .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(startKey)
        .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
        .build());
      fail("Should throw IllegalArgumentException for null tableName");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("TableName cannot be null"));
    }
  }

  @Test
  public void testCheckpointValidationNullTargetCluster() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(tableName).setTargetCluster(null).setType(Type.REGION).setFromTime(0L)
        .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(startKey)
        .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
        .build());
      fail("Should throw IllegalArgumentException for null targetCluster");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("TargetCluster cannot be null"));
    }
  }

  @Test
  public void testCheckpointValidationNullType() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(tableName).setTargetCluster(targetCluster).setType(null).setFromTime(0L)
        .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(startKey)
        .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
        .build());
      fail("Should throw NullPointerException for null type");
    } catch (NullPointerException e) {
      assertTrue(e.getMessage().contains("Type cannot be null"));
    }
  }

  @Test
  public void testCheckpointValidationNullTimeRange() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION)
        .setFromTime(null).setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey)
        .setEndRowKey(startKey).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
        .setExecutionEndTime(timestamp).build());
      fail("Should throw NullPointerException for null fromTime");
    } catch (NullPointerException e) {
      assertTrue(e.getMessage().contains("FromTime cannot be null"));
    }
  }

  @Test
  public void testCheckpointUpsertBehavior() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp1 = new Timestamp(System.currentTimeMillis());
    Timestamp timestamp2 = new Timestamp(System.currentTimeMillis() + 1000);

    // Insert first time
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp1).setExecutionEndTime(timestamp1)
      .setCounters("counter=1").build());

    // Upsert with same PK but different values
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.MISMATCHED).setExecutionStartTime(timestamp2)
      .setExecutionEndTime(timestamp2).setCounters("counter=2").build());

    // Verify only one row exists with updated values
    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals("Should have only one row after upsert", 1, results.size());
  }

  @Test
  public void testGetProcessedMapperRegionsEmpty() throws Exception {
    String tableName = generateUniqueName();

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals(0, results.size());
  }

  @Test
  public void testGetProcessedMapperRegionsBoth() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey1 = Bytes.toBytes("row1");
    byte[] endKey1 = Bytes.toBytes("row50");
    byte[] startKey2 = Bytes.toBytes("row50");
    byte[] endKey2 = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert in reverse order to verify ORDER BY clause
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey2).setEndRowKey(endKey2)
      .setStatus(Status.MISMATCHED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey1).setEndRowKey(endKey1)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals(2, results.size());
    // Verify ORDER BY START_ROW_KEY: row1 should come before row50
    assertArrayEquals("First result should be row1", startKey1, results.get(0).getStartRowKey());
    assertArrayEquals("Second result should be row50", startKey2, results.get(1).getStartRowKey());
  }

  @Test
  public void testGetProcessedMapperRegionsFiltersChunks() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert mapper region
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L).setToTime(1000L)
        .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(Status.VERIFIED)
        .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    // Insert chunk
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L).setToTime(1000L)
        .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(Status.VERIFIED)
        .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals("Should only return REGION entries", 1, results.size());
  }

  @Test
  public void testGetProcessedMapperRegionsFiltersTimeRange() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert with time range 0-1000
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L).setToTime(1000L)
        .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(Status.VERIFIED)
        .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    // Query with different time range
    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 2000L, 3000L, null, true);

    assertEquals("Should not find entry with different time range", 0, results.size());
  }

  @Test
  public void testGetProcessedChunksEmpty() throws Exception {
    String tableName = generateUniqueName();
    byte[] mapperStart = Bytes.toBytes("row1");
    byte[] mapperEnd = Bytes.toBytes("row100");

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    assertEquals(0, results.size());
  }

  @Test
  public void testGetProcessedChunksBothStatuses() throws Exception {
    String tableName = generateUniqueName();
    byte[] chunk1Start = Bytes.toBytes("row10");
    byte[] chunk1End = Bytes.toBytes("row20");
    byte[] chunk2Start = Bytes.toBytes("row30");
    byte[] chunk2End = Bytes.toBytes("row40");
    byte[] mapperStart = Bytes.toBytes("row1");
    byte[] mapperEnd = Bytes.toBytes("row99");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert in reverse order to verify ORDER BY clause
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk2Start).setEndRowKey(chunk2End)
      .setStatus(Status.MISMATCHED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk1Start).setEndRowKey(chunk1End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    assertEquals(2, results.size());
    // Verify ORDER BY START_ROW_KEY: row10 should come before row30
    assertArrayEquals("First result should be row10", chunk1Start, results.get(0).getStartRowKey());
    assertArrayEquals("Second result should be row30", chunk2Start,
      results.get(1).getStartRowKey());
  }

  @Test
  public void testGetProcessedChunksFiltersMapperRegions() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row10");
    byte[] endKey = Bytes.toBytes("row20");
    byte[] mapperStart = Bytes.toBytes("row1");
    byte[] mapperEnd = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert mapper region
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L).setToTime(1000L)
        .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(Status.VERIFIED)
        .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    // Insert chunk
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L).setToTime(1000L)
        .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(Status.VERIFIED)
        .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    assertEquals("Should only return CHUNK entries", 1, results.size());
  }

  @Test
  public void testGetProcessedChunksWithNoBoundaries() throws Exception {
    String tableName = generateUniqueName();
    byte[] chunkStart = Bytes.toBytes("row50");
    byte[] chunkEnd = Bytes.toBytes("row60");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunkStart).setEndRowKey(chunkEnd)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    // Query with no boundaries (entire table)
    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedChunks(tableName, targetCluster, 0L, 1000L, null, null, null, true);

    assertEquals(1, results.size());
  }

  @Test
  public void testGetProcessedChunksWithOnlyEndBoundary() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert chunks at different positions
    byte[] chunk1Start = Bytes.toBytes("row10");
    byte[] chunk1End = Bytes.toBytes("row20");
    byte[] chunk2Start = Bytes.toBytes("row30");
    byte[] chunk2End = Bytes.toBytes("row40");
    byte[] chunk3Start = Bytes.toBytes("row60");
    byte[] chunk3End = Bytes.toBytes("row70");

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk1Start).setEndRowKey(chunk1End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk2Start).setEndRowKey(chunk2End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk3Start).setEndRowKey(chunk3End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    // Query with only end boundary (first region of table: empty start, non-empty end)
    // This tests the code path where hasEndBoundary=true, hasStartBoundary=false
    // SQL should add: START_ROW_KEY <= ? (but not END_ROW_KEY >= ?)
    byte[] mapperStart = new byte[0]; // Empty start key (first region)
    byte[] mapperEnd = Bytes.toBytes("row50");

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    // Should return chunk1 and chunk2 (both have startKey <= row50)
    // Should NOT return chunk3 (startKey row60 > row50)
    assertEquals("Should return chunks with startKey <= mapperEnd", 2, results.size());
    assertArrayEquals("First chunk should be row10", chunk1Start, results.get(0).getStartRowKey());
    assertArrayEquals("Second chunk should be row30", chunk2Start, results.get(1).getStartRowKey());
  }

  @Test
  public void testGetProcessedChunksWithOnlyStartBoundary() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Insert chunks at different positions
    byte[] chunk1Start = Bytes.toBytes("row10");
    byte[] chunk1End = Bytes.toBytes("row20");
    byte[] chunk2Start = Bytes.toBytes("row40");
    byte[] chunk2End = Bytes.toBytes("row50");
    byte[] chunk3Start = Bytes.toBytes("row60");
    byte[] chunk3End = Bytes.toBytes("row70");

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk1Start).setEndRowKey(chunk1End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk2Start).setEndRowKey(chunk2End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk3Start).setEndRowKey(chunk3End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    // Query with only start boundary (last region of table: non-empty start, empty end)
    // This tests the code path where hasEndBoundary=false, hasStartBoundary=true
    // SQL should add: END_ROW_KEY >= ? (but not START_ROW_KEY <= ?)
    byte[] mapperStart = Bytes.toBytes("row30");
    byte[] mapperEnd = new byte[0]; // Empty end key (last region)

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    // Should return chunk2 and chunk3 (both have endKey >= row30)
    // Should NOT return chunk1 (endKey row20 < row30)
    assertEquals("Should return chunks with endKey >= mapperStart", 2, results.size());
    assertArrayEquals("First chunk should be row40", chunk2Start, results.get(0).getStartRowKey());
    assertArrayEquals("Second chunk should be row60", chunk3Start, results.get(1).getStartRowKey());
  }

  @Test
  public void testBuilderAllFields() {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("start");
    byte[] endKey = Bytes.toBytes("end");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).setStatus(Status.VERIFIED)
      .setCounters("SOURCE_ROWS_PROCESSED=100").build();

    assertEquals(tableName, row.getTableName());
    assertEquals(targetCluster, row.getTargetCluster());
    assertEquals(Type.CHUNK, row.getType());
    assertEquals(Long.valueOf(0L), row.getFromTime());
    assertEquals(Long.valueOf(1000L), row.getToTime());
    assertArrayEquals(startKey, row.getStartRowKey());
    assertArrayEquals(endKey, row.getEndRowKey());
    assertEquals(Status.VERIFIED, row.getStatus());
  }

  @Test
  public void testBuilderMinimalFields() {
    byte[] startKey = Bytes.toBytes("start");

    PhoenixSyncTableCheckpointOutputRow row =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setStartRowKey(startKey).build();

    assertNotNull(row);
    assertArrayEquals(startKey, row.getStartRowKey());
  }

  @Test
  public void testGetStartRowKeyDefensiveCopy() {
    byte[] startKey = Bytes.toBytes("start");

    PhoenixSyncTableCheckpointOutputRow row =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setStartRowKey(startKey).build();

    byte[] retrieved = row.getStartRowKey();
    assertNotSame("Should return a copy, not the original", startKey, retrieved);

    // Modify retrieved array
    retrieved[0] = (byte) 0xFF;

    // Get again and verify it's unchanged
    byte[] retrievedAgain = row.getStartRowKey();
    assertNotEquals("Internal array should not be modified", (byte) 0xFF, retrievedAgain[0]);
  }

  @Test
  public void testEqualsDifferentObjectSameValues() {
    byte[] startKey = Bytes.toBytes("start");
    byte[] endKey = Bytes.toBytes("end");

    PhoenixSyncTableCheckpointOutputRow row1 = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName("table1").setTargetCluster(targetCluster).setType(Type.CHUNK)
      .setStartRowKey(startKey).setEndRowKey(endKey).build();

    PhoenixSyncTableCheckpointOutputRow row2 = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName("table1").setTargetCluster(targetCluster).setType(Type.CHUNK)
      .setStartRowKey(startKey).setEndRowKey(endKey).build();

    assertEquals(row1, row2);
    assertEquals(row1.hashCode(), row2.hashCode());
  }

  @Test
  public void testEqualsDifferentValues() {
    PhoenixSyncTableCheckpointOutputRow row1 = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName("table1").setStartRowKey(Bytes.toBytes("start1")).build();

    PhoenixSyncTableCheckpointOutputRow row2 = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName("table2").setStartRowKey(Bytes.toBytes("start2")).build();

    assertNotEquals(row1, row2);
  }

  @Test
  public void testEqualsWithByteArrays() {
    byte[] startKey1 = Bytes.toBytes("start");
    byte[] startKey2 = Bytes.toBytes("start"); // Same content, different object

    PhoenixSyncTableCheckpointOutputRow row1 =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setStartRowKey(startKey1).build();

    PhoenixSyncTableCheckpointOutputRow row2 =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setStartRowKey(startKey2).build();

    assertEquals("Byte arrays with same content should be equal", row1, row2);
  }

  @Test
  public void testParseCounterValueSingle() {
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start")).setCounters("SOURCE_ROWS_PROCESSED=100").build();

    assertEquals(100L, row.getSourceRowsProcessed());
  }

  @Test
  public void testParseCounterValueMultiple() {
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start"))
      .setCounters("SOURCE_ROWS_PROCESSED=100,TARGET_ROWS_PROCESSED=95,CHUNKS_VERIFIED=10").build();

    assertEquals(100L, row.getSourceRowsProcessed());
    assertEquals(95L, row.getTargetRowsProcessed());
  }

  @Test
  public void testParseCounterValueNull() {
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start")).setCounters(null).build();

    assertEquals(0L, row.getSourceRowsProcessed());
    assertEquals(0L, row.getTargetRowsProcessed());
  }

  @Test
  public void testGetProcessedMapperRegionsRepairModeFiltersByStatus() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // One region per Status, distinguished by start key so result ordering is deterministic.
    Status[] statuses = new Status[] { Status.VERIFIED, Status.MISMATCHED, Status.REPAIRED,
      Status.UNREPAIRABLE, Status.REPAIR_FAILED };
    for (int i = 0; i < statuses.length; i++) {
      byte[] startKey = Bytes.toBytes(String.format("region%02d_start", i));
      byte[] endKey = Bytes.toBytes(String.format("region%02d_end", i));
      repository.checkpointSyncTableResult(
        new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
          .setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L).setToTime(1000L)
          .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(statuses[i])
          .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    }

    // Repair mode should skip only fully-done regions (VERIFIED + REPAIRED) so the mapper
    // re-processes MISMATCHED/UNREPAIRABLE/REPAIR_FAILED on the next run.
    List<PhoenixSyncTableCheckpointOutputRow> repairResults =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, false);
    assertEquals("Repair mode should return only VERIFIED + REPAIRED regions", 2,
      repairResults.size());
    assertArrayEquals("First should be region00 (VERIFIED)", Bytes.toBytes("region00_start"),
      repairResults.get(0).getStartRowKey());
    assertArrayEquals("Second should be region02 (REPAIRED)", Bytes.toBytes("region02_start"),
      repairResults.get(1).getStartRowKey());
  }

  @Test
  public void testGetProcessedMapperRegionsDryRunReturnsAllStatuses() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    Status[] statuses = new Status[] { Status.VERIFIED, Status.MISMATCHED, Status.REPAIRED,
      Status.UNREPAIRABLE, Status.REPAIR_FAILED };
    for (int i = 0; i < statuses.length; i++) {
      byte[] startKey = Bytes.toBytes(String.format("region%02d_start", i));
      byte[] endKey = Bytes.toBytes(String.format("region%02d_end", i));
      repository.checkpointSyncTableResult(
        new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
          .setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L).setToTime(1000L)
          .setIsDryRun(true).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(statuses[i])
          .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    }

    // Dry-run mode does not filter by status; resume should skip every region the previous
    // dry-run pass touched, regardless of its outcome.
    List<PhoenixSyncTableCheckpointOutputRow> dryRunResults =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);
    assertEquals("Dry-run mode should return all statuses", statuses.length, dryRunResults.size());
  }

  @Test
  public void testGetProcessedChunksRepairModeFiltersByStatus() throws Exception {
    String tableName = generateUniqueName();
    // Mapper region bracket — chunkStart must be <= mapperEnd AND chunkEnd must be >=
    // mapperStart for a chunk to overlap. Use 'a' < chunk* < 'z' so the boundary check is
    // satisfied for every chunk and only the STATUS filter decides what comes back.
    byte[] mapperStart = Bytes.toBytes("aaaa");
    byte[] mapperEnd = Bytes.toBytes("zzzz");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    Status[] statuses = new Status[] { Status.VERIFIED, Status.MISMATCHED, Status.REPAIRED,
      Status.UNREPAIRABLE, Status.REPAIR_FAILED };
    for (int i = 0; i < statuses.length; i++) {
      byte[] startKey = Bytes.toBytes(String.format("chunk%02d_start", i));
      byte[] endKey = Bytes.toBytes(String.format("chunk%02d_end", i));
      repository.checkpointSyncTableResult(
        new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
          .setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L).setToTime(1000L)
          .setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(statuses[i])
          .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    }

    List<PhoenixSyncTableCheckpointOutputRow> repairResults = repository
      .getProcessedChunks(tableName, targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, false);
    assertEquals("Repair mode should return only VERIFIED + REPAIRED chunks", 2,
      repairResults.size());
    assertArrayEquals("First should be chunk00 (VERIFIED)", Bytes.toBytes("chunk00_start"),
      repairResults.get(0).getStartRowKey());
    assertArrayEquals("Second should be chunk02 (REPAIRED)", Bytes.toBytes("chunk02_start"),
      repairResults.get(1).getStartRowKey());
  }

  @Test
  public void testGetProcessedChunksDryRunReturnsAllStatuses() throws Exception {
    String tableName = generateUniqueName();
    byte[] mapperStart = Bytes.toBytes("aaaa");
    byte[] mapperEnd = Bytes.toBytes("zzzz");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    Status[] statuses = new Status[] { Status.VERIFIED, Status.MISMATCHED, Status.REPAIRED,
      Status.UNREPAIRABLE, Status.REPAIR_FAILED };
    for (int i = 0; i < statuses.length; i++) {
      byte[] startKey = Bytes.toBytes(String.format("chunk%02d_start", i));
      byte[] endKey = Bytes.toBytes(String.format("chunk%02d_end", i));
      repository.checkpointSyncTableResult(
        new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
          .setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L).setToTime(1000L)
          .setIsDryRun(true).setStartRowKey(startKey).setEndRowKey(endKey).setStatus(statuses[i])
          .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    }

    List<PhoenixSyncTableCheckpointOutputRow> dryRunResults = repository
      .getProcessedChunks(tableName, targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);
    assertEquals("Dry-run mode should return all statuses", statuses.length, dryRunResults.size());
  }

  @Test
  public void testCounterFormatterFormatChunkRoundTrip() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Args: sourceRows, targetRows, rowsMissing, rowsExtra, rowsDifferent, rowsCannotRepair,
    // cellsMissing, cellsExtra, cellsDifferent.
    String counters = PhoenixSyncTableCheckpointOutputRow.CounterFormatter.formatChunk(100L, 95L,
      3L, 2L, 6L, 1L, 7L, 5L, 4L);

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.REPAIRED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .setCounters(counters).build());

    String query = "SELECT COUNTERS FROM "
      + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME + " WHERE TABLE_NAME = ?";
    String stored;
    try (java.sql.PreparedStatement ps = connection.prepareStatement(query)) {
      ps.setString(1, tableName);
      try (ResultSet rs = ps.executeQuery()) {
        assertTrue(rs.next());
        stored = rs.getString("COUNTERS");
      }
    }

    // Stored COUNTERS string should pin every counter to the exact value from formatChunk.
    assertEquals(counters, stored);
    assertTrue("COUNTERS should contain SOURCE_ROWS_PROCESSED=100",
      stored.contains("SOURCE_ROWS_PROCESSED=100"));
    assertTrue("COUNTERS should contain TARGET_ROWS_PROCESSED=95",
      stored.contains("TARGET_ROWS_PROCESSED=95"));
    assertTrue("COUNTERS should contain ROWS_MISSING_ON_TARGET=3",
      stored.contains("ROWS_MISSING_ON_TARGET=3"));
    assertTrue("COUNTERS should contain ROWS_EXTRA_ON_TARGET=2",
      stored.contains("ROWS_EXTRA_ON_TARGET=2"));
    assertTrue("COUNTERS should contain ROWS_DIFFERENT_ON_TARGET=6",
      stored.contains("ROWS_DIFFERENT_ON_TARGET=6"));
    assertTrue("COUNTERS should contain ROWS_CANNOT_REPAIR=1",
      stored.contains("ROWS_CANNOT_REPAIR=1"));
    assertTrue("COUNTERS should contain CELLS_MISSING_ON_TARGET=7",
      stored.contains("CELLS_MISSING_ON_TARGET=7"));
    assertTrue("COUNTERS should contain CELLS_EXTRA_ON_TARGET=5",
      stored.contains("CELLS_EXTRA_ON_TARGET=5"));
    assertTrue("COUNTERS should contain CELLS_DIFFERENT_ON_TARGET=4",
      stored.contains("CELLS_DIFFERENT_ON_TARGET=4"));

    // Public parse helpers should round-trip the source/target row counts.
    PhoenixSyncTableCheckpointOutputRow parsed = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(startKey).setCounters(counters).build();
    assertEquals(100L, parsed.getSourceRowsProcessed());
    assertEquals(95L, parsed.getTargetRowsProcessed());
  }

  @Test
  public void testCounterFormatterFormatMapperRoundTrip() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("region_start");
    byte[] endKey = Bytes.toBytes("region_end");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Args: chunksVerified, chunksMismatched, sourceRows, targetRows, rowsMissing, rowsExtra,
    // rowsDifferent, rowsCannotRepair, cellsMissing, cellsExtra, cellsDifferent.
    String counters = PhoenixSyncTableCheckpointOutputRow.CounterFormatter.formatMapper(8L, 2L,
      500L, 480L, 12L, 9L, 4L, 3L, 25L, 18L, 7L);

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.REPAIRED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .setCounters(counters).build());

    String query = "SELECT COUNTERS FROM "
      + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME + " WHERE TABLE_NAME = ?";
    String stored;
    try (java.sql.PreparedStatement ps = connection.prepareStatement(query)) {
      ps.setString(1, tableName);
      try (ResultSet rs = ps.executeQuery()) {
        assertTrue(rs.next());
        stored = rs.getString("COUNTERS");
      }
    }

    // Stored COUNTERS string should pin every counter to the exact value from formatMapper.
    assertEquals(counters, stored);
    assertTrue("COUNTERS should contain CHUNKS_VERIFIED=8", stored.contains("CHUNKS_VERIFIED=8"));
    assertTrue("COUNTERS should contain CHUNKS_MISMATCHED=2",
      stored.contains("CHUNKS_MISMATCHED=2"));
    assertTrue("COUNTERS should contain SOURCE_ROWS_PROCESSED=500",
      stored.contains("SOURCE_ROWS_PROCESSED=500"));
    assertTrue("COUNTERS should contain TARGET_ROWS_PROCESSED=480",
      stored.contains("TARGET_ROWS_PROCESSED=480"));
    assertTrue("COUNTERS should contain ROWS_MISSING_ON_TARGET=12",
      stored.contains("ROWS_MISSING_ON_TARGET=12"));
    assertTrue("COUNTERS should contain ROWS_EXTRA_ON_TARGET=9",
      stored.contains("ROWS_EXTRA_ON_TARGET=9"));
    assertTrue("COUNTERS should contain ROWS_DIFFERENT_ON_TARGET=4",
      stored.contains("ROWS_DIFFERENT_ON_TARGET=4"));
    assertTrue("COUNTERS should contain ROWS_CANNOT_REPAIR=3",
      stored.contains("ROWS_CANNOT_REPAIR=3"));
    assertTrue("COUNTERS should contain CELLS_MISSING_ON_TARGET=25",
      stored.contains("CELLS_MISSING_ON_TARGET=25"));
    assertTrue("COUNTERS should contain CELLS_EXTRA_ON_TARGET=18",
      stored.contains("CELLS_EXTRA_ON_TARGET=18"));
    assertTrue("COUNTERS should contain CELLS_DIFFERENT_ON_TARGET=7",
      stored.contains("CELLS_DIFFERENT_ON_TARGET=7"));

    // Public parse helpers should round-trip the source/target row counts.
    PhoenixSyncTableCheckpointOutputRow parsed = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(startKey).setCounters(counters).build();
    assertEquals(500L, parsed.getSourceRowsProcessed());
    assertEquals(480L, parsed.getTargetRowsProcessed());
  }

  @Test
  public void testCheckpointMapperRegionWithTenantId() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    String tenantId1 = "TENANT_001";
    String tenantId2 = "TENANT_002";

    // Insert checkpoint for TENANT_001
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setTenantId(tenantId1).setIsDryRun(false).setStartRowKey(startKey)
      .setEndRowKey(endKey).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
      .setExecutionEndTime(timestamp).setCounters("counter=1").build());

    // Insert checkpoint for TENANT_002 with same table/target/time but different tenant
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setTenantId(tenantId2).setIsDryRun(false).setStartRowKey(startKey)
      .setEndRowKey(endKey).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
      .setExecutionEndTime(timestamp).setCounters("counter=2").build());

    // Insert checkpoint for null tenant (non-multi-tenant table)
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .setCounters("counter=3").build());

    // Query for TENANT_001 - should return only TENANT_001's checkpoint
    List<PhoenixSyncTableCheckpointOutputRow> results1 =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, tenantId1, true);
    assertEquals("TENANT_001 should have 1 checkpoint", 1, results1.size());

    // Query for TENANT_002 - should return only TENANT_002's checkpoint
    List<PhoenixSyncTableCheckpointOutputRow> results2 =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, tenantId2, true);
    assertEquals("TENANT_002 should have 1 checkpoint", 1, results2.size());

    // Query for null tenant - should return only null-tenant checkpoint (tenant isolation)
    List<PhoenixSyncTableCheckpointOutputRow> results3 =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);
    assertEquals("Null tenant query should return only null-tenant checkpoint", 1, results3.size());
  }

  @Test
  public void testChunkCheckpointChunkWithDifferentTenants() throws Exception {
    String tableName = generateUniqueName();
    byte[] chunkStart = Bytes.toBytes("row10");
    byte[] chunkEnd = Bytes.toBytes("row20");
    byte[] mapperStart = Bytes.toBytes("row1");
    byte[] mapperEnd = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    String tenantId1 = "TENANT_001";
    String tenantId2 = "TENANT_002";

    // Insert chunk checkpoint for TENANT_001
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setTenantId(tenantId1).setIsDryRun(false).setStartRowKey(chunkStart)
      .setEndRowKey(chunkEnd).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
      .setExecutionEndTime(timestamp).build());

    // Insert chunk checkpoint for TENANT_002
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setTenantId(tenantId2).setIsDryRun(false).setStartRowKey(chunkStart)
      .setEndRowKey(chunkEnd).setStatus(Status.MISMATCHED).setExecutionStartTime(timestamp)
      .setExecutionEndTime(timestamp).build());

    // Insert chunk checkpoint for null tenant (non-multi-tenant table)
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunkStart).setEndRowKey(chunkEnd)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    // Query for TENANT_001 chunks
    List<PhoenixSyncTableCheckpointOutputRow> results1 = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, tenantId1, mapperStart, mapperEnd, true);
    assertEquals("TENANT_001 should have 1 chunk", 1, results1.size());

    // Query for TENANT_002 chunks
    List<PhoenixSyncTableCheckpointOutputRow> results2 = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, tenantId2, mapperStart, mapperEnd, true);
    assertEquals("TENANT_002 should have 1 chunk", 1, results2.size());

    // Query for null tenant - should return only null-tenant chunk (tenant isolation)
    List<PhoenixSyncTableCheckpointOutputRow> results3 = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);
    assertEquals("Null tenant query should return only null-tenant chunk", 1, results3.size());
  }

  @Test
  public void testCheckpointValidationEmptyTableName() throws Exception {
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName("").setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
        .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(startKey)
        .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
        .build());
      fail("Should throw IllegalArgumentException for empty tableName");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("TableName cannot be null or empty"));
    }
  }

  @Test
  public void testCheckpointValidationEmptyTargetCluster() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(tableName).setTargetCluster("").setType(Type.REGION).setFromTime(0L)
        .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(startKey)
        .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
        .build());
      fail("Should throw IllegalArgumentException for empty targetCluster");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("TargetCluster cannot be null or empty"));
    }
  }

  @Test
  public void testCheckpointValidationNullToTime() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    try {
      repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
        .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION)
        .setFromTime(0L).setToTime(null).setIsDryRun(false).setStartRowKey(startKey)
        .setEndRowKey(startKey).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
        .setExecutionEndTime(timestamp).build());
      fail("Should throw NullPointerException for null toTime");
    } catch (NullPointerException e) {
      assertTrue(e.getMessage().contains("ToTime cannot be null"));
    }
  }

  @Test
  public void testCheckpointWithNullStatusPersistsAsNull() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey = Bytes.toBytes("row1");
    byte[] endKey = Bytes.toBytes("row100");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Status is permitted to be null — production has an explicit null guard at the upsert site.
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey).setEndRowKey(endKey)
      .setStatus(null).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());

    String query = "SELECT STATUS FROM "
      + PhoenixSyncTableOutputRepository.SYNC_TABLE_CHECKPOINT_TABLE_NAME + " WHERE TABLE_NAME = ?";
    try (java.sql.PreparedStatement ps = connection.prepareStatement(query)) {
      ps.setString(1, tableName);
      try (ResultSet rs = ps.executeQuery()) {
        assertTrue(rs.next());
        assertNull("STATUS should be null when builder sets it to null", rs.getString("STATUS"));
      }
    }
  }

  @Test
  public void testBuilderSetEndRowKeyNullCoercedToEmpty() {
    PhoenixSyncTableCheckpointOutputRow row =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setEndRowKey(null).build();

    byte[] retrieved = row.getEndRowKey();
    assertNotNull("setEndRowKey(null) should coerce to empty array, not stay null", retrieved);
    assertEquals("Coerced array should have length 0", 0, retrieved.length);
  }

  @Test
  public void testBuilderSetEndRowKeyEmptyArrayCoercedToEmpty() {
    PhoenixSyncTableCheckpointOutputRow row =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setEndRowKey(new byte[0]).build();

    byte[] retrieved = row.getEndRowKey();
    assertNotNull("setEndRowKey(empty array) should remain non-null", retrieved);
    assertEquals("Coerced array should have length 0", 0, retrieved.length);
  }

  @Test
  public void testGetEndRowKeyDefensiveCopy() {
    byte[] endKey = Bytes.toBytes("end");

    PhoenixSyncTableCheckpointOutputRow row =
      new PhoenixSyncTableCheckpointOutputRow.Builder().setEndRowKey(endKey).build();

    byte[] retrieved = row.getEndRowKey();
    assertNotSame("Should return a copy, not the original", endKey, retrieved);

    retrieved[0] = (byte) 0xFF;

    byte[] retrievedAgain = row.getEndRowKey();
    assertNotEquals("Internal array should not be modified", (byte) 0xFF, retrievedAgain[0]);
  }

  @Test
  public void testParseCounterValueCorruptedFormatThrows() {
    // "FOO,BAR=1" — first token "FOO" splits by '=' to length 1, which fails the length-2 check.
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start")).setCounters("FOO,BAR=1").build();

    try {
      row.getSourceRowsProcessed();
      fail("Should throw IllegalArgumentException for corrupted counter format");
    } catch (IllegalArgumentException e) {
      assertTrue("Error message should explain corruption: " + e.getMessage(),
        e.getMessage().contains("Corrupted counter format"));
    }
  }

  @Test
  public void testParseCounterValueCounterNameNotPresentReturnsZero() {
    // Well-formed counters string that doesn't contain SOURCE_ROWS_PROCESSED — should default to 0.
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start")).setCounters("CHUNKS_VERIFIED=5").build();

    assertEquals(0L, row.getSourceRowsProcessed());
    assertEquals(0L, row.getTargetRowsProcessed());
  }

  @Test
  public void testParseCounterValueEmptyStringReturnsZero() {
    // Distinct from null — exercises the counters.isEmpty() branch in parseCounterValue.
    PhoenixSyncTableCheckpointOutputRow row = new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setStartRowKey(Bytes.toBytes("start")).setCounters("").build();

    assertEquals(0L, row.getSourceRowsProcessed());
    assertEquals(0L, row.getTargetRowsProcessed());
  }

  @Test
  public void testGetProcessedChunksBothBoundariesFilterNonOverlappingChunks() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Three chunks; mapper region is row25..row50. Only the middle chunk overlaps both bounds.
    byte[] chunk1Start = Bytes.toBytes("row10");
    byte[] chunk1End = Bytes.toBytes("row20");
    byte[] chunk2Start = Bytes.toBytes("row30");
    byte[] chunk2End = Bytes.toBytes("row40");
    byte[] chunk3Start = Bytes.toBytes("row60");
    byte[] chunk3End = Bytes.toBytes("row70");

    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk1Start).setEndRowKey(chunk1End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk2Start).setEndRowKey(chunk2End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunk3Start).setEndRowKey(chunk3End)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());

    // chunk1 ends at row20 (< mapperStart=row25), chunk3 starts at row60 (> mapperEnd=row50).
    byte[] mapperStart = Bytes.toBytes("row25");
    byte[] mapperEnd = Bytes.toBytes("row50");

    List<PhoenixSyncTableCheckpointOutputRow> results = repository.getProcessedChunks(tableName,
      targetCluster, 0L, 1000L, null, mapperStart, mapperEnd, true);

    assertEquals("Only the overlapping chunk (row30..row40) should match", 1, results.size());
    assertArrayEquals("Surviving chunk should be chunk2", chunk2Start,
      results.get(0).getStartRowKey());
  }

  @Test
  public void testGetProcessedMapperRegionsFiltersByExactTimeWindow() throws Exception {
    String tableName = generateUniqueName();
    byte[] startKey1 = Bytes.toBytes("row1");
    byte[] endKey1 = Bytes.toBytes("row100");
    byte[] startKey2 = Bytes.toBytes("row200");
    byte[] endKey2 = Bytes.toBytes("row300");
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());

    // Two regions for the same table at distinct (fromTime, toTime) windows.
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(startKey1).setEndRowKey(endKey1)
      .setStatus(Status.VERIFIED).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp)
      .build());
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION)
      .setFromTime(1000L).setToTime(2000L).setIsDryRun(false).setStartRowKey(startKey2)
      .setEndRowKey(endKey2).setStatus(Status.VERIFIED).setExecutionStartTime(timestamp)
      .setExecutionEndTime(timestamp).build());

    List<PhoenixSyncTableCheckpointOutputRow> results =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals("Only the [0, 1000) region should match", 1, results.size());
    assertArrayEquals("Surviving region should be the [0, 1000) one", startKey1,
      results.get(0).getStartRowKey());
  }

  /** Writes a ROW checkpoint the way row-key mode does: start and end are both the key. */
  private void checkpointRowKey(String tableName, long fromTime, long toTime, String tenantId,
    byte[] key, Status status, boolean isDryRun) throws Exception {
    checkpointRowRange(tableName, fromTime, toTime, tenantId, key, key, status, isDryRun);
  }

  private void checkpointRowRange(String tableName, long fromTime, long toTime, String tenantId,
    byte[] start, byte[] end, Status status, boolean isDryRun) throws Exception {
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    repository.checkpointSyncTableResult(
      new PhoenixSyncTableCheckpointOutputRow.Builder().setTableName(tableName)
        .setTargetCluster(targetCluster).setType(Type.ROW).setFromTime(fromTime).setToTime(toTime)
        .setTenantId(tenantId).setIsDryRun(isDryRun).setStartRowKey(start).setEndRowKey(end)
        .setStatus(status).setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
  }

  /**
   * Keys come back in no particular order, so compare them as a set of printable strings. Every one
   * must be a single key, which is how {@link #checkpointRowKey} writes them.
   */
  private static Set<String> toKeySet(List<RowKeyRange> ranges) {
    Set<String> result = new HashSet<>();
    for (RowKeyRange range : ranges) {
      assertTrue("Expected a single key but got " + range, range.isPoint());
      result.add(Bytes.toStringBinary(range.getStart()));
    }
    assertEquals("Duplicate keys were returned", ranges.size(), result.size());
    return result;
  }

  /** One ROW checkpoint per status; returns the key stored for each status, in enum order. */
  private byte[][] seedRowKeysOfEveryStatus(String tableName) throws Exception {
    Status[] statuses = Status.values();
    byte[][] keys = new byte[statuses.length][];
    for (int i = 0; i < statuses.length; i++) {
      keys[i] = Bytes.toBytes("key-" + statuses[i].name());
      checkpointRowKey(tableName, 0L, 1000L, null, keys[i], statuses[i], false);
    }
    return keys;
  }

  @Test
  public void testGetProcessedRowRangesRepairModeReturnsOnlyVerifiedAndRepaired() throws Exception {
    String tableName = generateUniqueName();
    seedRowKeysOfEveryStatus(tableName);

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);

    Set<String> expected = new HashSet<>();
    expected.add("key-VERIFIED");
    expected.add("key-REPAIRED");
    assertEquals("Only VERIFIED and REPAIRED keys are done in repair mode", expected,
      toKeySet(results));
  }

  @Test
  public void testGetProcessedRowRangesDryRunReturnsEveryCheckpointedKey() throws Exception {
    String tableName = generateUniqueName();
    byte[][] keys = seedRowKeysOfEveryStatus(tableName);

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, true);

    Set<String> expected = new HashSet<>();
    for (byte[] key : keys) {
      expected.add(Bytes.toStringBinary(key));
    }
    assertEquals("Dry-run skips every checkpointed key whatever its status", expected,
      toKeySet(results));
  }

  @Test
  public void testGetProcessedRowRangesIgnoresChunkAndRegionRows() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    byte[] rowKey = Bytes.toBytes("row-key");
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(Bytes.toBytes("row-chunk"))
      .setEndRowKey(Bytes.toBytes("row-chunk-end")).setStatus(Status.VERIFIED)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(Bytes.toBytes("row-region"))
      .setEndRowKey(Bytes.toBytes("row-region-end")).setStatus(Status.VERIFIED)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    checkpointRowKey(tableName, 0L, 1000L, null, rowKey, Status.VERIFIED, false);

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, true);

    assertEquals("Only the ROW checkpoint should be returned", 1, results.size());
    assertArrayEquals(rowKey, results.get(0).getStart());
  }

  @Test
  public void testWindowModeQueriesDoNotSeeRowCheckpoints() throws Exception {
    String tableName = generateUniqueName();
    Timestamp timestamp = new Timestamp(System.currentTimeMillis());
    byte[] regionStart = Bytes.toBytes("row-region");
    byte[] chunkStart = Bytes.toBytes("row-chunk");
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.REGION).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(regionStart)
      .setEndRowKey(Bytes.toBytes("row-region-end")).setStatus(Status.VERIFIED)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    repository.checkpointSyncTableResult(new PhoenixSyncTableCheckpointOutputRow.Builder()
      .setTableName(tableName).setTargetCluster(targetCluster).setType(Type.CHUNK).setFromTime(0L)
      .setToTime(1000L).setIsDryRun(false).setStartRowKey(chunkStart)
      .setEndRowKey(Bytes.toBytes("row-chunk-end")).setStatus(Status.VERIFIED)
      .setExecutionStartTime(timestamp).setExecutionEndTime(timestamp).build());
    checkpointRowKey(tableName, 0L, 1000L, null, Bytes.toBytes("row-key"), Status.VERIFIED, false);

    List<PhoenixSyncTableCheckpointOutputRow> regions =
      repository.getProcessedMapperRegions(tableName, targetCluster, 0L, 1000L, null, true);
    assertEquals("Region query should not return the ROW checkpoint", 1, regions.size());
    assertArrayEquals(regionStart, regions.get(0).getStartRowKey());

    List<PhoenixSyncTableCheckpointOutputRow> chunks =
      repository.getProcessedChunks(tableName, targetCluster, 0L, 1000L, null, null, null, true);
    assertEquals("Chunk query should not return the ROW checkpoint", 1, chunks.size());
    assertArrayEquals(chunkStart, chunks.get(0).getStartRowKey());
  }

  @Test
  public void testGetProcessedRowRangesFiltersByExactTimeWindow() throws Exception {
    String tableName = generateUniqueName();
    checkpointRowKey(tableName, 0L, 1000L, null, Bytes.toBytes("in-window"), Status.VERIFIED,
      false);
    checkpointRowKey(tableName, 1000L, 2000L, null, Bytes.toBytes("later-window"), Status.VERIFIED,
      false);

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);

    assertEquals("Only the [0, 1000) key should match", 1, results.size());
    assertArrayEquals(Bytes.toBytes("in-window"), results.get(0).getStart());
  }

  @Test
  public void testGetProcessedRowRangesTenantIsolation() throws Exception {
    String tableName = generateUniqueName();
    checkpointRowKey(tableName, 0L, 1000L, "TENANT_001", Bytes.toBytes("key-1"), Status.VERIFIED,
      false);
    checkpointRowKey(tableName, 0L, 1000L, "TENANT_002", Bytes.toBytes("key-2"), Status.VERIFIED,
      false);
    checkpointRowKey(tableName, 0L, 1000L, null, Bytes.toBytes("key-null"), Status.VERIFIED, false);

    List<RowKeyRange> tenant1 =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, "TENANT_001", false);
    assertEquals(1, tenant1.size());
    assertArrayEquals(Bytes.toBytes("key-1"), tenant1.get(0).getStart());

    List<RowKeyRange> tenant2 =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, "TENANT_002", false);
    assertEquals(1, tenant2.size());
    assertArrayEquals(Bytes.toBytes("key-2"), tenant2.get(0).getStart());

    List<RowKeyRange> noTenant =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);
    assertEquals("Null-tenant query must not return tenant rows", 1, noTenant.size());
    assertArrayEquals(Bytes.toBytes("key-null"), noTenant.get(0).getStart());
  }

  @Test
  public void testGetProcessedRowRangesBinaryKeysRoundTrip() throws Exception {
    String tableName = generateUniqueName();
    byte[][] keys = { { 0x00, (byte) 0xFF, 0x00 }, { 0x01, 0x00 }, { (byte) 0xFF }, { 0x0A } };
    Set<String> expected = new HashSet<>();
    for (byte[] key : keys) {
      checkpointRowKey(tableName, 0L, 1000L, null, key, Status.VERIFIED, false);
      expected.add(Bytes.toStringBinary(key));
    }

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);

    assertEquals("Keys with embedded or trailing 0x00 must come back byte for byte", expected,
      toKeySet(results));
  }

  @Test
  public void testGetProcessedRowRangesReturnsBothEndsOfARange() throws Exception {
    String tableName = generateUniqueName();
    byte[] start = { 0x00, (byte) 0xFF, 'a' };
    byte[] end = { (byte) 0xFF, 0x00 };
    checkpointRowRange(tableName, 0L, 1000L, null, start, end, Status.REPAIRED, false);
    checkpointRowKey(tableName, 0L, 1000L, null, Bytes.toBytes("key"), Status.VERIFIED, false);

    List<RowKeyRange> results =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);

    assertEquals(2, results.size());
    assertTrue("The range and the single key both come back",
      results.contains(RowKeyRange.of(start, end))
        && results.contains(RowKeyRange.point(Bytes.toBytes("key"))));
  }

  @Test
  public void testRowCheckpointUpsertOverwritesPreviousStatus() throws Exception {
    String tableName = generateUniqueName();
    byte[] key = Bytes.toBytes("key-1");

    // A dry-run records MISMATCHED, then a repair run over the same window overwrites it.
    checkpointRowKey(tableName, 0L, 1000L, null, key, Status.MISMATCHED, true);
    assertTrue("MISMATCHED key is not done in repair mode",
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false).isEmpty());

    checkpointRowKey(tableName, 0L, 1000L, null, key, Status.REPAIRED, false);

    List<RowKeyRange> repairMode =
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, false);
    assertEquals(1, repairMode.size());
    assertArrayEquals(key, repairMode.get(0).getStart());
    assertEquals("Same primary key must stay a single row", 1,
      repository.getProcessedRowRanges(tableName, targetCluster, 0L, 1000L, null, true).size());
  }
}
