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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.util.Progressable;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.ChunkRepairRequest;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.ChunkRepairResult;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.RowRepairBuffer;
import org.apache.phoenix.mapreduce.PhoenixSyncTableIndexRepairer.RawRow;
import org.apache.phoenix.query.BaseConnectionlessQueryTest;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.schema.PNameFactory;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.schema.types.IndexConsistency;
import org.apache.phoenix.util.CDCUtil;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.TestUtil;
import org.junit.Test;

/**
 * Unit tests for the parts of index repair that need no cluster: which tables get an index
 * repairer, which rows the data repair hands to it, and what a read sees of a row. The writes
 * themselves are covered by {@code PhoenixSyncTableToolIT}.
 */
public class PhoenixSyncTableIndexRepairerTest extends BaseConnectionlessQueryTest {

  private static final byte[] ROW = Bytes.toBytes("row");
  private static final byte[] CF = Bytes.toBytes("0");
  private static final byte[] Q_NAME = Bytes.toBytes("NAME");

  private static Connection connect() throws Exception {
    Properties props = PropertiesUtil.deepCopy(TestUtil.TEST_PROPERTIES);
    return DriverManager.getConnection(getUrl(), props);
  }

  private static void createTable(Connection conn, String table) throws Exception {
    conn.createStatement()
      .execute("CREATE TABLE " + table + " (K VARCHAR PRIMARY KEY, V1 VARCHAR, V2 VARCHAR)");
  }

  private static PhoenixSyncTableIndexRepairer create(Connection conn, String table,
    boolean rawScan) throws Exception {
    return PhoenixSyncTableIndexRepairer.createIfIndexed(conn.unwrap(PhoenixConnection.class),
      table, rawScan);
  }

  private static void assertRefused(Connection conn, String table, boolean rawScan,
    String... expectedInMessage) throws Exception {
    try {
      create(conn, table, rawScan);
      fail("Expected index repair of " + table + " to be refused");
    } catch (IllegalArgumentException e) {
      for (String expected : expectedInMessage) {
        assertTrue("Message '" + e.getMessage() + "' should contain '" + expected + "'",
          e.getMessage().contains(expected));
      }
    }
  }

  @Test
  public void tableWithoutIndexesGetsNoRepairer() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      assertNull(create(conn, table, false));
      assertNull("--raw-scan is only a problem for a table that has indexes",
        create(conn, table, true));
    }
  }

  @Test
  public void coveredGlobalIndexGetsRepairer() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement()
        .execute("CREATE INDEX " + table + "_I ON " + table + "(V1) INCLUDE (V2)");
      assertNotNull(create(conn, table, false));
    }
  }

  @Test
  public void indexTableSyncedDirectlyGetsNoRepairer() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      assertNull(create(conn, table + "_I", false));
    }
  }

  @Test
  public void rawScanIsRefusedForTableWithIndexes() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      assertRefused(conn, table, true, table, "--raw-scan");
    }
  }

  @Test
  public void disabledIndexIsIgnored() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      conn.createStatement().execute("ALTER INDEX " + table + "_I ON " + table + " DISABLE");
      assertNull("The server does not maintain a disabled index, so neither do we",
        create(conn, table, false));
    }
  }

  @Test
  public void localIndexGetsRepairer() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE LOCAL INDEX " + table + "_L ON " + table + "(V1)");
      assertNotNull(create(conn, table, false));
    }
  }

  @Test
  public void uncoveredIndexIsRefused() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE UNCOVERED INDEX " + table + "_U ON " + table + "(V1)");
      assertRefused(conn, table, false, table + "_U", "uncovered index");
    }
  }

  // CREATE CDC and an eventually consistent index both need system tables to be queried, which the
  // connectionless tests do not have, so these two kinds of index are tested on mocked PTables.

  private static PTable mockIndex(String name, IndexType type, IndexConsistency consistency) {
    PTable index = mock(PTable.class);
    when(index.getTableName()).thenReturn(PNameFactory.newName(name));
    when(index.getIndexType()).thenReturn(type);
    when(index.getIndexConsistency()).thenReturn(consistency);
    return index;
  }

  @Test
  public void cdcIndexIsReportedAsCdcNotAsUncovered() {
    // A CDC index is created as an uncovered index, so the CDC check has to come first
    PTable cdcIndex = mockIndex(CDCUtil.CDC_INDEX_PREFIX + "C", IndexType.UNCOVERED_GLOBAL, null);
    assertEquals("is a CDC index",
      PhoenixSyncTableIndexRepairer.indexProblem(mock(PTable.class), cdcIndex));
  }

  @Test
  public void eventuallyConsistentIndexIsRefused() {
    PTable eventual = mockIndex("E", IndexType.GLOBAL, IndexConsistency.EVENTUAL);
    assertEquals("is eventually consistent",
      PhoenixSyncTableIndexRepairer.indexProblem(mock(PTable.class), eventual));
  }

  @Test
  public void stronglyConsistentGlobalIndexHasNoProblem() {
    PTable strong = mockIndex("S", IndexType.GLOBAL, IndexConsistency.STRONG);
    assertNull(PhoenixSyncTableIndexRepairer.indexProblem(mock(PTable.class), strong));
  }

  @Test
  public void indexWithOtherStorageSchemeThanTheDataTableIsRefused() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement()
        .execute("CREATE INDEX " + table + "_S ON " + table
          + "(V1) INCLUDE (V2) IMMUTABLE_STORAGE_SCHEME=SINGLE_CELL_ARRAY_WITH_OFFSETS,"
          + " COLUMN_ENCODED_BYTES=2");
      assertRefused(conn, table, false, table + "_S", "different storage scheme");
    }
  }

  @Test
  public void oneUnsupportedIndexRefusesTheTable() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      conn.createStatement().execute("CREATE UNCOVERED INDEX " + table + "_U ON " + table + "(V2)");
      assertRefused(conn, table, false, table + "_U");
    }
  }

  private static Scan scanOf(Connection conn, String table) throws Exception {
    Scan scan = new Scan();
    PhoenixSyncTableChunkRepairer.restrictToDataFamilies(scan,
      conn.unwrap(PhoenixConnection.class).getTable(table));
    return scan;
  }

  @Test
  public void scanOfTableWithLocalIndexSkipsTheLocalIndexFamily() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE LOCAL INDEX " + table + "_L ON " + table + "(V1)");
      Set<byte[]> families = scanOf(conn, table).getFamilyMap().keySet();
      assertEquals(1, families.size());
      assertTrue(families.contains(CF));
    }
  }

  @Test
  public void scanIsNotRestrictedWithoutALocalIndexOnTheTable() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      assertTrue(scanOf(conn, table).getFamilyMap().isEmpty());
      conn.createStatement().execute("CREATE LOCAL INDEX " + table + "_L ON " + table + "(V2)");
      assertTrue("A local index synced directly is scanned whole",
        scanOf(conn, table + "_L").getFamilyMap().isEmpty());
    }
  }

  private PhoenixSyncTableChunkRepairer chunkRepairerWithIndexRepairer() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      conn.createStatement().execute("CREATE INDEX " + table + "_I ON " + table + "(V1)");
      PhoenixSyncTableIndexRepairer indexRepairer = create(conn, table, false);
      return new PhoenixSyncTableChunkRepairer(null, null, null, null, table, 0L, 100L, false,
        false, 10, indexRepairer);
    }
  }

  private static RowRepairBuffer bufferWithOnePut(PhoenixSyncTableChunkRepairer repairer)
    throws Exception {
    RowRepairBuffer buffer = repairer.new RowRepairBuffer(ROW);
    buffer.put().add(new KeyValue(ROW, CF, Q_NAME, 50L, Bytes.toBytes("alice")));
    return buffer;
  }

  @Test
  public void maskedRowIsDroppedWholeWhenTableHasIndexes() throws Exception {
    RowRepairBuffer buffer = bufferWithOnePut(chunkRepairerWithIndexRepairer());
    buffer.anyCellUnrepairable = true;
    buffer.anyCellShadowed = true;
    List<Put> puts = new ArrayList<>();
    List<Delete> deletes = new ArrayList<>();
    buffer.flush(puts, deletes);
    assertEquals("A masked row must not be written, not even its unmasked cells", 0, puts.size());
    assertEquals(0, deletes.size());
  }

  @Test
  public void targetOnlyTombstoneDoesNotDropTheRow() throws Exception {
    RowRepairBuffer buffer = bufferWithOnePut(chunkRepairerWithIndexRepairer());
    // set when target has a tombstone cell source does not: nothing masks a source Put
    buffer.anyCellUnrepairable = true;
    List<Put> puts = new ArrayList<>();
    List<Delete> deletes = new ArrayList<>();
    buffer.flush(puts, deletes);
    assertEquals(1, puts.size());
  }

  @Test
  public void maskedRowIsStillMirroredWhenTableHasNoIndexes() throws Exception {
    PhoenixSyncTableChunkRepairer repairer = new PhoenixSyncTableChunkRepairer(null, null, null,
      null, "T", 0L, 100L, false, false, 10, null);
    RowRepairBuffer buffer = bufferWithOnePut(repairer);
    buffer.anyCellUnrepairable = true;
    buffer.anyCellShadowed = true;
    List<Put> puts = new ArrayList<>();
    List<Delete> deletes = new ArrayList<>();
    buffer.flush(puts, deletes);
    assertEquals("Without indexes the base behaviour is unchanged", 1, puts.size());
  }

  @Test
  public void unexpectedFailureOnARowEndsTheChunkRepairFailedInsteadOfEscaping() throws Exception {
    String table = generateUniqueName();
    try (Connection conn = connect()) {
      createTable(conn, table);
      PTable pTable = conn.unwrap(PhoenixConnection.class).getTable(table);
      IllegalStateException unexpected = new IllegalStateException("a row nobody planned for");
      ResultScanner scanner = mock(ResultScanner.class);
      when(scanner.next()).thenThrow(unexpected);
      Table hTable = mock(Table.class);
      when(hTable.getScanner(any(Scan.class))).thenReturn(scanner);
      ConnectionQueryServices services = mock(ConnectionQueryServices.class);
      when(services.getConfiguration()).thenReturn(new Configuration());
      when(services.getTable(any(byte[].class))).thenReturn(hTable);
      PhoenixConnection phoenixConn = mock(PhoenixConnection.class);
      when(phoenixConn.getQueryServices()).thenReturn(services);
      when(phoenixConn.unwrap(PhoenixConnection.class)).thenReturn(phoenixConn);
      PhoenixSyncTableChunkRepairer repairer =
        new PhoenixSyncTableChunkRepairer(phoenixConn, phoenixConn, pTable,
          pTable.getPhysicalName().getBytes(), table, 0L, 100L, false, false, 10, null);

      ChunkRepairResult result = repairer.repair(
        new ChunkRepairRequest(ROW, ROW, ROW, ROW, true, true, 0, 0, new Timestamp(0), false),
        mock(Progressable.class));

      assertEquals(ChunkRepairResult.Status.REPAIR_FAILED, result.status);
      assertSame(unexpected, result.failure.getCause());
    }
  }

  private static KeyValue put(String qualifier, long ts) {
    return new KeyValue(ROW, CF, Bytes.toBytes(qualifier), ts, Bytes.toBytes("v" + ts));
  }

  private static KeyValue tombstone(KeyValue.Type type, String qualifier, long ts) {
    byte[] q = qualifier == null ? HConstants.EMPTY_BYTE_ARRAY : Bytes.toBytes(qualifier);
    return new KeyValue(ROW, CF, q, ts, type);
  }

  /** The cells in scan order: by column, newest first, and a tombstone before the Put it hides. */
  private static RawRow rawRow(Cell... cells) {
    return new RawRow(Arrays.asList(cells));
  }

  @Test
  public void readSeesTheNewestPutOfEachColumn() {
    KeyValue newName = put("NAME", 50);
    KeyValue oldName = put("NAME", 40);
    KeyValue other = put("V", 45);
    RawRow row = rawRow(newName, oldName, other);
    assertEquals(Arrays.asList(newName, other), row.visibleCells());
    assertEquals("The old version is still there, hidden", 3, row.unmaskedPuts().size());
  }

  @Test
  public void maskedPutExposesTheOlderVersion() {
    KeyValue oldName = put("NAME", 40);
    RawRow row = rawRow(tombstone(KeyValue.Type.Delete, "NAME", 50), put("NAME", 50), oldName);
    assertEquals(Arrays.asList(oldName), row.visibleCells());
    assertEquals(Arrays.asList(oldName), row.unmaskedPuts());
  }

  @Test
  public void deleteFamilyHidesEveryColumnUpToItsTimestamp() {
    KeyValue newer = put("NAME", 51);
    RawRow row =
      rawRow(newer, tombstone(KeyValue.Type.DeleteFamily, null, 50), put("NAME", 50), put("V", 49));
    assertEquals(Arrays.asList(newer), row.visibleCells());
  }

  @Test
  public void withReplacesTheStoredCellAtTheCoordinatesOfAPut() throws Exception {
    KeyValue replacement = new KeyValue(ROW, CF, Q_NAME, 50L, Bytes.toBytes("new"));
    RawRow after = rawRow(put("NAME", 50)).with(new Put(ROW).add(replacement), null);
    assertEquals(Arrays.asList(replacement), after.visibleCells());
    assertEquals("The stored cell is replaced, not kept as an old version", 1,
      after.unmaskedPuts().size());
  }

  @Test
  public void withExposesTheOlderVersionOfAColumnWhoseNewestIsDeleted() {
    KeyValue older = put("NAME", 40);
    RawRow after =
      rawRow(put("NAME", 50), older).with(null, new Delete(ROW).addColumn(CF, Q_NAME, 50L));
    assertEquals(Arrays.asList(older), after.visibleCells());
  }

  @Test
  public void withKeepsAPutAboveTheDeleteColumnItIsAppliedWith() throws Exception {
    KeyValue newer = new KeyValue(ROW, CF, Q_NAME, 60L, Bytes.toBytes("new"));
    RawRow after = rawRow(put("NAME", 50)).with(new Put(ROW).add(newer),
      new Delete(ROW).addColumns(CF, Q_NAME, 50L));
    assertEquals(Arrays.asList(newer), after.visibleCells());
  }

  @Test
  public void withMovesAColumnToAnOlderTimestampWhenTheNewerCellIsDeleted() throws Exception {
    KeyValue moved = new KeyValue(ROW, CF, Q_NAME, 40L, Bytes.toBytes("v50"));
    RawRow after = rawRow(put("NAME", 50)).with(new Put(ROW).add(moved),
      new Delete(ROW).addColumn(CF, Q_NAME, 50L));
    assertEquals("Same value, other timestamp", Arrays.asList(moved), after.visibleCells());
  }

  @Test
  public void withLeavesAPutHiddenByAStoredTombstoneHidden() throws Exception {
    RawRow after = rawRow(tombstone(KeyValue.Type.Delete, "NAME", 50))
      .with(new Put(ROW).add(new KeyValue(ROW, CF, Q_NAME, 50L, Bytes.toBytes("new"))), null);
    assertTrue("A Put written after a tombstone is still hidden by it",
      after.visibleCells().isEmpty());
  }
}
