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

import java.io.Closeable;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.phoenix.hbase.index.IndexRegionObserver;
import org.apache.phoenix.hbase.index.table.HTableInterfaceReference;
import org.apache.phoenix.hbase.index.util.GenericKeyValueBuilder;
import org.apache.phoenix.hbase.index.util.ImmutableBytesPtr;
import org.apache.phoenix.index.IndexMaintainer;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.ColumnKey;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.DriftCounters;
import org.apache.phoenix.mapreduce.PhoenixSyncTableChunkRepairer.TargetRowRecord;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.util.CDCUtil;
import org.apache.phoenix.util.IndexUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.collect.ArrayListMultimap;
import org.apache.phoenix.thirdparty.com.google.common.collect.ListMultimap;

/**
 * Repairs the indexes of a data table together with the data rows that
 * {@link PhoenixSyncTableChunkRepairer} writes to target.
 * <p>
 * Index rows come from the generator the server uses
 * ({@link IndexRegionObserver#generateIndexMutationsForRow}), at the newest timestamp of their data
 * row. Each batch is written in the server's three steps, every table finishing a step before the
 * next one starts:
 * <ol>
 * <li>the index rows, marked UNVERIFIED;</li>
 * <li>the data rows;</li>
 * <li>the same index rows, marked VERIFIED.</li>
 * </ol>
 * A row that is extra on target is removed the other way round: its index rows go first, so a crash
 * leaves a data row for the next run to find, never an index row without one. The index cells are
 * removed one by one at their own timestamps, so a later write of the row is not hidden.
 * <p>
 * A row that exists on both sides is repaired from what a read of it sees before and after the
 * repair. The index rows of the new state are written; every cell of the old and new index rows
 * that the new rows do not write over is removed, so the delete never lands on a cell that is being
 * written. A repair no read of the row sees leaves the index rows alone.
 * <p>
 * A row whose values are right but whose timestamps differ keeps its index rows' keys and values,
 * so the rows at the new timestamp are written already VERIFIED, then the old cells are removed,
 * and the data row comes last: until it is written the row still differs, and the next run finds
 * it.
 * <p>
 * The rows of a local index are rows of the data table, under a key that starts with the start key
 * of the region of their data row, and the server writes them without an UNVERIFIED step. They are
 * built with the region the data row has on target and written with the first and the removing
 * writes, before the data row, and are never marked VERIFIED.
 * <p>
 * A chunk that dies part-way ends {@code REPAIR_FAILED} and is re-run; every write is idempotent.
 * One crash is not found by a re-run: after the data write and before the VERIFIED write the data
 * equals source's, so the chunk is not visited again, and the index rows stay UNVERIFIED. Phoenix
 * leaves the same state after such a crash; a read of the row rebuilds the index row, and so does a
 * run of the tool on the index table.
 * <p>
 * A row that cannot be repaired is left alone, data and index, and is counted in
 * {@code rowsCannotRepair}: an extra row that keeps cells above {@code --to-time}, a row whose
 * state on target is not what a read of it shows, or a row masked by a target tombstone
 * ({@code ROW_MASKED}).
 */
final class PhoenixSyncTableIndexRepairer {

  private static final Logger LOGGER = LoggerFactory.getLogger(PhoenixSyncTableIndexRepairer.class);

  private final PhoenixConnection targetConnection;
  private final String tableName;
  private final List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables;
  private final Map<HTableInterfaceReference, IndexMaintainer> maintainers;
  // The local indexes are not in indexTables: the generator used for those skips them, and their
  // rows are rows of the data table.
  private final List<IndexMaintainer> localIndexes;
  private final byte[] dataTableName;
  private final HTableInterfaceReference dataTableRef;

  private PhoenixSyncTableIndexRepairer(PhoenixConnection targetConnection, String tableName,
    List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables,
    List<IndexMaintainer> localIndexes, byte[] dataTableName) {
    this.targetConnection = targetConnection;
    this.tableName = tableName;
    this.indexTables = indexTables;
    this.localIndexes = localIndexes;
    this.dataTableName = dataTableName;
    this.dataTableRef = new HTableInterfaceReference(new ImmutableBytesPtr(dataTableName));
    this.maintainers = new HashMap<>();
    for (Pair<IndexMaintainer, HTableInterfaceReference> indexTable : indexTables) {
      maintainers.put(indexTable.getSecond(), indexTable.getFirst());
    }
  }

  /**
   * Returns the repairer for the indexes the server maintains on {@code tableName}, or null if
   * there are none (a table without indexes, or an index table synced directly).
   * @throws IllegalArgumentException if the table has indexes this repairer cannot build rows for;
   *                                  without it the data would be repaired and the index left stale
   */
  static PhoenixSyncTableIndexRepairer createIfIndexed(PhoenixConnection targetConnection,
    String tableName, boolean isRawScan) throws SQLException {
    PTable dataTable = targetConnection.getTable(tableName);
    List<PTable> indexes = supportedIndexes(dataTable, tableName, isRawScan);
    if (indexes.isEmpty()) {
      return null;
    }
    List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables = new ArrayList<>();
    List<IndexMaintainer> localIndexes = new ArrayList<>();
    for (PTable index : indexes) {
      IndexMaintainer maintainer = index.getIndexMaintainer(dataTable, targetConnection);
      if (index.getIndexType() == IndexType.LOCAL) {
        localIndexes.add(maintainer);
      } else {
        indexTables.add(new Pair<>(maintainer,
          new HTableInterfaceReference(new ImmutableBytesPtr(maintainer.getIndexTableName()))));
      }
    }
    return new PhoenixSyncTableIndexRepairer(targetConnection, tableName, indexTables, localIndexes,
      dataTable.getPhysicalName().getBytes());
  }

  /**
   * The check {@link #createIfIndexed} makes, for the tool to make before it submits a job.
   * @throws IllegalArgumentException as {@link #createIfIndexed} does
   */
  static void checkSupported(PhoenixConnection targetConnection, String tableName,
    boolean isRawScan) throws SQLException {
    supportedIndexes(targetConnection.getTable(tableName), tableName, isRawScan);
  }

  /** The indexes the server maintains on {@code dataTable}, all of them ones this can repair. */
  private static List<PTable> supportedIndexes(PTable dataTable, String tableName,
    boolean isRawScan) {
    List<PTable> indexes = new ArrayList<>();
    for (PTable index : dataTable.getIndexes()) {
      if (IndexMaintainer.sendIndexMaintainer(index)) {
        indexes.add(index);
      }
    }
    if (indexes.isEmpty()) {
      return indexes;
    }
    if (isRawScan) {
      throw unsupported(tableName, "--raw-scan cannot be combined with index repair");
    }
    for (PTable index : indexes) {
      String problem = indexProblem(dataTable, index);
      if (problem != null) {
        throw unsupported(tableName,
          String.format("index %s %s", index.getTableName().getString(), problem));
      }
    }
    return indexes;
  }

  /** The kinds of index this cannot build rows for. */
  static String indexProblem(PTable dataTable, PTable index) {
    // Checked before the uncovered case: a CDC index is itself created as an uncovered index
    if (CDCUtil.isCDCIndex(index)) {
      return "is a CDC index";
    }
    if (index.getIndexType() == IndexType.UNCOVERED_GLOBAL) {
      return "is an uncovered index";
    }
    if (index.getIndexConsistency() != null && index.getIndexConsistency().isAsynchronous()) {
      return "is eventually consistent";
    }
    if (dataTable.getImmutableStorageScheme() != index.getImmutableStorageScheme()) {
      return "has a different storage scheme than the data table";
    }
    return null;
  }

  private static IllegalArgumentException unsupported(String tableName, String reason) {
    return new IllegalArgumentException(
      String.format("Cannot repair the indexes of table %s: %s", tableName, reason));
  }

  /**
   * Writes the rows of one repair batch to target together with their index rows. {@code puts} and
   * {@code deletes} are what the data repair would have written; the data rows that can be repaired
   * with their indexes are written by this method and the others are dropped.
   */
  void repair(Table targetData, List<Put> puts, List<Delete> deletes, DriftCounters drift)
    throws IOException {
    if (!localIndexes.isEmpty()) {
      // The regions of the data table may have split since the last batch
      try {
        targetConnection.getQueryServices().clearTableRegionCache(TableName.valueOf(dataTableName));
      } catch (SQLException e) {
        throw new IOException("Cannot refresh the regions of table " + tableName, e);
      }
    }
    try (OpenIndexTables openTables = new OpenIndexTables()) {
      Writes writes = new Writes();
      // A row that exists on both sides comes with a Put and a Delete that names cells; a row that
      // is extra on target, with a Delete that names none.
      Map<byte[], Delete> cellDeletes = new TreeMap<>(Bytes.BYTES_COMPARATOR);
      for (Delete delete : deletes) {
        if (delete.getFamilyCellMap().isEmpty()) {
          planRemoval(targetData, delete, openTables, writes, drift);
        } else {
          cellDeletes.put(delete.getRow(), delete);
        }
      }
      for (Put put : puts) {
        planChange(targetData, put.getRow(), put, cellDeletes.remove(put.getRow()), openTables,
          writes, drift);
      }
      for (Delete delete : cellDeletes.values()) {
        planChange(targetData, delete.getRow(), null, delete, openTables, writes, drift);
      }

      writePhase(openTables, writes.pre);
      writePhase(openTables, writes.stale);
      if (!writes.data.isEmpty()) {
        PhoenixSyncTableChunkRepairer.writeBatch(targetData, writes.data);
      }
      writePhase(openTables, writes.post);
    }
  }

  /**
   * Plans the removal of a row that is extra on target: the data {@code delete} joins
   * {@code writes.data} and the exact deletes of the row's index cells join {@code writes.pre},
   * which is written first. Plans nothing, and counts the row as not repaired, if the row has to
   * stay: it is not what the walk saw, or the delete would leave cells behind.
   */
  private void planRemoval(Table targetData, Delete delete, OpenIndexTables openTables,
    Writes writes, DriftCounters drift) throws IOException {
    byte[] rowKey = delete.getRow();
    List<Cell> visible = RawRow.read(targetData, rowKey).visibleCells();
    if (visible.isEmpty()) {
      // The walk saw cells, but a tombstone at --to-time, which a scan of the window does not
      // apply, hides them all: an earlier run removed the row, and its index rows went before it.
      // The delete is written again, as for a table without indexes.
      writes.addData(delete);
      return;
    }
    // The read of a row must show what the simulation says, or the index rows built from it would
    // be wrong: the row changed since the walk, or a rule such as a TTL is not simulated.
    if (!sameCells(visible, cellsOf(targetData.get(new Get(rowKey))), true)) {
      skip(rowKey, "its cells on target are not what a read of it shows", drift);
      return;
    }
    Put current = new Put(rowKey);
    for (Cell cell : visible) {
      // The delete covers every cell up to its timestamp, which is --to-time.
      if (cell.getTimestamp() > delete.getTimestamp()) {
        skip(rowKey, "it keeps cells above --to-time", drift);
        return;
      }
      current.add(cell);
    }
    // Only the keys of the generator's index deletes are used: they sit at one timestamp for the
    // whole row, so they would also hide a later write of the row at an earlier timestamp.
    ListMultimap<HTableInterfaceReference, Mutation> indexUpdates = ArrayListMultimap.create();
    IndexRegionObserver.generateIndexMutationsForRow(new ImmutableBytesPtr(rowKey), current, null,
      delete.getTimestamp(), null, QueryConstants.UNVERIFIED_BYTES, indexTables, indexUpdates);
    addLocalIndexRows(rowKey, current, delete.getTimestamp(), indexUpdates);
    for (Map.Entry<HTableInterfaceReference, Mutation> update : indexUpdates.entries()) {
      byte[] indexRowKey = update.getValue().getRow();
      Delete exact = new Delete(indexRowKey);
      for (Cell cell : RawRow.read(openTables.get(update.getKey()), indexRowKey).unmaskedPuts()) {
        exact.addColumn(CellUtil.cloneFamily(cell), CellUtil.cloneQualifier(cell),
          cell.getTimestamp());
      }
      if (!exact.isEmpty()) {
        writes.addPre(update.getKey(), exact);
      }
    }
    writes.addData(delete);
  }

  /**
   * Plans the repair of a row that is missing from target, or that exists there in another state.
   * {@code put} and {@code delete}, either of which may be null, are the cells the data repair
   * would write for it; they join {@code writes.data}, and the index rows follow what a read of the
   * row sees before and after them. Plans nothing, and counts the row as not repaired, if the row
   * has to stay: its index rows cannot be derived, or one of them is masked.
   */
  private void planChange(Table targetData, byte[] rowKey, Put put, Delete delete,
    OpenIndexTables openTables, Writes writes, DriftCounters drift) throws IOException {
    RawRow stored = RawRow.read(targetData, rowKey);
    List<Cell> before = stored.visibleCells();
    // As in planRemoval, the read of a row must show what the simulation says.
    if (!stored.isEmpty() && !sameCells(before, cellsOf(targetData.get(new Get(rowKey))), true)) {
      skip(rowKey, "its cells on target are not what a read of it shows", drift);
      return;
    }
    List<Cell> after = stored.with(put, delete).visibleCells();
    if (sameCells(before, after, true)) {
      // No read of the row sees the repair, so the index rows are right as they are.
      writes.addData(put);
      writes.addData(delete);
      return;
    }

    // Same values at other timestamps: the index rows keep their keys and values, so what a read
    // through them returns never changes and the new cells need no UNVERIFIED step.
    boolean timestampsOnly = sameCells(before, after, false);
    byte[] emptyColumnValue =
      timestampsOnly ? QueryConstants.VERIFIED_BYTES : QueryConstants.UNVERIFIED_BYTES;

    // The index rows of the new state: the Puts, and the DeleteColumn markers that Phoenix writes
    // with a Put for the covered columns that are null. The rows that lose cells are found from the
    // old state below.
    long afterTs = newestTimestamp(after);
    List<Pair<HTableInterfaceReference, Put>> newRows = new ArrayList<>();
    List<Pair<HTableInterfaceReference, Delete>> newMarkers = new ArrayList<>();
    if (!after.isEmpty()) {
      Put afterState = toPut(rowKey, after);
      ListMultimap<HTableInterfaceReference, Mutation> indexUpdates = ArrayListMultimap.create();
      IndexRegionObserver.generateIndexMutationsForRow(new ImmutableBytesPtr(rowKey), null,
        afterState, afterTs, null, emptyColumnValue, indexTables, indexUpdates);
      addLocalIndexRows(rowKey, afterState, afterTs, indexUpdates);
      for (Map.Entry<HTableInterfaceReference, Mutation> update : indexUpdates.entries()) {
        if (update.getValue() instanceof Put) {
          newRows.add(new Pair<>(update.getKey(), (Put) update.getValue()));
        } else {
          newMarkers.add(new Pair<>(update.getKey(), (Delete) update.getValue()));
        }
      }
    }
    // Every index row of the old or the new state, with the Put that writes it if the new state
    // has it there. Only the keys of the generator's index deletes are used, as in planRemoval.
    Map<HTableInterfaceReference, Map<byte[], Put>> indexRows = new HashMap<>();
    if (!before.isEmpty()) {
      Put beforeState = toPut(rowKey, before);
      ListMultimap<HTableInterfaceReference, Mutation> oldUpdates = ArrayListMultimap.create();
      IndexRegionObserver.generateIndexMutationsForRow(new ImmutableBytesPtr(rowKey), beforeState,
        null, afterTs, null, QueryConstants.UNVERIFIED_BYTES, indexTables, oldUpdates);
      addLocalIndexRows(rowKey, beforeState, afterTs, oldUpdates);
      for (Map.Entry<HTableInterfaceReference, Mutation> update : oldUpdates.entries()) {
        indexRows.computeIfAbsent(update.getKey(), k -> new TreeMap<>(Bytes.BYTES_COMPARATOR))
          .put(update.getValue().getRow(), null);
      }
    }
    for (Pair<HTableInterfaceReference, Put> newRow : newRows) {
      indexRows.computeIfAbsent(newRow.getFirst(), k -> new TreeMap<>(Bytes.BYTES_COMPARATOR))
        .put(newRow.getSecond().getRow(), newRow.getSecond());
    }
    // A cell that a new Put writes over is not deleted: a delete at the same timestamp would hide
    // the Put whichever of the two is written last.
    List<Pair<HTableInterfaceReference, Delete>> exactDeletes = new ArrayList<>();
    for (Map.Entry<HTableInterfaceReference, Map<byte[], Put>> table : indexRows.entrySet()) {
      Table indexTable = openTables.get(table.getKey());
      for (Map.Entry<byte[], Put> row : table.getValue().entrySet()) {
        RawRow indexRow = RawRow.read(indexTable, row.getKey());
        Put newRow = row.getValue();
        if (newRow != null && isMasked(indexRow, newRow)) {
          LOGGER.warn(
            "ROW_MASKED: index {} row {} of data row {} of table {} is masked by a target "
              + "tombstone, not repaired",
            table.getKey().getTableName(), Bytes.toStringBinary(row.getKey()),
            Bytes.toStringBinary(rowKey), tableName);
          drift.rowsCannotRepair++;
          return;
        }
        Delete exact = new Delete(row.getKey());
        for (Cell cell : indexRow.unmaskedPuts()) {
          byte[] family = CellUtil.cloneFamily(cell);
          byte[] qualifier = CellUtil.cloneQualifier(cell);
          if (newRow == null || !newRow.has(family, qualifier, cell.getTimestamp())) {
            exact.addColumn(family, qualifier, cell.getTimestamp());
          }
        }
        if (!exact.isEmpty()) {
          exactDeletes.add(new Pair<>(table.getKey(), exact));
        }
      }
    }

    for (Pair<HTableInterfaceReference, Delete> exact : exactDeletes) {
      if (timestampsOnly) {
        writes.addStale(exact.getFirst(), exact.getSecond());
      } else {
        writes.addPre(exact.getFirst(), exact.getSecond());
      }
    }
    for (Pair<HTableInterfaceReference, Put> newRow : newRows) {
      writes.addPre(newRow.getFirst(), newRow.getSecond());
      if (!timestampsOnly && !dataTableRef.equals(newRow.getFirst())) {
        IndexMaintainer maintainer = maintainers.get(newRow.getFirst());
        Put verified = new Put(newRow.getSecond().getRow());
        verified.addColumn(maintainer.getEmptyKeyValueFamily().copyBytesIfNecessary(),
          maintainer.getEmptyKeyValueQualifier(), afterTs, QueryConstants.VERIFIED_BYTES);
        writes.addPost(newRow.getFirst(), verified);
      }
    }
    for (Pair<HTableInterfaceReference, Delete> marker : newMarkers) {
      writes.addPre(marker.getFirst(), marker.getSecond());
    }
    writes.addData(put);
    writes.addData(delete);
  }

  /**
   * Adds to {@code updates} the row of every local index for the data row in {@code state}, under
   * the data table. Its key starts with the start key of the region the data row is in, and its
   * empty column is the plain {@code x} the server writes.
   */
  private void addLocalIndexRows(byte[] rowKey, Put state, long ts,
    ListMultimap<HTableInterfaceReference, Mutation> updates) throws IOException {
    if (localIndexes.isEmpty()) {
      return;
    }
    RegionInfo region;
    try {
      region = targetConnection.getQueryServices().getTableRegionLocation(dataTableName, rowKey)
        .getRegion();
    } catch (SQLException e) {
      throw new IOException("Cannot find the region of row " + Bytes.toStringBinary(rowKey), e);
    }
    ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(rowKey);
    IndexUtil.SimpleValueGetter valueGetter = new IndexUtil.SimpleValueGetter(state);
    for (IndexMaintainer maintainer : localIndexes) {
      byte[] family = maintainer.getEmptyKeyValueFamily().copyBytesIfNecessary();
      byte[] qualifier = maintainer.getEmptyKeyValueQualifier();
      Put indexPut = maintainer.buildUpdateMutation(GenericKeyValueBuilder.INSTANCE, valueGetter,
        rowKeyPtr, ts, region.getStartKey(), region.getEndKey(), false);
      if (indexPut == null) {
        // No covered column. Just prepare an index row with the empty column
        indexPut = new Put(maintainer.buildRowKey(valueGetter, rowKeyPtr, region.getStartKey(),
          region.getEndKey(), ts));
      } else {
        IndexUtil.removeEmptyColumn(indexPut, family, qualifier);
      }
      indexPut.addColumn(family, qualifier, ts, QueryConstants.EMPTY_COLUMN_VALUE_BYTES);
      updates.put(dataTableRef, indexPut);
    }
  }

  /** Sends one phase to every index table; returns once all of them have answered. */
  private void writePhase(OpenIndexTables openTables,
    Map<HTableInterfaceReference, List<Row>> mutations) throws IOException {
    for (Map.Entry<HTableInterfaceReference, List<Row>> tableMutations : mutations.entrySet()) {
      PhoenixSyncTableChunkRepairer.writeBatch(openTables.get(tableMutations.getKey()),
        tableMutations.getValue());
    }
  }

  /**
   * The index tables one repair batch has opened so far, each opened on first use. Closing it
   * closes every one of them, even if some fail to close, and does not hide the failure of the
   * batch it was opened for when used in a try-with-resources.
   */
  private final class OpenIndexTables implements Closeable {
    private final Map<HTableInterfaceReference, Table> open = new HashMap<>();

    Table get(HTableInterfaceReference indexRef) throws IOException {
      Table indexTable = open.get(indexRef);
      if (indexTable == null) {
        try {
          indexTable =
            targetConnection.getQueryServices().getTable(indexRef.get().copyBytesIfNecessary());
        } catch (SQLException e) {
          // Reported as an IOException so the chunk ends REPAIR_FAILED like any other write
          // failure.
          throw new IOException("Cannot open index table " + indexRef.getTableName(), e);
        }
        open.put(indexRef, indexTable);
      }
      return indexTable;
    }

    /** Closes every table. Throws the first failure, with the others added to it as suppressed. */
    @Override
    public void close() throws IOException {
      IOException failure = null;
      for (Table indexTable : open.values()) {
        try {
          indexTable.close();
        } catch (IOException e) {
          if (failure == null) {
            failure = e;
          } else {
            failure.addSuppressed(e);
          }
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  /** True if a tombstone on target would hide any cell of the index row about to be written. */
  private static boolean isMasked(RawRow indexRow, Put indexPut) {
    for (List<Cell> cells : indexPut.getFamilyCellMap().values()) {
      for (Cell cell : cells) {
        if (indexRow.masks(cell)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * True if the cells, in scan order, are the same columns with the same values, and, if
   * {@code withTimestamps}, at the same timestamps.
   */
  private static boolean sameCells(List<Cell> expected, List<Cell> actual, boolean withTimestamps) {
    if (expected.size() != actual.size()) {
      return false;
    }
    for (int i = 0; i < expected.size(); i++) {
      Cell a = expected.get(i);
      Cell b = actual.get(i);
      if (
        !CellUtil.matchingFamily(a, b) || !CellUtil.matchingQualifier(a, b)
          || !CellUtil.matchingValue(a, b) || withTimestamps && a.getTimestamp() != b.getTimestamp()
      ) {
        return false;
      }
    }
    return true;
  }

  private static List<Cell> cellsOf(Result result) {
    return result.isEmpty() ? new ArrayList<Cell>() : result.listCells();
  }

  private static long newestTimestamp(List<Cell> cells) {
    long newest = 0;
    for (Cell cell : cells) {
      newest = Math.max(newest, cell.getTimestamp());
    }
    return newest;
  }

  private static Put toPut(byte[] rowKey, List<Cell> cells) throws IOException {
    Put put = new Put(rowKey);
    for (Cell cell : cells) {
      put.add(cell);
    }
    return put;
  }

  private void skip(byte[] rowKey, String reason, DriftCounters drift) {
    LOGGER.warn("Row {} of table {} not repaired: {}", Bytes.toStringBinary(rowKey), tableName,
      reason);
    drift.rowsCannotRepair++;
  }

  /**
   * What one repair batch writes, in the order of its phases: index rows (and the deletes of old
   * ones), the deletes of the old cells of rows whose timestamps change, data rows, the index rows
   * again as verified.
   */
  private static final class Writes {
    final List<Row> data = new ArrayList<>();
    final Map<HTableInterfaceReference, List<Row>> pre = new HashMap<>();
    final Map<HTableInterfaceReference, List<Row>> stale = new HashMap<>();
    final Map<HTableInterfaceReference, List<Row>> post = new HashMap<>();

    /** A repair has a Put, a Delete, or both for a row; the one it lacks is null. */
    void addData(Mutation mutation) {
      if (mutation != null) {
        data.add(mutation);
      }
    }

    void addPre(HTableInterfaceReference index, Mutation mutation) {
      pre.computeIfAbsent(index, k -> new ArrayList<>()).add(mutation);
    }

    void addStale(HTableInterfaceReference index, Mutation mutation) {
      stale.computeIfAbsent(index, k -> new ArrayList<>()).add(mutation);
    }

    void addPost(HTableInterfaceReference index, Mutation mutation) {
      post.computeIfAbsent(index, k -> new ArrayList<>()).add(mutation);
    }
  }

  /**
   * Everything target stores for one row, tombstones and old versions included, and what a read
   * makes of it. The tombstone rules are the ones of {@link TargetRowRecord}.
   */
  static final class RawRow {
    private final List<Cell> cells;
    private final TargetRowRecord tombstones = new TargetRowRecord();

    /** {@code cells} are in scan order: by column, newest first. */
    RawRow(List<Cell> cells) {
      this.cells = cells;
      for (Cell cell : cells) {
        if (CellUtil.isDelete(cell)) {
          tombstones.record(cell);
        }
      }
    }

    static RawRow read(Table table, byte[] rowKey) throws IOException {
      Scan scan = new Scan();
      scan.withStartRow(rowKey, true);
      scan.withStopRow(rowKey, true);
      scan.setRaw(true);
      scan.readAllVersions();
      scan.setCacheBlocks(false);
      scan.setCaching(1);
      scan.setLimit(1);
      List<Cell> cells = new ArrayList<>();
      try (ResultScanner scanner = table.getScanner(scan)) {
        Result result = scanner.next();
        if (result != null) {
          cells.addAll(result.listCells());
        }
      }
      return new RawRow(cells);
    }

    /** True if target holds nothing at all for the row, not even tombstones or old versions. */
    boolean isEmpty() {
      return cells.isEmpty();
    }

    /**
     * The row as it will be once target has applied {@code put} and {@code delete}, either of which
     * may be null. A Put at the coordinates of a stored cell replaces it.
     */
    RawRow with(Put put, Delete delete) {
      List<Cell> merged = new ArrayList<>(cells);
      if (put != null) {
        for (List<Cell> written : put.getFamilyCellMap().values()) {
          for (Cell cell : written) {
            merged.removeIf(stored -> !CellUtil.isDelete(stored)
              && CellUtil.matchingFamily(stored, cell) && CellUtil.matchingQualifier(stored, cell)
              && stored.getTimestamp() == cell.getTimestamp());
            merged.add(cell);
          }
        }
      }
      if (delete != null) {
        for (List<Cell> written : delete.getFamilyCellMap().values()) {
          merged.addAll(written);
        }
      }
      merged.sort(CellComparator.getInstance());
      return new RawRow(merged);
    }

    /** True if a tombstone of the row would hide a Put at the coordinates of {@code put}. */
    boolean masks(Cell put) {
      return tombstones.wouldShadow(put);
    }

    /** Every Put that no tombstone hides, the old versions of a column included. */
    List<Cell> unmaskedPuts() {
      List<Cell> puts = new ArrayList<>();
      for (Cell cell : cells) {
        if (!CellUtil.isDelete(cell) && !masks(cell)) {
          puts.add(cell);
        }
      }
      return puts;
    }

    /** What a read of the row returns: the newest Put of each column that no tombstone hides. */
    List<Cell> visibleCells() {
      List<Cell> visible = new ArrayList<>();
      Set<ColumnKey> seen = new HashSet<>();
      for (Cell cell : unmaskedPuts()) {
        if (seen.add(ColumnKey.of(cell))) {
          visible.add(cell);
        }
      }
      return visible;
    }
  }
}
