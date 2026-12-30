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
package org.apache.phoenix.hbase.index;

import static org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants.UPSERT_CF;
import static org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants.UPSERT_STATUS_CQ;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants.OperationStatusCode;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.regionserver.MiniBatchOperationInProgress;
import org.apache.hadoop.hbase.regionserver.OperationStatus;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.hadoop.hbase.wal.WALEdit;
import org.apache.phoenix.hbase.index.IndexRegionObserver.BatchMutateContext;
import org.apache.phoenix.hbase.index.util.ImmutableBytesPtr;
import org.apache.phoenix.replication.ReplicationLogGroup;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Unit tests for the active-side pre-image capture
 * ({@link IndexRegionObserver#capturePreImageCells}) and the synchronous ship
 * ({@link IndexRegionObserver#replicateMutations}) of a replicated batch in which some mutations
 * are not written: ones IndexRegionObserver has already completed itself, an ON DUPLICATE KEY no-op
 * (status SUCCESS with a result) or a Delete of a missing row (status SUCCESS, set by
 * applyPendingDeleteMutations), and ones HBase rejected. HBase writes a mutation's cells, and the
 * WAL edit a coprocessor set for it, only while the mutation is still pending (NOT_RUN). So the
 * pre-images must be in the WAL edit of a pending mutation and only for rows a pending mutation
 * writes, and the synchronous ship must carry what HBase writes.
 * <p>
 * HBase writes a pending SKIP_WAL mutation but leaves it and its WAL edit out of the WAL, keeping
 * that WAL edit in the batch. So the pre-images must be in the WAL edit of a pending mutation HBase
 * writes to the WAL or, when there is none, of the first pending mutation, for the synchronous ship
 * ({@link IndexRegionObserver#preImageSlot}).
 * <p>
 * Statuses are set as HBase sets them: NOT_RUN for pending mutations and SUCCESS for skipped ones
 * during preBatchMutate, which ends by recording the pending ones
 * ({@link IndexRegionObserver#recordWrittenMutations}); once the batch is written those read
 * SUCCESS too, as they do in postBatchMutateIndispensably where the ship runs.
 */
public class IndexRegionObserverSkippedMutationTest {

  private static final String TABLE = "T";
  private static final byte[] CF = Bytes.toBytes("0");
  private static final byte[] Q = Bytes.toBytes("c1");
  private static final byte[] R0 = Bytes.toBytes("r0");
  private static final byte[] R1 = Bytes.toBytes("r1");
  private static final byte[] R2 = Bytes.toBytes("r2");
  private static final byte[] R3 = Bytes.toBytes("r3");
  private static final long TS = 100L;
  // The WAL sequence id HBase stamps on the cells of the mutations it writes
  private static final long SEQ_ID = 42L;

  private final IndexRegionObserver iro = new IndexRegionObserver(TABLE, true);
  private final ReplicationLogGroup logGroup = mock(ReplicationLogGroup.class);
  private final RegionCoprocessorEnvironment env = mock(RegionCoprocessorEnvironment.class);
  private final HashMap<ImmutableBytesPtr, Pair<Put, Put>> dataRowStates = new HashMap<>();

  /** An upsert of the row. */
  private static Put upsert(byte[] row) {
    return new Put(row).addColumn(CF, Q, TS, Bytes.toBytes("new"));
  }

  /** An upsert of the row that HBase writes but not to the WAL. */
  private static Put upsertSkippingWal(byte[] row) {
    return upsert(row).setDurability(Durability.SKIP_WAL);
  }

  /** The row as the data table holds it before the batch. */
  private static Put existingRow(byte[] row) {
    return new Put(row).addColumn(CF, Q, TS - 10, Bytes.toBytes("old"));
  }

  /** A Delete of the row. */
  private static Delete delete(byte[] row) {
    return new Delete(row).addFamily(CF, TS);
  }

  /**
   * An ON DUPLICATE KEY upsert that IndexRegionObserver turned into a no-op; only its status, see
   * {@link #onDupNoOpStatus}, tells it from an upsert.
   */
  private static Put onDupNoOp(byte[] row) {
    return upsert(row);
  }

  /** The status addOnDupMutationsToBatch sets on an ON DUPLICATE KEY no-op. */
  private static OperationStatus onDupNoOpStatus(byte[] row) {
    byte[] notUpdated = Bytes.toBytes(0);
    Cell status =
      new KeyValue(row, Bytes.toBytes(UPSERT_CF), Bytes.toBytes(UPSERT_STATUS_CQ), 0, notUpdated);
    return new OperationStatus(OperationStatusCode.SUCCESS, Result.create(Arrays.asList(status)));
  }

  /** The status applyPendingDeleteMutations sets on a Delete of a missing row. */
  private static OperationStatus missingRowDeleteStatus() {
    return new OperationStatus(OperationStatusCode.SUCCESS);
  }

  /** The status HBase sets, before preBatchMutate, on a mutation of a family the table lacks. */
  private static OperationStatus rejectedStatus() {
    return new OperationStatus(OperationStatusCode.BAD_FAMILY, "column family does not exist");
  }

  /** A batch with the given mutations and statuses and no WAL edits yet. */
  private static MiniBatchOperationInProgress<Mutation> batchOf(Mutation[] mutations,
    OperationStatus[] statuses) {
    return new MiniBatchOperationInProgress<>(mutations, statuses, new WALEdit[mutations.length], 0,
      mutations.length, mutations.length);
  }

  /** Records the row's state before the batch (null if missing) and after it. */
  private void rowState(byte[] row, Put current, Put next) {
    dataRowStates.put(new ImmutableBytesPtr(row), new Pair<>(current, next));
  }

  private BatchMutateContext contextFor(MiniBatchOperationInProgress<Mutation> batch) {
    BatchMutateContext context = new BatchMutateContext();
    context.populateOriginalMutations(batch);
    context.setDataRowStates(dataRowStates);
    return context;
  }

  /**
   * What HBase does between preBatchMutate and postBatchMutateIndispensably: writes the pending
   * mutations, stamping their cells with the WAL sequence id, and marks them SUCCESS.
   */
  private static void writeBatch(MiniBatchOperationInProgress<Mutation> batch) throws IOException {
    for (int i = 0; i < batch.size(); i++) {
      if (isPending(batch, i)) {
        for (List<Cell> cells : batch.getOperation(i).getFamilyCellMap().values()) {
          for (Cell cell : cells) {
            PrivateCellUtil.setSequenceId(cell, SEQ_ID);
          }
        }
        batch.setOperationStatus(i, OperationStatus.SUCCESS);
      }
    }
  }

  private static boolean isPending(MiniBatchOperationInProgress<Mutation> batch, int i) {
    return batch.getOperationStatus(i).getOperationStatusCode() == OperationStatusCode.NOT_RUN;
  }

  /**
   * The coprocessor WAL edit cells HBase writes to the WAL: those of pending mutations that are not
   * SKIP_WAL (the table has the default durability).
   */
  private static List<Cell> walEditCellsWritten(MiniBatchOperationInProgress<Mutation> batch) {
    List<Cell> cells = new ArrayList<>();
    for (int i = 0; i < batch.size(); i++) {
      if (
        isPending(batch, i) && batch.getOperation(i).getDurability() != Durability.SKIP_WAL
          && batch.getWalEdit(i) != null
      ) {
        cells.addAll(batch.getWalEdit(i).getCells());
      }
    }
    return cells;
  }

  /** The coprocessor WAL edit cells of every mutation, written or not. */
  private static List<Cell> walEditCellsAll(MiniBatchOperationInProgress<Mutation> batch) {
    List<Cell> cells = new ArrayList<>();
    for (int i = 0; i < batch.size(); i++) {
      if (batch.getWalEdit(i) != null) {
        cells.addAll(batch.getWalEdit(i).getCells());
      }
    }
    return cells;
  }

  private static boolean isPreImage(Cell c) {
    return CellUtil.matchingFamily(c, WALEdit.METAFAMILY)
      && CellUtil.matchingQualifier(c, IndexRegionObserver.PRE_IMAGE_WAL_QUALIFIER);
  }

  private static List<Cell> preImagesOf(List<Cell> cells, byte[] row) {
    return cells.stream().filter(c -> isPreImage(c) && CellUtil.matchingRows(c, row))
      .collect(Collectors.toList());
  }

  private static List<Cell> cellsOfRows(List<Cell> cells, byte[]... rows) {
    return cells.stream()
      .filter(c -> Arrays.stream(rows).anyMatch(r -> CellUtil.matchingRows(c, r)))
      .collect(Collectors.toList());
  }

  private static String describe(Cell c) {
    return Bytes.toStringBinary(CellUtil.cloneRow(c)) + "/"
      + Bytes.toStringBinary(CellUtil.cloneFamily(c)) + ":"
      + Bytes.toStringBinary(CellUtil.cloneQualifier(c)) + "/" + c.getTimestamp() + "/"
      + c.getType() + "/seqId=" + c.getSequenceId() + "/value="
      + Bytes.toStringBinary(CellUtil.cloneValue(c));
  }

  private static List<String> describe(List<Cell> cells) {
    return cells.stream().map(IndexRegionObserverSkippedMutationTest::describe)
      .collect(Collectors.toList());
  }

  private static List<Cell> dataCells(Mutation m) {
    List<Cell> cells = new ArrayList<>();
    for (List<Cell> familyCells : m.getFamilyCellMap().values()) {
      cells.addAll(familyCells);
    }
    return cells;
  }

  /** Asserts the cells hold exactly one pre-image for the row, encoding the given prior state. */
  private static void assertOnePreImage(String where, List<Cell> cells, byte[] row, Put prior)
    throws IOException {
    List<Cell> preImages = preImagesOf(cells, row);
    assertEquals("pre-images of " + Bytes.toString(row) + " " + where + ": " + describe(preImages),
      1, preImages.size());
    assertArrayEquals(IndexRegionObserver.encodePreImage(prior),
      CellUtil.cloneValue(preImages.get(0)));
  }

  /** The cells and commit id of the single append to the log group. */
  @SuppressWarnings("unchecked")
  private Pair<List<Cell>, Long> shipped() throws IOException {
    ArgumentCaptor<Long> commitId = ArgumentCaptor.forClass(Long.class);
    ArgumentCaptor<List<Cell>> cells = ArgumentCaptor.forClass(List.class);
    verify(logGroup).append(eq(TABLE), commitId.capture(), cells.capture(), anyMap());
    verify(logGroup).sync();
    return new Pair<>(cells.getValue(), commitId.getValue());
  }

  // ---- capturePreImageCells ----

  /** The first mutation is a Delete of a missing row: the Put's pre-image must be written. */
  @Test
  public void testPreImageWrittenWhenFirstMutationIsSkippedDelete() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { delete(R0), upsert(R1) },
        new OperationStatus[] { missingRowDeleteStatus(), OperationStatus.NOT_RUN });
    rowState(R0, null, null);
    rowState(R1, existingRow(R1), upsert(R1));

    iro.capturePreImageCells(batch, contextFor(batch));

    assertOnePreImage("in the WAL edits HBase writes", walEditCellsWritten(batch), R1,
      existingRow(R1));
    assertEquals("pre-images of r1 in all WAL edits", 1,
      preImagesOf(walEditCellsAll(batch), R1).size());
  }

  /** The first mutation is an ON DUPLICATE KEY no-op: the Put's pre-image must be written. */
  @Test
  public void testPreImageWrittenWhenFirstMutationIsOnDupNoOp() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { onDupNoOp(R0), upsert(R1) },
        new OperationStatus[] { onDupNoOpStatus(R0), OperationStatus.NOT_RUN });
    rowState(R0, existingRow(R0), existingRow(R0));
    rowState(R1, existingRow(R1), upsert(R1));

    iro.capturePreImageCells(batch, contextFor(batch));

    assertOnePreImage("in the WAL edits HBase writes", walEditCellsWritten(batch), R1,
      existingRow(R1));
    assertEquals("pre-images of r1 in all WAL edits", 1,
      preImagesOf(walEditCellsAll(batch), R1).size());
  }

  /** A Delete of a missing row after the first mutation: its row must get no pre-image. */
  @Test
  public void testNoPreImageForSkippedDeleteLaterInBatch() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { upsert(R0), delete(R1) },
        new OperationStatus[] { OperationStatus.NOT_RUN, missingRowDeleteStatus() });
    rowState(R0, existingRow(R0), upsert(R0));
    rowState(R1, null, null);

    iro.capturePreImageCells(batch, contextFor(batch));

    assertEquals("pre-images of r1, which no written mutation touches", Collections.emptyList(),
      describe(preImagesOf(walEditCellsAll(batch), R1)));
    assertOnePreImage("in the WAL edits HBase writes", walEditCellsWritten(batch), R0,
      existingRow(R0));
  }

  /** Every mutation skipped: no pre-image is written. */
  @Test
  public void testNoPreImageWhenAllMutationsSkipped() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { delete(R0), onDupNoOp(R1) },
        new OperationStatus[] { missingRowDeleteStatus(), onDupNoOpStatus(R1) });
    rowState(R0, null, null);
    rowState(R1, existingRow(R1), existingRow(R1));

    iro.capturePreImageCells(batch, contextFor(batch));

    assertEquals("WAL edit cells", Collections.emptyList(), describe(walEditCellsAll(batch)));
  }

  /** The first mutation is SKIP_WAL: the pre-images must be written to the WAL. */
  @Test
  public void testPreImageWrittenWhenFirstMutationSkipsWal() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { upsertSkippingWal(R0), upsert(R1) },
        new OperationStatus[] { OperationStatus.NOT_RUN, OperationStatus.NOT_RUN });
    rowState(R0, existingRow(R0), upsert(R0));
    rowState(R1, existingRow(R1), upsert(R1));

    iro.capturePreImageCells(batch, contextFor(batch));

    assertOnePreImage("in the WAL edits HBase writes", walEditCellsWritten(batch), R1,
      existingRow(R1));
    assertOnePreImage("in all WAL edits", walEditCellsAll(batch), R0, existingRow(R0));
    assertOnePreImage("in all WAL edits", walEditCellsAll(batch), R1, existingRow(R1));
  }

  /**
   * Every pending mutation is SKIP_WAL: the pre-images must be in the WAL edit of the first pending
   * one, which HBase keeps in the batch for the synchronous ship.
   */
  @Test
  public void testPreImagesOnFirstPendingMutationWhenAllSkipWal() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { delete(R0), upsertSkippingWal(R1), upsertSkippingWal(R2) },
        new OperationStatus[] { missingRowDeleteStatus(), OperationStatus.NOT_RUN,
          OperationStatus.NOT_RUN });
    rowState(R0, null, null);
    rowState(R1, existingRow(R1), upsert(R1));
    rowState(R2, null, upsert(R2));

    iro.capturePreImageCells(batch, contextFor(batch));

    List<Cell> preImages = Arrays.asList(IndexRegionObserver.buildPreImageCell(R1, existingRow(R1)),
      IndexRegionObserver.buildPreImageCell(R2, null));
    assertEquals(describe(preImages), describe(walEditCellsAll(batch)));
    assertNull(batch.getWalEdit(0));
    assertNull(batch.getWalEdit(2));
  }

  // ---- replicateMutations ----

  /**
   * Skipped mutations at the start and in the middle of the batch: the ship carries no cell of
   * theirs, carries one pre-image per written row, and takes its commit id from a written cell.
   */
  @Test
  public void testShipCarriesOnlyWrittenMutations() throws Exception {
    Put upsert1 = upsert(R1);
    Put upsert3 = upsert(R3);
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { delete(R0), upsert1, onDupNoOp(R2), upsert3 },
        new OperationStatus[] { missingRowDeleteStatus(), OperationStatus.NOT_RUN,
          onDupNoOpStatus(R2), OperationStatus.NOT_RUN });
    rowState(R0, null, null);
    rowState(R1, existingRow(R1), upsert(R1));
    rowState(R2, existingRow(R2), existingRow(R2));
    rowState(R3, null, upsert(R3));
    BatchMutateContext context = contextFor(batch);

    iro.capturePreImageCells(batch, context);
    IndexRegionObserver.recordWrittenMutations(batch, context);
    writeBatch(batch);
    iro.replicateMutations(env, logGroup, batch, context);

    Pair<List<Cell>, Long> shipped = shipped();
    List<Cell> cells = shipped.getFirst();
    assertEquals("shipped cells of the skipped mutations (r0, r2)", Collections.emptyList(),
      describe(cellsOfRows(cells, R0, R2)));
    assertTrue("data cells of r1 shipped: " + describe(cells),
      cells.containsAll(dataCells(upsert1)));
    assertTrue("data cells of r3 shipped: " + describe(cells),
      cells.containsAll(dataCells(upsert3)));
    assertOnePreImage("shipped", cells, R1, existingRow(R1));
    assertOnePreImage("shipped", cells, R3, null);
    assertFalse("first shipped cell is a data cell: " + describe(cells), isPreImage(cells.get(0)));
    assertEquals("commit id", SEQ_ID, (long) shipped.getSecond());
  }

  /**
   * A batch that captures no pre-images, as on a table without an index, with a mutation HBase
   * rejected and an ON DUPLICATE KEY no-op: the ship carries only the written mutation and takes
   * its commit id from it.
   */
  @Test
  public void testShipCarriesOnlyWrittenMutationsWithoutPreImages() throws Exception {
    Put upsert2 = upsert(R2);
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { upsert(R0), onDupNoOp(R1), upsert2 },
        new OperationStatus[] { rejectedStatus(), onDupNoOpStatus(R1), OperationStatus.NOT_RUN });
    BatchMutateContext context = contextFor(batch);

    IndexRegionObserver.recordWrittenMutations(batch, context);
    writeBatch(batch);
    iro.replicateMutations(env, logGroup, batch, context);

    Pair<List<Cell>, Long> shipped = shipped();
    assertEquals(describe(dataCells(upsert2)), describe(shipped.getFirst()));
    assertEquals("commit id", SEQ_ID, (long) shipped.getSecond());
  }

  /**
   * No skipped mutation: the pre-images are in the first mutation's WAL edit and the ship carries
   * the data cells in batch order followed by the pre-images.
   */
  @Test
  public void testNoSkippedMutation() throws Exception {
    Put upsert0 = upsert(R0);
    Put upsert1 = upsert(R1);
    Delete delete2 = delete(R2);
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { upsert0, upsert1, delete2 }, new OperationStatus[] {
        OperationStatus.NOT_RUN, OperationStatus.NOT_RUN, OperationStatus.NOT_RUN });
    rowState(R0, existingRow(R0), upsert(R0));
    rowState(R1, null, upsert(R1));
    rowState(R2, existingRow(R2), null);
    BatchMutateContext context = contextFor(batch);

    iro.capturePreImageCells(batch, context);
    IndexRegionObserver.recordWrittenMutations(batch, context);

    List<Cell> preImages = Arrays.asList(IndexRegionObserver.buildPreImageCell(R0, existingRow(R0)),
      IndexRegionObserver.buildPreImageCell(R1, null),
      IndexRegionObserver.buildPreImageCell(R2, existingRow(R2)));
    assertEquals(describe(preImages), describe(new ArrayList<>(batch.getWalEdit(0).getCells())));
    assertNull(batch.getWalEdit(1));
    assertNull(batch.getWalEdit(2));

    writeBatch(batch);
    iro.replicateMutations(env, logGroup, batch, context);

    List<Cell> expected = new ArrayList<>();
    expected.addAll(dataCells(upsert0));
    expected.addAll(dataCells(upsert1));
    expected.addAll(dataCells(delete2));
    expected.addAll(preImages);
    Pair<List<Cell>, Long> shipped = shipped();
    assertEquals(describe(expected), describe(shipped.getFirst()));
    assertEquals("commit id", SEQ_ID, (long) shipped.getSecond());
  }

  /** Every mutation skipped: nothing is shipped. */
  @Test
  public void testNothingShippedWhenAllMutationsSkipped() throws Exception {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { delete(R0), onDupNoOp(R1) },
        new OperationStatus[] { missingRowDeleteStatus(), onDupNoOpStatus(R1) });
    rowState(R0, null, null);
    rowState(R1, existingRow(R1), existingRow(R1));
    BatchMutateContext context = contextFor(batch);

    iro.capturePreImageCells(batch, context);
    IndexRegionObserver.recordWrittenMutations(batch, context);
    writeBatch(batch);
    iro.replicateMutations(env, logGroup, batch, context);

    verifyNoInteractions(logGroup);
  }

  /**
   * The first mutation is SKIP_WAL: the ship carries the data cells of both mutations in batch
   * order followed by one pre-image per row, and takes its commit id from a written cell.
   */
  @Test
  public void testShipCarriesPreImagesWhenFirstMutationSkipsWal() throws Exception {
    Put upsert0 = upsertSkippingWal(R0);
    Put upsert1 = upsert(R1);
    MiniBatchOperationInProgress<Mutation> batch = batchOf(new Mutation[] { upsert0, upsert1 },
      new OperationStatus[] { OperationStatus.NOT_RUN, OperationStatus.NOT_RUN });
    rowState(R0, existingRow(R0), upsert(R0));
    rowState(R1, null, upsert(R1));
    BatchMutateContext context = contextFor(batch);

    iro.capturePreImageCells(batch, context);
    IndexRegionObserver.recordWrittenMutations(batch, context);
    writeBatch(batch);
    iro.replicateMutations(env, logGroup, batch, context);

    List<Cell> expected = new ArrayList<>();
    expected.addAll(dataCells(upsert0));
    expected.addAll(dataCells(upsert1));
    expected.add(IndexRegionObserver.buildPreImageCell(R0, existingRow(R0)));
    expected.add(IndexRegionObserver.buildPreImageCell(R1, null));
    Pair<List<Cell>, Long> shipped = shipped();
    assertEquals(describe(expected), describe(shipped.getFirst()));
    assertEquals("commit id", SEQ_ID, (long) shipped.getSecond());
  }

  // ---- preImageSlot ----

  /**
   * On a SKIP_WAL table a mutation of the default durability skips the WAL too: the slot is the
   * first written mutation whose own durability writes the WAL.
   */
  @Test
  public void testPreImageSlotOnSkipWalTable() {
    MiniBatchOperationInProgress<Mutation> batch =
      batchOf(new Mutation[] { upsert(R0), upsert(R1).setDurability(Durability.SYNC_WAL) },
        new OperationStatus[] { OperationStatus.NOT_RUN, OperationStatus.NOT_RUN });
    BitSet written = new BitSet();
    written.set(0, 2);

    assertEquals("on a SKIP_WAL table", 1,
      IndexRegionObserver.preImageSlot(batch, written, Durability.SKIP_WAL));
    assertEquals("on a table of the default durability", 0,
      IndexRegionObserver.preImageSlot(batch, written, Durability.USE_DEFAULT));
  }
}
