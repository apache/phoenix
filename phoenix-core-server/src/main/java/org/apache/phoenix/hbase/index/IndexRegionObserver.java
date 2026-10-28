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

import static org.apache.hadoop.hbase.HConstants.OperationStatusCode.SUCCESS;
import static org.apache.phoenix.coprocessor.IndexRebuildRegionScanner.applyNew;
import static org.apache.phoenix.coprocessor.IndexRebuildRegionScanner.removeColumn;
import static org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants.UPSERT_CF;
import static org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants.UPSERT_STATUS_CQ;
import static org.apache.phoenix.hbase.index.util.IndexManagementUtil.rethrowIndexingException;
import static org.apache.phoenix.index.PhoenixIndexBuilderHelper.ATOMIC_OP_ATTRIB;
import static org.apache.phoenix.index.PhoenixIndexBuilderHelper.RETURN_RESULT;
import static org.apache.phoenix.util.ByteUtil.EMPTY_BYTE_ARRAY;

import com.google.protobuf.ByteString;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.CoprocessorEnvironment;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.NotServingRegionException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionReplicaUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RegionObserver;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.MiniBatchOperationInProgress;
import org.apache.hadoop.hbase.regionserver.OperationStatus;
import org.apache.hadoop.hbase.regionserver.Region;
import org.apache.hadoop.hbase.regionserver.RegionScanner;
import org.apache.hadoop.hbase.regionserver.ScanOptions;
import org.apache.hadoop.hbase.regionserver.ScanType;
import org.apache.hadoop.hbase.regionserver.Store;
import org.apache.hadoop.hbase.regionserver.StoreFile;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionLifeCycleTracker;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionRequest;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.hadoop.hbase.wal.WALEdit;
import org.apache.hadoop.hbase.wal.WALKey;
import org.apache.hadoop.io.WritableUtils;
import org.apache.phoenix.cache.VectorCentroidCache;
import org.apache.phoenix.compile.ScanRanges;
import org.apache.phoenix.coprocessor.DelegateRegionCoprocessorEnvironment;
import org.apache.phoenix.coprocessor.ServerScanUtil;
import org.apache.phoenix.coprocessor.generated.IndexMutationsProtos;
import org.apache.phoenix.coprocessor.generated.PTableProtos;
import org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants;
import org.apache.phoenix.exception.DataExceedsCapacityException;
import org.apache.phoenix.exception.MutationBlockedIOException;
import org.apache.phoenix.execute.MutationState;
import org.apache.phoenix.expression.CaseExpression;
import org.apache.phoenix.expression.Expression;
import org.apache.phoenix.expression.ExpressionType;
import org.apache.phoenix.expression.KeyValueColumnExpression;
import org.apache.phoenix.expression.visitor.ExpressionVisitor;
import org.apache.phoenix.expression.visitor.StatelessTraverseAllExpressionVisitor;
import org.apache.phoenix.filter.PagingFilter;
import org.apache.phoenix.filter.SkipScanFilter;
import org.apache.phoenix.hbase.index.LockManager.RowLock;
import org.apache.phoenix.hbase.index.builder.FatalIndexBuildingFailureException;
import org.apache.phoenix.hbase.index.builder.IndexBuildManager;
import org.apache.phoenix.hbase.index.builder.IndexBuilder;
import org.apache.phoenix.hbase.index.covered.IndexMetaData;
import org.apache.phoenix.hbase.index.covered.update.ColumnReference;
import org.apache.phoenix.hbase.index.hnsw.HnswSegmentStore;
import org.apache.phoenix.hbase.index.metrics.MetricsIndexerSource;
import org.apache.phoenix.hbase.index.metrics.MetricsIndexerSourceFactory;
import org.apache.phoenix.hbase.index.table.HTableInterfaceReference;
import org.apache.phoenix.hbase.index.util.GenericKeyValueBuilder;
import org.apache.phoenix.hbase.index.util.ImmutableBytesPtr;
import org.apache.phoenix.hbase.index.vector.HnswCandidateProbe;
import org.apache.phoenix.hbase.index.vector.HnswIndexManager;
import org.apache.phoenix.hbase.index.vector.VectorIndexManager;
import org.apache.phoenix.hbase.index.write.IndexWriter;
import org.apache.phoenix.hbase.index.write.LazyParallelWriterIndexCommitter;
import org.apache.phoenix.index.IndexMaintainer;
import org.apache.phoenix.index.PhoenixIndexBuilderHelper;
import org.apache.phoenix.index.PhoenixIndexMetaData;
import org.apache.phoenix.index.vector.CentroidManager;
import org.apache.phoenix.index.vector.ScorecardAccumulator;
import org.apache.phoenix.jdbc.HAGroupStoreManager;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.query.QueryServicesOptions;
import org.apache.phoenix.schema.CompiledConditionalTTLExpression;
import org.apache.phoenix.schema.CompiledTTLExpression;
import org.apache.phoenix.schema.LiteralTTLExpression;
import org.apache.phoenix.schema.PColumn;
import org.apache.phoenix.schema.PRow;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableImpl;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.TTLExpressionFactory;
import org.apache.phoenix.schema.VectorIndexType;
import org.apache.phoenix.schema.transform.TransformMaintainer;
import org.apache.phoenix.schema.tuple.MultiKeyValueTuple;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PVarbinary;
import org.apache.phoenix.trace.PhoenixTracing;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.ClientUtil;
import org.apache.phoenix.util.EncodedColumnsUtil;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.IndexUtil;
import org.apache.phoenix.util.MutationUtil;
import org.apache.phoenix.util.PhoenixKeyValueUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.apache.phoenix.util.ServerIndexUtil;
import org.apache.phoenix.util.ServerUtil.ConnectionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.xerial.snappy.Snappy;

import org.apache.phoenix.thirdparty.com.google.common.collect.ArrayListMultimap;
import org.apache.phoenix.thirdparty.com.google.common.collect.ListMultimap;
import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;
import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;
import org.apache.phoenix.thirdparty.com.google.common.collect.Sets;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;

/**
 * Do all the work of managing index updates from a single coprocessor. All Puts/Delets are passed
 * to an {@link IndexBuilder} to determine the actual updates to make. We don't need to implement
 * {@link #postPut(ObserverContext, Put, WALEdit, Durability)} and
 * {@link #postDelete(ObserverContext, Delete, WALEdit, Durability)} hooks because Phoenix always
 * does batch mutations.
 * <p>
 */
public class IndexRegionObserver implements RegionCoprocessor, RegionObserver {

  private static final Logger LOG = LoggerFactory.getLogger(IndexRegionObserver.class);
  private static final OperationStatus IGNORE = new OperationStatus(SUCCESS);
  private static final OperationStatus NOWRITE = new OperationStatus(SUCCESS);
  public static final String PHOENIX_APPEND_METADATA_TO_WAL = "phoenix.append.metadata.to.wal";
  public static final boolean DEFAULT_PHOENIX_APPEND_METADATA_TO_WAL = false;
  public static final String PHOENIX_INDEX_CDC_CONSUMER_ENABLED =
    "phoenix.index.cdc.consumer.enabled";
  public static final boolean DEFAULT_PHOENIX_INDEX_CDC_CONSUMER_ENABLED = true;
  public static final String PHOENIX_INDEX_CDC_MUTATIONS_COMPRESS_ENABLED =
    "phoenix.index.cdc.mutations.compress.enabled";
  public static final boolean DEFAULT_PHOENIX_INDEX_CDC_MUTATIONS_COMPRESS_ENABLED = false;
  /**
   * Controls which approach is used for implementing eventually consistent global secondary indexes
   * via the {@link IndexCDCConsumer}.
   * <p>
   * <b>Approach 1: Serialized mutations (value = true)</b>
   * </p>
   * <p>
   * During {@code preBatchMutate}, {@link IndexRegionObserver} generates index mutations for each
   * data table mutation and serializes them into a Protobuf {@code IndexMutations} message. This
   * serialized payload is written as a column value in the CDC index table row alongside the CDC
   * event. The {@link IndexCDCConsumer} later reads these pre-computed mutations from the CDC
   * index, deserializes them, and applies them directly to the index table(s). In this approach,
   * the consumer does not need to understand index structure or re-derive mutations — it simply
   * replays what was already computed on the write path. The trade-off is increased CDC index row
   * size due to the serialized mutation payload, and additional write IO on the CDC index table.
   * </p>
   * <p>
   * <b>Approach 2: Generated mutations from data row states (default, value = false)</b>
   * </p>
   * <p>
   * During {@code preBatchMutate}, {@link IndexRegionObserver} writes only a lightweight CDC index
   * entry without serialized index mutations. Instead, the CDC event is created with the
   * {@code DATA_ROW_STATE} scope. When the {@link IndexCDCConsumer} processes these events, it
   * reads the CDC index rows which trigger a server-side scan of the data table (via
   * {@code CDCGlobalIndexRegionScanner}) to reconstruct the before-image
   * ({@code currentDataRowState}) and after-image ({@code nextDataRowState}) of the data row at the
   * change timestamp. These raw row states are returned as a Protobuf {@code DataRowStates}
   * message. The consumer then feeds these states into {@code generateIndexMutationsForRow()} — the
   * same core utility used by {@link IndexRegionObserver#prepareIndexMutations} on the write path —
   * to derive index mutations at consume time. This approach keeps CDC index rows small, avoids
   * additional write IO, and generates mutations based on the current index definition, but
   * requires an additional data table read per CDC event and is sensitive to data visibility
   * timing. Make sure max lookback age is long enough to retain before and after images of the row.
   * </p>
   * <p>
   * <b>When to use which approach:</b>
   * </p>
   * <ul>
   * <li>Use <b>Approach 2</b> (serialize = false, default) to minimize write IO: no serialized
   * mutations are written to the CDC index, keeping CDC index rows small and write latency uniform.
   * The trade-off is higher read IO at consume time — the consumer performs an additional data
   * table point-lookup with a raw scan per CDC event to reconstruct row states.</li>
   * <li>Use <b>Approach 1</b> (serialize = true) to minimize read IO: the consumer reads
   * pre-computed mutations from the CDC index and applies them directly, with no data table scan
   * required at consume time. The trade-off is higher write IO — serialized index mutations are
   * written alongside each CDC index entry, increasing CDC index row size and write-path latency.
   * Although CDC index is expected to have TTL same as the data table max lookback age.</li>
   * </ul>
   */
  public static final String PHOENIX_INDEX_CDC_MUTATION_SERIALIZE =
    "phoenix.index.cdc.mutation.serialize";
  public static final boolean DEFAULT_PHOENIX_INDEX_CDC_MUTATION_SERIALIZE = false;

  /**
   * Class to represent pending data table rows
   */
  private class PendingRow {
    private int count;
    private boolean usable;
    private ImmutableBytesPtr rowKey;
    // The batch that the next batch on this row chains behind, or null to read the row from disk.
    // It is only changed while holding the row lock
    private BatchMutateContext lastContext;

    PendingRow(ImmutableBytesPtr rowKey, BatchMutateContext context) {
      count = 1;
      usable = true;
      lastContext = context;
      this.rowKey = rowKey;
    }

    /**
     * Adds a batch to this row and returns true, or returns false if this row has been removed from
     * the pending rows. The caller must hold the row lock.
     */
    public boolean add() {
      synchronized (this) {
        if (!usable) {
          return false;
        }
        count++;
        return true;
      }
    }

    public BatchMutateContext getLastContext() {
      synchronized (this) {
        return lastContext;
      }
    }

    public void setLastContext(BatchMutateContext context) {
      synchronized (this) {
        lastContext = context;
      }
    }

    public void remove() {
      synchronized (this) {
        count--;
        if (count == 0) {
          pendingRows.remove(rowKey);
          usable = false;
        }
      }
    }

    /**
     * Removes a batch that is releasing this row without updating it. The batch it was chained
     * behind becomes the last context again. The caller must hold the row lock.
     */
    public void removeAndRestorePrevCtx(BatchMutateContext context,
      BatchMutateContext prevContext) {
      synchronized (this) {
        if (lastContext == context) {
          lastContext = prevContext;
        }
        remove();
      }
    }

    public int getCount() {
      return count;
    }

  }

  private static boolean ignoreIndexRebuildForTesting = false;
  private static boolean failPreIndexUpdatesForTesting = false;
  private static boolean failPostIndexUpdatesForTesting = false;
  private static boolean failDataTableUpdatesForTesting = false;
  private static boolean ignoreWritingDeleteColumnsToIndex = false;

  public static void setIgnoreIndexRebuildForTesting(boolean ignore) {
    ignoreIndexRebuildForTesting = ignore;
  }

  public static void setFailPreIndexUpdatesForTesting(boolean fail) {
    failPreIndexUpdatesForTesting = fail;
  }

  public static void setFailPostIndexUpdatesForTesting(boolean fail) {
    failPostIndexUpdatesForTesting = fail;
  }

  public static void setFailDataTableUpdatesForTesting(boolean fail) {
    failDataTableUpdatesForTesting = fail;
  }

  public static void setIgnoreWritingDeleteColumnsToIndex(boolean ignore) {
    ignoreWritingDeleteColumnsToIndex = ignore;
  }

  public enum BatchMutatePhase {
    INIT,
    PRE,
    POST,
    FAILED
  }

  // Hack to get around not being able to save any state between
  // coprocessor calls. TODO: remove after HBASE-18127 when available

  /*
   * The concurrent batch of mutations is a set such that every pair of batches in this set has at
   * least one common row. Since a BatchMutateContext object of a batch is modified only after the
   * row locks for all the rows that are mutated by this batch are acquired, there can be only one
   * thread can acquire the locks for its batch and safely access all the batch contexts in the set
   * of concurrent batches. Because of this, we do not read atomic variables or additional locks to
   * serialize the access to the BatchMutateContext objects.
   */
  public static class BatchMutateContext {
    private volatile BatchMutatePhase currentPhase = BatchMutatePhase.INIT;
    // The max of reference counts on the pending rows of this batch at the time this
    // batch arrives.
    private int maxPendingRowCount = 0;
    private final int clientVersion;
    // The collection of index mutations that will be applied before the data table mutations.
    // The empty column (i.e. the verified column) will have the value false ("unverified")
    // on these mutations.
    private ListMultimap<HTableInterfaceReference, Mutation> preIndexUpdates;
    // The collection of index mutations that will be applied after the data table mutations.
    // The empty column (i.e. the verified column) will have the value true ("verified")
    // on the put mutations.
    private ListMultimap<HTableInterfaceReference, Mutation> postIndexUpdates;
    // The collection of candidate index mutations that will be applied after the data table
    // mutations.
    private ListMultimap<HTableInterfaceReference, Pair<Mutation, byte[]>> indexUpdates;
    // Map of data table row key to IndexMutations bytes
    // containing pre-index mutations for eventually consistent indexes
    // (index mutations with UNVERIFIED Puts only, no Deletes)
    private Map<ImmutableBytesPtr, byte[]> cdcPreMutationsBytes;
    // Map of data table row key to IndexMutations bytes
    // containing post-index mutations for eventually consistent indexes
    // (index mutations with VERIFIED Puts for covered,
    // no Put mutations for uncovered, and Deletes if needed)
    private Map<ImmutableBytesPtr, byte[]> cdcPostMutationsBytes;
    private List<RowLock> rowLocks =
      Lists.newArrayListWithExpectedSize(QueryServicesOptions.DEFAULT_MUTATE_BATCH_SIZE);
    // TreeSet to improve locking efficiency and avoid deadlock (PHOENIX-6871 and HBASE-17924)
    private Set<ImmutableBytesPtr> rowsToLock = new TreeSet<>();
    // The current and next states of the data rows corresponding to the pending mutations
    private HashMap<ImmutableBytesPtr, Pair<Put, Put>> dataRowStates;
    // Vector index scorecard deltas of this batch. They go to the accumulator after a success.
    private Map<ScorecardAccumulator.Key, long[]> scorecardDeltas;
    // Batch timestamp of the scorecard deltas. A scorecard recount fences deltas by this time.
    private long scorecardTimestamp;
    // The graph changes of this batch. The batch applies them only after a successful commit
    private final List<Runnable> vectorIndexUpdates = new ArrayList<>();
    // The HNSW index managers of this batch, by logical index name. The batch gets them before
    // Phoenix takes its row locks
    private final Map<String, VectorIndexManager> hnswManagers = new HashMap<>();
    // A time before the timestamp of this batch, if the batch changes an HNSW graph
    private Long hnswBatchStart;
    // For each row, the pending batch this batch was chained behind. Rows read from disk have no
    // entry
    private HashMap<ImmutableBytesPtr, BatchMutateContext> lastConcurrentBatchContext = null;
    // True if the rows of this batch have been added to pendingRows
    private boolean addedToPendingRows = false;
    // The latches of the threads waiting for this batch to complete
    private List<CountDownLatch> waitList = null;
    private Map<ImmutableBytesPtr, MultiMutation> multiMutationMap;
    // store current cells into a map where the key is ColumnReference of the column family and
    // column qualifier, and value is a pair of cell and a boolean. The value of the boolean
    // will be true if the expression is CaseExpression and Else-clause is evaluated to be
    // true, will be null if there is no expression on this column, otherwise false
    // This is only initialized for single row atomic mutation.
    private Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap;
    // store old row cells into a map for OLD_ROW return result. This preserves the original
    // state of the row before any conditional updates are applied.
    private Map<ColumnReference, Pair<Cell, Boolean>> oldRowColumnCellExprMap;
    // list containing the original mutations from the MiniBatchOperationInProgress. Contains
    // any annotations we were sent by the client, and can be used in hooks that don't get
    // passed MiniBatchOperationInProgress, like preWALAppend()
    private List<Mutation> originalMutations;
    private boolean hasAtomic;
    private boolean hasRowDelete;
    // Has uncovered global indexes which are not CDC Indexes
    private boolean hasUncoveredIndex;
    private boolean hasGlobalIndex; // Covered global index
    private boolean hasLocalIndex;
    private boolean hasTransform;
    private boolean returnResult;
    private boolean returnOldRow;
    private boolean immutableRows;
    // The deserialized CompiledTTLExpression for this batch, or null when no _TTL attribute was
    // set. LiteralTTLExpression for a view with literal TTL; CompiledConditionalTTLExpression for
    // a conditional TTL table. Populated once by extractTTLKindForInternalScan before
    // identifyMutationTypes runs. Consumers gate on the concrete instance type via the
    // hasLiteralTTL() / hasConditionalTTL() methods.
    private CompiledTTLExpression ttlExpressionForBatch;
    // The empty-column CF/CQ threaded by the client (ScanUtil.annotateMutationWithLiteralTTL) for
    // any table/view with an effective literal TTL — the single source that lets the internal
    // current-row scan mask, for the secondary-index and no-index (atomic / ON DUPLICATE KEY /
    // returnResult / row-delete) paths alike. Null when no literal TTL applies. Unlike the _TTL
    // attribute these are left on the mutations (they are inert on the write path).
    private byte[] emptyCFForInternalScan;
    private byte[] emptyCQForInternalScan;
    // Whether the table/view uses strict TTL, captured (via isStrictTTLEnabled) alongside the other
    // internal-scan attributes so getCurrentRowStates masks exactly like a client read: a
    // non-strict table is never masked. Defaults to strict, matching isStrictTTLEnabled's default.
    private boolean hasStrictTTL = PTable.DEFAULT_IS_STRICT_TTL;

    public boolean hasLiteralTTL() {
      return ttlExpressionForBatch instanceof LiteralTTLExpression;
    }

    public boolean hasConditionalTTL() {
      return ttlExpressionForBatch instanceof CompiledConditionalTTLExpression;
    }

    public boolean hasStrictTTL() {
      return hasStrictTTL;
    }

    public boolean hasStrictConditionalTTL() {
      return hasConditionalTTL() && hasStrictTTL();
    }

    public BatchMutateContext() {
      this.clientVersion = 0;
    }

    public BatchMutateContext(int clientVersion) {
      this.clientVersion = clientVersion;
    }

    public void populateOriginalMutations(MiniBatchOperationInProgress<Mutation> miniBatchOp) {
      originalMutations = new ArrayList<Mutation>(miniBatchOp.size());
      for (int k = 0; k < miniBatchOp.size(); k++) {
        originalMutations.add(miniBatchOp.getOperation(k));
      }
    }

    public List<Mutation> getOriginalMutations() {
      return originalMutations;
    }

    public BatchMutatePhase getCurrentPhase() {
      return currentPhase;
    }

    public Put getNextDataRowState(ImmutableBytesPtr rowKeyPtr) {
      Pair<Put, Put> rowState = dataRowStates.get(rowKeyPtr);
      if (rowState != null) {
        return rowState.getSecond();
      }
      return null;
    }

    public CountDownLatch getCountDownLatch() {
      synchronized (this) {
        if (currentPhase != BatchMutatePhase.PRE) {
          return null;
        }
        if (waitList == null) {
          waitList = new ArrayList<>();
        }
        CountDownLatch countDownLatch = new CountDownLatch(1);
        waitList.add(countDownLatch);
        return countDownLatch;
      }
    }

    public void countDownAllLatches() {
      synchronized (this) {
        if (waitList != null) {
          for (CountDownLatch countDownLatch : waitList) {
            countDownLatch.countDown();
          }
        }
      }
    }

    public int getMaxPendingRowCount() {
      return maxPendingRowCount;
    }
  }

  private ThreadLocal<BatchMutateContext> batchMutateContext =
    new ThreadLocal<BatchMutateContext>();

  /**
   * Configuration key for if the indexer should check the version of HBase is running. Generally,
   * you only want to ignore this for testing or for custom versions of HBase.
   */
  public static final String CHECK_VERSION_CONF_KEY = "com.saleforce.hbase.index.checkversion";

  public static final String INDEX_LAZY_POST_BATCH_WRITE =
    "org.apache.hadoop.hbase.index.lazy.post_batch.write";
  private static final boolean INDEX_LAZY_POST_BATCH_WRITE_DEFAULT = false;

  private static final String INDEXER_INDEX_WRITE_SLOW_THRESHOLD_KEY =
    "phoenix.indexer.slow.post.batch.mutate.threshold";
  private static final long INDEXER_INDEX_WRITE_SLOW_THRESHOLD_DEFAULT = 3_000;
  private static final String INDEXER_PRE_INCREMENT_SLOW_THRESHOLD_KEY =
    "phoenix.indexer.slow.pre.increment";
  private static final long INDEXER_PRE_INCREMENT_SLOW_THRESHOLD_DEFAULT = 3_000;

  // Index writers get invoked before and after data table updates
  protected IndexWriter preWriter;
  protected IndexWriter postWriter;

  protected IndexBuildManager builder;
  private LockManager lockManager;

  // The collection of pending data table rows
  private Map<ImmutableBytesPtr, PendingRow> pendingRows = new ConcurrentHashMap<>();

  private MetricsIndexerSource metricSource;

  private boolean stopped;
  private boolean disabled;
  private long slowIndexPrepareThreshold;
  private long slowPreIncrementThreshold;
  private int rowLockWaitDuration;
  private int concurrentMutationWaitDuration;
  private String dataTableName;
  private boolean shouldWALAppend = DEFAULT_PHOENIX_APPEND_METADATA_TO_WAL;
  private boolean indexCDCConsumerEnabled = DEFAULT_PHOENIX_INDEX_CDC_CONSUMER_ENABLED;
  private boolean compressCDCMutations = DEFAULT_PHOENIX_INDEX_CDC_MUTATIONS_COMPRESS_ENABLED;
  private boolean serializeCDCMutations = DEFAULT_PHOENIX_INDEX_CDC_MUTATION_SERIALIZE;
  private boolean isNamespaceEnabled = false;
  private boolean useBloomFilter = false;
  private long lastTimestamp = 0;
  private List<Set<ImmutableBytesPtr>> batchesWithLastTimestamp = new ArrayList<>();
  private IndexCDCConsumer indexCDCConsumer;
  private static final int DEFAULT_ROWLOCK_WAIT_DURATION = 30000;
  private static final int DEFAULT_CONCURRENT_MUTATION_WAIT_DURATION_IN_MS = 100;
  private byte[] encodedRegionName;
  private RegionCoprocessorEnvironment env;
  // The vector index managers of this region, by index name. A name has no view prefix. An open
  // holds vectorIndexManagersLock, so that each index has one manager
  private final ConcurrentMap<String, VectorIndexManager> vectorIndexManagers =
    new ConcurrentHashMap<>();
  // This lock serializes the open, the purge and the close of vector index managers
  private final Object vectorIndexManagersLock = new Object();
  // The time and the cause of the last failed open of a vector index manager, by index name.
  // vectorIndexManagersLock guards this map
  private final Map<String, Pair<Long, IOException>> vectorIndexOpenFailures = new HashMap<>();
  // After a failed open, the region does not try to open the manager again for this time. Writes
  // and scans of the index fail during this time
  private static final long VECTOR_INDEX_OPEN_RETRY_MS = 10_000;
  // The start times of the batches that change HNSW graphs and did not apply the changes yet. The
  // value is the number of batches with that start time. The oldest start time limits the replay
  // start of a new segment. Each access holds the lock of this map
  private final TreeMap<Long, Integer> hnswBatches = new TreeMap<>();

  @Override
  public Optional<RegionObserver> getRegionObserver() {
    return Optional.of(this);
  }

  @Override
  public void start(CoprocessorEnvironment e) throws IOException {
    try {
      final RegionCoprocessorEnvironment env = (RegionCoprocessorEnvironment) e;
      this.env = env;
      encodedRegionName = env.getRegion().getRegionInfo().getEncodedNameAsBytes();
      String serverName = env.getServerName().getServerName();
      if (env.getConfiguration().getBoolean(CHECK_VERSION_CONF_KEY, true)) {
        // make sure the right version <-> combinations are allowed.
        String errormsg = Indexer.validateVersion(env.getHBaseVersion(), env.getConfiguration());
        if (errormsg != null) {
          throw new FatalIndexBuildingFailureException(errormsg);
        }
      }

      this.builder = new IndexBuildManager(env);
      VectorCentroidCache.setServerConfiguration(env.getConfiguration());
      ScorecardAccumulator.getInstance(env.getConfiguration());
      // Clone the config since it is shared
      DelegateRegionCoprocessorEnvironment indexWriterEnv =
        new DelegateRegionCoprocessorEnvironment(env, ConnectionType.INDEX_WRITER_CONNECTION);
      // setup the actual index preWriter
      this.preWriter = new IndexWriter(indexWriterEnv, serverName + "-index-preWriter", false);
      if (
        env.getConfiguration().getBoolean(INDEX_LAZY_POST_BATCH_WRITE,
          INDEX_LAZY_POST_BATCH_WRITE_DEFAULT)
      ) {
        this.postWriter = new IndexWriter(indexWriterEnv, new LazyParallelWriterIndexCommitter(),
          serverName + "-index-postWriter", false);
      } else {
        this.postWriter = this.preWriter;
      }

      this.rowLockWaitDuration =
        env.getConfiguration().getInt("hbase.rowlock.wait.duration", DEFAULT_ROWLOCK_WAIT_DURATION);
      this.lockManager = new LockManager();
      this.concurrentMutationWaitDuration =
        env.getConfiguration().getInt("phoenix.index.concurrent.wait.duration.ms",
          DEFAULT_CONCURRENT_MUTATION_WAIT_DURATION_IN_MS);
      // Metrics impl for the Indexer -- avoiding unnecessary indirection for hadoop-1/2 compat
      this.metricSource = MetricsIndexerSourceFactory.getInstance().getIndexerSource();
      setSlowThresholds(e.getConfiguration());
      this.dataTableName = env.getRegionInfo().getTable().getNameAsString();
      this.shouldWALAppend = env.getConfiguration().getBoolean(PHOENIX_APPEND_METADATA_TO_WAL,
        DEFAULT_PHOENIX_APPEND_METADATA_TO_WAL);
      this.indexCDCConsumerEnabled = env.getConfiguration()
        .getBoolean(PHOENIX_INDEX_CDC_CONSUMER_ENABLED, DEFAULT_PHOENIX_INDEX_CDC_CONSUMER_ENABLED);
      this.compressCDCMutations =
        env.getConfiguration().getBoolean(PHOENIX_INDEX_CDC_MUTATIONS_COMPRESS_ENABLED,
          DEFAULT_PHOENIX_INDEX_CDC_MUTATIONS_COMPRESS_ENABLED);
      this.serializeCDCMutations = env.getConfiguration().getBoolean(
        PHOENIX_INDEX_CDC_MUTATION_SERIALIZE, DEFAULT_PHOENIX_INDEX_CDC_MUTATION_SERIALIZE);
      this.isNamespaceEnabled =
        SchemaUtil.isNamespaceMappingEnabled(PTableType.INDEX, env.getConfiguration());
      TableDescriptor tableDescriptor = env.getRegion().getTableDescriptor();
      BloomType bloomFilterType = tableDescriptor.getColumnFamilies()[0].getBloomFilterType();
      // when the table descriptor changes, the coproc is reloaded
      this.useBloomFilter = bloomFilterType == BloomType.ROW;
      if (
        this.indexCDCConsumerEnabled && !this.dataTableName.startsWith("SYSTEM.")
          && !this.dataTableName.startsWith("SYSTEM:")
      ) {
        this.indexCDCConsumer =
          new IndexCDCConsumer(env, this.dataTableName, serverName, this.serializeCDCMutations);
        this.indexCDCConsumer.start();
      }
    } catch (NoSuchMethodError ex) {
      disabled = true;
      LOG.error("Must be too early a version of HBase. Disabled coprocessor ", ex);
    }
  }

  /**
   * Extracts the slow call threshold values from the configuration.
   */
  private void setSlowThresholds(Configuration c) {
    slowIndexPrepareThreshold =
      c.getLong(INDEXER_INDEX_WRITE_SLOW_THRESHOLD_KEY, INDEXER_INDEX_WRITE_SLOW_THRESHOLD_DEFAULT);
    slowPreIncrementThreshold = c.getLong(INDEXER_PRE_INCREMENT_SLOW_THRESHOLD_KEY,
      INDEXER_PRE_INCREMENT_SLOW_THRESHOLD_DEFAULT);
  }

  private String getCallTooSlowMessage(String callName, long duration, long threshold) {
    StringBuilder sb = new StringBuilder(64);
    sb.append("(callTooSlow) ").append(callName).append(" duration=").append(duration);
    sb.append("ms, threshold=").append(threshold).append("ms");
    return sb.toString();
  }

  @Override
  public void stop(CoprocessorEnvironment e) throws IOException {
    if (this.stopped) {
      return;
    }
    if (this.disabled) {
      return;
    }
    this.stopped = true;
    String msg = "Indexer is being stopped";
    this.builder.stop(msg);
    this.preWriter.stop(msg);
    this.postWriter.stop(msg);
    if (this.indexCDCConsumer != null) {
      this.indexCDCConsumer.stop();
    }
    // A scan can try to open a manager after the region closes. The lock makes sure that
    // getVectorIndexManager sees the stop and refuses the open
    synchronized (vectorIndexManagersLock) {
      for (VectorIndexManager manager : vectorIndexManagers.values()) {
        try {
          manager.close();
        } catch (IOException ex) {
          LOG.warn("Failed to close vector index manager on stop", ex);
        }
      }
    }
  }

  /**
   * Returns the vector index manager of the given index on this region. The first access opens the
   * manager. If the manager closes because the index was dropped or created again, the next access
   * opens a new manager. After a failed open, an access fails without a new open until
   * {@code VECTOR_INDEX_OPEN_RETRY_MS} has passed. After the region stops, an access fails.
   */
  public VectorIndexManager getVectorIndexManager(String indexName) throws IOException {
    // A view inherits each index of its parent with the name <view>#<index>. The view uses the
    // graph of the parent index
    String name = CentroidManager.getCentroidIndexName(indexName);
    VectorIndexManager manager = vectorIndexManagers.get(name);
    if (manager != null && !manager.isClosed()) {
      return manager;
    }
    synchronized (vectorIndexManagersLock) {
      manager = vectorIndexManagers.get(name);
      if (manager != null && !manager.isClosed()) {
        return manager;
      }
      if (stopped) {
        throw new NotServingRegionException(env.getRegionInfo().getRegionNameAsString());
      }
      Pair<Long, IOException> failure = vectorIndexOpenFailures.get(name);
      if (
        failure != null && EnvironmentEdgeManager.currentTimeMillis()
            < failure.getFirst() + VECTOR_INDEX_OPEN_RETRY_MS
      ) {
        String message = "The vector index manager of " + name + " failed to open";
        throw failure.getSecond() instanceof DoNotRetryIOException
          ? new DoNotRetryIOException(message, failure.getSecond())
          : new IOException(message, failure.getSecond());
      }
      try {
        manager = VectorIndexManager.create(env, name, this::oldestHnswBatch);
      } catch (IOException | RuntimeException e) {
        long now = EnvironmentEdgeManager.currentTimeMillis();
        // A client scan can name any index. Remove the old failures, so that the map holds only
        // the failures that can still refuse an open
        vectorIndexOpenFailures.values()
          .removeIf(f -> now >= f.getFirst() + VECTOR_INDEX_OPEN_RETRY_MS);
        // HBase aborts the server on an unchecked exception from a coprocessor hook, so convert it
        IOException openFailure = e instanceof IOException
          ? (IOException) e
          : new DoNotRetryIOException("Cannot open HNSW index " + name, e);
        vectorIndexOpenFailures.put(name, new Pair<>(now, openFailure));
        throw openFailure;
      }
      vectorIndexOpenFailures.remove(name);
      vectorIndexManagers.put(name, manager);
      return manager;
    }
  }

  // Returns the oldest start time of a batch that changes HNSW graphs and did not apply the changes
  // yet, or Long.MAX_VALUE. A flush sets the replay start of its segment to this time or earlier,
  // so that a manager that opens later replays the changes of these batches
  private long oldestHnswBatch() {
    synchronized (hnswBatches) {
      return hnswBatches.isEmpty() ? Long.MAX_VALUE : hnswBatches.firstKey();
    }
  }

  /**
   * Before a major compaction of a column family, opens the HNSW index manager of each index that
   * has segments in the region. The open replays the changes while their delete markers exist. It
   * also decides whether to trust the segments before the compaction writes its file. The flush
   * after the compaction then moves the replay start past the compaction, so a later open does not
   * rebuild. A failed open does not stop the compaction. The next open of that manager then
   * rebuilds, as it does without this hook. A region with reference files is a split daughter or a
   * merged region. Until its first rebuild, it holds only the segments of other regions. Thus its
   * first open rebuilds in any case, and the hook does not open its managers. An early open there
   * only adds a flush that writes an unnecessary delta.
   */
  @Override
  public void preCompactScannerOpen(ObserverContext<RegionCoprocessorEnvironment> c, Store store,
    ScanType scanType, ScanOptions options, CompactionLifeCycleTracker tracker,
    CompactionRequest request) {
    Region region = c.getEnvironment().getRegion();
    if (
      disabled || !(request.isMajor() || request.isAllFiles())
        || Bytes.equals(store.getColumnFamilyDescriptor().getName(),
          QueryConstants.VECTOR_LOCAL_INDEX_COLUMN_FAMILY_BYTES)
        || !RegionReplicaUtil.isDefaultReplica(region.getRegionInfo())
        || !region.getTableDescriptor()
          .hasColumnFamily(QueryConstants.VECTOR_LOCAL_INDEX_COLUMN_FAMILY_BYTES)
        || region.getStores().stream().anyMatch(Store::hasReferences)
    ) {
      return;
    }
    try {
      // The open reads the catalog. A compaction can run as the user that requests it. Thus the
      // open runs as the login user, like the other compaction hooks.
      User.runAsLoginUser(() -> {
        for (String index : new HnswSegmentStore.RegionStore(env).indexKeys()) {
          try {
            getVectorIndexManager(index);
          } catch (IOException | RuntimeException e) {
            LOG.warn("Cannot open HNSW index {} of region {} before a major compaction", index,
              region.getRegionInfo().getEncodedName(), e);
          }
        }
        return null;
      });
    } catch (IOException | RuntimeException e) {
      LOG.warn("Cannot list the HNSW indexes of region {} before a major compaction",
        region.getRegionInfo().getEncodedName(), e);
    }
  }

  /**
   * After a major compaction of a column family, flushes each vector index manager that indexes the
   * family. The compaction purges delete markers and expired rows, so a replay cannot find these
   * changes. The flush writes a segment that holds these changes, and moves the replay start past
   * the compaction. A manager that opens later rebuilds if a major compaction ended after the
   * replay start of its segments.
   */
  @Override
  public void postCompact(ObserverContext<RegionCoprocessorEnvironment> c, Store store,
    StoreFile resultFile, CompactionLifeCycleTracker tracker, CompactionRequest request) {
    byte[] family = store.getColumnFamilyDescriptor().getName();
    // A compaction of the hidden family V# changes no data row, so it needs no flush
    if (
      (request.isMajor() || request.isAllFiles())
        && !Bytes.equals(family, QueryConstants.VECTOR_LOCAL_INDEX_COLUMN_FAMILY_BYTES)
    ) {
      for (VectorIndexManager manager : vectorIndexManagers.values()) {
        HnswIndexManager hnsw = (HnswIndexManager) manager;
        if (hnsw.indexes(family)) {
          hnsw.flush();
        }
      }
    }
  }

  /**
   * Restricts an HNSW search scan to the candidate rows that the HNSW index manager of the region
   * finds. If the scan has a {@link PagingFilter}, the candidate filter goes inside it, so that the
   * paging filter stays the outermost filter of the scan.
   */
  @Override
  public void preScannerOpen(ObserverContext<RegionCoprocessorEnvironment> c, Scan scan)
    throws IOException {
    if (!RegionReplicaUtil.isDefaultReplica(c.getEnvironment().getRegionInfo())) {
      // A secondary replica does not get the writes of the primary, so it keeps no graph. Its scan
      // has no candidate restriction, and ranks every row in its range
      return;
    }
    try {
      byte[] index = scan.getAttribute(BaseScannerRegionObserverConstants.HNSW_SEARCH_INDEX);
      if (index != null) {
        Filter candidateFilter = HnswCandidateProbe.candidateFilter(c.getEnvironment(),
          (HnswIndexManager) getVectorIndexManager(Bytes.toString(index)), scan);
        if (candidateFilter == null) {
          return;
        }
        Filter filter = scan.getFilter();
        if (filter instanceof PagingFilter) {
          PagingFilter paging = (PagingFilter) filter;
          paging.setDelegateFilter(and(paging.getDelegateFilter(), candidateFilter));
        } else {
          scan.setFilter(and(filter, candidateFilter));
        }
      }
    } catch (IOException e) {
      throw e;
    } catch (Throwable t) {
      // The search applies the client filter, which can throw an unchecked exception.
      // HBase aborts the server on an unchecked exception from a coprocessor hook. Thus the scan
      // fails instead
      throw ClientUtil.createIOException(
        "HNSW scan of region " + c.getEnvironment().getRegionInfo().getRegionNameAsString(), t);
    }
  }

  /**
   * For an HNSW build scan, requests an asynchronous full rebuild of the segments of the region.
   * The scan returns one cell that holds the server time at which the region accepted the request.
   * A repeated request of the same build starts no rebuild if a full rebuild that swapped after the
   * earlier request runs or is complete. For an HNSW purge scan, deletes the segment cells of a
   * dropped HNSW index from the region. The scan returns one cell that holds the number of deleted
   * cells. For an HNSW overflow scan, the scan returns one cell that holds 1 if the region is in
   * overflow for the index, and 0 otherwise. For an HNSW base time scan, the scan returns one cell
   * that holds the time of the base segment that the region searches, as
   * {@link HnswIndexManager#installedBase()} returns it.
   */
  @Override
  public RegionScanner postScannerOpen(ObserverContext<RegionCoprocessorEnvironment> c, Scan scan,
    RegionScanner s) throws IOException {
    byte[] request = scan.getAttribute(BaseScannerRegionObserverConstants.HNSW_BUILD);
    byte[] purge = scan.getAttribute(BaseScannerRegionObserverConstants.HNSW_PURGE);
    byte[] overflow = scan.getAttribute(BaseScannerRegionObserverConstants.HNSW_OVERFLOW);
    byte[] baseTime = scan.getAttribute(BaseScannerRegionObserverConstants.HNSW_BASE_TIME);
    if (
      request == null && purge == null && overflow == null && baseTime == null
        || !RegionReplicaUtil.isDefaultReplica(c.getEnvironment().getRegionInfo())
    ) {
      return s;
    }
    try {
      if (purge != null) {
        return HnswIndexManager.acceptedScanner(s, purgeVectorIndex(Bytes.toString(purge)));
      }
      if (baseTime != null) {
        return HnswIndexManager.acceptedScanner(s,
          ((HnswIndexManager) getVectorIndexManager(Bytes.toString(baseTime))).installedBase());
      }
      if (overflow != null) {
        // Only an open manager can be in overflow, so the request opens no manager
        VectorIndexManager manager =
          vectorIndexManagers.get(CentroidManager.getCentroidIndexName(Bytes.toString(overflow)));
        return HnswIndexManager.acceptedScanner(s,
          manager != null && !manager.isClosed() && ((HnswIndexManager) manager).overflowed()
            ? 1
            : 0);
      }
      String index = Bytes.toString(request, Bytes.SIZEOF_LONG, request.length - Bytes.SIZEOF_LONG);
      long accepted =
        ((HnswIndexManager) getVectorIndexManager(index)).rebuild(Bytes.toLong(request));
      return HnswIndexManager.acceptedScanner(s, accepted);
    } catch (IOException e) {
      throw e;
    } catch (Throwable t) {
      // HBase aborts the server on an unchecked exception from a coprocessor hook, so the scan
      // fails instead
      throw ClientUtil.createIOException(
        "HNSW build of region " + c.getEnvironment().getRegionInfo().getRegionNameAsString(), t);
    }
  }

  // Deletes the segment cells of a dropped HNSW index from the region. The region refuses the purge
  // of a live index. Otherwise it first closes the manager of the index, so that the manager writes
  // no more cells
  private long purgeVectorIndex(String indexName) throws IOException {
    String name = CentroidManager.getCentroidIndexName(indexName);
    HnswIndexManager.checkPurge(env, name);
    synchronized (vectorIndexManagersLock) {
      VectorIndexManager manager = vectorIndexManagers.remove(name);
      if (manager != null) {
        manager.close();
      }
    }
    return HnswIndexManager.purge(env, name);
  }

  private static Filter and(Filter filter, Filter other) {
    return filter == null
      ? other
      : new FilterList(FilterList.Operator.MUST_PASS_ALL, filter, other);
  }

  /**
   * We use an Increment to serialize the ON DUPLICATE KEY clause so that the HBase plumbing sets up
   * the necessary locks and mvcc to allow an atomic update. The Increment is not a real increment,
   * though, it's really more of a Put. We translate the Increment into a list of mutations, at most
   * a single Put and Delete that are the changes upon executing the list of ON DUPLICATE KEY
   * clauses for this row.
   */
  @Override
  public Result preIncrementAfterRowLock(final ObserverContext<RegionCoprocessorEnvironment> e,
    final Increment inc) throws IOException {
    long start = EnvironmentEdgeManager.currentTimeMillis();
    try {
      List<Mutation> mutations = this.builder.executeAtomicOp(inc);
      if (mutations == null) {
        return null;
      }

      // Causes the Increment to be ignored as we're committing the mutations
      // ourselves below.
      e.bypass();
      // ON DUPLICATE KEY IGNORE will return empty list if row already exists
      // as no action is required in that case.
      if (!mutations.isEmpty()) {
        Region region = e.getEnvironment().getRegion();
        // Otherwise, submit the mutations directly here
        region.batchMutate(mutations.toArray(new Mutation[0]));
      }
      return Result.EMPTY_RESULT;
    } catch (Throwable t) {
      throw ClientUtil.createIOException("Unable to process ON DUPLICATE IGNORE for "
        + e.getEnvironment().getRegion().getRegionInfo().getTable().getNameAsString() + "("
        + Bytes.toStringBinary(inc.getRow()) + ")", t);
    } finally {
      long duration = EnvironmentEdgeManager.currentTimeMillis() - start;
      if (duration >= slowIndexPrepareThreshold) {
        if (LOG.isDebugEnabled()) {
          LOG.debug(
            getCallTooSlowMessage("preIncrementAfterRowLock", duration, slowPreIncrementThreshold));
        }
        metricSource.incrementSlowDuplicateKeyCheckCalls(dataTableName);
      }
      metricSource.updateDuplicateKeyCheckTime(dataTableName, duration);
    }
  }

  /*
   * Also checks for mutationBlockEnabled if CLUSTER_ROLE_BASED_MUTATION_BLOCK_ENABLED is enabled.
   */
  @Override
  public void preBatchMutate(ObserverContext<RegionCoprocessorEnvironment> c,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) throws IOException {
    if (this.disabled) {
      return;
    }
    try {
      final Configuration conf = c.getEnvironment().getConfiguration();
      final HAGroupStoreManager haGroupStoreManager = HAGroupStoreManager.getInstance(conf);
      if (haGroupStoreManager.isMutationBlocked()) {
        throw new MutationBlockedIOException(
          "Blocking Mutation as some CRRs " + "are in ACTIVE_TO_STANDBY state and "
            + "CLUSTER_ROLE_BASED_MUTATION_BLOCK_ENABLED is true");
      }
      preBatchMutateWithExceptions(c, miniBatchOp);
      return;
    } catch (Throwable t) {
      rethrowIndexingException(t);
    }
    throw new RuntimeException(
      "Somehow didn't return an index update but also didn't propagate the failure to the client!");
  }

  private void populateRowsToLock(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      if (
        this.builder.isAtomicOp(m) || context.returnResult || this.builder.isEnabled(m)
          || context.hasStrictConditionalTTL()
      ) {
        ImmutableBytesPtr row = new ImmutableBytesPtr(m.getRow());
        context.rowsToLock.add(row);
      }
    }
  }

  /**
   * Add the mutations generated by the ON DUPLICATE KEY UPDATE to the current batch.
   * MiniBatchOperationInProgress#addOperationsFromCP() allows coprocessors to attach additional
   * mutations to the incoming mutation. These additional mutations are only executed if the status
   * of the original mutation is set to NOT_RUN. For atomic mutations, we want HBase to ignore the
   * incoming mutation and instead execute the mutations generated by the server for that atomic
   * mutation. But we can’t achieve this behavior just by setting the status of the original
   * mutation to IGNORE because that will also ignore the additional mutations added by the
   * coprocessors. To get around this, we need to do a fixup of the original mutation in the batch.
   * Since we always generate one Put mutation from the incoming atomic Put mutation, we can
   * transfer the cells from the generated Put mutation to the original atomic Put mutation in the
   * batch. The additional mutations (Delete) can then be added to the operationsFromCoprocessors
   * array.
   */
  private void addOnDupMutationsToBatch(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    int index, List<Mutation> mutations) {
    List<Delete> deleteMutations = Lists.newArrayListWithExpectedSize(mutations.size());
    for (Mutation m : mutations) {
      if (m instanceof Put) {
        // fix the incoming atomic mutation
        Mutation original = miniBatchOp.getOperation(index);
        original.getFamilyCellMap().putAll(m.getFamilyCellMap());
      } else if (m instanceof Delete) {
        deleteMutations.add((Delete) m);
      }
    }

    if (!deleteMutations.isEmpty()) {
      miniBatchOp.addOperationsFromCP(index,
        deleteMutations.toArray(new Mutation[deleteMutations.size()]));
    }
  }

  private void addOnDupMutationsToBatch(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) throws IOException {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      if ((this.builder.isAtomicOp(m) || this.builder.returnResult(m)) && m instanceof Put) {
        List<Mutation> mutations = generateOnDupMutations(context, (Put) m, miniBatchOp);
        if (!mutations.isEmpty()) {
          addOnDupMutationsToBatch(miniBatchOp, i, mutations);
        } else {
          // empty list of generated mutations implies
          // 1) ON DUPLICATE KEY IGNORE if row already exists, OR
          // 2) ON DUPLICATE KEY UPDATE if CASE expression is specified and in each of
          // them the new value is the same as the old value in the ELSE-clause (empty
          // cell timestamp will NOT be updated)
          byte[] retVal = PInteger.INSTANCE.toBytes(0);
          List<Cell> cells = new ArrayList<>();
          cells.add(PhoenixKeyValueUtil.newKeyValue(m.getRow(), Bytes.toBytes(UPSERT_CF),
            Bytes.toBytes(UPSERT_STATUS_CQ), 0, retVal, 0, retVal.length));

          if (context.returnResult) {
            context.currColumnCellExprMap.forEach((key, value) -> cells.add(value.getFirst()));
            cells.sort(CellComparator.getInstance());
          }

          // put Result in OperationStatus for returning update status from conditional
          // upserts, where 0 represents the row is not updated
          Result result = Result.create(cells);
          miniBatchOp.setOperationStatus(i, new OperationStatus(SUCCESS, result));
        }
      } else if (context.returnResult) {
        Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap = new HashMap<>();
        byte[] rowKey = m.getRow();
        ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(rowKey);
        Pair<Put, Put> dataRowState = context.dataRowStates.get(rowKeyPtr);
        Put currentDataRowState = dataRowState != null ? dataRowState.getFirst() : null;
        if (currentDataRowState != null) {
          updateCurrColumnCellExpr(currentDataRowState, currColumnCellExprMap);
          context.currColumnCellExprMap = currColumnCellExprMap;
        }
      }
    }
  }

  /**
   * If the table has conditional TTL, then before making any update to a row we need to evaluate
   * the ttl expression to check if the current row version has expired. If the current row version
   * has expired then the incoming mutation has to be treated like inserting a new row. This means
   * that when making an update over an expired row, any columns that are not being updated in the
   * new incoming mutation have to be explicitly masked so that the existing column versions are not
   * visible. This is achieved by creating a new Delete mutation and adding DeleteColumn cells for
   * all the columns that have to be masked. This new mutation is then attached to the batch as an
   * additional coproc mutation.
   */
  private void updateMutationsForConditionalTTL(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) throws IOException {
    if (!context.hasConditionalTTL()) {
      return;
    }
    CompiledConditionalTTLExpression ttlExpr =
      (CompiledConditionalTTLExpression) context.ttlExpressionForBatch;
    // mapping from row key to indices in mini batch
    Map<ImmutableBytesPtr, List<Integer>> expiredVersions = Maps.newHashMap();
    Set<ImmutableBytesPtr> notExpiredVersions = Sets.newHashSet();
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      if (IndexUtil.isDeleteFamily(m)) {
        // no need to fix DeleteFamily mutation
        continue;
      }
      ImmutableBytesPtr row = new ImmutableBytesPtr(m.getRow());
      Pair<Put, Put> dataRowState = context.dataRowStates.get(row);
      if (dataRowState == null) {
        continue;
      }
      Put currentVersion = dataRowState.getFirst();
      if (currentVersion == null) {
        continue;
      }
      if (notExpiredVersions.contains(row)) {
        continue;
      }
      List<Integer> positions = expiredVersions.get(row);
      if (positions != null) {
        positions.add(i);
        continue;
      }
      List<Cell> currentRow = flattenCells(currentVersion);
      // isRaw is false because we are looking at a Put mutation
      if (ttlExpr.isExpired(currentRow, false)) {
        // current version is expired
        positions = Lists.newArrayListWithExpectedSize(2);
        positions.add(i);
        expiredVersions.put(row, positions);
      } else {
        notExpiredVersions.add(row);
      }
    }
    for (Map.Entry<ImmutableBytesPtr, List<Integer>> entry : expiredVersions.entrySet()) {
      ImmutableBytesPtr key = entry.getKey();
      List<Integer> positions = entry.getValue();
      Pair<Put, Put> dataRowState = context.dataRowStates.get(key);
      Put currentVersion = dataRowState.getFirst();
      // keep track of all the columns that have be masked using DeleteColumn
      List<ColumnReference> colsToBeMasked = Lists.newArrayList();
      for (List<Cell> cells : currentVersion.getFamilyCellMap().values()) {
        for (Cell cell : cells) {
          boolean masked = true;
          byte[] family = CellUtil.cloneFamily(cell);
          byte[] qualifier = CellUtil.cloneQualifier(cell);
          for (Integer pos : positions) {
            Mutation m = miniBatchOp.getOperation(pos);
            if (m.has(family, qualifier)) {
              masked = false;
              break;
            }
          }
          if (masked) {
            ColumnReference colRef = new ColumnReference(family, qualifier);
            colsToBeMasked.add(colRef);
          }
        }
      }
      if (!colsToBeMasked.isEmpty()) {
        Mutation m = miniBatchOp.getOperation(positions.get(0));
        // create a new Delete mutation that will have DeleteColumn cells for all the columns
        // that have to be masked.
        Delete masked = new Delete(m.getRow());
        for (ColumnReference col : colsToBeMasked) {
          // build a DeleteColumn cell and it to the new Delete mutation
          KeyValue kv = GenericKeyValueBuilder.INSTANCE.buildDeleteColumns(key,
            col.getFamilyWritable(), col.getQualifierWritable(), HConstants.LATEST_TIMESTAMP);
          masked.add(kv);
        }
        // attach the Delete mutation as an additional coproc mutation to the mini batch
        miniBatchOp.addOperationsFromCP(positions.get(0), new Mutation[] { masked });
      }
      // Since the current version has expired update the in-memory state so that
      // this row is treated as a new row
      context.dataRowStates.put(key, null);
    }
  }

  private void lockRows(BatchMutateContext context) throws IOException {
    for (ImmutableBytesPtr rowKey : context.rowsToLock) {
      context.rowLocks.add(lockManager.lockRow(rowKey, rowLockWaitDuration));
    }
  }

  private void unlockRows(BatchMutateContext context) throws IOException {
    for (RowLock rowLock : context.rowLocks) {
      rowLock.release();
    }
    context.rowLocks.clear();
  }

  private Collection<? extends Mutation>
    groupMutations(MiniBatchOperationInProgress<Mutation> miniBatchOp, BatchMutateContext context)
      throws IOException {
    context.multiMutationMap = new HashMap<>();
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      // skip this mutation if we aren't enabling indexing
      // unfortunately, we really should ask if the raw mutation (rather than the combined mutation)
      // should be indexed, which means we need to expose another method on the builder. Such is the
      // way optimization go though.
      if (
        !isAtomicOperationComplete(miniBatchOp.getOperationStatus(i)) && this.builder.isEnabled(m)
      ) {
        ImmutableBytesPtr row = new ImmutableBytesPtr(m.getRow());
        MultiMutation stored = context.multiMutationMap.get(row);
        if (stored == null) {
          // we haven't seen this row before, so add it
          stored = new MultiMutation(row);
          context.multiMutationMap.put(row, stored);
        }
        stored.addAll(m);
        Mutation[] mutationsAddedByCP = miniBatchOp.getOperationsFromCoprocessors(i);
        if (mutationsAddedByCP != null) {
          for (Mutation addedMutation : mutationsAddedByCP) {
            stored.addAll(addedMutation);
          }
        }
      }
    }
    return context.multiMutationMap.values();
  }

  public static void setTimestamps(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    IndexBuildManager builder, long ts, boolean hasStrictConditionalTTL) throws IOException {
    for (Integer i = 0; i < miniBatchOp.size(); i++) {
      if (isAtomicOperationComplete(miniBatchOp.getOperationStatus(i))) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      // skip this mutation if we aren't enabling indexing or Conditional TTL
      // or not an atomic op or if it is an atomic op
      // and its timestamp is already set(not LATEST)
      if (
        !builder.isEnabled(m) && !hasStrictConditionalTTL
          && !((builder.isAtomicOp(m) || builder.returnResult(m))
            && IndexUtil.getMaxTimestamp(m) == HConstants.LATEST_TIMESTAMP)
      ) {
        continue;
      }
      setTimestampOnMutation(m, ts);

      // set the timestamps on any additional mutations added
      Mutation[] mutationsAddedByCP = miniBatchOp.getOperationsFromCoprocessors(i);
      if (mutationsAddedByCP != null) {
        for (Mutation addedMutation : mutationsAddedByCP) {
          setTimestampOnMutation(addedMutation, ts);
        }
      }
    }
  }

  private static void setTimestampOnMutation(Mutation m, long ts) throws IOException {
    for (List<Cell> cells : m.getFamilyCellMap().values()) {
      for (Cell cell : cells) {
        CellUtil.setTimestamp(cell, ts);
      }
    }
  }

  /**
   * This method applies pending delete mutations on the next row states
   */
  private void applyPendingDeleteMutations(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) throws IOException {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      if (miniBatchOp.getOperationStatus(i) == IGNORE) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      if (!this.builder.isEnabled(m)) {
        continue;
      }
      if (!(m instanceof Delete)) {
        continue;
      }

      if (!applyOnePendingDeleteMutation(context, (Delete) m)) {
        miniBatchOp.setOperationStatus(i, NOWRITE);
      }
    }
  }

  /**
   * Checks if strict TTL mode is enabled in mutation attributes. Falls back to default value if no
   * attribute is found.
   */
  private boolean isStrictTTLEnabled(MiniBatchOperationInProgress<Mutation> miniBatchOp) {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      byte[] isStrictTTLBytes = m.getAttribute(BaseScannerRegionObserverConstants.IS_STRICT_TTL);
      if (isStrictTTLBytes != null) {
        try {
          return (Boolean) PBoolean.INSTANCE.toObject(isStrictTTLBytes);
        } catch (Exception e) {
          break;
        }
      }
    }
    return PTable.DEFAULT_IS_STRICT_TTL;
  }

  /**
   * This method returns true if the pending delete mutation needs to be applied and false f the
   * delete mutation can be ignored for example in the case of delete on non-existing row.
   */
  private boolean applyOnePendingDeleteMutation(BatchMutateContext context, Delete delete) {
    ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(delete.getRow());
    Pair<Put, Put> dataRowState = context.dataRowStates.get(rowKeyPtr);
    if (dataRowState == null) {
      dataRowState = new Pair<Put, Put>(null, null);
      context.dataRowStates.put(rowKeyPtr, dataRowState);
    }
    Put nextDataRowState = dataRowState.getSecond();
    if (nextDataRowState == null) {
      if (dataRowState.getFirst() == null) {
        // This is a delete row mutation on a non-existing row. There is no need to apply this
        // mutation
        // on the data table
        return false;
      }
    }

    for (List<Cell> cells : delete.getFamilyCellMap().values()) {
      for (Cell cell : cells) {
        switch (cell.getType()) {
          case DeleteFamily:
          case DeleteFamilyVersion:
            nextDataRowState.getFamilyCellMap().remove(CellUtil.cloneFamily(cell));
            break;
          case DeleteColumn:
          case Delete:
            removeColumn(nextDataRowState, cell);
        }
      }
    }
    if (nextDataRowState != null && nextDataRowState.getFamilyCellMap().size() == 0) {
      dataRowState.setSecond(null);
    }
    return true;
  }

  /**
   * This method applies the pending put mutations on the the next row states. Before this method is
   * called, the next row states is set to current row states.
   */
  private void applyPendingPutMutations(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context, long now) throws IOException {
    for (Integer i = 0; i < miniBatchOp.size(); i++) {
      if (isAtomicOperationComplete(miniBatchOp.getOperationStatus(i))) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      // skip this mutation if we aren't enabling indexing
      if (!this.builder.isEnabled(m)) {
        continue;
      }

      if (!(m instanceof Put)) {
        continue;
      }

      ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(m.getRow());
      Pair<Put, Put> dataRowState = context.dataRowStates.get(rowKeyPtr);
      if (dataRowState == null) {
        dataRowState = new Pair<Put, Put>(null, null);
        context.dataRowStates.put(rowKeyPtr, dataRowState);
      }
      Put nextDataRowState = dataRowState.getSecond();
      dataRowState.setSecond(
        (nextDataRowState != null) ? applyNew((Put) m, nextDataRowState) : new Put((Put) m));

      Mutation[] mutationsAddedByCP = miniBatchOp.getOperationsFromCoprocessors(i);
      if (mutationsAddedByCP != null) {
        // all added mutations are of type delete corresponding to set nulls
        for (Mutation addedMutation : mutationsAddedByCP) {
          applyOnePendingDeleteMutation(context, (Delete) addedMutation);
        }
      }
    }
  }

  /**
   * * Prepares next data row state
   */
  private void prepareDataRowStates(ObserverContext<RegionCoprocessorEnvironment> c,
    MiniBatchOperationInProgress<Mutation> miniBatchOp, BatchMutateContext context, long now)
    throws IOException {
    if (context.rowsToLock.size() == 0) {
      return;
    }
    applyPendingPutMutations(miniBatchOp, context, now);
    applyPendingDeleteMutations(miniBatchOp, context);
  }

  /**
   * The index update generation for local indexes uses the existing index update generation code
   * (i.e., the {@link IndexBuilder} implementation).
   */
  private void handleLocalIndexUpdates(TableName table,
    MiniBatchOperationInProgress<Mutation> miniBatchOp,
    Collection<? extends Mutation> pendingMutations, PhoenixIndexMetaData indexMetaData)
    throws Throwable {
    ListMultimap<HTableInterfaceReference, Pair<Mutation, byte[]>> indexUpdates =
      ArrayListMultimap.<HTableInterfaceReference, Pair<Mutation, byte[]>> create();
    this.builder.getIndexUpdates(indexUpdates, miniBatchOp, pendingMutations, indexMetaData);
    byte[] tableName = table.getName();
    HTableInterfaceReference hTableInterfaceReference =
      new HTableInterfaceReference(new ImmutableBytesPtr(tableName));
    List<Pair<Mutation, byte[]>> localIndexUpdates =
      indexUpdates.removeAll(hTableInterfaceReference);
    if (localIndexUpdates == null || localIndexUpdates.isEmpty()) {
      return;
    }
    List<Mutation> localUpdates = new ArrayList<Mutation>();
    Iterator<Pair<Mutation, byte[]>> indexUpdatesItr = localIndexUpdates.iterator();
    while (indexUpdatesItr.hasNext()) {
      Pair<Mutation, byte[]> next = indexUpdatesItr.next();
      localUpdates.add(next.getFirst());
    }
    if (!localUpdates.isEmpty()) {
      Mutation[] mutationsAddedByCP = miniBatchOp.getOperationsFromCoprocessors(0);
      if (mutationsAddedByCP != null) {
        localUpdates.addAll(Arrays.asList(mutationsAddedByCP));
      }
      miniBatchOp.addOperationsFromCP(0, localUpdates.toArray(new Mutation[localUpdates.size()]));
    }
  }

  /**
   * Determines if any of the data table mutations in the given batch does not include all the
   * indexed columns or the where clause columns for partial uncovered indexes.
   */
  private boolean isPartialUncoveredIndexMutation(PhoenixIndexMetaData indexMetaData,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) {
    int indexedColumnCount = 0;
    for (IndexMaintainer indexMaintainer : indexMetaData.getIndexMaintainers()) {
      indexedColumnCount += indexMaintainer.getIndexedColumns().size();
      if (indexMaintainer.getIndexWhereColumns() != null) {
        indexedColumnCount += indexMaintainer.getIndexWhereColumns().size();
      }
    }
    Set<ColumnReference> columns = new HashSet<ColumnReference>(indexedColumnCount);
    for (IndexMaintainer indexMaintainer : indexMetaData.getIndexMaintainers()) {
      columns.addAll(indexMaintainer.getIndexedColumns());
      if (indexMaintainer.getIndexWhereColumns() != null) {
        columns.addAll(indexMaintainer.getIndexWhereColumns());
      }
    }
    for (int i = 0; i < miniBatchOp.size(); i++) {
      if (isAtomicOperationComplete(miniBatchOp.getOperationStatus(i))) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      if (!this.builder.isEnabled(m)) {
        continue;
      }
      for (ColumnReference column : columns) {
        if (m.get(column.getFamily(), column.getQualifier()).isEmpty()) {
          // The returned list is empty, which means the indexed column is not
          // included. This mutation would result in partial index update (and thus
          // index column values should be retrieved from the existing data table row)
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Determines whether any data table mutation in the batch omits an on-disk column that a global
   * index materializes (an indexed, covered, or index-WHERE column). For an immutable table the
   * region-side build skips the current-row read-back, so such a partial upsert would drop or
   * misbuild that column in the index while it survives in the data table. Columns are resolved to
   * their on-disk qualifiers per the data table storage scheme, so a single-cell table (whose
   * upserts rewrite the whole cell) is never treated as partial. Both covered and uncovered global
   * maintainers are considered; transform and local index maintainers are skipped.
   */
  private boolean isPartialGlobalIndexMutation(PhoenixIndexMetaData indexMetaData,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) {
    Set<ColumnReference> columns = new HashSet<ColumnReference>();
    for (IndexMaintainer indexMaintainer : indexMetaData.getIndexMaintainers()) {
      if (indexMaintainer instanceof TransformMaintainer || indexMaintainer.isLocalIndex()) {
        continue;
      }
      columns.addAll(indexMaintainer.getAllColumnsForDataTable());
    }
    if (columns.isEmpty()) {
      return false;
    }
    for (int i = 0; i < miniBatchOp.size(); i++) {
      if (isAtomicOperationComplete(miniBatchOp.getOperationStatus(i))) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      if (!this.builder.isEnabled(m)) {
        continue;
      }
      for (ColumnReference column : columns) {
        if (m.get(column.getFamily(), column.getQualifier()).isEmpty()) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Returns the pending batch whose update of the given row has not been written yet, starting from
   * the given batch and skipping the failed batches it was chained behind. Returns null if the row
   * should be read from disk. The row is locked by the caller, so a batch in the PRE phase cannot
   * complete successfully while this runs.
   */
  private static BatchMutateContext getPendingContext(BatchMutateContext context,
    ImmutableBytesPtr rowKey) {
    while (context != null) {
      BatchMutatePhase phase = context.getCurrentPhase();
      if (phase == BatchMutatePhase.PRE) {
        return context;
      }
      if (phase != BatchMutatePhase.FAILED || context.lastConcurrentBatchContext == null) {
        // Either the batch completed and its update is on disk, or nothing is pending before it
        return null;
      }
      context = context.lastConcurrentBatchContext.get(rowKey);
    }
    return null;
  }

  /**
   * Retrieve the data row state either from memory or disk. The rows are locked by the caller.
   * <p>
   * The disk read is opened through {@link ServerScanUtil} so it is TTL-masked exactly like a
   * client read: the internal scan otherwise bypasses the {@code postScannerOpen} coprocessor hook
   * (the only place a scan is wrapped in {@code TTLRegionScanner}) and would rebuild the index from
   * logically-expired-but-physically-present cells. The empty-column CF/CQ that enable masking are
   * the bytes the client threaded on the mutation
   * ({@link org.apache.phoenix.util.ScanUtil#annotateMutationWithLiteralTTL}) and captured into the
   * batch context — the single source for every path that reaches here, index or no-index alike.
   * When the batch has a literal TTL ({@link BatchMutateContext#hasLiteralTTL()}), the TTL
   * expression is re-serialized and set on the scan so {@link TTLRegionScanner} masks with the
   * view's TTL (null for base tables, which use the CF-descriptor fallback).
   * {@link BatchMutateContext#hasStrictTTL()} avoids over-masking a non-strict table. Masking is a
   * strict no-op when Phoenix compaction is disabled. Unlike a client read the scan is not paged:
   * it is region-local (off the RPC path), so it holds no handler thread and there is nothing for
   * paging to protect.
   */
  private void getCurrentRowStates(ObserverContext<RegionCoprocessorEnvironment> c,
    BatchMutateContext context, long batchTimestamp) throws IOException {
    Set<KeyRange> keys = new HashSet<KeyRange>(context.rowsToLock.size());
    for (ImmutableBytesPtr rowKeyPtr : context.rowsToLock) {
      PendingRow pendingRow = new PendingRow(rowKeyPtr, context);
      // Add the data table rows in the mini batch to the per region collection of pending
      // rows. This will be used to detect concurrent updates
      PendingRow existingPendingRow = pendingRows.putIfAbsent(rowKeyPtr, pendingRow);
      BatchMutateContext lastContext = null;
      if (existingPendingRow != null) {
        if (existingPendingRow.add()) {
          lastContext = getPendingContext(existingPendingRow.getLastContext(), rowKeyPtr);
          existingPendingRow.setLastContext(context);
        } else {
          // The existing pending row is removed from the map. That means there is no
          // pending row for this row key anymore. We need to add the new one to the map
          pendingRows.put(rowKeyPtr, pendingRow);
        }
      }
      if (lastContext == null) {
        // There is no pending update for this row key. We need to retrieve this row from disk
        keys.add(PVarbinary.INSTANCE.getKeyRange(rowKeyPtr.get(), SortOrder.ASC));
        continue;
      }
      // There is a pending update for this row key. We need to retrieve the row from memory
      if (context.lastConcurrentBatchContext == null) {
        context.lastConcurrentBatchContext = new HashMap<>();
      }
      context.lastConcurrentBatchContext.put(rowKeyPtr, lastContext);
      if (context.maxPendingRowCount < existingPendingRow.getCount()) {
        context.maxPendingRowCount = existingPendingRow.getCount();
      }
    }
    // Set before anything below can throw, so that the rows are removed from pendingRows
    context.addedToPendingRows = true;
    if (context.lastConcurrentBatchContext != null) {
      for (ImmutableBytesPtr rowKeyPtr : context.lastConcurrentBatchContext.keySet()) {
        Put put = context.lastConcurrentBatchContext.get(rowKeyPtr).getNextDataRowState(rowKeyPtr);
        if (put != null) {
          // We have detected a concurrent update so do a deep copy of the
          // previous update but we can skip the attributes
          Put copy = MutationUtil.copyPut(put, true);
          context.dataRowStates.put(rowKeyPtr, new Pair<>(copy, new Put(copy)));
        }
      }
    }
    if (keys.isEmpty()) {
      return;
    }

    byte[] emptyCF = context.emptyCFForInternalScan;
    byte[] emptyCQ = context.emptyCQForInternalScan;
    // Re-serialize the literal TTL expression for the scan attribute. Only views carry a literal
    // TTL here; a base table relies on the CF-descriptor fallback (null is correct for them).
    byte[] literalTTLForScan = null;
    try {
      literalTTLForScan =
        context.hasLiteralTTL() ? context.ttlExpressionForBatch.serialize() : null;
    } catch (SQLException e) {
      throw new IOException("Failed to serialize literal TTL expression for internal scan", e);
    }
    boolean isStrictTTL = context.hasStrictTTL();

    if (this.useBloomFilter) {
      for (KeyRange key : keys) {
        // Scan.java usage alters scan instances, safer to create scan instance per usage
        Scan scan = new Scan();
        // create a scan with same start/stop row key scan#isGetScan()
        // for bloom filters scan should be a get
        scan.withStartRow(key.getLowerRange(), true);
        scan.withStopRow(key.getLowerRange(), true);
        // Anchor TTLRegionScanner's masking clock at batchTimestamp. The range upper bound is
        // batchTimestamp + 1 (not batchTimestamp) because HBase scan time ranges are half-open
        // [min, max): a bound of batchTimestamp would exclude any committed cell sitting at exactly
        // batchTimestamp. That collision cannot happen in production (getBatchTimestamp forces a
        // distinct timestamp for same-row batches), but a frozen test clock can produce it, and the
        // read must see those cells to build a correct current-row state. The masking clock is then
        // batchTimestamp + 1, trimming expired cells as of the timestamp the index is built at.
        scan.setTimeRange(0, batchTimestamp + 1);
        ServerScanUtil.setInternalScanAttributes(scan, emptyCF, emptyCQ, literalTTLForScan,
          isStrictTTL);
        readDataTableRows(c, context, scan);
      }
    } else {
      Scan scan = new Scan();
      ScanRanges scanRanges = ScanRanges.createPointLookup(new ArrayList<KeyRange>(keys));
      scanRanges.initializeScan(scan);
      SkipScanFilter skipScanFilter = scanRanges.getSkipScanFilter();
      scan.setFilter(skipScanFilter);
      // Anchor TTLRegionScanner's masking clock at batchTimestamp. The range upper bound is
      // batchTimestamp + 1 (not batchTimestamp) because HBase scan time ranges are half-open
      // [min, max): a bound of batchTimestamp would exclude any committed cell sitting at exactly
      // batchTimestamp. That collision cannot happen in production (getBatchTimestamp forces a
      // distinct timestamp for same-row batches), but a frozen test clock can produce it, and the
      // read must see those cells to build a correct current-row state. The masking clock is then
      // batchTimestamp + 1, trimming expired cells as of the timestamp the index is built at.
      scan.setTimeRange(0, batchTimestamp + 1);
      ServerScanUtil.setInternalScanAttributes(scan, emptyCF, emptyCQ, literalTTLForScan,
        isStrictTTL);
      readDataTableRows(c, context, scan);
    }
  }

  private void readDataTableRows(ObserverContext<RegionCoprocessorEnvironment> c,
    BatchMutateContext context, Scan scan) throws IOException {
    // Open through ServerScanUtil so the scan is wrapped in TTLRegionScanner (mirroring
    // postScannerOpen) and masks TTL-expired rows exactly like a client read. Masking no-ops when
    // Phoenix compaction is off or the empty-column attributes are absent.
    try (RegionScanner scanner =
      ServerScanUtil.openRegionScanner(c.getEnvironment(), c.getEnvironment().getRegion(), scan)) {
      boolean more = true;
      while (more) {
        List<Cell> cells = new ArrayList<Cell>();
        more = scanner.next(cells);
        if (cells.isEmpty()) {
          continue;
        }
        byte[] rowKey = CellUtil.cloneRow(cells.get(0));
        Put put = new Put(rowKey);
        for (Cell cell : cells) {
          put.add(cell);
        }
        context.dataRowStates.put(new ImmutableBytesPtr(rowKey),
          new Pair<Put, Put>(put, new Put(put)));
      }
    }
  }

  public static Mutation getDeleteIndexMutation(Put dataRowState, IndexMaintainer indexMaintainer,
    long ts, ImmutableBytesPtr rowKeyPtr, byte[] encodedRegionName) {
    ValueGetter dataRowVG = new IndexUtil.SimpleValueGetter(dataRowState);
    byte[] indexRowKey =
      indexMaintainer.buildRowKey(dataRowVG, rowKeyPtr, null, null, ts, encodedRegionName);
    return indexMaintainer.buildRowDeleteMutation(indexRowKey,
      IndexMaintainer.DeleteType.ALL_VERSIONS, ts);
  }

  public static void generateIndexMutationsForRow(ImmutableBytesPtr rowKeyPtr,
    Put currentDataRowState, Put nextDataRowState, long ts, byte[] encodedRegionName,
    byte[] emptyColumnValue, List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables,
    ListMultimap<HTableInterfaceReference, Mutation> indexUpdates) throws IOException {
    generateIndexMutationsForRow(rowKeyPtr, currentDataRowState, nextDataRowState, ts,
      encodedRegionName, emptyColumnValue, indexTables, indexUpdates, null);
  }

  /**
   * Generates the index mutations for a data row. If {@code scorecardDeltas} is not null, this
   * method adds to that map the deltas of each mutable vector index that is not in a migration.
   */
  private static void generateIndexMutationsForRow(ImmutableBytesPtr rowKeyPtr,
    Put currentDataRowState, Put nextDataRowState, long ts, byte[] encodedRegionName,
    byte[] emptyColumnValue, List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables,
    ListMultimap<HTableInterfaceReference, Mutation> indexUpdates,
    Map<ScorecardAccumulator.Key, long[]> scorecardDeltas) throws IOException {
    for (Pair<IndexMaintainer, HTableInterfaceReference> pair : indexTables) {
      IndexMaintainer indexMaintainer = pair.getFirst();
      HTableInterfaceReference hTableInterfaceReference = pair.getSecond();
      // Evaluate the indexed vector of each row state one time, because a BSON vector costs a
      // document decode. The new state is strict, so a malformed vector makes the write fail. The
      // current state is lenient, so a malformed stored vector does not block a delete or a
      // correction.
      ImmutableBytesWritable nextVector = indexMaintainer.getIndexedVector(nextDataRowState, true);
      ImmutableBytesWritable currentVector =
        indexMaintainer.getIndexedVector(currentDataRowState, false);
      if (
        nextDataRowState != null
          && indexMaintainer.shouldPrepareIndexMutations(nextDataRowState, nextVector)
      ) {
        ValueGetter nextDataRowVG = new IndexUtil.SimpleValueGetter(nextDataRowState);
        Put indexPut = indexMaintainer.buildUpdateMutation(GenericKeyValueBuilder.INSTANCE,
          nextDataRowVG, rowKeyPtr, ts, null, null, false, encodedRegionName, nextVector);
        if (indexPut == null) {
          // No covered column. Just prepare an index row with the empty column
          byte[] indexRowKey = indexMaintainer.buildRowKey(nextDataRowVG, rowKeyPtr, null, null, ts,
            encodedRegionName);
          indexPut = new Put(indexRowKey);
        } else {
          IndexUtil.removeEmptyColumn(indexPut,
            indexMaintainer.getEmptyKeyValueFamily().copyBytesIfNecessary(),
            indexMaintainer.getEmptyKeyValueQualifier());
        }
        byte[] finalEmptyColumnValue =
          indexMaintainer.isUncovered() ? QueryConstants.UNVERIFIED_BYTES : emptyColumnValue;
        indexPut.addColumn(indexMaintainer.getEmptyKeyValueFamily().copyBytesIfNecessary(),
          indexMaintainer.getEmptyKeyValueQualifier(), ts, finalEmptyColumnValue);
        indexUpdates.put(hTableInterfaceReference, indexPut);
        if (!ignoreWritingDeleteColumnsToIndex) {
          Delete deleteColumn = indexMaintainer.buildDeleteColumnMutation(indexPut, ts);
          if (deleteColumn != null) {
            indexUpdates.put(hTableInterfaceReference, deleteColumn);
          }
        }
        // Delete the current index row if the new index row key is different and the index is
        // not CDC. If the indexed vector does not change, its centroid and index row key also do
        // not change. Only a migration must then delete the row of the outgoing generation.
        boolean vectorUnchanged = indexMaintainer.isVectorUnchanged(currentVector, nextVector);
        if (currentDataRowState != null && !(vectorUnchanged && !indexMaintainer.isMigrating())) {
          ValueGetter currentDataRowVG = new IndexUtil.SimpleValueGetter(currentDataRowState);
          // Null if the current row has no index row, for example if its vector is null
          byte[] indexRowKeyForCurrentDataRow = vectorUnchanged
            ? indexPut.getRow()
            : indexMaintainer.buildRowKey(currentDataRowVG, rowKeyPtr, ts, encodedRegionName,
              currentVector);
          if (
            indexRowKeyForCurrentDataRow != null && !indexMaintainer.isCDCIndex()
              && Bytes.compareTo(indexPut.getRow(), indexRowKeyForCurrentDataRow) != 0
          ) {
            Mutation del = indexMaintainer.buildRowDeleteMutation(indexRowKeyForCurrentDataRow,
              IndexMaintainer.DeleteType.ALL_VERSIONS, ts);
            indexUpdates.put(hTableInterfaceReference, del);
          }
          if (indexMaintainer.isMigrating()) {
            deleteOutgoingIndexRow(indexMaintainer, currentDataRowVG, currentVector, rowKeyPtr, ts,
              encodedRegionName, indexPut.getRow(), indexRowKeyForCurrentDataRow,
              hTableInterfaceReference, indexUpdates);
          }
        }
      } else if (
        currentDataRowState != null
          && indexMaintainer.shouldPrepareIndexMutations(currentDataRowState, currentVector)
      ) {
        if (indexMaintainer.isCDCIndex()) {
          // CDC Index needs two a delete marker for referencing the data table
          // delete mutation with the right index row key, that is, the index row key
          // starting with ts
          Put cdcDataRowState = new Put(currentDataRowState.getRow());
          cdcDataRowState.addColumn(indexMaintainer.getDataEmptyKeyValueCF(),
            indexMaintainer.getEmptyKeyValueQualifierForDataTable(), ts, ByteUtil.EMPTY_BYTE_ARRAY);
          indexUpdates.put(hTableInterfaceReference, getDeleteIndexMutation(cdcDataRowState,
            indexMaintainer, ts, rowKeyPtr, encodedRegionName));
        } else {
          ValueGetter currentDataRowVG = new IndexUtil.SimpleValueGetter(currentDataRowState);
          Mutation del = indexMaintainer.buildRowDeleteMutation(indexMaintainer
            .buildRowKey(currentDataRowVG, rowKeyPtr, ts, encodedRegionName, currentVector),
            IndexMaintainer.DeleteType.ALL_VERSIONS, ts);
          indexUpdates.put(hTableInterfaceReference, del);
          if (indexMaintainer.isMigrating()) {
            deleteOutgoingIndexRow(indexMaintainer, currentDataRowVG, currentVector, rowKeyPtr, ts,
              encodedRegionName, null, del.getRow(), hTableInterfaceReference, indexUpdates);
          }
        }
      }
      if (
        scorecardDeltas != null && indexMaintainer.isVectorIndex() && !indexMaintainer.isMigrating()
      ) {
        ScorecardAccumulator.collect(indexMaintainer, currentDataRowState, currentVector,
          indexUpdates.get(hTableInterfaceReference), scorecardDeltas);
      }
    }
  }

  /**
   * During a migration, deletes the index row of the data row under the outgoing generation. If the
   * write or the delete of this update already uses that row key, this method does nothing.
   */
  private static void deleteOutgoingIndexRow(IndexMaintainer indexMaintainer,
    ValueGetter currentDataRowVG, ImmutableBytesWritable currentVector, ImmutableBytesPtr rowKeyPtr,
    long ts, byte[] encodedRegionName, byte[] writtenRowKey, byte[] deletedRowKey,
    HTableInterfaceReference hTableInterfaceReference,
    ListMultimap<HTableInterfaceReference, Mutation> indexUpdates) {
    byte[] outgoingRowKey = indexMaintainer.buildOutgoingRowKey(currentDataRowVG, rowKeyPtr, ts,
      encodedRegionName, currentVector);
    if (
      outgoingRowKey != null && !Bytes.equals(outgoingRowKey, writtenRowKey)
        && !Bytes.equals(outgoingRowKey, deletedRowKey)
    ) {
      indexUpdates.put(hTableInterfaceReference, indexMaintainer
        .buildRowDeleteMutation(outgoingRowKey, IndexMaintainer.DeleteType.ALL_VERSIONS, ts));
    }
  }

  /**
   * Generate the index update for a data row from the mutation that are obtained by merging the
   * previous data row state with the pending row mutation.
   */
  private void prepareIndexMutations(BatchMutateContext context, List<IndexMaintainer> maintainers,
    long ts) throws IOException {
    List<Pair<IndexMaintainer, HTableInterfaceReference>> indexTables =
      new ArrayList<>(maintainers.size());
    List<Pair<IndexMaintainer, VectorIndexManager>> graphIndexes = new ArrayList<>();
    for (IndexMaintainer indexMaintainer : maintainers) {
      if (indexMaintainer.isLocalIndex()) {
        continue;
      }
      if (indexMaintainer.getVectorIndexType() == VectorIndexType.HNSW) {
        // An HNSW index has no index table. The batch changes its graph after the commit
        graphIndexes.add(new Pair<>(indexMaintainer,
          context.hnswManagers.get(indexMaintainer.getLogicalIndexName())));
        continue;
      }
      if (
        !serializeCDCMutations && indexMaintainer.getIndexConsistency() != null
          && indexMaintainer.getIndexConsistency().isAsynchronous()
      ) {
        continue;
      }
      HTableInterfaceReference hTableInterfaceReference =
        new HTableInterfaceReference(new ImmutableBytesPtr(indexMaintainer.getIndexTableName()));
      indexTables.add(new Pair<>(indexMaintainer, hTableInterfaceReference));
      // Scorecards track only mutable vector indexes that are not in a migration.
      if (
        indexMaintainer.isVectorIndex() && !indexMaintainer.isMigrating() && !context.immutableRows
          && context.scorecardDeltas == null
      ) {
        context.scorecardDeltas = new HashMap<>();
        context.scorecardTimestamp = ts;
      }
    }
    for (Map.Entry<ImmutableBytesPtr, Pair<Put, Put>> entry : context.dataRowStates.entrySet()) {
      ImmutableBytesPtr rowKeyPtr = entry.getKey();
      Pair<Put, Put> dataRowState = entry.getValue();
      Put currentDataRowState = dataRowState.getFirst();
      Put nextDataRowState = dataRowState.getSecond();
      if (currentDataRowState == null && nextDataRowState == null) {
        continue;
      }
      for (Pair<IndexMaintainer, VectorIndexManager> graphIndex : graphIndexes) {
        // Evaluate the new vector before the commit. As for an IVF index, a malformed vector makes
        // the write fail. The graph change uses this result, so that a BSON document decodes once
        float[] next = nextDataRowState == null
          ? null
          : graphIndex.getFirst().getVectorAsFloats(
            new IndexUtil.SimpleValueGetter(nextDataRowState), HConstants.LATEST_TIMESTAMP, true);
        VectorIndexManager manager = graphIndex.getSecond();
        context.vectorIndexUpdates
          .add(() -> manager.onMutation(currentDataRowState, nextDataRowState, next));
      }
      ListMultimap<HTableInterfaceReference, Mutation> idxUpdates = ArrayListMultimap.create();
      generateIndexMutationsForRow(rowKeyPtr, currentDataRowState, nextDataRowState, ts,
        encodedRegionName, QueryConstants.UNVERIFIED_BYTES, indexTables, idxUpdates,
        context.scorecardDeltas);
      for (Map.Entry<HTableInterfaceReference, Mutation> idxUpdate : idxUpdates.entries()) {
        context.indexUpdates.put(idxUpdate.getKey(),
          new Pair<>(idxUpdate.getValue(), rowKeyPtr.get()));
      }
    }
  }

  /**
   * This method prepares unverified index mutations which are applied to index tables before the
   * data table is updated. In the three-phase update approach, in phase 1, the status of existing
   * index rows is set to "unverified" these rows will be deleted from the index table in phase 3),
   * and/or new put mutations are added with the unverified status. In phase 2, data table mutations
   * are applied. In phase 3, the status for an index table row is either set to "verified" or the
   * row is deleted.
   */
  private void preparePreIndexMutations(BatchMutateContext context, long batchTimestamp,
    PhoenixIndexMetaData indexMetaData) throws Throwable {
    List<IndexMaintainer> maintainers = indexMetaData.getIndexMaintainers();
    // get the current span, or just use a null-span to avoid a bunch of if statements
    Span current = PhoenixTracing.createSpan("phoenix.index.build.updates");
    try (Scope ignored = current.makeCurrent()) {
      current.addEvent("Built index updates, doing preStep");
      // The rest of this method is for handling global index updates
      context.indexUpdates =
        ArrayListMultimap.<HTableInterfaceReference, Pair<Mutation, byte[]>> create();
      prepareIndexMutations(context, maintainers, batchTimestamp);

      if (serializeCDCMutations) {
        prepareEventuallyConsistentIndexMutations(context, batchTimestamp, maintainers,
          compressCDCMutations);
      }

      context.preIndexUpdates = ArrayListMultimap.<HTableInterfaceReference, Mutation> create();
      int updateCount = 0;
      for (IndexMaintainer indexMaintainer : maintainers) {
        if (
          indexMaintainer.getIndexConsistency() != null
            && indexMaintainer.getIndexConsistency().isAsynchronous()
        ) {
          continue;
        }
        updateCount++;
        byte[] emptyCF = indexMaintainer.getEmptyKeyValueFamily().copyBytesIfNecessary();
        byte[] emptyCQ = indexMaintainer.getEmptyKeyValueQualifier();
        HTableInterfaceReference hTableInterfaceReference =
          new HTableInterfaceReference(new ImmutableBytesPtr(indexMaintainer.getIndexTableName()));
        List<Pair<Mutation, byte[]>> updates = context.indexUpdates.get(hTableInterfaceReference);
        for (Pair<Mutation, byte[]> update : updates) {
          Mutation m = update.getFirst();
          if (m instanceof Put) {
            if (indexMaintainer.isCDCIndex() && context.cdcPreMutationsBytes != null) {
              ImmutableBytesPtr dataRowKeyPtr = new ImmutableBytesPtr(update.getSecond());
              byte[] cdcMutationsBytes = context.cdcPreMutationsBytes.get(dataRowKeyPtr);
              if (cdcMutationsBytes != null) {
                ((Put) m).addColumn(QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES,
                  QueryConstants.CDC_INDEX_PRE_MUTATIONS_CQ_BYTES, batchTimestamp,
                  cdcMutationsBytes);
              }
            }
            // This will be done before the data table row is updated (i.e., in the first write
            // phase)
            context.preIndexUpdates.put(hTableInterfaceReference, m);
          } else if (IndexUtil.isDeleteFamily(m)) {
            // DeleteColumn is always accompanied by a Put so no need to make the index
            // row unverified again. Only do this for DeleteFamily
            // Set the status of the index row to "unverified"
            Put unverifiedPut = new Put(m.getRow());
            unverifiedPut.addColumn(emptyCF, emptyCQ, batchTimestamp,
              QueryConstants.UNVERIFIED_BYTES);
            if (indexMaintainer.isCDCIndex() && context.cdcPreMutationsBytes != null) {
              ImmutableBytesPtr dataRowKeyPtr = new ImmutableBytesPtr(update.getSecond());
              byte[] cdcMutationsBytes = context.cdcPreMutationsBytes.get(dataRowKeyPtr);
              if (cdcMutationsBytes != null) {
                unverifiedPut.addColumn(QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES,
                  QueryConstants.CDC_INDEX_PRE_MUTATIONS_CQ_BYTES, batchTimestamp,
                  cdcMutationsBytes);
              }
            }
            // This will be done before the data table row is updated (i.e., in the first write
            // phase)
            context.preIndexUpdates.put(hTableInterfaceReference, unverifiedPut);
          }
        }
      }
      current.setAttribute("phoenix.index.update.count", updateCount);
    } finally {
      current.end();
    }
  }

  /**
   * Prepares pre-phase and post-phase cdc mutations for eventually consistent indexes.
   * @param context           batch mutate context.
   * @param batchTimestamp    the timestamp to use for mutations.
   * @param maintainers       the list of index maintainers.
   * @param compressMutations whether to Snappy-compress the serialized proto bytes.
   * @throws IOException if there is an error.
   */
  private static void prepareEventuallyConsistentIndexMutations(BatchMutateContext context,
    long batchTimestamp, List<IndexMaintainer> maintainers, boolean compressMutations)
    throws IOException {
    // Store pre-index and post-index mutations for each data table rowkey
    Map<ImmutableBytesPtr, IndexMutationsProtos.IndexMutations.Builder> preBuilderMap =
      new HashMap<>();
    Map<ImmutableBytesPtr, IndexMutationsProtos.IndexMutations.Builder> postBuilderMap =
      new HashMap<>();

    for (IndexMaintainer indexMaintainer : maintainers) {
      if (
        indexMaintainer.getIndexConsistency() == null
          || !indexMaintainer.getIndexConsistency().isAsynchronous()
      ) {
        continue;
      }
      byte[] emptyCF = indexMaintainer.getEmptyKeyValueFamily().copyBytesIfNecessary();
      byte[] emptyCQ = indexMaintainer.getEmptyKeyValueQualifier();
      HTableInterfaceReference hTableInterfaceReference =
        new HTableInterfaceReference(new ImmutableBytesPtr(indexMaintainer.getIndexTableName()));
      List<Pair<Mutation, byte[]>> updates = context.indexUpdates.get(hTableInterfaceReference);
      for (Pair<Mutation, byte[]> update : updates) {
        Mutation m = update.getFirst();
        byte[] dataRowKey = update.getSecond();
        ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(dataRowKey);
        IndexMutationsProtos.IndexMutations.Builder preBuilder = preBuilderMap
          .computeIfAbsent(rowKeyPtr, k -> IndexMutationsProtos.IndexMutations.newBuilder());
        IndexMutationsProtos.IndexMutations.Builder postBuilder = postBuilderMap
          .computeIfAbsent(rowKeyPtr, k -> IndexMutationsProtos.IndexMutations.newBuilder());
        if (m instanceof Put) {
          preBuilder.addTables(ByteString.copyFrom(indexMaintainer.getIndexTableName()));
          byte[] preMutation =
            ProtobufUtil.toMutation(ClientProtos.MutationProto.MutationType.PUT, m).toByteArray();
          preBuilder.addMutations(ByteString.copyFrom(preMutation));
          if (!indexMaintainer.isUncovered()) {
            Put verifiedPut = new Put(m.getRow());
            verifiedPut.addColumn(emptyCF, emptyCQ, batchTimestamp, QueryConstants.VERIFIED_BYTES);
            postBuilder.addTables(ByteString.copyFrom(indexMaintainer.getIndexTableName()));
            byte[] postMutation = ProtobufUtil
              .toMutation(ClientProtos.MutationProto.MutationType.PUT, verifiedPut).toByteArray();
            postBuilder.addMutations(ByteString.copyFrom(postMutation));
          }
        } else {
          if (IndexUtil.isDeleteFamily(m)) {
            Put unverifiedPut = new Put(m.getRow());
            unverifiedPut.addColumn(emptyCF, emptyCQ, batchTimestamp,
              QueryConstants.UNVERIFIED_BYTES);
            preBuilder.addTables(ByteString.copyFrom(indexMaintainer.getIndexTableName()));
            byte[] preMutation = ProtobufUtil
              .toMutation(ClientProtos.MutationProto.MutationType.PUT, unverifiedPut).toByteArray();
            preBuilder.addMutations(ByteString.copyFrom(preMutation));
          }
          postBuilder.addTables(ByteString.copyFrom(indexMaintainer.getIndexTableName()));
          byte[] deleteMutation = ProtobufUtil
            .toMutation(ClientProtos.MutationProto.MutationType.DELETE, m).toByteArray();
          postBuilder.addMutations(ByteString.copyFrom(deleteMutation));
        }
      }
    }

    if (!preBuilderMap.isEmpty()) {
      context.cdcPreMutationsBytes = new HashMap<>();
      for (Map.Entry<ImmutableBytesPtr,
        IndexMutationsProtos.IndexMutations.Builder> entry : preBuilderMap.entrySet()) {
        ImmutableBytesPtr rowKey = entry.getKey();
        IndexMutationsProtos.IndexMutations.Builder builder = entry.getValue();
        if (builder.getTablesCount() != builder.getMutationsCount()) {
          throw new DoNotRetryIOException(
            "Pre-phase tables and mutations sizes do not match for row key. Tables size: "
              + builder.getTablesCount() + " , mutations size: " + builder.getMutationsCount());
        }
        if (builder.getTablesCount() > 0) {
          byte[] protoBytes = builder.build().toByteArray();
          context.cdcPreMutationsBytes.put(rowKey,
            compressMutations ? Snappy.compress(protoBytes) : protoBytes);
        }
      }
    }

    if (!postBuilderMap.isEmpty()) {
      context.cdcPostMutationsBytes = new HashMap<>();
      for (Map.Entry<ImmutableBytesPtr,
        IndexMutationsProtos.IndexMutations.Builder> entry : postBuilderMap.entrySet()) {
        ImmutableBytesPtr rowKey = entry.getKey();
        IndexMutationsProtos.IndexMutations.Builder builder = entry.getValue();
        if (builder.getTablesCount() != builder.getMutationsCount()) {
          throw new DoNotRetryIOException(
            "Post-phase tables and mutations sizes do not match for row key. Tables size: "
              + builder.getTablesCount() + " , mutations size: " + builder.getMutationsCount());
        }
        if (builder.getTablesCount() > 0) {
          byte[] protoBytes = builder.build().toByteArray();
          context.cdcPostMutationsBytes.put(rowKey,
            compressMutations ? Snappy.compress(protoBytes) : protoBytes);
        }
      }
    }
  }

  protected PhoenixIndexMetaData getPhoenixIndexMetaData(
    ObserverContext<RegionCoprocessorEnvironment> observerContext,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) throws IOException {
    IndexMetaData indexMetaData = this.builder.getIndexMetaData(miniBatchOp);
    if (!(indexMetaData instanceof PhoenixIndexMetaData)) {
      throw new DoNotRetryIOException(
        "preBatchMutateWithExceptions: indexMetaData is not an instance of "
          + PhoenixIndexMetaData.class.getName() + ", current table is:" + observerContext
            .getEnvironment().getRegion().getRegionInfo().getTable().getNameAsString());
    }
    return (PhoenixIndexMetaData) indexMetaData;
  }

  private void preparePostIndexMutations(BatchMutateContext context, long batchTimestamp,
    PhoenixIndexMetaData indexMetaData) {
    context.postIndexUpdates = ArrayListMultimap.<HTableInterfaceReference, Mutation> create();
    List<IndexMaintainer> maintainers = indexMetaData.getIndexMaintainers();
    for (IndexMaintainer indexMaintainer : maintainers) {
      if (
        indexMaintainer.getIndexConsistency() != null
          && indexMaintainer.getIndexConsistency().isAsynchronous()
      ) {
        continue;
      }
      byte[] emptyCF = indexMaintainer.getEmptyKeyValueFamily().copyBytesIfNecessary();
      byte[] emptyCQ = indexMaintainer.getEmptyKeyValueQualifier();
      HTableInterfaceReference hTableInterfaceReference =
        new HTableInterfaceReference(new ImmutableBytesPtr(indexMaintainer.getIndexTableName()));
      List<Pair<Mutation, byte[]>> updates = context.indexUpdates.get(hTableInterfaceReference);
      for (Pair<Mutation, byte[]> update : updates) {
        Mutation m = update.getFirst();
        if (m instanceof Put) {
          if (!indexMaintainer.isUncovered()) {
            Put verifiedPut = new Put(m.getRow());
            // Set the status of the index row to "verified"
            verifiedPut.addColumn(emptyCF, emptyCQ, batchTimestamp, QueryConstants.VERIFIED_BYTES);
            context.postIndexUpdates.put(hTableInterfaceReference, verifiedPut);
          }
        } else {
          context.postIndexUpdates.put(hTableInterfaceReference, m);
        }
      }
    }

    if (context.cdcPostMutationsBytes != null && !context.cdcPostMutationsBytes.isEmpty()) {
      for (IndexMaintainer indexMaintainer : maintainers) {
        if (!indexMaintainer.isCDCIndex()) {
          continue;
        }
        HTableInterfaceReference hTableInterfaceReference =
          new HTableInterfaceReference(new ImmutableBytesPtr(indexMaintainer.getIndexTableName()));
        List<Pair<Mutation, byte[]>> updates = context.indexUpdates.get(hTableInterfaceReference);
        for (Pair<Mutation, byte[]> update : updates) {
          Mutation m = update.getFirst();
          if (m instanceof Put) {
            ImmutableBytesPtr dataRowKeyPtr = new ImmutableBytesPtr(update.getSecond());
            byte[] cdcMutationsBytes = context.cdcPostMutationsBytes.get(dataRowKeyPtr);
            if (cdcMutationsBytes != null) {
              Put postPut = new Put(m.getRow());
              postPut.addColumn(QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES,
                QueryConstants.CDC_INDEX_POST_MUTATIONS_CQ_BYTES, batchTimestamp,
                cdcMutationsBytes);
              context.postIndexUpdates.put(hTableInterfaceReference, postPut);
            }
          }
        }
      }
    }
    // all cleanup will be done in postBatchMutateIndispensably()
  }

  private static void identifyIndexMaintainerTypes(PhoenixIndexMetaData indexMetaData,
    BatchMutateContext context) {
    for (IndexMaintainer indexMaintainer : indexMetaData.getIndexMaintainers()) {
      if (indexMaintainer.isImmutableRows()) {
        // Here we care if index is immutable in order to skip reading data table rows. However, if
        // the data table storage scheme does not agree with the index table storage scheme, we
        // cannot skip reading data table rows, and thus we cannot treat the index as immutable.
        // Consider the case where data table uses the single cell per column format and index
        // uses the single cell format. If the data table row is updated partially, we need to
        // read the data table row on disk to retrieve missing columns in the partial update to
        // build the full index row. Please note with the single cell format, the row has single
        // cell (and the empty cell)
        if (
          indexMaintainer.getDataImmutableStorageScheme() == indexMaintainer.getIndexStorageScheme()
        ) {
          context.immutableRows = true;
        }
      }
      if (indexMaintainer instanceof TransformMaintainer) {
        context.hasTransform = true;
      } else if (indexMaintainer.isLocalIndex()) {
        context.hasLocalIndex = true;
      } else if (indexMaintainer.isUncovered()) {
        context.hasUncoveredIndex = true;
      } else {
        context.hasGlobalIndex = true;
      }
    }
  }

  /**
   * Captures the TTL-related internal-scan attributes the client threads off the representative
   * mutation and deserializes the {@code _TTL} attribute into
   * {@link BatchMutateContext#ttlExpressionForBatch}.
   * <p>
   * Two things are captured:
   * <ul>
   * <li>The <b>empty-column CF/CQ</b> — threaded whenever an effective (non-NONE) literal TTL
   * applies, for both base tables and views. They are inert on the write path, so they are left on
   * the mutations.</li>
   * <li>The <b>{@code _TTL}</b> — deserialized once into {@code context.ttlExpressionForBatch}.
   * When needed for an internal scan, the expression is re-serialized from this field.</li>
   * </ul>
   * Must run before {@link #identifyMutationTypes} so that {@code context.hasStrictTTL()} is
   * available. A table has exactly one TTL kind and a batch never mixes views, so the deserialized
   * expression is uniform across the batch.
   */
  private void extractTTLKindForInternalScan(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) throws IOException {
    if (miniBatchOp.size() == 0) {
      return;
    }
    Mutation representative = miniBatchOp.getOperation(0);
    context.emptyCFForInternalScan =
      representative.getAttribute(BaseScannerRegionObserverConstants.EMPTY_COLUMN_FAMILY_NAME);
    context.emptyCQForInternalScan =
      representative.getAttribute(BaseScannerRegionObserverConstants.EMPTY_COLUMN_QUALIFIER_NAME);
    context.hasStrictTTL = isStrictTTLEnabled(miniBatchOp);

    byte[] ttlBytes = representative.getAttribute(BaseScannerRegionObserverConstants.TTL);
    if (ttlBytes == null) {
      return;
    }
    context.ttlExpressionForBatch = TTLExpressionFactory.create(ttlBytes);
  }

  private void identifyMutationTypes(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    BatchMutateContext context) throws IOException {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      Mutation m = miniBatchOp.getOperation(i);
      if (this.builder.returnResult(m) && miniBatchOp.size() == 1) {
        context.returnResult = true;
        byte[] returnResult = m.getAttribute(PhoenixIndexBuilderHelper.RETURN_RESULT);
        if (
          returnResult != null
            && Arrays.equals(returnResult, PhoenixIndexBuilderHelper.RETURN_RESULT_OLD_ROW)
        ) {
          context.returnOldRow = true;
        }
      }

      if (this.builder.isAtomicOp(m) || this.builder.returnResult(m)) {
        context.hasAtomic = true;
        if (context.hasRowDelete) {
          return;
        }
      } else if (m instanceof Delete) {
        CellScanner scanner = m.cellScanner();
        if (m.isEmpty()) {
          context.hasRowDelete = true;
        } else {
          while (scanner.advance()) {
            if (scanner.current().getType() == Cell.Type.DeleteFamily) {
              context.hasRowDelete = true;
              break;
            }
          }
        }
      }
      if (context.hasAtomic || context.returnResult) {
        return;
      }
    }
  }

  /**
   * Wait for the previous batches to complete. If any of the previous batch fails then this batch
   * will fail too and needs to be retried. The rows are locked by the caller.
   */
  private void waitForPreviousConcurrentBatch(TableName table, BatchMutateContext context)
    throws Throwable {
    for (BatchMutateContext lastContext : context.lastConcurrentBatchContext.values()) {
      BatchMutatePhase phase = lastContext.getCurrentPhase();
      if (phase == BatchMutatePhase.FAILED) {
        context.currentPhase = BatchMutatePhase.FAILED;
        break;
      } else if (phase == BatchMutatePhase.PRE) {
        CountDownLatch countDownLatch = lastContext.getCountDownLatch();
        if (countDownLatch == null) {
          // phase changed from PRE to either FAILED or POST
          if (lastContext.getCurrentPhase() == BatchMutatePhase.FAILED) {
            context.currentPhase = BatchMutatePhase.FAILED;
            break;
          }
          continue;
        }
        // Release the locks so that the previous concurrent mutation can go into the post phase
        unlockRows(context);
        // Wait for at most one concurrentMutationWaitDuration for each level in the dependency tree
        // of batches.
        // lastContext.getMaxPendingRowCount() is the depth of the subtree rooted at the batch
        // pointed by lastContext
        if (
          !countDownLatch.await(
            (lastContext.getMaxPendingRowCount() + 1) * concurrentMutationWaitDuration,
            TimeUnit.MILLISECONDS)
        ) {
          context.currentPhase = BatchMutatePhase.FAILED;
          LOG.debug(String.format("latch timeout context %s last %s", context, lastContext));
          break;
        }
        if (lastContext.getCurrentPhase() == BatchMutatePhase.FAILED) {
          context.currentPhase = BatchMutatePhase.FAILED;
          break;
        }
        // Acquire the locks again before letting the region proceed with data table updates
        lockRows(context);
        LOG.debug(String.format("context %s last %s exit phase %s", context, lastContext,
          lastContext.getCurrentPhase()));
      }
    }
    if (context.currentPhase == BatchMutatePhase.FAILED) {
      // This batch needs to be retried since one of the previous concurrent batches has not
      // completed yet.
      // Throwing an IOException will result in retries of this batch. Removal of reference counts
      // and
      // locks for the rows of this batch will be done in postBatchMutateIndispensably()
      throw new IOException("One of the previous concurrent mutations has not completed. "
        + "The batch needs to be retried " + table.getNameAsString());
    }
  }

  private boolean shouldSleep(BatchMutateContext context) {
    for (ImmutableBytesPtr ptr : context.rowsToLock) {
      for (Set set : batchesWithLastTimestamp) {
        if (set.contains(ptr)) {
          return true;
        }
      }
    }
    return false;
  }

  private long getBatchTimestamp(BatchMutateContext context, TableName table)
    throws InterruptedException {
    synchronized (this) {
      long ts = EnvironmentEdgeManager.currentTimeMillis();
      if (ts != lastTimestamp) {
        // The timestamp for this batch will be different from the last batch processed.
        lastTimestamp = ts;
        batchesWithLastTimestamp.clear();
        // Register a snapshot, not the live rowsToLock: this now runs before
        // releaseLocksForOnDupIgnoreMutations may structurally mutate rowsToLock (remove) outside
        // synchronized(this), which would corrupt a concurrent shouldSleep iteration under
        // synchronized(this). The snapshot is a superset of every later state (rowsToLock only
        // shrinks after lockRows), so shouldSleep stays conservative: at most an extra sleep, never
        // a missed one.
        batchesWithLastTimestamp.add(new HashSet<>(context.rowsToLock));
        return ts;
      } else {
        if (!shouldSleep(context)) {
          // There is no need to sleep as the last batches with the same timestamp
          // do not have a common row this batch
          batchesWithLastTimestamp.add(new HashSet<>(context.rowsToLock));
          return ts;
        }
      }
    }
    // Sleep for one millisecond. The sleep is necessary to get different timestamps
    // for concurrent batches that share common rows.
    Thread.sleep(1);
    LOG.debug("slept 1ms for " + table.getNameAsString());
    synchronized (this) {
      long ts = EnvironmentEdgeManager.currentTimeMillis();
      if (ts != lastTimestamp) {
        // The timestamp for this batch will be different from the last batch processed.
        lastTimestamp = ts;
        batchesWithLastTimestamp.clear();
      }
      // We do not have to check again if we need to sleep again since we got the next
      // timestamp while holding the row locks. This mean there cannot be a new
      // mutation with the same row attempting get the same timestamp
      batchesWithLastTimestamp.add(new HashSet<>(context.rowsToLock));
      return ts;
    }
  }

  public void preBatchMutateWithExceptions(ObserverContext<RegionCoprocessorEnvironment> c,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) throws Throwable {
    PhoenixIndexMetaData indexMetaData = getPhoenixIndexMetaData(c, miniBatchOp);
    BatchMutateContext context = new BatchMutateContext(indexMetaData.getClientVersion());
    setBatchMutateContext(c, context);
    identifyIndexMaintainerTypes(indexMetaData, context);
    extractTTLKindForInternalScan(miniBatchOp, context);
    identifyMutationTypes(miniBatchOp, context);
    context.populateOriginalMutations(miniBatchOp);

    if (context.hasRowDelete) {
      // Need to add cell tags to Delete Marker before we do any index processing
      // since we add tags to tables which doesn't have indexes also.
      ServerIndexUtil.setDeleteAttributes(miniBatchOp);
    }

    // Load the centroids of each IVF index and open the manager of each HNSW index before Phoenix
    // takes its row locks. A centroid cache miss reads SYSTEM.VECTOR_CENTROID. The batch must not
    // hold Phoenix row locks during that read. preBatchMutate runs while HBase holds the row locks
    // of the batch and the read lock of the region updates lock. Thus a slow first open of a
    // manager delays a memstore flush of the region, and the writes that wait for the flush. This
    // occurs one time for each region and index.
    for (IndexMaintainer indexMaintainer : indexMetaData.getIndexMaintainers()) {
      try {
        indexMaintainer.loadCentroids(null);
      } catch (SQLException e) {
        throw ClientUtil.createIOException("Unable to load vector index centroids", e);
      }
      if (indexMaintainer.getVectorIndexType() == VectorIndexType.HNSW) {
        if (context.hnswBatchStart == null) {
          // Record a time before the batch takes its timestamp. The batch changes the graphs only
          // after its commit. A flush that swaps before then gives its segment a replay start no
          // later than this time
          context.hnswBatchStart = EnvironmentEdgeManager.currentTimeMillis();
          synchronized (hnswBatches) {
            hnswBatches.merge(context.hnswBatchStart, 1, Integer::sum);
          }
        }
        // Keep the manager for the batch. If the manager closes, the batch does not open a new
        // manager while it holds its row locks
        VectorIndexManager manager = getVectorIndexManager(indexMaintainer.getLogicalIndexName());
        context.hnswManagers.put(indexMaintainer.getLogicalIndexName(), manager);
      }
    }

    // Exclusively lock all rows to do consistent writes over multiple tables
    // (i.e., the data and its index tables)
    populateRowsToLock(miniBatchOp, context);
    // early exit if it turns out we don't have any update for indexes
    if (context.rowsToLock.isEmpty()) {
      return;
    }
    lockRows(context);
    // acquired the locks, move to the next phase PRE
    context.currentPhase = BatchMutatePhase.PRE;
    long onDupCheckTime = 0;

    // Compute the batch timestamp now, while holding the row locks and before the current-row read,
    // so the internal current-row scan can anchor its TTL masking clock at exactly the timestamp
    // the
    // index is built at (see getCurrentRowStates). getBatchTimestamp only needs the locked rows,
    // which are already populated, and the "got the next timestamp while holding the row locks"
    // invariant still holds since the locks are held through the rest of this method.
    TableName table = c.getEnvironment().getRegion().getRegionInfo().getTable();
    long batchTimestamp = getBatchTimestamp(context, table);

    if (
      context.hasAtomic || context.returnResult || context.hasGlobalIndex
        || context.hasUncoveredIndex || context.hasTransform || context.hasStrictConditionalTTL()
    ) {
      // Retrieve the current row states from the data table while holding the lock.
      // This is needed for both atomic mutations and global indexes
      long start = EnvironmentEdgeManager.currentTimeMillis();
      context.dataRowStates =
        new HashMap<ImmutableBytesPtr, Pair<Put, Put>>(context.rowsToLock.size());
      if (
        !context.immutableRows && context.hasGlobalIndex || context.hasTransform
          || context.hasAtomic || context.returnResult || context.hasRowDelete
          || context.hasStrictConditionalTTL()
          || !context.immutableRows && context.hasUncoveredIndex
            && isPartialUncoveredIndexMutation(indexMetaData, miniBatchOp)
          || context.immutableRows && (context.hasGlobalIndex || context.hasUncoveredIndex)
            && isPartialGlobalIndexMutation(indexMetaData, miniBatchOp)
      ) {
        getCurrentRowStates(c, context, batchTimestamp);
      }
      onDupCheckTime += (EnvironmentEdgeManager.currentTimeMillis() - start);
    }

    if (context.hasStrictConditionalTTL()) {
      // If the table has conditional TTL, then before making any update to a row
      // we need to evaluate the ttl expression to check if the current row version has
      // expired. If the current row version has expired then the incoming mutation has to
      // be treated like inserting a new row. Do this before applying atomic upserts since
      // this can affect ON DUPLICATE KEY clauses in the upsert statement.
      updateMutationsForConditionalTTL(miniBatchOp, context);
    }

    if (context.hasAtomic || context.returnResult) {
      long start = EnvironmentEdgeManager.currentTimeMillis();
      // add the mutations for conditional updates to the mini batch
      addOnDupMutationsToBatch(miniBatchOp, context);

      // release locks for ON DUPLICATE KEY IGNORE since we won't be changing those rows
      // this is needed so that we can exit early
      releaseLocksForOnDupIgnoreMutations(miniBatchOp, context);
      onDupCheckTime += (EnvironmentEdgeManager.currentTimeMillis() - start);
      metricSource.updateDuplicateKeyCheckTime(dataTableName, onDupCheckTime);

      // early exit if we are not changing any rows
      if (context.rowsToLock.isEmpty()) {
        // The result of this batch may be based on the uncommitted state of a previous concurrent
        // batch, so wait for that batch to complete before returning
        if (context.lastConcurrentBatchContext != null) {
          waitForPreviousConcurrentBatch(table, context);
        }
        return;
      }
    }

    // Update the timestamps of the data table mutations to prevent overlapping timestamps
    // (which prevents index inconsistencies as this case is not handled).
    setTimestamps(miniBatchOp, builder, batchTimestamp, context.hasStrictConditionalTTL());
    if (context.hasGlobalIndex || context.hasUncoveredIndex || context.hasTransform) {
      // Prepare next data rows states for pending mutations (for global indexes)
      prepareDataRowStates(c, miniBatchOp, context, batchTimestamp);
      // early exit if it turns out we don't have any edits
      long start = EnvironmentEdgeManager.currentTimeMillis();
      preparePreIndexMutations(context, batchTimestamp, indexMetaData);
      metricSource.updateIndexPrepareTime(dataTableName,
        EnvironmentEdgeManager.currentTimeMillis() - start);
      // Release the locks before making RPC calls for index updates
      unlockRows(context);
      // Do the first phase index updates
      doPre(context);
      // Acquire the locks again before letting the region proceed with data table updates
      lockRows(context);
      if (context.lastConcurrentBatchContext != null) {
        waitForPreviousConcurrentBatch(table, context);
      }
      preparePostIndexMutations(context, batchTimestamp, indexMetaData);
    }
    if (context.hasLocalIndex) {
      // Group all the updates for a single row into a single update to be processed (for local
      // indexes)
      Collection<? extends Mutation> mutations = groupMutations(miniBatchOp, context);
      handleLocalIndexUpdates(table, miniBatchOp, mutations, indexMetaData);
    }
    if (failDataTableUpdatesForTesting) {
      throw new DoNotRetryIOException("Simulating the data table write failure");
    }
  }

  /**
   * In case of ON DUPLICATE KEY IGNORE, if the row already exists no mutations will be generated so
   * release the row lock.
   */
  private void releaseLocksForOnDupIgnoreMutations(
    MiniBatchOperationInProgress<Mutation> miniBatchOp, BatchMutateContext context) {
    for (int i = 0; i < miniBatchOp.size(); i++) {
      if (!isAtomicOperationComplete(miniBatchOp.getOperationStatus(i))) {
        continue;
      }
      Mutation m = miniBatchOp.getOperation(i);
      if (!this.builder.isAtomicOp(m) && !this.builder.returnResult(m)) {
        continue;
      }
      ImmutableBytesPtr row = new ImmutableBytesPtr(m.getRow());
      Iterator<RowLock> rowLockIterator = context.rowLocks.iterator();
      while (rowLockIterator.hasNext()) {
        RowLock rowLock = rowLockIterator.next();
        ImmutableBytesPtr rowKey = rowLock.getRowKey();
        if (row.equals(rowKey)) {
          PendingRow pendingRow = context.addedToPendingRows ? pendingRows.get(rowKey) : null;
          if (pendingRow != null) {
            // This batch will not update the row, so the batch it was chained behind becomes the
            // last batch for the row again
            BatchMutateContext prevContext = context.lastConcurrentBatchContext == null
              ? null
              : context.lastConcurrentBatchContext.get(rowKey);
            pendingRow.removeAndRestorePrevCtx(context, prevContext);
          }
          rowLock.release();
          rowLockIterator.remove();
          context.rowsToLock.remove(row);
          break;
        }
      }
    }
  }

  private void setBatchMutateContext(ObserverContext<RegionCoprocessorEnvironment> c,
    BatchMutateContext context) {
    this.batchMutateContext.set(context);
  }

  private BatchMutateContext
    getBatchMutateContext(ObserverContext<RegionCoprocessorEnvironment> c) {
    return this.batchMutateContext.get();
  }

  private void removeBatchMutateContext(ObserverContext<RegionCoprocessorEnvironment> c) {
    this.batchMutateContext.remove();
  }

  @Override
  public void preWALAppend(ObserverContext<RegionCoprocessorEnvironment> c, WALKey key,
    WALEdit edit) {
    if (shouldWALAppend) {
      BatchMutateContext context = getBatchMutateContext(c);
      appendMutationAttributesToWALKey(key, context);
    }
  }

  public void appendMutationAttributesToWALKey(WALKey key,
    IndexRegionObserver.BatchMutateContext context) {
    if (context != null && context.getOriginalMutations().size() > 0) {
      Mutation firstMutation = context.getOriginalMutations().get(0);
      Map<String, byte[]> attrMap = firstMutation.getAttributesMap();
      for (MutationState.MutationMetadataType metadataType : MutationState.MutationMetadataType
        .values()) {
        String metadataTypeKey = metadataType.toString();
        if (attrMap.containsKey(metadataTypeKey)) {
          IndexRegionObserver.appendToWALKey(key, metadataTypeKey, attrMap.get(metadataTypeKey));
        }
      }
    }
  }

  /**
   * When this hook is called, all the rows in the batch context are locked if the batch of
   * mutations is successful. Because the rows are locked, we can safely make updates to pending row
   * states in memory and perform the necessary cleanup in that case. However, when the batch fails,
   * then some of the rows may not be locked. In that case, we remove the pending row states from
   * the concurrent hash map without updating them since pending rows states become invalid when a
   * batch fails.
   */
  @Override
  public void postBatchMutateIndispensably(ObserverContext<RegionCoprocessorEnvironment> c,
    MiniBatchOperationInProgress<Mutation> miniBatchOp, final boolean success) throws IOException {
    if (this.disabled) {
      return;
    }
    BatchMutateContext context = getBatchMutateContext(c);
    if (context == null) {
      return;
    }
    try {
      // The rows are added to pendingRows only if getCurrentRowStates ran for this batch
      if (context.addedToPendingRows) {
        removePendingRows(context);
      }
      if (success) {
        // The previous batches are only needed to skip over this batch if it fails
        context.lastConcurrentBatchContext = null;
        // Apply the graph changes before the batch releases its row locks. Thus the changes to one
        // row apply in the order of their commits
        for (Runnable update : context.vectorIndexUpdates) {
          update.run();
        }
        context.currentPhase = BatchMutatePhase.POST;
        if ((context.hasAtomic || context.returnResult) && miniBatchOp.size() == 1) {
          if (!isAtomicOperationComplete(miniBatchOp.getOperationStatus(0))) {
            byte[] retVal = PInteger.INSTANCE.toBytes(1);
            Cell cell = PhoenixKeyValueUtil.newKeyValue(miniBatchOp.getOperation(0).getRow(),
              Bytes.toBytes(UPSERT_CF), Bytes.toBytes(UPSERT_STATUS_CQ), 0, retVal, 0,
              retVal.length);
            List<Cell> cells = new ArrayList<>();
            cells.add(cell);

            if (!context.returnOldRow) {
              addCellsIfResultReturned(miniBatchOp, context.returnResult, cells,
                context.currColumnCellExprMap, false);
            } else {
              addCellsIfResultReturned(miniBatchOp, context.returnResult, cells,
                context.oldRowColumnCellExprMap, true);
            }

            Result result = Result.create(cells);
            miniBatchOp.setOperationStatus(0, new OperationStatus(SUCCESS, result));
          }
        }
      } else {
        context.currentPhase = BatchMutatePhase.FAILED;
      }
      context.countDownAllLatches();
      if (context.indexUpdates != null) {
        context.indexUpdates.clear();
      }
      unlockRows(context);
      this.builder.batchCompleted(miniBatchOp);

      if (success) { // The pre-index and data table updates are successful, and now, do post index
                     // updates
        if (context.scorecardDeltas != null) {
          ScorecardAccumulator.getInstance(c.getEnvironment().getConfiguration())
            .accumulate(context.scorecardDeltas, context.scorecardTimestamp);
        }
        doPost(c, context);
      }
    } finally {
      if (context.hnswBatchStart != null) {
        synchronized (hnswBatches) {
          hnswBatches.computeIfPresent(context.hnswBatchStart, (t, n) -> n == 1 ? null : n - 1);
        }
      }
      removeBatchMutateContext(c);
    }
  }

  /**
   * If the result needs to be returned for the given update operation, identify the appropriate row
   * cells and add them to the input list of cells. The method can return either the updated row
   * cells (for ROW return type) or the original row cells (for OLD_ROW return type).
   * @param miniBatchOp           Batch of mutations getting applied to region.
   * @param returnResult          Whether the result should be returned to the client.
   * @param cells                 The list of cells to be returned back to the client.
   * @param currColumnCellExprMap The map containing column reference to cell mappings. This can be
   *                              either the current/updated state (for ROW) or the original state
   *                              (for OLD_ROW) depending on the return type requested.
   */
  private static void addCellsIfResultReturned(MiniBatchOperationInProgress<Mutation> miniBatchOp,
    boolean returnResult, List<Cell> cells,
    Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap, boolean retainOldRow) {
    if (returnResult) {
      if (currColumnCellExprMap == null) {
        return;
      }
      Mutation mutation = miniBatchOp.getOperation(0);
      if (mutation instanceof Put && !retainOldRow) {
        updateColumnCellExprMap(mutation, currColumnCellExprMap);
      }
      Mutation[] mutations = miniBatchOp.getOperationsFromCoprocessors(0);
      if (mutations != null && !retainOldRow) {
        for (Mutation m : mutations) {
          updateColumnCellExprMap(m, currColumnCellExprMap);
        }
      }
      for (Pair<Cell, Boolean> cellPair : currColumnCellExprMap.values()) {
        cells.add(cellPair.getFirst());
      }
      cells.sort(CellComparator.getInstance());
    }
  }

  /**
   * Update the contents of {@code currColumnCellExprMap} based on the mutation that was
   * successfully applied to the row.
   * @param mutation              The Mutation object which is applied to the row.
   * @param currColumnCellExprMap The map of column to cell reference.
   */
  private static void updateColumnCellExprMap(Mutation mutation,
    Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap) {
    if (mutation != null) {
      for (Map.Entry<byte[], List<Cell>> entry : mutation.getFamilyCellMap().entrySet()) {
        for (Cell entryCell : entry.getValue()) {
          byte[] family = CellUtil.cloneFamily(entryCell);
          byte[] qualifier = CellUtil.cloneQualifier(entryCell);
          ColumnReference colRef = new ColumnReference(family, qualifier);
          if (mutation instanceof Put) {
            currColumnCellExprMap.put(colRef, new Pair<>(entryCell, null));
          } else if (mutation instanceof Delete) {
            currColumnCellExprMap.remove(colRef);
          }
        }
      }
    }
  }

  private void doPost(ObserverContext<RegionCoprocessorEnvironment> c, BatchMutateContext context)
    throws IOException {
    long start = EnvironmentEdgeManager.currentTimeMillis();

    try {
      if (failPostIndexUpdatesForTesting) {
        throw new DoNotRetryIOException(
          "Simulating the last (i.e., post) index table write failure");
      }
      doIndexWritesWithExceptions(context, true);
      metricSource.updatePostIndexUpdateTime(dataTableName,
        EnvironmentEdgeManager.currentTimeMillis() - start);
    } catch (Throwable e) {
      metricSource.updatePostIndexUpdateFailureTime(dataTableName,
        EnvironmentEdgeManager.currentTimeMillis() - start);
      metricSource.incrementPostIndexUpdateFailures(dataTableName);
      // Ignore the failures in the third write phase
    }
  }

  private void doIndexWritesWithExceptions(BatchMutateContext context, boolean post)
    throws IOException {
    ListMultimap<HTableInterfaceReference, Mutation> indexUpdates =
      post ? context.postIndexUpdates : context.preIndexUpdates;
    // short circuit, if we don't need to do any work

    if (context == null || indexUpdates == null || indexUpdates.isEmpty()) {
      return;
    }

    // get the current span, or just use a null-span to avoid a bunch of if statements
    Span current = PhoenixTracing.createSpan("phoenix.index.write." + (post ? "post" : "pre"));
    try (Scope ignored = current.makeCurrent()) {
      current
        .addEvent("Actually doing " + (post ? "post" : "pre") + " index update for first time");
      if (post) {
        postWriter.write(indexUpdates, false, context.clientVersion);
      } else {
        preWriter.write(indexUpdates, false, context.clientVersion);
      }
    } finally {
      current.end();
    }
  }

  private void removePendingRows(BatchMutateContext context) {
    for (ImmutableBytesPtr rowKey : context.rowsToLock) {
      PendingRow pendingRow = pendingRows.get(rowKey);
      if (pendingRow != null) {
        pendingRow.remove();
      }
    }
  }

  private void doPre(BatchMutateContext context) throws IOException {
    long start = 0;
    try {
      start = EnvironmentEdgeManager.currentTimeMillis();
      if (failPreIndexUpdatesForTesting) {
        throw new DoNotRetryIOException(
          "Simulating the first (i.e., pre) index table write failure");
      }
      doIndexWritesWithExceptions(context, false);
      metricSource.updatePreIndexUpdateTime(dataTableName,
        EnvironmentEdgeManager.currentTimeMillis() - start);
    } catch (Throwable e) {
      metricSource.updatePreIndexUpdateFailureTime(dataTableName,
        EnvironmentEdgeManager.currentTimeMillis() - start);
      metricSource.incrementPreIndexUpdateFailures(dataTableName);
      // Re-acquire all locks since we released them before making index updates
      // Removal of reference counts and locks for the rows of this batch will be
      // done in postBatchMutateIndispensably()
      lockRows(context);
      rethrowIndexingException(e);
    }
  }

  private void extractExpressionsAndColumns(DataInputStream input,
    List<Pair<PTable, List<Expression>>> operations, final Set<ColumnReference> colsReadInExpr)
    throws IOException {
    while (true) {
      ExpressionVisitor<Void> visitor = new StatelessTraverseAllExpressionVisitor<Void>() {
        @Override
        public Void visit(KeyValueColumnExpression expression) {
          colsReadInExpr.add(
            new ColumnReference(expression.getColumnFamily(), expression.getColumnQualifier()));
          return null;
        }
      };
      try {
        int nExpressions = WritableUtils.readVInt(input);
        List<Expression> expressions = Lists.newArrayListWithExpectedSize(nExpressions);
        for (int i = 0; i < nExpressions; i++) {
          Expression expression =
            ExpressionType.values()[WritableUtils.readVInt(input)].newInstance();
          expression.readFields(input);
          expressions.add(expression);
          expression.accept(visitor);
        }
        PTableProtos.PTable tableProto = PTableProtos.PTable.parseDelimitedFrom(input);
        PTable table = PTableImpl.createFromProto(tableProto);
        operations.add(new Pair<>(table, expressions));
      } catch (EOFException e) {
        break;
      }
    }
  }

  /**
   * This function has been adapted from PhoenixIndexBuilder#executeAtomicOp(). The critical
   * difference being that the code in PhoenixIndexBuilder#executeAtomicOp() generates the mutations
   * by reading the latest data table row from HBase but in order to correctly support concurrent
   * index mutations we need to always read the latest data table row from memory. It takes in an
   * atomic Put mutation and generates a list of Put and Delete mutations. The mutation list will be
   * empty in two cases: 1) ON DUPLICATE KEY IGNORE and the row already exists; 2) ON DUPLICATE KEY
   * UPDATE if CASE expression is specified and in each of them the new value is the same as the old
   * value in the ELSE-clause. Otherwise, we will generate one Put mutation and optionally one
   * Delete mutation (with DeleteColumn type cells for all columns set to null).
   */
  private List<Mutation> generateOnDupMutations(BatchMutateContext context, Put atomicPut,
    MiniBatchOperationInProgress<Mutation> miniBatchOp) throws IOException {
    List<Mutation> mutations = Lists.newArrayListWithExpectedSize(2);
    byte[] opBytes = atomicPut.getAttribute(ATOMIC_OP_ATTRIB);
    byte[] returnResult = atomicPut.getAttribute(RETURN_RESULT);
    if ((opBytes == null && returnResult == null) || (opBytes == null && miniBatchOp.size() != 1)) {
      // Unexpected
      // Either mutation should be atomic by providing non-null ON DUPLICATE KEY, or
      // if the result needs to be returned, only single row must be updated as part of
      // the batch mutation.
      return null;
    }
    Put put = null;
    Delete delete = null;

    // mutations returned by this function will have the LATEST timestamp
    // later these timestamps will be updated by the IndexRegionObserver#setTimestamps() function
    long ts = HConstants.LATEST_TIMESTAMP;

    // store current cells into a map where the key is ColumnReference of the column family and
    // column qualifier, and value is a pair of cell and a boolean. The value of the boolean
    // will be true if the expression is CaseExpression and Else-clause is evaluated to be
    // true, will be null if there is no expression on this column, otherwise false
    Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap = new HashMap<>();

    byte[] rowKey = atomicPut.getRow();
    ImmutableBytesPtr rowKeyPtr = new ImmutableBytesPtr(rowKey);
    // Get the latest data row state
    Pair<Put, Put> dataRowState = context.dataRowStates.get(rowKeyPtr);
    Put currentDataRowState = dataRowState != null ? dataRowState.getFirst() : null;

    // Create separate map for old row data when OLD_ROW is requested
    // This must be done before any conditional update logic to preserve original state
    if (context.returnResult && context.returnOldRow && currentDataRowState != null) {
      context.oldRowColumnCellExprMap = new HashMap<>();
      updateCurrColumnCellExpr(currentDataRowState, context.oldRowColumnCellExprMap);
    }

    // if result needs to be returned but the DML does not have ON DUPLICATE KEY present,
    // perform the mutation and return the result.
    if (opBytes == null) {
      mutations.add(atomicPut);
      updateCurrColumnCellExpr(currentDataRowState != null ? currentDataRowState : atomicPut,
        currColumnCellExprMap);
      if (context.returnResult) {
        context.currColumnCellExprMap = currColumnCellExprMap;
      }
      return mutations;
    }

    if (PhoenixIndexBuilderHelper.isDupKeyIgnore(opBytes)) {
      if (currentDataRowState == null) {
        // new row
        mutations.add(atomicPut);
        updateCurrColumnCellExpr(atomicPut, currColumnCellExprMap);
      } else {
        updateCurrColumnCellExpr(currentDataRowState, currColumnCellExprMap);
      }
      if (context.returnResult) {
        context.currColumnCellExprMap = currColumnCellExprMap;
      }
      return mutations;
    }

    boolean isUpdateOnly =
      atomicPut.getAttribute(PhoenixIndexBuilderHelper.ATOMIC_OP_UPDATE_ONLY_ATTRIB) != null;
    if (isUpdateOnly && currentDataRowState == null) {
      // UPDATE_ONLY: If row doesn't exist, do nothing
      if (context.returnResult) {
        context.currColumnCellExprMap = currColumnCellExprMap;
      }
      return Collections.emptyList();
    }

    ByteArrayInputStream stream = new ByteArrayInputStream(opBytes);
    DataInputStream input = new DataInputStream(stream);
    boolean skipFirstOp = input.readBoolean();
    short repeat = input.readShort();

    List<Pair<PTable, List<Expression>>> operations = Lists.newArrayListWithExpectedSize(3);
    final Set<ColumnReference> colsReadInExpr = new HashSet<>();
    // deserialize the conditional update expressions and
    // extract the columns that are read in the conditional expressions
    extractExpressionsAndColumns(input, operations, colsReadInExpr);
    int estimatedSize = colsReadInExpr.size();

    // initialized to either the incoming new row or the current row
    // stores the intermediate values as we apply conditional update expressions
    List<Cell> flattenedCells;
    // read the column values requested in the get from the current data row
    List<Cell> cells = IndexUtil.readColumnsFromRow(currentDataRowState, colsReadInExpr);

    if (currentDataRowState == null) { // row doesn't exist
      updateCurrColumnCellExpr(atomicPut, currColumnCellExprMap);
      if (skipFirstOp) {
        if (operations.size() <= 1 && repeat <= 1) {
          // early exit since there is only one ON DUPLICATE KEY UPDATE
          // clause which is ignored because the row doesn't exist so
          // simply use the values in UPSERT VALUES
          mutations.add(atomicPut);
          if (context.returnResult) {
            context.currColumnCellExprMap = currColumnCellExprMap;
          }
          return mutations;
        }
        // If there are multiple ON DUPLICATE KEY UPDATE on a new row,
        // the first one is skipped
        repeat--;
      }
      // Base current state off of new row
      flattenedCells = flattenCells(atomicPut);
    } else {
      // Base current state off of existing row
      flattenedCells = cells;
      // store all current cells from currentDataRowState
      updateCurrColumnCellExpr(currentDataRowState, currColumnCellExprMap);
    }

    if (context.returnResult) {
      context.currColumnCellExprMap = currColumnCellExprMap;
    }

    MultiKeyValueTuple tuple = new MultiKeyValueTuple(flattenedCells);
    ImmutableBytesWritable ptr = new ImmutableBytesWritable();

    // for each conditional upsert in the batch
    for (int opIndex = 0; opIndex < operations.size(); opIndex++) {
      Pair<PTable, List<Expression>> operation = operations.get(opIndex);
      PTable table = operation.getFirst();
      List<Expression> expressions = operation.getSecond();
      for (int j = 0; j < repeat; j++) { // repeater loop
        ptr.set(rowKey);
        // Sort the list of cells (if they've been flattened in which case they're
        // not necessarily ordered correctly).
        if (flattenedCells != null) {
          Collections.sort(flattenedCells, CellComparator.getInstance());
        }
        PRow row = table.newRow(GenericKeyValueBuilder.INSTANCE, ts, ptr, false);
        int adjust = table.getBucketNum() == null ? 1 : 2;
        for (int i = 0; i < expressions.size(); i++) {
          Expression expression = expressions.get(i);
          ptr.set(EMPTY_BYTE_ARRAY);
          expression.evaluate(tuple, ptr);
          PColumn column = table.getColumns().get(i + adjust);
          // The bytes of the value use the sort order of the expression, not of the column.
          Object value = expression.isNullable()
            ? null
            : expression.getDataType().toObject(ptr, expression.getSortOrder());
          // The expression type can differ from the column type. The code below checks the size
          // and converts the value to the column type and sort order.
          if (
            !column.getDataType().isSizeCompatible(ptr, value, column.getDataType(),
              expression.getSortOrder(), expression.getMaxLength(), expression.getScale(),
              column.getMaxLength(), column.getScale())
          ) {
            throw new DataExceedsCapacityException(column.getDataType(), column.getMaxLength(),
              column.getScale(), column.getName().getString());
          }
          column.getDataType().coerceBytes(ptr, value, expression.getDataType(),
            expression.getMaxLength(), expression.getScale(), expression.getSortOrder(),
            column.getMaxLength(), column.getScale(), column.getSortOrder(),
            table.rowKeyOrderOptimizable());
          byte[] bytes = ByteUtil.copyKeyBytesIfNecessary(ptr);
          row.setValue(column, bytes);

          // If the column exist in currColumnCellExprMap, set the boolean value in the
          // map to be true if the expression is CaseExpression and the Else-clause is
          // evaluated to be true
          ColumnReference colRef = new ColumnReference(column.getFamilyName().getBytes(),
            column.getColumnQualifierBytes());
          if (currColumnCellExprMap.containsKey(colRef)) {
            Pair<Cell, Boolean> valuePair = currColumnCellExprMap.get(colRef);
            if (
              expression instanceof CaseExpression
                && ((CaseExpression) expression).evaluateIndexOf(tuple, ptr)
                    == expression.getChildren().size() - 1
            ) {
              valuePair.setSecond(true);
            } else {
              valuePair.setSecond(false);
            }
          }
        }
        List<Cell> updatedCells = Lists.newArrayListWithExpectedSize(estimatedSize);
        List<Mutation> newMutations = row.toRowMutations();
        for (Mutation source : newMutations) {
          flattenCells(source, updatedCells);
        }
        // update the cells to the latest values calculated above
        flattenedCells = mergeCells(flattenedCells, updatedCells);
        // we need to retrieve empty cell later on which relies on binary search
        flattenedCells.sort(CellComparator.getInstance());
        tuple.setKeyValues(flattenedCells);
      }
      // Repeat only applies to first statement
      repeat = 1;
    }

    put = new Put(rowKey);
    delete = new Delete(rowKey);
    transferAttributes(atomicPut, put);
    transferAttributes(atomicPut, delete);
    for (int i = 0; i < tuple.size(); i++) {
      Cell cell = tuple.getValue(i);
      if (cell.getType() == Cell.Type.Put) {
        if (checkCellNeedUpdate(cell, currColumnCellExprMap)) {
          put.add(cell);
        }
      } else {
        delete.add(cell);
      }
    }
    if (!put.isEmpty() || !delete.isEmpty()) {
      PTable table = operations.get(0).getFirst();
      addEmptyKVCellToPut(put, tuple, table);
    }

    if (!put.isEmpty()) {
      mutations.add(put);
    }
    if (!delete.isEmpty()) {
      mutations.add(delete);
    }

    return mutations;
  }

  /**
   * Create or Update ColumnRef to Cell map based on the Put mutation.
   * @param put                   The Put mutation representing the current or new/updated state of
   *                              the row.
   * @param currColumnCellExprMap ColumnRef to Cell mapping for all the cells involved in the given
   *                              mutation.
   */
  private static void updateCurrColumnCellExpr(Put put,
    Map<ColumnReference, Pair<Cell, Boolean>> currColumnCellExprMap) {
    if (put == null) {
      return;
    }
    for (Map.Entry<byte[], List<Cell>> entry : put.getFamilyCellMap().entrySet()) {
      for (Cell cell : entry.getValue()) {
        byte[] family = CellUtil.cloneFamily(cell);
        byte[] qualifier = CellUtil.cloneQualifier(cell);
        ColumnReference colRef = new ColumnReference(family, qualifier);
        currColumnCellExprMap.put(colRef, new Pair<>(cell, null));
      }
    }
  }

  private void addEmptyKVCellToPut(Put put, MultiKeyValueTuple tuple, PTable table)
    throws IOException {
    byte[] emptyCF = SchemaUtil.getEmptyColumnFamily(table);
    byte[] emptyCQ = EncodedColumnsUtil.getEmptyKeyValueInfo(table).getFirst();
    Cell emptyKVCell = tuple.getValue(emptyCF, emptyCQ);
    if (emptyKVCell != null) {
      put.add(emptyKVCell);
    }
  }

  private static List<Cell> flattenCells(Mutation m) {
    List<Cell> flattenedCells = new ArrayList<>();
    flattenCells(m, flattenedCells);
    return flattenedCells;
  }

  private static void flattenCells(Mutation m, List<Cell> flattenedCells) {
    for (List<Cell> cells : m.getFamilyCellMap().values()) {
      flattenedCells.addAll(cells);
    }
  }

  /**
   * This function is to check if a cell need to be updated, based on the current cells' values. The
   * cell will not be updated only if the column exist in the expression in which CASE is specified
   * and the new value is the same as the old value in the ELSE-clause, otherwise it should be
   * updated.
   * @param cell           the cell with new value to be checked
   * @param colCellExprMap the column reference map with cell current value
   * @return true if the cell need update, false otherwise
   */
  private boolean checkCellNeedUpdate(Cell cell,
    Map<ColumnReference, Pair<Cell, Boolean>> colCellExprMap) {
    byte[] family = CellUtil.cloneFamily(cell);
    byte[] qualifier = CellUtil.cloneQualifier(cell);
    ColumnReference colRef = new ColumnReference(family, qualifier);

    // if cell not exist in the map, meaning that they are new and need update
    if (colCellExprMap.isEmpty() || !colCellExprMap.containsKey(colRef)) {
      return true;
    }

    Pair<Cell, Boolean> valuePair = colCellExprMap.get(colRef);
    Boolean isInCaseExpressionElseClause = valuePair.getSecond();
    if (isInCaseExpressionElseClause == null) {
      return false;
    }
    if (!isInCaseExpressionElseClause) {
      return true;
    }
    Cell oldCell = valuePair.getFirst();
    ImmutableBytesPtr newValuePtr =
      new ImmutableBytesPtr(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength());
    ImmutableBytesPtr oldValuePtr = new ImmutableBytesPtr(oldCell.getValueArray(),
      oldCell.getValueOffset(), oldCell.getValueLength());
    return !Bytes.equals(oldValuePtr.get(), oldValuePtr.getOffset(), oldValuePtr.getLength(),
      newValuePtr.get(), newValuePtr.getOffset(), newValuePtr.getLength());
  }

  /**
   * ensure that the generated mutations have all the attributes like schema
   */
  private static void transferAttributes(Mutation source, Mutation target) {
    for (Map.Entry<String, byte[]> entry : source.getAttributesMap().entrySet()) {
      target.setAttribute(entry.getKey(), entry.getValue());
    }
  }

  /**
   * First take all the cells that are present in the latest. Then look at current and any cell not
   * present in latest is taken.
   */
  private static List<Cell> mergeCells(List<Cell> current, List<Cell> latest) {
    Map<ColumnReference, Cell> latestColVals =
      Maps.newHashMapWithExpectedSize(latest.size() + current.size());

    // first take everything present in latest
    for (Cell cell : latest) {
      byte[] family = CellUtil.cloneFamily(cell);
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      ColumnReference colInfo = new ColumnReference(family, qualifier);
      latestColVals.put(colInfo, cell);
    }

    // check for any leftovers in current
    for (Cell cell : current) {
      byte[] family = CellUtil.cloneFamily(cell);
      byte[] qualifier = CellUtil.cloneQualifier(cell);
      ColumnReference colInfo = new ColumnReference(family, qualifier);
      if (!latestColVals.containsKey(colInfo)) {
        latestColVals.put(colInfo, cell);
      }
    }
    return Lists.newArrayList(latestColVals.values());
  }

  public static void appendToWALKey(WALKey key, String attrKey, byte[] attrValue) {
    key.addExtendedAttribute(attrKey, attrValue);
  }

  public static byte[] getAttributeValueFromWALKey(WALKey key, String attrKey) {
    return key.getExtendedAttribute(attrKey);
  }

  public static Map<String, byte[]> getAttributeValuesFromWALKey(WALKey key) {
    return new HashMap<String, byte[]>(key.getExtendedAttributes());
  }

  /**
   * Determines whether the atomic operation is complete based on the operation status. HBase
   * returns null Result by default for successful Put and Delete mutations, only for Increment and
   * Append mutations, non-null Result is returned by default.
   * @param status the operation status.
   * @return true if the atomic operation is completed, false otherwise.
   */
  public static boolean isAtomicOperationComplete(OperationStatus status) {
    return status.getOperationStatusCode() == SUCCESS && status.getResult() != null;
  }
}
