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

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.db.DBWritable;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.util.ConnectionUtil;
import org.apache.phoenix.mapreduce.util.PhoenixConfigurationUtil;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.KeyRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * InputFormat designed for PhoenixSyncTableTool that generates splits based on HBase region
 * boundaries. Filters out already-processed mapper regions using checkpoint data, enabling
 * resumable sync jobs. Uses {@link PhoenixNoOpPerRangeRecordReader} to invoke the mapper once per
 * region within a split (one call for a single-region split, N calls for an N-region coalesced
 * split).
 * <p>
 * In row-key mode (see {@link PhoenixSyncTableTool#isPhoenixSyncTableRowKeyMode}) the splits are
 * built from the operator's row keys instead of region boundaries: every key becomes a one-row
 * range, and the same record reader then runs {@code map()} once per key.
 */
public class PhoenixSyncTableInputFormat extends PhoenixInputFormat<DBWritable> {

  private static final Logger LOGGER = LoggerFactory.getLogger(PhoenixSyncTableInputFormat.class);

  // Sentinel server name used when a region location lookup returns null or has a null server.
  // This can happen transiently during a region-in-transition (RIT) event (e.g. a split).
  // Splits that cannot be placed on a specific server are coalesced together under this key
  // rather than failing the job, since split coalescing is an optimisation, not a correctness
  // requirement.
  static final String UNKNOWN_SERVER = "UNKNOWN_SERVER";

  public PhoenixSyncTableInputFormat() {
    super();
  }

  /**
   * Returns a {@link PhoenixNoOpPerRangeRecordReader} that emits one dummy record per region in the
   * split.
   * <p>
   * PhoenixSyncTableMapper doesn't need actual row data from the RecordReader - it extracts region
   * boundaries from the InputSplit and delegates all scanning to the PhoenixSyncTableRegionScanner
   * coprocessor. Using PhoenixNoOpPerRangeRecordReader ensures that {@code map()} is called once
   * per region regardless of scan content, avoiding the overhead of the default PhoenixRecordReader
   * which would call {@code map()} for every row of scan. Emitting one record per region (rather
   * than one per split) also gives YARN per-region progress visibility for coalesced splits, which
   * would otherwise jump from 0% to 100% only at completion.
   * @param split Input Split
   * @return A PhoenixNoOpPerRangeRecordReader instance
   */
  @Override
  public RecordReader<NullWritable, DBWritable> createRecordReader(InputSplit split,
    TaskAttemptContext context) {
    return new PhoenixNoOpPerRangeRecordReader();
  }

  /**
   * Generates InputSplits for the Phoenix sync table job, splits are done based on region boundary
   * and then filter out already-completed regions using sync table checkpoint table.
   */
  @Override
  public List<InputSplit> getSplits(JobContext context) throws IOException, InterruptedException {
    Configuration conf = context.getConfiguration();
    if (PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf)) {
      return getRowKeySplits(conf);
    }
    String tableName = PhoenixSyncTableTool.getPhoenixSyncTableName(conf);
    String targetZkQuorum = PhoenixSyncTableTool.getPhoenixSyncTableTargetZkQuorum(conf);
    Long fromTime = PhoenixSyncTableTool.getPhoenixSyncTableFromTime(conf);
    Long toTime = PhoenixSyncTableTool.getPhoenixSyncTableToTime(conf);
    List<InputSplit> allSplits = super.getSplits(context);
    if (allSplits == null || allSplits.isEmpty()) {
      throw new IOException(String.format(
        "PhoenixInputFormat generated no splits for table %s. Check table exists and has regions.",
        tableName));
    }
    LOGGER.info("Total splits generated {} of table {} for PhoenixSyncTable ", allSplits.size(),
      tableName);
    boolean isDryRun = PhoenixSyncTableTool.getPhoenixSyncTableDryRun(conf);
    List<KeyRange> completedRegions;
    try {
      completedRegions =
        queryCompletedMapperRegions(conf, tableName, targetZkQuorum, fromTime, toTime, isDryRun);
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }

    List<InputSplit> unprocessedSplits = filterCompletedSplits(allSplits, completedRegions);
    LOGGER.info("Found {} completed mapper regions for table {}, {} unprocessed splits remaining",
      completedRegions.size(), tableName, unprocessedSplits.size());

    boolean enableSplitCoalescing =
      conf.getBoolean(PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_SPLIT_COALESCING,
        PhoenixSyncTableTool.DEFAULT_PHOENIX_SYNC_TABLE_SPLIT_COALESCING);
    LOGGER.info("Split coalescing enabled: {}, for table {}", enableSplitCoalescing, tableName);

    if (enableSplitCoalescing && unprocessedSplits.size() > 1) {
      try (Connection conn = ConnectionUtil.getInputConnection(conf)) {
        PhoenixConnection pConn = conn.unwrap(PhoenixConnection.class);
        byte[] physicalTableName = pConn.getTable(tableName).getPhysicalName().getBytes();
        List<InputSplit> coalescedSplits =
          coalesceSplits(unprocessedSplits, pConn.getQueryServices(), physicalTableName);
        LOGGER.info("Split coalescing: {} unprocessed splits {} coalesced splits for table {}",
          unprocessedSplits.size(), coalescedSplits.size(), tableName);
        return coalescedSplits;
      } catch (Exception e) {
        throw new IOException(String.format("Failed to coalesce splits for table %s. "
          + "Split coalescing is enabled but failed due to: %s.", tableName, e.getMessage()), e);
      }
    }

    return unprocessedSplits;
  }

  /**
   * Returns regions to skip on resume. Repair mode skips only VERIFIED/REPAIRED so MISMATCHED
   * regions get re-split for chunk repair; dry-run skips every REGION row regardless of status.
   */
  private List<KeyRange> queryCompletedMapperRegions(Configuration conf, String tableName,
    String targetZkQuorum, Long fromTime, Long toTime, boolean isDryRun) throws SQLException {
    String tenantId = PhoenixConfigurationUtil.getTenantId(conf);
    List<KeyRange> completedRegions = new ArrayList<>();
    try (Connection conn = ConnectionUtil.getInputConnection(conf)) {
      PhoenixSyncTableOutputRepository repository = new PhoenixSyncTableOutputRepository(conn);
      List<PhoenixSyncTableCheckpointOutputRow> completedRows = repository
        .getProcessedMapperRegions(tableName, targetZkQuorum, fromTime, toTime, tenantId, isDryRun);
      for (PhoenixSyncTableCheckpointOutputRow row : completedRows) {
        KeyRange keyRange = KeyRange.getKeyRange(row.getStartRowKey(), row.getEndRowKey());
        completedRegions.add(keyRange);
      }
    }
    return completedRegions;
  }

  /**
   * Filters out splits that are fully contained within already completed mapper region boundary.
   * @param allSplits        All splits generated from region boundaries
   * @param completedRegions Regions already verified (from checkpoint table)
   * @return Splits that need processing
   */
  List<InputSplit> filterCompletedSplits(List<InputSplit> allSplits,
    List<KeyRange> completedRegions) {
    if (completedRegions.isEmpty()) {
      return allSplits;
    }
    allSplits.sort((s1, s2) -> {
      PhoenixInputSplit ps1 = (PhoenixInputSplit) s1;
      PhoenixInputSplit ps2 = (PhoenixInputSplit) s2;
      return KeyRange.COMPARATOR.compare(ps1.getKeyRange(), ps2.getKeyRange());
    });
    List<InputSplit> unprocessedSplits = new ArrayList<>();
    int splitIdx = 0;
    int completedIdx = 0;

    // Two pointer comparison across splitRange and completedRange
    while (splitIdx < allSplits.size() && completedIdx < completedRegions.size()) {
      PhoenixInputSplit split = (PhoenixInputSplit) allSplits.get(splitIdx);
      KeyRange splitRange = split.getKeyRange();
      KeyRange completedRange = completedRegions.get(completedIdx);
      // Both splitRange and completedRange start key would be inclusive and end key exclusive
      byte[] splitStart = splitRange.getLowerRange();
      byte[] splitEnd = splitRange.getUpperRange();
      byte[] completedStart = completedRange.getLowerRange();
      byte[] completedEnd = completedRange.getUpperRange();

      // No overlap b/w completedRange/splitRange.
      // completedEnd is before splitStart, increment completed pointer to catch up. For scenario
      // like below
      // --------------------[----splitRange-----)
      // [----completed----)
      // If completedEnd is [], it means this is for last region, this check has no meaning.
      if (
        !Bytes.equals(completedEnd, HConstants.EMPTY_END_ROW)
          && Bytes.compareTo(completedEnd, splitStart) <= 0
      ) {
        completedIdx++;
      } else if (
        !Bytes.equals(splitEnd, HConstants.EMPTY_END_ROW)
          && Bytes.compareTo(completedStart, splitEnd) >= 0
      ) {
        // No overlap b/w completedRange/splitRange.
        // splitEnd is before completedStart, add this splitRange to unprocessed. For scenario like
        // below
        // [----splitRange-----)
        // ----------------------[----completed----)
        // If splitEnd is [], it means this is for last region, this check has no meaning.
        unprocessedSplits.add(allSplits.get(splitIdx));
        splitIdx++;
      } else {
        // Some overlap detected, check if SplitRange is fullyContained within completedRange
        // ---- [----splitRange-----)
        // [----completed----) // partialContained -- unprocessedSplits
        // OR
        // [----splitRange-----)
        // ---- [----completed----) // partialContained -- unprocessedSplits
        // OR
        // [----splitRange-----------)
        // ----- [----completed--) // partialContained -- unprocessedSplits
        // OR
        // [----splitRange-----)
        // [----completed----------) // fullyContained -- nothing to process
        boolean startContained = Bytes.compareTo(completedStart, splitStart) <= 0;
        // If we are at end of completedRange region, we can assume end boundary is always contained
        // wrt splitRange
        boolean endContained = Bytes.equals(completedEnd, HConstants.EMPTY_END_ROW)
          || Bytes.compareTo(splitEnd, completedEnd) <= 0;

        boolean fullyContained = startContained && endContained;
        if (!fullyContained) {
          unprocessedSplits.add(allSplits.get(splitIdx));
        }
        splitIdx++;
      }
    }

    // Add any remaining splits (if completed regions exhausted)
    // These splits cannot be contained since no completed regions left to check
    while (splitIdx < allSplits.size()) {
      unprocessedSplits.add(allSplits.get(splitIdx));
      splitIdx++;
    }
    return unprocessedSplits;
  }

  /**
   * Coalesces multiple region splits from the same RegionServer into single InputSplits. All
   * regions from the same server are coalesced into one split, regardless of count or size. This
   * reduces mapper count and avoids hot spotting when many concurrent mappers hit the same server.
   * @param unprocessedSplits Splits remaining after filtering completed regions
   * @param queryServices     ConnectionQueryServices for querying region locations
   * @param physicalTableName Physical HBase table name
   * @return Coalesced splits with all regions per server combined into one split
   */
  List<InputSplit> coalesceSplits(List<InputSplit> unprocessedSplits,
    ConnectionQueryServices queryServices, byte[] physicalTableName)
    throws IOException, InterruptedException, SQLException {
    // Group splits by RegionServer location
    Map<String, List<PhoenixInputSplit>> splitsByServer =
      groupSplitsByServer(unprocessedSplits, queryServices, physicalTableName);

    List<InputSplit> coalescedSplits = new ArrayList<>();

    // For each RegionServer, create one coalesced split with ALL regions from that server
    for (Map.Entry<String, List<PhoenixInputSplit>> entry : splitsByServer.entrySet()) {
      String serverName = entry.getKey();
      List<PhoenixInputSplit> serverSplits = entry.getValue();

      // Sort splits by start key for sequential processing
      serverSplits.sort((s1, s2) -> Bytes.compareTo(s1.getKeyRange().getLowerRange(),
        s2.getKeyRange().getLowerRange()));
      // Create single coalesced split with ALL regions from this server
      coalescedSplits.add(createCoalescedSplit(serverSplits, serverName));
    }

    return coalescedSplits;
  }

  /**
   * Groups splits by RegionServer location for locality-aware coalescing. Uses
   * ConnectionQueryServices to determine which server hosts each region.
   * <p>
   * If the region location is unavailable (null location or null server name), which can happen
   * transiently during a region-in-transition (RIT) event such as a split, the split is assigned to
   * {@link #UNKNOWN_SERVER} rather than failing the job. Since split coalescing is an optimisation,
   * a transient lookup failure should degrade gracefully, not abort the MR job.
   * @param splits            List of splits to group
   * @param queryServices     ConnectionQueryServices for querying region locations
   * @param physicalTableName Physical HBase table name
   * @return Map of server name to list of splits hosted on that server
   */
  private Map<String, List<PhoenixInputSplit>> groupSplitsByServer(List<InputSplit> splits,
    ConnectionQueryServices queryServices, byte[] physicalTableName)
    throws IOException, SQLException {
    Map<String, List<PhoenixInputSplit>> splitsByServer = new HashMap<>();
    for (InputSplit split : splits) {
      PhoenixInputSplit pSplit = (PhoenixInputSplit) split;
      KeyRange keyRange = pSplit.getKeyRange();
      HRegionLocation regionLocation =
        queryServices.getTableRegionLocation(physicalTableName, keyRange.getLowerRange());
      String serverName = resolveServerName(regionLocation, keyRange.getLowerRange());
      splitsByServer.computeIfAbsent(serverName, k -> new ArrayList<>()).add(pSplit);
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Split {} assigned to server {}",
          Bytes.toStringBinary(keyRange.getLowerRange()), serverName);
      }
    }

    return splitsByServer;
  }

  /**
   * Names the RegionServer that hosts {@code key} as {@code host:port}. If the region location is
   * unavailable (null location or null server name), which can happen transiently during a
   * region-in-transition event such as a split, returns {@link #UNKNOWN_SERVER} rather than failing
   * the job.
   * @param regionLocation Location of the region holding {@code key}, may be null
   * @param key            Row key the lookup was for, used only in the warning
   */
  static String resolveServerName(HRegionLocation regionLocation, byte[] key) {
    if (regionLocation == null || regionLocation.getServerName() == null) {
      LOGGER.warn(
        "Could not determine region server for key: {}. "
          + "Region may be in transition. Assigning split to {} bucket.",
        Bytes.toStringBinary(key), UNKNOWN_SERVER);
      return UNKNOWN_SERVER;
    }
    return regionLocation.getServerName().getAddress().toString();
  }

  /**
   * Creates a coalesced PhoenixInputSplit containing multiple regions. Combines scans and KeyRanges
   * from individual splits into a single split.
   * @param splits         List of splits to coalesce (from same RegionServer)
   * @param serverLocation RegionServer location for data locality
   * @return Coalesced PhoenixInputSplit
   */
  private PhoenixInputSplit createCoalescedSplit(List<PhoenixInputSplit> splits,
    String serverLocation) throws IOException, InterruptedException {

    List<Scan> allScans = new ArrayList<>();
    long totalSize = 0;
    // Extract all scans from individual splits
    for (PhoenixInputSplit split : splits) {
      allScans.addAll(split.getScans());
      totalSize += split.getLength();
    }

    LOGGER.info("Created coalesced split with {} regions, {} MB from server {}", splits.size(),
      totalSize / (1024 * 1024), serverLocation);
    // Create a new PhoenixInputSplit, keyRanges will be derived from scans in init()
    return new PhoenixInputSplit(allScans, totalSize, serverLocation);
  }

  /**
   * Row-key mode: builds splits from the operator's row keys instead of region boundaries. Keys
   * already checkpointed by an earlier run are dropped, the rest are grouped by the RegionServer
   * that hosts them, and each group is cut into splits of at most
   * {@link PhoenixSyncTableTool#PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT} keys.
   * <p>
   * The query plan, SCN, snapshot and region-size work of {@code super.getSplits} is skipped: the
   * mapper only reads the key ranges from the split and everything else from the configuration.
   * @return Splits to run, empty if every key was already processed
   */
  private List<InputSplit> getRowKeySplits(Configuration conf) throws IOException {
    String tableName = PhoenixSyncTableTool.getPhoenixSyncTableName(conf);
    String targetZkQuorum = PhoenixSyncTableTool.getPhoenixSyncTableTargetZkQuorum(conf);
    Long fromTime = PhoenixSyncTableTool.getPhoenixSyncTableFromTime(conf);
    Long toTime = PhoenixSyncTableTool.getPhoenixSyncTableToTime(conf);
    boolean isDryRun = PhoenixSyncTableTool.getPhoenixSyncTableDryRun(conf);
    String tenantId = PhoenixConfigurationUtil.getTenantId(conf);

    List<byte[]> requestedKeys = sortAndDedup(RowKeyParser.readKeys(conf));
    LOGGER.info("Row-key mode for table {}: {} distinct row keys requested", tableName,
      requestedKeys.size());
    try (Connection conn = ConnectionUtil.getInputConnection(conf)) {
      PhoenixSyncTableOutputRepository repository = new PhoenixSyncTableOutputRepository(conn);
      List<byte[]> processedKeys = repository.getProcessedRowKeys(tableName, targetZkQuorum,
        fromTime, toTime, tenantId, isDryRun);
      List<byte[]> pendingKeys = dropCheckpointedKeys(requestedKeys, processedKeys);
      LOGGER.info("Row-key mode for table {}: {} of {} keys already checkpointed, {} remaining",
        tableName, requestedKeys.size() - pendingKeys.size(), requestedKeys.size(),
        pendingKeys.size());
      if (pendingKeys.isEmpty()) {
        return new ArrayList<>();
      }
      PhoenixConnection pConn = conn.unwrap(PhoenixConnection.class);
      byte[] physicalTableName = pConn.getTable(tableName).getPhysicalName().getBytes();
      List<InputSplit> splits =
        buildKeySplits(conf, pendingKeys, pConn.getQueryServices(), physicalTableName);
      LOGGER.info("Row-key mode for table {}: {} keys in {} splits", tableName, pendingKeys.size(),
        splits.size());
      return splits;
    } catch (SQLException e) {
      throw new IOException(
        String.format("Failed to build row-key splits for table %s: %s", tableName, e.getMessage()),
        e);
    }
  }

  /**
   * Sorts keys in unsigned byte order, the order HBase stores rows in, and collapses duplicates.
   */
  static List<byte[]> sortAndDedup(List<byte[]> keys) {
    TreeSet<byte[]> sorted = new TreeSet<>(Bytes.BYTES_COMPARATOR);
    sorted.addAll(keys);
    return new ArrayList<>(sorted);
  }

  /**
   * Removes the keys that already have a checkpoint, keeping the order of {@code keys}.
   * @param keys         Requested keys
   * @param checkpointed Keys from the checkpoint table, in any order
   * @return The keys that still need processing
   */
  static List<byte[]> dropCheckpointedKeys(List<byte[]> keys, List<byte[]> checkpointed) {
    TreeSet<byte[]> done = new TreeSet<>(Bytes.BYTES_COMPARATOR);
    done.addAll(checkpointed);
    List<byte[]> pending = new ArrayList<>(keys.size());
    for (byte[] key : keys) {
      if (!done.contains(key)) {
        pending.add(key);
      }
    }
    return pending;
  }

  /**
   * The scan for exactly one row: {@code [key, key + 0x00)}. A scan with start equal to stop is not
   * used because {@code KeyRange.getKeyRange(k, k)} collapses it to the empty range, which would
   * lose the key. The mapper reads the key back from the lower bound of the range.
   */
  static Scan pointScan(byte[] key) {
    return new Scan().withStartRow(key, true).withStopRow(Bytes.add(key, new byte[] { 0 }), false);
  }

  /**
   * Groups sorted keys by hosting RegionServer and cuts each group into splits. Region lookups are
   * made once per region, not once per key: because the keys are sorted, the region found for one
   * key is reused until a key falls outside it.
   * @param conf              Job configuration, for the keys-per-split cap and split ordering
   * @param sortedKeys        Distinct keys in ascending unsigned order
   * @param queryServices     ConnectionQueryServices for querying region locations
   * @param physicalTableName Physical HBase table name
   * @return Splits holding one point scan per key, at most the configured number of keys each
   */
  List<InputSplit> buildKeySplits(Configuration conf, List<byte[]> sortedKeys,
    ConnectionQueryServices queryServices, byte[] physicalTableName)
    throws IOException, SQLException {
    int keysPerSplit = PhoenixSyncTableTool.getPhoenixSyncTableRowKeysPerSplit(conf);

    Map<String, List<byte[]>> keysByServer = new LinkedHashMap<>();
    // The region the previous key landed in. Not cached when the lookup gave no region info.
    byte[] regionStart = null;
    byte[] regionEnd = null;
    String regionServer = null;
    for (byte[] key : sortedKeys) {
      if (regionServer == null || !isInRegion(key, regionStart, regionEnd)) {
        HRegionLocation location = queryServices.getTableRegionLocation(physicalTableName, key);
        String serverName = resolveServerName(location, key);
        RegionInfo region = location == null ? null : location.getRegion();
        if (region == null || UNKNOWN_SERVER.equals(serverName)) {
          regionServer = null;
        } else {
          regionStart = region.getStartKey();
          regionEnd = region.getEndKey();
          regionServer = serverName;
        }
        keysByServer.computeIfAbsent(serverName, k -> new ArrayList<>()).add(key);
      } else {
        keysByServer.get(regionServer).add(key);
      }
    }

    List<InputSplit> splits = new ArrayList<>();
    for (Map.Entry<String, List<byte[]>> entry : keysByServer.entrySet()) {
      List<byte[]> serverKeys = entry.getValue();
      String locationHint = locationHint(entry.getKey());
      for (int from = 0; from < serverKeys.size(); from += keysPerSplit) {
        List<byte[]> chunk =
          serverKeys.subList(from, Math.min(from + keysPerSplit, serverKeys.size()));
        List<Scan> scans = new ArrayList<>(chunk.size());
        for (byte[] key : chunk) {
          scans.add(pointScan(key));
        }
        // The length is only a weight for scheduling, so the number of keys will do
        splits.add(new PhoenixInputSplit(scans, chunk.size(), locationHint));
      }
    }
    if (PhoenixConfigurationUtil.isMRRandomizeMapperExecutionOrder(conf)) {
      randomizeSplitLength(splits);
    }
    return splits;
  }

  /** True if {@code key} is within [start, end), where an empty end means the last region. */
  private static boolean isInRegion(byte[] key, byte[] start, byte[] end) {
    return Bytes.compareTo(key, start) >= 0
      && (Bytes.equals(end, HConstants.EMPTY_END_ROW) || Bytes.compareTo(key, end) < 0);
  }

  /**
   * The YARN locality hint for a server: its hostname, without the port. Null for
   * {@link #UNKNOWN_SERVER}, which names no host.
   */
  static String locationHint(String serverName) {
    if (UNKNOWN_SERVER.equals(serverName)) {
      return null;
    }
    int portSeparator = serverName.lastIndexOf(':');
    return portSeparator < 0 ? serverName : serverName.substring(0, portSeparator);
  }
}
