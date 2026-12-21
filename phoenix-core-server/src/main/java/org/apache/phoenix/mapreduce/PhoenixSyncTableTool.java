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
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobCounter;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.lib.db.DBInputFormat;
import org.apache.hadoop.mapreduce.lib.output.NullOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.phoenix.coprocessor.PhoenixSyncTableRegionScanner;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.util.ConnectionUtil;
import org.apache.phoenix.mapreduce.util.PhoenixConfigurationUtil;
import org.apache.phoenix.mapreduce.util.PhoenixMapReduceUtil;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.query.QueryServicesOptions;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.PhoenixMRJobUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;
import org.apache.phoenix.thirdparty.com.google.common.base.Preconditions;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLineParser;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.DefaultParser;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.HelpFormatter;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Option;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.Options;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.ParseException;

/**
 * A MapReduce tool for verifying and detecting data inconsistencies between Phoenix tables across
 * two HBase clusters (source and target).
 * <h2>Use Case</h2> This tool is designed for replication/migration verification scenarios where
 * data is replicated from a source Phoenix cluster to a target cluster. It efficiently detects
 * which data chunks are out of sync without transferring all the data over the network.
 * <h2>How It Works</h2>
 * <ol>
 * <li><b>Job Setup:</b> The tool creates a MapReduce job that partitions the table into mapper
 * regions based on HBase region boundaries.</li>
 * <li><b>Server-Side Chunking:</b> Each mapper triggers a coprocessor scan on both source and
 * target clusters. The {@link PhoenixSyncTableRegionScanner} coprocessor accumulates rows into
 * chunks (configurable size, default 1GB) and computes an SHA-256 hash of all row data (keys +
 * column families + qualifiers + timestamps + values).</li>
 * <li><b>Hash Comparison:</b> The {@link PhoenixSyncTableMapper} receives chunk metadata (start
 * key, end key, row count, hash) from both clusters and compares the hashes. Matching hashes mean
 * the chunk data is identical; mismatched hashes indicate inconsistency.</li>
 * <li><b>Result Tracking:</b> Results are check pointed to the {@code PHOENIX_SYNC_TABLE_OUTPUT}
 * table, tracking verified chunks, mismatched chunks, and processing progress for resumable
 * operations.</li>
 * </ol>
 * <h2>Usage Example</h2>
 *
 * <pre>
 * hbase org.apache.phoenix.mapreduce.PhoenixSyncTableTool \ --table-name MY_TABLE \
 * --target-cluster target-zk1,target-zk2:2181:/hbase
 * </pre>
 *
 * <h2>Row-key mode</h2> With {@code --row-keys-file}, {@code --row-key} or {@code --row-key-range}
 * the tool skips chunk hashing and compares and repairs only the listed rows, one scan per key or
 * range on both clusters. Each key or range gets a {@code ROW} checkpoint, and a re-run with the
 * same time window skips those already verified or repaired. See {@link RowKeyParser} for the key
 * format.
 */
public class PhoenixSyncTableTool extends Configured implements Tool {

  private static final Logger LOGGER = LoggerFactory.getLogger(PhoenixSyncTableTool.class);

  /** How many inline row keys are echoed back, decoded, in the tool log. */
  private static final int INLINE_KEYS_LOGGED = 10;

  private static final Option SCHEMA_NAME_OPTION =
    new Option("s", "schema", true, "Phoenix schema name (optional)");
  private static final Option TABLE_NAME_OPTION =
    new Option("tn", "table-name", true, "Table name (mandatory)");
  private static final Option TARGET_CLUSTER_OPTION =
    new Option("tc", "target-cluster", true, "Target cluster ZooKeeper quorum (mandatory)");
  private static final Option FROM_TIME_OPTION = new Option("ft", "from-time", true,
    "Start time in milliseconds for sync (optional, defaults to 0)");
  private static final Option TO_TIME_OPTION = new Option("tt", "to-time", true,
    "End time in milliseconds for sync (optional, defaults to current time - 1 hour)");
  private static final Option DRY_RUN_OPTION = new Option("dr", "dry-run", false,
    "Dry run mode - only checkpoint inconsistencies, do not repair (optional)");
  private static final Option CHUNK_SIZE_OPTION =
    new Option("cs", "chunk-size", true, "Chunk size in bytes (optional, defaults to 1GB)");
  private static final Option RUN_FOREGROUND_OPTION = new Option("runfg", "run-foreground", false,
    "Run the job in foreground. Default - Runs the job in background.");
  private static final Option TENANT_ID_OPTION =
    new Option("tenant", "tenant-id", true, "Tenant ID for tenant-specific table sync (optional)");
  private static final Option RAW_SCAN_OPTION = new Option("rs", "raw-scan", false,
    "Enable raw scan mode to include delete markers (optional, disabled by default). Cannot be "
      + "used in a full run on a table with global indexes");
  private static final Option READ_ALL_VERSIONS_OPTION = new Option("rav", "read-all-versions",
    false,
    "Enable reading all cell versions (optional, disabled by default, reads only latest version)");
  private static final Option COALESCE_SPLIT_OPTION = new Option("coal", "coalesce-split", false,
    "Enable split coalescing to reduce mapper count (optional, disabled by default)");
  private static final Option ROW_KEYS_FILE_OPTION = new Option("rkf", "row-keys-file", true,
    "Row-key mode: file with the row keys to compare and repair, one per line, written the way "
      + "Bytes.toStringBinary prints them (a zero byte is \\x00). A line START<TAB>END is a range "
      + "of keys, both ends included. Use a file:/// URI for a local file. Skips chunk hashing "
      + "(optional)");
  private static final Option ROW_KEY_OPTION = new Option("rk", "row-key", true,
    "Row-key mode: one row key to compare and repair, in the same format as --row-keys-file. "
      + "Repeat the option for more keys. Write a key that starts with - as --row-key=<key> "
      + "(optional)");
  private static final Option ROW_KEY_RANGE_OPTION = Option.builder("rkr").longOpt("row-key-range")
    .numberOfArgs(2).argName("start end")
    .desc("Row-key mode: a range of row keys to compare and repair, given as two keys, START END, "
      + "in the same format as --row-keys-file. Both ends are included. Repeat the option for "
      + "more ranges. A bound that is also an option name, such as -h, must go in a "
      + "--row-keys-file (optional)")
    .build();
  private static final Option HELP_OPTION = new Option("h", "help", false, "Help");

  public static final String PHOENIX_SYNC_TABLE_NAME = "phoenix.sync.table.table.name";
  public static final String PHOENIX_SYNC_TABLE_TARGET_ZK_QUORUM = "phoenix.sync.table.target.zk";
  public static final String PHOENIX_SYNC_TABLE_FROM_TIME = "phoenix.sync.table.from.time";
  public static final String PHOENIX_SYNC_TABLE_TO_TIME = "phoenix.sync.table.to.time";
  public static final String PHOENIX_SYNC_TABLE_DRY_RUN = "phoenix.sync.table.dry.run";
  public static final String PHOENIX_SYNC_TABLE_CHUNK_SIZE_BYTES =
    "phoenix.sync.table.chunk.size.bytes";
  public static final long DEFAULT_PHOENIX_SYNC_TABLE_CHUNK_SIZE_BYTES = 1024 * 1024 * 1024; // 1 GB
  public static final String PHOENIX_SYNC_TABLE_SPLIT_COALESCING =
    "phoenix.sync.table.split.coalescing";
  public static final boolean DEFAULT_PHOENIX_SYNC_TABLE_SPLIT_COALESCING = false;
  public static final String PHOENIX_SYNC_TABLE_RAW_SCAN = "phoenix.sync.table.raw.scan";
  public static final String PHOENIX_SYNC_TABLE_READ_ALL_VERSIONS =
    "phoenix.sync.table.read.all.versions";
  public static final String PHOENIX_SYNC_TABLE_REPAIR_BATCH_SIZE =
    "phoenix.sync.table.repair.batch.size";
  public static final int DEFAULT_PHOENIX_SYNC_TABLE_REPAIR_BATCH_SIZE = 1000;
  // Row-key mode: repair only the listed row keys instead of walking the whole window. The keys
  // come either from a file or inline; setting either (non-blank) switches the job into this mode.
  public static final String PHOENIX_SYNC_TABLE_ROW_KEYS_FILE = "phoenix.sync.table.row.keys.file";
  public static final String PHOENIX_SYNC_TABLE_ROW_KEYS_INLINE =
    "phoenix.sync.table.row.keys.inline";
  public static final String PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT =
    "phoenix.sync.table.row.keys.per.split";
  public static final int DEFAULT_PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT = 1000;

  private String schemaName;
  private String tableName;
  private String targetZkQuorum;
  private Long startTime;
  private Long endTime;
  private boolean isDryRun;
  private Long chunkSizeBytes;
  private boolean isForeground;
  private String tenantId;
  private boolean isRawScan = false;
  private boolean isReadAllVersions = false;
  private boolean isCoalesceSplit = false;
  // Row-key mode inputs. At most one is non-null, and both stay null in window mode.
  private String rowKeysFile;
  private String rowKeysInline;

  private String qTable;
  private String qSchemaName;

  private Configuration configuration;
  private Job job;

  /**
   * Creates an MR job that uses server-side chunking and checksum calculation
   * @return Configured MapReduce job ready for submission
   * @throws Exception if job creation fails
   */
  private Job configureAndCreatePhoenixSyncTableJob(PTableType tableType) throws Exception {
    configureTimeoutsAndRetries(configuration);
    // A duplicate attempt killed between the pre and post writes of an index repair would leave
    // that index row UNVERIFIED for good, and no later run revisits it.
    configuration.setBoolean(MRJobConfig.MAP_SPECULATIVE, false);
    setPhoenixSyncTableToolConfiguration(configuration);
    PhoenixMRJobUtil.updateCapacityQueueInfo(configuration);
    Job job = Job.getInstance(configuration, getJobName());
    job.setMapperClass(PhoenixSyncTableMapper.class);
    job.setJarByClass(PhoenixSyncTableTool.class);
    TableMapReduceUtil.initCredentials(job);
    TableMapReduceUtil.addDependencyJars(job);
    configureInput(job, tableType);
    configureOutput(job);
    obtainTargetClusterTokens(job);
    return job;
  }

  /**
   * Obtains HBase delegation tokens from the target cluster and adds them to the job. This is
   * required for cross-cluster kerberos authentication.
   * @param job The MapReduce job to add tokens
   */
  private void obtainTargetClusterTokens(Job job) throws IOException {
    try {
      Configuration targetConf =
        HBaseConfiguration.createClusterConf(job.getConfiguration(), targetZkQuorum);
      TableMapReduceUtil.initCredentialsForCluster(job, targetConf);
    } catch (IOException e) {
      if (UserProvider.instantiate(job.getConfiguration()).isHBaseSecurityEnabled()) {
        throw e;
      }
      LOGGER.info("Skipping target cluster token acquisition (security not enabled): {}",
        e.getMessage());
    }
  }

  /**
   * Configures timeouts and retry settings for the sync job
   */
  private void configureTimeoutsAndRetries(Configuration configuration) {
    long syncTableQueryTimeoutMs =
      configuration.getLong(QueryServices.SYNC_TABLE_QUERY_TIMEOUT_ATTRIB,
        QueryServicesOptions.DEFAULT_SYNC_TABLE_QUERY_TIMEOUT);
    long syncTableRPCTimeoutMs = configuration.getLong(QueryServices.SYNC_TABLE_RPC_TIMEOUT_ATTRIB,
      QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_TIMEOUT);
    long syncTableClientScannerTimeoutMs =
      configuration.getLong(QueryServices.SYNC_TABLE_CLIENT_SCANNER_TIMEOUT_ATTRIB,
        QueryServicesOptions.DEFAULT_SYNC_TABLE_CLIENT_SCANNER_TIMEOUT);
    int syncTableRpcRetriesCounter =
      configuration.getInt(QueryServices.SYNC_TABLE_RPC_RETRIES_COUNTER,
        QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_RETRIES_COUNTER);

    configuration.set(HConstants.HBASE_CLIENT_SCANNER_TIMEOUT_PERIOD,
      Long.toString(syncTableClientScannerTimeoutMs));
    configuration.set(HConstants.HBASE_RPC_TIMEOUT_KEY, Long.toString(syncTableRPCTimeoutMs));
    configuration.set(HConstants.HBASE_CLIENT_RETRIES_NUMBER,
      Integer.toString(syncTableRpcRetriesCounter));
    configuration.set(MRJobConfig.TASK_TIMEOUT, Long.toString(syncTableQueryTimeoutMs));
  }

  @VisibleForTesting
  void setPhoenixSyncTableToolConfiguration(Configuration configuration) {
    setPhoenixSyncTableName(configuration, qTable);
    setPhoenixSyncTableTargetZkQuorum(configuration, targetZkQuorum);
    setPhoenixSyncTableFromTime(configuration, startTime);
    setPhoenixSyncTableToTime(configuration, endTime);
    setPhoenixSyncTableDryRun(configuration, isDryRun);
    setPhoenixSyncTableRawScan(configuration, isRawScan);
    setPhoenixSyncTableReadAllVersions(configuration, isReadAllVersions);
    setPhoenixSyncTableSplitCoalescing(configuration, isCoalesceSplit);
    PhoenixConfigurationUtil.setSplitByStats(configuration, false);
    if (chunkSizeBytes != null) {
      setPhoenixSyncTableChunkSizeBytes(configuration, chunkSizeBytes);
    }
    if (tenantId != null) {
      PhoenixConfigurationUtil.setTenantId(configuration, tenantId);
    }
    if (rowKeysFile != null) {
      setPhoenixSyncTableRowKeysFile(configuration, rowKeysFile);
    }
    if (rowKeysInline != null) {
      setPhoenixSyncTableRowKeysInline(configuration, rowKeysInline);
    }
    configuration
      .setBooleanIfUnset(PhoenixConfigurationUtil.MAPREDUCE_RANDOMIZE_MAPPER_EXECUTION_ORDER, true);
  }

  private void configureInput(Job job, PTableType tableType) {
    // With below query plan, we get Input split based on region boundary
    String hint = (tableType == PTableType.INDEX) ? "" : "/*+ NO_INDEX */ ";
    String selectStatement = "SELECT " + hint + "1 FROM " + qTable;
    PhoenixMapReduceUtil.setInput(job, DBInputFormat.NullDBWritable.class,
      PhoenixSyncTableInputFormat.class, qTable, selectStatement);
  }

  private void configureOutput(Job job) {
    job.setNumReduceTasks(0);
    job.setOutputFormatClass(NullOutputFormat.class);
  }

  private String getJobName() {
    StringBuilder jobName = new StringBuilder("PhoenixSyncTableTool");
    if (qSchemaName != null) {
      jobName.append("-").append(qSchemaName);
    }
    jobName.append("-").append(tableName);
    if (isRowKeyMode()) {
      jobName.append("-RowKeys");
    }
    jobName.append("-").append(System.currentTimeMillis());
    return jobName.toString();
  }

  CommandLine parseCommandLine(String[] args) throws ParseException {
    CommandLineParser parser = DefaultParser.builder().setAllowPartialMatching(false)
      .setStripLeadingAndTrailingQuotes(false).build();
    return parser.parse(getOptions(), args);
  }

  public CommandLine parseOptions(String[] args) throws IllegalStateException {
    Options options = getOptions();
    CommandLine cmdLine = null;
    try {
      cmdLine = parseCommandLine(args);
    } catch (ParseException e) {
      LOGGER.error("Failed to parse command line options. Args: {}. Error: {}",
        Arrays.toString(args), e.getMessage(), e);
      printHelpAndExit("Error parsing command line options: " + e.getMessage(), options);
    }
    if (cmdLine.hasOption(HELP_OPTION.getOpt())) {
      printHelpAndExit(options, 0);
    }
    requireOption(cmdLine, TABLE_NAME_OPTION);
    requireOption(cmdLine, TARGET_CLUSTER_OPTION);
    return cmdLine;
  }

  private void requireOption(CommandLine cmdLine, Option option) {
    if (!cmdLine.hasOption(option.getOpt())) {
      throw new IllegalStateException(option.getLongOpt() + " is a mandatory parameter");
    }
  }

  private Options getOptions() {
    Options options = new Options();
    options.addOption(SCHEMA_NAME_OPTION);
    options.addOption(TABLE_NAME_OPTION);
    options.addOption(TARGET_CLUSTER_OPTION);
    options.addOption(FROM_TIME_OPTION);
    options.addOption(TO_TIME_OPTION);
    options.addOption(DRY_RUN_OPTION);
    options.addOption(CHUNK_SIZE_OPTION);
    options.addOption(RUN_FOREGROUND_OPTION);
    options.addOption(TENANT_ID_OPTION);
    options.addOption(RAW_SCAN_OPTION);
    options.addOption(READ_ALL_VERSIONS_OPTION);
    options.addOption(COALESCE_SPLIT_OPTION);
    options.addOption(ROW_KEYS_FILE_OPTION);
    options.addOption(ROW_KEY_OPTION);
    options.addOption(ROW_KEY_RANGE_OPTION);
    options.addOption(HELP_OPTION);
    return options;
  }

  private void printHelpAndExit(String errorMessage, Options options) {
    System.err.println(errorMessage);
    printHelpAndExit(options, -1);
  }

  private void printHelpAndExit(Options options, int exitCode) {
    HelpFormatter formatter = new HelpFormatter();
    String cmdLineSyntax = "/hbase/bin/hbase " + PhoenixSyncTableTool.class.getName();
    formatter.printHelp(cmdLineSyntax,
      "Synchronize a Phoenix table between source and target clusters", options,
      "\nExample:\n" + cmdLineSyntax + " \\\n" + "  --table-name MY_TABLE \\\n"
        + "  --target-cluster <zk_quorum>:2181 \\\n" + "  --dry-run \\\n" + "  --coalesce-split\n"
        + "\nRow-key mode example (repairs only the listed rows):\n" + cmdLineSyntax + " \\\n"
        + "  --table-name MY_TABLE \\\n" + "  --target-cluster <zk_quorum>:2181 \\\n"
        + "  --row-keys-file file:///tmp/keys.txt \\\n" + "  --to-time <epoch_millis> \\\n"
        + "  --run-foreground\n" + "Notes on row-key mode:\n"
        + "  - Write keys the way Bytes.toStringBinary prints them, one per line, with uppercase"
        + " \\xNN escapes.\n"
        + "  - Use a file:/// URI for a file on the local disk, otherwise the path is read from"
        + " the default file system.\n"
        + "  - Pin --to-time. The default (now - 1 hour) hides newer cells, so a recent row can"
        + " read as verified, and a re-run never resumes.\n"
        + "  - A re-run with the same --from-time and --to-time skips keys that are already"
        + " verified or repaired. To re-verify them, use a new --to-time.\n"
        + "  - In a shell, single-quote keys that contain \\x.. or $, e.g. --row-key '\\x00ab'.\n"
        + "  - A key that starts with - must be written --row-key=<key>.\n"
        + "  - A range is --row-key-range <start> <end>, or START<TAB>END on a line of a file."
        + " Both ends are included. A range bound that is also an option name, such as -h, must go"
        + " in a file.\n"
        + "  - The exit code reports key outcomes only with --run-foreground. In the background 0"
        + " only means the job was submitted.\n",
      true);
    System.exit(exitCode);
  }

  public void populateSyncTableToolAttributes(CommandLine cmdLine) {
    tableName = cmdLine.getOptionValue(TABLE_NAME_OPTION.getOpt());
    targetZkQuorum = cmdLine.getOptionValue(TARGET_CLUSTER_OPTION.getOpt());
    schemaName = cmdLine.getOptionValue(SCHEMA_NAME_OPTION.getOpt());

    if (cmdLine.hasOption(FROM_TIME_OPTION.getOpt())) {
      startTime = Long.valueOf(cmdLine.getOptionValue(FROM_TIME_OPTION.getOpt()));
    } else {
      startTime = 0L;
    }

    if (cmdLine.hasOption(TO_TIME_OPTION.getOpt())) {
      endTime = Long.valueOf(cmdLine.getOptionValue(TO_TIME_OPTION.getOpt()));
    } else {
      // Default endTime, current time - 1 hour
      endTime = EnvironmentEdgeManager.currentTimeMillis() - (60 * 60 * 1000);
    }

    if (cmdLine.hasOption(CHUNK_SIZE_OPTION.getOpt())) {
      chunkSizeBytes = Long.valueOf(cmdLine.getOptionValue(CHUNK_SIZE_OPTION.getOpt()));
      if (chunkSizeBytes <= 0) {
        throw new IllegalArgumentException(
          "Chunk size must be a positive value, got: " + chunkSizeBytes);
      }
    }
    if (cmdLine.hasOption(TENANT_ID_OPTION.getOpt())) {
      tenantId = cmdLine.getOptionValue(TENANT_ID_OPTION.getOpt());
    }
    isDryRun = cmdLine.hasOption(DRY_RUN_OPTION.getOpt());
    isForeground = cmdLine.hasOption(RUN_FOREGROUND_OPTION.getOpt());
    isRawScan = cmdLine.hasOption(RAW_SCAN_OPTION.getOpt());
    isReadAllVersions = cmdLine.hasOption(READ_ALL_VERSIONS_OPTION.getOpt());
    isCoalesceSplit = cmdLine.hasOption(COALESCE_SPLIT_OPTION.getOpt());
    qTable = SchemaUtil.getQualifiedTableName(schemaName, tableName);
    qSchemaName = SchemaUtil.normalizeIdentifier(schemaName);
    PhoenixMapReduceUtil.validateTimeRange(startTime, endTime, qTable);
    populateRowKeyModeAttributes(cmdLine);
    LOGGER.info(
      "PhoenixSyncTableTool configured - Table: {}, Schema: {}, Target: {}, "
        + "StartTime: {}, EndTime: {}, DryRun: {}, ChunkSize: {}, Foreground: {}, TenantId: {}, "
        + "RawScan: {}, ReadAllVersions: {}, CoalesceSplit: {}",
      qTable, qSchemaName, targetZkQuorum, startTime, endTime, isDryRun, chunkSizeBytes,
      isForeground, tenantId, isRawScan, isReadAllVersions, isCoalesceSplit);
  }

  /**
   * Reads the row-key options. Does nothing when none is given, which leaves the tool in window
   * mode. Otherwise validates them and records the file path or the inline keys and ranges, one per
   * line, for {@link #setPhoenixSyncTableToolConfiguration}.
   * <p>
   * Every check here guards against a run that would quietly do the wrong thing. A blank path or
   * key would leave the configuration blank, which the mapper reads as window mode and would then
   * repair the whole table. A stray positional argument, as in {@code --row-key a b}, is dropped by
   * the parser, so {@code b} would never be repaired and the exit code would still be 0. A key with
   * a line break would be split into two keys when the joined list is read back, and a tab in a
   * range bound would be read as a second separator.
   * @throws IllegalArgumentException if the options are inconsistent or a key is malformed
   */
  private void populateRowKeyModeAttributes(CommandLine cmdLine) {
    String[] files = cmdLine.getOptionValues(ROW_KEYS_FILE_OPTION.getOpt());
    String[] keys = cmdLine.getOptionValues(ROW_KEY_OPTION.getOpt());
    // The values of every --row-key-range, two per range, one after the other
    String[] bounds = cmdLine.getOptionValues(ROW_KEY_RANGE_OPTION.getOpt());
    if (files == null && keys == null && bounds == null) {
      return;
    }
    if (files != null && (keys != null || bounds != null)) {
      throw new IllegalArgumentException(String.format("Use either --%s or --%s and --%s, not both",
        ROW_KEYS_FILE_OPTION.getLongOpt(), ROW_KEY_OPTION.getLongOpt(),
        ROW_KEY_RANGE_OPTION.getLongOpt()));
    }
    if (files != null && files.length > 1) {
      throw new IllegalArgumentException(
        String.format("--%s can be given only once", ROW_KEYS_FILE_OPTION.getLongOpt()));
    }
    for (Option incompatible : new Option[] { CHUNK_SIZE_OPTION, COALESCE_SPLIT_OPTION }) {
      if (cmdLine.hasOption(incompatible.getOpt())) {
        throw new IllegalArgumentException(
          String.format("--%s cannot be used with --%s, --%s or --%s: row-key mode does not chunk",
            incompatible.getLongOpt(), ROW_KEYS_FILE_OPTION.getLongOpt(),
            ROW_KEY_OPTION.getLongOpt(), ROW_KEY_RANGE_OPTION.getLongOpt()));
      }
    }
    if (!cmdLine.getArgList().isEmpty()) {
      throw new IllegalArgumentException(String.format(
        "Unexpected arguments %s. Pass every key as its own --%s <key> and every range as its own "
          + "--%s <start> <end>, and write a key that starts with - as --%s=<key>",
        cmdLine.getArgList(), ROW_KEY_OPTION.getLongOpt(), ROW_KEY_RANGE_OPTION.getLongOpt(),
        ROW_KEY_OPTION.getLongOpt()));
    }

    if (files != null) {
      if (StringUtils.isBlank(files[0])) {
        throw new IllegalArgumentException(
          String.format("--%s needs a file path", ROW_KEYS_FILE_OPTION.getLongOpt()));
      }
      rowKeysFile = files[0];
      LOGGER.info("Row-key mode: reading the row keys from {}", rowKeysFile);
    } else {
      // One entry per line: a key, or START<TAB>END for a range
      List<String> entries = new ArrayList<>();
      for (int i = 0; keys != null && i < keys.length; i++) {
        validateInlineKey(keys[i],
          String.format("--%s value #%d", ROW_KEY_OPTION.getLongOpt(), i + 1));
        entries.add(keys[i]);
      }
      for (int i = 0; bounds != null && i + 1 < bounds.length; i += 2) {
        validateInlineRange(bounds[i], bounds[i + 1], i / 2 + 1);
        entries.add(bounds[i] + "\t" + bounds[i + 1]);
      }
      rowKeysInline = String.join("\n", entries);
      logInlineRowKeys(entries);
    }

    if (!cmdLine.hasOption(TO_TIME_OPTION.getOpt())) {
      LOGGER.warn(
        "Row-key mode without --{}: the end time defaults to now - 1 hour, so a row changed in "
          + "the last hour can read as verified, and every run gets a new window, so a re-run "
          + "does not skip keys it already handled. Pin --{} for a repair run.",
        TO_TIME_OPTION.getLongOpt(), TO_TIME_OPTION.getLongOpt());
    }
  }

  /**
   * @param name What the value is, for the error message, such as {@code --row-key value #2}
   * @return The decoded key
   */
  private byte[] validateInlineKey(String key, String name) {
    if (StringUtils.isBlank(key)) {
      throw new IllegalArgumentException(String.format("%s is blank", name));
    }
    if (key.indexOf('\n') >= 0 || key.indexOf('\r') >= 0) {
      throw new IllegalArgumentException(String.format(
        "%s contains a line break. Pass one key per value, and write a line break inside a key as "
          + "\\x0A or \\x0D",
        name));
    }
    try {
      return RowKeyParser.parseLine(key);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(String.format("Invalid %s: %s", name, e.getMessage()), e);
    }
  }

  private void validateInlineRange(String start, String end, int position) {
    String name = String.format("--%s #%d", ROW_KEY_RANGE_OPTION.getLongOpt(), position);
    byte[] startKey = validateInlineKey(start, name + " start");
    byte[] endKey = validateInlineKey(end, name + " end");
    try {
      RowKeyRange.of(startKey, endKey);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(String.format("Invalid %s: %s", name, e.getMessage()), e);
    }
  }

  /**
   * Logs the first few inline keys and ranges as decoded, so an operator can see what the shell
   * passed on. An unquoted {@code \x00} reaches the tool as {@code x00} and would otherwise only
   * show up as a key that does not exist.
   */
  private void logInlineRowKeys(List<String> entries) {
    int shown = Math.min(entries.size(), INLINE_KEYS_LOGGED);
    List<String> decoded = new ArrayList<>(shown);
    for (int i = 0; i < shown; i++) {
      RowKeyRange range = RowKeyParser.parseRange(entries.get(i));
      decoded.add(range.isPoint() ? Bytes.toStringBinary(range.getStart()) : range.toString());
    }
    LOGGER.info("Row-key mode: {} inline row key(s) or range(s), the first {} as decoded: {}",
      entries.size(), shown, decoded);
  }

  private boolean isRowKeyMode() {
    return rowKeysFile != null || rowKeysInline != null;
  }

  /**
   * Fails fast, before any job is built, if the row-keys file is missing, is not a file, or is
   * empty. Does nothing in window mode and for inline keys.
   * @throws IOException if the file cannot be used
   */
  @VisibleForTesting
  void validateRowKeysFile() throws IOException {
    if (rowKeysFile == null) {
      return;
    }
    Path path = new Path(rowKeysFile);
    FileSystem fileSystem = path.getFileSystem(configuration);
    FileStatus status = fileSystem.getFileStatus(path);
    if (!status.isFile()) {
      throw new IOException(String.format("Row keys file %s is not a file", rowKeysFile));
    }
    if (status.getLen() == 0) {
      throw new IOException(String.format("Row keys file %s is empty", rowKeysFile));
    }
  }

  /**
   * Creates or verifies the Phoenix sync tool checkpoint table
   */
  private void createSyncOutputTable(Connection connection) throws SQLException {
    PhoenixSyncTableOutputRepository repository = new PhoenixSyncTableOutputRepository(connection);
    repository.createSyncCheckpointTableIfNotExists();
  }

  /**
   * Sets up the table reference and validates it exists and is suitable for sync operations.
   * Validates that the table is not a VIEW or INDEX
   */
  private PTableType validateAndGetTableType() throws SQLException {
    Properties props = new Properties();
    if (tenantId != null) {
      props.setProperty("TenantId", tenantId);
    }
    try (Connection connection = ConnectionUtil.getInputConnection(configuration, props)) {
      PTable pTable = PhoenixMapReduceUtil.getPTableWithValidation(connection, qTable, false, true);
      return pTable.getType();
    }
  }

  /**
   * A full run repairs the indexes of the table on target, so a table with an index that cannot be
   * repaired is refused here, before a job is submitted that would fail in every mapper attempt. A
   * dry-run writes nothing and goes on, with a warning that a full run would be refused.
   */
  private void validateIndexesCanBeRepaired() throws SQLException, IOException {
    Properties props = new Properties();
    if (tenantId != null) {
      props.setProperty("TenantId", tenantId);
    }
    Configuration targetConf = HBaseConfiguration.createClusterConf(configuration, targetZkQuorum);
    try (Connection connection = ConnectionUtil.getInputConnection(targetConf, props)) {
      PhoenixSyncTableIndexRepairer.checkSupported(connection.unwrap(PhoenixConnection.class),
        qTable, isRawScan);
    } catch (IllegalArgumentException e) {
      if (!isDryRun) {
        throw e;
      }
      LOGGER.warn("{}. This dry-run goes on, but a full run of the table would be refused.",
        e.getMessage());
    }
  }

  private boolean submitPhoenixSyncTableJob() throws Exception {
    if (!isForeground) {
      job.submit();
      LOGGER.info("PhoenixSyncTable Job :{} submitted successfully in background for table {} ",
        job.getJobName(), qTable);
      if (isRowKeyMode()) {
        LOGGER.info("Exit code 0 only means the job was submitted. Check the job counters or the "
          + "ROW checkpoints for what happened to each key, or use --{} to get an exit code that "
          + "reflects the key outcomes.", RUN_FOREGROUND_OPTION.getLongOpt());
      }
      return true;
    }
    LOGGER.info("Running PhoenixSyncTable job: {} for table:{} in foreground.", job.getJobName(),
      qTable);
    boolean success = job.waitForCompletion(true);
    if (success) {
      LOGGER.info("PhoenixSyncTable job: {} completed for table {}", job.getJobName(), qTable);
    } else {
      LOGGER.error("PhoenixSyncTable job {} failed for table {} to target cluster {}",
        job.getJobName(), qTable, targetZkQuorum);
    }
    Counters counters = job.getCounters();
    if (counters != null) {
      long taskCreated = counters.findCounter(JobCounter.TOTAL_LAUNCHED_MAPS).getValue();
      long verifiedMappers =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.MAPPERS_VERIFIED).getValue();
      long mismatchedMappers =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.MAPPERS_MISMATCHED).getValue();
      long repairedMappers =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.MAPPERS_REPAIRED).getValue();
      long unrepairableMappers =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.MAPPERS_UNREPAIRABLE).getValue();
      long repairFailedMappers =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.MAPPERS_REPAIR_FAILED).getValue();
      long chunksVerified =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CHUNKS_VERIFIED).getValue();
      long chunksMismatched =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CHUNKS_MISMATCHED).getValue();
      long chunksRepaired =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CHUNKS_REPAIRED).getValue();
      long chunksUnrepairable =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CHUNKS_UNREPAIRABLE).getValue();
      long chunksRepairFailed =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CHUNKS_REPAIR_FAILED).getValue();
      long sourceRowsProcessed =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.SOURCE_ROWS_PROCESSED).getValue();
      long targetRowsProcessed =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.TARGET_ROWS_PROCESSED).getValue();
      long rowsMissingOnTarget =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.ROWS_MISSING_ON_TARGET).getValue();
      long rowsExtraOnTarget =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.ROWS_EXTRA_ON_TARGET).getValue();
      long rowsDifferentOnTarget = counters
        .findCounter(PhoenixSyncTableMapper.SyncCounters.ROWS_DIFFERENT_ON_TARGET).getValue();
      long rowsCannotRepair =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.ROWS_CANNOT_REPAIR).getValue();
      long cellsMissingOnTarget = counters
        .findCounter(PhoenixSyncTableMapper.SyncCounters.CELLS_MISSING_ON_TARGET).getValue();
      long cellsExtraOnTarget =
        counters.findCounter(PhoenixSyncTableMapper.SyncCounters.CELLS_EXTRA_ON_TARGET).getValue();
      long cellsDifferentOnTarget = counters
        .findCounter(PhoenixSyncTableMapper.SyncCounters.CELLS_DIFFERENT_ON_TARGET).getValue();
      long checkpointWriteFailed = counters
        .findCounter(PhoenixSyncTableMapper.SyncCounters.CHECKPOINT_WRITE_FAILED).getValue();
      LOGGER.info(
        "PhoenixSyncTable job completed, gathered counters are \n Task Created: {}, \n Verified Mappers: {}, \n"
          + "Mismatched Mappers: {}, \n Repaired Mappers: {}, \n Unrepairable Mappers: {}, \n"
          + "Repair Failed Mappers: {}, \n"
          + "Chunks Verified: {}, \n Chunks Mismatched: {}, \n Chunks Repaired: {}, \n"
          + "Chunks Unrepairable: {}, \n Chunks Repair Failed: {}, \n"
          + "Source Rows Processed: {}, \n Target Rows Processed: {}, \n"
          + "Rows Missing On Target: {}, \n Rows Extra On Target: {}, \n"
          + "Rows Different On Target: {}, \n Rows Cannot Repair: {}, \n"
          + "Cells Missing On Target: {}, \n Cells Extra On Target: {}, \n"
          + "Cells Different On Target: {}, \n" + "Checkpoint Write Failed: {}",
        taskCreated, verifiedMappers, mismatchedMappers, repairedMappers, unrepairableMappers,
        repairFailedMappers, chunksVerified, chunksMismatched, chunksRepaired, chunksUnrepairable,
        chunksRepairFailed, sourceRowsProcessed, targetRowsProcessed, rowsMissingOnTarget,
        rowsExtraOnTarget, rowsDifferentOnTarget, rowsCannotRepair, cellsMissingOnTarget,
        cellsExtraOnTarget, cellsDifferentOnTarget, checkpointWriteFailed);
      if (isRowKeyMode()) {
        // Logged ahead of the checkpoint-failure return below, which would otherwise hide them
        LOGGER.info(
          "PhoenixSync row-key counters: Keys Verified: {}, Keys Mismatched: {}, "
            + "Keys Repaired: {}, Keys Unrepairable: {}, Keys Repair Failed: {}",
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_VERIFIED).getValue(),
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_MISMATCHED).getValue(),
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_REPAIRED).getValue(),
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_UNREPAIRABLE).getValue(),
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_REPAIR_FAILED).getValue());
      }
      if (checkpointWriteFailed > 0) {
        LOGGER
          .error("{} chunk(s) had a successful repair attempt but FAILED to write a checkpoint row "
            + "for table {}. Target data was mutated but the audit trail is incomplete. "
            + "Investigate the checkpoint table state before relying on it; affected chunks "
            + "will be re-attempted on the next invocation since they have no terminal "
            + "checkpoint status.", checkpointWriteFailed, qTable);
        return false;
      }
      if (hasUnconvergedKeys(counters)) {
        LOGGER.error(
          "Some row keys or ranges of table {} are not in sync: {} unrepairable and {} repair "
            + "failed. Unrepairable ones usually need a major compaction on the target before a "
            + "re-run can converge. A re-run with the same time window retries them.",
          qTable,
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_UNREPAIRABLE).getValue(),
          counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_REPAIR_FAILED).getValue());
        return false;
      }
    } else {
      LOGGER.warn("Unable to retrieve job counters for table {} - job may have failed "
        + "during initialization", qTable);
    }
    return success;
  }

  /**
   * True if row-key mode left any key that a re-run has to deal with: a key whose repair could not
   * converge, or one that failed. A key that is only MISMATCHED (dry-run) is not counted, because a
   * dry-run reports drift without trying to fix it.
   */
  @VisibleForTesting
  static boolean hasUnconvergedKeys(Counters counters) {
    return counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_UNREPAIRABLE).getValue()
      + counters.findCounter(PhoenixSyncTableMapper.SyncCounters.KEYS_REPAIR_FAILED).getValue() > 0;
  }

  @Override
  public int run(String[] args) throws Exception {
    CommandLine cmdLine;
    try {
      cmdLine = parseOptions(args);
    } catch (IllegalStateException e) {
      printHelpAndExit(e.getMessage(), getOptions());
      return -1;
    }
    configuration = HBaseConfiguration.addHbaseResources(getConf());
    try (Connection globalConn = ConnectionUtil.getInputConnection(configuration)) {
      createSyncOutputTable(globalConn);
    }
    populateSyncTableToolAttributes(cmdLine);
    try {
      validateRowKeysFile();
      PTableType tableType = validateAndGetTableType();
      validateIndexesCanBeRepaired();
      job = configureAndCreatePhoenixSyncTableJob(tableType);
      boolean result = submitPhoenixSyncTableJob();
      return result ? 0 : -1;
    } catch (Exception ex) {
      LOGGER.error(
        "Exception occurred while performing phoenix sync table job for table {} to target {}: {}",
        qTable, targetZkQuorum, ExceptionUtils.getMessage(ex), ex);
      return -1;
    }
  }

  public static void main(String[] args) throws Exception {
    int exitCode = ToolRunner.run(new PhoenixSyncTableTool(), args);
    System.exit(exitCode);
  }

  public static void setPhoenixSyncTableName(Configuration conf, String tableName) {
    Preconditions.checkNotNull(conf);
    conf.set(PHOENIX_SYNC_TABLE_NAME, tableName);
  }

  public static String getPhoenixSyncTableName(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.get(PHOENIX_SYNC_TABLE_NAME);
  }

  public static void setPhoenixSyncTableTargetZkQuorum(Configuration conf, String zkQuorum) {
    Preconditions.checkNotNull(conf);
    conf.set(PHOENIX_SYNC_TABLE_TARGET_ZK_QUORUM, zkQuorum);
  }

  public static String getPhoenixSyncTableTargetZkQuorum(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.get(PHOENIX_SYNC_TABLE_TARGET_ZK_QUORUM);
  }

  public static void setPhoenixSyncTableFromTime(Configuration conf, Long fromTime) {
    Preconditions.checkNotNull(conf);
    conf.setLong(PHOENIX_SYNC_TABLE_FROM_TIME, fromTime);
  }

  public static Long getPhoenixSyncTableFromTime(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getLong(PHOENIX_SYNC_TABLE_FROM_TIME, -1L);
  }

  public static void setPhoenixSyncTableToTime(Configuration conf, Long toTime) {
    Preconditions.checkNotNull(conf);
    conf.setLong(PHOENIX_SYNC_TABLE_TO_TIME, toTime);
  }

  public static long getPhoenixSyncTableToTime(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getLong(PHOENIX_SYNC_TABLE_TO_TIME, -1L);
  }

  public static void setPhoenixSyncTableDryRun(Configuration conf, boolean dryRun) {
    Preconditions.checkNotNull(conf);
    conf.setBoolean(PHOENIX_SYNC_TABLE_DRY_RUN, dryRun);
  }

  public static boolean getPhoenixSyncTableDryRun(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getBoolean(PHOENIX_SYNC_TABLE_DRY_RUN, true);
  }

  public static void setPhoenixSyncTableChunkSizeBytes(Configuration conf, Long chunkSizeBytes) {
    Preconditions.checkNotNull(conf);
    conf.setLong(PHOENIX_SYNC_TABLE_CHUNK_SIZE_BYTES, chunkSizeBytes);
  }

  public static long getPhoenixSyncTableChunkSizeBytes(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getLong(PHOENIX_SYNC_TABLE_CHUNK_SIZE_BYTES,
      DEFAULT_PHOENIX_SYNC_TABLE_CHUNK_SIZE_BYTES);
  }

  public static void setPhoenixSyncTableRawScan(Configuration conf, boolean rawScan) {
    Preconditions.checkNotNull(conf);
    conf.setBoolean(PHOENIX_SYNC_TABLE_RAW_SCAN, rawScan);
  }

  public static boolean getPhoenixSyncTableRawScan(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getBoolean(PHOENIX_SYNC_TABLE_RAW_SCAN, false);
  }

  public static void setPhoenixSyncTableReadAllVersions(Configuration conf,
    boolean readAllVersions) {
    Preconditions.checkNotNull(conf);
    conf.setBoolean(PHOENIX_SYNC_TABLE_READ_ALL_VERSIONS, readAllVersions);
  }

  public static boolean getPhoenixSyncTableReadAllVersions(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getBoolean(PHOENIX_SYNC_TABLE_READ_ALL_VERSIONS, false);
  }

  public static void setPhoenixSyncTableSplitCoalescing(Configuration conf,
    boolean splitCoalescing) {
    Preconditions.checkNotNull(conf);
    conf.setBoolean(PHOENIX_SYNC_TABLE_SPLIT_COALESCING, splitCoalescing);
  }

  public static boolean getPhoenixSyncTableSplitCoalescing(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getBoolean(PHOENIX_SYNC_TABLE_SPLIT_COALESCING,
      DEFAULT_PHOENIX_SYNC_TABLE_SPLIT_COALESCING);
  }

  public static void setPhoenixSyncTableRepairBatchSize(Configuration conf, int batchSize) {
    Preconditions.checkNotNull(conf);
    conf.setInt(PHOENIX_SYNC_TABLE_REPAIR_BATCH_SIZE, batchSize);
  }

  public static int getPhoenixSyncTableRepairBatchSize(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getInt(PHOENIX_SYNC_TABLE_REPAIR_BATCH_SIZE,
      DEFAULT_PHOENIX_SYNC_TABLE_REPAIR_BATCH_SIZE);
  }

  public static void setPhoenixSyncTableRowKeysFile(Configuration conf, String rowKeysFile) {
    Preconditions.checkNotNull(conf);
    conf.set(PHOENIX_SYNC_TABLE_ROW_KEYS_FILE, rowKeysFile);
  }

  /**
   * Returns the row-keys file path, or null if unset. Read with {@code getRaw} so that a path
   * containing {@code ${...}} is not variable-expanded.
   */
  public static String getPhoenixSyncTableRowKeysFile(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getRaw(PHOENIX_SYNC_TABLE_ROW_KEYS_FILE);
  }

  /**
   * Sets the inline row keys, one per line. See {@link #getPhoenixSyncTableRowKeysInline}.
   */
  public static void setPhoenixSyncTableRowKeysInline(Configuration conf, String rowKeys) {
    Preconditions.checkNotNull(conf);
    conf.set(PHOENIX_SYNC_TABLE_ROW_KEYS_INLINE, rowKeys);
  }

  /**
   * Returns the newline-joined inline row keys, or null if unset. Must be read with {@code getRaw}:
   * {@code Configuration.get} expands {@code ${...}}, and a key such as {@code a${user.name}b} is
   * legal row-key text that would otherwise be silently rewritten to a different key.
   */
  public static String getPhoenixSyncTableRowKeysInline(Configuration conf) {
    Preconditions.checkNotNull(conf);
    return conf.getRaw(PHOENIX_SYNC_TABLE_ROW_KEYS_INLINE);
  }

  public static void setPhoenixSyncTableRowKeysPerSplit(Configuration conf, int keysPerSplit) {
    Preconditions.checkNotNull(conf);
    conf.setInt(PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT, keysPerSplit);
  }

  /**
   * Maximum number of row keys in one split. Must be at least 1, otherwise splitting could never
   * make progress.
   */
  public static int getPhoenixSyncTableRowKeysPerSplit(Configuration conf) {
    Preconditions.checkNotNull(conf);
    int keysPerSplit = conf.getInt(PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT,
      DEFAULT_PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT);
    Preconditions.checkArgument(keysPerSplit >= 1, "%s must be at least 1 but was %s",
      PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT, keysPerSplit);
    return keysPerSplit;
  }

  /**
   * True when a non-blank row-keys file or inline row-key list is configured. This is the single
   * predicate that decides between row-key mode and window mode.
   */
  public static boolean isPhoenixSyncTableRowKeyMode(Configuration conf) {
    return StringUtils.isNotBlank(getPhoenixSyncTableRowKeysFile(conf))
      || StringUtils.isNotBlank(getPhoenixSyncTableRowKeysInline(conf));
  }

  public Job getJob() {
    return job;
  }

  @VisibleForTesting
  public Long getStartTime() {
    return startTime;
  }

  @VisibleForTesting
  public Long getEndTime() {
    return endTime;
  }

  @VisibleForTesting
  public String getTenantId() {
    return tenantId;
  }

  @VisibleForTesting
  public String getSchemaName() {
    return schemaName;
  }

  @VisibleForTesting
  public Long getChunkSizeBytes() {
    return chunkSizeBytes;
  }

  @VisibleForTesting
  public boolean isDryRun() {
    return isDryRun;
  }

  @VisibleForTesting
  public boolean isForeground() {
    return isForeground;
  }

  @VisibleForTesting
  public boolean isRawScan() {
    return isRawScan;
  }

  @VisibleForTesting
  public boolean isReadAllVersions() {
    return isReadAllVersions;
  }

  @VisibleForTesting
  public void initializeConfiguration() {
    configuration = HBaseConfiguration.addHbaseResources(getConf());
  }
}
