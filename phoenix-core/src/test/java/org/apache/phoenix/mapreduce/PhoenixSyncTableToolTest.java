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

import static org.apache.phoenix.mapreduce.util.PhoenixMapReduceUtil.INVALID_TIME_RANGE_EXCEPTION_MESSAGE;
import static org.junit.Assert.*;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.phoenix.mapreduce.PhoenixSyncTableMapper.SyncCounters;
import org.apache.phoenix.query.BaseTest;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.query.QueryServicesOptions;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.TemporaryFolder;

import org.apache.phoenix.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.phoenix.thirdparty.org.apache.commons.cli.ParseException;

/**
 * Unit tests for PhoenixSyncTableTool command-line parsing and validation.
 */
public class PhoenixSyncTableToolTest extends BaseTest {

  PhoenixSyncTableTool tool;
  private String tableName;
  private String targetCluster;
  private String schema;
  private String tenantId;

  @Rule
  public ExpectedException exceptionRule = ExpectedException.none();

  @Rule
  public TemporaryFolder tempFolder = new TemporaryFolder();

  @Before
  public void setup() {
    tool = new PhoenixSyncTableTool();
    Configuration conf = HBaseConfiguration.create();
    tool.setConf(conf);
    tool.initializeConfiguration();
    schema = generateUniqueName();
    tableName = generateUniqueName();
    targetCluster = "target-zk1,target-zk2:2181:/hbase";
    tenantId = generateUniqueName();
  }

  @Test
  public void testParseOptionsTimeRangeBothTimesProvided() throws Exception {
    Long startTime = 10L;
    Long endTime = 15L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
  }

  @Test
  public void testParseOptionsTimeRangeBothTimesNull() throws Exception {
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, null, null);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(Long.valueOf(0L), tool.getStartTime());
    // endTime should default to current time - 1 hour
    Long endTime = tool.getEndTime();
    assertNotNull(endTime);
    long expectedEndTime = EnvironmentEdgeManager.currentTimeMillis() - (60 * 60 * 1000);
    assertTrue("End time should be close to (current time - 1 hour)",
      Math.abs(endTime - expectedEndTime) < 10000);
  }

  @Test
  public void testParseOptionsTimeRangeStartTimeOnlyProvided() throws Exception {
    Long startTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, null);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    // endTime should default to current time - 1 hour
    Long endTime = tool.getEndTime();
    assertNotNull(endTime);
    long expectedEndTime = EnvironmentEdgeManager.currentTimeMillis() - (60 * 60 * 1000);
    assertTrue("End time should be close to (current time - 1 hour)",
      Math.abs(endTime - expectedEndTime) < 10000);
  }

  @Test
  public void testParseOptionsTimeRangeEndTimeOnlyProvided() throws Exception {
    Long endTime = 15L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, null, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(Long.valueOf(0L), tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
  }

  @Test
  public void testParseOptionsTimeRangeStartTimeInFuture() throws Exception {
    Long startTime = EnvironmentEdgeManager.currentTimeMillis() + 100000;
    Long endTime = EnvironmentEdgeManager.currentTimeMillis() + 200000;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(RuntimeException.class);
    exceptionRule.expectMessage(INVALID_TIME_RANGE_EXCEPTION_MESSAGE);
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsTimeRangeEndTimeInFuture() throws Exception {
    Long startTime = EnvironmentEdgeManager.currentTimeMillis();
    Long endTime = EnvironmentEdgeManager.currentTimeMillis() + 100000;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(RuntimeException.class);
    exceptionRule.expectMessage(INVALID_TIME_RANGE_EXCEPTION_MESSAGE);
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsTimeRangeStartTimeNullEndTimeInFuture() throws Exception {
    Long endTime = EnvironmentEdgeManager.currentTimeMillis() + 100000;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, null, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(RuntimeException.class);
    exceptionRule.expectMessage(INVALID_TIME_RANGE_EXCEPTION_MESSAGE);
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsTimeRangeStartTimeEqualEndTime() throws Exception {
    Long startTime = 10L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(RuntimeException.class);
    exceptionRule.expectMessage(INVALID_TIME_RANGE_EXCEPTION_MESSAGE);
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsTimeRangeStartTimeGreaterThanEndTime() throws Exception {
    Long startTime = 15L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(RuntimeException.class);
    exceptionRule.expectMessage(INVALID_TIME_RANGE_EXCEPTION_MESSAGE);
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsWithSchema() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertEquals(schema, tool.getSchemaName());
  }

  @Test
  public void testParseOptionsWithoutSchema() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(null, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertNull(tool.getSchemaName());
  }

  @Test
  public void testParseOptionsWithTenantId() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertEquals(tenantId, tool.getTenantId());
  }

  @Test
  public void testParseOptionsWithoutTenantId() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, null, startTime, endTime);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertNull(tool.getTenantId());
  }

  @Test
  public void testParseOptionsWithCustomChunkSize() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    Long chunkSize = 1048576L; // 1MB
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      chunkSize, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertEquals(chunkSize, tool.getChunkSizeBytes());
  }

  @Test
  public void testParseOptionsWithoutChunkSize() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    // Tool should use default chunk size (1GB)
    assertNull(tool.getChunkSizeBytes());
  }

  @Test
  public void testParseOptionsDryRunEnabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, true, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertTrue(tool.isDryRun());
  }

  @Test
  public void testParseOptionsDryRunDisabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertFalse(tool.isDryRun());
  }

  @Test
  public void testParseOptionsRunForeground() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, true);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertTrue(tool.isForeground());
  }

  @Test
  public void testParseOptionsRunBackground() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertFalse(tool.isForeground());
  }

  @Test
  public void testParseOptionsMissingTableName() throws Exception {
    String[] args = new String[] { "--target-cluster", targetCluster };
    exceptionRule.expect(IllegalStateException.class);
    exceptionRule.expectMessage("table-name is a mandatory parameter");
    tool.parseOptions(args);
  }

  @Test
  public void testParseOptionsMissingTargetCluster() throws Exception {
    String[] args = new String[] { "--table-name", tableName };
    exceptionRule.expect(IllegalStateException.class);
    exceptionRule.expectMessage("target-cluster is a mandatory parameter");
    tool.parseOptions(args);
  }

  @Test
  public void testDefaultTimeoutConfigurationValues() {
    // Verify that default timeout configuration keys exist and can be retrieved
    Configuration conf = HBaseConfiguration.create();

    // Test that we can retrieve default values from configuration
    long queryTimeout = conf.getLong(QueryServices.SYNC_TABLE_QUERY_TIMEOUT_ATTRIB,
      QueryServicesOptions.DEFAULT_SYNC_TABLE_QUERY_TIMEOUT);
    long rpcTimeout = conf.getLong(QueryServices.SYNC_TABLE_RPC_TIMEOUT_ATTRIB,
      QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_TIMEOUT);
    long scannerTimeout = conf.getLong(QueryServices.SYNC_TABLE_CLIENT_SCANNER_TIMEOUT_ATTRIB,
      QueryServicesOptions.DEFAULT_SYNC_TABLE_CLIENT_SCANNER_TIMEOUT);
    int rpcRetries = conf.getInt(QueryServices.SYNC_TABLE_RPC_RETRIES_COUNTER,
      QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_RETRIES_COUNTER);

    // When no custom values are set, configuration returns the defaults
    assertEquals("Query timeout should return default when not configured",
      QueryServicesOptions.DEFAULT_SYNC_TABLE_QUERY_TIMEOUT, queryTimeout);
    assertEquals("RPC timeout should return default when not configured",
      QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_TIMEOUT, rpcTimeout);
    assertEquals("Scanner timeout should return default when not configured",
      QueryServicesOptions.DEFAULT_SYNC_TABLE_CLIENT_SCANNER_TIMEOUT, scannerTimeout);
    assertEquals("RPC retries should return default when not configured",
      QueryServicesOptions.DEFAULT_SYNC_TABLE_RPC_RETRIES_COUNTER, rpcRetries);
  }

  @Test
  public void testCustomTimeoutConfigurationCanBeSet() {
    // Verify that custom timeout values can be set in configuration
    Configuration conf = HBaseConfiguration.create();
    long customQueryTimeout = 1200000L; // 20 minutes
    long customRpcTimeout = 120000L; // 2 minutes
    long customScannerTimeout = 360000L; // 6 minutes
    int customRpcRetries = 10;

    // Set custom values
    conf.setLong(QueryServices.SYNC_TABLE_QUERY_TIMEOUT_ATTRIB, customQueryTimeout);
    conf.setLong(QueryServices.SYNC_TABLE_RPC_TIMEOUT_ATTRIB, customRpcTimeout);
    conf.setLong(QueryServices.SYNC_TABLE_CLIENT_SCANNER_TIMEOUT_ATTRIB, customScannerTimeout);
    conf.setInt(QueryServices.SYNC_TABLE_RPC_RETRIES_COUNTER, customRpcRetries);

    // Verify custom values can be retrieved
    assertEquals("Should retrieve custom query timeout", customQueryTimeout,
      conf.getLong(QueryServices.SYNC_TABLE_QUERY_TIMEOUT_ATTRIB, -1));
    assertEquals("Should retrieve custom RPC timeout", customRpcTimeout,
      conf.getLong(QueryServices.SYNC_TABLE_RPC_TIMEOUT_ATTRIB, -1));
    assertEquals("Should retrieve custom scanner timeout", customScannerTimeout,
      conf.getLong(QueryServices.SYNC_TABLE_CLIENT_SCANNER_TIMEOUT_ATTRIB, -1));
    assertEquals("Should retrieve custom RPC retries", customRpcRetries,
      conf.getInt(QueryServices.SYNC_TABLE_RPC_RETRIES_COUNTER, -1));
  }

  @Test
  public void testParseOptionsWithNegativeChunkSize() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    Long negativeChunkSize = -1048576L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      negativeChunkSize, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    exceptionRule.expect(IllegalArgumentException.class);
    exceptionRule.expectMessage("Chunk size must be a positive value");
    tool.populateSyncTableToolAttributes(cmdLine);
  }

  @Test
  public void testParseOptionsWithBothMandatoryOptionsMissing() throws Exception {
    String[] args = new String[] {};
    exceptionRule.expect(IllegalStateException.class);
    exceptionRule.expectMessage("table-name is a mandatory parameter");
    tool.parseOptions(args);
  }

  @Test
  public void testParseOptionsEnableRawScanEnabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false, true, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertTrue("Raw scan should be enabled when flag is present", tool.isRawScan());
  }

  @Test
  public void testParseOptionsEnableRawScanDisabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertFalse("Raw scan should be disabled by default when flag is absent", tool.isRawScan());
  }

  @Test
  public void testParseOptionsEnableReadAllVersionsEnabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false, false, true);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertTrue("Read all versions should be enabled when flag is present",
      tool.isReadAllVersions());
  }

  @Test
  public void testParseOptionsEnableReadAllVersionsDisabled() throws Exception {
    Long startTime = 1L;
    Long endTime = 10L;
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime,
      null, false, false, false, false);
    CommandLine cmdLine = tool.parseOptions(args);
    tool.populateSyncTableToolAttributes(cmdLine);
    assertEquals(startTime, tool.getStartTime());
    assertEquals(endTime, tool.getEndTime());
    assertFalse("Read all versions should be disabled by default when flag is absent",
      tool.isReadAllVersions());
  }

  @Test
  public void testSyncTableConfiguration() {
    final Configuration conf = new Configuration();

    // Test table name
    String testTableName = "TEST_SYNC_TABLE";
    PhoenixSyncTableTool.setPhoenixSyncTableName(conf, testTableName);
    assertEquals("Should retrieve set table name", testTableName,
      PhoenixSyncTableTool.getPhoenixSyncTableName(conf));

    // Test target ZK quorum
    String testZkQuorum = "testhost1:2181,testhost2:2181:/hbase";
    PhoenixSyncTableTool.setPhoenixSyncTableTargetZkQuorum(conf, testZkQuorum);
    assertEquals("Should retrieve set target ZK quorum", testZkQuorum,
      PhoenixSyncTableTool.getPhoenixSyncTableTargetZkQuorum(conf));

    // Test from time
    Long testFromTime = 1000000L;
    PhoenixSyncTableTool.setPhoenixSyncTableFromTime(conf, testFromTime);
    assertEquals("Should retrieve set from time", testFromTime,
      PhoenixSyncTableTool.getPhoenixSyncTableFromTime(conf));

    // Test to time
    long testToTime = 2000000L;
    PhoenixSyncTableTool.setPhoenixSyncTableToTime(conf, testToTime);
    assertEquals("Should retrieve set to time", testToTime,
      PhoenixSyncTableTool.getPhoenixSyncTableToTime(conf));

    // Test dry run flag
    PhoenixSyncTableTool.setPhoenixSyncTableDryRun(conf, true);
    assertTrue("Should retrieve dry run as true",
      PhoenixSyncTableTool.getPhoenixSyncTableDryRun(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableDryRun(conf, false);
    assertFalse("Should retrieve dry run as false",
      PhoenixSyncTableTool.getPhoenixSyncTableDryRun(conf));

    // Test chunk size bytes
    Long testChunkSize = 5000000L; // 5MB
    PhoenixSyncTableTool.setPhoenixSyncTableChunkSizeBytes(conf, testChunkSize);
    assertEquals("Should retrieve set chunk size", testChunkSize.longValue(),
      PhoenixSyncTableTool.getPhoenixSyncTableChunkSizeBytes(conf));

    // Test default chunk size (1GB)
    final Configuration freshConf = new Configuration();
    long defaultChunkSize = 1024L * 1024L * 1024L; // 1GB
    assertEquals("Should return default chunk size when not set", defaultChunkSize,
      PhoenixSyncTableTool.getPhoenixSyncTableChunkSizeBytes(freshConf));

    // Test raw scan flag
    PhoenixSyncTableTool.setPhoenixSyncTableRawScan(conf, true);
    assertTrue("Should retrieve raw scan as true",
      PhoenixSyncTableTool.getPhoenixSyncTableRawScan(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableRawScan(conf, false);
    assertFalse("Should retrieve raw scan as false",
      PhoenixSyncTableTool.getPhoenixSyncTableRawScan(conf));

    // Test default raw scan (should be false - disabled by default)
    final Configuration rawScanConf = new Configuration();
    assertFalse("Should return default raw scan as false when not set",
      PhoenixSyncTableTool.getPhoenixSyncTableRawScan(rawScanConf));

    // Test read all versions flag
    PhoenixSyncTableTool.setPhoenixSyncTableReadAllVersions(conf, true);
    assertTrue("Should retrieve read all versions as true",
      PhoenixSyncTableTool.getPhoenixSyncTableReadAllVersions(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableReadAllVersions(conf, false);
    assertFalse("Should retrieve read all versions as false",
      PhoenixSyncTableTool.getPhoenixSyncTableReadAllVersions(conf));

    // Test default read all versions (should be false - disabled by default)
    final Configuration readAllVersionsConf = new Configuration();
    assertFalse("Should return default read all versions as false when not set",
      PhoenixSyncTableTool.getPhoenixSyncTableReadAllVersions(readAllVersionsConf));
  }

  @Test
  public void testRowKeysPerSplitDefaultsAndRejectsLessThanOne() {
    Configuration conf = new Configuration();
    assertEquals("Should default to 1000 keys per split", 1000,
      PhoenixSyncTableTool.getPhoenixSyncTableRowKeysPerSplit(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysPerSplit(conf, 25);
    assertEquals(25, PhoenixSyncTableTool.getPhoenixSyncTableRowKeysPerSplit(conf));

    for (int invalid : new int[] { 0, -1 }) {
      PhoenixSyncTableTool.setPhoenixSyncTableRowKeysPerSplit(conf, invalid);
      try {
        PhoenixSyncTableTool.getPhoenixSyncTableRowKeysPerSplit(conf);
        fail("Expected keys per split of " + invalid + " to be rejected");
      } catch (IllegalArgumentException e) {
        assertTrue(e.getMessage(),
          e.getMessage().contains(PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT));
      }
    }
  }

  @Test
  public void testRowKeyModeIsOnForAFileOrInlineKeysOnly() {
    Configuration conf = new Configuration();
    assertFalse("Off when neither is set", PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(conf, "/tmp/keys.txt");
    assertTrue(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf));

    Configuration inlineConf = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysInline(inlineConf, "row1");
    assertTrue(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(inlineConf));

    // A blank value is the same as not setting it, so a window run is not hijacked by an
    // empty -D override
    Configuration blankConf = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(blankConf, "");
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysInline(blankConf, "  \n ");
    assertFalse(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(blankConf));
  }

  @Test
  public void testRowKeysAreReadWithoutVariableExpansion() {
    Configuration conf = new Configuration();
    // Configuration.get would expand ${user.name} into the current user, which is another key
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysInline(conf, "a${user.name}b");
    assertEquals("a${user.name}b", PhoenixSyncTableTool.getPhoenixSyncTableRowKeysInline(conf));

    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysFile(conf, "/tmp/${user.name}/keys.txt");
    assertEquals("/tmp/${user.name}/keys.txt",
      PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf));
  }

  /**
   * Parses the base arguments plus {@code extra}, populates the tool, and returns the job
   * configuration the tool would build from them.
   */
  private Configuration configurationFor(String... extra) {
    CommandLine cmdLine = tool.parseOptions(withArgs(extra));
    tool.populateSyncTableToolAttributes(cmdLine);
    Configuration conf = new Configuration();
    tool.setPhoenixSyncTableToolConfiguration(conf);
    return conf;
  }

  private String[] withArgs(String... extra) {
    String[] base = getArgValues(schema, tableName, targetCluster, tenantId, 1L, 10L);
    String[] all = Arrays.copyOf(base, base.length + extra.length);
    System.arraycopy(extra, 0, all, base.length, extra.length);
    return all;
  }

  private void assertRowKeyArgsRejected(String expectedMessagePart, String... extra) {
    try {
      configurationFor(extra);
      fail("Expected the arguments to be rejected: " + Arrays.toString(extra));
    } catch (IllegalArgumentException e) {
      assertTrue("Message should contain '" + expectedMessagePart + "' but was: " + e.getMessage(),
        e.getMessage().contains(expectedMessagePart));
    }
  }

  @Test
  public void testRowKeysFileOptionReachesTheJobConfiguration() {
    for (String option : new String[] { "--row-keys-file", "-rkf" }) {
      PhoenixSyncTableTool freshTool = new PhoenixSyncTableTool();
      freshTool.setConf(HBaseConfiguration.create());
      freshTool.initializeConfiguration();
      freshTool.populateSyncTableToolAttributes(
        freshTool.parseOptions(withArgs(option, "file:///tmp/keys.txt")));
      Configuration conf = new Configuration();
      freshTool.setPhoenixSyncTableToolConfiguration(conf);

      assertEquals("file:///tmp/keys.txt",
        PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf));
      assertNull(PhoenixSyncTableTool.getPhoenixSyncTableRowKeysInline(conf));
      assertTrue(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf));
    }
  }

  @Test
  public void testRepeatedRowKeyOptionKeepsEveryKeyInOrder() throws Exception {
    Configuration conf = configurationFor("--row-key", "a", "-rk", "\\x00\\xFF", "--row-key", "c");

    assertNull(PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf));
    List<RowKeyRange> keys = RowKeyParser.readRanges(conf);
    assertEquals(3, keys.size());
    assertEquals(RowKeyRange.point(Bytes.toBytes("a")), keys.get(0));
    assertEquals(RowKeyRange.point(new byte[] { 0x00, (byte) 0xFF }), keys.get(1));
    assertEquals(RowKeyRange.point(Bytes.toBytes("c")), keys.get(2));
  }

  @Test
  public void testRowKeyStartingWithDashNeedsTheEqualsForm() throws Exception {
    Configuration conf = configurationFor("--row-key=-abc");
    assertEquals(RowKeyRange.point(Bytes.toBytes("-abc")), RowKeyParser.readRanges(conf).get(0));
  }

  @Test
  public void testWindowModeLeavesTheRowKeyConfigurationUnset() {
    Configuration conf = configurationFor();
    assertNull(PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf));
    assertNull(PhoenixSyncTableTool.getPhoenixSyncTableRowKeysInline(conf));
    assertFalse(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf));
  }

  @Test
  public void testRowKeyModeAcceptsTheOtherOptions() {
    String[] args = getArgValues(schema, tableName, targetCluster, tenantId, 1L, 10L, null, true,
      true, true, true);
    String[] withKey = Arrays.copyOf(args, args.length + 2);
    withKey[args.length] = "--row-key";
    withKey[args.length + 1] = "a";

    tool.populateSyncTableToolAttributes(tool.parseOptions(withKey));

    assertTrue(tool.isDryRun());
    assertTrue(tool.isForeground());
    assertTrue(tool.isRawScan());
    assertTrue(tool.isReadAllVersions());
    assertEquals(tenantId, tool.getTenantId());
  }

  @Test
  public void testRowKeyOptionsCannotBeCombinedWithEachOtherOrWithChunking() {
    assertRowKeyArgsRejected("not both", "--row-keys-file", "file:///tmp/k", "--row-key", "a");
    assertRowKeyArgsRejected("only once", "-rkf", "file:///tmp/a", "-rkf", "file:///tmp/b");
    for (String[] keyOption : new String[][] { { "--row-key", "a" },
      { "--row-keys-file", "file:///tmp/k" } }) {
      for (String[] incompatible : new String[][] { { "--chunk-size", "1024" },
        { "--coalesce-split" } }) {
        String[] extra = Arrays.copyOf(keyOption, keyOption.length + incompatible.length);
        System.arraycopy(incompatible, 0, extra, keyOption.length, incompatible.length);
        assertRowKeyArgsRejected("row-key mode does not chunk", extra);
      }
    }
  }

  @Test
  public void testRowKeyOptionsRejectValuesThatWouldChangeTheModeOrTheKeys() {
    // A blank path or key would leave the configuration blank, and the mapper would run the whole
    // window instead
    assertRowKeyArgsRejected("needs a file path", "--row-keys-file", "  ");
    assertRowKeyArgsRejected("value #1 is blank", "--row-key", "");
    assertRowKeyArgsRejected("value #2 is blank", "--row-key", "a", "--row-key", "  ");
    // One more key than the parser attached to an option
    assertRowKeyArgsRejected("Unexpected arguments", "--row-key", "a", "b");
    // A line break would split one key into two when the joined list is read back
    assertRowKeyArgsRejected("line break", "--row-key", "a\nb");
    assertRowKeyArgsRejected("line break", "--row-key", "a\rb");
    // Malformed keys name the value that is wrong
    assertRowKeyArgsRejected("value #2", "--row-key", "ok", "--row-key", "\\x4");
    assertRowKeyArgsRejected("uppercase hex", "--row-key", "\\xZZ");
  }

  @Test
  public void testRowKeyRangeOptionKeepsEveryRangeInOrder() throws Exception {
    Configuration conf =
      configurationFor("--row-key-range", "b", "f", "-rkr", "\\x00", "\\xFF", "-rkr", "-abc", "-b");

    assertNull(PhoenixSyncTableTool.getPhoenixSyncTableRowKeysFile(conf));
    assertTrue(PhoenixSyncTableTool.isPhoenixSyncTableRowKeyMode(conf));
    List<RowKeyRange> ranges = RowKeyParser.readRanges(conf);
    assertEquals(3, ranges.size());
    assertEquals(RowKeyRange.of(Bytes.toBytes("b"), Bytes.toBytes("f")), ranges.get(0));
    assertEquals(RowKeyRange.of(new byte[] { 0x00 }, new byte[] { (byte) 0xFF }), ranges.get(1));
    assertEquals(RowKeyRange.of(Bytes.toBytes("-abc"), Bytes.toBytes("-b")), ranges.get(2));
  }

  @Test
  public void testRowKeyRangesMixWithRowKeys() throws Exception {
    Configuration conf =
      configurationFor("--row-key", "a", "--row-key-range", "b", "f", "--row-key", "z");

    // Keys come first, then ranges, each group in the order given
    List<RowKeyRange> ranges = RowKeyParser.readRanges(conf);
    assertEquals(3, ranges.size());
    assertEquals(RowKeyRange.point(Bytes.toBytes("a")), ranges.get(0));
    assertEquals(RowKeyRange.point(Bytes.toBytes("z")), ranges.get(1));
    assertEquals(RowKeyRange.of(Bytes.toBytes("b"), Bytes.toBytes("f")), ranges.get(2));
  }

  @Test
  public void testRowKeyRangeOptionCannotBeCombinedWithAFileOrChunking() {
    assertRowKeyArgsRejected("not both", "--row-keys-file", "file:///tmp/k", "--row-key-range", "a",
      "b");
    for (String[] incompatible : new String[][] { { "--chunk-size", "1024" },
      { "--coalesce-split" } }) {
      String[] extra =
        Arrays.copyOf(new String[] { "--row-key-range", "a", "b" }, 3 + incompatible.length);
      System.arraycopy(incompatible, 0, extra, 3, incompatible.length);
      assertRowKeyArgsRejected("row-key mode does not chunk", extra);
    }
  }

  @Test
  public void testRowKeyRangeOptionRejectsBoundsThatWouldChangeTheModeOrTheRange() {
    assertRowKeyArgsRejected("#1 start is blank", "--row-key-range", "", "b");
    assertRowKeyArgsRejected("#2 end is blank", "-rkr", "a", "b", "-rkr", "a", "  ");
    assertRowKeyArgsRejected("#1 end", "-rkr", "a", "\\xZZ");
    // Named by position: the check in the Tool, not the later decode of the joined list
    assertRowKeyArgsRejected("#1: range start", "-rkr", "b", "a");
    // A line break would split one range into two when the joined list is read back
    assertRowKeyArgsRejected("line break", "-rkr", "a\nb", "c");
    // A tab inside a bound would be read back as the separator
    assertRowKeyArgsRejected("U+0009", "-rkr", "a\tb", "c");
    // One more value than the two the option takes
    assertRowKeyArgsRejected("Unexpected arguments", "-rkr", "a", "b", "c");
  }

  @Test
  public void testRowKeyRangeOptionNeedsBothBoundsInEveryOccurrence() {
    // A parser that accepted these would pair the values up wrongly: -rkr a -rkr b c as [a, b] and
    // a dangling c
    for (String[] extra : new String[][] { { "-rkr", "a" }, { "-rkr", "a", "-rkr", "b", "c" },
      { "-rkr", "a", "b", "-rkr", "c" }, { "-rkr", "-h", "b" } }) {
      try {
        tool.parseCommandLine(withArgs(extra));
        fail("Expected a parse failure: " + Arrays.toString(extra));
      } catch (ParseException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("rkr"));
      }
    }
  }

  private IOException rowKeysFileFailure(String path) {
    PhoenixSyncTableTool freshTool = new PhoenixSyncTableTool();
    freshTool.setConf(HBaseConfiguration.create());
    freshTool.initializeConfiguration();
    freshTool
      .populateSyncTableToolAttributes(freshTool.parseOptions(withArgs("--row-keys-file", path)));
    try {
      freshTool.validateRowKeysFile();
    } catch (IOException e) {
      return e;
    }
    throw new AssertionError("Expected " + path + " to be rejected");
  }

  @Test
  public void testValidateRowKeysFileAcceptsOnlyAnExistingNonEmptyFile() throws Exception {
    // Window mode and inline keys have no file to check
    tool.populateSyncTableToolAttributes(tool.parseOptions(withArgs()));
    tool.validateRowKeysFile();

    File good = tempFolder.newFile("good.txt");
    Files.write(good.toPath(), "a\n".getBytes(StandardCharsets.UTF_8));
    tool.populateSyncTableToolAttributes(
      tool.parseOptions(withArgs("--row-keys-file", good.toURI().toString())));
    tool.validateRowKeysFile();

    assertTrue(rowKeysFileFailure(new File(tempFolder.getRoot(), "missing.txt").toURI()
      .toString()) instanceof FileNotFoundException);
    assertTrue(rowKeysFileFailure(tempFolder.newFolder("dir").toURI().toString()).getMessage()
      .contains("is not a file"));
    assertTrue(rowKeysFileFailure(tempFolder.newFile("empty.txt").toURI().toString()).getMessage()
      .contains("is empty"));
  }

  @Test
  public void testHasUnconvergedKeysOnlyForUnrepairableOrFailedKeys() {
    assertFalse(PhoenixSyncTableTool.hasUnconvergedKeys(new Counters()));

    for (SyncCounters converged : new SyncCounters[] { SyncCounters.KEYS_VERIFIED,
      SyncCounters.KEYS_MISMATCHED, SyncCounters.KEYS_REPAIRED }) {
      Counters counters = new Counters();
      counters.findCounter(converged).increment(5);
      assertFalse(converged + " alone is not a failure",
        PhoenixSyncTableTool.hasUnconvergedKeys(counters));
    }
    for (SyncCounters unconverged : new SyncCounters[] { SyncCounters.KEYS_UNREPAIRABLE,
      SyncCounters.KEYS_REPAIR_FAILED }) {
      Counters counters = new Counters();
      counters.findCounter(SyncCounters.KEYS_VERIFIED).increment(5);
      counters.findCounter(unconverged).increment(1);
      assertTrue(unconverged + " alone is a failure",
        PhoenixSyncTableTool.hasUnconvergedKeys(counters));
    }
  }

  /**
   * Creates argument array for PhoenixSyncTableTool
   */
  private static String[] getArgValues(String schema, String tableName, String targetCluster,
    String tenantId, Long startTime, Long endTime) {
    return getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime, null, false,
      false, false, false);
  }

  /**
   * Creates argument array with all optional parameters
   */
  private static String[] getArgValues(String schema, String tableName, String targetCluster,
    String tenantId, Long startTime, Long endTime, Long chunkSize, boolean dryRun,
    boolean runForeground) {
    return getArgValues(schema, tableName, targetCluster, tenantId, startTime, endTime, chunkSize,
      dryRun, runForeground, false, false);
  }

  /**
   * Creates argument array with all optional parameters including raw scan and read all versions
   */
  private static String[] getArgValues(String schema, String tableName, String targetCluster,
    String tenantId, Long startTime, Long endTime, Long chunkSize, boolean dryRun,
    boolean runForeground, boolean enableRawScan, boolean enableReadAllVersions) {
    List<String> args = new ArrayList<>();

    if (schema != null) {
      args.add("--schema");
      args.add(schema);
    }

    args.add("--table-name");
    args.add(tableName);

    args.add("--target-cluster");
    args.add(targetCluster);

    if (tenantId != null) {
      args.add("--tenant-id");
      args.add(tenantId);
    }

    if (startTime != null) {
      args.add("--from-time");
      args.add(String.valueOf(startTime));
    }

    if (endTime != null) {
      args.add("--to-time");
      args.add(String.valueOf(endTime));
    }

    if (chunkSize != null) {
      args.add("--chunk-size");
      args.add(String.valueOf(chunkSize));
    }

    if (dryRun) {
      args.add("--dry-run");
    }

    if (runForeground) {
      args.add("--run-foreground");
    }

    if (enableRawScan) {
      args.add("--raw-scan");
    }

    if (enableReadAllVersions) {
      args.add("--read-all-versions");
    }

    return args.toArray(new String[0]);
  }
}
