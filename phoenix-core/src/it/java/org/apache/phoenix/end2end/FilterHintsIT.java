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

import static org.apache.phoenix.end2end.HintTestUtil.MAX_ROWS_SCANNED;
import static org.apache.phoenix.end2end.HintTestUtil.OTHER_ROWS_IN_RANGE;
import static org.apache.phoenix.end2end.HintTestUtil.ROWS_PER_OTHER;
import static org.apache.phoenix.end2end.HintTestUtil.ROWS_PER_TARGET;
import static org.apache.phoenix.end2end.HintTestUtil.TARGETS;
import static org.apache.phoenix.end2end.HintTestUtil.TARGET_ROWS;
import static org.apache.phoenix.end2end.HintTestUtil.assertScnQuerySkips;
import static org.apache.phoenix.end2end.HintTestUtil.createTable;
import static org.apache.phoenix.end2end.HintTestUtil.flush;
import static org.apache.phoenix.end2end.HintTestUtil.hooksSupported;
import static org.apache.phoenix.end2end.HintTestUtil.nonTargets;
import static org.apache.phoenix.end2end.HintTestUtil.targetRows;
import static org.apache.phoenix.end2end.HintTestUtil.tenant;
import static org.apache.phoenix.end2end.HintTestUtil.tick;
import static org.apache.phoenix.end2end.HintTestUtil.upsert;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.VersionInfo;
import org.apache.phoenix.compile.ScanRanges;
import org.apache.phoenix.filter.SkipScanFilter;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.PhoenixRuntime;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Raw time-ranged scans with a SkipScanFilter must seek past the tenants in between, not step
 * through every one of their rows.
 */
@Category(ParallelStatsDisabledTest.class)
public class FilterHintsIT extends ParallelStatsDisabledIT {

  private static final Logger LOGGER = LoggerFactory.getLogger(FilterHintsIT.class);

  private final String url = getUrl();

  @Before
  public void requireHooks() {
    Assume.assumeTrue(hooksSupported());
  }

  @Test
  public void testRawScanSkipsOtherTenants() throws Exception {
    String table = generateUniqueName();
    createTable(url, table, false);
    upsert(url, table, nonTargets(), ROWS_PER_OTHER);
    long windowStart = tick();
    upsert(url, table, TARGETS, ROWS_PER_TARGET);
    long windowEnd = tick();
    flush(table);
    assertScanSkips(table, windowStart, windowEnd);
  }

  @Test
  public void testLaggingFamilySkips() throws Exception {
    String table = generateUniqueName();
    createTable(url, table, true);
    // Family B stays old, so the window prunes its store file: the empty column lives in family A,
    // the first family, so the in-window A.V writes never touch B.
    upsert(url, table, "A.V", nonTargets(), ROWS_PER_OTHER);
    upsert(url, table, "B.V", nonTargets(), ROWS_PER_OTHER);
    upsert(url, table, "B.V", TARGETS, ROWS_PER_TARGET);
    long windowStart = tick();
    upsert(url, table, "A.V", TARGETS, ROWS_PER_TARGET);
    long windowEnd = tick();
    flush(table);
    assertScanSkips(table, windowStart, windowEnd);
  }

  @Test
  public void testScnQuerySkips() throws Exception {
    assertScnQuerySkips(url, generateUniqueName());
  }

  /** The scan hgrate builds per tenant batch: raw, time-ranged, skip scan over the tenants. */
  private void assertScanSkips(String table, long windowStart, long windowEnd) throws Exception {
    Scan scan = tenantScan(table, windowStart, windowEnd);
    List<String> rows = new ArrayList<>();
    long scanned;
    try (Table t = getUtility().getConnection().getTable(TableName.valueOf(table));
      ResultScanner rs = t.getScanner(scan)) {
      for (Result r : rs) {
        rows.add(Bytes.toString(r.getRow()));
      }
      scanned = rs.getScanMetrics().countOfRowsScanned.get();
    }
    assertEquals(targetRows(), rows);
    LOGGER.info("Rows scanned {} of {}", scanned, TARGET_ROWS + OTHER_ROWS_IN_RANGE);
    assertTrue(
      "HBase " + VersionInfo.getVersion() + ": rows scanned " + scanned + " > " + MAX_ROWS_SCANNED,
      scanned <= MAX_ROWS_SCANNED);
  }

  private Scan tenantScan(String table, long windowStart, long windowEnd) throws Exception {
    RowKeySchema schema;
    try (Connection conn = DriverManager.getConnection(url)) {
      schema = PhoenixRuntime.getTable(conn, table).getRowKeySchema();
    }
    List<KeyRange> keys = new ArrayList<>();
    for (int t : TARGETS) {
      keys.add(PChar.INSTANCE.getKeyRange(Bytes.toBytes(tenant(t)), SortOrder.ASC));
    }
    Scan scan = new Scan();
    scan.setRaw(true);
    scan.setCacheBlocks(false);
    scan.setCaching(1000);
    scan.setScanMetricsEnabled(true);
    scan.setTimeRange(windowStart, windowEnd);
    scan.withStartRow(Bytes.toBytes(tenant(TARGETS[0])));
    scan.withStopRow(ByteUtil.nextKey(Bytes.toBytes(tenant(TARGETS[TARGETS.length - 1]))));
    scan.setFilter(new SkipScanFilter(ScanRanges.createPointLookup(keys).getRanges(), schema));
    return scan;
  }
}
