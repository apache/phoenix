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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.phoenix.mapreduce.util.PhoenixConfigurationUtil;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.KeyRange;
import org.junit.Before;
import org.junit.Test;

/**
 * Unit tests for PhoenixSyncTableInputFormat. Tests various scenarios of filtering completed splits
 * and split coalescing functionality.
 */
public class PhoenixSyncTableInputFormatTest {

  private PhoenixSyncTableInputFormat inputFormat = new PhoenixSyncTableInputFormat();

  private ConnectionQueryServices mockQueryServices;
  private byte[] physicalTableName = Bytes.toBytes("TEST_TABLE");

  @Before
  public void setup() throws Exception {
    mockQueryServices = mock(ConnectionQueryServices.class);
  }

  /**
   * Helper method to create a PhoenixInputSplit with given key range boundaries.
   */
  private PhoenixInputSplit createSplit(byte[] start, byte[] end) {
    Scan scan = new Scan();
    scan.withStartRow(start, true);
    scan.withStopRow(end, false);
    return new PhoenixInputSplit(Collections.singletonList(scan));
  }

  /**
   * Helper method to create a KeyRange with given boundaries.
   */
  private KeyRange createKeyRange(byte[] start, byte[] end) {
    return KeyRange.getKeyRange(start, true, end, false);
  }

  @Test
  public void testNoCompletedRegions() {
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    allSplits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    allSplits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));

    List<KeyRange> completedRegions = new ArrayList<>();

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("All splits should be unprocessed when no completed regions", 3, result.size());
    assertEquals(allSplits, result);
  }

  @Test
  public void testAllRegionsCompleted() {
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    allSplits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    allSplits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("d")));
    completedRegions.add(createKeyRange(Bytes.toBytes("d"), Bytes.toBytes("g")));
    completedRegions.add(createKeyRange(Bytes.toBytes("g"), Bytes.toBytes("j")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("No splits should be unprocessed when all regions completed", 0, result.size());
  }

  @Test
  public void testPartiallyCompletedRegions() {
    // Scenario: Some regions completed, some pending
    // Splits: [a,d), [d,g), [g,j)
    // Completed: [a,d), [g,j)
    // Expected unprocessed: [d,g)
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    allSplits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    allSplits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("d")));
    completedRegions.add(createKeyRange(Bytes.toBytes("g"), Bytes.toBytes("j")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Only middle split should be unprocessed", 1, result.size());
    PhoenixInputSplit unprocessed = (PhoenixInputSplit) result.get(0);
    assertTrue("Should be [d,g) split",
      Bytes.equals(Bytes.toBytes("d"), unprocessed.getKeyRange().getLowerRange()));
    assertTrue("Should be [d,g) split",
      Bytes.equals(Bytes.toBytes("g"), unprocessed.getKeyRange().getUpperRange()));
  }

  @Test
  public void testSplitExtendsAcrossCompleted() {
    // Scenario: Split extends beyond completed region on both sides
    // Split: [a,k)
    // Completed: [c,g)
    // Expected unprocessed: [a,k) (completed is inside split, not fully contained)
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("k")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("c"), Bytes.toBytes("g")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Split should be unprocessed when completed is inside split", 1, result.size());
  }

  @Test
  public void testExactMatchSplitAndCompleted() {
    // Scenario: Split exactly matches completed region
    // Split: [a,d)
    // Completed: [a,d)
    // Expected unprocessed: none
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("d")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Split should be filtered out when it exactly matches completed region", 0,
      result.size());
  }

  @Test
  public void testLastRegionWithEmptyEndRow() {
    // Scenario: Last region with empty end row that partially overlaps with a middle split
    // Splits: [a,d), [d,g), [g,[])
    // Completed: [f,[]) - fully contains [g,[]) and partially overlaps [d,g)
    // Expected unprocessed: [a,d), [d,g) - partial overlap means split is NOT filtered
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    allSplits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    allSplits.add(createSplit(Bytes.toBytes("g"), HConstants.EMPTY_END_ROW));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("f"), HConstants.EMPTY_END_ROW));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals(
      "First two splits should be unprocessed (partial overlap keeps split), last should be filtered",
      2, result.size());
    PhoenixInputSplit first = (PhoenixInputSplit) result.get(0);
    PhoenixInputSplit second = (PhoenixInputSplit) result.get(1);
    assertTrue("First should be [a,d) split",
      Bytes.equals(Bytes.toBytes("a"), first.getKeyRange().getLowerRange()));
    assertTrue("Second should be [d,g) split",
      Bytes.equals(Bytes.toBytes("d"), second.getKeyRange().getLowerRange()));
  }

  @Test
  public void testCompletedRegionCoversMultipleSplits() {
    // Scenario: One completed region covers multiple splits
    // Splits: [a,c), [c,e), [e,g)
    // Completed: [a,g)
    // Expected unprocessed: none
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("c")));
    allSplits.add(createSplit(Bytes.toBytes("c"), Bytes.toBytes("e")));
    allSplits.add(createSplit(Bytes.toBytes("e"), Bytes.toBytes("g")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("g")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("All splits should be filtered when covered by one large completed region", 0,
      result.size());
  }

  @Test
  public void testInterleavedCompletedAndUnprocessed() {
    // Scenario: Completed and unprocessed regions interleaved
    // Splits: [a,c), [c,e), [e,g), [g,i), [i,k)
    // Completed: [a,c), [e,g), [i,k)
    // Expected unprocessed: [c,e), [g,i)
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("c")));
    allSplits.add(createSplit(Bytes.toBytes("c"), Bytes.toBytes("e")));
    allSplits.add(createSplit(Bytes.toBytes("e"), Bytes.toBytes("g")));
    allSplits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("i")));
    allSplits.add(createSplit(Bytes.toBytes("i"), Bytes.toBytes("k")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("c")));
    completedRegions.add(createKeyRange(Bytes.toBytes("e"), Bytes.toBytes("g")));
    completedRegions.add(createKeyRange(Bytes.toBytes("i"), Bytes.toBytes("k")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Should have 2 unprocessed splits", 2, result.size());
    PhoenixInputSplit split1 = (PhoenixInputSplit) result.get(0);
    PhoenixInputSplit split2 = (PhoenixInputSplit) result.get(1);

    assertTrue("First unprocessed should be [c,e)",
      Bytes.equals(Bytes.toBytes("c"), split1.getKeyRange().getLowerRange()));
    assertTrue("Second unprocessed should be [g,i)",
      Bytes.equals(Bytes.toBytes("g"), split2.getKeyRange().getLowerRange()));
  }

  @Test
  public void testEmptyStartRow() {
    // Scenario: First region with empty start row
    // Splits: [[],c), [c,f)
    // Completed: [[],c)
    // Expected unprocessed: [c,f)
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(HConstants.EMPTY_START_ROW, Bytes.toBytes("c")));
    allSplits.add(createSplit(Bytes.toBytes("c"), Bytes.toBytes("f")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(HConstants.EMPTY_START_ROW, Bytes.toBytes("c")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Second split should be unprocessed", 1, result.size());
    PhoenixInputSplit unprocessed = (PhoenixInputSplit) result.get(0);
    assertTrue("Should be [c,f) split",
      Bytes.equals(Bytes.toBytes("c"), unprocessed.getKeyRange().getLowerRange()));
  }

  @Test
  public void testUnsortedInputSplits() {
    // Scenario: Verify that input splits are sorted before processing
    // Splits (unsorted): [g,j), [a,d), [d,g)
    // Completed: [a,d)
    // Expected unprocessed: [d,g), [g,j) (after sorting)
    List<InputSplit> allSplits = new ArrayList<>();
    allSplits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j"))); // out of order
    allSplits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    allSplits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));

    List<KeyRange> completedRegions = new ArrayList<>();
    completedRegions.add(createKeyRange(Bytes.toBytes("a"), Bytes.toBytes("d")));

    List<InputSplit> result = inputFormat.filterCompletedSplits(allSplits, completedRegions);

    assertEquals("Should have 2 unprocessed splits after sorting", 2, result.size());
    // Verify sorted order
    PhoenixInputSplit split1 = (PhoenixInputSplit) result.get(0);
    PhoenixInputSplit split2 = (PhoenixInputSplit) result.get(1);

    assertTrue("First should be [d,g)",
      Bytes.compareTo(split1.getKeyRange().getLowerRange(), split2.getKeyRange().getLowerRange())
          < 0);
  }

  @SuppressWarnings("rawtypes")
  @Test
  public void testCreateRecordReaderReturnsNoOpReader() {
    RecordReader reader = inputFormat.createRecordReader(null, null);
    assertNotNull("createRecordReader should never return null", reader);
    assertTrue("Should return a PhoenixNoOpPerRangeRecordReader",
      reader instanceof PhoenixNoOpPerRangeRecordReader);
  }

  @Test
  public void testCoalesceSplitsWithSingleServer() throws Exception {
    // Create 3 PhoenixInputSplits all on same server
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    splits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    splits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));

    // Create mock region location - all splits on server1
    HRegionLocation mockRegion = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));

    // Mock ConnectionQueryServices: all splits → server1
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(mockRegion);

    // Call coalesceSplits()
    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    // Verify: 1 coalesced split (all on same server)
    assertEquals("Should have 1 coalesced split (all on same server)", 1, result.size());

    // Verify: Split is coalesced and contains 3 KeyRanges
    PhoenixInputSplit coalescedSplit = (PhoenixInputSplit) result.get(0);

    assertTrue("Split should be coalesced", coalescedSplit.isCoalesced());
    assertEquals("Split should have 3 KeyRanges", 3, coalescedSplit.getKeyRanges().size());

    // Verify: KeyRanges are sorted
    List<KeyRange> keyRanges = coalescedSplit.getKeyRanges();
    assertTrue("First KeyRange should start with 'a'",
      Bytes.equals(Bytes.toBytes("a"), keyRanges.get(0).getLowerRange()));
    assertTrue("Second KeyRange should start with 'd'",
      Bytes.equals(Bytes.toBytes("d"), keyRanges.get(1).getLowerRange()));
    assertTrue("Third KeyRange should start with 'g'",
      Bytes.equals(Bytes.toBytes("g"), keyRanges.get(2).getLowerRange()));
  }

  @Test
  public void testCoalesceSplitsWithMultipleServers() throws Exception {
    // Create 6 PhoenixInputSplits
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("c")));
    splits.add(createSplit(Bytes.toBytes("c"), Bytes.toBytes("e")));
    splits.add(createSplit(Bytes.toBytes("e"), Bytes.toBytes("g")));
    splits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("i")));
    splits.add(createSplit(Bytes.toBytes("i"), Bytes.toBytes("k")));
    splits.add(createSplit(Bytes.toBytes("k"), Bytes.toBytes("m")));

    // Create mock region locations BEFORE stubbing to avoid nested stubbing issues
    HRegionLocation mockRegionA = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    HRegionLocation mockRegionC = createMockRegionLocation("server1:16020", Bytes.toBytes("c"));
    HRegionLocation mockRegionE = createMockRegionLocation("server1:16020", Bytes.toBytes("e"));
    HRegionLocation mockRegionG = createMockRegionLocation("server2:16020", Bytes.toBytes("g"));
    HRegionLocation mockRegionI = createMockRegionLocation("server2:16020", Bytes.toBytes("i"));
    HRegionLocation mockRegionK = createMockRegionLocation("server2:16020", Bytes.toBytes("k"));

    // Mock ConnectionQueryServices: first 3 splits → server1, last 3 splits → server2
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("a")))
      .thenReturn(mockRegionA);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("c")))
      .thenReturn(mockRegionC);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("e")))
      .thenReturn(mockRegionE);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("g")))
      .thenReturn(mockRegionG);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("i")))
      .thenReturn(mockRegionI);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("k")))
      .thenReturn(mockRegionK);

    // Call coalesceSplits()
    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    // Verify: 2 coalesced splits (one per server)
    assertEquals("Should have 2 coalesced splits (one per server)", 2, result.size());

    // Verify: Each split is coalesced and contains 3 KeyRanges
    PhoenixInputSplit split1 = (PhoenixInputSplit) result.get(0);
    PhoenixInputSplit split2 = (PhoenixInputSplit) result.get(1);

    assertTrue("Split 1 should be coalesced", split1.isCoalesced());
    assertTrue("Split 2 should be coalesced", split2.isCoalesced());

    assertEquals("Split 1 should have 3 KeyRanges", 3, split1.getKeyRanges().size());
    assertEquals("Split 2 should have 3 KeyRanges", 3, split2.getKeyRanges().size());

    // Verify: Splits are sorted by start key within each server group
    List<KeyRange> keyRanges1 = split1.getKeyRanges();
    List<KeyRange> keyRanges2 = split2.getKeyRanges();

    // Check that KeyRanges are sorted (each should be less than next)
    for (int i = 0; i < keyRanges1.size() - 1; i++) {
      assertTrue("KeyRanges in split 1 should be sorted",
        Bytes.compareTo(keyRanges1.get(i).getLowerRange(), keyRanges1.get(i + 1).getLowerRange())
            < 0);
    }
    for (int i = 0; i < keyRanges2.size() - 1; i++) {
      assertTrue("KeyRanges in split 2 should be sorted",
        Bytes.compareTo(keyRanges2.get(i).getLowerRange(), keyRanges2.get(i + 1).getLowerRange())
            < 0);
    }
  }

  @Test
  public void testCoalesceSplitsWithEmptyList() throws Exception {
    // Test edge case: empty input list
    List<InputSplit> splits = new ArrayList<>();

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("Should return empty list for empty input", 0, result.size());
  }

  @Test
  public void testCoalesceSplitsWithSingleSplit() throws Exception {
    // Test edge case: single split (no coalescing needed)
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));

    HRegionLocation mockRegion = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(mockRegion);

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("Should return 1 split", 1, result.size());
    PhoenixInputSplit resultSplit = (PhoenixInputSplit) result.get(0);
    assertFalse("Single split should not be marked as coalesced", resultSplit.isCoalesced());
    assertEquals("Should have 1 KeyRange", 1, resultSplit.getKeyRanges().size());
  }

  @Test
  public void testCoalesceSplitsWithNullRegionLocationFallsBackToUnknownServer() throws Exception {
    // Null location (e.g. region in transition) — split should be placed in UNKNOWN_SERVER bucket.
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));

    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(null);

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("Should return 1 split assigned to UNKNOWN_SERVER bucket", 1, result.size());
    PhoenixInputSplit resultSplit = (PhoenixInputSplit) result.get(0);
    // The split is coalesced under UNKNOWN_SERVER — location reflects that server name.
    assertEquals("Split location should be UNKNOWN_SERVER",
      PhoenixSyncTableInputFormat.UNKNOWN_SERVER, resultSplit.getLocations()[0]);
  }

  @Test
  public void testCoalesceSplitsWithNullServerNameFallsBackToUnknownServer() throws Exception {
    // Location present but serverName is null (e.g. region in transition) — same fallback.
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));

    HRegionLocation nullServerLocation = mock(HRegionLocation.class);
    when(nullServerLocation.getServerName()).thenReturn(null);
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(nullServerLocation);

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("Should return 1 split assigned to UNKNOWN_SERVER bucket", 1, result.size());
    PhoenixInputSplit resultSplit = (PhoenixInputSplit) result.get(0);
    assertEquals("Split location should be UNKNOWN_SERVER",
      PhoenixSyncTableInputFormat.UNKNOWN_SERVER, resultSplit.getLocations()[0]);
  }

  @Test
  public void testCoalesceSplitsMultipleNullLocationsCoalescedIntoOneUnknownSplit()
    throws Exception {
    // Multiple splits with unavailable region location — all grouped into one UNKNOWN_SERVER split.
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    splits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    splits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));

    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(null);

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("All RIT splits should be coalesced into one UNKNOWN_SERVER split", 1,
      result.size());
    PhoenixInputSplit coalescedSplit = (PhoenixInputSplit) result.get(0);
    assertTrue("UNKNOWN_SERVER split should be marked as coalesced", coalescedSplit.isCoalesced());
    assertEquals("Should contain all 3 KeyRanges", 3, coalescedSplit.getKeyRanges().size());
  }

  @Test
  public void testCoalesceSplitsMixedValidAndNullLocations() throws Exception {
    // Scenario: 2 splits on server1, 2 splits with null location (RIT).
    // Expected: 2 output splits — 1 coalesced on server1, 1 coalesced on UNKNOWN_SERVER.
    // This is the most realistic production scenario: a region split mid-job affects only a
    // subset of regions while the rest are healthy.
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));
    splits.add(createSplit(Bytes.toBytes("d"), Bytes.toBytes("g")));
    splits.add(createSplit(Bytes.toBytes("g"), Bytes.toBytes("j")));
    splits.add(createSplit(Bytes.toBytes("j"), Bytes.toBytes("m")));

    HRegionLocation mockRegion = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("a")))
      .thenReturn(mockRegion);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("d")))
      .thenReturn(mockRegion);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("g")))
      .thenReturn(null);
    when(mockQueryServices.getTableRegionLocation(physicalTableName, Bytes.toBytes("j")))
      .thenReturn(null);

    List<InputSplit> result =
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);

    assertEquals("Should produce 2 splits: server1 bucket + UNKNOWN_SERVER bucket", 2,
      result.size());

    // Collect split locations
    List<String> locations = new ArrayList<>();
    for (InputSplit s : result) {
      locations.add(((PhoenixInputSplit) s).getLocations()[0]);
    }

    assertTrue("Should have a server1 split", locations.contains("server1:16020"));
    assertTrue("Should have an UNKNOWN_SERVER split",
      locations.contains(PhoenixSyncTableInputFormat.UNKNOWN_SERVER));

    // Verify key range counts: server1 gets 2, UNKNOWN_SERVER gets 2
    for (InputSplit s : result) {
      PhoenixInputSplit ps = (PhoenixInputSplit) s;
      String loc = ps.getLocations()[0];
      if ("server1:16020".equals(loc)) {
        assertEquals("server1 bucket should have 2 KeyRanges", 2, ps.getKeyRanges().size());
      } else {
        assertEquals("UNKNOWN_SERVER bucket should have 2 KeyRanges", 2, ps.getKeyRanges().size());
      }
    }
  }

  @Test
  public void testCoalesceSplitsFailureThrowsForGenuineClusterError() throws Exception {
    // A real cluster error (SQLException) should still propagate — not be swallowed.
    List<InputSplit> splits = new ArrayList<>();
    splits.add(createSplit(Bytes.toBytes("a"), Bytes.toBytes("d")));

    SQLException simulatedFailure =
      new SQLException("Simulated RegionServer communication failure");
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenThrow(simulatedFailure);

    try {
      inputFormat.coalesceSplits(splits, mockQueryServices, physicalTableName);
      fail("Expected SQLException to be thrown for a genuine cluster error");
    } catch (SQLException e) {
      assertTrue("Exception message should be preserved",
        e.getMessage().contains("Simulated RegionServer communication failure"));
    }
  }

  /**
   * Helper method to create a mock HRegionLocation with the given server address and start key.
   */
  private HRegionLocation createMockRegionLocation(String serverAddress, byte[] startKey) {
    HRegionLocation mockRegionLocation = mock(HRegionLocation.class);
    ServerName mockServerName = mock(ServerName.class);
    // Create a real Address object instead of mocking it, since toString() is final
    // Parse the serverAddress string to extract hostname and port
    String[] parts = serverAddress.split(":");
    String hostname = parts[0];
    int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 16020;
    org.apache.hadoop.hbase.net.Address address =
      org.apache.hadoop.hbase.net.Address.fromParts(hostname, port);

    when(mockServerName.getAddress()).thenReturn(address);
    when(mockRegionLocation.getServerName()).thenReturn(mockServerName);
    return mockRegionLocation;
  }

  /**
   * Like {@link #createMockRegionLocation(String, byte[])}, but the location also reports the
   * region it belongs to, so that callers can cache the region's key range.
   */
  private HRegionLocation createMockRegionLocation(String serverAddress, byte[] startKey,
    byte[] endKey) {
    HRegionLocation location = createMockRegionLocation(serverAddress, startKey);
    RegionInfo region = mock(RegionInfo.class);
    when(region.getStartKey()).thenReturn(startKey);
    when(region.getEndKey()).thenReturn(endKey);
    when(location.getRegion()).thenReturn(region);
    return location;
  }

  /**
   * Makes the mocked ConnectionQueryServices answer region lookups from the given regions, the way
   * a real cluster would: the region whose [start, end) holds the key, or null if none does. An
   * empty end means the last region.
   */
  private void mockRegions(String[] servers, byte[][] starts, byte[][] ends) throws Exception {
    HRegionLocation[] locations = new HRegionLocation[servers.length];
    for (int i = 0; i < servers.length; i++) {
      locations[i] = createMockRegionLocation(servers[i], starts[i], ends[i]);
    }
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenAnswer(invocation -> {
        byte[] key = invocation.getArgument(1);
        for (int i = 0; i < servers.length; i++) {
          if (
            Bytes.compareTo(key, starts[i]) >= 0
              && (ends[i].length == 0 || Bytes.compareTo(key, ends[i]) < 0)
          ) {
            return locations[i];
          }
        }
        return null;
      });
  }

  private static List<byte[]> keysOf(InputSplit split) {
    List<byte[]> keys = new ArrayList<>();
    for (KeyRange range : ((PhoenixInputSplit) split).getKeyRanges()) {
      keys.add(range.getLowerRange());
    }
    return keys;
  }

  private static RowKeyRange range(String start, String end) {
    return RowKeyRange.of(Bytes.toBytes(start), Bytes.toBytes(end));
  }

  private static List<RowKeyRange> points(String... values) {
    List<RowKeyRange> points = new ArrayList<>();
    for (String value : values) {
      points.add(RowKeyRange.point(Bytes.toBytes(value)));
    }
    return points;
  }

  private static void assertRanges(List<RowKeyRange> actual, String... expected) {
    List<String> strings = new ArrayList<>();
    for (RowKeyRange range : actual) {
      strings.add(range.toString());
    }
    assertEquals(Arrays.asList(expected), strings);
  }

  /** Each scan of the split as "start..stop", with the stop row exactly as scanned */
  private static Set<String> scanBoundsOf(List<InputSplit> splits) {
    Set<String> bounds = new TreeSet<>();
    for (InputSplit split : splits) {
      List<String> scans = new ArrayList<>();
      for (Scan scan : ((PhoenixInputSplit) split).getScans()) {
        scans.add(Bytes.toStringBinary(scan.getStartRow()) + ".."
          + Bytes.toStringBinary(scan.getStopRow()));
      }
      bounds.add(String.join(",", scans));
    }
    return bounds;
  }

  private static void assertKeys(List<byte[]> actual, String... expected) {
    assertEquals(Arrays.asList(expected), toStrings(actual));
  }

  private static List<String> toStrings(List<byte[]> keys) {
    List<String> strings = new ArrayList<>();
    for (byte[] key : keys) {
      strings.add(Bytes.toStringBinary(key));
    }
    return strings;
  }

  private static Configuration keySplitConf(int keysPerSplit) {
    Configuration conf = new Configuration();
    PhoenixSyncTableTool.setPhoenixSyncTableRowKeysPerSplit(conf, keysPerSplit);
    return conf;
  }

  @Test
  public void testNormalizeRangesUsesUnsignedOrderAndCollapsesDuplicates() {
    List<RowKeyRange> input = new ArrayList<>();
    for (byte[] key : new byte[][] { { (byte) 0x80 }, { 0x7F }, { 0x01, 0x00 }, { 0x01 },
      { 0x7F } }) {
      input.add(RowKeyRange.point(key));
    }

    List<RowKeyRange> result = PhoenixSyncTableInputFormat.normalizeRanges(input);

    // 0x80 sorts after 0x7F because bytes compare as unsigned, as HBase stores rows. \x01 and
    // \x01\x00 are neighbours, so they merge.
    assertRanges(result, "[\\x01, \\x01\\x00]", "[\\x7F, \\x7F]", "[\\x80, \\x80]");
  }

  @Test
  public void testNormalizeRangesMergesOverlappingRangesAndAbsorbsKeysInside() {
    List<RowKeyRange> input = new ArrayList<>();
    input.add(range("m", "p"));
    input.add(range("a", "d"));
    input.add(range("c", "f"));
    input.add(RowKeyRange.point(Bytes.toBytes("e")));
    input.add(RowKeyRange.point(Bytes.toBytes("n")));
    input.add(range("b", "c"));
    input.add(RowKeyRange.point(Bytes.toBytes("z")));

    assertRanges(PhoenixSyncTableInputFormat.normalizeRanges(input), "[a, f]", "[m, p]", "[z, z]");
  }

  @Test
  public void testNormalizeRangesMergesOnlyRangesThatTouch() {
    byte[] b = Bytes.toBytes("b");
    List<RowKeyRange> touching = new ArrayList<>();
    touching.add(range("a", "b"));
    // b\x00 is the very next row after b, so nothing lies between the two ranges
    touching.add(RowKeyRange.of(Bytes.add(b, new byte[] { 0 }), Bytes.toBytes("c")));
    assertRanges(PhoenixSyncTableInputFormat.normalizeRanges(touching), "[a, c]");

    List<RowKeyRange> apart = new ArrayList<>();
    apart.add(range("a", "b"));
    // b\x00\x00 is not in either range, so the ranges must stay two
    apart.add(RowKeyRange.of(Bytes.add(b, new byte[] { 0, 0 }), Bytes.toBytes("c")));
    assertEquals(2, PhoenixSyncTableInputFormat.normalizeRanges(apart).size());
  }

  @Test
  public void testDropContainedKeepsOrderAndIgnoresCheckpointOrder() {
    List<RowKeyRange> requested = points("a", "b", "c", "d");

    assertRanges(PhoenixSyncTableInputFormat.dropContained(requested, points("d", "b", "x")),
      "[a, a]", "[c, c]");
    assertRanges(PhoenixSyncTableInputFormat.dropContained(requested, points()), "[a, a]", "[b, b]",
      "[c, c]", "[d, d]");
    assertTrue("Nothing is left when every key is checkpointed",
      PhoenixSyncTableInputFormat.dropContained(requested, points("d", "c", "b", "a")).isEmpty());
  }

  @Test
  public void testDropContainedDropsOnlyWhatACheckpointFullyCovers() {
    List<RowKeyRange> checkpointed = new ArrayList<>();
    checkpointed.add(range("a", "f"));
    checkpointed.add(RowKeyRange.point(Bytes.toBytes("m")));

    List<RowKeyRange> requested = new ArrayList<>();
    requested.add(range("b", "d"));
    requested.add(range("a", "f"));
    requested.add(range("d", "g"));
    requested.add(RowKeyRange.point(Bytes.toBytes("f")));
    requested.add(range("m", "n"));
    requested.add(RowKeyRange.point(Bytes.toBytes("m")));

    // [d, g] runs past the checkpoint and [m, n] past the one key checkpointed at m, so those two
    // are processed again, whole
    assertRanges(PhoenixSyncTableInputFormat.dropContained(requested, checkpointed), "[d, g]",
      "[m, n]");
  }

  @Test
  public void testDropContainedCountsCheckpointsThatTogetherCoverARange() {
    List<RowKeyRange> checkpointed = new ArrayList<>();
    checkpointed.add(range("a", "f"));
    checkpointed.add(range("e", "k"));

    assertTrue("[a, f] and [e, k] overlap, so together they cover [c, j]",
      PhoenixSyncTableInputFormat.dropContained(Arrays.asList(range("c", "j")), checkpointed)
        .isEmpty());
  }

  @Test
  public void testRangeScanIsClosedAtBothEnds() {
    byte[] key = { 'k', 0x00, (byte) 0xFF };

    Scan point = PhoenixSyncTableInputFormat.rangeScan(RowKeyRange.point(key));

    assertArrayEquals(key, point.getStartRow());
    assertTrue(point.includeStartRow());
    assertArrayEquals("Stop row is the last key followed by a zero byte",
      new byte[] { 'k', 0x00, (byte) 0xFF, 0x00 }, point.getStopRow());
    assertFalse(point.includeStopRow());

    Scan range = PhoenixSyncTableInputFormat.rangeScan(range("b", "f"));

    assertArrayEquals(Bytes.toBytes("b"), range.getStartRow());
    assertArrayEquals("The last key is part of the range", new byte[] { 'f', 0x00 },
      range.getStopRow());
  }

  @Test
  public void testBuildKeySplitsRespectsKeysPerSplit() throws Exception {
    // No region info on the location, so every key is looked up on its own
    HRegionLocation location = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(location);

    List<InputSplit> splits = inputFormat.buildKeySplits(keySplitConf(2),
      points("a", "b", "c", "d", "e"), mockQueryServices, physicalTableName);

    assertEquals(3, splits.size());
    assertKeys(keysOf(splits.get(0)), "a", "b");
    assertKeys(keysOf(splits.get(1)), "c", "d");
    assertKeys(keysOf(splits.get(2)), "e");
    for (InputSplit split : splits) {
      for (Scan scan : ((PhoenixInputSplit) split).getScans()) {
        assertArrayEquals(Bytes.add(scan.getStartRow(), new byte[] { 0 }), scan.getStopRow());
      }
    }
  }

  @Test
  public void testBuildKeySplitsGroupsKeysByServerAcrossRegions() throws Exception {
    // server1 holds the first and last region, server2 the one in between
    mockRegions(new String[] { "server1:16020", "server2:16020", "server1:16020" },
      new byte[][] { Bytes.toBytes(""), Bytes.toBytes("c"), Bytes.toBytes("e") },
      new byte[][] { Bytes.toBytes("c"), Bytes.toBytes("e"), Bytes.toBytes("") });

    List<InputSplit> splits = inputFormat.buildKeySplits(keySplitConf(3),
      points("a", "b", "c", "d", "e", "f"), mockQueryServices, physicalTableName);

    assertEquals(3, splits.size());
    assertKeys(keysOf(splits.get(0)), "a", "b", "e");
    assertEquals("server1", splits.get(0).getLocations()[0]);
    assertKeys(keysOf(splits.get(1)), "f");
    assertEquals("server1", splits.get(1).getLocations()[0]);
    assertKeys(keysOf(splits.get(2)), "c", "d");
    assertEquals("server2", splits.get(2).getLocations()[0]);
  }

  @Test
  public void testBuildKeySplitsGivesEachRangeASplitOfItsOwn() throws Exception {
    HRegionLocation location = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(location);
    List<RowKeyRange> input = new ArrayList<>();
    input.add(RowKeyRange.point(Bytes.toBytes("a")));
    input.add(range("b", "d"));
    input.add(RowKeyRange.point(Bytes.toBytes("e")));
    input.add(RowKeyRange.point(Bytes.toBytes("f")));
    input.add(RowKeyRange.point(Bytes.toBytes("g")));

    List<InputSplit> splits =
      inputFormat.buildKeySplits(keySplitConf(2), input, mockQueryServices, physicalTableName);

    // The range is not packed with keys, and the keys either side of it are packed as before
    assertEquals(3, splits.size());
    assertEquals(
      new TreeSet<>(Arrays.asList("b..d\\x00", "a..a\\x00,e..e\\x00", "f..f\\x00,g..g\\x00")),
      scanBoundsOf(splits));
  }

  @Test
  public void testBuildKeySplitsPlacesARangeOnTheServerOfItsFirstRow() throws Exception {
    mockRegions(new String[] { "server1:16020", "server2:16020" },
      new byte[][] { Bytes.toBytes(""), Bytes.toBytes("m") },
      new byte[][] { Bytes.toBytes("m"), Bytes.toBytes("") });
    List<RowKeyRange> input = new ArrayList<>();
    input.add(range("k", "p"));
    input.add(RowKeyRange.point(Bytes.toBytes("q")));

    List<InputSplit> splits =
      inputFormat.buildKeySplits(keySplitConf(10), input, mockQueryServices, physicalTableName);

    assertEquals(2, splits.size());
    assertEquals("The range starts in the first region and runs into the second", "server1",
      splits.get(0).getLocations()[0]);
    assertEquals(new TreeSet<>(Arrays.asList("k..p\\x00")),
      scanBoundsOf(Arrays.asList(splits.get(0))));
    assertEquals("server2", splits.get(1).getLocations()[0]);
    verify(mockQueryServices, times(2)).getTableRegionLocation(any(byte[].class),
      any(byte[].class));
  }

  @Test
  public void testBuildKeySplitsLooksUpEachRegionOnce() throws Exception {
    mockRegions(new String[] { "server1:16020", "server2:16020" },
      new byte[][] { Bytes.toBytes(""), Bytes.toBytes("m") },
      new byte[][] { Bytes.toBytes("m"), Bytes.toBytes("") });

    List<InputSplit> splits = inputFormat.buildKeySplits(keySplitConf(100),
      points("a", "b", "c", "n", "o", "p"), mockQueryServices, physicalTableName);

    assertEquals(2, splits.size());
    verify(mockQueryServices, times(2)).getTableRegionLocation(any(byte[].class),
      any(byte[].class));
  }

  @Test
  public void testBuildKeySplitsFallsBackToUnknownServerWhenLocationMissing() throws Exception {
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(null);

    List<InputSplit> splits = inputFormat.buildKeySplits(keySplitConf(10), points("a", "b"),
      mockQueryServices, physicalTableName);

    assertEquals("Keys with no known server still get a split", 1, splits.size());
    assertKeys(keysOf(splits.get(0)), "a", "b");
    assertEquals("UNKNOWN_SERVER is not a host, so there is no locality hint", 0,
      splits.get(0).getLocations().length);
  }

  @Test
  public void testBuildKeySplitsPropagatesSqlException() throws Exception {
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenThrow(new SQLException("Simulated RegionServer communication failure"));

    try {
      inputFormat.buildKeySplits(keySplitConf(10), points("a"), mockQueryServices,
        physicalTableName);
      fail("Expected SQLException to be thrown for a genuine cluster error");
    } catch (SQLException e) {
      assertTrue(e.getMessage().contains("Simulated RegionServer communication failure"));
    }
  }

  @Test
  public void testBuildKeySplitsRejectsKeysPerSplitBelowOne() throws Exception {
    try {
      inputFormat.buildKeySplits(keySplitConf(0), points("a"), mockQueryServices,
        physicalTableName);
      fail("A cap of 0 can never make progress");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage(),
        e.getMessage().contains(PhoenixSyncTableTool.PHOENIX_SYNC_TABLE_ROW_KEYS_PER_SPLIT));
    }
  }

  @Test
  public void testBuildKeySplitsWithNoKeysReturnsNoSplits() throws Exception {
    assertTrue(inputFormat
      .buildKeySplits(keySplitConf(10), points(), mockQueryServices, physicalTableName).isEmpty());
  }

  @Test
  public void testBuildKeySplitsRandomizesSplitLengthOnlyWhenEnabled() throws Exception {
    HRegionLocation location = createMockRegionLocation("server1:16020", Bytes.toBytes("a"));
    when(mockQueryServices.getTableRegionLocation(any(byte[].class), any(byte[].class)))
      .thenReturn(location);
    List<RowKeyRange> manyKeys = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      manyKeys.add(RowKeyRange.point(new byte[] { (byte) i }));
    }

    // Off by default: the length is the number of keys, one per split here
    for (InputSplit split : inputFormat.buildKeySplits(keySplitConf(1), manyKeys, mockQueryServices,
      physicalTableName)) {
      assertEquals(1, split.getLength());
    }

    // On: the lengths are randomised so that YARN does not run the splits in a fixed order
    Configuration conf = keySplitConf(1);
    conf.setBoolean(PhoenixConfigurationUtil.MAPREDUCE_RANDOMIZE_MAPPER_EXECUTION_ORDER, true);
    boolean anyRandomised = false;
    for (InputSplit split : inputFormat.buildKeySplits(conf, manyKeys, mockQueryServices,
      physicalTableName)) {
      anyRandomised |= split.getLength() != 1;
    }
    assertTrue(anyRandomised);
  }
}
