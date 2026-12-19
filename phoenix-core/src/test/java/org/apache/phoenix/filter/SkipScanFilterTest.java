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
package org.apache.phoenix.filter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import junit.framework.TestCase;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.PDatum;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.RowKeySchema.RowKeySchemaBuilder;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PVarchar;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.ScanUtil;
import org.apache.phoenix.util.ScanUtil.BytesComparator;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import org.apache.phoenix.thirdparty.com.google.common.base.Function;
import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;

//reset()
//filterAllRemaining() -> true indicates scan is over, false, keep going on.
//filterRowKey(byte[],int,int) -> true to drop this row, if false, we will also call
//filterCell(KeyValue) -> true to drop this key/value
//filterRow(List) -> allows direct modification of the final list to be submitted
//filterRow() -> last chance to drop entire row based on the sequence of filterValue() calls. Eg: filter a row if it doesn't contain a specified column.
@RunWith(Parameterized.class)
public class SkipScanFilterTest extends TestCase {
  private final SkipScanFilter skipper;
  private final List<List<KeyRange>> cnf;
  private final RowKeySchema schema;
  private final int[] slotSpans;
  private final List<Expectation> expectations;

  public SkipScanFilterTest(List<List<KeyRange>> cnf, int[] widths, int[] slotSpans,
    List<Expectation> expectations) {
    this.expectations = expectations;
    this.cnf = cnf;
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(widths.length);
    for (final int width : widths) {
      builder.addField(new PDatum() {

        @Override
        public boolean isNullable() {
          return width <= 0;
        }

        @Override
        public PDataType getDataType() {
          return width <= 0 ? PVarchar.INSTANCE : PChar.INSTANCE;
        }

        @Override
        public Integer getMaxLength() {
          return width <= 0 ? null : width;
        }

        @Override
        public Integer getScale() {
          return null;
        }

        @Override
        public SortOrder getSortOrder() {
          return SortOrder.getDefault();
        }

      }, width <= 0, SortOrder.getDefault());
    }
    this.schema = builder.build();
    this.slotSpans = slotSpans;
    skipper = newSkipper(0);
  }

  private SkipScanFilter newSkipper(int offset) {
    SkipScanFilter filter = slotSpans == null
      ? new SkipScanFilter(cnf, schema, false)
      : new SkipScanFilter(cnf, slotSpans, schema, false);
    filter.setOffset(offset);
    filter.setUseRowHints(true);
    return filter;
  }

  private List<byte[]> rowKeys() {
    TreeSet<byte[]> rows = new TreeSet<>(Bytes.BYTES_COMPARATOR);
    for (Expectation expectation : expectations) {
      rows.add(expectation.rowKey());
    }
    return new ArrayList<>(rows);
  }

  @Test
  public void test() throws IOException {
    for (Expectation expectation : expectations) {
      expectation.examine(skipper);
    }
  }

  @Test
  public void testRowKeyPathMatches() throws IOException {
    assertSameTrace(0, true);
  }

  // Rows below the hint are still skipped: nextRow reads through the StoreScanner, which seeks on
  // filterCell's hint. Only the extra filterCell call on the rejected row differs.
  @Test
  public void testRowKeyPathMatchesIfHintIgnored() throws IOException {
    assertSameTrace(0, false);
  }

  @Test
  public void testRowKeyPathMatchesWithOffset() throws IOException {
    assertSameTrace(3, true);
  }

  @Test
  public void testRowKeyPathMatchesRandomRows() throws IOException {
    List<byte[]> all = rowKeys();
    Random random = new Random(7873L);
    for (int i = 0; i < 50; i++) {
      List<byte[]> rows = subset(all, random);
      assertEquals(replay(newSkipper(0), rows, false, true, null),
        replay(newSkipper(0), rows, true, true, null));
    }
  }

  @Test
  public void testRowKeyPathMatchesMultipleVersions() throws IOException {
    List<byte[]> rows = rowKeys();
    int kept =
      assertKept(replay(newSkipper(0), rows, false, true, null), ReturnCode.INCLUDE_AND_NEXT_COL);
    List<String> trace = replay(multiVersion(), rows, false, true, null);
    assertEquals(trace, replay(multiVersion(), rows, true, true, null));
    assertEquals(kept, assertKept(trace, ReturnCode.INCLUDE));
  }

  @Test
  public void testSkipHintMatchesNavigate() throws IOException {
    assertSkipHintMatches(newSkipper(0), schema, slotSpans, rowKeys());
  }

  @Test
  public void testSkipHintWithOffset() throws IOException {
    assertSkipHintMatches(newSkipper(3), schema, slotSpans, rowKeys());
  }

  @Test
  public void testSkipHintReadOnly() throws IOException {
    assertGateRejects();
    List<byte[]> all = rowKeys();
    Random random = new Random(7873L);
    for (int i = 0; i < 20; i++) {
      List<byte[]> rows = subset(all, random);
      long seed = random.nextLong();
      for (boolean rowKeyFirst : new boolean[] { false, true }) {
        assertEquals(replay(newSkipper(0), rows, rowKeyFirst, true, null),
          replay(newSkipper(0), rows, rowKeyFirst, true, new Random(seed)));
      }
    }
  }

  @Test
  public void testFilterRowKeyIdempotent() throws IOException {
    assertGateRejects();
    SkipScanFilter filter = newSkipper(0);
    for (byte[] row : rowKeys()) {
      Cell cell = KeyValueUtil.createFirstOnRow(row);
      filter.reset();
      boolean rejected = filter.filterRowKey(cell);
      Cell hint = filter.getHintForRejectedRow(cell);
      assertEquals(Bytes.toStringBinary(row), rejected, filter.filterRowKey(cell));
      assertEquals(Bytes.toStringBinary(row), hint, filter.getHintForRejectedRow(cell));
    }
  }

  @Test
  public void testNoHintWithoutSeek() throws IOException {
    assertGateRejects();
    SkipScanFilter filter = newSkipper(0);
    List<byte[]> rows = rowKeys();
    assertNull(filter.getHintForRejectedRow(KeyValueUtil.createFirstOnRow(rows.get(0))));
    for (int i = 0; i < rows.size(); i++) {
      Cell cell = KeyValueUtil.createFirstOnRow(rows.get(i));
      filter.reset();
      boolean rejected = filter.filterRowKey(cell);
      if (i % 2 == 1) {
        continue; // leave this hint unread, it must not leak into the next row
      }
      Cell hint = filter.getHintForRejectedRow(cell);
      assertEquals(Bytes.toStringBinary(rows.get(i)), rejected && !filter.filterAllRemaining(),
        hint != null);
      assertNull("a hint is handed out once", filter.getHintForRejectedRow(cell));
    }
  }

  @Test
  public void testGateOff() throws IOException {
    assertGateRejects();
    SkipScanFilter filter = newSkipper(0);
    filter.setUseRowHints(false);
    for (byte[] row : rowKeys()) {
      Cell cell = KeyValueUtil.createFirstOnRow(row);
      filter.reset();
      assertEquals(filter.filterAllRemaining(), filter.filterRowKey(cell));
      assertNull(filter.getHintForRejectedRow(cell));
      filter.filterCell(cell);
      assertEquals(filter.filterAllRemaining(), filter.filterRowKey(cell));
    }
  }

  @Test
  public void testReversedUntouched() throws IOException {
    assertGateRejects();
    SkipScanFilter filter = newSkipper(0);
    filter.setReversed(true);
    SkipScanFilter reference = newSkipper(0);
    reference.setUseRowHints(false);
    for (byte[] row : rowKeys()) {
      Cell cell = KeyValueUtil.createFirstOnRow(row);
      filter.reset();
      assertFalse(filter.filterRowKey(cell));
      assertNull(filter.getHintForRejectedRow(cell));
      assertEquals(reference.filterCell(cell), filter.filterCell(cell));
      assertEquals(filter.filterAllRemaining(), filter.filterRowKey(cell));
    }
  }

  private static List<byte[]> subset(List<byte[]> all, Random random) {
    List<byte[]> rows = new ArrayList<>();
    for (byte[] row : all) {
      if (random.nextBoolean()) {
        rows.add(row);
      }
    }
    return rows;
  }

  private SkipScanFilter multiVersion() {
    SkipScanFilter filter = new SkipScanFilter(newSkipper(0), true);
    filter.setUseRowHints(true);
    return filter;
  }

  // Counts the kept rows, each of which must carry the given include code.
  private static int assertKept(List<String> trace, ReturnCode code) {
    int kept = 0;
    for (String step : trace) {
      if (step.startsWith("KEEP ")) {
        assertTrue(step, step.endsWith(" " + code));
        kept++;
      }
    }
    return kept;
  }

  private void assertSameTrace(int offset, boolean honourHints) throws IOException {
    List<byte[]> rows = rowKeys();
    assertEquals(replay(newSkipper(offset), rows, false, honourHints, null),
      replay(newSkipper(offset), rows, true, honourHints, null));
  }

  // Control: with the gate on, rows are rejected exactly when the set expects a seek or the end,
  // so the tests that call this cannot pass on the FilterBase default.
  private void assertGateRejects() throws IOException {
    boolean expected = false;
    for (Expectation expectation : expectations) {
      expected |= !(expectation instanceof Include);
    }
    SkipScanFilter filter = newSkipper(0);
    boolean rejected = false;
    for (byte[] row : rowKeys()) {
      rejected |= filter.filterRowKey(KeyValueUtil.createFirstOnRow(row));
    }
    assertEquals("the gate is on, so rows are rejected by key", expected, rejected);
  }

  /** Feeds rows the way RegionScannerImpl does; a seek hint skips the rows below it. */
  static List<String> replay(SkipScanFilter filter, List<byte[]> rows, boolean rowKeyFirst,
    boolean honourHints, Random probe) throws IOException {
    byte[] prefix = new byte[filter.getOffset()];
    Arrays.fill(prefix, (byte) 'P');
    List<String> trace = new ArrayList<>();
    byte[] seekTo = null;
    for (byte[] row : rows) {
      byte[] fullRow = Bytes.add(prefix, row);
      if (seekTo != null && Bytes.compareTo(fullRow, seekTo) < 0) {
        continue;
      }
      seekTo = null;
      String name = Bytes.toStringBinary(fullRow);
      Cell cell = KeyValueUtil.createFirstOnRow(fullRow);
      filter.reset();
      probeSkipHint(filter, rows, prefix, probe);
      Cell hint = null;
      if (rowKeyFirst && filter.filterRowKey(cell)) {
        if (filter.filterAllRemaining()) {
          trace.add("DONE");
          break;
        }
        hint = filter.getHintForRejectedRow(cell);
        assertNotNull("row " + name + " is rejected, so it needs a hint", hint);
        if (!honourHints) {
          assertEquals(name, ReturnCode.SEEK_NEXT_USING_HINT, filter.filterCell(cell));
          assertEquals(name, hint, filter.getNextCellHint(cell));
        }
      } else {
        ReturnCode code = filter.filterCell(cell);
        if (rowKeyFirst) {
          assertTrue("filterRowKey=false, so filterCell must include " + name,
            code == ReturnCode.INCLUDE || code == ReturnCode.INCLUDE_AND_NEXT_COL);
        }
        if (code == ReturnCode.SEEK_NEXT_USING_HINT) {
          hint = filter.getNextCellHint(cell);
        } else if (code == ReturnCode.NEXT_ROW) {
          trace.add("DONE");
          break;
        } else {
          // The next cell of the same row must not advance the filter again.
          probeSkipHint(filter, rows, prefix, probe);
          assertEquals("second cell of " + name, code, filter.filterCell(cell));
          trace.add("KEEP " + name + " " + code);
        }
      }
      if (hint != null) {
        seekTo = CellUtil.cloneRow(hint);
        assertTrue("hint must keep the prefix: " + Bytes.toStringBinary(seekTo),
          Bytes.startsWith(seekTo, prefix));
        trace.add("HINT " + Bytes.toStringBinary(seekTo));
      }
    }
    return trace;
  }

  // Skip-hint calls on any row, even one behind or ahead, must not change the replay.
  private static void probeSkipHint(SkipScanFilter filter, List<byte[]> rows, byte[] prefix,
    Random probe) {
    for (int n = probe == null ? 0 : probe.nextInt(3); n > 0; n--) {
      byte[] row = Bytes.add(prefix, rows.get(probe.nextInt(rows.size())));
      filter.getSkipHint(KeyValueUtil.createFirstOnRow(row));
    }
  }

  /**
   * Checks getSkipHint, called before filterCell, against a linear scan of slot 0; returns how many
   * rows got a hint. Rows below a seek are not fed to filterCell, as in a scan.
   */
  static int assertSkipHintMatches(SkipScanFilter filter, RowKeySchema schema, int[] slotSpan,
    List<byte[]> rows) throws IOException {
    byte[] prefix = new byte[filter.getOffset()];
    Arrays.fill(prefix, (byte) 'P');
    int span = slotSpan == null ? 0 : slotSpan[0];
    int hints = 0;
    byte[] seekTo = null;
    for (byte[] row : rows) {
      byte[] fullRow = Bytes.add(prefix, row);
      String name = Bytes.toStringBinary(fullRow);
      Cell cell = KeyValueUtil.createFirstOnRow(fullRow);
      filter.reset();
      Cell hint = filter.getSkipHint(cell);
      boolean gap = hasSlotGap(filter.getSlots().get(0), schema, span, fullRow, prefix.length);
      assertEquals(name, gap, hint != null);
      hints += hint == null ? 0 : 1;
      if (filter.filterAllRemaining() || seekTo != null && Bytes.compareTo(fullRow, seekTo) < 0) {
        continue;
      }
      seekTo = null;
      ReturnCode code = filter.filterCell(cell);
      if (hint != null) {
        assertEquals(name, ReturnCode.SEEK_NEXT_USING_HINT, code);
        assertEquals(name, hint, filter.getNextCellHint(cell));
      }
      if (code == ReturnCode.SEEK_NEXT_USING_HINT) {
        seekTo = CellUtil.cloneRow(filter.getNextCellHint(cell));
      }
    }
    return hints;
  }

  // Gap: the first range whose upper bound reaches the value starts above it.
  private static boolean hasSlotGap(List<KeyRange> first, RowKeySchema schema, int span, byte[] row,
    int offset) {
    ImmutableBytesWritable ptr = new ImmutableBytesWritable();
    schema.next(ptr, 0, schema.iterator(row, offset, row.length - offset, ptr), span);
    BytesComparator comparator = ScanUtil.getComparator(schema.getField(0));
    for (KeyRange range : first) {
      if (range.compareUpperToLowerBound(ptr, comparator) >= 0) {
        return range.compareLowerToUpperBound(ptr, comparator) > 0;
      }
    }
    return false;
  }

  @Parameters(name = "{0} {1} {3}")
  public static synchronized Collection<Object> data() {
    List<Object> testCases = Lists.newArrayList();
    // Variable length tests
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("a"), true, Bytes.toBytes("a"), true,
          SortOrder.ASC),
          PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("e"), true, Bytes.toBytes("e"), true,
            SortOrder.ASC),
          PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("f"), true, Bytes.toBytes("f"), true,
            SortOrder.ASC) },
        { PVarchar.INSTANCE
          .getKeyRange(Bytes.toBytes("b"), true, Bytes.toBytes("b"), true, SortOrder.ASC), },
        { KeyRange.EVERYTHING_RANGE, },
        { PVarchar.INSTANCE
          .getKeyRange(Bytes.toBytes("1"), true, Bytes.toBytes("1"), true, SortOrder.ASC), } },
      new int[4], null,
      new Include(ByteUtil.concat(Bytes.toBytes("a"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        Bytes.toBytes("b"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("1"))),
      new SeekNext(
        ByteUtil.concat(Bytes.toBytes("e.f"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("b"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("1")),
        ByteUtil.concat(Bytes.toBytes("f"), QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("b"),
          QueryConstants.SEPARATOR_BYTE_ARRAY, QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("1"))),
      new Include(ByteUtil.concat(Bytes.toBytes("f"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        Bytes.toBytes("b"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("1")))));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("2018-02-10"), true,
          Bytes.toBytes("2019-02-19"), true, SortOrder.ASC), },
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("channel"), true, Bytes.toBytes("channel"),
          true, SortOrder.ASC), },
        { PChar.INSTANCE
          .getKeyRange(Bytes.toBytes("2"), true, Bytes.toBytes("2"), true, SortOrder.ASC), },
        { KeyRange.EVERYTHING_RANGE, }, { KeyRange.EVERYTHING_RANGE, },
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("A004"), true, Bytes.toBytes("A004"), true,
          SortOrder.ASC), }, },
      new int[] { 0, 0, 1, 0, 0, 0, 0, 0 }, null,
      new SeekNext(
        ByteUtil.concat(Bytes.toBytes("2018-02-14"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("channel"), QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("2")),
        ByteUtil.concat(Bytes.toBytes("2018-02-14"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("channel"), QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("2"),
          QueryConstants.SEPARATOR_BYTE_ARRAY, QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("A004"))),
      new Include(ByteUtil.concat(Bytes.toBytes("2018-02-15"), QueryConstants.SEPARATOR_BYTE_ARRAY,
        Bytes.toBytes("channel"), QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("2"),
        QueryConstants.SEPARATOR_BYTE_ARRAY, QueryConstants.SEPARATOR_BYTE_ARRAY,
        Bytes.toBytes("A004")))));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("20160116121006"), true,
          Bytes.toBytes("20160116181006"), true, SortOrder.ASC), },
        { PVarchar.INSTANCE.getKeyRange(Bytes.toBytes("2404787"), true, Bytes.toBytes("2404787"),
          true, SortOrder.ASC), }/*
                                  * , { KeyRange.EVERYTHING_RANGE, }, { KeyRange.EVERYTHING_RANGE, }
                                  */ },
      new int[4], null,
      new SeekNext(
        ByteUtil.concat(Bytes.toBytes("20160116141006"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("servlet")),
        ByteUtil.concat(Bytes.toBytes("20160116141006"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("2404787"))),
      new Include(
        ByteUtil.concat(Bytes.toBytes("20160116151006"), QueryConstants.SEPARATOR_BYTE_ARRAY,
          Bytes.toBytes("2404787"), QueryConstants.SEPARATOR_BYTE_ARRAY, Bytes.toBytes("jdbc"),
          QueryConstants.SEPARATOR_BYTE_ARRAY))));
    // Fixed length tests
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("dzy"), false, Bytes.toBytes("xyz"), false,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AA"), true, Bytes.toBytes("AB"), false,
          SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AA"), true, Bytes.toBytes("AB"), false,
          SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AA"), true, Bytes.toBytes("AB"), false,
          SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AA"), true, Bytes.toBytes("AB"), false,
          SortOrder.ASC), } },
      new int[] { 3, 2, 2, 2, 2 }, null, new SeekNext("defAAABABAB", "dzzAAAAAAAA"),
      new Finished("xyyABABABAB")));
    testCases.addAll(foreach(
      new KeyRange[][] { { PVarchar.INSTANCE
        .getKeyRange(Bytes.toBytes("j"), false, Bytes.toBytes("k"), true, SortOrder.ASC), } },
      new int[] { 0 }, null,
      new SeekNext(Bytes.toBytes("a"),
        ByteUtil.nextKey(new byte[] { 'j', QueryConstants.SEPARATOR_BYTE })),
      new Include("ja"), new Include("jz"), new Include("k"), new Finished("ka")));
    testCases.addAll(foreach(
      new KeyRange[][] { {
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("aaa"), true, Bytes.toBytes("aaa"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("aac"), true, Bytes.toBytes("aad"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC), } },
      new int[] { 3 }, null, new SeekNext("aab", "aac"), new SeekNext("abb", "abc"),
      new Include("abc"), new Include("abe"), new Include("def"), new Finished("deg")));
    testCases.addAll(foreach(
      new KeyRange[][] { {
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("aaa"), true, Bytes.toBytes("aaa"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), false, Bytes.toBytes("def"), true,
          SortOrder.ASC) } },
      new int[] { 3 }, null, new SeekNext("aba", "abd"), new Include("abe"), new Include("def"),
      new Finished("deg")));
    testCases.addAll(foreach(
      new KeyRange[][] { {
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("aaa"), true, Bytes.toBytes("aaa"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), false, Bytes.toBytes("def"), false,
          SortOrder.ASC) } },
      new int[] { 3 }, null, new SeekNext("aba", "abd"), new Finished("def")));
    testCases.addAll(foreach(
      new KeyRange[][] { {
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("dzy"), false, Bytes.toBytes("xyz"), false,
          SortOrder.ASC), } },
      new int[] { 3 }, null, new Include("def"), new SeekNext("deg", "dzz"), new Include("eee"),
      new Finished("xyz")));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("aaa"), true, Bytes.toBytes("aaa"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("abc"), true,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("def"), true, Bytes.toBytes("def"), true,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AB"), true, Bytes.toBytes("AX"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("EA"), false, Bytes.toBytes("EZ"), false,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PP"), false,
            SortOrder.ASC), } },
      new int[] { 3, 2 }, null, new Include("abcAB"), new SeekNext("abcAY", "abcEB"),
      new Include("abcEF"), new SeekNext("abcPP", "defAB"), new SeekNext("defEZ", "defPO"),
      new Include("defPO"), new Finished("defPP")));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AB"), true, Bytes.toBytes("AX"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("EA"), false, Bytes.toBytes("EZ"), false,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PP"), false,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("abc"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("def"), true, Bytes.toBytes("def"), true,
            SortOrder.ASC), } },
      new int[] { 2, 3 }, null, new Include("ABabc"), new SeekNext("ABdeg", "ACabc"),
      new Include("AMabc"), new SeekNext("AYabc", "EBabc"), new Include("EFabc"),
      new SeekNext("EZdef", "POabc"), new SeekNext("POabd", "POdef"), new Include("POdef"),
      new Finished("PPabc")));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PP"), false,
          SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("def"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC), } },
      new int[] { 2, 3 }, null, new Include("POdef"), new Finished("POdeg")));
    testCases.addAll(foreach(new KeyRange[][] {
      { PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PO"), true,
        SortOrder.ASC), },
      { PChar.INSTANCE.getKeyRange(Bytes.toBytes("def"), true, Bytes.toBytes("def"), true,
        SortOrder.ASC), } },
      new int[] { 2, 3 }, null, new Include("POdef")));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AAA"), true, Bytes.toBytes("AAA"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("dzy"), false, Bytes.toBytes("xyz"), false,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AB"), true, Bytes.toBytes("AX"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("EA"), false, Bytes.toBytes("EZ"), false,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PP"), false,
            SortOrder.ASC), } },
      new int[] { 3, 2 }, null, new SeekNext("aaaAA", "abcAB"), new SeekNext("abcZZ", "abdAB"),
      new SeekNext("abdZZ", "abeAB"),
      new SeekNext(new byte[] { 'd', 'e', 'a', (byte) 0xFF, (byte) 0xFF },
        new byte[] { 'd', 'e', 'b', 'A', 'B' }),
      new Include("defAB"), new Include("defAC"), new Include("defAW"), new Include("defAX"),
      new Include("defEB"), new Include("defPO"), new SeekNext("degAB", "dzzAB"),
      new Include("dzzAX"), new Include("dzzEY"), new SeekNext("dzzEZ", "dzzPO"),
      new Include("eeeAB"), new Include("eeeAC"), new SeekNext("eeeEA", "eeeEB"),
      new Include("eeeEF"), new SeekNext("eeeEZ", "eeePO"), new Finished("xyzAA")));
    testCases.addAll(foreach(
      new KeyRange[][] { {
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("aaa"), true, Bytes.toBytes("aaa"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC),
        PChar.INSTANCE.getKeyRange(Bytes.toBytes("dzz"), true, Bytes.toBytes("xyz"), false,
          SortOrder.ASC), } },
      new int[] { 3 }, null, new SeekNext("abb", "abc"), new Include("abc"), new Include("abe"),
      new Finished("xyz")));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("abc"), true, Bytes.toBytes("def"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("dzy"), false, Bytes.toBytes("xyz"), false,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("AB"), true, Bytes.toBytes("AX"), true,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("EA"), false, Bytes.toBytes("EZ"), false,
            SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("PO"), true, Bytes.toBytes("PP"), false,
            SortOrder.ASC), },
        { PChar.INSTANCE.getKeyRange(Bytes.toBytes("100"), true, Bytes.toBytes("250"), false,
          SortOrder.ASC),
          PChar.INSTANCE.getKeyRange(Bytes.toBytes("700"), false, Bytes.toBytes("901"), false,
            SortOrder.ASC), } },
      new int[] { 3, 2, 3 }, null, new SeekNext("abcEB700", "abcEB701"), new Include("abcEB701"),
      new SeekNext("dzzAB250", "dzzAB701"), new Finished("zzzAA000")));
    // for PHOENIX-3705
    testCases.addAll(foreach(
      new KeyRange[][] {
        { PInteger.INSTANCE.getKeyRange(PInteger.INSTANCE.toBytes(1), true,
          PInteger.INSTANCE.toBytes(4), true, SortOrder.ASC) },
        { KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(5)),
          KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(7)) },
        { PInteger.INSTANCE.getKeyRange(PInteger.INSTANCE.toBytes(9), true,
          PInteger.INSTANCE.toBytes(10), true, SortOrder.ASC), } },
      new int[] { 4, 4, 4 }, null,
      new SeekNext(
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(7),
          PInteger.INSTANCE.toBytes(11)),
        ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(5),
          PInteger.INSTANCE.toBytes(9))),
      new Finished(ByteUtil.concat(PInteger.INSTANCE.toBytes(4), PInteger.INSTANCE.toBytes(7),
        PInteger.INSTANCE.toBytes(11)))));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(1)),
          KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(3)),
          KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(4)) },
        { KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(5)),
          KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(7)) },
        { PInteger.INSTANCE.getKeyRange(PInteger.INSTANCE.toBytes(9), true,
          PInteger.INSTANCE.toBytes(10), true, SortOrder.ASC), } },
      new int[] { 4, 4, 4 }, null,
      new SeekNext(
        ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(7),
          PInteger.INSTANCE.toBytes(11)),
        ByteUtil.concat(PInteger.INSTANCE.toBytes(4), PInteger.INSTANCE.toBytes(5),
          PInteger.INSTANCE.toBytes(9))),
      new Finished(ByteUtil.concat(PInteger.INSTANCE.toBytes(4), PInteger.INSTANCE.toBytes(7),
        PInteger.INSTANCE.toBytes(11)))));
    // for RVC
    testCases.addAll(foreach(
      new KeyRange[][] {
        { KeyRange.getKeyRange(
          ByteUtil.concat(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(2)), true,
          ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4)), true) },
        { KeyRange.getKeyRange(
          ByteUtil.concat(PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(6)), true,
          ByteUtil.concat(PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(8)), true) } },
      new int[] { 4, 4, 4, 4 }, new int[] { 1, 1 },
      new Include(ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(3),
        PInteger.INSTANCE.toBytes(6), PInteger.INSTANCE.toBytes(7))),
      new SeekNext(
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(3),
          PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(9)),
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(4),
          PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(6))),
      new Finished(ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4),
        PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(9)))));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { KeyRange.getKeyRange(
          ByteUtil.concat(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(2)), true,
          ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4)), true) },
        { KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(5)),
          KeyRange.getKeyRange(PInteger.INSTANCE.toBytes(7)) },
        { PInteger.INSTANCE.getKeyRange(PInteger.INSTANCE.toBytes(9), true,
          PInteger.INSTANCE.toBytes(10), true, SortOrder.ASC), } },
      new int[] { 4, 4, 4, 4 }, new int[] { 1, 0, 0 },
      new Include(ByteUtil.concat(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(3),
        PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(9))),
      new SeekNext(
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(3),
          PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(11)),
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(4),
          PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(9))),
      new Finished(ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4),
        PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(11)))));
    testCases.addAll(foreach(
      new KeyRange[][] {
        { KeyRange.getKeyRange(
          ByteUtil.concat(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(2)), true,
          ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4)), true) },
        { KeyRange
          .getKeyRange(ByteUtil.concat(PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(6))),
          KeyRange.getKeyRange(
            ByteUtil.concat(PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(8))) },
        { PInteger.INSTANCE.getKeyRange(PInteger.INSTANCE.toBytes(9), true,
          PInteger.INSTANCE.toBytes(10), true, SortOrder.ASC), } },
      new int[] { 4, 4, 4, 4, 4 }, new int[] { 1, 1, 0 },
      new Include(ByteUtil.concat(PInteger.INSTANCE.toBytes(1), PInteger.INSTANCE.toBytes(3),
        PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(6), PInteger.INSTANCE.toBytes(9))),
      new SeekNext(ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(3),
        PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(8), PInteger.INSTANCE.toBytes(11)),
        ByteUtil.concat(PInteger.INSTANCE.toBytes(2), PInteger.INSTANCE.toBytes(4),
          PInteger.INSTANCE.toBytes(5), PInteger.INSTANCE.toBytes(6),
          PInteger.INSTANCE.toBytes(9))),
      new Finished(ByteUtil.concat(PInteger.INSTANCE.toBytes(3), PInteger.INSTANCE.toBytes(4),
        PInteger.INSTANCE.toBytes(7), PInteger.INSTANCE.toBytes(8),
        PInteger.INSTANCE.toBytes(11)))));
    return testCases;
  }

  private static Collection<?> foreach(KeyRange[][] ranges, int[] widths, int[] slotSpans,
    Expectation... expectations) {
    List<List<KeyRange>> cnf = Lists.transform(Lists.newArrayList(ranges), ARRAY_TO_LIST);
    List<Object> ret = Lists.newArrayList();
    ret.add(new Object[] { cnf, widths, slotSpans, Arrays.asList(expectations) });
    return ret;
  }

  private static final Function<KeyRange[], List<KeyRange>> ARRAY_TO_LIST =
    new Function<KeyRange[], List<KeyRange>>() {
      @Override
      public List<KeyRange> apply(KeyRange[] input) {
        return Lists.newArrayList(input);
      }
    };

  static interface Expectation {
    void examine(SkipScanFilter skipper) throws IOException;

    byte[] rowKey();
  }

  private static final class SeekNext implements Expectation {
    private final byte[] rowkey, hint;

    public SeekNext(String rowkey, String hint) {
      this.rowkey = Bytes.toBytes(rowkey);
      this.hint = Bytes.toBytes(hint);
    }

    public SeekNext(byte[] rowkey, byte[] hint) {
      this.rowkey = rowkey;
      this.hint = hint;
    }

    @SuppressWarnings("deprecation")
    @Override
    public void examine(SkipScanFilter skipper) throws IOException {
      KeyValue kv = KeyValueUtil.createFirstOnRow(rowkey);
      skipper.reset();
      assertFalse(skipper.filterAllRemaining());
      assertTrue(skipper.filterRowKey(kv));
      assertEquals(KeyValueUtil.createFirstOnRow(hint), skipper.getHintForRejectedRow(kv));

      // HBase ignored the hint: filterCell gives the same hint, with no "after previous" throw
      assertEquals(ReturnCode.SEEK_NEXT_USING_HINT, skipper.filterCell(kv));
      assertEquals(KeyValueUtil.createFirstOnRow(hint), skipper.getNextCellHint(kv));
    }

    @Override
    public byte[] rowKey() {
      return rowkey;
    }

    @Override
    public String toString() {
      return "rowkey=" + Bytes.toStringBinary(rowkey) + ", expected seek next using hint: "
        + Bytes.toStringBinary(hint);
    }
  }

  private static final class Include implements Expectation {
    private final byte[] rowkey;

    public Include(String rowkey) {
      this.rowkey = Bytes.toBytes(rowkey);
    }

    public Include(byte[] rowkey) {
      this.rowkey = rowkey;
    }

    @SuppressWarnings("deprecation")
    @Override
    public void examine(SkipScanFilter skipper) throws IOException {
      KeyValue kv = KeyValueUtil.createFirstOnRow(rowkey);
      skipper.reset();
      assertFalse(skipper.filterAllRemaining());
      assertFalse(skipper.filterRowKey(kv));
      assertEquals(kv.toString(), ReturnCode.INCLUDE_AND_NEXT_COL, skipper.filterCell(kv));
    }

    @Override
    public byte[] rowKey() {
      return rowkey;
    }

    @Override
    public String toString() {
      return "rowkey=" + Bytes.toStringBinary(rowkey) + ", expected include";
    }
  }

  private static final class Finished implements Expectation {
    private final byte[] rowkey;

    public Finished(String rowkey) {
      this.rowkey = Bytes.toBytes(rowkey);
    }

    public Finished(byte[] rowkey) {
      this.rowkey = rowkey;
    }

    @Override
    public void examine(SkipScanFilter skipper) throws IOException {
      KeyValue kv = KeyValueUtil.createFirstOnRow(rowkey);
      skipper.reset();
      assertTrue(skipper.filterRowKey(kv));
      assertTrue(skipper.filterAllRemaining());
      assertEquals(ReturnCode.NEXT_ROW, skipper.filterCell(kv));
    }

    @Override
    public byte[] rowKey() {
      return rowkey;
    }

    @Override
    public String toString() {
      return "rowkey=" + Bytes.toStringBinary(rowkey) + ", expected finished";
    }
  }
}
