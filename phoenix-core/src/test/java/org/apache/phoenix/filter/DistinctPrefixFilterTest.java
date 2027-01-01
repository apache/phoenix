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
import java.util.Arrays;
import junit.framework.TestCase;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.schema.PDatum;
import org.apache.phoenix.schema.RowKeySchema.RowKeySchemaBuilder;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PVarchar;
import org.apache.phoenix.util.ByteUtil;

public class DistinctPrefixFilterTest extends TestCase {
  private DistinctPrefixFilter createFilter(int[] widths, int prefixLength) {
    SortOrder[] orders = new SortOrder[widths.length];
    Arrays.fill(orders, SortOrder.getDefault());
    return createFilter(widths, orders, prefixLength);
  }

  private DistinctPrefixFilter createFilter(int[] widths, SortOrder[] orders, int prefixLength) {
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(widths.length);
    boolean anyDesc = false;
    for (int i = 0; i < widths.length; i++) {
      final int width = widths[i];
      final SortOrder order = orders[i];
      anyDesc |= order == SortOrder.DESC;
      builder.addField(new PDatum() {

        @Override
        public boolean isNullable() {
          return width <= 0;
        }

        @Override
        public PDataType<?> getDataType() {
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
          return order;
        }

      }, width <= 0, order);
    }
    builder.rowKeyOrderOptimizable(anyDesc);
    return new DistinctPrefixFilter(builder.build(), prefixLength);
  }

  private Cell rowCell(byte[] row) {
    return new KeyValue(row, ByteUtil.EMPTY_BYTE_ARRAY, ByteUtil.EMPTY_BYTE_ARRAY, 0,
      ByteUtil.EMPTY_BYTE_ARRAY);
  }

  private Cell rowCell(String row) {
    return rowCell(Bytes.toBytes(row));
  }

  private void assertHintRow(String expected, Cell hint) {
    assertHintRow(Bytes.toBytes(expected), hint);
  }

  private void assertHintRow(byte[] expected, Cell hint) {
    assertNotNull(hint);
    assertEquals(Bytes.toStringBinary(expected),
      Bytes.toStringBinary(hint.getRowArray(), hint.getRowOffset(), hint.getRowLength()));
  }

  // A DESC varchar key part is byte-inverted and ends with 0xFF.
  private byte[] descRow(String desc, String rest) {
    byte[] d = Bytes.toBytes(desc);
    for (int i = 0; i < d.length; i++) {
      d[i] = (byte) ~d[i];
    }
    return Bytes.add(d, new byte[] { (byte) 0xFF }, Bytes.toBytes(rest));
  }

  // The filterCell + getNextCellHint path is the oracle for the filterRowKey path.
  private void assertSameAsCellPath(DistinctPrefixFilter viaRow, DistinctPrefixFilter viaCell,
    byte[]... rows) throws IOException {
    viaRow.setUseRowHints(true);
    for (byte[] row : rows) {
      String msg = Bytes.toStringBinary(row);
      Cell c = rowCell(row);
      ReturnCode code = viaCell.filterCell(c);
      boolean seeks = code == ReturnCode.SEEK_NEXT_USING_HINT;
      Cell cellHint = seeks ? viaCell.getNextCellHint(c) : null;
      boolean rejected = viaRow.filterRowKey(c);
      assertEquals(msg, seeks, rejected);
      if (rejected) {
        assertHintRow(CellUtil.cloneRow(cellHint), viaRow.getHintForRejectedRow(c));
      } else {
        assertEquals(msg, code, viaRow.filterCell(c));
      }
      assertEquals(msg, viaCell.filterAllRemaining(), viaRow.filterAllRemaining());
      viaRow.reset();
    }
  }

  private void assertInclude(String next, Filter f) throws IOException {
    assertInclude(Bytes.toBytes(next), f);
  }

  private void assertInclude(byte[] next, Filter f) throws IOException {
    Cell c = new KeyValue(next, ByteUtil.EMPTY_BYTE_ARRAY, ByteUtil.EMPTY_BYTE_ARRAY, 0,
      ByteUtil.EMPTY_BYTE_ARRAY);
    assertTrue(f.filterCell(c) == ReturnCode.INCLUDE);
    assertFalse(f.filterAllRemaining());
  }

  private void assertSeekAndHint(String next, Filter f, String rowHint) throws IOException {
    assertSeekAndHint(next, f, rowHint, false);
  }

  private void assertSeekAndHint(String next, Filter f, String rowHint, boolean filterAll)
    throws IOException {
    assertSeekAndHint(Bytes.toBytes(next), f, Bytes.toBytes(rowHint), filterAll);
  }

  private void assertSeekAndHint(byte[] next, Filter f, byte[] rowHint, boolean filterAll)
    throws IOException {
    Cell c = new KeyValue(next, ByteUtil.EMPTY_BYTE_ARRAY, ByteUtil.EMPTY_BYTE_ARRAY, 0,
      ByteUtil.EMPTY_BYTE_ARRAY);
    assertTrue(f.filterCell(c) == ReturnCode.SEEK_NEXT_USING_HINT);
    Cell h = f.getNextCellHint(c);
    byte[] hintBytes = rowHint;
    assertTrue(Bytes.equals(hintBytes, 0, hintBytes.length, h.getRowArray(), h.getRowOffset(),
      h.getRowLength()));
    assertEquals(filterAll, f.filterAllRemaining());
  }

  public void testSingleFixedWidth() throws Exception {
    Filter f = createFilter(new int[] { 3 }, 1);
    assertInclude("000", f);
    assertInclude("001", f);
    assertSeekAndHint("001", f, "002");
    assertInclude("003", f);
    assertInclude("004", f);
    assertInclude("005", f);
    assertSeekAndHint("005", f, "006");

    f = createFilter(new int[] { 3 }, 1);
    f.setReversed(true);
    assertInclude("005", f);
    assertInclude("004", f);
    assertSeekAndHint(new byte[] { '0', '0', '4' }, f, new byte[] { '0', '0', '4' }, false);
    assertInclude("003", f);
    assertInclude("002", f);
    assertInclude("001", f);
    assertSeekAndHint(new byte[] { '0', '0', '1' }, f, new byte[] { '0', '0', '1' }, false);
  }

  public void testMultiFixedWidth() throws Exception {
    Filter f = createFilter(new int[] { 5, 4 }, 1);
    assertInclude("00000aaaa", f);
    assertInclude("00001aaaa", f);
    assertSeekAndHint("00001aaaa", f, "00002");
    assertInclude("00003aaaa", f);
    assertInclude("00004aaaa", f);
    assertInclude("00005aaaa", f);
    assertSeekAndHint("00005aaaa", f, "00006");

    f = createFilter(new int[] { 5, 4 }, 2);
    assertInclude("00000aaaa", f);
    assertInclude("00001aaaa", f);
    assertSeekAndHint("00001aaaa", f, "00001aaab");
    assertInclude("00003aaaa", f);
    assertInclude("00004aaaa", f);
    assertInclude("00005aaaa", f);
    assertSeekAndHint("00005aaaa", f, "00005aaab");

    f = createFilter(new int[] { 3, 2 }, 1);
    f.setReversed(true);
    assertInclude("005aa", f);
    assertInclude("004aa", f);
    assertSeekAndHint(new byte[] { '0', '0', '4', 'a', 'a' }, f, new byte[] { '0', '0', '4' },
      false);
    assertInclude("003aa", f);
    assertInclude("002aa", f);
    assertInclude("001aa", f);
    assertSeekAndHint(new byte[] { '0', '0', '1', 'a', 'a' }, f, new byte[] { '0', '0', '1' },
      false);

    f = createFilter(new int[] { 3, 2 }, 2);
    f.setReversed(true);
    assertInclude("005bb", f);
    assertInclude("004bb", f);
    assertInclude("003bb", f);
    assertSeekAndHint(new byte[] { '0', '0', '3', 'b', 'b' }, f,
      new byte[] { '0', '0', '3', 'b', 'b' }, false);
    assertInclude("003ba", f);
    assertInclude("002bb", f);
    assertInclude("001bb", f);
    assertSeekAndHint(new byte[] { '0', '0', '1', 'b', 'b' }, f,
      new byte[] { '0', '0', '1', 'b', 'b' }, false);
  }

  public void testSingleVariableWidth() throws Exception {
    Filter f = createFilter(new int[] { -5 }, 1);
    assertInclude("00000", f);
    assertInclude("00001", f);
    assertSeekAndHint("00001", f, "00001\01");
    assertInclude("00003", f);
    assertInclude("00004", f);
    assertInclude("00005", f);
    assertSeekAndHint("00005", f, "00005\01");
  }

  public void testVariableWithNull() throws Exception {
    Filter f = createFilter(new int[] { -2, -2 }, 1);
    assertInclude("\00aa", f);
    assertSeekAndHint("\00aa", f, "\01");
    assertSeekAndHint("\00aa", f, "\01");

    f = createFilter(new int[] { -2, -2 }, 2);
    assertInclude("\00\00", f);
    assertSeekAndHint("\00\00", f, "\00\00\01");
    assertSeekAndHint("\00\00", f, "\00\00\01");
  }

  public void testMultiVariableWidth() throws Exception {
    Filter f = createFilter(new int[] { -5, -4 }, 1);
    assertInclude("00000\00aaaa", f);
    assertInclude("00001\00aaaa", f);
    assertSeekAndHint("00001\00aaaa", f, "00001\01");
    assertInclude("00003\00aaaa", f);
    assertInclude("00004\00aaaa", f);
    assertInclude("00005\00aaaa", f);
    assertSeekAndHint("00005\00aaaa", f, "00005\01");

    f = createFilter(new int[] { -5, -4 }, 2);
    assertInclude("00000\00aaaa", f);
    assertInclude("00001\00aaaa", f);
    assertSeekAndHint("00001\00aaaa", f, "00001\00aaaa\01");
    assertInclude("00003\00aaaa", f);
    assertInclude("00004\00aaaa", f);
    assertInclude("00005\00aaaa", f);
    assertSeekAndHint("00005\00aaaa", f, "00005\00aaaa\01");

    f = createFilter(new int[] { -3, -2 }, 1);
    f.setReversed(true);
    assertInclude("005\00aa", f);
    assertInclude("004\00aa", f);
    assertSeekAndHint(new byte[] { '0', '0', '4', 0, 'a', 'a' }, f, new byte[] { '0', '0', '4' },
      false);

    f = createFilter(new int[] { -3, -2 }, 2);
    f.setReversed(true);
    assertInclude("005\00bb", f);
    assertInclude("004\00bb", f);
    assertSeekAndHint(new byte[] { '0', '0', '4', 0, 'b', 'b' }, f,
      new byte[] { '0', '0', '4', 0, 'b', 'b' }, false);
  }

  public void testFixedAfterVariable() throws Exception {
    Filter f = createFilter(new int[] { -5, 4 }, 1);
    assertInclude("00000\00aaaa", f);
    assertInclude("00001\00aaaa", f);
    assertSeekAndHint("00001\00aaaa", f, "00001\01");
    assertInclude("00003\00aaaa", f);
    assertInclude("00004\00aaaa", f);
    assertInclude("00005\00aaaa", f);
    assertSeekAndHint("00005\00aaaa", f, "00005\01");

    f = createFilter(new int[] { -5, 4 }, 2);
    assertInclude("00000\00aaaa", f);
    assertInclude("00001\00aaaa", f);
    assertSeekAndHint("00001\00aaaa", f, "00001\00aaab");
    assertInclude("00003\00aaaa", f);
    assertInclude("00004\00aaaa", f);
    assertInclude("00005\00aaaa", f);
    assertSeekAndHint("00005\00aaaa", f, "00005\00aaab");
  }

  public void testVariableAfterFixed() throws Exception {
    Filter f = createFilter(new int[] { 5, -4 }, 1);
    assertInclude("00000aaaa", f);
    assertInclude("00001aaaa", f);
    assertSeekAndHint("00001aaaa", f, "00002");
    assertInclude("00003aaaa", f);
    assertInclude("00004aaaa", f);
    assertInclude("00005aaaa", f);
    assertSeekAndHint("00005aaaa", f, "00006");

    f = createFilter(new int[] { 5, -4 }, 2);
    assertInclude("00000aaaa", f);
    assertInclude("00001aaaa", f);
    assertSeekAndHint("00001aaaa", f, "00001aaaa\01");
    assertInclude("00003aaaa", f);
    assertInclude("00004aaaa", f);
    assertInclude("00005aaaa", f);
    assertSeekAndHint("00005aaaa", f, "00005aaaa\01");
  }

  public void testNoNextKey() throws Exception {
    Filter f = createFilter(new int[] { 2, 2 }, 1);
    assertInclude("00cc", f);
    assertInclude(new byte[] { -1, -1, 20, 20 }, f);
    // make sure we end the scan when we cannot increase a fixed length prefix
    assertSeekAndHint(new byte[] { -1, -1, 20, 20 }, f, new byte[] { -1, -1 }, true);
    assertSeekAndHint(new byte[] { -1, -1, 20, 20 }, f, new byte[] { -1, -1 }, true);

    f = createFilter(new int[] { 2, 2 }, 1);
    f.setReversed(true);
    assertInclude(new byte[] { 0, 0, 1, 1 }, f);
    assertSeekAndHint(new byte[] { 0, 0, 1, 1 }, f, new byte[] { 0, 0 }, false);
    assertSeekAndHint(new byte[] { 0, 0, 1, 1 }, f, new byte[] { 0, 0 }, false);
  }

  public void testRejectsSeenPrefix() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    Cell dup = rowCell("001bb");
    assertTrue(f.filterRowKey(dup));
    Cell hint = f.getHintForRejectedRow(dup);
    assertHintRow("002", hint);
    assertHintRow(CellUtil.cloneRow(f.getNextCellHint(dup)), hint);
    f.reset();
    assertFalse(f.filterRowKey(rowCell("002aa")));
  }

  public void testNoRejectMidRow() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    assertTrue(f.filterRowKey(rowCell("001bb")));
    assertInclude("002aa", f);
    // HBase can call filterRowKey again before the row ends
    assertFalse(f.filterRowKey(rowCell("002aa")));
    f.reset();
    assertTrue(f.filterRowKey(rowCell("002bb")));
  }

  public void testResetKeepsLastKey() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    f.reset();
    Cell dup = rowCell("001bb");
    assertTrue(f.filterRowKey(dup));
    // a rejection must not change the filter
    assertTrue(f.filterRowKey(dup));
    f.reset();
    assertHintRow("002", f.getHintForRejectedRow(dup));
    assertTrue(f.filterRowKey(rowCell("001cc")));
  }

  public void testReinitializeClearsLastKey() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    Cell dup = rowCell("001bb");
    assertTrue(f.filterRowKey(dup));
    f.reinitialize();
    assertFalse(f.filterRowKey(dup));
    assertInclude("001bb", f);
  }

  public void testRejectReversed() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setReversed(true);
    f.setUseRowHints(true);
    assertInclude("005aa", f);
    f.reset();
    assertInclude("004bb", f);
    f.reset();
    Cell dup = rowCell("004aa");
    assertTrue(f.filterRowKey(dup));
    assertHintRow("004", f.getHintForRejectedRow(dup));
    f.reset();
    assertFalse(f.filterRowKey(rowCell("003aa")));
  }

  public void testRejectWithOffset() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setOffset(2);
    f.setUseRowHints(true);
    assertInclude("XY001aa", f);
    f.reset();
    Cell dup = rowCell("XY001bb");
    assertTrue(f.filterRowKey(dup));
    Cell hint = f.getHintForRejectedRow(dup);
    // with an offset and prefix 1, getNextCellHint pads a byte: the hint is before the row
    assertHintRow("XY001\01", hint);
    assertHintRow(CellUtil.cloneRow(f.getNextCellHint(dup)), hint);
  }

  public void testMatchesCellPathFixed() throws Exception {
    assertSameAsCellPath(createFilter(new int[] { 5, 4, 2 }, 2),
      createFilter(new int[] { 5, 4, 2 }, 2), Bytes.toBytes("00001aaaa01"),
      Bytes.toBytes("00001aaaa02"), Bytes.toBytes("00001aaab01"), Bytes.toBytes("00001aaab02"),
      Bytes.toBytes("00002aaaa01"), Bytes.toBytes("00002aaaa02"));
  }

  public void testMatchesCellPathNullable() throws Exception {
    assertSameAsCellPath(createFilter(new int[] { -2, -2 }, 1),
      createFilter(new int[] { -2, -2 }, 1), Bytes.toBytes("\0aa"), Bytes.toBytes("\0bb"),
      Bytes.toBytes("x\0aa"), Bytes.toBytes("x\0bb"), Bytes.toBytes("xy\0aa"),
      Bytes.toBytes("xy\0bb"));
  }

  public void testMatchesCellPathDesc() throws Exception {
    SortOrder[] orders = { SortOrder.DESC, SortOrder.ASC };
    assertSameAsCellPath(createFilter(new int[] { -2, 2 }, orders, 1),
      createFilter(new int[] { -2, 2 }, orders, 1), descRow("b", "aa"), descRow("b", "bb"),
      descRow("a", "aa"), descRow("a", "bb"));
  }

  public void testMatchesCellPathReversed() throws Exception {
    DistinctPrefixFilter viaRow = createFilter(new int[] { -3, -2 }, 1);
    DistinctPrefixFilter viaCell = createFilter(new int[] { -3, -2 }, 1);
    viaRow.setReversed(true);
    viaCell.setReversed(true);
    assertSameAsCellPath(viaRow, viaCell, Bytes.toBytes("005\0aa"), Bytes.toBytes("005\0bb"),
      Bytes.toBytes("004\0aa"), Bytes.toBytes("004\0bb"));
  }

  public void testRejectAtMaxKey() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 2, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude(new byte[] { -1, -1, 20, 20 }, f);
    f.reset();
    Cell dup = rowCell(new byte[] { -1, -1, 30, 30 });
    assertTrue(f.filterRowKey(dup));
    assertFalse(f.filterAllRemaining());
    assertHintRow(new byte[] { -1, -1 }, f.getHintForRejectedRow(dup));
    // no next prefix: the hint call ends the scan
    assertTrue(f.filterAllRemaining());
  }

  public void testGateOff() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    Cell dup = rowCell("001bb");
    assertTrue(f.filterRowKey(dup));
    f.setUseRowHints(false);
    assertFalse(f.filterRowKey(dup));
  }

  public void testShortKeyKept() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 5, 4, 2 }, 2);
    f.setUseRowHints(true);
    assertInclude("00001aaaa01", f);
    f.reset();
    assertTrue(f.filterRowKey(rowCell("00001aaaa02")));
    // a seek can land on a key shorter than the prefix
    assertFalse(f.filterRowKey(KeyValueUtil.createFirstOnRow(Bytes.toBytes("00001"))));
  }

  public void testGateAfterParse() throws Exception {
    DistinctPrefixFilter f = createFilter(new int[] { 3, 2 }, 1);
    f.setUseRowHints(true);
    assertInclude("001aa", f);
    f.reset();
    Cell dup = rowCell("001bb");
    assertTrue(f.filterRowKey(dup));
    // the parsed filter has no setter call: the default gate applies
    DistinctPrefixFilter parsed = DistinctPrefixFilter.parseFrom(f.toByteArray());
    assertInclude("001aa", parsed);
    parsed.reset();
    assertEquals(FilterHints.SUPPORTED, parsed.filterRowKey(dup));
  }
}
