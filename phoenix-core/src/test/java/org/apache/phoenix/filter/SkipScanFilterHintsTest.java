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

import static org.apache.phoenix.filter.SkipScanFilterTest.assertSkipHintMatches;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.compile.ScanRanges;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.schema.PDatum;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.RowKeySchema.RowKeySchemaBuilder;
import org.apache.phoenix.schema.SaltingUtil;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PBinary;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PVarbinary;
import org.apache.phoenix.schema.types.PVarchar;
import org.apache.phoenix.util.ScanUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Test;

import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;

public class SkipScanFilterHintsTest {

  /** One CHAR(3) slot with the ranges [bbb], [ddd..fff] and [mmm]. */
  static SkipScanFilter threeCharRanges() {
    List<KeyRange> ranges = Lists.newArrayList(range(PChar.INSTANCE, "bbb", "bbb"),
      range(PChar.INSTANCE, "ddd", "fff"), range(PChar.INSTANCE, "mmm", "mmm"));
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(1);
    builder.addField(datum(PChar.INSTANCE, 3, false), false, SortOrder.getDefault());
    return new SkipScanFilter(Lists.<List<KeyRange>> newArrayList(ranges), builder.build(), false);
  }

  /** A salted key: slot 0 is the salt byte in 0..3, slot 1 is the points x and z. */
  static SkipScanFilter saltedFilter() {
    return saltedFilter(SaltingUtil.generateAllSaltingRanges(4));
  }

  private static SkipScanFilter saltedFilter(List<KeyRange> salts) {
    List<KeyRange> names =
      Lists.newArrayList(range(PVarchar.INSTANCE, "x", "x"), range(PVarchar.INSTANCE, "z", "z"));
    return new SkipScanFilter(Lists.<List<KeyRange>> newArrayList(salts, names), saltedSchema(),
      false);
  }

  private static RowKeySchema saltedSchema() {
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(2);
    builder.addField(datum(PBinary.INSTANCE, 1, false), false, SortOrder.getDefault());
    builder.addField(datum(PVarchar.INSTANCE, null, true), true, SortOrder.getDefault());
    return builder.build();
  }

  @Test
  public void gateFollowsSupport() throws IOException {
    assertEquals(FilterHints.SUPPORTED, threeCharRanges().filterRowKey(firstOnRow("aaa")));
  }

  @Test
  public void hintsAreCopies() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    filter.setUseRowHints(true);
    assertTrue("control: the gate rejects", filter.filterRowKey(firstOnRow("aaa")));
    Cell hint = filter.getHintForRejectedRow(firstOnRow("aaa"));
    assertTrue(filter.filterRowKey(firstOnRow("ccc")));
    assertNotNull(filter.getHintForRejectedRow(firstOnRow("ccc")));
    assertEquals(firstOnRow("bbb"), hint);
  }

  @Test
  public void noRejectedRowHintAfterFilterCell() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    filter.setUseRowHints(true);
    assertTrue("control: the gate rejects", filter.filterRowKey(firstOnRow("aaa")));
    assertEquals(ReturnCode.SEEK_NEXT_USING_HINT, filter.filterCell(firstOnRow("aaa")));
    assertNull(filter.getHintForRejectedRow(firstOnRow("aaa")));
    assertEquals(firstOnRow("bbb"), filter.getNextCellHint(firstOnRow("aaa")));
  }

  @Test
  public void rejectedRowHintKeepsPrefix() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    filter.setUseRowHints(true);
    filter.setOffset(3);
    assertTrue("control: the gate rejects", filter.filterRowKey(firstOnRow("PREaaa")));
    assertEquals(firstOnRow("PREbbb"), filter.getHintForRejectedRow(firstOnRow("PREaaa")));
    // Parsed without the prefix, "PRE" would sort below bbb and give the PREbbb hint again.
    assertTrue(filter.filterRowKey(firstOnRow("PREggg")));
    assertEquals(firstOnRow("PREmmm"), filter.getHintForRejectedRow(firstOnRow("PREggg")));
  }

  @Test
  public void saltedRowsRejectedBySecondSlot() throws IOException {
    SkipScanFilter filter = saltedFilter();
    filter.setUseRowHints(true);
    assertTrue("control: the gate rejects", filter.filterRowKey(salted(1, "a")));
    assertEquals(salted(1, "x"), filter.getHintForRejectedRow(salted(1, "a")));
    assertFalse(filter.filterRowKey(salted(1, "x")));
    assertTrue(filter.filterRowKey(salted(1, "y")));
    assertEquals(salted(1, "z"), filter.getHintForRejectedRow(salted(1, "y")));
    assertTrue(filter.filterRowKey(salted(9, "a")));
    assertTrue(filter.filterAllRemaining());
  }

  @Test
  public void nullInsideRanges() {
    SkipScanFilter filter = threeCharRanges();
    assertEquals("control: a gap hints", firstOnRow("bbb"), filter.getSkipHint(firstOnRow("aaa")));
    for (String row : new String[] { "bbb", "ddd", "eee", "fff", "mmm" }) {
      assertNull(row, filter.getSkipHint(firstOnRow(row)));
    }
  }

  @Test
  public void gapHintsNextRange() {
    for (boolean gate : new boolean[] { true, false }) {
      SkipScanFilter filter = threeCharRanges();
      filter.setUseRowHints(gate);
      assertEquals(firstOnRow("bbb"), filter.getSkipHint(firstOnRow("aaa")));
      assertEquals(firstOnRow("ddd"), filter.getSkipHint(firstOnRow("ccc")));
      assertEquals(firstOnRow("mmm"), filter.getSkipHint(firstOnRow("ggg")));
    }
  }

  @Test
  public void nullPastLastRange() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    assertNotNull("control: a gap hints", filter.getSkipHint(firstOnRow("ccc")));
    assertNull(filter.getSkipHint(firstOnRow("nnn")));
    assertFalse("a hint probe does not end the scan", filter.filterAllRemaining());
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(firstOnRow("nnn")));
    assertNull(filter.getSkipHint(firstOnRow("ccc")));
  }

  @Test
  public void nullForReversed() {
    SkipScanFilter filter = threeCharRanges();
    assertNotNull("control: a forward scan hints", filter.getSkipHint(firstOnRow("aaa")));
    filter.setReversed(true);
    assertNull(filter.getSkipHint(firstOnRow("aaa")));
  }

  @Test
  public void nullForIncludedRow() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    assertEquals(ReturnCode.INCLUDE_AND_NEXT_COL, filter.filterCell(firstOnRow("eee")));
    assertNull(filter.getSkipHint(firstOnRow("eee")));
    assertNull(filter.getSkipHint(firstOnRow("eef")));
    assertEquals(firstOnRow("mmm"), filter.getSkipHint(firstOnRow("ggg")));
  }

  @Test
  public void noRowReadOnKeptRow() throws IOException {
    SkipScanFilter filter = threeCharRanges();
    filter.setUseRowHints(true);
    assertFalse(filter.filterRowKey(firstOnRow("eee")));
    CountingCell kept = new CountingCell("eee");
    assertNull(filter.getSkipHint(kept));
    assertEquals("a kept row is answered without reading the cell", 0, kept.rowReads);
    assertTrue("control: the gate rejects", filter.filterRowKey(firstOnRow("ggg")));
    CountingCell gap = new CountingCell("ggg");
    Cell hint = filter.getSkipHint(gap);
    assertTrue("control: a rejected row is read", gap.rowReads > 0);
    assertEquals(firstOnRow("mmm"), hint);
    assertEquals(ReturnCode.SEEK_NEXT_USING_HINT, filter.filterCell(firstOnRow("ggg")));
    assertEquals(hint, filter.getNextCellHint(firstOnRow("ggg")));
  }

  @Test
  public void skipHintsAreCopies() {
    SkipScanFilter filter = threeCharRanges();
    Cell first = filter.getSkipHint(firstOnRow("aaa"));
    assertEquals(firstOnRow("ddd"), filter.getSkipHint(firstOnRow("ccc")));
    assertEquals(firstOnRow("bbb"), first);
  }

  @Test
  public void worksAfterDeserialization() throws Exception {
    SkipScanFilter filter = SkipScanFilter.parseFrom(threeCharRanges().toByteArray());
    assertEquals(firstOnRow("bbb"), filter.getSkipHint(firstOnRow("aaa")));
    assertNull(filter.getSkipHint(firstOnRow("bbb")));
  }

  @Test
  public void skipHintKeepsPrefix() {
    SkipScanFilter filter = threeCharRanges();
    filter.setOffset(3);
    assertEquals(firstOnRow("PREbbb"), filter.getSkipHint(firstOnRow("PREaaa")));
    assertEquals(firstOnRow("PREmmm"), filter.getSkipHint(firstOnRow("PREggg")));
    assertNull(filter.getSkipHint(firstOnRow("PREbbb")));
  }

  @Test
  public void descVarWidthRows() throws IOException {
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(2).rowKeyOrderOptimizable(true);
    builder.addField(datum(PVarchar.INSTANCE, null, true), true, SortOrder.DESC);
    builder.addField(datum(PVarchar.INSTANCE, null, true), true, SortOrder.getDefault());
    RowKeySchema schema = builder.build();
    // bb and b share a prefix, where DESC var-width order differs from byte order.
    List<KeyRange> first = Lists.newArrayList(descPoint("d"), descPoint("bb"), descPoint("b"));
    List<KeyRange> second = Lists.newArrayList(range(PVarchar.INSTANCE, "x", "x"));
    SkipScanFilter filter =
      new SkipScanFilter(Lists.<List<KeyRange>> newArrayList(first, second), schema, false);
    List<byte[]> rows = new ArrayList<>();
    for (String lead : new String[] { "e", "d", "c", "bbb", "bb", "b", "a" }) {
      rows.add(Bytes.add(PVarchar.INSTANCE.toBytes(lead, SortOrder.DESC),
        QueryConstants.DESC_SEPARATOR_BYTE_ARRAY, Bytes.toBytes("x")));
    }
    assertEquals(3, assertSkipHintMatches(filter, schema, ScanUtil.getDefaultSlotSpans(2), rows));
  }

  @Test
  public void saltedRows() throws IOException {
    List<byte[]> rows = new ArrayList<>();
    for (int salt : new int[] { 0, 1, 2, 3, 9 }) {
      for (String name : new String[] { "a", "x", "y", "z" }) {
        rows.add(Bytes.add(new byte[] { (byte) salt }, Bytes.toBytes(name)));
      }
    }
    List<KeyRange> salts = SaltingUtil.generateAllSaltingRanges(4);
    List<KeyRange> missingOne = Lists.newArrayList(salts.get(0), salts.get(2));
    assertEquals("control: the missing salt 1 hints its four rows", 4,
      assertSkipHintMatches(saltedFilter(missingOne), saltedSchema(), null, rows));
    assertEquals(0, assertSkipHintMatches(saltedFilter(), saltedSchema(), null, rows));
  }

  @Test
  public void pointLookupRows() throws IOException {
    List<KeyRange> keys = new ArrayList<>();
    for (String key : new String[] { "k1", "k3", "k5" }) {
      keys.add(PVarbinary.INSTANCE.getKeyRange(Bytes.toBytes(key), SortOrder.ASC));
    }
    SkipScanFilter filter = ScanRanges.createPointLookup(keys).getSkipScanFilter();
    List<byte[]> rows = new ArrayList<>();
    for (int i = 0; i <= 6; i++) {
      rows.add(Bytes.toBytes("k" + i));
    }
    assertEquals(3, assertSkipHintMatches(filter, SchemaUtil.VAR_BINARY_SCHEMA,
      ScanUtil.SINGLE_COLUMN_SLOT_SPAN, rows));
  }

  private static KeyRange descPoint(String value) {
    return PVarchar.INSTANCE.getKeyRange(PVarchar.INSTANCE.toBytes(value, SortOrder.DESC),
      SortOrder.DESC);
  }

  /** Counts getRowArray calls, which clone the row on ByteBufferKeyValue. */
  private static final class CountingCell extends KeyValue {
    int rowReads;

    CountingCell(String row) {
      super(Bytes.toBytes(row), 0, row.length(), null, 0, 0, null, 0, 0,
        HConstants.LATEST_TIMESTAMP, KeyValue.Type.Maximum, null, 0, 0);
    }

    @Override
    public byte[] getRowArray() {
      rowReads++;
      return super.getRowArray();
    }
  }

  private static Cell firstOnRow(String row) {
    return KeyValueUtil.createFirstOnRow(Bytes.toBytes(row));
  }

  private static Cell salted(int salt, String name) {
    return KeyValueUtil
      .createFirstOnRow(Bytes.add(new byte[] { (byte) salt }, Bytes.toBytes(name)));
  }

  private static KeyRange range(PDataType type, String lower, String upper) {
    return type.getKeyRange(Bytes.toBytes(lower), true, Bytes.toBytes(upper), true, SortOrder.ASC);
  }

  private static PDatum datum(final PDataType type, final Integer maxLength,
    final boolean nullable) {
    return new PDatum() {
      @Override
      public boolean isNullable() {
        return nullable;
      }

      @Override
      public PDataType getDataType() {
        return type;
      }

      @Override
      public Integer getMaxLength() {
        return maxLength;
      }

      @Override
      public Integer getScale() {
        return null;
      }

      @Override
      public SortOrder getSortOrder() {
        return SortOrder.getDefault();
      }
    };
  }
}
