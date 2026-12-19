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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.query.KeyRange;
import org.apache.phoenix.schema.PDatum;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.RowKeySchema.RowKeySchemaBuilder;
import org.apache.phoenix.schema.SaltingUtil;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.types.PBinary;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PVarchar;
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
    List<KeyRange> names =
      Lists.newArrayList(range(PVarchar.INSTANCE, "x", "x"), range(PVarchar.INSTANCE, "z", "z"));
    RowKeySchemaBuilder builder = new RowKeySchemaBuilder(2);
    builder.addField(datum(PBinary.INSTANCE, 1, false), false, SortOrder.getDefault());
    builder.addField(datum(PVarchar.INSTANCE, null, true), true, SortOrder.getDefault());
    RowKeySchema schema = builder.build();
    return new SkipScanFilter(
      Lists.<List<KeyRange>> newArrayList(SaltingUtil.generateAllSaltingRanges(4), names), schema,
      false);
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
