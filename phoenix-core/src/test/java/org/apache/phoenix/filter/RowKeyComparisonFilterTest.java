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

import static org.apache.phoenix.query.QueryConstants.DEFAULT_COLUMN_FAMILY_BYTES;
import static org.apache.phoenix.query.QueryConstants.EMPTY_COLUMN_BYTES;
import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.apache.phoenix.util.TestUtil.constantComparison;
import static org.apache.phoenix.util.TestUtil.rowKeyFilter;
import static org.apache.phoenix.util.TestUtil.substr;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.apache.hadoop.hbase.ByteBufferKeyValue;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.compile.QueryPlan;
import org.apache.phoenix.query.BaseConnectionlessQueryTest;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.TestUtil;
import org.junit.Before;
import org.junit.Test;

public class RowKeyComparisonFilterTest extends BaseConnectionlessQueryTest {
  private static final String PASS = "foo";
  private static final String FAIL = "bar";

  private RowKeyComparisonFilter filter;

  @Before
  public void setUp() {
    filter = rowKeyFilter(constantComparison(CompareOperator.EQUAL, substr(ENTITY_ID, 1, 3), PASS));
    filter.setUseRowHints(true);
  }

  private static byte[] row(String prefix) {
    return Bytes.toBytes("000000000000001" + prefix + "000000000001");
  }

  private static Cell cell(byte[] row) {
    return new KeyValue(row, DEFAULT_COLUMN_FAMILY_BYTES, EMPTY_COLUMN_BYTES, 1L,
      HConstants.EMPTY_BYTE_ARRAY);
  }

  /** Control for the assertFalse tests: a FilterBase default would pass them without the gate. */
  private void assertGateRejects() throws IOException {
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
    filter.reset();
  }

  @Test
  public void testRejectsWithNextRowHint() throws IOException {
    Cell bar = cell(row(FAIL));
    assertTrue(filter.filterRowKey(bar));
    Cell hint = filter.getHintForRejectedRow(bar);
    assertArrayEquals(Bytes.add(row(FAIL), new byte[] { 0 }), CellUtil.cloneRow(hint));
    assertEquals(KeyValue.Type.Maximum.getCode(), hint.getTypeByte());
    assertTrue(CellComparator.getInstance().compareRows(hint, bar) > 0);
  }

  @Test
  public void testKeepsPassingRow() throws IOException {
    assertGateRejects();
    assertFalse(filter.filterRowKey(cell(row(PASS))));
    assertEquals(ReturnCode.INCLUDE_AND_NEXT_COL, filter.filterCell(cell(row(PASS))));
    assertFalse(filter.filterRow());
  }

  @Test
  public void testRepeatCallStable() throws IOException {
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
    filter.reset();
    assertFalse(filter.filterRowKey(cell(row(PASS))));
    assertFalse(filter.filterRowKey(cell(row(PASS))));
  }

  @Test
  public void testFilterCellReusesVerdict() throws IOException {
    assertGateRejects();
    assertFalse(filter.filterRowKey(cell(row(PASS))));
    assertEquals(ReturnCode.INCLUDE_AND_NEXT_COL, filter.filterCell(cell(row(FAIL))));
    assertFalse(filter.filterRow());
    filter.reset();
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(cell(row(PASS))));
    assertTrue(filter.filterRow());
  }

  @Test
  public void testFilterRowKeyReusesVerdict() throws IOException {
    assertGateRejects();
    assertEquals(ReturnCode.INCLUDE_AND_NEXT_COL, filter.filterCell(cell(row(PASS))));
    assertFalse(filter.filterRowKey(cell(row(FAIL))));
    filter.reset();
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(cell(row(FAIL))));
    assertTrue(filter.filterRowKey(cell(row(PASS))));
  }

  @Test
  public void testSkipsPlaceholderCells() throws IOException {
    assertGateRejects();
    assertFalse(filter.filterRowKey(KeyValueUtil.createFirstOnRow(row(FAIL))));
    assertFalse(filter.filterRowKey(KeyValueUtil.createLastOnRow(row(FAIL))));
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(cell(row(FAIL))));
  }

  @Test
  public void testReversedUntouched() throws IOException {
    assertGateRejects();
    filter.setReversed(true);
    assertFalse(filter.filterRowKey(cell(row(FAIL))));
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(cell(row(FAIL))));
  }

  @Test
  public void testGateOff() throws IOException {
    assertGateRejects();
    filter.setUseRowHints(false);
    assertFalse(filter.filterRowKey(cell(row(FAIL))));
    assertEquals(ReturnCode.NEXT_ROW, filter.filterCell(cell(row(FAIL))));
    assertTrue(filter.filterRow());
  }

  @Test
  public void testResetReevaluates() throws IOException {
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
    assertTrue(filter.filterRowKey(cell(row(PASS))));
    filter.reset();
    assertFalse(filter.filterRowKey(cell(row(PASS))));
    assertFalse(filter.filterRowKey(cell(row(FAIL))));
    filter.reset();
    assertTrue(filter.filterRowKey(cell(row(FAIL))));
  }

  @Test
  public void testGateAfterParse() throws Exception {
    Filter planned;
    try (Connection conn =
      DriverManager.getConnection(getUrl(), PropertiesUtil.deepCopy(TEST_PROPERTIES))) {
      planned = scanFilter(conn, "select * from atable where substr(entity_id,1,3) = 'foo'");
    }
    assertTrue(planned instanceof RowKeyComparisonFilter);
    assertEquals(ReturnCode.NEXT_ROW, planned.filterCell(cell(row(FAIL))));
    RowKeyComparisonFilter parsed = RowKeyComparisonFilter.parseFrom(planned.toByteArray());
    assertEquals(FilterHints.SUPPORTED, parsed.filterRowKey(cell(row(FAIL))));
  }

  @Test
  public void testEvalErrorDeferred() throws Exception {
    RowKeyComparisonFilter divide;
    try (Connection conn =
      DriverManager.getConnection(getUrl(), PropertiesUtil.deepCopy(TEST_PROPERTIES))) {
      conn.createStatement()
        .execute("create table divide_t (k integer not null primary key, v varchar)");
      divide =
        (RowKeyComparisonFilter) scanFilter(conn, "select * from divide_t where 100 / k > 3");
    }
    divide.setUseRowHints(true);
    assertTrue(divide.filterRowKey(intCell(-5)));
    divide.reset();
    assertFalse(divide.filterRowKey(intCell(5)));
    divide.reset();
    // HBase may hand us a row it hides later, so the error is left to filterCell.
    assertFalse(divide.filterRowKey(intCell(0)));
    assertFalse(divide.filterRowKey(intCell(0)));
    try {
      divide.filterCell(intCell(0));
      fail("filterCell must still throw");
    } catch (ArithmeticException expected) {
      // same failure as with the gate off
    }
  }

  /**
   * An off-heap row must be copied once, straight from the buffer: getRowArray would copy twice.
   */
  @Test
  public void testHintFromOffheapCell() throws IOException {
    KeyValue onHeap = (KeyValue) cell(row(FAIL));
    ByteBuffer direct = ByteBuffer.allocateDirect(onHeap.getLength());
    direct.put(onHeap.getBuffer(), onHeap.getOffset(), onHeap.getLength());
    Cell offheap = new ByteBufferKeyValue(direct, 0, onHeap.getLength()) {
      @Override
      public byte[] getRowArray() {
        throw new AssertionError("copies the whole row");
      }
    };
    Cell hint = filter.getHintForRejectedRow(offheap);
    assertArrayEquals(Bytes.add(row(FAIL), new byte[] { 0 }), CellUtil.cloneRow(hint));
    assertEquals(KeyValue.Type.Maximum.getCode(), hint.getTypeByte());
  }

  private static Cell intCell(int k) {
    return cell(PInteger.INSTANCE.toBytes(k));
  }

  private static Filter scanFilter(Connection conn, String sql) throws SQLException {
    QueryPlan plan = TestUtil.getOptimizeQueryPlan(conn, sql);
    return plan.getContext().getScan().getFilter();
  }
}
