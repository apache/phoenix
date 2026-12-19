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

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Writables;
import org.apache.hadoop.io.WritableUtils;
import org.apache.phoenix.expression.Expression;
import org.apache.phoenix.schema.tuple.BaseTuple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Filter for use when expressions only reference row key columns
 */
public class RowKeyComparisonFilter extends BooleanExpressionFilter {
  private static final Logger LOGGER = LoggerFactory.getLogger(RowKeyComparisonFilter.class);

  private boolean evaluate = true;
  private boolean keepRow = false;
  private final RowKeyTuple inputTuple = new RowKeyTuple();
  private byte[] essentialCF;
  private transient boolean useRowHints = FilterHints.SUPPORTED;

  public RowKeyComparisonFilter() {
  }

  public RowKeyComparisonFilter(Expression expression, byte[] essentialCF) {
    super(expression);
    this.essentialCF = essentialCF;
  }

  @VisibleForTesting
  void setUseRowHints(boolean useRowHints) {
    this.useRowHints = useRowHints;
  }

  @Override
  public void reset() {
    this.keepRow = false;
    this.evaluate = true;
    super.reset();
  }

  // No @Override for HBase 3 compatibility
  public ReturnCode filterKeyValue(Cell v) {
    return filterCell(v);
  }

  /**
   * Evaluates the row key once per row: in {@code filterRowKey} when row hints are on, else here
   * (HBASE-6562). {@code filterRowKey} also sees rows HBase later hides (deletes, SCN, skip-scan
   * gaps), so an evaluation error there is left to this method.
   */
  @Override
  public ReturnCode filterCell(Cell v) {
    if (evaluate) {
      evaluateRow(v);
    }
    return keepRow ? ReturnCode.INCLUDE_AND_NEXT_COL : ReturnCode.NEXT_ROW;
  }

  @Override
  public boolean filterRowKey(Cell cell) throws IOException {
    if (!useRowHints || isReversed()) {
      return false; // gate off or reversed: filterCell decides
    }
    if (!evaluate) {
      return !keepRow;
    }
    if (isPlaceholder(cell)) {
      return false; // seek target, not a real row start: filterCell decides
    }
    try {
      evaluateRow(cell);
    } catch (RuntimeException e) {
      return false; // row may be hidden: filterCell re-evaluates, and throws if it survives
    }
    return !keepRow;
  }

  // No @Override: the hook does not exist on older HBase.
  public Cell getHintForRejectedRow(Cell firstRowCell) throws IOException {
    int length = firstRowCell.getRowLength();
    byte[] nextRow = new byte[length + 1];
    System.arraycopy(firstRowCell.getRowArray(), firstRowCell.getRowOffset(), nextRow, 0, length);
    return KeyValueUtil.createFirstOnRow(nextRow);
  }

  private void evaluateRow(Cell cell) {
    inputTuple.setKey(cell.getRowArray(), cell.getRowOffset(), cell.getRowLength());
    this.keepRow = Boolean.TRUE.equals(evaluate(inputTuple));
    if (LOGGER.isTraceEnabled()) {
      LOGGER.trace(
        "RowKeyComparisonFilter: " + (this.keepRow ? "KEEP" : "FILTER") + " row " + inputTuple);
    }
    evaluate = false;
  }

  // Cell.getType() throws for these, so test the type byte.
  private static boolean isPlaceholder(Cell cell) {
    byte type = cell.getTypeByte();
    return type == KeyValue.Type.Minimum.getCode() || type == KeyValue.Type.Maximum.getCode();
  }

  public static final class RowKeyTuple extends BaseTuple {
    private byte[] buf;
    private int offset;
    private int length;

    public void setKey(byte[] buf, int offset, int length) {
      this.buf = buf;
      this.offset = offset;
      this.length = length;
    }

    @Override
    public void getKey(ImmutableBytesWritable ptr) {
      ptr.set(buf, offset, length);
    }

    @Override
    public Cell getValue(byte[] cf, byte[] cq) {
      return null;
    }

    @Override
    public boolean isImmutable() {
      return true;
    }

    @Override
    public String toString() {
      return Bytes.toStringBinary(buf, offset, length);
    }

    @Override
    public int size() {
      return 0;
    }

    @Override
    public Cell getValue(int index) {
      throw new IndexOutOfBoundsException(Integer.toString(index));
    }

    @Override
    public boolean getValue(byte[] family, byte[] qualifier, ImmutableBytesWritable ptr) {
      return false;
    }

    @Override
    public long getSerializedSize() {
      return buf == null ? 0 : length;
    }
  }

  @Override
  public boolean filterRow() {
    return !this.keepRow;
  }

  @Override
  public boolean isFamilyEssential(byte[] name) {
    // We only need our "guaranteed to have a key value" column family,
    // which we pass in and serialize through. In the case of a VIEW where
    // we don't have this, we have to say that all families are essential.
    return this.essentialCF.length == 0 ? true : Bytes.compareTo(this.essentialCF, name) == 0;
  }

  @Override
  public void readFields(DataInput input) throws IOException {
    super.readFields(input);
    this.essentialCF = WritableUtils.readCompressedByteArray(input);
  }

  @Override
  public void write(DataOutput output) throws IOException {
    super.write(output);
    WritableUtils.writeCompressedByteArray(output, this.essentialCF);
  }

  public static RowKeyComparisonFilter parseFrom(final byte[] pbBytes)
    throws DeserializationException {
    try {
      return (RowKeyComparisonFilter) Writables.getWritable(pbBytes, new RowKeyComparisonFilter());
    } catch (IOException e) {
      throw new DeserializationException(e);
    }
  }
}
