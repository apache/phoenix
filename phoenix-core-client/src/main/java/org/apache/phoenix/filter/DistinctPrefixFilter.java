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
import java.io.EOFException;
import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValueUtil;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.filter.FilterBase;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Writables;
import org.apache.hadoop.io.Writable;
import org.apache.phoenix.schema.RowKeySchema;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.ValueSchema.Field;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.ScanUtil;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

public class DistinctPrefixFilter extends FilterBase implements Writable {
  private static byte VERSION = 1;

  private int offset;
  private RowKeySchema schema;
  private int prefixLength;
  private boolean filterAll = false;
  private int lastPosition;
  private final ImmutableBytesWritable lastKey =
    new ImmutableBytesWritable(ByteUtil.EMPTY_BYTE_ARRAY, -1, -1);
  private byte[] emptyCF;
  private byte[] emptyCQ;
  private transient boolean useRowHints = FilterHints.SUPPORTED;
  private transient boolean rowIncluded;
  // scratch pointer, one filter per scan
  private final transient ImmutableBytesWritable prefixPtr = new ImmutableBytesWritable();

  public DistinctPrefixFilter() {
  }

  public DistinctPrefixFilter(RowKeySchema schema, int prefixLength) {
    this.schema = schema;
    this.prefixLength = prefixLength;
    this.emptyCF = null;
    this.emptyCQ = null;
  }

  public DistinctPrefixFilter(RowKeySchema schema, int prefixLength, byte[] emptyCF,
    byte[] emptyCQ) {
    this(schema, prefixLength);
    this.emptyCF = emptyCF;
    this.emptyCQ = emptyCQ;
  }

  public void setOffset(int offset) {
    this.offset = offset;
  }

  @VisibleForTesting
  void setUseRowHints(boolean useRowHints) {
    this.useRowHints = useRowHints;
  }

  // This is used when the DistinctPrefixFilter is present on a scan on an uncovered index
  public void reinitialize() {
    lastKey.set(ByteUtil.EMPTY_BYTE_ARRAY, -1, -1);
    lastPosition = -1;
    filterAll = false;
    rowIncluded = false;
  }

  // lastKey spans rows, so only the per-row flag is cleared
  @Override
  public void reset() {
    rowIncluded = false;
  }

  // Rejects a row whose prefix was already returned, without reading its cells
  @Override
  public boolean filterRowKey(Cell cell) throws IOException {
    if (!useRowHints || rowIncluded) {
      return false;
    }
    computePrefix(cell, prefixPtr);
    return matchesLastKey(prefixPtr);
  }

  // No @Override: older HBase has no such hook
  public Cell getHintForRejectedRow(Cell firstRowCell) throws IOException {
    return getNextCellHint(firstRowCell);
  }

  // No @Override for HBase 3 compatibility
  public ReturnCode filterKeyValue(Cell v) throws IOException {
    return filterCell(v);
  }

  @Override
  public ReturnCode filterCell(Cell v) throws IOException {
    if (emptyCF != null && emptyCQ != null && !ScanUtil.isEmptyColumn(v, emptyCF, emptyCQ)) {
      // wait for the empty column
      return ReturnCode.NEXT_COL;
    }
    int position = computePrefix(v, prefixPtr);

    // now check whether we have seen this prefix before
    if (!matchesLastKey(prefixPtr)) {
      // if we haven't seen this prefix, include the row and remember this prefix
      lastKey.set(prefixPtr.get(), prefixPtr.getOffset(), prefixPtr.getLength());
      lastPosition = position - 1;
      rowIncluded = true;
      return ReturnCode.INCLUDE;
    }
    // we've seen this prefix already, seek to the next
    return ReturnCode.SEEK_NEXT_USING_HINT;
  }

  // Fills ptr with the row's prefix; the return value feeds lastPosition
  private int computePrefix(Cell cell, ImmutableBytesWritable ptr) {
    int maxOffset = schema.iterator(cell.getRowArray(), cell.getRowOffset() + offset,
      cell.getRowLength() - offset, ptr);
    return schema.next(ptr, 0, maxOffset, prefixLength - 1);
  }

  private boolean matchesLastKey(ImmutableBytesWritable ptr) {
    return lastKey.getLength() == ptr.getLength() && Bytes.equals(ptr.get(), ptr.getOffset(),
      ptr.getLength(), lastKey.get(), lastKey.getOffset(), ptr.getLength());
  }

  @Override
  public Cell getNextCellHint(Cell v) throws IOException {
    Field field = schema.getField(prefixLength - 1);
    PDataType<?> type = field.getDataType();

    ImmutableBytesWritable tmp;
    // In the following we make sure we copy the key at most once
    // Either because we have an offset, or when needed for nextKey
    if (offset > 0) {
      // make space to copy the missing offset, also 0-pad here if needed
      // (since we're making a copy anyway)
      // We need to pad all null columns, otherwise we'll potentially
      // skip rows.
      byte[] tmpKey = new byte[offset + lastKey.getLength()
        + (reversed || type.isFixedWidth() || field.getSortOrder() == SortOrder.DESC ? 0 : 1)
        + (prefixLength - 1 - lastPosition)];
      System.arraycopy(v.getRowArray(), v.getRowOffset(), tmpKey, 0, offset);
      System.arraycopy(lastKey.get(), lastKey.getOffset(), tmpKey, offset, lastKey.getLength());
      tmp = new ImmutableBytesWritable(tmpKey);
      if (!reversed) {
        // calculate the next key, the above already 0-padded if needed
        if (!ByteUtil.nextKey(tmp.get(), tmp.getOffset(), tmp.getLength())) {
          filterAll = true;
        }
      }
    } else {
      if (reversed) {
        // simply seek right before the first occurrence of the row
        tmp = lastKey;
      } else {
        if (type.isFixedWidth()) {
          // copy the bytes, since nextKey will modify in place
          tmp = new ImmutableBytesWritable(lastKey.copyBytes());
        } else {
          // pad with a 0x00 byte (makes a copy)
          tmp = new ImmutableBytesWritable(lastKey);
          ByteUtil.nullPad(tmp, tmp.getLength() + prefixLength - lastPosition);
          // Trim back length if:
          // 1) field is descending since the separator byte if 0xFF
          // 2) last key has trailing null
          // Otherwise, in both cases we'd potentially be seeking to a row before
          // our current key.
          if (field.getSortOrder() == SortOrder.DESC || prefixLength - lastPosition > 1) {
            tmp.set(tmp.get(), tmp.getOffset(), tmp.getLength() - 1);
          }
        }
        // calculate the next key
        if (!ByteUtil.nextKey(tmp.get(), tmp.getOffset(), tmp.getLength())) {
          filterAll = true;
        }
      }
    }
    return KeyValueUtil.createFirstOnRow(tmp.get(), tmp.getOffset(), tmp.getLength(), null, 0, 0,
      null, 0, 0);
  }

  @Override
  public boolean filterAllRemaining() throws IOException {
    return filterAll;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeByte(VERSION);
    schema.write(out);
    out.writeInt(prefixLength);
    if (emptyCF != null && emptyCQ != null) {
      out.writeInt(emptyCF.length);
      out.write(emptyCF);
      out.writeInt(emptyCQ.length);
      out.write(emptyCQ);
    }
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    in.readByte(); // ignore
    schema = new RowKeySchema();
    schema.readFields(in);
    prefixLength = in.readInt();
    try {
      int length = in.readInt();
      emptyCF = new byte[length];
      in.readFully(emptyCF, 0, length);
      length = in.readInt();
      emptyCQ = new byte[length];
      in.readFully(emptyCQ, 0, length);
    } catch (EOFException e) {
      // Older client doesn't send empty column information
      emptyCF = null;
      emptyCQ = null;
    }
  }

  @Override
  public byte[] toByteArray() throws IOException {
    return Writables.getBytes(this);
  }

  public static DistinctPrefixFilter parseFrom(final byte[] pbBytes)
    throws DeserializationException {
    try {
      return (DistinctPrefixFilter) Writables.getWritable(pbBytes, new DistinctPrefixFilter());
    } catch (IOException e) {
      throw new DeserializationException(e);
    }
  }
}
