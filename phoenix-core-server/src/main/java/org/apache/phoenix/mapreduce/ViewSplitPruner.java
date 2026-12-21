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

import java.util.List;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.schema.PColumn;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.IndexUtil;

/**
 * Tells whether a key range of a multi-tenant table can hold rows of a global view whose constants
 * are on the PK columns after the tenant column. Such a view matches no key prefix, so its scans
 * cover the whole table, but a range whose start and stop keys share a tenant ID can only hold the
 * view's rows of that tenant.
 */
public final class ViewSplitPruner {

  private final int tenantLength;
  private final byte[] viewKeyPrefix;

  private ViewSplitPruner(int tenantLength, byte[] viewKeyPrefix) {
    this.tenantLength = tenantLength;
    this.viewKeyPrefix = viewKeyPrefix;
  }

  /**
   * Returns a pruner for the given table, or null if its key ranges cannot be pruned: not a view of
   * a multi-tenant, unsalted table with a fixed width tenant column, or no view constant on the ASC
   * PK column after the tenant column.
   */
  public static ViewSplitPruner create(PTable table) {
    if (
      table.getType() != PTableType.VIEW || !table.isMultiTenant() || table.getBucketNum() != null
    ) {
      return null;
    }
    List<PColumn> pkColumns = table.getPKColumns();
    PColumn tenantColumn = pkColumns.get(0);
    if (!tenantColumn.getDataType().isFixedWidth() || tenantColumn.getViewConstant() != null) {
      return null;
    }
    // The view constants of the PK columns after the tenant column, up to the first column without
    // one or a DESC column (auto partition constants are stored ASC regardless of sort order). A
    // variable width or short value ends the prefix, as its separator or padding is not appended.
    byte[] prefix = ByteUtil.EMPTY_BYTE_ARRAY;
    ImmutableBytesWritable ptr = new ImmutableBytesWritable();
    for (int i = 1; i < pkColumns.size(); i++) {
      PColumn column = pkColumns.get(i);
      if (column.getSortOrder() == SortOrder.DESC || !IndexUtil.getViewConstantValue(column, ptr)) {
        break;
      }
      prefix = ByteUtil.concat(prefix, ptr.copyBytes());
      if (
        !column.getDataType().isFixedWidth()
          || ptr.getLength() != table.getRowKeySchema().getField(i).getByteSize()
      ) {
        break;
      }
    }
    if (prefix.length == 0) {
      return null;
    }
    return new ViewSplitPruner(table.getRowKeySchema().getField(0).getByteSize(), prefix);
  }

  /**
   * Returns false only if no row of the view can be in [startKey, stopKey).
   */
  public boolean canHold(byte[] startKey, byte[] stopKey) {
    if (
      startKey.length < tenantLength || stopKey.length < tenantLength
        || Bytes.compareTo(startKey, 0, tenantLength, stopKey, 0, tenantLength) != 0
    ) {
      return true;
    }
    byte[] lower = ByteUtil.concat(Bytes.copy(startKey, 0, tenantLength), viewKeyPrefix);
    byte[] upper = ByteUtil.nextKey(lower);
    return Bytes.compareTo(lower, stopKey) < 0
      && (upper == null || Bytes.compareTo(upper, startKey) > 0);
  }
}
