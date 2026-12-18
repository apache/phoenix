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

import java.util.Arrays;
import org.apache.hadoop.hbase.util.Bytes;

/**
 * A closed range of row keys, {@code [start, end]}, inclusive at both ends like a chunk. A single
 * row key K is the range [K, K]. Keys compare as unsigned bytes, the order HBase stores rows in.
 */
final class RowKeyRange {

  private final byte[] start;
  private final byte[] end;

  private RowKeyRange(byte[] start, byte[] end) {
    this.start = start;
    this.end = end;
  }

  /**
   * @throws IllegalArgumentException if {@code start} is after {@code end}
   */
  static RowKeyRange of(byte[] start, byte[] end) {
    if (Bytes.compareTo(start, end) > 0) {
      throw new IllegalArgumentException(String.format("range start %s is after its end %s",
        Bytes.toStringBinary(start), Bytes.toStringBinary(end)));
    }
    return new RowKeyRange(start, end);
  }

  static RowKeyRange point(byte[] key) {
    return new RowKeyRange(key, key);
  }

  byte[] getStart() {
    return start;
  }

  byte[] getEnd() {
    return end;
  }

  boolean isPoint() {
    return Bytes.equals(start, end);
  }

  /** True if every key of {@code other} is also in this range. */
  boolean contains(RowKeyRange other) {
    return Bytes.compareTo(start, other.start) <= 0 && Bytes.compareTo(other.end, end) <= 0;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    RowKeyRange that = (RowKeyRange) o;
    return Arrays.equals(start, that.start) && Arrays.equals(end, that.end);
  }

  @Override
  public int hashCode() {
    return 31 * Arrays.hashCode(start) + Arrays.hashCode(end);
  }

  @Override
  public String toString() {
    return "[" + Bytes.toStringBinary(start) + ", " + Bytes.toStringBinary(end) + "]";
  }
}
