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
package org.apache.phoenix.iterate;

import static org.apache.phoenix.iterate.NonAggregateRegionScannerFactory.dummyRowKey;
import static org.junit.Assert.assertArrayEquals;

import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class NonAggregateRegionScannerFactoryTest {

  private static Scan inclusive(byte[] start) {
    return new Scan().withStartRow(start, true);
  }

  private static Scan exclusive(byte[] start) {
    return new Scan().withStartRow(start, false);
  }

  @Test
  public void testDummyRowKey() {
    byte[] start = Bytes.toBytes("s");
    byte[] startPlusZero = Bytes.toBytesBinary("s\\x00");
    byte[] startPlusTwoZeros = Bytes.toBytesBinary("s\\x00\\x00");
    // Sync client: inclusive restart at key + 0x00 pad
    assertArrayEquals(start, dummyRowKey(inclusive(startPlusZero), startPlusZero, true));
    assertArrayEquals(startPlusZero,
      dummyRowKey(inclusive(startPlusTwoZeros), startPlusTwoZeros, true));
    assertArrayEquals(start, dummyRowKey(inclusive(start), start, true));
    // An original start may end in 0x00 itself
    assertArrayEquals(startPlusZero, dummyRowKey(inclusive(startPlusZero), startPlusZero, false));
    byte[] zero = Bytes.toBytesBinary("\\x00");
    assertArrayEquals(zero, dummyRowKey(inclusive(zero), zero, true));
    assertArrayEquals(new byte[0], dummyRowKey(inclusive(new byte[0]), new byte[0], true));
    byte[] startPlusOne = Bytes.toBytesBinary("s\\x01");
    assertArrayEquals(startPlusOne, dummyRowKey(inclusive(startPlusOne), startPlusOne, true));
  }

  @Test
  public void testDummyRowKeyAsyncRestart() {
    // Async client: exclusive restart at the key itself, whose trailing 0x00 is real
    byte[] startPlusZero = Bytes.toBytesBinary("s\\x00");
    assertArrayEquals(startPlusZero, dummyRowKey(exclusive(startPlusZero), startPlusZero, true));
  }
}
