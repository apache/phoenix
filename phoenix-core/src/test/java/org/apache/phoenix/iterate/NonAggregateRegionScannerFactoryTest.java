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

import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class NonAggregateRegionScannerFactoryTest {

  @Test
  public void testDummyRowKey() {
    byte[] start = Bytes.toBytes("s");
    byte[] startPlusZero = Bytes.toBytesBinary("s\\x00");
    assertArrayEquals(start, dummyRowKey(startPlusZero, true));
    assertArrayEquals(startPlusZero, dummyRowKey(Bytes.toBytesBinary("s\\x00\\x00"), true));
    assertArrayEquals(start, dummyRowKey(start, true));
    // An original start may end in 0x00 itself
    assertArrayEquals(startPlusZero, dummyRowKey(startPlusZero, false));
    assertArrayEquals(Bytes.toBytesBinary("\\x00"),
      dummyRowKey(Bytes.toBytesBinary("\\x00"), true));
    assertArrayEquals(new byte[0], dummyRowKey(new byte[0], true));
    assertArrayEquals(Bytes.toBytesBinary("s\\x01"),
      dummyRowKey(Bytes.toBytesBinary("s\\x01"), true));
  }
}
