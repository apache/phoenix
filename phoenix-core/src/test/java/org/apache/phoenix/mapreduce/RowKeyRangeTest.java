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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class RowKeyRangeTest {

  private static RowKeyRange range(String start, String end) {
    return RowKeyRange.of(Bytes.toBytes(start), Bytes.toBytes(end));
  }

  @Test
  public void testRangeStartingAfterItsEndIsRejected() {
    try {
      range("b", "a");
      fail("A range must not start after it ends");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("after"));
    }
    assertTrue("Start equal to end is a single key", range("a", "a").isPoint());
    assertFalse(range("a", "b").isPoint());
  }

  @Test
  public void testContainsIsInclusiveAtBothEnds() {
    RowKeyRange outer = range("b", "f");

    assertTrue(outer.contains(outer));
    assertTrue(outer.contains(range("b", "c")));
    assertTrue(outer.contains(range("e", "f")));
    assertTrue(outer.contains(RowKeyRange.point(Bytes.toBytes("d"))));
    assertFalse("A range reaching below the start is not contained",
      outer.contains(range("a", "c")));
    assertFalse("A range reaching past the end is not contained", outer.contains(range("e", "g")));
    assertFalse("\\x00 after the end is a different row",
      outer.contains(RowKeyRange.point(Bytes.add(Bytes.toBytes("f"), new byte[] { 0 }))));
  }

  @Test
  public void testEqualityComparesBytesNotArrayIdentity() {
    assertEquals(range("a", "c"), range("a", "c"));
    assertEquals(range("a", "c").hashCode(), range("a", "c").hashCode());
    assertNotEquals(range("a", "c"), range("a", "d"));
    assertNotEquals(range("a", "c"), range("b", "c"));
  }
}
