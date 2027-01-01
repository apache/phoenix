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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.query.QueryConstants;
import org.junit.Test;

public class UnverifiedRowFilterTest {
  private static final byte[] ROW = Bytes.toBytes("r1");
  private static final byte[] CF = Bytes.toBytes("0");
  private static final byte[] EMPTY_CQ = Bytes.toBytes("_0");
  private static final Cell DATA =
    new KeyValue(ROW, CF, Bytes.toBytes("a"), 1L, Bytes.toBytes("v"));
  private static final Cell VERIFIED =
    new KeyValue(ROW, CF, EMPTY_CQ, 1L, QueryConstants.VERIFIED_BYTES);
  private static final Cell UNVERIFIED =
    new KeyValue(ROW, CF, EMPTY_CQ, 1L, QueryConstants.UNVERIFIED_BYTES);
  private static final Cell SKIP = new KeyValue(Bytes.toBytes("skip"), CF, EMPTY_CQ, 1L, ROW);
  private static final Cell REJECTED = new KeyValue(Bytes.toBytes("rej"), CF, EMPTY_CQ, 1L, ROW);

  private static UnverifiedRowFilter filterOver(HintStubFilter stub) {
    return new UnverifiedRowFilter(stub, CF, EMPTY_CQ);
  }

  @Test
  public void skipHintWaitsForVerifiedRow() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = SKIP;
    UnverifiedRowFilter filter = filterOver(stub);
    assertNull(filter.getSkipHint(DATA));
    filter.filterCell(DATA);
    assertNull(filter.getSkipHint(DATA));
    filter.filterCell(VERIFIED);
    assertSame(SKIP, filter.getSkipHint(DATA));
  }

  @Test
  public void resetClearsVerified() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = SKIP;
    UnverifiedRowFilter filter = filterOver(stub);
    filter.filterCell(VERIFIED);
    assertSame(SKIP, filter.getSkipHint(DATA));
    filter.reset();
    assertNull(filter.getSkipHint(DATA));
  }

  @Test
  public void noSkipHintForUnverifiedRow() throws IOException {
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = SKIP;
    UnverifiedRowFilter filter = filterOver(stub);
    assertEquals(ReturnCode.INCLUDE_AND_SEEK_NEXT_ROW, filter.filterCell(UNVERIFIED));
    assertNull(filter.getSkipHint(DATA));
  }

  @Test
  public void forwardsRejectedRowHint() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.rejectedHint = REJECTED;
    assertSame(REJECTED, filterOver(stub).getHintForRejectedRow(DATA));
    assertSame(DATA, stub.lastRejectedArg);
  }
}
