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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class PagingFilterTest {
  private static final Cell ARG = cell("arg");
  private static final Cell HINT = cell("hint");
  private static final Cell ROW_CELL = cell("row1");

  private static Cell cell(String row) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("f"), Bytes.toBytes("q"), 1L,
      Bytes.toBytes("v"));
  }

  @Test
  public void forwardsSkipHint() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = HINT;
    assertSame(HINT, new PagingFilter(stub, 1000).getSkipHint(ARG));
    assertSame(ARG, stub.lastSkipArg);
  }

  @Test
  public void forwardsRejectedRowHint() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.rejectedHint = HINT;
    assertSame(HINT, new PagingFilter(stub, 1000).getHintForRejectedRow(ARG));
    assertSame(ARG, stub.lastRejectedArg);
  }

  @Test
  public void nullDelegateReturnsNull() throws IOException {
    PagingFilter paging = new PagingFilter(null, 1000);
    assertNull(paging.getSkipHint(ARG));
    assertNull(paging.getHintForRejectedRow(ARG));
  }

  @Test
  public void hooksKeepPagingState() throws IOException {
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = HINT;
    stub.rejectedHint = HINT;
    PagingFilter paging = new PagingFilter(stub, 0);
    paging.init();
    paging.filterRowKey(ROW_CELL);
    paging.getSkipHint(ARG);
    paging.getHintForRejectedRow(ARG);
    assertFalse(paging.isStopped());
    assertArrayEquals(Bytes.toBytes("row1"), paging.getCurrentRowKeyToBeExcluded());
  }

  @Test
  public void delegateSwapKeepsReversed() {
    PagingFilter paging = new PagingFilter(new HintStubFilter(), 1000);
    paging.setReversed(true);
    HintStubFilter next = new HintStubFilter();
    paging.setDelegateFilter(next);
    assertTrue(next.isReversed());
    paging.setDelegateFilter(null);
    assertTrue(paging.isReversed());
    paging.setReversed(false);
    HintStubFilter last = new HintStubFilter();
    last.setReversed(true);
    paging.setDelegateFilter(last);
    assertFalse(last.isReversed());
  }
}
