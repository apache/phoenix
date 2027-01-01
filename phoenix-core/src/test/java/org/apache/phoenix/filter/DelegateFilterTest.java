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

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class DelegateFilterTest {
  private static final Cell ARG = cell("arg");
  private static final Cell HINT = cell("hint");

  private static Cell cell(String row) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("f"), Bytes.toBytes("q"), 1L,
      Bytes.toBytes("v"));
  }

  @Test
  public void forwardsHooks() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = HINT;
    stub.rejectedHint = HINT;
    DelegateFilter filter = new DelegateFilter(stub);
    assertSame(HINT, filter.getSkipHint(ARG));
    assertSame(ARG, stub.lastSkipArg);
    assertSame(HINT, filter.getHintForRejectedRow(ARG));
    assertSame(ARG, stub.lastRejectedArg);
  }

  @Test
  public void nullDelegateReturnsNull() throws IOException {
    DelegateFilter filter = new DelegateFilter(null);
    assertNull(filter.getSkipHint(ARG));
    assertNull(filter.getHintForRejectedRow(ARG));
  }
}
