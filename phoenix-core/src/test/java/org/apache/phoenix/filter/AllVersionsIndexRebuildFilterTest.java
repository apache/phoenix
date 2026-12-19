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
import static org.junit.Assert.assertSame;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.filter.Filter.ReturnCode;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class AllVersionsIndexRebuildFilterTest {
  private static final Cell ARG = cell("arg");
  private static final Cell HINT = cell("hint");

  private static Cell cell(String row) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("f"), Bytes.toBytes("q"), 1L,
      Bytes.toBytes("v"));
  }

  @Test
  public void keepsAllVersions() throws IOException {
    HintStubFilter stub = new HintStubFilter();
    AllVersionsIndexRebuildFilter filter = new AllVersionsIndexRebuildFilter(stub);
    stub.code = ReturnCode.INCLUDE_AND_NEXT_COL;
    assertEquals(ReturnCode.INCLUDE, filter.filterCell(ARG));
    stub.code = ReturnCode.NEXT_COL;
    assertEquals(ReturnCode.NEXT_COL, filter.filterCell(ARG));
  }

  @Test
  public void forwardsHooks() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = HINT;
    stub.rejectedHint = HINT;
    AllVersionsIndexRebuildFilter filter = new AllVersionsIndexRebuildFilter(stub);
    assertSame(HINT, filter.getSkipHint(ARG));
    assertSame(HINT, filter.getHintForRejectedRow(ARG));
  }
}
