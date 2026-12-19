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

import static org.apache.phoenix.filter.HintHooksPresentTest.hasHook;
import static org.apache.phoenix.filter.HintHooksPresentTest.isDefaultBuild;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.Test;

public class FilterHintsTest {
  private static final Cell ARG = cell("arg");
  private static final Cell HINT = cell("hint");

  private interface Hook {
    Cell run() throws IOException;
  }

  private static Cell cell(String row) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("f"), Bytes.toBytes("q"), 1L,
      Bytes.toBytes("v"));
  }

  private static Throwable thrownBy(Hook hook) {
    try {
      hook.run();
    } catch (Throwable t) {
      return t;
    }
    throw new AssertionError("hook did not throw");
  }

  private static void assertBothHooksRethrow(Throwable thrown) {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.toThrow = thrown;
    assertSame(thrown, thrownBy(() -> FilterHints.skipHint(stub, ARG)));
    assertSame(thrown, thrownBy(() -> FilterHints.hintForRejectedRow(stub, ARG)));
  }

  @Test
  public void supportedMatchesFilterApi() {
    boolean expected =
      hasHook(Filter.class, "getSkipHint") && hasHook(Filter.class, "getHintForRejectedRow")
        && hasHook(FilterList.class, "getHintForRejectedRow");
    assertEquals(expected, FilterHints.SUPPORTED);
  }

  @Test
  public void supportedOnDefaultBuild() {
    assumeTrue(isDefaultBuild());
    assertTrue(FilterHints.SUPPORTED);
  }

  @Test
  public void forwardsSkipHint() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.skipHint = HINT;
    assertSame(HINT, FilterHints.skipHint(stub, ARG));
    assertSame(ARG, stub.lastSkipArg);
  }

  @Test
  public void forwardsRejectedRowHint() throws IOException {
    assumeTrue(FilterHints.SUPPORTED);
    HintStubFilter stub = new HintStubFilter();
    stub.rejectedHint = HINT;
    assertSame(HINT, FilterHints.hintForRejectedRow(stub, ARG));
    assertSame(ARG, stub.lastRejectedArg);
  }

  @Test
  public void nullFilterReturnsNull() throws IOException {
    assertNull(FilterHints.skipHint(null, ARG));
    assertNull(FilterHints.hintForRejectedRow(null, ARG));
  }

  @Test
  public void nullHandleReturnsNull() throws IOException {
    assertNull(FilterHints.call(null, new HintStubFilter(), ARG));
  }

  @Test
  public void passesIOException() {
    assertBothHooksRethrow(new IOException("io"));
  }

  @Test
  public void passesRuntimeException() {
    assertBothHooksRethrow(new IllegalStateException("runtime"));
  }

  @Test
  public void passesError() {
    assertBothHooksRethrow(new StackOverflowError("error"));
  }

  @Test
  public void wrapsCheckedThrowable() {
    assumeTrue(FilterHints.SUPPORTED);
    Exception checked = new Exception("checked");
    HintStubFilter stub = new HintStubFilter();
    stub.toThrow = checked;
    Throwable fromSkip = thrownBy(() -> FilterHints.skipHint(stub, ARG));
    Throwable fromRejected = thrownBy(() -> FilterHints.hintForRejectedRow(stub, ARG));
    assertTrue(fromSkip instanceof IOException);
    assertTrue(fromRejected instanceof IOException);
    assertSame(checked, fromSkip.getCause());
    assertSame(checked, fromRejected.getCause());
  }
}
