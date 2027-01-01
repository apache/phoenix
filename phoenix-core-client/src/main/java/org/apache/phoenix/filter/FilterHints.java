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

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;

import org.apache.phoenix.thirdparty.com.google.common.annotations.VisibleForTesting;

/**
 * Calls the HBASE-29974 seek-hint hooks by reflection, so Phoenix still builds and runs on HBase
 * versions that lack them.
 */
final class FilterHints {
  private static final MethodHandle SKIP_HINT = find("getSkipHint");
  private static final MethodHandle REJECTED_ROW_HINT = find("getHintForRejectedRow");
  // Both hooks exist (HBASE-29974) and FilterList passes them on (HBASE-30150).
  static final boolean SUPPORTED =
    SKIP_HINT != null && REJECTED_ROW_HINT != null && filterListPassesHints();

  private FilterHints() {
  }

  static Cell skipHint(Filter f, Cell c) throws IOException {
    return call(SKIP_HINT, f, c);
  }

  static Cell hintForRejectedRow(Filter f, Cell c) throws IOException {
    return call(REJECTED_ROW_HINT, f, c);
  }

  @VisibleForTesting
  static Cell call(MethodHandle hook, Filter filter, Cell cell) throws IOException {
    if (hook == null || filter == null) {
      return null;
    }
    try {
      return (Cell) hook.invokeExact(filter, cell);
    } catch (IOException | RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IOException(t);
    }
  }

  private static MethodHandle find(String name) {
    try {
      return MethodHandles.publicLookup().findVirtual(Filter.class, name,
        MethodType.methodType(Cell.class, Cell.class));
    } catch (ReflectiveOperationException e) {
      return null; // older HBase: no hook, behave as today
    }
  }

  private static boolean filterListPassesHints() {
    try {
      FilterList.class.getDeclaredMethod("getHintForRejectedRow", Cell.class);
      return true;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }
}
