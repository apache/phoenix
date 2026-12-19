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
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.filter.FilterBase;

/** Filter whose seek-hint hooks record their argument and return or throw a stubbed result. */
class HintStubFilter extends FilterBase {
  Cell skipHint;
  Cell rejectedHint;
  Throwable toThrow;
  ReturnCode code = ReturnCode.INCLUDE;
  Cell lastSkipArg;
  Cell lastRejectedArg;

  // No @Override: the hooks do not exist on the older HBase profiles.
  public Cell getSkipHint(Cell skipped) throws IOException {
    lastSkipArg = skipped;
    throwIfSet();
    return skipHint;
  }

  public Cell getHintForRejectedRow(Cell firstRowCell) throws IOException {
    lastRejectedArg = firstRowCell;
    throwIfSet();
    return rejectedHint;
  }

  @Override
  public ReturnCode filterCell(Cell c) {
    return code;
  }

  private void throwIfSet() {
    if (toThrow != null) {
      HintStubFilter.<RuntimeException> sneakyThrow(toThrow);
    }
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable t) throws T {
    throw (T) t;
  }
}
