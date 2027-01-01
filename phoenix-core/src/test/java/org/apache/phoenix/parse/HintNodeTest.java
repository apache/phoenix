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
package org.apache.phoenix.parse;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.apache.phoenix.parse.HintNode.Hint;
import org.junit.Test;

public class HintNodeTest {

  @Test
  public void testLooseDistinctPrefixHintsAreParsed() {
    HintNode hints = new HintNode("LOOSE_DISTINCT_PREFIX NO_LOOSE_DISTINCT_PREFIX");

    assertTrue(hints.hasHint(Hint.LOOSE_DISTINCT_PREFIX));
    assertTrue(hints.hasHint(Hint.NO_LOOSE_DISTINCT_PREFIX));
  }

  @Test
  public void testLooseDistinctPrefixHintsAreCaseInsensitive() {
    HintNode hints = new HintNode("loose_distinct_prefix no_loose_distinct_prefix");

    assertTrue(hints.hasHint(Hint.LOOSE_DISTINCT_PREFIX));
    assertTrue(hints.hasHint(Hint.NO_LOOSE_DISTINCT_PREFIX));
  }

  @Test
  public void testLooseDistinctPrefixHintsArePreservedInHintText() {
    HintNode hints = new HintNode("LOOSE_DISTINCT_PREFIX NO_LOOSE_DISTINCT_PREFIX");
    HintNode reparsed = new HintNode(hints.toString());

    assertTrue(reparsed.hasHint(Hint.LOOSE_DISTINCT_PREFIX));
    assertTrue(reparsed.hasHint(Hint.NO_LOOSE_DISTINCT_PREFIX));
  }

  @Test
  public void testLooseDistinctPrefixHintsCanBeCombinedWithExistingHints() {
    HintNode hints =
      new HintNode("NO_INDEX LOOSE_DISTINCT_PREFIX NO_LOOSE_DISTINCT_PREFIX RANGE_SCAN");

    assertTrue(hints.hasHint(Hint.NO_INDEX));
    assertTrue(hints.hasHint(Hint.LOOSE_DISTINCT_PREFIX));
    assertTrue(hints.hasHint(Hint.NO_LOOSE_DISTINCT_PREFIX));
    assertTrue(hints.hasHint(Hint.RANGE_SCAN));
  }

  @Test
  public void testUnknownHintIsIgnored() {
    HintNode hints = new HintNode("UNKNOWN_LOOSE_HINT LOOSE_DISTINCT_PREFIX");

    assertTrue(hints.hasHint(Hint.LOOSE_DISTINCT_PREFIX));
    assertFalse(hints.toString().contains("UNKNOWN_LOOSE_HINT"));
  }
}
