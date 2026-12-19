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

import static org.junit.Assert.assertTrue;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.util.VersionInfo;
import org.junit.Assume;
import org.junit.Test;

/**
 * Checks that the default HBase has the HBASE-29974 seek-hint hooks. Reflection keeps this
 * compiling on older HBase profiles, where the test is skipped.
 */
public class HintHooksPresentTest {

  /** True only for the default 2.5 / 2.6 build, which ships the hooks. */
  static boolean isDefaultBuild() {
    String profile = System.getProperty("hbase.profile");
    boolean defaultProfile = profile == null || "2.5".equals(profile) || "2.6".equals(profile);
    return defaultProfile && System.getProperty("hbase.version") == null;
  }

  static boolean hasHook(Class<?> c, String method) {
    try {
      c.getDeclaredMethod(method, Cell.class);
      return true;
    } catch (NoSuchMethodException e) {
      return false;
    }
  }

  @Test
  public void defaultBuildHasHooks() {
    Assume.assumeTrue(isDefaultBuild());
    String v = "HBase " + VersionInfo.getVersion() + ": ";
    assertTrue(v + "Filter.getSkipHint(Cell) missing", hasHook(Filter.class, "getSkipHint"));
    assertTrue(v + "Filter.getHintForRejectedRow(Cell) missing",
      hasHook(Filter.class, "getHintForRejectedRow"));
    assertTrue(v + "FilterList.getHintForRejectedRow(Cell) missing",
      hasHook(FilterList.class, "getHintForRejectedRow"));
  }
}
