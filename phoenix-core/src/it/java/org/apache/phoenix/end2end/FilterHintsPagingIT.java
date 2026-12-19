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
package org.apache.phoenix.end2end;

import static org.apache.phoenix.end2end.HintTestUtil.assertScnQuerySkips;
import static org.apache.phoenix.end2end.HintTestUtil.hooksSupported;
import static org.junit.Assert.assertTrue;

import java.util.Collections;
import java.util.Map;
import org.apache.phoenix.monitoring.MetricType;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.util.ReadOnlyProps;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/**
 * A skip must survive a page boundary. The server pages after every row, so each seek is followed
 * by a resume. Own cluster, since the page size cannot be set per connection.
 */
@Category(NeedsOwnMiniClusterTest.class)
public class FilterHintsPagingIT extends ParallelStatsDisabledIT {

  @BeforeClass
  public static synchronized void doSetup() throws Exception {
    setUpTestDriver(
      new ReadOnlyProps(Collections.singletonMap(QueryServices.PHOENIX_SERVER_PAGE_SIZE_MS, "0")));
  }

  @Before
  public void requireHooks() {
    Assume.assumeTrue(hooksSupported());
  }

  @Test
  public void testResumeAfterSeek() throws Exception {
    Map<MetricType, Long> metrics = assertScnQuerySkips(getUrl(), generateUniqueName());
    long rpcs = metrics.getOrDefault(MetricType.COUNT_RPC_CALLS, 0L);
    assertTrue("rpc calls " + rpcs + ": page size 0 did not apply", rpcs > 1);
  }
}
