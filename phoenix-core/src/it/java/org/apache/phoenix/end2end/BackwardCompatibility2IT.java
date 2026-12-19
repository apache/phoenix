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

import static org.apache.phoenix.end2end.BackwardCompatibilityTestUtil.computeClientVersions;

import java.util.Collection;
import org.apache.phoenix.end2end.BackwardCompatibilityTestUtil.MavenCoordinates;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Runs the tests of BackwardCompatibilityIT with the other half of the compatible client versions.
 * The split keeps each test class within the fork timeout.
 */
@RunWith(Parameterized.class)
@Category(NeedsOwnMiniClusterTest.class)
public class BackwardCompatibility2IT extends BackwardCompatibilityIT {

  public BackwardCompatibility2IT(MavenCoordinates compatibleClientVersion) {
    super(compatibleClientVersion);
  }

  @Parameters(name = "BackwardCompatibility2IT_compatibleClientVersion={0}")
  public static synchronized Collection<MavenCoordinates> data() throws Exception {
    return computeClientVersions(1, 2);
  }
}
