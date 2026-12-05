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
package org.apache.phoenix.end2end.index;

import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.Properties;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.util.PropertiesUtil;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runners.Parameterized.Parameters;

@Category(ParallelStatsDisabledTest.class)
public class GlobalMutableTxIndexIT extends BaseIndexIT {

  public GlobalMutableTxIndexIT(String transactionProvider, boolean columnEncoded) {
    super(false, false, true, transactionProvider, columnEncoded);
  }

  // name is used by failsafe as file name in reports
  @Parameters(name = "GlobalMutableTxIndexIT_transactionProvider={0},columnEncoded={1}")
  public static synchronized Collection<Object[]> data() {
    return Arrays.asList(new Object[][] {
      // OMID does not support local indexes or column encoding
      { "OMID", false }, });
  }

  /**
   * The index build for a transactional table and the index maintenance compile the stored index
   * expression separately. Both must give the same value for a string literal with a backslash.
   */
  @Test
  public void testFunctionalIndexBackslashLiteralBuildAndMaintenance() throws Exception {
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    String tableName = generateUniqueName();
    String indexName = generateUniqueName();
    try (Connection conn = DriverManager.getConnection(getUrl(), props)) {
      conn.setAutoCommit(false);
      conn.createStatement()
        .execute("CREATE TABLE " + tableName + " (k VARCHAR NOT NULL PRIMARY KEY, v VARCHAR)"
          + " COLUMN_ENCODED_BYTES=0, TRANSACTIONAL=true, TRANSACTION_PROVIDER='OMID'");
      PreparedStatement upsert = conn.prepareStatement("UPSERT INTO " + tableName + " VALUES(?,?)");
      // The index build reads these rows.
      upsert.setString(1, "k1");
      upsert.setString(2, "a1b2");
      upsert.execute();
      upsert.setString(1, "k2");
      upsert.setString(2, "x\\d");
      upsert.execute();
      conn.commit();

      // The SQL literal '\\d' gives the regular expression \d, which matches one digit.
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " ON " + tableName + " (REGEXP_REPLACE(v, '\\\\d', 'X'))");

      // Index maintenance writes the index rows for these rows.
      upsert.setString(1, "k3");
      upsert.setString(2, "c3");
      upsert.execute();
      upsert.setString(1, "k4");
      upsert.setString(2, "y\\d");
      upsert.execute();
      conn.commit();

      ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM " + indexName);
      assertTrue(rs.next());
      assertEquals("aXbX", rs.getString(1));
      assertEquals("k1", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("cX", rs.getString(1));
      assertEquals("k3", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("x\\d", rs.getString(1));
      assertEquals("k2", rs.getString(2));
      assertTrue(rs.next());
      assertEquals("y\\d", rs.getString(1));
      assertEquals("k4", rs.getString(2));
      assertFalse(rs.next());
    }
  }

}
