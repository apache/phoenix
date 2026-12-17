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
package org.apache.phoenix.mapreduce;

import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.BaseConnectionlessQueryTest;
import org.apache.phoenix.util.PropertiesUtil;
import org.junit.BeforeClass;
import org.junit.Test;

public class ViewSplitPrunerTest extends BaseConnectionlessQueryTest {

  private static final String T1 = "000000000000001";
  private static final String T2 = "000000000000002";

  @BeforeClass
  public static synchronized void createTables() throws Exception {
    try (Connection conn = connect()) {
      conn.createStatement()
        .execute("CREATE TABLE VSP_BASE (TENANT_ID CHAR(15) NOT NULL, PREFIX CHAR(3) NOT NULL, "
          + "VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX)) MULTI_TENANT=true");
      conn.createStatement()
        .execute("CREATE TABLE VSP_BASE2 (TENANT_ID CHAR(15) NOT NULL, P1 CHAR(3) NOT NULL, "
          + "P2 CHAR(2) NOT NULL, VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, P1, P2)) "
          + "MULTI_TENANT=true");
      conn.createStatement()
        .execute("CREATE TABLE VSP_VARCHAR (TENANT_ID CHAR(15) NOT NULL, P VARCHAR NOT NULL, "
          + "Q CHAR(1) NOT NULL, VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, P, Q)) "
          + "MULTI_TENANT=true");
      conn.createStatement()
        .execute("CREATE TABLE VSP_DESC (TENANT_ID CHAR(15) NOT NULL, PREFIX CHAR(3) NOT NULL, "
          + "VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX DESC)) MULTI_TENANT=true");
      conn.createStatement()
        .execute("CREATE TABLE VSP_SALTED (TENANT_ID CHAR(15) NOT NULL, PREFIX CHAR(3) NOT NULL, "
          + "VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX)) MULTI_TENANT=true, "
          + "SALT_BUCKETS=4");
      conn.createStatement()
        .execute("CREATE TABLE VSP_VARCHAR_TENANT (TENANT_ID VARCHAR NOT NULL, "
          + "PREFIX CHAR(3) NOT NULL, VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX)) "
          + "MULTI_TENANT=true");
      conn.createStatement()
        .execute("CREATE TABLE VSP_NOT_MT (TENANT_ID CHAR(15) NOT NULL, PREFIX CHAR(3) NOT NULL, "
          + "VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX))");
      createView(conn, "VSP_VIEW", "VSP_BASE", "PREFIX = 'abc'");
      createView(conn, "VSP_VIEW2", "VSP_BASE2", "P1 = 'abc' AND P2 = 'xy'");
      createView(conn, "VSP_GAP", "VSP_BASE2", "P2 = 'xy'");
      createView(conn, "VSP_TENANT", "VSP_BASE", "TENANT_ID = '" + T1 + "' AND PREFIX = 'abc'");
      createView(conn, "VSP_IN", "VSP_BASE", "PREFIX IN ('abc', 'abd')");
      createView(conn, "VSP_VIEW_DESC", "VSP_DESC", "PREFIX = 'abc'");
      createView(conn, "VSP_VIEW_SALTED", "VSP_SALTED", "PREFIX = 'abc'");
      createView(conn, "VSP_VIEW_VARCHAR_TENANT", "VSP_VARCHAR_TENANT", "PREFIX = 'abc'");
      createView(conn, "VSP_VIEW_NOT_MT", "VSP_NOT_MT", "PREFIX = 'abc'");
      conn.createStatement().execute(
        "CREATE VIEW VSP_VIEW_VARCHAR AS SELECT * FROM VSP_VARCHAR WHERE P = 'ab' AND Q = 'x'");
    }
  }

  @Test
  public void testNotPrunable() throws Exception {
    assertNull(pruner("VSP_BASE"));
    assertNull(pruner("VSP_GAP"));
    assertNull(pruner("VSP_TENANT"));
    assertNull(pruner("VSP_IN"));
    assertNull(pruner("VSP_VIEW_SALTED"));
    assertNull(pruner("VSP_VIEW_VARCHAR_TENANT"));
    assertNull(pruner("VSP_VIEW_NOT_MT"));
  }

  @Test
  public void testSameTenant() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW");
    assertTrue(pruner.canHold(key(T1, "aaa"), key(T1, "zzz")));
    assertTrue(pruner.canHold(key(T1, "abc"), key(T1, "abd")));
    assertTrue(pruner.canHold(key(T1, "abc\\x00"), key(T1, "abc\\x01")));
    assertTrue(pruner.canHold(key(T1, "abc\\xFF"), key(T1, "abd")));
    assertTrue(pruner.canHold(key(T1, ""), key(T1, "abc\\x00")));
    assertTrue(pruner.canHold(key(T1, "ab"), key(T1, "abd")));
    assertFalse(pruner.canHold(key(T1, "aaa"), key(T1, "abb")));
    // the stop key is exclusive
    assertFalse(pruner.canHold(key(T1, "aaa"), key(T1, "abc")));
    assertFalse(pruner.canHold(key(T1, ""), key(T1, "abc")));
    assertFalse(pruner.canHold(key(T1, "abd"), key(T1, "zzz")));
    assertFalse(pruner.canHold(key(T1, "abd\\x00"), key(T1, "abd\\x01")));
  }

  @Test
  public void testDifferentTenantsOrShortKeys() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW");
    assertTrue(pruner.canHold(key(T1, "zzz"), key(T2, "aaa")));
    assertTrue(pruner.canHold(new byte[0], key(T1, "aaa")));
    assertTrue(pruner.canHold(key(T1, "zzz"), new byte[0]));
    assertTrue(pruner.canHold(new byte[0], new byte[0]));
    // keys without a complete tenant ID
    assertTrue(pruner.canHold(Bytes.toBytes("0000000"), Bytes.toBytes("0000001")));
    assertTrue(pruner.canHold(Bytes.toBytes(T1.substring(0, 14)), key(T1, "aaa")));
  }

  @Test
  public void testMultipleConstants() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW2");
    assertTrue(pruner.canHold(key(T1, "abcxy"), key(T1, "abcxz")));
    assertFalse(pruner.canHold(key(T1, "abcaa"), key(T1, "abcxx")));
    assertFalse(pruner.canHold(key(T1, "abcxz"), key(T1, "abd")));
  }

  @Test
  public void testVariableWidthConstantEndsPrefix() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW_VARCHAR");
    assertNotNull(pruner);
    // rows are T + "ab" + separator + "x"; only "ab" is used
    assertTrue(pruner.canHold(key(T1, "ab\\x00x"), key(T1, "ab\\x00y")));
    assertTrue(pruner.canHold(key(T1, "ab\\x00y"), key(T1, "ab\\x00z")));
    assertFalse(pruner.canHold(key(T1, "ac"), key(T1, "zz")));
  }

  @Test
  public void testDescConstant() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW_DESC");
    // 'abc' DESC is stored inverted
    assertTrue(pruner.canHold(key(T1, "\\x9E\\x9D\\x9C"), key(T1, "\\x9E\\x9D\\x9D")));
    assertFalse(pruner.canHold(key(T1, "abc"), key(T1, "abd")));
  }

  /**
   * Compares canHold with an exact answer on chunks between sorted random keys made of a tenant ID,
   * one of several prefixes and a random suffix, plus short keys and adjacent tenant IDs.
   */
  @Test
  public void testRandomChunks() throws Exception {
    ViewSplitPruner pruner = pruner("VSP_VIEW");
    String[] prefixes = { "abc", "abb", "abd", "07t", "zzz", "ab", "a" };
    Random random = new Random(42);
    int prunable = 0;
    for (int trial = 0; trial < 20; trial++) {
      List<byte[]> tenants = new ArrayList<>();
      for (int i = 0; i < 1 + random.nextInt(50); i++) {
        byte[] tenant;
        if (i > 0 && random.nextInt(5) == 0) {
          tenant = tenants.get(i - 1).clone();
          tenant[14]++;
        } else {
          tenant = new byte[15];
          for (int j = 0; j < 15; j++) {
            tenant[j] = (byte) ('0' + random.nextInt(10));
          }
        }
        tenants.add(tenant);
      }
      TreeSet<byte[]> keys = new TreeSet<>(Bytes.BYTES_COMPARATOR);
      for (int i = 0; i < 500; i++) {
        byte[] tenant = tenants.get(random.nextInt(tenants.size()));
        byte[] suffix = new byte[random.nextInt(5)];
        random.nextBytes(suffix);
        switch (random.nextInt(4)) {
          case 0:
            keys.add(Bytes.copy(tenant, 0, 1 + random.nextInt(15)));
            break;
          default:
            keys.add(
              Bytes.add(tenant, Bytes.toBytes(prefixes[random.nextInt(prefixes.length)]), suffix));
        }
      }
      List<byte[]> boundaries = new ArrayList<>();
      boundaries.add(new byte[0]);
      boundaries.addAll(keys);
      boundaries.add(new byte[0]);
      for (int i = 0; i + 1 < boundaries.size(); i++) {
        byte[] start = boundaries.get(i);
        byte[] stop = boundaries.get(i + 1);
        boolean exact = exactCanHold(start, stop);
        boolean sameTenant =
          start.length >= 15 && stop.length >= 15 && Bytes.equals(start, 0, 15, stop, 0, 15);
        String range = Bytes.toStringBinary(start) + " ~ " + Bytes.toStringBinary(stop);
        if (exact) {
          assertTrue(range, pruner.canHold(start, stop));
        } else if (sameTenant) {
          assertFalse(range, pruner.canHold(start, stop));
          prunable++;
        }
      }
    }
    assertTrue(prunable > 0);
  }

  /** Whether some key starting with a 15 byte tenant ID and "abc" is in [start, stop). */
  private static boolean exactCanHold(byte[] start, byte[] stop) {
    byte[] prefix = Bytes.toBytes("abc");
    // the smallest such key not below start
    byte[] lowest;
    if (start.length < 15) {
      lowest = Bytes.add(Bytes.padTail(start, 15 - start.length), prefix);
    } else {
      byte[] tenant = Bytes.copy(start, 0, 15);
      int n = Math.min(3, start.length - 15);
      int cmp = Bytes.compareTo(start, 15, n, prefix, 0, n);
      if (cmp == 0 && n == 3) {
        lowest = start;
      } else if (cmp <= 0) {
        lowest = Bytes.add(tenant, prefix);
      } else {
        if (!incrementTenant(tenant)) {
          return false;
        }
        lowest = Bytes.add(tenant, prefix);
      }
    }
    return stop.length == 0 || Bytes.compareTo(lowest, stop) < 0;
  }

  private static boolean incrementTenant(byte[] tenant) {
    for (int j = tenant.length - 1; j >= 0; j--) {
      if (tenant[j] != (byte) 0xFF) {
        tenant[j]++;
        return true;
      }
      tenant[j] = 0;
    }
    return false;
  }

  private static ViewSplitPruner pruner(String tableName) throws SQLException {
    try (Connection conn = connect()) {
      return ViewSplitPruner.create(conn.unwrap(PhoenixConnection.class).getTable(tableName));
    }
  }

  private static void createView(Connection conn, String viewName, String baseName, String where)
    throws SQLException {
    conn.createStatement().execute("CREATE VIEW " + viewName + " (ID VARCHAR NOT NULL, VAL2 VARCHAR"
      + " CONSTRAINT PKV PRIMARY KEY (ID)) AS SELECT * FROM " + baseName + " WHERE " + where);
  }

  private static Connection connect() throws SQLException {
    return DriverManager.getConnection(getUrl(), PropertiesUtil.deepCopy(TEST_PROPERTIES));
  }

  private static byte[] key(String tenant, String rest) {
    return Bytes.add(Bytes.toBytes(tenant), Bytes.toBytesBinary(rest));
  }
}
