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
package org.apache.phoenix.jdbc;

import static org.apache.hadoop.test.GenericTestUtils.waitFor;
import static org.apache.phoenix.exception.SQLExceptionCode.CANNOT_ESTABLISH_CONNECTION;
import static org.apache.phoenix.hbase.index.IndexCDCConsumer.INDEX_CDC_CONSUMER_STARTUP_DELAY_MS;
import static org.apache.phoenix.jdbc.HighAvailabilityGroup.PHOENIX_HA_GROUP_ATTR;
import static org.apache.phoenix.jdbc.HighAvailabilityGroup.URLS;
import static org.apache.phoenix.jdbc.HighAvailabilityTestingUtility.HBaseTestingUtilityPair;
import static org.apache.phoenix.jdbc.HighAvailabilityTestingUtility.doTestBasicOperationsWithConnection;
import static org.apache.phoenix.jdbc.HighAvailabilityTestingUtility.doTestBasicOperationsWithStatement;
import static org.apache.phoenix.jdbc.HighAvailabilityTestingUtility.getHighAvailibilityGroup;
import static org.apache.phoenix.protobuf.descriptor.ProtoDescriptorRegistry.CACHE_TTL_SECONDS_ATTRIB;
import static org.apache.phoenix.protobuf.descriptor.ProtoDescriptorRegistry.MIN_FORCED_REFRESH_INTERVAL_MS_ATTRIB;
import static org.apache.phoenix.query.BaseTest.extractThreadPoolExecutorFromCQSI;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_ALLOW_CORE_THREAD_TIMEOUT;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_CORE_POOL_SIZE;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_ENABLED;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_KEEP_ALIVE_SECONDS;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_MAX_QUEUE;
import static org.apache.phoenix.query.QueryServices.CQSI_THREAD_POOL_MAX_THREADS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.phoenix.end2end.NeedsOwnMiniClusterTest;
import org.apache.phoenix.exception.FailoverSQLException;
import org.apache.phoenix.exception.SQLExceptionCode;
import org.apache.phoenix.jdbc.ClusterRoleRecord.ClusterRole;
import org.apache.phoenix.monitoring.MetricType;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.apache.phoenix.query.ConnectionQueryServicesImpl;
import org.apache.phoenix.schema.TypeMismatchException;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.PhoenixRuntime;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TestName;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.protobuf.DescriptorProtos.DescriptorProto;
import org.apache.phoenix.thirdparty.com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import org.apache.phoenix.thirdparty.com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import org.apache.phoenix.thirdparty.com.google.protobuf.DescriptorProtos.FileDescriptorSet;

/**
 * Test failover basics for {@link FailoverPhoenixConnection}.
 */
@Category(NeedsOwnMiniClusterTest.class)
public class FailoverPhoenixConnectionIT extends HABaseIT {
  private static final Logger LOG = LoggerFactory.getLogger(FailoverPhoenixConnectionIT.class);

  @Rule
  public final TestName testName = new TestName();

  /** Client properties to create a connection per test. */
  private Properties clientProperties;
  /** HA group for this test. */
  private HighAvailabilityGroup haGroup;
  /** Table name per test case. */
  private String tableName;
  /** HA Group name for this test. */
  private String haGroupName;
  private final ClusterRoleRecord.RegistryType registryType = ClusterRoleRecord.RegistryType.ZK;

  @BeforeClass
  public static void setUpBeforeClass() throws Exception {
    CLUSTERS.getHBaseCluster1().getConfiguration().setInt(INDEX_CDC_CONSUMER_STARTUP_DELAY_MS,
      Integer.MAX_VALUE);
    CLUSTERS.getHBaseCluster2().getConfiguration().setInt(INDEX_CDC_CONSUMER_STARTUP_DELAY_MS,
      Integer.MAX_VALUE);
    for (HBaseTestingUtility cluster : Arrays.asList(CLUSTERS.getHBaseCluster1(),
      CLUSTERS.getHBaseCluster2())) {
      cluster.getConfiguration().setLong(CACHE_TTL_SECONDS_ATTRIB, 2);
      cluster.getConfiguration().setLong(MIN_FORCED_REFRESH_INTERVAL_MS_ATTRIB, 3_600_000);
    }
    CLUSTERS.start();
    DriverManager.registerDriver(PhoenixDriver.INSTANCE);
  }

  @AfterClass
  public static void tearDownAfterClass() throws Exception {
    DriverManager.deregisterDriver(PhoenixDriver.INSTANCE);
    CLUSTERS.close();
  }

  @Before
  public void setup() throws Exception {
    haGroupName = testName.getMethodName();
    clientProperties = HighAvailabilityTestingUtility.getHATestProperties();
    clientProperties.setProperty(PHOENIX_HA_GROUP_ATTR, haGroupName);
    clientProperties.setProperty(CQSI_THREAD_POOL_ENABLED, String.valueOf(true));
    clientProperties.setProperty(CQSI_THREAD_POOL_KEEP_ALIVE_SECONDS, String.valueOf(13));
    clientProperties.setProperty(CQSI_THREAD_POOL_CORE_POOL_SIZE, String.valueOf(17));
    clientProperties.setProperty(CQSI_THREAD_POOL_MAX_THREADS, String.valueOf(19));
    clientProperties.setProperty(CQSI_THREAD_POOL_MAX_QUEUE, String.valueOf(23));
    clientProperties.setProperty(CQSI_THREAD_POOL_ALLOW_CORE_THREAD_TIMEOUT, String.valueOf(true));

    // Make first cluster ACTIVE
    CLUSTERS.initClusterRole(haGroupName, HighAvailabilityPolicy.FAILOVER);

    haGroup = getHighAvailibilityGroup(CLUSTERS.getJdbcHAUrl(), clientProperties);
    LOG.info("Initialized haGroup {} with URL {}", haGroup, CLUSTERS.getJdbcHAUrl());
    tableName = testName.getMethodName().toUpperCase();
    CLUSTERS.createTableOnClusterPair(haGroup, tableName);
  }

  @After
  public void tearDown() throws Exception {
    try {
      haGroup.close();
      PhoenixDriver.INSTANCE
        .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup), haGroup.getProperties()).close();
      PhoenixDriver.INSTANCE
        .getConnectionQueryServices(CLUSTERS.getJdbcUrl2(haGroup), haGroup.getProperties()).close();
    } catch (Exception e) {
      LOG.error("Fail to tear down the HA group and the CQS. Will ignore", e);
    }
  }

  @Test
  public void testCQSIThreadPoolCreation() throws Exception {
    try (Connection conn = createFailoverConnection()) {
      FailoverPhoenixConnection failoverConn = conn.unwrap(FailoverPhoenixConnection.class);

      // verify connection#1
      ConnectionQueryServices cqsi = PhoenixDriver.INSTANCE
        .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup), clientProperties);
      ConnectionQueryServices cqsiFromConn = failoverConn.getWrappedConnection().getQueryServices();
      // Check that same ThreadPoolExecutor object is used for CQSIs
      Assert.assertSame(extractThreadPoolExecutorFromCQSI(cqsi),
        extractThreadPoolExecutorFromCQSI(cqsiFromConn));
    } catch (Exception e) {
      e.printStackTrace();
      throw e;
    }
  }

  /**
   * Test Phoenix connection creation and basic operations with HBase cluster pair.
   */
  @Test(timeout = 300000)
  public void testOperationUsingConnection() throws Exception {
    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    }
  }

  /**
   * Test close() once more should not fail, as the second close should be a no-op.
   */
  @Test(timeout = 300000)
  public void testCloseConnectionOnceMore() throws Exception {
    Connection conn = createFailoverConnection();
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    conn.close();
    conn.close(); // this is NOT duplicate code, but instead this is essential for this test.
  }

  /**
   * Tests that new Phoenix connections are not created during failover.
   */
  @Test(timeout = 300000)
  public void testConnectionCreationFailsIfNoActiveCluster() throws Exception {
    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    }

    // role2 = the SETTLED peer role: local ACTIVE_TO_STANDBY drives the peer
    // STANDBY -> STANDBY_TO_ACTIVE, so the waitFor must expect the settled state.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.STANDBY);

    try {
      createFailoverConnection();
      fail("Should have failed because neither cluster is ACTIVE");
    } catch (SQLException e) {
      LOG.info("Got expected exception when creating new connection", e);
      assertEquals(CANNOT_ESTABLISH_CONNECTION.getErrorCode(), e.getErrorCode());
    } // all other type of exception will fail this test.
  }

  /**
   * Tests new Phoenix connections are created if one cluster is OFFLINE and the other ACTIVE.
   */
  @Test(timeout = 300000)
  public void testConnectionOneOfflineOneActive() throws Exception {
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.OFFLINE, ClusterRole.ACTIVE);

    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    }
  }

  /**
   * Tests that new Phoenix connections are not created if both clusters are OFFLINE.
   */
  @Test(timeout = 300000)
  public void testConnectionCreationFailsIfBothClustersOffline() throws Exception {
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.OFFLINE, ClusterRole.OFFLINE);

    try {
      createFailoverConnection();
      fail("Should have failed because both clusters are OFFLINE");
    } catch (SQLException e) {
      LOG.info("Got expected exception when creating new connection", e);
      assertEquals(CANNOT_ESTABLISH_CONNECTION.getErrorCode(), e.getErrorCode());
    } // all other type of exception will fail this test.
  }

  /**
   * Tests that existing wrapped Phoenix connection is closed in the Failover event.
   */
  @Test(timeout = 300000)
  public void testWrappedConnectionClosedAfterStandby() throws Exception {
    Connection conn = createFailoverConnection();
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);

    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    // The wrapped connection is still against the first cluster, and is closed
    PhoenixConnection pc = ((FailoverPhoenixConnection) conn).getWrappedConnection();
    assertNotNull(pc);
    assertEquals(CLUSTERS.getJdbcUrl1(haGroup), pc.getURL());
    assertTrue(pc.isClosed());
    doTestActionShouldFailBecauseOfFailover(conn::createStatement);
  }

  /**
   * Tests that existing Phoenix statement is closed when cluster transits into STANDBY.
   */
  @Test(timeout = 300000)
  public void testStatementClosedAfterStandby() throws Exception {
    Connection conn = createFailoverConnection();
    Statement stmt = conn.createStatement();
    doTestBasicOperationsWithStatement(conn, stmt, tableName);

    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    assertFalse(conn.isClosed());
    assertTrue(stmt.isClosed());
    doTestActionShouldFailBecauseOfFailover(() -> stmt.executeQuery("SELECT * FROM " + tableName));
  }

  /**
   * Tests non-HA connection (vanilla Phoenix connection) is intact when cluster role transits. The
   * reason is that, high availability group has its own CQSI which tracks only those Phoenix
   * connections that are wrapped by failover connections.
   */
  @Test(timeout = 300000)
  public void testNonHAConnectionNotClosedAfterFailover() throws Exception {
    String firstUrl = String.format("jdbc:phoenix+zk:%s", CLUSTERS.getZkUrl1());
    // This is a vanilla Phoenix connection without using high availability (HA) feature.
    Connection phoenixConn = DriverManager.getConnection(firstUrl, new Properties());
    Connection failoverConn = createFailoverConnection();
    PhoenixConnection wrappedConn =
      ((FailoverPhoenixConnection) failoverConn).getWrappedConnection();

    assertFalse(phoenixConn.isClosed());
    assertFalse(failoverConn.isClosed());
    assertFalse(wrappedConn.isClosed());

    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    assertFalse(phoenixConn.isClosed()); // normal Phoenix connection is not closed
    assertFalse(failoverConn.isClosed()); // failover connection is not closed by close() method
    assertTrue(wrappedConn.isClosed());
  }

  /**
   * Tests that one HA group cluster role transit will not affect connections in other HA groups.
   */
  @Test(timeout = 300000)
  public void testOtherHAGroupConnectionUnchanged() throws Exception {
    Connection conn = createFailoverConnection();
    PhoenixConnection wrappedConn = ((FailoverPhoenixConnection) conn).getWrappedConnection();
    // Following we create a new HA group and create a connection against this HA group
    String haGroupName2 = haGroup.getGroupInfo().getName() + "2";
    initClusterRoleRecord(haGroupName2);
    Properties clientProperties2 = new Properties(clientProperties);
    clientProperties2.setProperty(PHOENIX_HA_GROUP_ATTR, haGroupName2);
    Connection conn2 = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProperties2);
    PhoenixConnection wrappedConn2 = ((FailoverPhoenixConnection) conn2).getWrappedConnection();

    assertFalse(wrappedConn.isClosed());
    assertFalse(wrappedConn2.isClosed());

    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    assertTrue(wrappedConn.isClosed());
    assertFalse(wrappedConn2.isClosed());
  }

  /**
   * Test that failover can finish even if one connection can not be closed. When once cluster
   * becomes STANDBY from ACTIVE, all its connections and the associated CQS will get closed
   * asynchronously. In case of errors when closing those connections and CQS, the HA group is still
   * able to transit to target state after the maximum timeout. Closing the existing connections is
   * guaranteed with best effort and timeout in favor of improved availability.
   * @see #testFailoverTwice which fails over back to the first cluster
   */
  @Test(timeout = 300000)
  public void testFailoverCanFinishWhenOneConnectionGotStuckClosing() throws Exception {
    Connection conn = createFailoverConnection();
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    assertEquals(CLUSTERS.getJdbcUrl1(haGroup), // active connection is against the first cluster
      conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());

    // Spy the wrapped connection
    Connection wrapped = conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection();
    Connection spy = Mockito.spy(wrapped);
    final CountDownLatch latch = new CountDownLatch(1);
    // Make close() stuck before closing
    doAnswer((invocation) -> {
      latch.await();
      invocation.callRealMethod();
      return null;
    }).when(spy).close();
    ConnectionQueryServices cqs = PhoenixDriver.INSTANCE
      .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup), clientProperties);
    // replace the wrapped connection with the spied connection in CQS
    cqs.removeConnection(wrapped.unwrap(PhoenixConnection.class));
    cqs.addConnection(spy.unwrap(PhoenixConnection.class));

    // (ACTIVE, STANDBY) -> (ACTIVE_TO_STANDBY, STANDBY_TO_ACTIVE) -> (STANDBY, ACTIVE)
    // The transition will finish as we set PHOENIX_HA_TRANSITION_TIMEOUT_MS_KEY for this class
    // even though the spied connection is stuck at the latch when closing
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    // Verify the spied object has been called once
    verify(spy, times(1)).close();
    // The spy is not closed because the real method was blocked by latch
    assertFalse(spy.isClosed());
    // connection is not closed as Phoenix HA does not close failover connections.
    assertFalse(conn.isClosed());

    try (Connection conn2 = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn2, tableName, haGroupName);
      assertEquals(CLUSTERS.getJdbcUrl2(haGroup), // active connection is against the second cluster
        conn2.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
    }

    latch.countDown();
    conn.close();
    // The CQS should be closed eventually.
    waitFor(() -> {
      try {
        ((ConnectionQueryServicesImpl) cqs).checkClosed();
        return false;
      } catch (IllegalStateException e) {
        LOG.info("CQS got closed as we get expected exception.", e);
        return true;
      }
    }, 100, 10_000);
  }

  /**
   * This is to make sure all Phoenix connections are closed when cluster becomes STANDBY. Test with
   * many connections.
   */
  @Test(timeout = 300000)
  public void testAllWrappedConnectionsClosedAfterStandby() throws Exception {
    short numberOfConnections = 10;
    List<Connection> connectionList = new ArrayList<>(numberOfConnections);
    for (short i = 0; i < numberOfConnections; i++) {
      connectionList.add(createFailoverConnection());
    }

    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    for (short i = 0; i < numberOfConnections; i++) {
      LOG.info("Asserting connection number {}", i);
      FailoverPhoenixConnection conn = ((FailoverPhoenixConnection) connectionList.get(i));
      assertFalse(conn.isClosed());
      assertTrue(conn.getWrappedConnection().isClosed());
    }
  }

  /**
   * This is to make sure all Phoenix connections are closed when cluster becomes STANDBY. Test with
   * many connections.
   */
  @Test(timeout = 300000)
  public void testAllWrappedConnectionsClosedAfterStandbyAsync() throws Exception {
    short numberOfThreads = 10;
    // Test thread waits for half of connections to be created before triggering a failover
    CountDownLatch latchToTransitRole = new CountDownLatch(numberOfThreads / 2);
    // Clients wait for failover to finish before creating more connections
    CountDownLatch latchToCreateMoreConnections = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(numberOfThreads);
    List<Future<Connection>> connections = new ArrayList<>(numberOfThreads);
    for (short i = 0; i < numberOfThreads; i++) {
      Future<Connection> future = executor.submit(() -> {
        if (latchToTransitRole.getCount() <= 0) {
          latchToCreateMoreConnections.await();
        }
        Connection conn = createFailoverConnection();
        latchToTransitRole.countDown();
        return conn;
      });
      connections.add(future);
    }

    latchToTransitRole.await();
    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);
    latchToCreateMoreConnections.countDown();

    waitFor(() -> {
      for (Future<Connection> future : connections) {
        if (!future.isDone()) {
          return false;
        }
        try {
          Connection conn = future.get(100, TimeUnit.MILLISECONDS);
          FailoverPhoenixConnection failoverConn = (FailoverPhoenixConnection) conn;
          if (!failoverConn.getWrappedConnection().isClosed()) {
            return false;
          }
        } catch (Exception e) {
          LOG.info("Got exception when getting client connection; ignored", e);
        }
      }
      return true;
    }, 100, 60_000);
  }

  /**
   * Test that new Phoenix connection can be created after cluster role finishes transition.
   * Application may enable HA failover feature but it does not call failover() explicitly. In that
   * case, retrying the business logic will request a new JDBC connection. This connection will
   * connect to the new ACTIVE cluster, if any.
   */
  @Test(timeout = 300000)
  public void testNewPhoenixConnectionAfterFailover() throws Exception {
    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    }

    // Make the second cluster the active one.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    }
  }

  /**
   * Test that we can failover to one cluster and then failover back.
   * @see #testConnectionCreationFailsIfNoActiveCluster
   * @see #testFailoverCanFinishWhenOneConnectionGotStuckClosing
   */
  @Test(timeout = 300000)
  public void testFailoverTwice() throws Exception {
    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
      assertEquals(CLUSTERS.getJdbcUrl1(haGroup), // active connection is against the first cluster
        conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
    }

    // Make the second cluster the active one.
    // transit only the way we allow now
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
      assertEquals(CLUSTERS.getJdbcUrl2(haGroup), // active connection is against the second cluster
        conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
    }

    // Failover back to the first cluster.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY_TO_ACTIVE,
      ClusterRole.ACTIVE_TO_STANDBY);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE, ClusterRole.STANDBY);

    try (Connection conn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
      assertEquals(CLUSTERS.getJdbcUrl1(haGroup), // active connection is against the first cluster
        conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
    }
  }

  /**
   * Test that we can failover Phoenix connection explicitly.
   */
  @Test(timeout = 300000)
  public void testFailoverConnectionExplicitly() throws Exception {
    Connection conn = createFailoverConnection();
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);

    // Make the second cluster ACTIVE will not change the wrapped connection.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);
    doTestActionShouldFailBecauseOfFailover(conn::createStatement);

    // failover explicitly
    FailoverPhoenixConnection.failover(conn, 30_000);
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);

    // failover explicitly once more (failover back)
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY_TO_ACTIVE,
      ClusterRole.ACTIVE_TO_STANDBY);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE, ClusterRole.STANDBY);
    FailoverPhoenixConnection.failover(conn, 30_000);
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
  }

  @Test(timeout = 300000)
  public void testProtobufDescriptorLoadsFromActiveClusterAfterFailover() throws Exception {
    String name = "ha." + haGroupName;
    String table = "PB_" + tableName;
    // f1 = "a", f2 = "b"
    byte[] payload = { 0x0A, 0x01, 'a', 0x12, 0x01, 'b' };
    List<Path> fixtures = new ArrayList<>();
    try {
      for (int cluster = 1; cluster <= 2; cluster++) {
        Path fixture = writeDescriptorFixture(name, cluster);
        fixtures.add(fixture);
        try (Connection conn = CLUSTERS.getClusterConnection(cluster, haGroup)) {
          conn.createStatement()
            .execute("CREATE PROTOBUF DESCRIPTOR " + name + " FROM '" + fixture.toUri() + "'");
          conn.createStatement().execute("CREATE TABLE " + table
            + " (ID INTEGER PRIMARY KEY, PAYLOAD PROTOBUF<" + name + ">) REPLICATION_SCOPE=0");
          PreparedStatement ps = conn.prepareStatement("UPSERT INTO " + table + " VALUES (1, ?)");
          ps.setBytes(1, payload);
          ps.execute();
          conn.commit();
          conn.unwrap(PhoenixConnection.class).getQueryServices().clearCache();
        }
      }
      try (Connection conn = createFailoverConnection()) {
        assertEquals(CLUSTERS.getJdbcUrl1(haGroup),
          conn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
        assertEquals("a", protoValue(conn, table, "f1"));
        // The JVM-wide cache may still hold cluster 2's descriptor from its CREATE TABLE.
        waitFor(() -> isFieldNotFound(conn, table, "f2"), 100, 10_000);

        // The miss above used up the forced refresh, so only TTL expiry can reveal f2.
        CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);
        FailoverPhoenixConnection.failover(conn, 30_000);
        waitFor(() -> "b".equals(protoValueOrNull(conn, table, "f2")), 100, 10_000);
        try (Connection newConn = createFailoverConnection()) {
          assertEquals(CLUSTERS.getJdbcUrl2(haGroup),
            newConn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
          assertEquals("b", protoValue(newConn, table, "f2"));
        }

        // Cluster 2's descriptor serves until TTL expiry; every reload after that is cluster 1's.
        CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE, ClusterRole.STANDBY);
        FailoverPhoenixConnection.failover(conn, 30_000);
        waitFor(() -> isFieldNotFound(conn, table, "f2"), 100, 10_000);
        long end = EnvironmentEdgeManager.currentTimeMillis() + 10_000;
        while (EnvironmentEdgeManager.currentTimeMillis() < end) {
          assertTrue(isFieldNotFound(conn, table, "f2"));
          Thread.sleep(100);
        }
      }
      try (Connection newConn = createFailoverConnection()) {
        assertEquals(CLUSTERS.getJdbcUrl1(haGroup),
          newConn.unwrap(FailoverPhoenixConnection.class).getWrappedConnection().getURL());
        assertEquals("a", protoValue(newConn, table, "f1"));
        assertTrue(isFieldNotFound(newConn, table, "f2"));
      }
    } finally {
      for (Path fixture : fixtures) {
        Files.deleteIfExists(fixture);
      }
    }
  }

  private static String protoValueOrNull(Connection conn, String table, String field) {
    try {
      return protoValue(conn, table, field);
    } catch (SQLException e) {
      return null;
    }
  }

  private static boolean isFieldNotFound(Connection conn, String table, String field) {
    try {
      protoValue(conn, table, field);
      return false;
    } catch (SQLException e) {
      return e.getErrorCode() == SQLExceptionCode.PROTOBUF_PATH_FIELD_NOT_FOUND.getErrorCode();
    }
  }

  /** Writes a descriptor for {@code name} with string fields f1 through f{@code fieldCount}. */
  private static Path writeDescriptorFixture(String name, int fieldCount) throws Exception {
    String pkg = name.substring(0, name.lastIndexOf('.'));
    DescriptorProto.Builder message =
      DescriptorProto.newBuilder().setName(name.substring(pkg.length() + 1));
    for (int i = 1; i <= fieldCount; i++) {
      message.addField(FieldDescriptorProto.newBuilder().setName("f" + i).setNumber(i)
        .setType(FieldDescriptorProto.Type.TYPE_STRING));
    }
    FileDescriptorSet set = FileDescriptorSet.newBuilder().addFile(FileDescriptorProto.newBuilder()
      .setName(name + ".proto").setPackage(pkg).setSyntax("proto3").addMessageType(message))
      .build();
    Path fixture = Files.createTempFile("ha-descriptor-", ".desc");
    Files.write(fixture, set.toByteArray());
    return fixture;
  }

  private static String protoValue(Connection conn, String table, String field)
    throws SQLException {
    try (ResultSet rs = conn.createStatement().executeQuery(
      "SELECT PROTO_VALUE(PAYLOAD, '" + field + "', 'VARCHAR') FROM " + table + " ORDER BY ID")) {
      assertTrue(rs.next());
      String value = rs.getString(1);
      assertFalse(rs.next());
      return value;
    }
  }

  /**
   * Test that it times out to failover explicitly when two clusters are STANDBY.
   */
  @Test(timeout = 300000)
  public void testFailoverConnectionExplicitlyTimeout() throws Exception {
    Connection conn = createFailoverConnection();
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);

    // role2 = the SETTLED peer role: local ACTIVE_TO_STANDBY drives the peer
    // STANDBY -> STANDBY_TO_ACTIVE, so the waitFor must expect the settled state.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.STANDBY);

    try {
      // failover explicitly
      FailoverPhoenixConnection.failover(conn, 10_000);
      fail("Should have failed since two clusters are both in STANDBY role");
    } catch (FailoverSQLException e) {
      LOG.info("Got expected exception when failover explicitly", e);
    }
  }

  /**
   * Test tenant specific connection creation and basic operations.
   */
  @Test(timeout = 300000)
  public void testTenantSpecificPhoenixConnection() throws Exception {
    tableName = tableName + "Tenant";
    CLUSTERS.createTenantSpecificTable(haGroup, tableName);

    clientProperties.setProperty(PhoenixRuntime.TENANT_ID_ATTRIB, "mytenant");
    Connection tenantConn = createFailoverConnection();
    doTestBasicOperationsWithConnection(tenantConn, tableName, haGroupName);

    // Make the second cluster ACTIVE will not change the wrapped connection.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);
    doTestActionShouldFailBecauseOfFailover(tenantConn::createStatement);

    // Application can always create new connections after cluster role transition
    try (Connection newTenantConn = createFailoverConnection()) {
      doTestBasicOperationsWithConnection(newTenantConn, tableName, haGroupName);
    }

    // Test creating new tenant connection with url with tenant id
    clientProperties.remove(PhoenixRuntime.TENANT_ID_ATTRIB);
    String jdbcUrl =
      CLUSTERS.getJdbcHAUrl() + ":" + PhoenixRuntime.TENANT_ID_ATTRIB + "=" + "mytenant";
    Connection tenantConn2 = DriverManager.getConnection(jdbcUrl, clientProperties);
    doTestBasicOperationsWithConnection(tenantConn2, tableName, haGroupName);

    // Normal Connection should fail
    Connection conn3 = createFailoverConnection();
    try {
      doTestBasicOperationsWithConnection(conn3, tableName, haGroupName);
      fail(
        "Should have failed since normal connection should not be able to connect to tenant specific table");
    } catch (TypeMismatchException e) {
      LOG.info("Got expected exception when creating normal connection to tenant specific table",
        e);
    }
  }

  /**
   * Test failover automatically happens with {@link FailoverPolicy.FailoverToActivePolicy}.
   */
  @Test(timeout = 300000)
  public void testStatementWithActiveFailoverPolicy() throws Exception {
    clientProperties.setProperty(FailoverPolicy.PHOENIX_HA_FAILOVER_POLICY_ATTR, "active");

    final Connection conn = createFailoverConnection();
    final Statement stmt1 = conn.createStatement();
    doTestBasicOperationsWithStatement(conn, stmt1, tableName);

    // Make the second cluster the active one.
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    assertFalse(conn.isClosed());
    assertTrue(stmt1.isClosed());

    // Creating new statement will always work as long as there is ACTIVE cluster because the
    // failover connection can failover internal wrapped phoenix connection automatically
    final Statement stmt2 = conn.createStatement();
    doTestBasicOperationsWithStatement(conn, stmt2, tableName);
  }

  @Test(timeout = 300000)
  public void testFailoverMetrics() throws Exception {
    Connection conn = createFailoverConnection();
    // paranoid; let us just reset
    PhoenixRuntime.resetMetrics(conn);
    assertTrue(PhoenixRuntime.getWriteMetricInfoForMutationsSinceLastReset(conn).isEmpty());
    // operation on connection: upsert once
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    doVerifyMetrics(conn, 1L);

    // Failover the HA group
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);
    // wrapped connection should have been closed; but "conn" is not so we can still get metrics
    doVerifyMetrics(conn, 1L);
    // failover the connection explicitly
    FailoverPhoenixConnection.failover(conn, 30_000);
    doVerifyMetrics(conn, 1L);
    // operation on connection: upsert once more
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    doVerifyMetrics(conn, 2L);
    // reset metrics
    PhoenixRuntime.resetMetrics(conn);
    assertTrue(PhoenixRuntime.getWriteMetricInfoForMutationsSinceLastReset(conn).isEmpty());
    // upsert once more
    doTestBasicOperationsWithConnection(conn, tableName, haGroupName);
    doVerifyMetrics(conn, 1L);

    // close failover connection will reset metrics
    conn.close();
    assertTrue(PhoenixRuntime.getWriteMetricInfoForMutationsSinceLastReset(conn).isEmpty());
  }

  /**
   * Test transit cluster role record which should affect all the principals for a given HAGroup
   */
  @Test(timeout = 300000)
  public void testAllConnectionsOfHAIsAffected() throws Exception {
    Connection conn = createFailoverConnection();
    PhoenixConnection wrappedConn = ((FailoverPhoenixConnection) conn).getWrappedConnection();

    // Create another connection with same params except different principal
    // This should use same haGroup as default one and transiting that haGroup should affect this
    // conn as well.
    String principal = RandomStringUtils.randomAlphabetic(5);
    Connection conn2 =
      DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(principal), clientProperties);
    PhoenixConnection wrappedConn2 = ((FailoverPhoenixConnection) conn2).getWrappedConnection();

    // Following we create a new HA group and create a connection against this HA group with default
    // PRINCIPAL
    String haGroupName2 = haGroup.getGroupInfo().getName() + "2";
    initClusterRoleRecord(haGroupName2);
    Properties clientProperties2 = new Properties(clientProperties);
    clientProperties2.setProperty(PHOENIX_HA_GROUP_ATTR, haGroupName2);
    Connection conn3 = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProperties2);
    PhoenixConnection wrappedConn3 = ((FailoverPhoenixConnection) conn3).getWrappedConnection();

    // Create another connection with haGroup2 with same principal as for conn2 with haGroup, which
    // should not be
    // affected by transiting haGroup
    Connection conn4 =
      DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(principal), clientProperties2);
    PhoenixConnection wrappedConn4 = ((FailoverPhoenixConnection) conn4).getWrappedConnection();

    assertFalse(wrappedConn.isClosed());
    assertFalse(wrappedConn2.isClosed());
    assertFalse(wrappedConn3.isClosed());
    assertFalse(wrappedConn4.isClosed());

    CLUSTERS.transitClusterRole(haGroup, ClusterRole.ACTIVE_TO_STANDBY,
      ClusterRole.STANDBY_TO_ACTIVE);
    CLUSTERS.transitClusterRole(haGroup, ClusterRole.STANDBY, ClusterRole.ACTIVE);

    assertTrue(wrappedConn.isClosed());
    assertTrue(wrappedConn2.isClosed());
    assertFalse(wrappedConn3.isClosed()); // only connection with haGroup will be closed
                                          // irrespective of principal
    assertFalse(wrappedConn4.isClosed());

  }

  @Test(timeout = 300000)
  public void testUserPrincipal() throws Exception {
    Connection conn = createFailoverConnection(); // PRINCIPAL, haGroupName
    FailoverPhoenixConnection fconn = (FailoverPhoenixConnection) conn;
    ConnectionQueryServices cqsi = PhoenixDriver.INSTANCE
      .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup), clientProperties);

    String haGroupName2 = testName.getMethodName() + RandomStringUtils.randomAlphabetic(3);
    ;
    initClusterRoleRecord(haGroupName2);
    clientProperties.setProperty(PHOENIX_HA_GROUP_ATTR, haGroupName2);
    HighAvailabilityGroup haGroup2 =
      getHighAvailibilityGroup(CLUSTERS.getJdbcHAUrl(), clientProperties);
    Connection conn2 = DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProperties); // PRINCIPAL,haGroupName2
    FailoverPhoenixConnection fconn2 = (FailoverPhoenixConnection) conn2;
    ConnectionQueryServices cqsi2 = PhoenixDriver.INSTANCE
      .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup2), clientProperties);

    Connection conn3 =
      DriverManager.getConnection(CLUSTERS.getJdbcHAUrlWithoutPrincipal(), clientProperties); // null,haGroupName2
    FailoverPhoenixConnection fconn3 = (FailoverPhoenixConnection) conn3;
    ConnectionQueryServices cqsi3 = PhoenixDriver.INSTANCE
      .getConnectionQueryServices(CLUSTERS.getJdbcUrlWithoutPrincipal(haGroup2,
        CLUSTERS.getURL(1, haGroup2.getRoleRecord().getRegistryType())), clientProperties);

    clientProperties.setProperty(PHOENIX_HA_GROUP_ATTR, haGroupName);
    String principal4 = RandomStringUtils.randomAlphabetic(5);
    Connection conn4 =
      DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(principal4), clientProperties);// principal4,
                                                                                       // haGroupName
    FailoverPhoenixConnection fconn4 = (FailoverPhoenixConnection) conn4;
    ConnectionQueryServices cqsi4 = PhoenixDriver.INSTANCE
      .getConnectionQueryServices(CLUSTERS.getJdbcUrl1(haGroup, principal4), clientProperties);

    // Check wrapped connection urls
    Assert.assertEquals(CLUSTERS.getJdbcUrl1(haGroup), fconn.getWrappedConnection().getURL());
    Assert.assertEquals(CLUSTERS.getJdbcUrl1(haGroup2), fconn2.getWrappedConnection().getURL());
    Assert.assertEquals(
      CLUSTERS.getJdbcUrlWithoutPrincipal(haGroup2,
        CLUSTERS.getURL(1, haGroup2.getRoleRecord().getRegistryType())),
      fconn3.getWrappedConnection().getURL());
    Assert.assertEquals(CLUSTERS.getJdbcUrl1(haGroup, principal4),
      fconn4.getWrappedConnection().getURL());

    // Check cqsi objects should be same with what we get from connections
    Assert.assertEquals(HBaseTestingUtilityPair.PRINCIPAL, cqsi.getUserName());
    Assert.assertSame(cqsi, fconn.getWrappedConnection().getQueryServices());

    Assert.assertEquals(HBaseTestingUtilityPair.PRINCIPAL, cqsi2.getUserName());
    Assert.assertSame(cqsi2, fconn2.getWrappedConnection().getQueryServices());

    Assert.assertNull(cqsi3.getUserName());
    Assert.assertSame(cqsi3, fconn3.getWrappedConnection().getQueryServices());

    Assert.assertEquals(principal4, cqsi4.getUserName());
    Assert.assertSame(cqsi4, fconn4.getWrappedConnection().getQueryServices());

  }

  @Test(timeout = 300000)
  public void testHAGroupMappingsWithDifferentPrincipalsOnDifferentThreads() throws Exception {
    int numThreads = RandomUtils.nextInt(3, 5);
    List<Thread> connectionThreads = new ArrayList<>(numThreads + 4);
    // Creating random number of connections one connection per thread with different principal
    // Including one connection will null principal all of them will be using given haGroupName
    // which is specific to test
    for (int i = 0; i < numThreads; i++) {
      connectionThreads.add(new Thread(() -> {
        try {
          createConnectionWithRandomPrincipal(false);
        } catch (SQLException e) {
          e.printStackTrace();
        }
      }));
    }
    // Add connections without principal
    connectionThreads.add(new Thread(() -> {
      try {
        createConnectionWithRandomPrincipal(true);
      } catch (SQLException e) {
        e.printStackTrace();
      }
    }));

    // Create multiple connections with given principal
    String principal = RandomStringUtils.randomAlphabetic(3);
    int numConnectionsWithSamePrincipal = 3;
    for (int i = 0; i < numConnectionsWithSamePrincipal; i++) {
      connectionThreads.add(new Thread(() -> {
        try {
          DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(principal), clientProperties);
        } catch (SQLException e) {
          e.printStackTrace();
        }
      }));
    }

    for (Thread connectionThread : connectionThreads) {
      connectionThread.start();
    }

    for (Thread connectionThread : connectionThreads) {
      connectionThread.join();
    }

    // For the given ha group of current test the value in URLS set for current haGroupInfo
    // should be numThreads + 3 as all the connections created with same principal should have
    // one entry in map and one extra for null principal and one from the setup() method for
    // USER_FOO principal
    Assert.assertEquals(numThreads + 3, URLS.get(haGroup.getGroupInfo()).size());
  }

  /**
   * Helper method to verify that the failover connection has expected mutation metrics.
   * @param conn           the failover Phoenix connection
   * @param expectedUpsert number of upsert mutation sql counter
   * @throws SQLException if fails to read the metrics
   */
  private void doVerifyMetrics(Connection conn, long expectedUpsert) throws SQLException {
    Map<String, Map<MetricType, Long>> mutation =
      PhoenixRuntime.getWriteMetricInfoForMutationsSinceLastReset(conn);
    assertFalse(mutation.isEmpty());
    assertTrue(mutation.containsKey(tableName));
    Long upsertMetric = mutation.get(tableName).get(MetricType.UPSERT_MUTATION_SQL_COUNTER);
    assertEquals(expectedUpsert, upsertMetric.longValue());
    assertTrue(PhoenixRuntime.getReadMetricInfoForMutationsSinceLastReset(conn).isEmpty());
  }

  /**
   * Create a failover connection using {@link #clientProperties}.
   */
  private Connection createFailoverConnection() throws SQLException {
    return DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(), clientProperties);
  }

  @FunctionalInterface
  private interface Action {
    void execute() throws Exception;
  }

  /**
   * Assert a JDBC connection is closed after failover.
   */
  private static void doTestActionShouldFailBecauseOfFailover(Action action) throws Exception {
    try {
      action.execute();
      fail("Should have failed because the connection is closed");
    } catch (FailoverSQLException fe) {
      LOG.info("Got expected failover exception after connection is closed.", fe);
    } catch (SQLException e) {
      LOG.info("Will fail the test if its cause is not FailoverSQLException", e);
      assertTrue(e.getCause() instanceof FailoverSQLException);
      LOG.info("Got expected failover exception after connection is closed.", e);
    } // all other type of exception will fail this test.
  }

  private void createConnectionWithRandomPrincipal(boolean isPrincipalNull) throws SQLException {
    String principal = RandomStringUtils.randomAlphabetic(5);
    if (isPrincipalNull) {
      DriverManager.getConnection(CLUSTERS.getJdbcHAUrlWithoutPrincipal(), clientProperties);
      return;
    }
    DriverManager.getConnection(CLUSTERS.getJdbcHAUrl(principal), clientProperties);
  }

  private void initClusterRoleRecord(String haGroupName) throws Exception {
    CLUSTERS.initClusterRole(haGroupName, HighAvailabilityPolicy.FAILOVER);
  }
}
