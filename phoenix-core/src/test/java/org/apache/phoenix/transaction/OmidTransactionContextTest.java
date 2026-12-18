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
package org.apache.phoenix.transaction;

import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import org.apache.omid.committable.CommitTable;
import org.apache.omid.transaction.HBaseTransaction;
import org.apache.omid.transaction.HBaseTransactionManager;
import org.apache.omid.transaction.Transaction.Status;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.query.ConnectionQueryServices;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockMakers;

/**
 * Tests that a kept Omid client and context use the current transaction manager of the provider.
 * They must not use the manager that is current when they are created.
 */
public class OmidTransactionContextTest {

  private final OmidTransactionProvider provider = OmidTransactionProvider.getInstance();
  private HBaseTransactionManager savedManager;
  private CommitTable.Client savedCommitTableClient;

  @Before
  public void setUp() {
    // The provider is a singleton. Keep its state so that the test can restore it.
    savedManager =
      new OmidTransactionProvider.OmidTransactionClient(provider).getTransactionClient();
    savedCommitTableClient = provider.getCommitTableClient();
  }

  @After
  public void tearDown() {
    provider.injectTestService(savedManager, savedCommitTableClient);
  }

  @Test
  public void testRetainedClientAndContextUseReplacementManager() throws Exception {
    // The context calls final methods of the manager. Only the inline mock maker can stub them.
    HBaseTransactionManager managerA =
      mock(HBaseTransactionManager.class, withSettings().mockMaker(MockMakers.INLINE));
    HBaseTransactionManager managerB =
      mock(HBaseTransactionManager.class, withSettings().mockMaker(MockMakers.INLINE));
    CommitTable.Client commitTableA = mock(CommitTable.Client.class);
    CommitTable.Client commitTableB = mock(CommitTable.Client.class);

    // Make the client and the context while manager A is current.
    provider.injectTestService(managerA, commitTableA);
    OmidTransactionProvider.OmidTransactionClient client =
      (OmidTransactionProvider.OmidTransactionClient) provider.getTransactionClient(null, null);
    ConnectionQueryServices services = mock(ConnectionQueryServices.class);
    when(services.initTransactionClient(TransactionFactory.Provider.OMID)).thenReturn(client);
    PhoenixConnection connection = mock(PhoenixConnection.class);
    when(connection.getQueryServices()).thenReturn(services);
    OmidTransactionContext context = new OmidTransactionContext(connection);

    // Replace the manager before the next transaction starts.
    provider.injectTestService(managerB, commitTableB);
    HBaseTransaction tx1 = mock(HBaseTransaction.class);
    HBaseTransaction tx2 = mock(HBaseTransaction.class);
    when(tx2.getStatus()).thenReturn(Status.RUNNING);
    when(managerB.begin()).thenReturn(tx1, tx2);

    assertSame(managerB, client.getTransactionClient());

    context.begin();
    context.commit();
    context.begin();
    context.abort();

    verify(managerB, times(2)).begin();
    verify(managerB).commit(tx1);
    verify(managerB).rollback(tx2);
    verifyNoInteractions(managerA);
  }
}
