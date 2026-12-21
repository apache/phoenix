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

import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.BEFORE_REBUILD_VALID_INDEX_ROW_COUNT;
import static org.apache.phoenix.mapreduce.index.PhoenixIndexToolJobCounters.SCANNED_DATA_ROW_COUNT;
import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.phoenix.compile.QueryPlan;
import org.apache.phoenix.end2end.IndexToolIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledIT;
import org.apache.phoenix.end2end.ParallelStatsDisabledTest;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.mapreduce.index.IndexScrutinyTool.SourceTable;
import org.apache.phoenix.mapreduce.index.IndexTool;
import org.apache.phoenix.mapreduce.util.PhoenixConfigurationUtil;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.util.PropertiesUtil;
import org.apache.phoenix.util.SchemaUtil;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelStatsDisabledTest.class)
public class PhoenixServerBuildIndexInputFormatIT extends ParallelStatsDisabledIT {

  @Test
  public void testQueryPlanWithSource() throws Exception {
    PhoenixServerBuildIndexInputFormat inputFormat;
    Configuration conf = new Configuration(getUtility().getConfiguration());
    String schemaName = generateUniqueName();
    String dataTableName = generateUniqueName();
    String dataTableFullName = SchemaUtil.getTableName(schemaName, dataTableName);
    String indexTableName = generateUniqueName();
    String indexTableFullName = SchemaUtil.getTableName(schemaName, indexTableName);
    String viewName = generateUniqueName();
    String viewFullName = SchemaUtil.getTableName(schemaName, viewName);
    String viewIndexName = generateUniqueName();
    String viewIndexFullName = SchemaUtil.getTableName(schemaName, viewIndexName);
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    try (Connection conn = DriverManager.getConnection(getUrl(), props)) {
      conn.createStatement().execute("CREATE TABLE " + dataTableFullName
        + " (ID INTEGER NOT NULL PRIMARY KEY, VAL1 INTEGER, VAL2 INTEGER) ");
      conn.createStatement().execute(String.format("CREATE INDEX %s ON %s (VAL1) INCLUDE (VAL2)",
        indexTableName, dataTableFullName));
      conn.createStatement()
        .execute("CREATE VIEW " + viewFullName + " AS SELECT * FROM " + dataTableFullName);
      conn.commit();

      conn.createStatement().execute(
        String.format("CREATE INDEX %s ON %s (VAL1) INCLUDE (VAL2)", viewIndexName, viewFullName));

      PhoenixConfigurationUtil.setIndexToolDataTableName(conf, dataTableFullName);
      PhoenixConfigurationUtil.setIndexToolIndexTableName(conf, indexTableFullName);
      // use data table as source (default)
      assertTableSource(conf, conn);

      // use index table as source
      PhoenixConfigurationUtil.setIndexToolSourceTable(conf, SourceTable.INDEX_TABLE_SOURCE);
      assertTableSource(conf, conn);

      PhoenixConfigurationUtil.setIndexToolDataTableName(conf, viewFullName);
      PhoenixConfigurationUtil.setIndexToolIndexTableName(conf, viewIndexFullName);
      PhoenixConfigurationUtil.setIndexToolSourceTable(conf, SourceTable.DATA_TABLE_SOURCE);

      assertTableSource(conf, conn);

      PhoenixConfigurationUtil.setIndexToolSourceTable(conf, SourceTable.INDEX_TABLE_SOURCE);
      assertTableSource(conf, conn);
    }
  }

  @Test
  public void testViewSplitPruning() throws Exception {
    String schemaName = generateUniqueName();
    String dataTableFullName = SchemaUtil.getTableName(schemaName, generateUniqueName());
    String viewName = generateUniqueName();
    String viewFullName = SchemaUtil.getTableName(schemaName, viewName);
    String otherViewFullName = SchemaUtil.getTableName(schemaName, generateUniqueName());
    String indexName = generateUniqueName();
    String[] tenants = { "000000000000001", "000000000000002", "000000000000003" };
    // Per tenant, [aaa, abc) and [abd, zzz) cannot hold the view's rows
    StringBuilder splits = new StringBuilder();
    for (String tenant : tenants) {
      for (String prefix : new String[] { "aaa", "abc", "abd", "zzz" }) {
        splits.append(splits.length() == 0 ? "" : ", ").append("'").append(tenant).append(prefix)
          .append("'");
      }
    }
    try (Connection conn =
      DriverManager.getConnection(getUrl(), PropertiesUtil.deepCopy(TEST_PROPERTIES))) {
      conn.createStatement()
        .execute("CREATE TABLE " + dataTableFullName + " (TENANT_ID CHAR(15) NOT NULL, "
          + "PREFIX CHAR(3) NOT NULL, VAL VARCHAR CONSTRAINT PK PRIMARY KEY (TENANT_ID, PREFIX)) "
          + "MULTI_TENANT=true SPLIT ON (" + splits + ")");
      for (String[] view : new String[][] { { viewFullName, "abc" },
        { otherViewFullName, "aab" } }) {
        conn.createStatement()
          .execute("CREATE VIEW " + view[0] + " (ID VARCHAR NOT NULL, VAL2 VARCHAR "
            + "CONSTRAINT PKV PRIMARY KEY (ID)) AS SELECT * FROM " + dataTableFullName
            + " WHERE PREFIX = '" + view[1] + "'");
        for (String tenant : tenants) {
          for (int i = 0; i < 3; i++) {
            conn.createStatement().execute("UPSERT INTO " + view[0]
              + " (TENANT_ID, ID, VAL2) VALUES ('" + tenant + "', 'id" + i + "', 'v" + i + "')");
          }
        }
        conn.commit();
      }
      conn.createStatement().execute(
        "CREATE INDEX " + indexName + " ON " + viewFullName + " (VAL2) INCLUDE (VAL) ASYNC");

      Configuration conf = new Configuration(getUtility().getConfiguration());
      PhoenixConfigurationUtil.setIndexToolDataTableName(conf, viewFullName);
      PhoenixConfigurationUtil.setIndexToolIndexTableName(conf,
        SchemaUtil.getTableName(schemaName, indexName));
      assertEquals(7,
        new PhoenixServerBuildIndexInputFormat().getSplits(Job.getInstance(conf)).size());
      conf.setBoolean(PhoenixConfigurationUtil.INDEX_TOOL_VIEW_SPLIT_PRUNING_ENABLED, false);
      assertEquals(13,
        new PhoenixServerBuildIndexInputFormat().getSplits(Job.getInstance(conf)).size());

      IndexToolIT.runIndexTool(false, schemaName, viewName, indexName, null, 0,
        IndexTool.IndexVerifyType.AFTER);
      long[] mapInputRecords = new long[2];
      for (boolean pruning : new boolean[] { true, false }) {
        Configuration toolConf = new Configuration(getUtility().getConfiguration());
        toolConf.setBoolean(PhoenixConfigurationUtil.INDEX_TOOL_VIEW_SPLIT_PRUNING_ENABLED,
          pruning);
        IndexTool indexTool =
          IndexToolIT.runIndexTool(toolConf, false, schemaName, viewName, indexName, null, 0,
            IndexTool.IndexVerifyType.ONLY, IndexTool.IndexDisableLoggingType.NONE);
        mapInputRecords[pruning ? 0 : 1] =
          indexTool.getJob().getCounters().findCounter(TaskCounter.MAP_INPUT_RECORDS).getValue();
        CounterGroup counters = IndexToolIT.getMRJobCounters(indexTool);
        assertEquals(9, counters.findCounter(SCANNED_DATA_ROW_COUNT.name()).getValue());
        assertEquals(9,
          counters.findCounter(BEFORE_REBUILD_VALID_INDEX_ROW_COUNT.name()).getValue());
        assertEquals(0,
          counters.findCounter(BEFORE_REBUILD_MISSING_INDEX_ROW_COUNT.name()).getValue());
      }
      // The pruned job reads no records from the dropped splits
      assertTrue(mapInputRecords[0] < mapInputRecords[1]);
    }
  }

  private void assertTableSource(Configuration conf, Connection conn) throws Exception {
    String dataTableFullName = PhoenixConfigurationUtil.getIndexToolDataTableName(conf);
    String indexTableFullName = PhoenixConfigurationUtil.getIndexToolIndexTableName(conf);
    SourceTable sourceTable = PhoenixConfigurationUtil.getIndexToolSourceTable(conf);
    boolean fromIndex = sourceTable.equals(SourceTable.INDEX_TABLE_SOURCE);
    PTable pDataTable = conn.unwrap(PhoenixConnection.class).getTable(dataTableFullName);
    PTable pIndexTable = conn.unwrap(PhoenixConnection.class).getTable(indexTableFullName);

    PhoenixServerBuildIndexInputFormat inputFormat = new PhoenixServerBuildIndexInputFormat();
    QueryPlan queryPlan = inputFormat.getQueryPlan(Job.getInstance(), conf);
    PTable actual = queryPlan.getTableRef().getTable();

    if (!fromIndex) {
      assertEquals(pDataTable, actual);
    } else {
      assertEquals(pIndexTable, actual);
    }
  }
}
