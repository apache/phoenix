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

import static org.apache.phoenix.util.TestUtil.TEST_PROPERTIES;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assume.assumeFalse;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.util.VersionInfo;
import org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.util.PropertiesUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.phoenix.thirdparty.com.google.common.collect.Lists;

public final class BackwardCompatibilityTestUtil {

  private static final Logger LOGGER = LoggerFactory.getLogger(BackwardCompatibilityTestUtil.class);

  public static final String SQL_DIR = "sql_files/";
  public static final String RESULTS_AND_GOLD_FILES_DIR = "gold_files/";
  public static final String COMPATIBLE_CLIENTS_JSON = "compatible_client_versions.json";
  public static final String BASH = "/bin/bash";
  public static final String EXECUTE_QUERY_SH = "scripts/execute_query.sh";
  public static final String QUERY_PREFIX = "query_";
  public static final String RESULT_PREFIX = "result_";
  public static final String GOLD_PREFIX = "gold_";
  public static final String SQL_EXTENSION = ".sql";
  public static final String TEXT_EXTENSION = ".txt";
  public static final String CREATE_ADD = "create_add";
  public static final String CREATE_TMP_TABLE = "create_tmp_table";
  public static final String CREATE_DIVERGED_VIEW = "create_diverged_view";
  public static final String UNORDERED_GROUP_BY = "unorder_groupby";
  public static final String ORDERED_GROUP_BY = "ordered_groupby";
  public static final String ORDER_BY_NON_PK = "orderby_nonpk";
  public static final String OFFSET = "offset";
  public static final String DISTINCT = "distinct";
  public static final String CREATE_UNORDERED_GROUP_BY = "create_" + UNORDERED_GROUP_BY;
  public static final String CREATE_ORDERED_GROUP_BY = "create_" + ORDERED_GROUP_BY;
  public static final String CREATE_ORDER_BY_NON_PK = "create_" + ORDER_BY_NON_PK;
  public static final String CREATE_OFFSET = "create_" + OFFSET;
  public static final String CREATE_DISTINCT = "create_" + DISTINCT;
  public static final String ADD_DATA = "add_data";
  public static final String ADD_DELETE = "add_delete";
  public static final String ADD_VIEW_INDEX = "add_view_index";
  public static final String DELETE = "delete";
  public static final String DELETE_FOR_SPLITABLE_SYSCAT = "delete_for_splitable_syscat";
  public static final String VIEW_INDEX = "view_index";
  public static final String SELECT_AND_DROP_TABLE = "select_and_drop_table";
  public static final String QUERY_UNORDERED_GROUP_BY = QUERY_PREFIX + UNORDERED_GROUP_BY;
  public static final String QUERY_ORDERED_GROUP_BY = QUERY_PREFIX + ORDERED_GROUP_BY;
  public static final String QUERY_OFFSET = QUERY_PREFIX + OFFSET;
  public static final String QUERY_ORDER_BY_NON_PK = QUERY_PREFIX + ORDER_BY_NON_PK;
  public static final String QUERY_DISTINCT = QUERY_PREFIX + DISTINCT;
  public static final String QUERY_CREATE_ADD = QUERY_PREFIX + CREATE_ADD;
  public static final String QUERY_ADD_DATA = QUERY_PREFIX + ADD_DATA;
  public static final String QUERY_ADD_DELETE = QUERY_PREFIX + ADD_DELETE;
  public static final String QUERY_DELETE = QUERY_PREFIX + DELETE;
  public static final String QUERY_DELETE_FOR_SPLITTABLE_SYSCAT =
    QUERY_PREFIX + DELETE_FOR_SPLITABLE_SYSCAT;
  public static final String QUERY_SELECT_AND_DROP_TABLE = QUERY_PREFIX + SELECT_AND_DROP_TABLE;
  public static final String QUERY_CREATE_DIVERGED_VIEW = QUERY_PREFIX + CREATE_DIVERGED_VIEW;
  public static final String QUERY_VIEW_INDEX = QUERY_PREFIX + VIEW_INDEX;
  public static final String INDEX_REBUILD_ASYNC = "index_rebuild_async";
  public static final String QUERY_INDEX_REBUILD_ASYNC = QUERY_PREFIX + INDEX_REBUILD_ASYNC;
  public static final String MVN_HOME = "maven.home";
  public static final String JAVA_TMP_DIR = "java.io.tmpdir";
  public static final String JAVA_HOME = "java.home";

  private static File resultDir;

  public enum UpgradeProps {
    NONE,
    SET_MAX_LOOK_BACK_AGE
  }

  private BackwardCompatibilityTestUtil() {
  }

  public static List<ClientVersionGroup> computeClientVersionGroups() throws Exception {
    String hbaseVersion = VersionInfo.getVersion();
    Pattern p = Pattern.compile("\\d+\\.\\d+");
    Matcher m = p.matcher(hbaseVersion);
    String hbaseProfile = null;
    if (m.find()) {
      hbaseProfile = m.group();
    }
    List<ClientVersionGroup> clientVersionGroups = Lists.newArrayList();
    ObjectMapper mapper = new ObjectMapper();
    mapper.configure(JsonParser.Feature.ALLOW_COMMENTS, true);
    try (InputStream inputStream =
      BackwardCompatibilityIT.class.getClassLoader().getResourceAsStream(COMPATIBLE_CLIENTS_JSON)) {
      assertNotNull(inputStream);
      JsonNode jsonNode = mapper.readTree(inputStream);
      JsonNode hbaseProfileNode = jsonNode.get(hbaseProfile);
      if (hbaseProfileNode == null) {
        return clientVersionGroups;
      }
      for (final JsonNode clientVersionGroupNode : hbaseProfileNode) {
        List<MavenCoordinates> artifacts = new ArrayList<>();
        for (final JsonNode artifactNode : clientVersionGroupNode) {
          artifacts.add(mapper.treeToValue(artifactNode, MavenCoordinates.class));
        }
        if (!artifacts.isEmpty()) {
          clientVersionGroups.add(new ClientVersionGroup(artifacts.get(0), artifacts));
        }
      }
    }
    return clientVersionGroups;
  }

  public static List<MavenCoordinates> computeClientVersions() throws Exception {
    List<ClientVersionGroup> groups = computeClientVersionGroups();
    List<MavenCoordinates> result = new ArrayList<>();
    for (ClientVersionGroup group : groups) {
      result.add(group.getPrimaryArtifact());
    }
    return result;
  }

  /**
   * Returns every shardCount-th client version, from index shard. Test classes use this to split
   * the client versions between them.
   */
  public static List<MavenCoordinates> computeClientVersions(int shard, int shardCount)
    throws Exception {
    List<MavenCoordinates> versions = computeClientVersions();
    List<MavenCoordinates> result = new ArrayList<>();
    for (int i = shard; i < versions.size(); i += shardCount) {
      result.add(versions.get(i));
    }
    return result;
  }

  // Each test JVM writes its result files to its own directory. Thus test classes that run in
  // parallel forks do not overwrite the result files of each other.
  private static synchronized File getResultDir() throws IOException {
    if (resultDir == null) {
      URL fileUrl =
        BackwardCompatibilityIT.class.getClassLoader().getResource(RESULTS_AND_GOLD_FILES_DIR);
      assertNotNull(fileUrl);
      resultDir =
        Files.createTempDirectory(new File(fileUrl.getFile()).toPath(), RESULT_PREFIX).toFile();
    }
    return resultDir;
  }

  private static String getResultFilePath(String operation) throws IOException {
    return new File(getResultDir(), RESULT_PREFIX + operation + TEXT_EXTENSION).getAbsolutePath();
  }

  public static void executeQueryWithClientVersionGroup(ClientVersionGroup clientVersionGroup,
    String operation, String zkQuorum) throws Exception {
    List<String> cmdParams = Lists.newArrayList();
    cmdParams.add(BASH);
    URL fileUrl = BackwardCompatibilityIT.class.getClassLoader().getResource(EXECUTE_QUERY_SH);
    assertNotNull(fileUrl);
    cmdParams.add(new File(fileUrl.getFile()).getAbsolutePath());
    cmdParams.add(zkQuorum);
    cmdParams.add(String.valueOf(clientVersionGroup.getAllArtifacts().size()));
    for (MavenCoordinates artifact : clientVersionGroup.getAllArtifacts()) {
      cmdParams.add(artifact.getGroupId());
      cmdParams.add(artifact.getArtifactId());
      cmdParams.add(artifact.getVersion());
    }

    fileUrl = BackwardCompatibilityIT.class.getClassLoader()
      .getResource(SQL_DIR + operation + SQL_EXTENSION);
    assertNotNull(fileUrl);
    cmdParams.add(new File(fileUrl.getFile()).getAbsolutePath());
    String resultFilePath = getResultFilePath(operation);
    cmdParams.add(resultFilePath);
    cmdParams.add(System.getProperty(JAVA_TMP_DIR));
    cmdParams.add(System.getProperty(JAVA_HOME));

    if (System.getProperty(MVN_HOME) != null) {
      cmdParams.add(System.getProperty(MVN_HOME));
    }

    ProcessBuilder pb = new ProcessBuilder(cmdParams);
    final Process p = pb.start();
    final StringBuffer sb = new StringBuffer();
    Thread outputStreamThread = new Thread(() -> {
      try (BufferedReader reader = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
        String line;
        while ((line = reader.readLine()) != null) {
          sb.append(line);
        }
      } catch (final Exception e) {
        sb.append(e.getMessage());
      }
    });
    outputStreamThread.start();
    Thread errorStreamThread = new Thread(() -> {
      try (BufferedReader reader = new BufferedReader(new InputStreamReader(p.getErrorStream()))) {
        String line;
        while ((line = reader.readLine()) != null) {
          sb.append(line);
        }
      } catch (final Exception e) {
        sb.append(e.getMessage());
      }
    });
    errorStreamThread.start();
    p.waitFor();
    String resultDump = "PLACEHOLDER. Could not read result file";
    try {
      resultDump = new String(Files.readAllBytes(Paths.get(resultFilePath)));
    } catch (Exception e) {
      LOGGER.error(resultFilePath + " could not be read", e);
    }
    assertEquals(
      String.format(
        "Executing the query failed%s. Check the result file: %s\nResult file dump follows:\n%s",
        sb.length() > 0 ? sb.append(" with : ").toString() : "", resultFilePath, resultDump),
      0, p.exitValue());
  }

  public static void executeQueryWithClientVersion(MavenCoordinates clientVersion, String operation,
    String zkQuorum) throws Exception {
    List<ClientVersionGroup> groups = computeClientVersionGroups();
    ClientVersionGroup targetGroup = null;

    for (ClientVersionGroup group : groups) {
      if (
        group.getPrimaryArtifact().getArtifactId().equals(clientVersion.getArtifactId())
          && group.getPrimaryArtifact().getVersion().equals(clientVersion.getVersion())
      ) {
        targetGroup = group;
        break;
      }
    }

    if (targetGroup != null) {
      executeQueryWithClientVersionGroup(targetGroup, operation, zkQuorum);
    } else {
      List<MavenCoordinates> artifacts = Lists.newArrayList();
      artifacts.add(clientVersion);
      ClientVersionGroup group = new ClientVersionGroup(clientVersion, artifacts);
      executeQueryWithClientVersionGroup(group, operation, zkQuorum);
    }
  }

  public static void checkForPreConditions(MavenCoordinates compatibleClientVersion,
    Configuration conf) throws Exception {
    // For the first code cut of any major version, there wouldn't be any backward compatible
    // clients. Hence the test wouldn't run and just return true when the client
    // version to be tested is same as current version
    assumeFalse(
      compatibleClientVersion.getVersion().contains(MetaDataProtocol.CURRENT_CLIENT_VERSION));
    // Make sure that cluster is clean before test execution with no system tables
    try (org.apache.hadoop.hbase.client.Connection conn = ConnectionFactory.createConnection(conf);
      Admin admin = conn.getAdmin()) {
      assertFalse(admin.tableExists(TableName.valueOf(QueryConstants.SYSTEM_SCHEMA_NAME,
        PhoenixDatabaseMetaData.SYSTEM_CATALOG_TABLE)));
    }
  }

  // Saves the result set to a text file to be compared against the gold file for difference
  private static void saveResultSet(ResultSet rs, BufferedWriter br) throws Exception {
    ResultSetMetaData rsm = rs.getMetaData();
    int columnCount = rsm.getColumnCount();
    StringBuilder row = new StringBuilder(formatStringWithQuotes(rsm.getColumnName(1)));
    for (int i = 2; i <= columnCount; i++) {
      row.append(",").append(formatStringWithQuotes(rsm.getColumnName(i)));
    }
    br.write(row.toString());
    br.write("\n");
    while (rs.next()) {
      row = new StringBuilder(formatStringWithQuotes(rs.getString(1)));
      for (int i = 2; i <= columnCount; i++) {
        row.append(",").append(formatStringWithQuotes(rs.getString(i)));
      }
      br.write(row.toString());
      br.write("\n");
    }
  }

  private static String formatStringWithQuotes(String str) {
    return (str != null) ? String.format("\'%s\'", str) : "\'\'";
  }

  private static BufferedReader getBufferedReaderForResource(String relativePath)
    throws FileNotFoundException {
    URL fileUrl = BackwardCompatibilityTestUtil.class.getClassLoader().getResource(relativePath);
    assertNotNull(fileUrl);
    return new BufferedReader(new FileReader(new File(fileUrl.getFile())));
  }

  // Compares the result file against the gold file to match for the expected output
  // for the given operation
  public static void assertExpectedOutput(String result) throws Exception {
    List<String> resultFile = Lists.newArrayList();
    List<String> goldFile = Lists.newArrayList();
    String line;
    try (BufferedReader resultFileReader =
      new BufferedReader(new FileReader(getResultFilePath(result)))) {
      while ((line = resultFileReader.readLine()) != null) {
        resultFile.add(line.trim());
      }
    }
    try (BufferedReader goldFileReader = getBufferedReaderForResource(
      RESULTS_AND_GOLD_FILES_DIR + GOLD_PREFIX + result + TEXT_EXTENSION)) {
      while ((line = goldFileReader.readLine()) != null) {
        line = line.trim();
        if (!(line.isEmpty() || line.startsWith("*") || line.startsWith("/"))) {
          goldFile.add(line);
        }
      }
    }

    // We take the first line in gold file and match against the result file to exclude any
    // other WARNING messages that comes as a result of the query execution
    int index = resultFile.indexOf(goldFile.get(0));
    assertNotEquals("Mismatch found between gold file and result file", -1, index);
    resultFile = resultFile.subList(index, resultFile.size());
    assertEquals(goldFile, resultFile);
  }

  // Executes the SQL commands listed in the given operation file from the sql_files directory
  public static void executeQueriesWithCurrentVersion(String operation, String url,
    UpgradeProps upgradeProps) throws Exception {
    Properties props = PropertiesUtil.deepCopy(TEST_PROPERTIES);
    if (UpgradeProps.SET_MAX_LOOK_BACK_AGE.equals(upgradeProps)) {
      // any value < 31 is enough to test relaxing the MaxLookBack age
      // checks during an upgrade because during upgrade, SCN for the
      // connection is set to be the phoenix version timestamp
      // (31 as of now: MIN_SYSTEM_TABLE_TIMESTAMP_4_16_0 / MIN_SYSTEM_TABLE_TIMESTAMP_5_1_0)
      // Hence, keeping value: 15
      props.put(BaseScannerRegionObserverConstants.PHOENIX_MAX_LOOKBACK_AGE_CONF_KEY,
        Integer.toString(15));
    }

    try (Connection conn = DriverManager.getConnection(url, props)) {
      StringBuilder sb = new StringBuilder();
      try (
        BufferedReader reader = getBufferedReaderForResource(SQL_DIR + operation + SQL_EXTENSION)) {
        String sqlCommand;
        while ((sqlCommand = reader.readLine()) != null) {
          sqlCommand = sqlCommand.trim();
          if (
            sqlCommand.length() == 0 || sqlCommand.startsWith("/") || sqlCommand.startsWith("*")
          ) {
            continue;
          }
          sb.append(sqlCommand);
        }
      }
      ResultSet rs;
      String[] sqlCommands = sb.toString().split(";");

      final String resultFile = getResultFilePath(operation);
      try (BufferedWriter br = new BufferedWriter(new FileWriter(resultFile))) {
        for (String command : sqlCommands) {
          try (PreparedStatement stmt = conn.prepareStatement(command)) {
            stmt.execute();
            rs = stmt.getResultSet();
            if (rs != null) {
              saveResultSet(rs, br);
            }
          }
          conn.commit();
        }
      }
    }
  }

  public static class MavenCoordinates {
    private String groupId = "org.apache.phoenix";
    private String artifactId;
    private String version;

    public MavenCoordinates() {
      super();
    }

    public String getGroupId() {
      return groupId;
    }

    public void setGroupId(String groupId) {
      this.groupId = groupId;
    }

    public String getArtifactId() {
      return artifactId;
    }

    public void setArtifactId(String artifactId) {
      this.artifactId = artifactId;
    }

    public String getVersion() {
      return version;
    }

    public void setVersion(String version) {
      this.version = version;
    }

    @Override
    public String toString() {
      return groupId + ":" + artifactId + ":" + version;
    }

  }

  /**
   * Represents a group of Maven artifacts that should be used together for a client version
   */
  public static class ClientVersionGroup {

    private final MavenCoordinates primaryArtifact;
    private final List<MavenCoordinates> allArtifacts;

    public ClientVersionGroup(MavenCoordinates primaryArtifact,
      List<MavenCoordinates> allArtifacts) {
      this.primaryArtifact = primaryArtifact;
      this.allArtifacts = allArtifacts;
    }

    public MavenCoordinates getPrimaryArtifact() {
      return primaryArtifact;
    }

    public List<MavenCoordinates> getAllArtifacts() {
      return allArtifacts;
    }

    @Override
    public String toString() {
      return "ClientVersionGroup{primary=" + primaryArtifact + ", artifacts=" + allArtifacts.size()
        + "}";
    }
  }
}
