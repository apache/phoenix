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
package org.apache.phoenix.compile;

import static org.apache.phoenix.query.QueryServices.SYSTEM_CATALOG_INDEXES_ENABLED;
import static org.apache.phoenix.query.QueryServicesOptions.DEFAULT_SYSTEM_CATALOG_INDEXES_ENABLED;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.phoenix.exception.SQLExceptionCode;
import org.apache.phoenix.exception.SQLExceptionInfo;
import org.apache.phoenix.execute.MutationState;
import org.apache.phoenix.expression.Expression;
import org.apache.phoenix.expression.LiteralExpression;
import org.apache.phoenix.index.vector.CentroidManager;
import org.apache.phoenix.jdbc.PhoenixConnection;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.jdbc.PhoenixStatement;
import org.apache.phoenix.jdbc.PhoenixStatement.Operation;
import org.apache.phoenix.optimize.DistanceMetric;
import org.apache.phoenix.parse.CreateIndexStatement;
import org.apache.phoenix.parse.NamedTableNode;
import org.apache.phoenix.parse.ParseNode;
import org.apache.phoenix.parse.StatelessTraverseAllParseNodeVisitor;
import org.apache.phoenix.parse.SubqueryParseNode;
import org.apache.phoenix.parse.TableName;
import org.apache.phoenix.schema.MetaDataClient;
import org.apache.phoenix.schema.PColumn;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTable.IndexType;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.SortOrder;
import org.apache.phoenix.schema.VectorIndexType;
import org.apache.phoenix.schema.tuple.MultiKeyValueTuple;
import org.apache.phoenix.schema.types.PArrayDataType;
import org.apache.phoenix.schema.types.PBoolean;
import org.apache.phoenix.schema.types.PBson;
import org.apache.phoenix.schema.types.PChar;
import org.apache.phoenix.schema.types.PCharArray;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.schema.types.PDate;
import org.apache.phoenix.schema.types.PDateArray;
import org.apache.phoenix.schema.types.PInteger;
import org.apache.phoenix.schema.types.PJson;
import org.apache.phoenix.schema.types.PNumericType;
import org.apache.phoenix.schema.types.PProtobuf;
import org.apache.phoenix.schema.types.PTime;
import org.apache.phoenix.schema.types.PTimeArray;
import org.apache.phoenix.schema.types.PTimestamp;
import org.apache.phoenix.schema.types.PTimestampArray;
import org.apache.phoenix.schema.types.PUnsignedDate;
import org.apache.phoenix.schema.types.PUnsignedDateArray;
import org.apache.phoenix.schema.types.PUnsignedTime;
import org.apache.phoenix.schema.types.PUnsignedTimeArray;
import org.apache.phoenix.schema.types.PUnsignedTimestamp;
import org.apache.phoenix.schema.types.PUnsignedTimestampArray;
import org.apache.phoenix.schema.types.PVarchar;
import org.apache.phoenix.schema.types.PVarcharArray;
import org.apache.phoenix.util.ByteUtil;
import org.apache.phoenix.util.EnvironmentEdgeManager;
import org.apache.phoenix.util.PhoenixRuntime;
import org.apache.phoenix.util.SchemaUtil;

public class CreateIndexCompiler {
  // The first generation of a vector index numbers its centroids from 0. A split at a lower ID
  // makes an empty region.
  private static final int MIN_VECTOR_SPLIT_CENTROID_ID = 1;

  private final PhoenixStatement statement;
  private final Operation operation;

  public CreateIndexCompiler(PhoenixStatement statement, Operation operation) {
    this.statement = statement;
    this.operation = operation;
  }

  /**
   * This is to check if the index where clause has a subquery
   */
  private static class IndexWhereParseNodeVisitor extends StatelessTraverseAllParseNodeVisitor {
    private boolean hasSubquery = false;

    @Override
    public Void visit(SubqueryParseNode node) throws SQLException {
      hasSubquery = true;
      return null;
    }
  }

  private String getValue(PDataType type) {
    if (type instanceof PNumericType) {
      return "0";
    } else if (type instanceof PChar || type instanceof PVarchar) {
      return "'a'";
    } else if (
      type instanceof PDate || type instanceof PUnsignedDate || type instanceof PTime
        || type instanceof PUnsignedTime || type instanceof PTimestamp
        || type instanceof PUnsignedTimestamp
    ) {
      Timestamp now = new Timestamp(EnvironmentEdgeManager.currentTimeMillis());
      return "TO_DATE('" + now + "','yyyy-MM-dd HH:mm:ss.SSS', 'PST')";
    } else if (type instanceof PBoolean) {
      return "TRUE";
    } else if (
      type instanceof PDateArray || type instanceof PUnsignedDateArray || type instanceof PTimeArray
        || type instanceof PUnsignedTimeArray || type instanceof PTimestampArray
        || type instanceof PUnsignedTimestampArray
    ) {
      return "ARRAY[" + getValue(PDate.INSTANCE) + "]";
    } else if (type instanceof PCharArray || type instanceof PVarcharArray) {
      // A fixed element keeps the probe row deterministic. The scalar VARCHAR and CHAR cases use
      // the same value.
      return "ARRAY[" + getValue(PVarchar.INSTANCE) + "]";
    } else if (type instanceof PArrayDataType) {
      return "ARRAY" + type.getSampleValue().toString();
    } else if (type instanceof PJson || type instanceof PBson) {
      return "'{\"a\":\"b\"}'";
    } else if (type instanceof PProtobuf) {
      return "X'0000007B'";
    } else {
      return "0123";
    }
  }

  /**
   * Verifies that index WHERE clause does not include a subquery and it can be evaluated on a
   * single data table row.
   */
  private void verifyIndexWhere(ParseNode indexWhere, StatementContext context,
    TableName dataTableName) throws SQLException {
    if (indexWhere == null) {
      return;
    }
    // Verify that index WHERE clause does not include a subquery
    PhoenixConnection connection = context.getConnection();
    IndexWhereParseNodeVisitor indexWhereParseNodeVisitor = new IndexWhereParseNodeVisitor();
    indexWhere.accept(indexWhereParseNodeVisitor);
    if (indexWhereParseNodeVisitor.hasSubquery) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_INDEX_WHERE_WITH_SUBQUERY).build()
        .buildException();
    }

    // Verify that index WHERE clause can be evaluated on a single data table row

    // Convert the index WHERE ParseNode to an Expression
    ExpressionCompiler expressionCompiler = new ExpressionCompiler(context);
    Expression indexWhereExpression = indexWhere.accept(expressionCompiler);
    // if table name has lowercase characters, query would provide escaped table name
    // so we need to unescape it to be able to lookup the ptable in the cache.
    PTable dataTable =
      connection.getTable(SchemaUtil.getUnEscapedFullName(dataTableName.toString()));

    // Create a full data table row. Skip generating values for view constants as they
    // will be generated by the Upsert compiler
    boolean autoCommit = connection.getAutoCommit();
    connection.setAutoCommit(false);
    StringBuilder stringBuilder = new StringBuilder("UPSERT INTO ");
    stringBuilder.append(dataTableName);
    int startingColumnIndex = dataTable.getBucketNum() != null ? 1 : 0;
    startingColumnIndex += dataTable.getTenantId() != null ? 1 : 0;
    stringBuilder.append(" (");
    PColumn column;
    byte[] value;
    int i = startingColumnIndex;
    for (; i < dataTable.getColumns().size() - 1; i++) {
      column = dataTable.getColumns().get(i);
      value = column.getViewConstant();
      if (value == null) {
        stringBuilder.append(SchemaUtil.getEscapedArgument(column.getName().getString()) + ",");
      }
    }
    column = dataTable.getColumns().get(i);
    value = column.getViewConstant();
    if (value == null) {
      stringBuilder.append(SchemaUtil.getEscapedArgument(column.getName().getString()) + ")");
    } else {
      stringBuilder.append(")");
    }

    stringBuilder.append(" Values(");
    i = startingColumnIndex;
    for (; i < dataTable.getColumns().size() - 1; i++) {
      column = dataTable.getColumns().get(i);
      value = column.getViewConstant();
      if (value == null) {
        PDataType dataType = column.getDataType();
        stringBuilder.append(getValue(dataType) + ",");
      }
    }
    column = dataTable.getColumns().get(i);
    value = column.getViewConstant();
    if (value == null) {
      PDataType dataType = column.getDataType();
      stringBuilder.append(getValue(dataType) + ")");
    } else {
      stringBuilder.append(")");
    }

    try (
      PreparedStatement ps = context.getConnection().prepareStatement(stringBuilder.toString())) {
      ps.execute();
      Iterator<Pair<byte[], List<Cell>>> dataTableNameAndMutationIterator =
        PhoenixRuntime.getUncommittedDataIterator(connection);
      Pair<byte[], List<Cell>> dataTableNameAndMutation = null;
      while (dataTableNameAndMutationIterator.hasNext()) {
        dataTableNameAndMutation = dataTableNameAndMutationIterator.next();
        if (
          java.util.Arrays.equals(dataTableNameAndMutation.getFirst(),
            dataTable.getPhysicalName().getBytes())
        ) {
          break;
        } else {
          dataTableNameAndMutation = null;
        }
      }
      if (dataTableNameAndMutation == null) {
        throw new RuntimeException("Unexpected result from "
          + "PhoenixRuntime#getUncommittedDataIterator for " + dataTableName);
      }

      // Evaluate the WHERE expression on the data table row
      ImmutableBytesWritable ptr = new ImmutableBytesWritable();
      ptr.set(ByteUtil.EMPTY_BYTE_ARRAY);
      List<Cell> cols = dataTableNameAndMutation.getSecond();
      Collections.sort(cols, CellComparator.getInstance());
      MultiKeyValueTuple tuple = new MultiKeyValueTuple(cols);
      if (!indexWhereExpression.evaluate(tuple, ptr)) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.CANNOT_EVALUATE_INDEX_WHERE).build()
          .buildException();
      }
    } finally {
      connection.setAutoCommit(autoCommit);
    }
  }

  public MutationPlan compile(final CreateIndexStatement create) throws SQLException {
    final PhoenixConnection connection = statement.getConnection();
    verifyDataTable(connection, create.getTable());
    final ColumnResolver resolver =
      FromCompiler.getResolverForCreateIndex(create, connection, create.getUdfParseNodes());
    Scan scan = new Scan();
    final StatementContext context =
      new StatementContext(statement, resolver, scan, new SequenceManager(statement));
    verifyIndexWhere(create.getWhere(), context, create.getTable().getName());
    ExpressionCompiler expressionCompiler = new ExpressionCompiler(context);
    final PTable.VectorIndex vectorIndex = create.getIndexType() == IndexType.VECTOR_GLOBAL
      || create.getIndexType() == IndexType.VECTOR_LOCAL
        ? verifyVectorIndex(create, context)
        : null;
    List<ParseNode> splitNodes = create.getSplitNodes();
    if (
      create.getIndexType() == IndexType.LOCAL || create.getIndexType() == IndexType.VECTOR_LOCAL
    ) {
      if (!splitNodes.isEmpty()) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.CANNOT_SPLIT_LOCAL_INDEX).build()
          .buildException();
      }
      List<Pair<String, Object>> list =
        create.getProps() != null ? create.getProps().get("") : null;
      if (list != null) {
        for (Pair<String, Object> pair : list) {
          if (pair.getFirst().equals(PhoenixDatabaseMetaData.SALT_BUCKETS)) {
            throw new SQLExceptionInfo.Builder(SQLExceptionCode.CANNOT_SALT_LOCAL_INDEX).build()
              .buildException();
          }
        }
      }
    }
    final byte[][] splits = new byte[splitNodes.size()][];
    Set<Integer> centroidSplits = new HashSet<>();
    for (int i = 0; i < splits.length; i++) {
      ParseNode node = splitNodes.get(i);
      if (!node.isStateless()) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.SPLIT_POINT_NOT_CONSTANT)
          .setMessage("Node: " + node).build().buildException();
      }
      LiteralExpression expression = (LiteralExpression) node.accept(expressionCompiler);
      splits[i] = create.getIndexType() == IndexType.VECTOR_GLOBAL
        ? getCentroidSplit(expression, centroidSplits)
        : expression.getBytes();
    }
    final MetaDataClient client = new MetaDataClient(connection);

    return new BaseMutationPlan(context, operation) {
      @Override
      public MutationState execute() throws SQLException {
        return client.createIndex(create, splits, vectorIndex);
      }

      @Override
      public ExplainPlan getExplainPlan() throws SQLException {
        return new ExplainPlan(Collections.singletonList("CREATE INDEX"));
      }

    };
  }

  /**
   * Validates a vector index definition and returns the index parameters to write to
   * SYSTEM.CATALOG. The data table must not be a view or a transactional table. The index must have
   * one ascending vector expression. The dimension of that expression must be known at compile
   * time. The metric and the algorithm must be supported. The index consistency must not be
   * eventual. Each algorithm accepts only its own options. IVF requires {@code lists > 0} and
   * {@code sample_size >= lists}. HNSW rejects INCLUDE columns, data tables with a ROW_TIMESTAMP
   * column, and names that a region server cannot resolve.
   */
  private PTable.VectorIndex verifyVectorIndex(CreateIndexStatement create,
    StatementContext context) throws SQLException {
    PTable dataTable = context.getResolver().getTables().get(0).getTable();
    if (dataTable.getType() == PTableType.VIEW) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("Vector indexes are not supported on views").build().buildException();
    }
    if (dataTable.isTransactional()) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.VECTOR_INDEX_ON_TRANSACTIONAL_TABLE)
        .setSchemaName(dataTable.getSchemaName().getString())
        .setTableName(dataTable.getTableName().getString()).build().buildException();
    }

    List<Pair<ParseNode, SortOrder>> pairs =
      create.getIndexConstraint().getParseNodeAndSortOrderList();
    if (pairs.size() != 1) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("A vector index must index exactly one vector expression. Found: "
          + pairs.size() + " expressions")
        .build().buildException();
    }
    ParseNode node = pairs.get(0).getFirst();
    if (pairs.get(0).getSecond() == SortOrder.DESC) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("The vector expression of a vector index cannot be declared DESC").build()
        .buildException();
    }
    Expression vectorExpr = StatementNormalizer.normalize(node, context.getResolver())
      .accept(new ExpressionCompiler(context));
    if (!vectorExpr.getDataType().isVectorType()) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.VECTOR_INDEX_ON_NON_VECTOR_TYPE)
        .setMessage(
          "Expression '" + node + "' has type " + vectorExpr.getDataType().getSqlTypeName())
        .build().buildException();
    }
    Integer dimension = vectorExpr.getMaxLength();
    if (dimension == null || dimension <= 0) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("The vector expression dimension must be known at compile time").build()
        .buildException();
    }

    String metric = create.getVectorMetric();
    DistanceMetric distanceMetric = metric == null ? null : DistanceMetric.fromString(metric);
    if (distanceMetric == null) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.UNSUPPORTED_VECTOR_DISTANCE_METRIC)
        .setMessage(String.valueOf(metric)).build().buildException();
    }
    String algorithm = create.getVectorAlgorithm();
    VectorIndexType type = VectorIndexType.fromAlgorithm(algorithm);
    if (type == null) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.UNSUPPORTED_VECTOR_INDEX_ALGORITHM)
        .setMessage(String.valueOf(algorithm)).build().buildException();
    }
    if (create.getIndexConsistency() != null && create.getIndexConsistency().isAsynchronous()) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("Vector indexes do not support CONSISTENCY=" + create.getIndexConsistency())
        .build().buildException();
    }
    PTable.VectorIndex.Builder vectorIndex = new PTable.VectorIndex.Builder()
      .setAlgorithm(type.name()).setDistanceMetric(distanceMetric.name()).setDimension(dimension);
    if (type == VectorIndexType.IVF) {
      rejectOptions(type, create.getVectorM(), CreateIndexStatement.VECTOR_M_OPTION,
        create.getVectorEfConstruction(), CreateIndexStatement.VECTOR_EF_CONSTRUCTION_OPTION,
        create.getVectorAlpha(), CreateIndexStatement.VECTOR_ALPHA_OPTION,
        create.getVectorQuantization(), CreateIndexStatement.VECTOR_QUANTIZATION_OPTION,
        create.getVectorPqSegments(), CreateIndexStatement.VECTOR_PQ_SEGMENTS_OPTION);
      if (create.getVectorLists() == null || create.getVectorSampleSize() == null) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
          .setMessage("IVF requires lists and sample_size").build().buildException();
      }
      int lists = parseInt(CreateIndexStatement.VECTOR_LISTS_OPTION, create.getVectorLists(), 0);
      int sampleSize =
        parseInt(CreateIndexStatement.VECTOR_SAMPLE_SIZE_OPTION, create.getVectorSampleSize(), 0);
      if (lists <= 0 || sampleSize < lists) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
          .setMessage("lists=" + lists + ", sample_size=" + sampleSize).build().buildException();
      }
      return vectorIndex.setIvfLists(lists).setIvfSampleSize(sampleSize).build();
    }

    rejectOptions(type, create.getVectorLists(), CreateIndexStatement.VECTOR_LISTS_OPTION,
      create.getVectorSampleSize(), CreateIndexStatement.VECTOR_SAMPLE_SIZE_OPTION);
    // An HNSW index keeps graph segments, not index rows. A query reads the other columns from the
    // data rows, so covered columns have no use.
    if (!create.getIncludeColumns().isEmpty()) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.HNSW_INCLUDE_NOT_SUPPORTED).build()
        .buildException();
    }
    // On open, a region replays the rows with cell timestamps after the replay start of its
    // segments. A ROW_TIMESTAMP can give a new row an older timestamp, so the replay would miss it.
    if (dataTable.getRowTimestampColPos() != -1) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.HNSW_ROW_TIMESTAMP_NOT_SUPPORTED)
        .setSchemaName(dataTable.getSchemaName().getString())
        .setTableName(dataTable.getTableName().getString()).build().buildException();
    }
    // A region server finds the index and its data table by full name. It splits a full name into
    // the schema and the table name at the first separator. It also removes a view prefix from an
    // index name, up to '#'. Thus HNSW rejects names that do not split back into the same parts.
    String schema = dataTable.getSchemaName().getString();
    String index = create.getIndexTableName().getTableName();
    String indexName = SchemaUtil.getTableName(schema, index);
    if (
      !resolvable(schema, dataTable.getTableName().getString()) || !resolvable(schema, index)
        || !indexName.equals(CentroidManager.getCentroidIndexName(indexName))
    ) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("HNSW indexes do not support the names of " + indexName + " on "
          + dataTable.getName() + ": a schema cannot contain '.' or ':', a table name cannot"
          + " contain ':', a table name without a schema cannot contain '.', and an index name"
          + " cannot contain '#'")
        .build().buildException();
    }
    double alpha = DEFAULT_HNSW_ALPHA;
    if (create.getVectorAlpha() != null) {
      try {
        alpha = Double.parseDouble(create.getVectorAlpha().trim());
      } catch (NumberFormatException e) {
        throw invalidParam(CreateIndexStatement.VECTOR_ALPHA_OPTION + " must be a number, but was: "
          + create.getVectorAlpha());
      }
    }
    // Every codec builds the graph from float32 vectors, so no codec depends on the vector type
    PTable.VectorIndex hnsw = vectorIndex
      .setHnswM(parseInt(CreateIndexStatement.VECTOR_M_OPTION, create.getVectorM(), DEFAULT_HNSW_M))
      .setHnswEfConstruction(parseInt(CreateIndexStatement.VECTOR_EF_CONSTRUCTION_OPTION,
        create.getVectorEfConstruction(), DEFAULT_HNSW_EF_CONSTRUCTION))
      .setHnswAlpha(alpha)
      .setQuantizationType(create.getVectorQuantization() == null
        ? "NONE"
        : create.getVectorQuantization().trim().toUpperCase(Locale.ROOT))
      .setPqSegments(create.getVectorPqSegments() == null
        ? null
        : parseInt(CreateIndexStatement.VECTOR_PQ_SEGMENTS_OPTION, create.getVectorPqSegments(), 0))
      .build();
    validateHnswIndex(hnsw);
    return hnsw;
  }

  // Returns true if the full name splits back into the same schema and table name
  private static boolean resolvable(String schema, String table) {
    String fullName = SchemaUtil.getTableName(schema, table);
    return schema.equals(SchemaUtil.getSchemaNameFromFullName(fullName))
      && table.equals(SchemaUtil.getTableNameFromFullName(fullName));
  }

  /**
   * Checks the parameters of an HNSW index. The client calls it for CREATE VECTOR INDEX. The server
   * calls it again before it writes the index metadata to SYSTEM.CATALOG. HNSW does not support
   * INNER_PRODUCT. JVector DOT_PRODUCT gives correct results only for unit vectors, and its
   * searches drop candidates with negative scores.
   */
  public static void validateHnswIndex(PTable.VectorIndex vi) throws SQLException {
    // The region server maps only the exact names L2 and COSINE to a JVector similarity function
    String metric = vi.getDistanceMetric();
    if (!DistanceMetric.L2.name().equals(metric) && !DistanceMetric.COSINE.name().equals(metric)) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.UNSUPPORTED_VECTOR_DISTANCE_METRIC)
        .setMessage(DistanceMetric.fromString(metric) == DistanceMetric.INNER_PRODUCT
          ? metric + " is not supported for algorithm " + VectorIndexType.HNSW
          : String.valueOf(metric))
        .build().buildException();
    }
    Integer dimension = vi.getDimension();
    if (dimension == null || dimension <= 0) {
      throw invalidParam("The vector dimension must be positive, but was: " + dimension);
    }
    checkRange(CreateIndexStatement.VECTOR_M_OPTION, vi.getHnswM(), 4, 64);
    checkRange(CreateIndexStatement.VECTOR_EF_CONSTRUCTION_OPTION, vi.getHnswEfConstruction(), 16,
      512);
    Double alpha = vi.getHnswAlpha();
    if (alpha == null || !(alpha >= 1.0 && alpha <= 2.0)) {
      throw invalidParam(CreateIndexStatement.VECTOR_ALPHA_OPTION
        + " must be between 1.0 and 2.0, but was: " + alpha);
    }
    String quantization = vi.getQuantizationType();
    if (!"NONE".equals(quantization) && !"SQ8".equals(quantization) && !"PQ".equals(quantization)) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.UNSUPPORTED_VECTOR_QUANTIZATION_TYPE)
        .setMessage(quantization + ". Supported types are NONE, SQ8, and PQ.").build()
        .buildException();
    }
    Integer pqSegments = vi.getPqSegments();
    if ("PQ".equals(quantization) && pqSegments == null) {
      throw invalidParam("PQ_SEGMENTS must be specified when QUANTIZATION is 'PQ'");
    }
    if (!"PQ".equals(quantization) && pqSegments != null) {
      throw invalidParam("PQ_SEGMENTS is valid only when QUANTIZATION is 'PQ'");
    }
    if (pqSegments != null) {
      checkRange(CreateIndexStatement.VECTOR_PQ_SEGMENTS_OPTION, pqSegments, 1, 256);
      if (dimension % pqSegments != 0) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.VECTOR_QUANTIZATION_DIMENSION_MISMATCH)
          .setMessage("dimension=" + dimension + ", pq_segments=" + pqSegments).build()
          .buildException();
      }
    }
  }

  private static final int DEFAULT_HNSW_M = 16;
  private static final int DEFAULT_HNSW_EF_CONSTRUCTION = 100;
  private static final double DEFAULT_HNSW_ALPHA = 1.2;

  /**
   * Rejects the index options that the specified algorithm does not support. The arguments are
   * pairs of an option value and its name. A null value means that the user did not set the option.
   */
  private static void rejectOptions(VectorIndexType type, Object... valuesAndNames)
    throws SQLException {
    for (int i = 0; i < valuesAndNames.length; i += 2) {
      if (valuesAndNames[i] != null) {
        throw new SQLExceptionInfo.Builder(SQLExceptionCode.VECTOR_ALGORITHM_PARAM_MISMATCH)
          .setMessage(valuesAndNames[i + 1] + " is not valid for algorithm " + type).build()
          .buildException();
      }
    }
  }

  private static int parseInt(String name, String value, int defaultValue) throws SQLException {
    if (value == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      throw invalidParam(name + " must be an integer, but was: " + value);
    }
  }

  private static void checkRange(String name, Integer value, int min, int max) throws SQLException {
    if (value == null || value < min || value > max) {
      throw invalidParam(name + " must be between " + min + " and " + max + ", but was: " + value);
    }
  }

  private static SQLException invalidParam(String message) {
    return new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
      .setMessage(message).build().buildException();
  }

  /**
   * Returns the split key for one SPLIT ON value of a vector index. The value is a centroid ID of
   * the first generation. The split key is the INTEGER encoding of that ID. Phoenix pads the key
   * with zero bytes for the other key columns. A split at ID n puts the posting lists below n in
   * one region and the other posting lists in the next region. The first generation numbers its
   * centroids from 0. Thus a split at 0 or below makes a region that never gets rows.
   */
  private static byte[] getCentroidSplit(LiteralExpression expression, Set<Integer> seen)
    throws SQLException {
    Object value = expression.getValue();
    if (
      !(value instanceof Integer || value instanceof Long || value instanceof Short
        || value instanceof Byte)
    ) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage(
          "SPLIT ON values of a vector index must be INTEGER centroid IDs. Found: " + expression)
        .build().buildException();
    }
    long id = ((Number) value).longValue();
    if (id < MIN_VECTOR_SPLIT_CENTROID_ID || id > Integer.MAX_VALUE) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("SPLIT ON centroid IDs of a vector index must be from "
          + MIN_VECTOR_SPLIT_CENTROID_ID + " to " + Integer.MAX_VALUE + ". Found: " + id)
        .build().buildException();
    }
    if (!seen.add((int) id)) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.INVALID_VECTOR_INDEX_PARAMS)
        .setMessage("SPLIT ON of a vector index has the centroid ID " + id + " more than once")
        .build().buildException();
    }
    return PInteger.INSTANCE.toBytes((int) id);
  }

  /**
   * Helper method to validate CREATE INDEX statements on SYSTEM tables. 1. Pass if scheme name not
   * provided, assumption is - it not a SYSTEM table. 2. Fail if SYSTEM_CATALOG_INDEXES_ENABLED not
   * enabled 3. Fail if table other than SYSTEM.CATALOG
   */
  private void verifyDataTable(PhoenixConnection connection, NamedTableNode table)
    throws SQLException {
    Configuration conf = connection.getQueryServices().getConfiguration();
    boolean catalogIndexesEnabled =
      conf.getBoolean(SYSTEM_CATALOG_INDEXES_ENABLED, DEFAULT_SYSTEM_CATALOG_INDEXES_ENABLED);

    TableName tableName = table.getName();
    if (tableName.getSchemaName() == null) {
      return;
    }
    if (
      tableName.getSchemaName().equalsIgnoreCase(PhoenixDatabaseMetaData.SYSTEM_SCHEMA_NAME)
        && !catalogIndexesEnabled
    ) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.SYSTEM_TABLE_INDEXES_NOT_ENABLED).build()
        .buildException();
    }

    if (
      tableName.getSchemaName().equalsIgnoreCase(PhoenixDatabaseMetaData.SYSTEM_SCHEMA_NAME)
        && !tableName.getTableName().equalsIgnoreCase(PhoenixDatabaseMetaData.SYSTEM_CATALOG_TABLE)
    ) {
      throw new SQLExceptionInfo.Builder(SQLExceptionCode.CANNOT_INDEX_SYSTEM_TABLE).build()
        .buildException();
    }
  }
}
