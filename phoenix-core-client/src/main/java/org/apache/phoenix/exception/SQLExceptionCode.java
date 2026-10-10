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
package org.apache.phoenix.exception;

import static org.apache.phoenix.coprocessorclient.BaseScannerRegionObserverConstants.PHOENIX_MAX_LOOKBACK_AGE_CONF_KEY;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.CHANGE_DETECTION_ENABLED;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.SALT_BUCKETS;
import static org.apache.phoenix.jdbc.PhoenixDatabaseMetaData.TTL;

import java.sql.BatchUpdateException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.Map;
import org.apache.phoenix.coprocessorclient.MetaDataProtocol;
import org.apache.phoenix.hbase.index.util.IndexManagementUtil;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.query.QueryConstants;
import org.apache.phoenix.query.QueryServices;
import org.apache.phoenix.schema.AmbiguousColumnException;
import org.apache.phoenix.schema.AmbiguousTableException;
import org.apache.phoenix.schema.ColumnAlreadyExistsException;
import org.apache.phoenix.schema.ColumnFamilyNotFoundException;
import org.apache.phoenix.schema.ColumnNotFoundException;
import org.apache.phoenix.schema.ConcurrentTableMutationException;
import org.apache.phoenix.schema.FunctionAlreadyExistsException;
import org.apache.phoenix.schema.FunctionNotFoundException;
import org.apache.phoenix.schema.IndexNotFoundException;
import org.apache.phoenix.schema.MaxMutationSizeBytesExceededException;
import org.apache.phoenix.schema.MaxMutationSizeExceededException;
import org.apache.phoenix.schema.MaxPhoenixColumnSizeExceededException;
import org.apache.phoenix.schema.PTable;
import org.apache.phoenix.schema.PTableType;
import org.apache.phoenix.schema.ReadOnlyTableException;
import org.apache.phoenix.schema.SchemaAlreadyExistsException;
import org.apache.phoenix.schema.SchemaNotFoundException;
import org.apache.phoenix.schema.SequenceAlreadyExistsException;
import org.apache.phoenix.schema.SequenceNotFoundException;
import org.apache.phoenix.schema.StaleRegionBoundaryCacheException;
import org.apache.phoenix.schema.TableAlreadyExistsException;
import org.apache.phoenix.schema.TableNotFoundException;
import org.apache.phoenix.schema.TypeMismatchException;
import org.apache.phoenix.schema.types.PDataType;
import org.apache.phoenix.util.MetaDataUtil;

import org.apache.phoenix.thirdparty.com.google.common.collect.Maps;

/**
 * Various SQLException Information. Including a vendor-specific errorcode and a standard SQLState.
 * @since 1.0
 */
public enum SQLExceptionCode {

  /**
   * Connection Exception (errorcode 01, sqlstate 08)
   */
  IO_EXCEPTION(101, "08000", "Unexpected IO exception."),
  MALFORMED_CONNECTION_URL(102, "08001", "Malformed connection url."),
  CANNOT_ESTABLISH_CONNECTION(103, "08004", "Unable to establish connection."),

  /**
   * Data Exception (errorcode 02, sqlstate 22)
   */
  ILLEGAL_DATA(201, "22000", "Illegal data."),
  DIVIDE_BY_ZERO(202, "22012", "Divide by zero."),
  TYPE_MISMATCH(203, "22005", "Type mismatch.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new TypeMismatchException(info.getMessage());
    }
  }),
  VALUE_IN_UPSERT_NOT_CONSTANT(204, "22008", "Values in UPSERT must evaluate to a constant."),
  MALFORMED_URL(205, "22009", "Malformed URL."),
  DATA_EXCEEDS_MAX_CAPACITY(206, "22003", "The data exceeds the max capacity for the data type."),
  MISSING_MAX_LENGTH(207, "22004", "Max length must be specified for type."),
  NONPOSITIVE_MAX_LENGTH(208, "22006", "Max length must have a positive length for type."),
  VECTOR_DIMENSION_EXCEEDED(210, "22003", "Vector dimension exceeds the configured maximum."),
  VECTOR_DIMENSION_MISMATCH(211, "22000", "Vector dimensions do not match."),
  DECIMAL_PRECISION_OUT_OF_RANGE(209, "22003",
    "Decimal precision outside of range. Should be within 1 and " + PDataType.MAX_PRECISION + "."),
  SERVER_ARITHMETIC_ERROR(212, "22012", "Arithmetic error on server."),
  VALUE_OUTSIDE_RANGE(213, "22003", "Value outside range."),
  VALUE_IN_LIST_NOT_CONSTANT(214, "22008", "Values in IN must evaluate to a constant."),
  SINGLE_ROW_SUBQUERY_RETURNS_MULTIPLE_ROWS(215, "22015",
    "Single-row sub-query returns more than one row."),
  SUBQUERY_RETURNS_DIFFERENT_NUMBER_OF_FIELDS(216, "22016",
    "Sub-query must return the same number of fields as the left-hand-side expression of 'IN'."),
  AMBIGUOUS_JOIN_CONDITION(217, "22017",
    "Ambiguous or non-equi join condition specified. Consider using table list with where clause."),
  CONSTRAINT_VIOLATION(218, "23018", "Constraint violation."),
  SUBQUERY_SELECT_LIST_COLUMN_MUST_HAS_ALIAS(219, "23019",
    "Every column in subquery select lists must has alias when used for join."),
  ROW_KEY_OUT_OF_SCAN_RANGE(220, "23020", "Row key is out of scan start/stop key boundaries"),
  INVALID_TOTAL_SEGMENTS_VALUE(221, "23021", "TOTAL_SEGMENTS() value must be greater than 0"),

  CONCURRENT_TABLE_MUTATION(301, "23000", "Concurrent modification to table.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new ConcurrentTableMutationException(info.getSchemaName(), info.getTableName());
    }
  }),
  CANNOT_INDEX_COLUMN_ON_TYPE(302, "23100", "The column cannot be index due to its type."),
  INVALID_INDEX_WHERE_WITH_SUBQUERY(303, "23101", " Index where clause cannot include a subquery."),
  CANNOT_EVALUATE_INDEX_WHERE(304, "23102",
    "Invalid index where clause. It cannot be evaluated on a data table row."),
  SYSTEM_TABLE_INDEXES_NOT_ENABLED(305, "23103",
    "Invalid index on table. Indexes on SYSTEM tables are not enabled."),
  CANNOT_INDEX_SYSTEM_TABLE(306, "23104",
    "Invalid index on table. SYSTEM Indexes can only be on SYSTEM.CATALOG table."),
  VECTOR_INDEX_ON_NON_VECTOR_TYPE(307, "23105",
    "Vector index can only be created on an expression of VECTOR type."),
  UNSUPPORTED_VECTOR_INDEX_ALGORITHM(309, "23107", "Unsupported vector index algorithm: "),
  UNSUPPORTED_VECTOR_DISTANCE_METRIC(310, "23108", "Unsupported vector distance metric: "),
  INVALID_VECTOR_INDEX_PARAMS(311, "23109", "Invalid vector index parameters: "),
  VECTOR_INDEX_ON_TRANSACTIONAL_TABLE(312, "23110",
    "Vector indexes are not supported on transactional tables."),
  UNSUPPORTED_VECTOR_QUANTIZATION_TYPE(313, "23111", "Unsupported vector quantization type: "),
  VECTOR_QUANTIZATION_DIMENSION_MISMATCH(314, "23112",
    "Vector dimension is not evenly divisible by segments: "),
  VECTOR_ALGORITHM_PARAM_MISMATCH(315, "23113",
    "Vector index parameter is not valid for the specified algorithm: "),
  HNSW_INCLUDE_NOT_SUPPORTED(316, "23114", "INCLUDE is not supported for HNSW vector indexes."),
  HNSW_ROW_TIMESTAMP_NOT_SUPPORTED(317, "23115",
    "HNSW vector indexes are not supported on tables with a ROW_TIMESTAMP column."),
  /**
   * Invalid Cursor State (errorcode 04, sqlstate 24)
   */
  CURSOR_BEFORE_FIRST_ROW(401, "24015", "Cursor before first row."),
  CURSOR_PAST_LAST_ROW(402, "24016", "Cursor past last row."),

  /**
   * Syntax Error or Access Rule Violation (errorcode 05, sqlstate 42)
   */
  AMBIGUOUS_TABLE(501, "42000",
    "Table name exists in more than one table schema and is used without being qualified.",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new AmbiguousTableException(info.getTableName(), info.getRootCause());
      }
    }),
  AMBIGUOUS_COLUMN(502, "42702", "Column reference ambiguous or duplicate names.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new AmbiguousColumnException(info.getColumnName(), info.getRootCause());
    }
  }),
  INDEX_MISSING_PK_COLUMNS(503, "42602", "Index table missing PK Columns."),
  COLUMN_NOT_FOUND(504, "42703", "Undefined column.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new ColumnNotFoundException(info.getSchemaName(), info.getTableName(),
        info.getFamilyName(), info.getColumnName());
    }
  }),
  READ_ONLY_TABLE(505, "42000", "Table is read only.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new ReadOnlyTableException(info.getMessage(), info.getSchemaName(),
        info.getTableName(), info.getFamilyName());
    }
  }),
  CANNOT_DROP_PK(506, "42817", "Primary key column may not be dropped."),
  PRIMARY_KEY_MISSING(509, "42888", "The table does not have a primary key."),
  PRIMARY_KEY_ALREADY_EXISTS(510, "42889", "The table already has a primary key."),
  ORDER_BY_NOT_IN_SELECT_DISTINCT(511, "42890",
    "All ORDER BY expressions must appear in SELECT DISTINCT:"),
  INVALID_PRIMARY_KEY_CONSTRAINT(512, "42891",
    "Invalid column reference in primary key constraint."),
  ARRAY_NOT_ALLOWED_IN_PRIMARY_KEY(513, "42892",
    "Array type not allowed as primary key constraint."),
  COLUMN_EXIST_IN_DEF(514, "42892",
    "A duplicate column name was detected in the object definition or ALTER TABLE/VIEW statement.",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new ColumnAlreadyExistsException(info.getSchemaName(), info.getTableName(),
          info.getColumnName());
      }
    }),
  ORDER_BY_ARRAY_NOT_SUPPORTED(515, "42893", "ORDER BY of an array type is not allowed."),
  NON_EQUALITY_ARRAY_COMPARISON(516, "42894", "Array types may only be compared using = or !=."),
  /**
   * Invalid Transaction State (errorcode 05, sqlstate 25)
   */
  READ_ONLY_CONNECTION(518, "25502", "Mutations are not permitted for a read-only connection."),

  VARBINARY_ARRAY_NOT_SUPPORTED(519, "42896", "VARBINARY ARRAY is not supported."),

  /**
   * Expression Index exceptions.
   */
  AGGREGATE_EXPRESSION_NOT_ALLOWED_IN_INDEX(520, "42897",
    "Aggregate expression not allowed in an index."),
  NON_DETERMINISTIC_EXPRESSION_NOT_ALLOWED_IN_INDEX(521, "42898",
    "Non-deterministic expression not allowed in an index."),
  STATELESS_EXPRESSION_NOT_ALLOWED_IN_INDEX(522, "42899",
    "Stateless expression not allowed in an index."),

  /**
   * Transaction exceptions.
   */
  TRANSACTION_CONFLICT_EXCEPTION(523, "42900",
    "Transaction aborted due to conflict with other mutations."),
  TRANSACTION_EXCEPTION(524, "42901", "Transaction aborted due to error."),

  /**
   * Union All related errors
   */
  SELECT_COLUMN_NUM_IN_UNIONALL_DIFFS(525, "42902",
    "SELECT column number differs in a Union All query is not allowed."),
  SELECT_COLUMN_TYPE_IN_UNIONALL_DIFFS(526, "42903",
    "SELECT column types differ in a Union All query is not allowed."),

  /**
   * Row timestamp column related errors
   */
  ROWTIMESTAMP_ONE_PK_COL_ONLY(527, "42904",
    "Only one column that is part of the primary key can be declared as a ROW_TIMESTAMP."),
  ROWTIMESTAMP_PK_COL_ONLY(528, "42905",
    "Only columns part of the primary key can be declared as a ROW_TIMESTAMP."),
  ROWTIMESTAMP_CREATE_ONLY(529, "42906",
    "A column can be added as ROW_TIMESTAMP only in CREATE TABLE."),
  ROWTIMESTAMP_COL_INVALID_TYPE(530, "42907",
    "A column can be added as ROW_TIMESTAMP only if it is of type DATE, BIGINT, TIME OR TIMESTAMP."),
  ROWTIMESTAMP_NOT_ALLOWED_ON_VIEW(531, "42908",
    "Declaring a column as row_timestamp is not allowed for views."),
  INVALID_SCN(532, "42909", "Value of SCN cannot be less than zero."),
  INVALID_REPLAY_AT(533, "42910", "Value of REPLAY_AT cannot be less than zero."),
  UNEQUAL_SCN_AND_BUILD_INDEX_AT(534, "42911",
    "If both specified, values of CURRENT_SCN and BUILD_INDEX_AT must be equal."),
  ONLY_INDEX_UPDATABLE_AT_SCN(535, "42912",
    "Only an index may be updated when the BUILD_INDEX_AT property is specified"),
  PARENT_TABLE_NOT_FOUND(536, "42913",
    "Can't drop the index because the parent table in the DROP statement is incorrect."),
  CANNOT_QUERY_TABLE_WITH_SCN_OLDER_THAN_MAX_LOOKBACK_AGE(538, "42915",
    "Cannot use SCN to look further back in the past beyond the configured max lookback age"),

  COMPARISON_UNSUPPORTED(539, "42915", "Comparison not supported for the datatype."),
  INVALID_JSON_DATA(540, "42916", "Invalid json data."),
  JSON_FRAGMENT_NOT_ALLOWED_IN_INDEX_EXPRESSION(541, "42917",
    "Functions returning JSON fragments are not allowed in Index Expression."),
  AGGREGATE_EXPRESSION_NOT_ALLOWED_IN_CONDITIONAL_TTL(542, "42918",
    "Aggregate expression not allowed in a conditional TTL expression."),
  CANNOT_SET_CONDITIONAL_TTL_ON_TABLE_WITH_MULTIPLE_COLUMN_FAMILIES(543, "42919",
    "Cannot set conditional TTL on table with multiple column families."),

  CANNOT_DROP_COL_REFERENCED_IN_CONDITIONAL_TTL(544, "42920",
    "Cannot drop column referenced in conditional TTL expression."),
  /**
   * HBase and Phoenix specific implementation defined sub-classes. Column family related
   * exceptions. For the following exceptions, use errorcode 10.
   */
  SINGLE_PK_MAY_NOT_BE_NULL(1000, "42I00", "Single column primary key may not be NULL."),
  COLUMN_FAMILY_NOT_FOUND(1001, "42I01", "Undefined column family.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new ColumnFamilyNotFoundException(info.getSchemaName(), info.getTableName(),
        info.getFamilyName());
    }
  }),
  PROPERTIES_FOR_FAMILY(1002, "42I02", "Properties may not be defined for an unused family name."),
  // Primary/row key related exceptions.
  PRIMARY_KEY_WITH_FAMILY_NAME(1003, "42J01", "Primary key columns must not have a family name."),
  PRIMARY_KEY_OUT_OF_ORDER(1004, "42J02",
    "Order of columns in primary key constraint must match the order in which they're declared."),
  VARBINARY_IN_ROW_KEY(1005, "42J03",
    "The VARBINARY/ARRAY type can only be used as the last part of a multi-part row key. "
      + "For Binary types, you can use VARBINARY_ENCODED for early part of multi-part row key."),
  BSON_IN_ROW_KEY(1157, "42J03",
    "The BSON type can only be used as the last part of a multi-part row key."),
  NOT_NULLABLE_COLUMN_IN_ROW_KEY(1006, "42J04",
    "Only nullable columns may be added to primary key."),
  VARBINARY_LAST_PK(1015, "42J04",
    "Cannot add column to table when the last PK column is of type VARBINARY or ARRAY."),
  BSON_LAST_PK(1156, "42J04",
    "Cannot add column to table when the last PK column is of type BSON."),
  NULLABLE_FIXED_WIDTH_LAST_PK(1023, "42J04",
    "Cannot add column to table when the last PK column is nullable and fixed width."),
  CANNOT_MODIFY_VIEW_PK(1036, "42J04",
    "Cannot modify the primary key of a VIEW if last PK column of parent is variable length."),
  BASE_TABLE_COLUMN(1037, "42J04",
    "Cannot modify columns of base table used by tenant-specific tables."),
  UNALLOWED_COLUMN_FAMILY(1090, "42J04",
    "Column family names should not contain local index column prefix: "
      + QueryConstants.LOCAL_INDEX_COLUMN_FAMILY_PREFIX),
  // Key/value column related errors
  KEY_VALUE_NOT_NULL(1007, "42K01",
    "A non primary key column may only be declared as not null on tables with immutable rows."),
  // View related errors.
  VIEW_WITH_TABLE_CONFIG(1008, "42L01", "A view may not contain table configuration properties."),
  VIEW_WITH_PROPERTIES(1009, "42L02", "Properties may not be defined for a view."),
  // Table related errors that are not in standard code.
  CANNOT_MUTATE_TABLE(1010, "42M01", "Not allowed to mutate table."),
  UNEXPECTED_MUTATION_CODE(1011, "42M02", "Unexpected mutation code."),
  TABLE_UNDEFINED(1012, "42M03", "Table undefined.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new TableNotFoundException(info.getSchemaName(), info.getTableName());
    }
  }),
  INDEX_UNDEFINED(1042, "42M06", "Index undefined.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new IndexNotFoundException(info.getSchemaName(), info.getTableName());
    }
  }),
  TABLE_ALREADY_EXIST(1013, "42M04", "Table already exists.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new TableAlreadyExistsException(info.getSchemaName(), info.getTableName());
    }
  }),
  TABLES_NOT_IN_SYNC(1140, "42M05", "Tables not in sync for some properties."),

  // High Availability Errors
  HA_CLOSED_AFTER_FAILOVER(1984, "F1Q84", "Connection closed after failover happened.",
    i -> new FailoverSQLException(i.getMessage(), i.getHaGroupInfo(), i.getRootCause())),
  HA_NO_ACTIVE_CLUSTER(1985, "F1Q85", "No ACTIVE HBase cluster found.",
    i -> new FailoverSQLException(i.getMessage(), i.getHaGroupInfo(), i.getRootCause())),
  HA_READ_FROM_CLUSTER_FAILED_ON_NULL(1986, "F1Q86", "Unable to read from cluster for null."),
  HA_INVALID_PROPERTIES(1987, "F1Q87", "Invalid properties to get a Phoenix HA connection."),
  HA_CLUSTER_CAN_NOT_CONNECT(1988, "F1Q88", "Cluster can not serve any requests for this HA group"),

  // Syntax error
  TYPE_NOT_SUPPORTED_FOR_OPERATOR(1014, "42Y01", "The operator does not support the operand type."),
  AGGREGATE_IN_GROUP_BY(1016, "42Y26", "Aggregate expressions may not be used in GROUP BY."),
  AGGREGATE_IN_WHERE(1017, "42Y26", "Aggregate may not be used in WHERE."),
  AGGREGATE_WITH_NOT_GROUP_BY_COLUMN(1018, "42Y27",
    "Aggregate may not contain columns not in GROUP BY."),
  ONLY_AGGREGATE_IN_HAVING_CLAUSE(1019, "42Y26", "Only aggregate maybe used in the HAVING clause."),
  UPSERT_COLUMN_NUMBERS_MISMATCH(1020, "42Y60",
    "Number of columns upserting must match number of values."),
  // Table properties exception.
  INVALID_BUCKET_NUM(1021, "42Y80", "Salt bucket numbers should be with 1 and 256."),
  NO_SPLITS_ON_SALTED_TABLE(1022, "42Y81",
    "Should not specify split points on salted table with default row key order."),
  SALT_ONLY_ON_CREATE_TABLE(1024, "42Y82",
    "Salt bucket number may only be specified when creating a table."),
  NO_NORMALIZER_ON_SALTED_TABLE(1147, "42Y86", "Should not enable normalizer on salted table."),
  SET_UNSUPPORTED_PROP_ON_ALTER_TABLE(1025, "42Y83",
    "Unsupported property set in ALTER TABLE command."),
  CANNOT_ADD_NOT_NULLABLE_COLUMN(1038, "42Y84",
    "Only nullable columns may be added for a pre-existing table."),
  NO_MUTABLE_INDEXES(1026, "42Y85",
    "Mutable secondary indexes are only supported for HBase version "
      + MetaDataUtil.decodeHBaseVersionAsString(MetaDataProtocol.MUTABLE_SI_VERSION_THRESHOLD)
      + " and above."),
  INVALID_INDEX_STATE_TRANSITION(1028, "42Y87", "Invalid index state transition."),
  INVALID_MUTABLE_INDEX_CONFIG(1029, "42Y88",
    "Mutable secondary indexes must have the " + IndexManagementUtil.WAL_EDIT_CODEC_CLASS_KEY
      + " property set to " + IndexManagementUtil.INDEX_WAL_EDIT_CODEC_CLASS_NAME
      + " in the hbase-sites.xml of every region server."),
  CANNOT_CREATE_DEFAULT(1031, "42Y90", "Cannot create column with a stateful default value."),
  CANNOT_CREATE_DEFAULT_ROWTIMESTAMP(1032, "42Y90",
    "Cannot create ROW_TIMESTAMP column with a default value."),

  CANNOT_CREATE_TENANT_SPECIFIC_TABLE(1030, "42Y89",
    "Cannot create table for tenant-specific connection."),
  DEFAULT_COLUMN_FAMILY_ONLY_ON_CREATE_TABLE(1034, "42Y93",
    "Default column family may only be specified when creating a table."),
  INSUFFICIENT_MULTI_TENANT_COLUMNS(1040, "42Y96",
    "A MULTI_TENANT table must have two or more PK columns with the first column being NOT NULL."),
  TENANTID_IS_OF_WRONG_TYPE(1041, "42Y97",
    "The TenantId could not be converted to correct format for this table."),
  VIEW_WHERE_IS_CONSTANT(1045, "43A02", "WHERE clause in VIEW should not evaluate to a constant."),
  CANNOT_UPDATE_VIEW_COLUMN(1046, "43A03",
    "Column updated in VIEW may not differ from value specified in WHERE clause."),
  TOO_MANY_INDEXES(1047, "43A04",
    "Too many indexes have already been created on the physical table."),
  NO_LOCAL_INDEX_ON_TABLE_WITH_IMMUTABLE_ROWS(1048, "43A05",
    "Local indexes aren't allowed on tables with immutable rows."),
  COLUMN_FAMILY_NOT_ALLOWED_TABLE_PROPERTY(1049, "43A06",
    "Column family not allowed for table properties."),
  COLUMN_FAMILY_NOT_ALLOWED_FOR_PROPERTY(1050, "43A07",
    "Setting  or altering any of the following properties: "
      + MetaDataUtil.SYNCED_DATA_TABLE_AND_INDEX_COL_FAM_PROPERTIES.toString()
      + " for a column family is not supported since they must be kept in sync. You can only set these properties for the entire table."),
  CANNOT_ALTER_PROPERTY(1051, "43A08",
    "Property can be specified or changed only when creating a table."),
  CANNOT_SET_PROPERTY_FOR_COLUMN_NOT_ADDED(1052, "43A09",
    "Property cannot be specified for a column family that is not being added or modified."),
  CANNOT_SET_TABLE_PROPERTY_ADD_COLUMN(1053, "43A10",
    "Table level property cannot be set when adding a column."),

  NO_LOCAL_INDEXES(1054, "43A11",
    "Local secondary indexes are not supported for HBase versions "
      + MetaDataUtil.decodeHBaseVersionAsString(MetaDataProtocol.MIN_LOCAL_SI_VERSION_DISALLOW)
      + " through "
      + MetaDataUtil.decodeHBaseVersionAsString(MetaDataProtocol.MAX_LOCAL_SI_VERSION_DISALLOW)
      + " inclusive."),
  UNALLOWED_LOCAL_INDEXES(1055, "43A12",
    "Local secondary indexes are configured to not be allowed."),

  DESC_VARBINARY_NOT_SUPPORTED(1056, "43A13", "Descending VARBINARY columns not supported."),
  NO_TABLE_SPECIFIED_FOR_WILDCARD_SELECT(1057, "42Y10", "No table specified for wildcard select."),
  UNSUPPORTED_GROUP_BY_EXPRESSIONS(1058, "43A14",
    "Only a single VARBINARY, ARRAY, or nullable BINARY type may be referenced in a GROUP BY."),

  DEFAULT_COLUMN_FAMILY_ON_SHARED_TABLE(1069, "43A69",
    "Default column family not allowed on VIEW or shared INDEX."),
  ONLY_TABLE_MAY_BE_DECLARED_TRANSACTIONAL(1070, "44A01",
    "Only tables may be declared as transactional."),
  TX_MAY_NOT_SWITCH_TO_NON_TX(1071, "44A02",
    "A transactional table may not be switched to non transactional."),
  STORE_NULLS_MUST_BE_TRUE_FOR_TRANSACTIONAL(1072, "44A03",
    "Store nulls must be true when a table is transactional."),
  CANNOT_START_TRANSACTION_WITH_SCN_SET(1073, "44A04",
    "Cannot start a transaction on a connection with SCN set."),
  TX_MAX_VERSIONS_MUST_BE_GREATER_THAN_ONE(1074, "44A05",
    "A transactional table must define VERSION of greater than one."),
  CANNOT_SPECIFY_SCN_FOR_TXN_TABLE(1075, "44A06",
    "Cannot use a connection with SCN set for a transactional table."),
  NULL_TRANSACTION_CONTEXT(1076, "44A07", "No Transaction Context available."),
  TRANSACTION_FAILED(1077, "44A08", "Transaction Failure "),
  CANNOT_CREATE_TXN_TABLE_IF_TXNS_DISABLED(1078, "44A09",
    "Cannot create a transactional table if transactions are disabled."),
  CANNOT_ALTER_TO_BE_TXN_IF_TXNS_DISABLED(1079, "44A10",
    "Cannot alter table to be transactional table if transactions are disabled."),
  CANNOT_CREATE_TXN_TABLE_WITH_ROW_TIMESTAMP(1080, "44A11",
    "Cannot create a transactional" + " table with ROW_TIMESTAMP column."),
  CANNOT_ALTER_TO_BE_TXN_WITH_ROW_TIMESTAMP(1081, "44A12",
    "Cannot alter table to be transactional table if transactions are disabled."),
  TX_MUST_BE_ENABLED_TO_SET_TX_CONTEXT(1082, "44A13",
    "Cannot set transaction context if transactions are disabled."),
  TX_MUST_BE_ENABLED_TO_SET_AUTO_FLUSH(1083, "44A14",
    "Cannot set auto flush if transactions are disabled."),
  TX_MUST_BE_ENABLED_TO_SET_ISOLATION_LEVEL(1084, "44A15",
    "Cannot set isolation level to TRANSACTION_REPEATABLE_READ if transactions are disabled."),
  TX_UNABLE_TO_GET_WRITE_FENCE(1085, "44A16", "Unable to obtain write fence for DDL operation."),

  SEQUENCE_NOT_CASTABLE_TO_AUTO_PARTITION_ID_COLUMN(1086, "44A17",
    "Sequence Value not castable to auto-partition id column"),
  CANNOT_COERCE_AUTO_PARTITION_ID(1087, "44A18", "Auto-partition id cannot be coerced"),
  CANNOT_CREATE_INDEX_ON_MUTABLE_TABLE_WITH_ROWTIMESTAMP(1088, "44A19",
    "Cannot create an index on a mutable table that has a ROW_TIMESTAMP column."),
  UNKNOWN_TRANSACTION_PROVIDER(1089, "44A20", "Unknown TRANSACTION_PROVIDER: "),
  CANNOT_START_TXN_IF_TXN_DISABLED(1091, "44A22",
    "Cannot start transaction if transactions are disabled."),
  CANNOT_MIX_TXN_PROVIDERS(1092, "44A23", "Cannot mix transaction providers: "),
  CANNOT_ALTER_TABLE_FROM_NON_TXN_TO_TXNL(1093, "44A24",
    "Cannot alter table from non transactional to transactional for "),
  UNSUPPORTED_COLUMN_ENCODING_FOR_TXN_PROVIDER(1094, "44A25",
    "Column encoding is not supported for"),
  UNSUPPORTED_STORAGE_FORMAT_FOR_TXN_PROVIDER(1095, "44A26",
    "Only ONE_CELL_PER_COLUMN storage scheme is supported for"),
  CANNOT_SWITCH_TXN_PROVIDERS(1096, "44A27", "Cannot switch transaction providers."),
  TTL_UNSUPPORTED_FOR_TXN_TABLE(10947, "44A28", "TTL is not supported for"),
  CANNOT_CREATE_LOCAL_INDEX_FOR_TXN_TABLE(10948, "44A29", "Local indexes cannot be created for"),
  CANNOT_SET_OR_ALTER_PROPERTY_FOR_INDEX(10949, "44A30",
    "Cannot set or alter the following properties on an index: "
      + MetaDataUtil.SYNCED_DATA_TABLE_AND_INDEX_COL_FAM_PROPERTIES.toString()),
  CANNOT_SET_OR_ALTER_UPDATE_CACHE_FREQ_FOR_INDEX(10950, "44A31",
    "Cannot set or alter " + PhoenixDatabaseMetaData.UPDATE_CACHE_FREQUENCY + " on an index"),
  @Deprecated
  PHOENIX_LEVEL_TTL_SUPPORTED_FOR_VIEWS_ONLY(10951, "44A32",
    PhoenixDatabaseMetaData.TTL + " property can only be set for views"),
  @Deprecated
  CANNOT_SET_OR_ALTER_PHOENIX_LEVEL_TTL_FOR_TABLE_WITH_TTL(10952, "44A33",
    "Cannot set or alter " + TTL + " property on an table with TTL,"),
  ABOVE_INDEX_NON_ASYNC_THRESHOLD(1097, "44A34",
    "The estimated read size for index creation " + "is higher than "
      + QueryServices.CLIENT_INDEX_ASYNC_THRESHOLD + ". You can edit the"
      + " limit or create ASYNC index."),
  CANNOT_SET_OR_ALTER_TTL(10953, "44A35",
    "Cannot set or alter " + PhoenixDatabaseMetaData.TTL + " property on an view when parent/child "
      + "view has TTL set,"),
  CHANGE_DETECTION_SUPPORTED_FOR_TABLES_AND_VIEWS_ONLY(10954, "44A36",
    CHANGE_DETECTION_ENABLED + " is only supported on tables and views"),
  CANNOT_CREATE_INDEX_CHILD_VIEWS_EXTEND_PK(10955, "44A37",
    "Index can be created " + "only if none of the child views extends primary key"),
  VIEW_CANNOT_EXTEND_PK_WITH_PARENT_INDEXES(10956, "44A38",
    "View can extend parent primary key"
      + " only if none of the parents have indexes in the parent hierarchy"),
  UNKNOWN_INCLUDE_CHANGE_SCOPE(10958, "44A40", "Unknown change scope for CDC INCLUDE"),
  TTL_SUPPORTED_FOR_TABLES_AND_VIEWS_ONLY(10959, "44A41",
    TTL + "property can only be set for tables and updatable views only"),

  TTL_ALREADY_DEFINED_IN_HIERARCHY(10960, "44A42",
    TTL + " property is already defined in hierarchy for this entity"),
  VIEW_TTL_NOT_ENABLED(10961, "44A43",
    TTL + " property can not be set on views as phoenix.view.ttl.enabled is false"),
  SALTING_NOT_ALLOWED_FOR_CDC(10962, "44A44", SALT_BUCKETS + " property can not be set for CDC"),

  CDC_ALREADY_ENABLED(10963, "44A45",
    "CDC on this table is either enabled or is in the process of being enabled."),
  CANNOT_SET_OR_ALTER_MAX_LOOKBACK_FOR_INDEX(10964, "44A46",
    "Cannot set or alter " + PHOENIX_MAX_LOOKBACK_AGE_CONF_KEY + " on an index"),
  PROTOBUF_NOT_ALLOWED_AS_PRIMARY_KEY(10965, "44A47",
    "PROTOBUF columns cannot be used as primary key columns at any position."),
  PROTOBUF_DESCRIPTOR_NOT_FOUND(10966, "44A48",
    "The referenced PROTOBUF descriptor is not registered."),
  PROTOBUF_NON_BINARY_VALUE_NOT_ALLOWED(10967, "44A49",
    "PROTOBUF columns can only be set from binary values."),
  PROTOBUF_MESSAGE_NAME_REQUIRED(10968, "44A4A",
    "PROTOBUF columns require a fully-qualified message name between angle brackets."),
  PROTOBUF_NOT_ALLOWED_IN_ARRAY(10969, "44A4B", "PROTOBUF columns cannot be declared as arrays."),
  PROTOBUF_DESCRIPTOR_FETCH_FAILED(10970, "44A4C",
    "Failed to fetch the FileDescriptorSet bytes from the URL."),
  PROTOBUF_DESCRIPTOR_PARSE_FAILED(10971, "44A4D",
    "Failed to parse the FROM URL bytes as a google.protobuf.FileDescriptorSet."),
  PROTOBUF_DESCRIPTOR_ALREADY_EXISTS(10972, "44A4E",
    "A PROTOBUF descriptor with this name is already registered."),
  PROTOBUF_DESCRIPTOR_TYPE_NOT_FOUND_IN_FILE(10973, "44A4F",
    "No matching top-level message in the loaded FileDescriptorSet for the declared "
      + "PROTOBUF descriptor name(s)."),
  PROTOBUF_DESCRIPTOR_IN_USE(10974, "44A4G",
    "Cannot DROP this PROTOBUF descriptor because it is still referenced by at least one column."),
  PROTOBUF_DESCRIPTOR_INCOMPATIBLE_EVOLUTION(10975, "44A4H",
    "ALTER PROTOBUF DESCRIPTOR was rejected by the evolution validator."),
  PROTOBUF_DESCRIPTOR_INTERNAL_ERROR(10976, "44A4I",
    "An unexpected server-side error occurred while handling a PROTOBUF descriptor DDL "
      + "operation."),
  PROTOBUF_REMOVAL_NOT_SUPPORTED(10977, "44A4J",
    "PROTOBUF evolution rejected: a field, message, enum, or enum value present in the "
      + "old descriptor is absent from the new descriptor."),
  PROTOBUF_FIELD_RENAMED(10978, "44A4K",
    "PROTOBUF evolution rejected: a field's tag number is unchanged but its name changed."),
  PROTOBUF_TAG_RENAMED(10979, "44A4L",
    "PROTOBUF evolution rejected: a field's name is unchanged but its tag number changed."),
  PROTOBUF_INCOMPATIBLE_TYPE_CHANGE(10980, "44A4M",
    "PROTOBUF evolution rejected: a field's type changed."),
  PROTOBUF_INCOMPATIBLE_CARDINALITY_CHANGE(10981, "44A4N",
    "PROTOBUF evolution rejected: a field's cardinality changed."),
  PROTOBUF_ONEOF_MEMBERSHIP_CHANGE(10982, "44A4O",
    "PROTOBUF evolution rejected: an existing field moved into or out of an existing oneof."),
  PROTOBUF_PACKED_ENCODING_CHANGE(10983, "44A4P",
    "PROTOBUF evolution rejected: a repeated field's [packed] annotation was added or "
      + "removed."),
  PROTOBUF_PACKAGE_CHANGED(10985, "44A4R",
    "PROTOBUF evolution rejected: the descriptor's containing-file 'package' declaration "
      + "changed."),
  PROTOBUF_ENUM_VALUE_RENAMED(10987, "44A4T",
    "PROTOBUF evolution rejected: an enum value's tag is unchanged but its name changed."),
  PROTOBUF_ENUM_VALUE_RENUMBERED(10988, "44A4U",
    "PROTOBUF evolution rejected: an enum value's name is unchanged but its tag changed."),
  PROTOBUF_ENUM_TAG_REUSE(10989, "44A4V",
    "PROTOBUF evolution rejected: a new enum value uses a tag number already in use by a "
      + "different value name in the same enum."),
  PROTOBUF_TAG_RESERVED(10991, "44A4X",
    "PROTOBUF evolution rejected: a new field's tag number falls in a 'reserved' range."),
  PROTOBUF_NAME_RESERVED(10992, "44A4Y",
    "PROTOBUF evolution rejected: a new field's name appears in a 'reserved' name list."),
  PROTOBUF_RESERVE_OF_LIVE_TAG(10993, "44A4Z",
    "PROTOBUF evolution rejected: a new 'reserved' clause covers a tag number currently "
      + "used by a live field."),
  PROTOBUF_RESERVE_OF_LIVE_NAME(10994, "44A50",
    "PROTOBUF evolution rejected: a new 'reserved' clause covers a name currently used "
      + "by a live field."),
  PROTOBUF_SYNTAX_CHANGED(10995, "44A51",
    "PROTOBUF evolution rejected: the descriptor's 'syntax' or 'edition' declaration "
      + "changed."),
  UNABLE_TO_WRITE_PROTO_DESC_LINK(10996, "44A52",
    "Error writing SYSTEM.PROTO_DESC_LINK rows for the PROTOBUF columns; retry the DDL."),
  PROTOBUF_PATH_SYNTAX_ERROR(10997, "44A53", "PROTO_VALUE path literal has invalid syntax."),
  PROTOBUF_PATH_FIELD_NOT_FOUND(10998, "44A54",
    "PROTO_VALUE path segment does not name any field in the descriptor."),
  PROTOBUF_PATH_CARDINALITY_MISMATCH(10999, "44A55",
    "PROTO_VALUE path segment applies bracket-index or dot-navigation to a field of "
      + "incompatible cardinality."),
  PROTOBUF_VALUE_TYPE_MISMATCH(11000, "44A56",
    "PROTO_VALUE cannot coerce the leaf field's type to the requested SQL type."),
  PROTOBUF_PATH_UNSUPPORTED_FEATURE(11002, "44A58",
    "PROTO_VALUE path uses a protobuf feature that is not supported."),
  PROTOBUF_VALUE_TYPE_NARROWING_NOT_PERMITTED(11003, "44A59",
    "PROTO_VALUE requested SQL type is narrower than the field's default; only "
      + "widening casts are allowed."),
  PROTOBUF_TAG_PATH_INVALID_SYNTAX(11004, "44A5A",
    "PROTO_VALUE_AT_TAG tag-path literal has invalid syntax."),
  PROTOBUF_DESCRIPTOR_URL_NOT_ALLOWED(11005, "44A5B",
    "Protobuf descriptor FROM URL must be a local file:/// URL."),
  PROTOBUF_BUNDLE_TOO_LARGE(11006, "44A5C",
    "CREATE PROTOBUF BUNDLE exceeds the total size cap; split it or use fewer names."),
  PROTOBUF_MESSAGE_NAME_NOT_ALLOWED(11007, "44A5D",
    "A message name between angle brackets is only allowed on PROTOBUF columns."),
  PROTOBUF_DEFAULT_VALUE_CHANGE(11008, "44A5E",
    "PROTOBUF evolution rejected: a field's default value changed."),

  /** Sequence related */
  SEQUENCE_ALREADY_EXIST(1200, "42Z00", "Sequence already exists.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new SequenceAlreadyExistsException(info.getSchemaName(), info.getTableName());
    }
  }),
  SEQUENCE_UNDEFINED(1201, "42Z01", "Sequence undefined.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new SequenceNotFoundException(info.getSchemaName(), info.getTableName());
    }
  }),
  START_WITH_MUST_BE_CONSTANT(1202, "42Z02",
    "Sequence START WITH value must be an integer or long constant."),
  INCREMENT_BY_MUST_BE_CONSTANT(1203, "42Z03",
    "Sequence INCREMENT BY value must be an integer or long constant."),
  CACHE_MUST_BE_NON_NEGATIVE_CONSTANT(1204, "42Z04",
    "Sequence CACHE value must be a non negative integer constant."),
  INVALID_USE_OF_NEXT_VALUE_FOR(1205, "42Z05",
    "NEXT VALUE FOR may only be used as in a SELECT or an UPSERT VALUES expression."),
  CANNOT_CALL_CURRENT_BEFORE_NEXT_VALUE(1206, "42Z06",
    "NEXT VALUE FOR must be called before CURRENT VALUE FOR is called."),
  EMPTY_SEQUENCE_CACHE(1207, "42Z07", "No more cached sequence values."),
  MINVALUE_MUST_BE_CONSTANT(1208, "42Z08",
    "Sequence MINVALUE must be an integer or long constant."),
  MAXVALUE_MUST_BE_CONSTANT(1209, "42Z09",
    "Sequence MAXVALUE must be an integer or long constant."),
  MINVALUE_MUST_BE_LESS_THAN_OR_EQUAL_TO_MAXVALUE(1210, "42Z10",
    "Sequence MINVALUE must be less than or equal to MAXVALUE."),
  STARTS_WITH_MUST_BE_BETWEEN_MIN_MAX_VALUE(1211, "42Z11",
    "STARTS WITH value must be greater than or equal to MINVALUE and less than or equal to MAXVALUE."),
  SEQUENCE_VAL_REACHED_MAX_VALUE(1212, "42Z12", "Reached MAXVALUE of sequence."),
  SEQUENCE_VAL_REACHED_MIN_VALUE(1213, "42Z13", "Reached MINVALUE of sequence."),
  INCREMENT_BY_MUST_NOT_BE_ZERO(1214, "42Z14", "Sequence INCREMENT BY value cannot be zero."),
  NUM_SEQ_TO_ALLOCATE_MUST_BE_CONSTANT(1215, "42Z15",
    "Sequence NEXT n VALUES FOR must be a positive integer or constant."),
  NUM_SEQ_TO_ALLOCATE_NOT_SUPPORTED(1216, "42Z16",
    "Sequence NEXT n VALUES FOR is not supported for Sequences with the CYCLE flag."),
  AUTO_PARTITION_SEQUENCE_UNDEFINED(1217, "42Z17", "Auto Partition Sequence undefined",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new SequenceNotFoundException(info.getSchemaName(), info.getTableName());
      }
    }),
  CANNOT_UPDATE_PK_ON_DUP_KEY(1218, "42Z18",
    "Primary key columns may not be udpated in ON DUPLICATE KEY UPDATE clause."),
  CANNOT_USE_ON_DUP_KEY_FOR_IMMUTABLE(1219, "42Z19",
    "The ON DUPLICATE KEY UPDATE clause may not be used for immutable tables."),
  CANNOT_USE_ON_DUP_KEY_FOR_TRANSACTIONAL(1220, "42Z20",
    "The ON DUPLICATE KEY UPDATE clause may not be used for transactional tables."),
  DUPLICATE_COLUMN_IN_ON_DUP_KEY(1221, "42Z21", "Duplicate column in ON DUPLICATE KEY UPDATE."),
  AGGREGATION_NOT_ALLOWED_IN_ON_DUP_KEY(1222, "42Z22",
    "Aggregation in ON DUPLICATE KEY UPDATE is not allowed."),
  CANNOT_SET_SCN_IN_ON_DUP_KEY(1223, "42Z23",
    "The CURRENT_SCN may not be set for statement using ON DUPLICATE KEY."),
  CANNOT_USE_ON_DUP_KEY_WITH_GLOBAL_IDX(1224, "42Z24",
    "The ON DUPLICATE KEY clause may not be used when a table has a global index."),

  /** Parser error. (errorcode 06, sqlState 42P) */
  PARSER_ERROR(601, "42P00", "Syntax error.", Factory.SYNTAX_ERROR),
  MISSING_TOKEN(602, "42P00", "Syntax error.", Factory.SYNTAX_ERROR),
  UNWANTED_TOKEN(603, "42P00", "Syntax error.", Factory.SYNTAX_ERROR),
  MISMATCHED_TOKEN(604, "42P00", "Syntax error.", Factory.SYNTAX_ERROR),
  UNKNOWN_FUNCTION(605, "42P00", "Syntax error.", Factory.SYNTAX_ERROR),

  /**
   * Implementation defined class. Execution exceptions (errorcode 11, sqlstate XCL).
   */
  RESULTSET_CLOSED(1101, "XCL01", "ResultSet is closed."),
  GET_TABLE_REGIONS_FAIL(1102, "XCL02", "Cannot get all table regions."),
  EXECUTE_QUERY_NOT_APPLICABLE(1103, "XCL03", "executeQuery may not be used."),
  EXECUTE_UPDATE_NOT_APPLICABLE(1104, "XCL04", "executeUpdate may not be used."),
  SPLIT_POINT_NOT_CONSTANT(1105, "XCL05", "Split points must be constants."),
  BATCH_EXCEPTION(1106, "XCL06", "Exception while executing batch."),
  EXECUTE_UPDATE_WITH_NON_EMPTY_BATCH(1107, "XCL07",
    "An executeUpdate is prohibited when the batch is not empty. Use clearBatch to empty the batch first."),
  STALE_REGION_BOUNDARY_CACHE(1108, "XCL08", "Cache of region boundaries are out of date.",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new StaleRegionBoundaryCacheException(info.getSchemaName(), info.getTableName());
      }
    }),
  CANNOT_SPLIT_LOCAL_INDEX(1109, "XCL09", "Local index may not be pre-split."),
  CANNOT_SALT_LOCAL_INDEX(1110, "XCL10", "Local index may not be salted."),
  CONNECTION_CLOSED(1111, "XCL11", "Connectioin is closed."),

  INDEX_FAILURE_BLOCK_WRITE(1120, "XCL20", "Writes to table blocked until index can be updated."),
  INDEX_WRITE_FAILURE(1121, "XCL21", "Write to the index failed."),

  UPDATE_CACHE_FREQUENCY_INVALID(1130, "XCL30",
    "UPDATE_CACHE_FREQUENCY cannot be set to ALWAYS if APPEND_ONLY_SCHEMA is true."),
  CANNOT_DROP_COL_APPEND_ONLY_SCHEMA(1131, "XCL31",
    "Cannot drop column from table that with append only schema."),
  CANNOT_DROP_VIEW_REFERENCED_COL(1132, "XCL32",
    "Cannot drop column that is referenced in view where clause."),

  CANNOT_ALTER_IMMUTABLE_ROWS_PROPERTY(1133, "XCL33",
    "IMMUTABLE_ROWS property can be changed only if the table storage scheme is ONE_CELL_PER_KEYVALUE_COLUMN"),
  CANNOT_ALTER_TABLE_PROPERTY_ON_VIEW(1134, "XCL34",
    "Altering this table property on a view is not allowed"),

  CANNOT_DROP_CDC_INDEX(1153, "XCL53", "Cannot drop the index associated with CDC"),
  IMMUTABLE_TABLE_PROPERTY_INVALID(1135, "XCL35",
    "IMMUTABLE table property cannot be used with CREATE IMMUTABLE TABLE statement "),

  MAX_COLUMNS_EXCEEDED(1136, "XCL36",
    "The number of columns exceed the maximum supported by the table's qualifier encoding scheme"),
  INVALID_IMMUTABLE_STORAGE_SCHEME_AND_COLUMN_QUALIFIER_BYTES(1137, "XCL37",
    "If IMMUTABLE_STORAGE_SCHEME property is not set to ONE_CELL_PER_COLUMN COLUMN_ENCODED_BYTES cannot be 0"),
  INVALID_IMMUTABLE_STORAGE_SCHEME_CHANGE(1138, "XCL38",
    "IMMUTABLE_STORAGE_SCHEME property cannot be changed from/to ONE_CELL_PER_COLUMN "),
  CANNOT_SET_GUIDE_POST_WIDTH(1139, "XCL39",
    "Guide post width can only be set on base data tables"),
  CANNOT_CREATE_VIEWS_ON_SYSTEM_TABLES(1141, "XCL41",
    "Cannot create views on tables of type" + PTableType.SYSTEM),
  UNABLE_TO_CREATE_CHILD_LINK(1142, "XCL42",
    "Error creating parent-child link (Link type=" + PTable.LinkType.CHILD_TABLE + ") for view"),
  UNABLE_TO_UPDATE_PARENT_TABLE(1143, "XCL43", "Error Updating the parent table"),
  UNABLE_TO_DELETE_CHILD_LINK(1144, "XCL44",
    "Error deleting parent-child link (Link type=" + PTable.LinkType.CHILD_TABLE + ") for view"),
  TABLE_NOT_IN_REGION(1145, "XCL45",
    "No modifications allowed on this table. " + "Table not in this region."),
  UNABLE_TO_UPSERT_TASK(1146, "XCL46", "Error upserting records in SYSTEM.TASK table"),
  INVALID_CQ(1148, "XCL48", "ENCODED_QUALIFIER is less than INITIAL_VALUE."),
  DUPLICATE_CQ(1149, "XCL49", "Duplicate ENCODED_QUALIFIER."),
  MISSING_CQ(1150, "XCL49", "Missing ENCODED_QUALIFIER."),
  EXECUTE_BATCH_FOR_STMT_WITH_RESULT_SET(1151, "XCL51",
    "A batch operation can't include a " + "statement that produces result sets.",
    Factory.BATCH_UPDATE_ERROR),
  SPLITS_AND_SPLIT_FILE_EXISTS(1152, "XCL52", "Both splits and split file are passed"),
  // 1153 code is taken by CANNOT_DROP_CDC_INDEX
  SPLIT_FILE_DONT_EXIST(1154, "XCL54", "Either split file don't exist or is not a file"),
  UNABLE_TO_OPEN_SPLIT_FILE(1155, "XCL55", "Exception occurred while opening splits file"),
  CANNOT_TRUNCATE_MULTITENANT_TABLE(1158, "XCL58",
    "Cannot truncate a multi-tenant table from a tenant-specific connection."),
  TRUNCATE_NOT_ALLOWED_ON_VIEW(1159, "XCL59", "Truncate is not allowed on views."),
  TRUNCATE_NOT_ALLOWED_ON_SYSTEM_TABLE(1160, "XCL60",
    "Cannot truncate tables of type" + PTableType.SYSTEM),
  TRUNCATE_MUST_PRESERVE_SPLITS_FOR_SALTED_TABLE(1161, "XCL61",
    "Truncate must preserve splits for salted tables."),

  /**
   * Implementation defined class. Phoenix internal error. (errorcode 20, sqlstate INT).
   */
  CANNOT_CALL_METHOD_ON_TYPE(2001, "INT01", "Cannot call method on the argument type."),
  CLASS_NOT_UNWRAPPABLE(2002, "INT03", "Class not unwrappable."),
  PARAM_INDEX_OUT_OF_BOUND(2003, "INT04", "Parameter position is out of range."),
  PARAM_VALUE_UNBOUND(2004, "INT05", "Parameter value unbound."),
  INTERRUPTED_EXCEPTION(2005, "INT07", "Interrupted exception."),
  INCOMPATIBLE_CLIENT_SERVER_JAR(2006, "INT08",
    "Incompatible jars detected between client and server."),
  OUTDATED_JARS(2007, "INT09", "Outdated jars."),
  INDEX_METADATA_NOT_FOUND(2008, "INT10", "Unable to find cached index metadata. "),
  UNKNOWN_ERROR_CODE(2009, "INT11", "Unknown error code."),
  CONCURRENT_UPGRADE_IN_PROGRESS(2010, "INT12", ""),
  UPGRADE_REQUIRED(2011, "INT13", ""),
  UPGRADE_NOT_REQUIRED(2012, "INT14", ""),
  GET_TABLE_ERROR(2013, "INT15",
    "MetadataEndpointImpl doGetTable called for table not present " + "on region"),
  ROW_VALUE_CONSTRUCTOR_OFFSET_NOT_COERCIBLE(2014, "INT16",
    "Row Value Constructor Offset Not Coercible to a Primary or Indexed RowKey."),
  ROW_VALUE_CONSTRUCTOR_OFFSET_INTERNAL_ERROR(2015, "INT17",
    "Row Value Constructor Offset had an Unexpected Error."),
  ROW_VALUE_CONSTRUCTOR_OFFSET_NOT_ALLOWED_IN_QUERY(2016, "INT18",
    "Row Value Constructor Offset Not Allowed In Query."),

  UPGRADE_BLOCKED(2017, "INT19", ""),

  OPERATION_TIMED_OUT(6000, "TIM01", "Operation timed out.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      final String reason =
        info.getMessage() != null ? info.getMessage() : OPERATION_TIMED_OUT.getMessage();
      return new SQLTimeoutException(reason, OPERATION_TIMED_OUT.getSQLState(),
        OPERATION_TIMED_OUT.getErrorCode(), info.getRootCause());
    }
  }),
  FUNCTION_UNDEFINED(6001, "42F01", "Function undefined.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new FunctionNotFoundException(info.getFunctionName());
    }
  }),
  FUNCTION_ALREADY_EXIST(6002, "42F02", "Function already exists.", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new FunctionAlreadyExistsException(info.getSchemaName(), info.getTableName());
    }
  }),
  UNALLOWED_USER_DEFINED_FUNCTIONS(6003, "42F03",
    "User defined functions are configured to not be allowed. To allow configure "
      + QueryServices.ALLOW_USER_DEFINED_FUNCTIONS_ATTRIB + " to true."),

  SCHEMA_ALREADY_EXISTS(721, "42M04", "Schema with given name already exists", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new SchemaAlreadyExistsException(info.getSchemaName());
    }
  }),
  SCHEMA_NOT_FOUND(722, "43M05", "Schema does not exist", new Factory() {
    @Override
    public SQLException newException(SQLExceptionInfo info) {
      return new SchemaNotFoundException(info.getSchemaName());
    }
  }),
  CANNOT_MUTATE_SCHEMA(723, "43M06", "Cannot mutate schema as schema has existing tables"),
  SCHEMA_NOT_ALLOWED(724, "43M07", "Schema name not allowed!!"),
  CREATE_SCHEMA_NOT_ALLOWED(725, "43M08",
    "Cannot create schema because config " + QueryServices.IS_NAMESPACE_MAPPING_ENABLED
      + " for enabling name space mapping isn't enabled."),
  INCONSISTENT_NAMESPACE_MAPPING_PROPERTIES(726, "43M10",
    " Inconsistent namespace mapping properties."),
  ASYNC_NOT_ALLOWED(727, "43M11", " ASYNC option is not allowed."),
  NEW_CONNECTION_THROTTLED(728, "410M1",
    "Could not create connection " + "because this client already has the maximum number"
      + " of connections to the target cluster."),
  MAX_MUTATION_SIZE_EXCEEDED(729, "LIM01",
    "MutationState size is bigger"
      + " than maximum allowed number of rows, try upserting rows in smaller batches or "
      + "using autocommit on for deletes.",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new MaxMutationSizeExceededException(info.getMaxMutationSize(),
          info.getMutationSize());
      }
    }),
  MAX_MUTATION_SIZE_BYTES_EXCEEDED(730, "LIM02",
    "MutationState size is "
      + "bigger than maximum allowed number of bytes, try upserting rows in smaller batches "
      + "or using autocommit on for deletes.",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new MaxMutationSizeBytesExceededException(info.getMaxMutationSizeBytes(),
          info.getMutationSizeBytes());
      }
    }),
  NEW_INTERNAL_CONNECTION_THROTTLED(731, "410M1",
    "Could not create connection "
      + "because the internal connections already has the maximum number"
      + " of connections to the target cluster."),
  MAX_HBASE_CLIENT_KEYVALUE_MAXSIZE_EXCEEDED(732, "LIM03",
    "The Phoenix Column size is bigger than maximum "
      + "HBase client key value allowed size for ONE_CELL_PER_COLUMN table, "
      + "try upserting column in smaller value",
    new Factory() {
      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new MaxPhoenixColumnSizeExceededException(info.getMessage(),
          info.getMaxPhoenixColumnSizeBytes(), info.getPhoenixColumnSizeBytes());
      }
    }),
  MUTATION_LIMIT_REACHED(733, "LIM04",
    "Mutation buffer limit reached. Existing mutations are preserved. "
      + "Commit current mutations and retry the failed operation."),
  INSUFFICIENT_MEMORY(999, "50M01", "Unable to allocate enough memory."),
  HASH_JOIN_CACHE_NOT_FOUND(900, "HJ01", "Hash Join cache not found"),

  STATS_COLLECTION_DISABLED_ON_SERVER(1401, "STS01",
    "Stats collection attempted but is disabled on server"),

  CANNOT_UPSERT_WITH_SCN_FOR_ROW_TIMESTAMP_COLUMN(901, "43M12",
    "Cannot use a connection with SCN set to upsert data for "
      + "table with ROW_TIMESTAMP column."),
  CANNOT_UPSERT_WITH_SCN_FOR_TABLE_WITH_INDEXES(903, "43M14",
    "Cannot use a connection with SCN set to upsert data for a table with indexes."),

  CANNOT_PERFORM_DDL_WITH_PENDING_MUTATIONS(904, "43M15",
    "Cannot perform DDL with pending mutations. Commit or rollback mutations before performing DDL"),

  NOT_SUPPORTED_CASCADE_FEATURE_PK(905, "43M16",
    "CASCADE INDEX feature is not supported to add new PK column in INDEX"),

  INCORRECT_INDEX_NAME(906, "43M17", "The list contains one or more incorrect index name(s)"),

  NOT_SUPPORTED_CASCADE_FEATURE_LOCAL_INDEX(907, "43M18",
    "CASCADE INDEX feature is not supported for local index"),

  INVALID_REGION_SPLIT_POLICY(908, "43M19", "REGION SPLIT POLICY is incorrect."),
  ERROR_WRITING_TO_SCHEMA_REGISTRY(909, "4320",
    "Error writing DDL change to external schema registry"),

  CANNOT_TRANSFORM_ALREADY_TRANSFORMING_TABLE(910, "43M21",
    "Cannot transform an index or a table who is already going through a transform."),

  CANNOT_TRANSFORM_LOCAL_OR_VIEW_INDEX(911, "43M22",
    "Cannot transform a view index or a local index. For view index, consider creating a new view index."),

  CANNOT_TRANSFORM_TABLE_WITH_LOCAL_INDEX(912, "43M23",
    "Cannot transform a table with a local index."),

  CANNOT_TRANSFORM_TABLE_WITH_APPEND_ONLY_SCHEMA(913, "43M24",
    "Cannot transform a table with append-only schema."),

  CANNOT_TRANSFORM_TRANSACTIONAL_TABLE(914, "43M25", "Cannot transform a transactional table."),

  STALE_METADATA_CACHE_EXCEPTION(915, "43M26", "Stale metadata cache exception",
    info -> new StaleMetadataCacheException(info.getMessage())),

  AUTO_COMMIT_NOT_ENABLED(916, "43M27", "Connection does not have auto-commit enabled"),

  ALTER_INDEX_CONSISTENCY_NOT_SUPPORTED(917, "43M28",
    "Changing index consistency with ALTER INDEX is not supported yet."),

  // SQLCode for testing exceptions
  FAILED_KNOWINGLY_FOR_TEST(7777, "TEST", "Exception was thrown to test something");

  private final int errorCode;
  private final String sqlState;
  private final String message;
  private final Factory factory;

  private SQLExceptionCode(int errorCode, String sqlState, String message) {
    this(errorCode, sqlState, message, Factory.DEFAULT);
  }

  private SQLExceptionCode(int errorCode, String sqlState, String message, Factory factory) {
    this.errorCode = errorCode;
    this.sqlState = sqlState;
    this.message = message;
    this.factory = factory;
  }

  public String getSQLState() {
    return sqlState;
  }

  public String getMessage() {
    return message;
  }

  public int getErrorCode() {
    return errorCode;
  }

  @Override
  public String toString() {
    return "ERROR " + errorCode + " (" + sqlState + "): " + message;
  }

  public Factory getExceptionFactory() {
    return factory;
  }

  public static interface Factory {
    Factory DEFAULT = new Factory() {

      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new SQLException(info.toString(), info.getCode().getSQLState(),
          info.getCode().getErrorCode(), info.getRootCause());
      }

    };
    Factory SYNTAX_ERROR = new Factory() {

      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new PhoenixParserException(info.getMessage(), info.getRootCause());
      }

    };
    Factory BATCH_UPDATE_ERROR = new Factory() {

      @Override
      public SQLException newException(SQLExceptionInfo info) {
        return new BatchUpdateException(info.toString(), info.getCode().getSQLState(),
          info.getCode().getErrorCode(), (int[]) null, info.getRootCause());
      }

    };

    SQLException newException(SQLExceptionInfo info);
  }

  private static final Map<Integer, SQLExceptionCode> errorCodeMap =
    Maps.newHashMapWithExpectedSize(SQLExceptionCode.values().length);
  static {
    for (SQLExceptionCode code : SQLExceptionCode.values()) {
      SQLExceptionCode otherCode = errorCodeMap.put(code.getErrorCode(), code);
      if (otherCode != null) {
        throw new IllegalStateException("Duplicate error code for " + code + " and " + otherCode);
      }
    }
  }

  public static SQLExceptionCode fromErrorCode(int errorCode) {
    SQLExceptionCode code = errorCodeMap.get(errorCode);
    if (code == null) {
      return SQLExceptionCode.UNKNOWN_ERROR_CODE;
    }
    return code;
  }

}
