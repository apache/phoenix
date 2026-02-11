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
package org.apache.hadoop.hbase.ipc.controller;

import com.google.protobuf.RpcController;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.ipc.DelegatingHBaseRpcController;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.phoenix.jdbc.PhoenixDatabaseMetaData;
import org.apache.phoenix.util.IndexUtil;
import org.apache.phoenix.util.SchemaUtil;

import org.apache.phoenix.thirdparty.com.google.common.collect.ImmutableList;

/**
 * {@link RpcController} that sets the appropriate priority of server-server RPC calls destined for
 * Phoenix SYSTEM tables.
 */
class ServerRpcController extends DelegatingHBaseRpcController {

  private final int priority;

  private static final List<String> SYSTEM_TABLE_NAMES = new ImmutableList.Builder<String>()
    .add(PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME).add(PhoenixDatabaseMetaData.SYSTEM_STATS_NAME)
    .add(PhoenixDatabaseMetaData.SYSTEM_SEQUENCE_NAME)
    .add(PhoenixDatabaseMetaData.SYSTEM_FUNCTION_NAME)
    .add(PhoenixDatabaseMetaData.SYSTEM_CHILD_LINK_NAME)
    .add(PhoenixDatabaseMetaData.SYSTEM_PROTO_DESCRIPTORS_NAME)
    .add(PhoenixDatabaseMetaData.SYSTEM_PROTO_DESC_LINK_NAME)
    .add(SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_CATALOG_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_STATS_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_SEQUENCE_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_FUNCTION_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil.getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_CHILD_LINK_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil
      .getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_PROTO_DESCRIPTORS_NAME_BYTES, true)
      .getNameAsString())
    .add(SchemaUtil
      .getPhysicalTableName(PhoenixDatabaseMetaData.SYSTEM_PROTO_DESC_LINK_NAME_BYTES, true)
      .getNameAsString())
    .build();

  ServerRpcController(HBaseRpcController delegate, Configuration conf) {
    super(delegate);
    this.priority = IndexUtil.getServerSidePriority(conf);
  }

  @Override
  public void setPriority(final TableName tn) {
    System.out.println("asd server setPriority called with tn " + tn);
    if (tn != null && SYSTEM_TABLE_NAMES.contains(tn.getNameAsString())) {
      setPriority(this.priority);
    } else {
      super.setPriority(tn);
    }
  }

  // @Override after Hbase 3.0
  public void setPriority(int priority, final TableName tn) {
    System.out.println("asd server setPriority called with " + priority + " " + this.priority);
    setPriority(tn);
    setPriority(Math.max(priority, this.priority));
  }

}
