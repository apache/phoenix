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
package org.apache.phoenix.parse;

import java.util.Collections;
import java.util.List;

public class CreateProtobufBundleStatement extends MutableStatement {

  private final List<String> protoMessageNames;
  private final boolean ifNotExists;
  private final String sourceUrl;

  public CreateProtobufBundleStatement(List<String> protoMessageNames, boolean ifNotExists,
    String sourceUrl) {
    this.protoMessageNames = protoMessageNames == null
      ? Collections.emptyList()
      : Collections.unmodifiableList(protoMessageNames);
    this.ifNotExists = ifNotExists;
    this.sourceUrl = sourceUrl;
  }

  @Override
  public int getBindCount() {
    return 0;
  }

  public List<String> getProtoMessageNames() {
    return protoMessageNames;
  }

  public boolean isIfNotExists() {
    return ifNotExists;
  }

  public String getSourceUrl() {
    return sourceUrl;
  }
}
