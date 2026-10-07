#!/usr/bin/env python
############################################################################
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
############################################################################

"""Runs IndexFsckTool, which verifies, checks, inspects, and repairs secondary indexes."""

from __future__ import print_function
import os
import sys
import phoenix_utils

phoenix_utils.setPath()

args = phoenix_utils.shell_quote(sys.argv[1:])

opts = os.getenv('PHOENIX_OPTS') or os.getenv('HBASE_OPTS') or ''

LOG4J_OPT = ''
if '-Dlog4j2.configurationFile' not in opts:
    LOG4J_OPT = ' -Dlog4j2.configurationFile=file:' + \
        os.path.join(phoenix_utils.current_dir, "log4j2.properties")

java_cmd = phoenix_utils.java + ' ' + phoenix_utils.jvm_module_flags + \
    ' ' + opts + \
    ' -cp "' + phoenix_utils.hbase_conf_dir + os.pathsep + phoenix_utils.hadoop_conf + \
    os.pathsep + phoenix_utils.slf4j_backend_jar + \
    os.pathsep + phoenix_utils.logging_jar + \
    os.pathsep + phoenix_utils.phoenix_client_embedded_jar + \
    '" -Djava.util.logging.config.class=org.apache.hadoop.hbase.logging.JulToSlf4jInitializer ' + \
    LOG4J_OPT + \
    " org.apache.phoenix.mapreduce.index.fsck.IndexFsckTool " + args

os.execl("/bin/sh", "/bin/sh", "-c", java_cmd)
