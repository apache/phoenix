/*
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/
/*
  The salted variant of the fleet schema: four salt buckets give four regions,
  which the balancer spreads over the RegionServers, so a fault on any
  RegionServer of a 2-RegionServer cluster reaches the fleet workload. A fault
  run passes it to px-run pherf-distributed --disrupt in place of
  px_fleet_schema.sql. Pherf joins the lines of this file into one statement,
  so the file holds one statement and block comments only. The
  pherf-distributed driver drops the table in restore.
*/
CREATE TABLE IF NOT EXISTS PX_PHERF.FLEET (
  K1 BIGINT NOT NULL PRIMARY KEY,
  NAME VARCHAR,
  QTY INTEGER
) SALT_BUCKETS=4, UPDATE_CACHE_FREQUENCY=60000
