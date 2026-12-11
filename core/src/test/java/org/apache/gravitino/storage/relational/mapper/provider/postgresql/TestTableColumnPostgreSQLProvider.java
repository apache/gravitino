/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.storage.relational.mapper.provider.postgresql;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TestTableColumnPostgreSQLProvider {

  @Test
  void testSoftDeleteColumnsByRetentionLineSelectsTheBatchFirst() {
    TableColumnPostgreSQLProvider provider = new TableColumnPostgreSQLProvider();

    String sql = provider.softDeleteColumnsByRetentionLine(1L, 2L, 3L, 100);

    assertTrue(
        sql.contains("WHERE id IN (SELECT id FROM "),
        "PostgreSQL has no UPDATE ... LIMIT, so the batch has to be selected first. Current SQL: "
            + sql);
    assertTrue(
        sql.contains(
            "AND table_version < #{versionRetentionLine} AND deleted_at = 0 LIMIT #{limit})"),
        "The batch must be limited to live rows below the retention line. Current SQL: " + sql);
    assertTrue(
        sql.endsWith(") AND deleted_at = 0"),
        "The outer UPDATE must re-check deleted_at, otherwise a node re-stamps rows another node"
            + " already soft-deleted and pushes their GC deadline out. Current SQL: "
            + sql);
  }
}
