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
package org.apache.gravitino.storage.relational.mapper.provider.base;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import org.apache.gravitino.storage.relational.po.ColumnRetentionLinePO;
import org.junit.jupiter.api.Test;

class TestTableColumnBaseSQLProvider {

  private static final TableColumnBaseSQLProvider PROVIDER = new TableColumnBaseSQLProvider();

  @Test
  void testSelectTableIdsAfterWalksOneBoundedPage() {
    String sql = PROVIDER.selectTableIdsAfter(5L, 100);

    assertTrue(
        sql.contains("WHERE table_id &gt; #{lastTableId}"),
        "The walk must resume after the last table id it returned. Current SQL: " + sql);
    assertTrue(
        sql.contains("ORDER BY table_id LIMIT #{limit}"),
        "The walk must be ordered and bounded so each page stops as soon as it is full."
            + " Current SQL: "
            + sql);
  }

  @Test
  void testSelectColumnsByRetentionCountIsScopedAndBounded() {
    String sql = PROVIDER.selectColumnsByRetentionCount(1L, 1L, 100);

    assertTrue(
        sql.contains("WHERE table_id = #{tableId} AND deleted_at = 0"),
        "A candidate lookup over the whole table would re-aggregate it once per page. Current SQL: "
            + sql);
    assertTrue(
        sql.contains("MAX(table_version) AS maxTableVersion"),
        "The lookup must carry the newest version so the default retention count needs no further"
            + " query. Current SQL: "
            + sql);
    assertTrue(
        sql.endsWith("HAVING COUNT(*) > #{versionRetentionCount} LIMIT #{limit}"),
        "An unbounded candidate lookup loads every eligible column of a backlog into memory."
            + " Current SQL: "
            + sql);
  }

  @Test
  void testSoftDeleteColumnsByRetentionLinesRetiresOneBoundedBatch() {
    String sql =
        PROVIDER.softDeleteColumnsByRetentionLines(
            Collections.singletonList(new ColumnRetentionLinePO(1L, 2L, 3L)), 100);

    assertTrue(
        sql.contains("<foreach collection='lines' item='line' separator='UNION ALL'>"),
        "Several columns must retire in one statement, each against its own retention line."
            + " Current SQL: "
            + sql);
    assertTrue(
        sql.contains("ON x.table_id = cut.table_id AND x.column_id = cut.column_id"),
        "The per-column retention line must drive the update. Current SQL: " + sql);
    assertTrue(
        sql.contains("LIMIT #{limit}"),
        "Without the LIMIT a single statement locks every superseded row of the batch at once."
            + " Current SQL: "
            + sql);
    assertTrue(
        sql.endsWith(") batch) AND deleted_at = 0</script>"),
        "The outer UPDATE must re-check deleted_at, otherwise a node re-stamps rows another node"
            + " already soft-deleted and pushes their GC deadline out. Current SQL: "
            + sql);
  }
}
