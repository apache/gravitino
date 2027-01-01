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

import java.util.List;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestTableMetaBaseSQLProvider {

  private static final TableMetaBaseSQLProvider PROVIDER = new TableMetaBaseSQLProvider();

  @Test
  void testOverwriteAdvancesStoredVersion() {
    String sql = PROVIDER.insertTableMetaOnDuplicateKeyUpdate(null);
    String updateClause = sql.substring(sql.indexOf(" ON DUPLICATE KEY UPDATE"));

    Assertions.assertTrue(updateClause.contains("last_version = current_version + 1"));
    Assertions.assertTrue(updateClause.contains("current_version = current_version + 1"));
    Assertions.assertFalse(updateClause.contains("current_version = #{tableMeta.currentVersion}"));
    Assertions.assertFalse(updateClause.contains("last_version = #{tableMeta.lastVersion}"));
  }

  @Test
  void testUpdateUsesOnlyIdVersionAndActiveStateForCas() {
    String sql = PROVIDER.updateTableMeta(null, null, null);
    String whereClause = sql.substring(sql.indexOf(" WHERE"));

    Assertions.assertEquals(
        " WHERE table_id = #{oldTableMeta.tableId}"
            + " AND current_version = #{oldTableMeta.currentVersion}"
            + " AND deleted_at = 0",
        whereClause);
  }

  @Test
  void testDirectDeleteUsesVersionCas() {
    String sql = PROVIDER.softDeleteTableMetasByTableId(null, null, null, null, null);
    assertTrue(sql.contains("AND schema_id = #{schemaId}"));
    assertTrue(sql.contains("AND table_name = #{tableName}"));

    Assertions.assertTrue(sql.contains("AND current_version = #{currentVersion}"));
    Assertions.assertTrue(sql.endsWith("AND deleted_at = 0"));
  }

  @Test
  void testConflictReadLocksActiveRow() {
    String sql = PROVIDER.selectTableMetaByIdForUpdate(null);

    Assertions.assertTrue(sql.contains("WHERE table_id = #{tableId} AND deleted_at = 0"));
    Assertions.assertTrue(sql.endsWith("FOR UPDATE"));
  }

  @Test
  void testAggregateReadRejectsDynamicRootSql() {
    TableMetaBaseSQLProvider dynamic =
        new TableMetaBaseSQLProvider() {
          @Override
          public String selectTableMetaBySchemaIdAndName(Long schemaId, String tableName) {
            return " <script>SELECT 1</script>";
          }

          @Override
          public String selectTableByFullQualifiedName(
              String metalake, String catalog, String schema, String table) {
            return "<script>SELECT 1</script>";
          }
        };
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> dynamic.selectTableWithColumnsBySchemaIdAndName(1L, "table"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> dynamic.selectTableWithColumnsByFullQualifiedName("ml", "cat", "schema", "table"));
  }

  @Test
  void testAggregateReadAcceptsStaticRootWithTrailingSemicolon() {
    String sql = PROVIDER.selectTableWithColumnsByFullQualifiedName("ml", "cat", "schema", "table");
    Assertions.assertTrue(sql.startsWith("SELECT t.*"));
    Assertions.assertFalse(sql.contains(";)"));
    Assertions.assertFalse(sql.contains("<script>"));
  }

  @Test
  void testBatchAggregateReadWrapsDynamicRootInOneScript() {
    String sql = PROVIDER.batchSelectTableWithColumnsByIdentifier(1L, List.of("t1", "t2"));

    Assertions.assertTrue(sql.startsWith("<script>"));
    Assertions.assertTrue(sql.endsWith("</script>"));
    // MyBatis parses a script only when it starts the statement, and the aggregate repeats the root
    // sub-query, so the statement must carry exactly one wrapper and one foreach per copy.
    Assertions.assertEquals(1, countOccurrences(sql, "<script>"));
    Assertions.assertEquals(2, countOccurrences(sql, "<foreach"));
    // A script is parsed as XML, where a bare '<' is not valid text: the version comparison is
    // written the other way round on purpose.
    Assertions.assertFalse(sql.contains("<="));
    Assertions.assertTrue(sql.contains("observed.currentVersion >= history.table_version"));
    Assertions.assertTrue(sql.endsWith("ORDER BY t.tableId, c.column_position</script>"));
  }

  @Test
  void testSingleTableAggregateReadStaysStaticSql() {
    String sql = PROVIDER.selectTableWithColumnsByFullQualifiedName("ml", "cat", "schema", "table");

    Assertions.assertFalse(sql.contains("<script>"));
    Assertions.assertFalse(sql.contains("<="));
    Assertions.assertTrue(sql.contains("observed.currentVersion >= history.table_version"));
  }

  private static int countOccurrences(String text, String token) {
    int count = 0;
    for (int i = text.indexOf(token); i >= 0; i = text.indexOf(token, i + token.length())) {
      count++;
    }
    return count;
  }
}
