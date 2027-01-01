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

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.TableColumnMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.po.ColumnRetentionLinePO;
import org.apache.ibatis.annotations.Param;

public class TableColumnBaseSQLProvider {

  public String listColumnPOsByTableIdAndVersion(
      @Param("tableId") Long tableId, @Param("tableVersion") Long tableVersion) {
    return "SELECT t1.column_id AS columnId, t1.column_name AS columnName,"
        + " t1.column_position AS columnPosition,"
        + " t1.metalake_id AS metalakeId, t1.catalog_id AS catalogId,"
        + " t1.schema_id AS schemaId, t1.table_id AS tableId,"
        + " t1.table_version AS tableVersion, t1.column_type AS columnType,"
        + " t1.column_comment AS columnComment, t1.column_nullable AS nullable,"
        + " t1.column_auto_increment AS autoIncrement,"
        + " t1.column_default_value AS defaultValue, t1.column_op_type AS columnOpType,"
        + " t1.deleted_at AS deletedAt, t1.audit_info AS auditInfo"
        + " FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " t1 JOIN ("
        + " SELECT column_id, MAX(table_version) AS max_table_version"
        + " FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE table_id = #{tableId} AND table_version <= #{tableVersion} AND deleted_at = 0"
        + " GROUP BY column_id) t2"
        + " ON t1.column_id = t2.column_id AND t1.table_version = t2.max_table_version"
        + " AND t1.table_id = #{tableId}";
  }

  public String insertColumnPOs(@Param("columnPOs") List<ColumnPO> columnPOs) {
    return "<script>"
        + "INSERT INTO "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " (column_id, column_name, column_position, metalake_id, catalog_id, schema_id,"
        + " table_id, table_version,"
        + " column_type, column_comment, column_nullable, column_auto_increment,"
        + " column_default_value, column_op_type, deleted_at, audit_info)"
        + " VALUES "
        + "<foreach collection='columnPOs' item='item' separator=','>"
        + "(#{item.columnId}, #{item.columnName}, #{item.columnPosition}, #{item.metalakeId},"
        + " #{item.catalogId}, #{item.schemaId}, #{item.tableId}, #{item.tableVersion},"
        + " #{item.columnType}, #{item.columnComment}, #{item.nullable}, #{item.autoIncrement},"
        + " #{item.defaultValue}, #{item.columnOpType}, #{item.deletedAt}, #{item.auditInfo})"
        + "</foreach>"
        + "</script>";
  }

  public String updateSchemaIdByTableId(
      @Param("tableId") Long tableId, @Param("newSchemaId") Long newSchemaId) {
    return "UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET schema_id = #{newSchemaId}"
        + " WHERE table_id = #{tableId} AND deleted_at = 0";
  }

  public String softDeleteColumnsByTableId(@Param("tableId") Long tableId) {
    return "UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE table_id = #{tableId} AND deleted_at = 0";
  }

  public String softDeleteColumnsByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return "UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE metalake_id = #{metalakeId} AND deleted_at = 0";
  }

  public String softDeleteColumnsByCatalogId(@Param("catalogId") Long catalogId) {
    return "UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE catalog_id = #{catalogId} AND deleted_at = 0";
  }

  public String softDeleteColumnsBySchemaIds(@Param("schemaIds") List<Long> schemaIds) {
    return "<script>"
        + "UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE schema_id IN ("
        + "<foreach collection='schemaIds' item='schemaId' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + ") AND deleted_at = 0"
        + "</script>";
  }

  public String deleteColumnPOsByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  /**
   * Walks the tables that hold column rows, one bounded page after another.
   *
   * <p>The lookup deliberately does not filter on {@code deleted_at}: keeping {@code table_id} as
   * the only predicate lets the walk stop as soon as a page is full, while a table whose rows are
   * all soft-deleted costs one empty range scan below.
   */
  public String selectTableIdsAfter(
      @Param("lastTableId") Long lastTableId, @Param("limit") int limit) {
    return "<script>SELECT DISTINCT table_id FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " <if test='lastTableId != null'>WHERE table_id &gt; #{lastTableId}</if>"
        + " ORDER BY table_id LIMIT #{limit}</script>";
  }

  public String selectColumnsByRetentionCount(
      @Param("tableId") Long tableId,
      @Param("versionRetentionCount") Long versionRetentionCount,
      @Param("limit") int limit) {
    return "SELECT column_id AS columnId, MAX(table_version) AS maxTableVersion FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE table_id = #{tableId} AND deleted_at = 0 GROUP BY column_id"
        + " HAVING COUNT(*) > #{versionRetentionCount} LIMIT #{limit}";
  }

  public String selectColumnRetentionLine(
      @Param("tableId") Long tableId,
      @Param("columnId") Long columnId,
      @Param("versionRetentionCount") Long versionRetentionCount) {
    return "SELECT MIN(table_version) FROM ("
        + " SELECT table_version FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE table_id = #{tableId} AND column_id = #{columnId} AND deleted_at = 0"
        + " ORDER BY table_version DESC LIMIT #{versionRetentionCount}) retained";
  }

  /**
   * Soft-deletes the superseded rows of several columns in one statement, each column against its
   * own retention line, and touches at most {@code limit} rows.
   *
   * <p>The batch is selected into a derived table first because neither MySQL nor PostgreSQL
   * accepts {@code LIMIT} on a multi-table {@code UPDATE}. The outer {@code deleted_at = 0} guard
   * keeps two nodes that retire the same batch from re-stamping rows the other one already
   * soft-deleted, which would push their GC deadline out.
   */
  public String softDeleteColumnsByRetentionLines(
      @Param("lines") List<ColumnRetentionLinePO> lines, @Param("limit") int limit) {
    return "<script>UPDATE "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " SET deleted_at = "
        + currentTimeMillisSql()
        + " WHERE id IN (SELECT id FROM ("
        + " SELECT x.id FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " x JOIN ("
        + " <foreach collection='lines' item='line' separator='UNION ALL'>"
        + " SELECT CAST(#{line.tableId} AS DECIMAL(20,0)) AS table_id,"
        + " CAST(#{line.columnId} AS DECIMAL(20,0)) AS column_id,"
        + " CAST(#{line.versionRetentionLine} AS DECIMAL(20,0)) AS version_retention_line"
        + " </foreach>"
        + " ) cut ON x.table_id = cut.table_id AND x.column_id = cut.column_id"
        + " WHERE x.deleted_at = 0 AND x.table_version &lt; cut.version_retention_line"
        + " LIMIT #{limit}"
        + " ) batch) AND deleted_at = 0</script>";
  }

  /**
   * Returns the database-specific current-time expression.
   *
   * @return the database-specific current-time expression in epoch milliseconds
   */
  protected String currentTimeMillisSql() {
    return DatabaseTimeSQL.MYSQL;
  }

  public String selectColumnIdByTableIdAndName(
      @Param("tableId") Long tableId, @Param("columnName") String name) {
    // Match the name against each column's latest row only. A column keeps its id when it is
    // renamed, so its older rows still carry the old name; those must not resolve. A dropped column
    // has a DELETE row as its latest row. Dropping and re-adding a column with the same name in one
    // change gives two column ids with rows at the same version, and only the live one matches.
    // The latest rows are found with one pass over the table's rows, so the cost does not grow with
    // how often a column was rewritten.
    return "SELECT c.column_id FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " c JOIN ("
        + " SELECT column_id, MAX(table_version) AS max_version FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE table_id = #{tableId} AND deleted_at = 0 GROUP BY column_id) latest"
        + " ON c.column_id = latest.column_id AND c.table_version = latest.max_version"
        + " WHERE c.table_id = #{tableId} AND c.column_name = #{columnName}"
        + " AND c.deleted_at = 0 AND c.column_op_type <> "
        + ColumnPO.ColumnOpType.DELETE.value()
        + " ORDER BY c.table_version DESC, c.id DESC LIMIT 1";
  }

  /** Returns the SQL for a batched active-column lookup. */
  public String selectColumnIdsByTableIdAndNames(Long tableId, List<String> columnNames) {
    return "<script>SELECT c.column_id AS columnId, c.column_name AS columnName FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " c JOIN (SELECT column_id, MAX(table_version) AS max_version FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE table_id = #{tableId} AND deleted_at = 0 GROUP BY column_id) latest"
        + " ON c.column_id = latest.column_id AND c.table_version = latest.max_version"
        + " WHERE c.table_id = #{tableId} AND c.column_name IN "
        + "<foreach collection='columnNames' item='name' open='(' separator=',' close=')'>"
        + "#{name}</foreach>"
        + " AND c.deleted_at = 0 AND c.column_op_type &lt;&gt; "
        + ColumnPO.ColumnOpType.DELETE.value()
        + "</script>";
  }

  public String selectColumnPOById(@Param("columnId") Long columnId) {
    return "SELECT column_id AS columnId, column_name AS columnName,"
        + " column_position AS columnPosition, metalake_id AS metalakeId, catalog_id AS catalogId,"
        + " schema_id AS schemaId, table_id AS tableId,"
        + " table_version AS tableVersion, column_type AS columnType,"
        + " column_comment AS columnComment, column_nullable AS nullable,"
        + " column_auto_increment AS autoIncrement,"
        + " column_default_value AS defaultValue, column_op_type AS columnOpType,"
        + " deleted_at AS deletedAt, audit_info AS auditInfo"
        + " FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " WHERE column_id = #{columnId} AND deleted_at = 0"
        + " ORDER BY table_version DESC LIMIT 1";
  }

  public String listColumnPOsByColumnIds(@Param("columnIds") List<Long> columnIds) {
    return "<script>"
        + " SELECT c.column_id AS columnId, c.column_name AS columnName,"
        + " c.column_position AS columnPosition, c.metalake_id AS metalakeId, c.catalog_id AS catalogId,"
        + " c.schema_id AS schemaId, c.table_id AS tableId,"
        + " c.table_version AS tableVersion, c.column_type AS columnType,"
        + " c.column_comment AS columnComment, c.column_nullable AS nullable,"
        + " c.column_auto_increment AS autoIncrement,"
        + " c.column_default_value AS defaultValue, c.column_op_type AS columnOpType,"
        + " c.deleted_at AS deletedAt, c.audit_info AS auditInfo"
        + " FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " c"
        + " JOIN ("
        + "    SELECT column_id, MAX(table_version) AS max_version"
        + "    FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + "    WHERE column_id IN ("
        + "        <foreach collection='columnIds' item='columnId' separator=','>"
        + "          #{columnId}"
        + "        </foreach>"
        + "    ) AND deleted_at = 0 GROUP BY column_id"
        + " ) latest"
        + " ON c.column_id = latest.column_id AND c.table_version = latest.max_version"
        + " WHERE c.column_id IN ("
        + "<foreach collection='columnIds' item='columnId' separator=','>"
        + "#{columnId}"
        + "</foreach>"
        + ")"
        + " AND c.deleted_at = 0"
        + "</script>";
  }
}
